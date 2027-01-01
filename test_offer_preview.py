# backend/test_offer_preview.py

"""
Tests for the offer preview path (POST /api/documenso/preview-offer):

  1. Official-mode preview streams an inline application/pdf and performs
     ZERO side effects: no documents rows, no document_events, no lead
     mutations (owner_email, kanban stage, draft_sent_at, offer_sent_at),
     no lead creation on the agents-dialer fallback, no Resend email, and
     no Documenso dispatch.
  2. Draft-mode preview renders the token-free variant (is_draft=True,
     agent signature forced off) and streams a Draft_Preview_* filename.
  3. The render variant flags are byte-faithful to the send paths: official
     honors require_agent_signature, novation forces it off, draft forces it
     off regardless of UI state.
  4. The synchronous WeasyPrint PDF pass runs in a worker thread via
     asyncio.to_thread (never blocks the async event loop).
  5. HTTP contract: 401 unauthenticated, 404 unknown/cross-org lead (RFC
     7807 shape), 422 for incomplete creative terms.

The MockDB.execute() raises on ANY write — if the preview path ever writes,
the suite fails loudly instead of silently passing.

Sync wrappers over asyncio.run so the suite runs under plain pytest (no
pytest-asyncio dependency), matching the backend test convention.

Run: pytest backend/test_offer_preview.py
"""
import asyncio
import copy
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from dotenv import load_dotenv

load_dotenv()

import types

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

# documenso.service imports loi.generator which imports weasyprint, and
# WeasyPrint's native libs (libpango) are absent on Windows dev boxes. The
# preview render pass is stubbed here; service-level tests inject a
# FakeGenerator spy anyway.
if "weasyprint" not in sys.modules:
    _weasyprint_stub = types.ModuleType("weasyprint")

    class _StubHTML:
        def __init__(self, *args, **kwargs):
            pass

        def write_pdf(self):
            return PDF_BYTES

    _weasyprint_stub.HTML = _StubHTML
    sys.modules["weasyprint"] = _weasyprint_stub

from auth.service import AuthService
import documenso.router as documenso_router_module
from documenso.router import router as documenso_router
from documenso.schemas import PreviewOfferRequest, SendOfferRequest
from documenso.service import OfferService

PDF_BYTES = b"%PDF-1.4 preview contract bytes"


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in (pool API: fetch/fetchrow/fetchval/execute)
# ─────────────────────────────────────────────────────────────────────────────

def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


class MockDB:
    """Read-only stand-in: any execute() is a preview-path violation."""

    def __init__(self):
        self.operators = {}
        self.leads = {}
        self.agents = {}
        self.documents = {}
        self.document_events = []
        self.lead_stage_history = []
        # template_key -> (org_id, defaults dict); org_id None = global row.
        self.contract_templates = {}

    def add_contract_template(self, template_key, defaults=None, org_id="org-1"):
        self.contract_templates[template_key] = (org_id, defaults or {})

    def add_operator(self, op_id, username, role="admin", org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "role": role,
            "organization_id": org_id, "is_active": 1,
            "first_name": "Test", "last_name": "User", "email": f"{username}@example.com",
            "prospect_dialer_access": 1, "agent_dialer_access": 1, "deleted_at": None,
            "buyer_dialer_access": 0, "can_send_draft_offers": 1, "can_send_official_offers": 1,
            "training_required": 0, "training_qualified_at": None,
            "training_requalification_required": 0,
        }

    def add_lead(self, lead_id, *, org_id="org-1", owner_name="John Smith",
                 owner_email="seller@example.com", address="123 Main St, Nashville, TN 37201",
                 agent_id=None, kanban_stage="Ingested", draft_sent_at=None,
                 offer_sent_at=None, documenso_document_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id, "owner_name": owner_name,
            "owner_email": owner_email, "address": address, "agent_id": agent_id,
            "kanban_stage": kanban_stage, "draft_sent_at": draft_sent_at,
            "offer_sent_at": offer_sent_at, "documenso_document_id": documenso_document_id,
            "offer_submitted_at": None, "created_at": _now(), "updated_at": _now(),
            "deleted_at": None,
        }

    def add_agent(self, agent_id, *, org_id="org-1", full_name="Jane Agent",
                  email="agent@brokerage.com", phone="(555) 010-0100",
                  office_address="456 Commercial Ave, Nashville, TN 37203"):
        self.agents[agent_id] = {
            "id": agent_id, "organization_id": org_id, "full_name": full_name,
            "email": email, "phone": phone, "office_address": office_address,
            "deleted_at": None,
        }

    def snapshot(self) -> dict:
        """Deep copy of every mutable store for zero-mutation assertions."""
        return {
            "leads": copy.deepcopy(self.leads),
            "agents": copy.deepcopy(self.agents),
            "documents": copy.deepcopy(self.documents),
            "document_events": copy.deepcopy(self.document_events),
            "lead_stage_history": copy.deepcopy(self.lead_stage_history),
        }

    # ── query emulation (reads only — execute() must never fire) ────────────

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # Phase 5C correction: live offer dispatch operator lookup.
        if "FROM operators WHERE (id = $1 OR LOWER(username) = LOWER($1))" in q:
            ref = str(params[0] or "")
            org = params[1] if len(params) > 1 else None
            for op in self.operators.values():
                if op.get("deleted_at") is not None:
                    continue
                if (str(op.get("id")) == ref) or (op.get("username") or "").lower() == ref.lower():
                    if org is not None and op.get("organization_id") != org:
                        continue
                    return dict(op)
            return None
        # core.deps.get_current_user operator load
        # Phase 5F.1A: live organization eligibility lookup
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = getattr(self, "organizations", {}).get(params[0]) if params else None
            if org is not None:
                return {
                    "id": org.get("id", params[0]),
                    "name": org.get("name", "Organization"),
                    "is_approved": org.get("is_approved", 1),
                    "is_demo": org.get("is_demo", 0),
                }
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (op["username"] or "").lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        # lead by id (org-scoped in the preview resolver)
        if "SELECT * FROM leads WHERE id = $1" in q:
            lead = self.leads.get(params[0])
            if not lead or lead.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and lead.get("organization_id") != params[1]:
                return None
            return dict(lead)
        # agent by id (org-scoped in the preview resolver)
        if "SELECT * FROM agents WHERE id = $1" in q:
            agent = self.agents.get(params[0])
            if not agent or agent.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and agent.get("organization_id") != params[1]:
                return None
            return dict(agent)
        if "SELECT kanban_stage, address FROM leads WHERE id = $1 AND deleted_at IS NULL FOR UPDATE" in q:
            lead = self.leads.get(params[0])
            if not lead or lead.get("deleted_at") is not None:
                return None
            return {"kanban_stage": lead.get("kanban_stage"), "address": lead.get("address")}
        # existing-lead match by owner email/name (agents fallback)
        if "SELECT * FROM leads WHERE (owner_email = $1 OR owner_name = $2)" in q:
            email, name = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            for lead in self.leads.values():
                if lead.get("deleted_at") is not None:
                    continue
                if org is not None and lead.get("organization_id") != org:
                    continue
                if (email and lead.get("owner_email") == email) or (name and lead.get("owner_name") == name):
                    return dict(lead)
            return None
        # contract-template default lookup (org row preferred, then global)
        if "SELECT defaults_json FROM contract_templates" in q:
            template_key = params[0]
            org_id = params[1] if len(params) > 1 else None
            entry = self.contract_templates.get(template_key)
            if entry is None:
                return None
            row_org, defaults = entry
            if row_org == org_id:
                return {"defaults_json": json.dumps(defaults)}
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # Phase 5C: explicit agent property resolution (no name/email guessing).
        if "FROM leads WHERE agent_id = $1" in q:
            agent_id = params[0]
            org = params[1] if "organization_id = $2" in q else None
            addr = None
            if "LOWER(TRIM(address))" in q:
                addr = params[2] if org is not None else params[1]
            rows = []
            for lead in self.leads.values():
                if lead.get("deleted_at") is not None:
                    continue
                if lead.get("agent_id") != agent_id:
                    continue
                if org is not None and lead.get("organization_id") != org:
                    continue
                if addr is not None and (lead.get("address") or "").strip().lower() != addr.strip().lower():
                    continue
                rows.append(dict(lead))
            rows.sort(key=lambda r: (r.get("created_at") or ""))
            if "LIMIT 2" in q:
                rows = rows[:2]
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {' '.join(query.split())}")

    async def execute(self, query, *params):
        raise AssertionError(
            "PREVIEW performed a WRITE — the preview path must be read-only: "
            + " ".join(query.split())
        )


# ─────────────────────────────────────────────────────────────────────────────
# Fakes
# ─────────────────────────────────────────────────────────────────────────────

class FakeGenerator:
    """Records the render call; returns stub HTML + PDF bytes."""

    def __init__(self):
        self.calls = []

    def generate_cash_loi(self, **kwargs) -> str:
        self.calls.append(kwargs)
        return "<html><body>preview render</body></html>"

    def generate_pdf_bytes(self, html_content: str) -> bytes:
        return PDF_BYTES

    def extract_placeholder_positions(self, pdf_bytes) -> dict:
        # The send path locates Documenso field anchors; the fake has none.
        return {}


class RecordingDocumensoService:
    """Records dispatch calls; returns a stub envelope id."""

    def __init__(self):
        self.calls = []

    async def send_contract_for_signature(self, **kwargs):
        self.calls.append(kwargs)
        return {"document_id": "env-1", "mock": True}

    async def download_completed_pdf(self, document_id: str) -> bytes:
        return PDF_BYTES


class OfferSendDB(MockDB):
    """
    Writable stand-in for the send_offer persist-before-send path: emulates the
    documents idempotency-key unique index so a repeated dispatch short-circuits.
    """

    def __init__(self):
        super().__init__()
        self.executes: list[str] = []

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # persist-before-send reservation (ON CONFLICT idempotency_key)
        if "INSERT INTO documents" in q and "ON CONFLICT (idempotency_key)" in q:
            key = params[9]
            for doc in self.documents.values():
                if doc.get("idempotency_key") == key:
                    return None  # conflict -> DO NOTHING
            self.documents[params[0]] = {
                "id": params[0], "organization_id": params[1], "lead_id": params[2],
                "kind": params[3], "template_key": params[4], "title": params[5],
                "status": "queued", "created_by": params[6],
                "payload_json": params[7], "recipient_json": params[8],
                "idempotency_key": key, "documenso_document_id": None,
                "created_at": params[10], "updated_at": params[10],
            }
            return {"id": params[0]}
        if "SELECT id, status, documenso_document_id FROM documents WHERE idempotency_key" in q:
            for doc in self.documents.values():
                if doc.get("idempotency_key") == params[0]:
                    return doc
            return None
        return await super().fetchrow(query, *params)

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "SELECT kanban_stage FROM leads WHERE id = $1" in q:
            lead = self.leads.get(params[0])
            return lead.get("kanban_stage") if lead else None
        return await super().fetchval(query, *params)

    async def execute(self, query, *params):
        q = " ".join(query.split())
        self.executes.append(q)
        if q.startswith("UPDATE documents SET status"):
            doc = self.documents.get(params[0])
            if doc:
                doc["status"] = params[1]
                doc["documenso_document_id"] = params[2]
                doc["updated_at"] = params[3]
            return "UPDATE 1"
        if q.startswith("INSERT INTO document_events"):
            if "meta_json" in q:
                self.document_events.append({
                    "id": params[0], "document_id": params[1], "event_type": params[2],
                    "actor": params[3], "meta_json": params[4], "created_at": params[5],
                })
            else:
                self.document_events.append({
                    "id": params[0], "document_id": params[1], "event_type": params[2],
                    "actor": params[3], "created_at": params[4],
                })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO lead_stage_history"):
            self.lead_stage_history.append({
                "id": params[0], "lead_id": params[1], "from_stage": params[2],
                "to_stage": "Offer Submitted", "operator_id": params[3],
                "changed_at": params[4],
            })
            return "INSERT 0 1"
        if q.startswith("UPDATE leads SET owner_email"):
            lead = self.leads.get(params[1])
            if lead:
                lead["owner_email"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE leads SET kanban_stage"):
            lead = self.leads.get(params[3])
            if lead:
                lead["kanban_stage"] = "Offer Submitted"
                lead["documenso_document_id"] = params[1]
                lead["offer_sent_at"] = params[0]
                lead["offer_submitted_at"] = params[0]
                lead["updated_at"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE leads SET updated_at = $1, documenso_document_id"):
            lead = self.leads.get(params[3])
            if lead:
                lead["documenso_document_id"] = params[1]
                lead["offer_price"] = params[2]
                lead["offer_sent_at"] = params[0]
                lead["offer_submitted_at"] = params[0]
                lead["updated_at"] = params[0]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")


class RaisingDocumensoService:
    """Any call to the signature provider is a preview violation."""

    async def send_contract_for_signature(self, **kwargs):
        raise AssertionError("preview must never dispatch a Documenso envelope")

    async def download_completed_pdf(self, document_id: str) -> bytes:
        raise AssertionError("preview must never download a Documenso PDF")


def _auth_header(username: str) -> dict:
    return {"Authorization": f"Bearer {AuthService.create_access_token(subject=username)}"}


def _make_env():
    """Mount the documenso router on an app with a seeded MockDB."""
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_operator("op-2", "bob", role="admin", org_id="org-2")
    db.add_lead("lead-1", org_id="org-1")
    db.add_agent("agent-1", org_id="org-1")
    app = FastAPI()
    app.include_router(documenso_router)
    app.state.db = db
    return app, db


def _preview_body(**overrides) -> dict:
    body = {
        "prospect_or_lead_id": "lead-1",
        "dialer_source": "prospects",
        "purchase_price": 150000.0,
        "earnest_money": 1000.0,
        "closing_days": 30,
        "seller_name": "John Smith",
        "seller_email": "seller@example.com",
        "preview_mode": "official",
    }
    body.update(overrides)
    return body


# ─────────────────────────────────────────────────────────────────────────────
# HTTP contract tests (real router + real generator render, stubbed WeasyPrint)
# ─────────────────────────────────────────────────────────────────────────────

def test_preview_requires_auth():
    app, _ = _make_env()
    res = TestClient(app).post("/api/documenso/preview-offer", json=_preview_body())
    assert res.status_code == 401


def test_preview_official_serves_pdf_and_writes_nothing():
    app, db = _make_env()
    before = db.snapshot()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(),
        headers=_auth_header("alice"),
    )
    assert res.status_code == 200
    assert res.headers["content-type"].startswith("application/pdf")
    assert res.headers["content-disposition"].startswith("inline")
    assert "Preview_Purchase_Agreement_" in res.headers["content-disposition"]
    # PDF magic bytes — exact byte equality is not asserted because the suite
    # shares a module-wide weasyprint stub whose payload another test file may
    # have installed first (service-level tests cover render-mode fidelity).
    assert res.content and res.content.startswith(b"%PDF")
    # zero side effects: every store is bit-identical
    assert db.snapshot() == before
    assert db.documents == {}
    assert db.document_events == []


def test_preview_draft_variant_uses_draft_filename_and_writes_nothing():
    app, db = _make_env()
    before = db.snapshot()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(preview_mode="draft"),
        headers=_auth_header("alice"),
    )
    assert res.status_code == 200
    assert "Draft_Preview_Purchase_Agreement_" in res.headers["content-disposition"]
    assert res.content and res.content.startswith(b"%PDF")
    assert db.snapshot() == before
    assert db.leads["lead-1"]["draft_sent_at"] is None


def test_preview_never_upserts_seller_email():
    app, db = _make_env()
    db.leads["lead-1"]["owner_email"] = None
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(seller_email="fresh-email@example.com"),
        headers=_auth_header("alice"),
    )
    assert res.status_code == 200
    # the lead row is untouched — the send path would have upserted it
    assert db.leads["lead-1"]["owner_email"] is None


def test_preview_404_for_unknown_lead():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(prospect_or_lead_id="lead-zzz"),
        headers=_auth_header("alice"),
    )
    assert res.status_code == 404
    body = res.json()["detail"]
    assert body["type"].endswith("/errors/not-found")


def test_preview_404_for_cross_org_lead():
    app, _ = _make_env()
    # bob (org-2) previews lead-1 (org-1) — identical RFC 7807 404
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(),
        headers=_auth_header("bob"),
    )
    assert res.status_code == 404
    body = res.json()["detail"]
    assert body["type"].endswith("/errors/not-found")


def test_preview_422_for_incomplete_creative_terms():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json=_preview_body(creative_deal=True, dialer_source="agents", prospect_or_lead_id="agent-1"),
        headers=_auth_header("alice"),
    )
    assert res.status_code == 422
    data = res.json()
    detail = data.get("detail") if isinstance(data.get("detail"), list) else []
    errors = data.get("errors") or detail
    assert any("down_payment" in str(e) for e in errors)


# ─────────────────────────────────────────────────────────────────────────────
# Render-mode fidelity tests (service-level with the generator spy)
# ─────────────────────────────────────────────────────────────────────────────

async def _render_call_for(body: dict, *, lead_id: str = "lead-1", agents_fallback: bool = False):
    """Run preview_offer with a spy generator and return its captured kwargs."""
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_lead(lead_id, org_id="org-1")
    if agents_fallback:
        db.add_agent("agent-1", org_id="org-1")
    generator = FakeGenerator()
    documenso = RaisingDocumensoService()
    service = OfferService(db, documenso_svc=documenso, generator=generator)
    req = PreviewOfferRequest(**body)
    result = await service.preview_offer(req, organization_id="org-1")
    return generator.calls[0], result, db


def test_preview_official_honors_agent_signature_flag():
    async def _run():
        body = _preview_body(require_agent_signature=True)
        kwargs, result, db = await _render_call_for(body)
        before = db.snapshot()
        assert kwargs["is_draft"] is False
        assert kwargs["require_agent_signature"] is True
        assert result["filename"].startswith("Preview_")
        # no writes possible — MockDB.execute raises; double-check with a snapshot
        assert db.snapshot() == before
    asyncio.run(_run())


def test_preview_novation_forces_agent_signature_off():
    async def _run():
        body = _preview_body(
            require_agent_signature=True,
            novation_deal=True,
            seller_net=155000.0,
            dialer_source="agents",
        )
        kwargs, _, _ = await _render_call_for(body)
        # mirror of send_offer: novation structurally cannot carry r3
        assert kwargs["require_agent_signature"] is False
        assert kwargs["novation_deal"] is True
    asyncio.run(_run())


def test_preview_draft_forces_agent_signature_off():
    async def _run():
        body = _preview_body(preview_mode="draft", require_agent_signature=True)
        kwargs, result, _ = await _render_call_for(body)
        # mirror of send_draft_offer: the draft never carries an r3
        assert kwargs["is_draft"] is True
        assert kwargs["require_agent_signature"] is False
        assert result["filename"].startswith("Draft_Preview_")
    asyncio.run(_run())


def test_preview_agents_fallback_renders_from_agent_without_creating_lead():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_agent("agent-1", org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="agent-1",
            dialer_source="agents",
            purchase_price=150000.0,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        # the send path would have created an 'Ingested' lead — preview must not
        assert db.leads == {}
        assert generator.calls[0]["contract_type"] == "agent"
    asyncio.run(_run())


def test_preview_never_calls_documenso():
    async def _run():
        body = _preview_body()
        await _render_call_for(body)
        # RaisingDocumensoService raises on any call — reaching here proves
        # the preview path never touched the signature provider.
    asyncio.run(_run())


def test_preview_uses_org_contract_default_emd_when_omitted():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        db.add_contract_template("agent_purchase_agreement", {"earnest_money": 2500}, org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        # the org default ($2500) must reach the renderer, not the 1000.0 floor
        assert generator.calls[0]["earnest_money_deposit"] == 2500.0
    asyncio.run(_run())


def test_preview_explicit_emd_overrides_org_default():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        db.add_contract_template("agent_purchase_agreement", {"earnest_money": 2500}, org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            earnest_money=1750.0,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        # an explicit request value always wins over the org default
        assert generator.calls[0]["earnest_money_deposit"] == 1750.0
    asyncio.run(_run())


def test_preview_uses_org_contract_defaults_for_closing_and_dd():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        db.add_contract_template(
            "agent_purchase_agreement",
            {"earnest_money": 2500, "closing_days": 21, "due_diligence_days": 5},
            org_id="org-1",
        )
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        kwargs = generator.calls[0]
        # closing window + due-diligence days must resolve from the same org
        # default row, not the schema's static 30 / 14 fallbacks.
        assert kwargs["earnest_money_deposit"] == 2500.0
        assert kwargs["closing_date"] == "21 Days from Execution"
        assert kwargs["due_diligence_days"] == 5
    asyncio.run(_run())


def test_preview_weasyprint_runs_in_worker_thread():
    """The synchronous WeasyPrint pass must be offloaded via asyncio.to_thread."""
    calls = []
    original_to_thread = asyncio.to_thread

    async def _run():
        async def wrapped(func, *args, **kwargs):
            calls.append(func.__name__)
            return await original_to_thread(func, *args, **kwargs)

        asyncio.to_thread = wrapped
        try:
            body = _preview_body()
            db = MockDB()
            db.add_operator("op-1", "alice", role="admin", org_id="org-1")
            db.add_lead("lead-1", org_id="org-1")
            service = OfferService(db, generator=FakeGenerator())
            req = PreviewOfferRequest(**body)
            result = await service.preview_offer(req, organization_id="org-1")
            assert result["pdf_bytes"] == PDF_BYTES
        finally:
            asyncio.to_thread = original_to_thread

    asyncio.run(_run())
    # §3: BOTH synchronous passes (Jinja render via generate_cash_loi and the
    # WeasyPrint pass via generate_pdf_bytes) run in a worker thread now.
    assert calls == ["generate_cash_loi", "generate_pdf_bytes"]


def test_preview_zero_db_mutations_deep_snapshot():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        db.add_agent("agent-1", org_id="org-1")
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=FakeGenerator())
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            seller_email="fresh-email@example.com",
            preview_mode="official",
        )
        before = db.snapshot()
        await service.preview_offer(req, organization_id="org-1")
        assert db.snapshot() == before
    asyncio.run(_run())


# ─────────────────────────────────────────────────────────────────────────────
# Marketing blank-Seller behavior (MKT1)
# ─────────────────────────────────────────────────────────────────────────────

def test_preview_blank_seller_flag_reaches_generator():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_agent("agent-1", org_id="org-1", full_name="Agent Smith")
        db.add_lead(
            "lead-1", org_id="org-1", owner_name="Agent Smith",
            agent_id="agent-1", kanban_stage="Agent Listing",
        )
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            preview_mode="draft",
            blank_seller=True,
        )
        await service.preview_offer(req, organization_id="org-1")
        assert generator.calls[0]["blank_seller"] is True
    asyncio.run(_run())


def test_real_generator_blanks_seller_when_requested():
    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"owner_name": "Agent Smith", "agent_name": "Agent Smith"},
        contract_type="agent",
        seller_name=None,
        blank_seller=True,
        is_draft=True,
    )
    preamble = html.split("hereinafter called Seller")[0][-600:]
    assert "Agent Smith" not in preamble
    assert "_______________________________" in preamble


def test_non_marketing_draft_preview_keeps_seller_fallback():
    """blank_seller defaults False: the P3 lead-owner fallback is unchanged."""
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1", owner_name="John Smith")
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            preview_mode="draft",
        )
        await service.preview_offer(req, organization_id="org-1")
        assert generator.calls[0]["blank_seller"] is False
    asyncio.run(_run())

    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"owner_name": "John Smith"},
        contract_type="agent",
        is_draft=True,
    )
    preamble = html.split("hereinafter called Seller")[0][-600:]
    assert "John Smith" in preamble


def test_preview_contract_toggles_default_to_current_language():
    async def _run():
        kwargs, _, _ = await _render_call_for(_preview_body())
        assert kwargs["include_emd"] is True
        assert kwargs["buyer_pays_agent_fees"] is True
        assert kwargs["earnest_money_deposit"] == 1000.0
    asyncio.run(_run())


def test_preview_include_emd_false_forces_effective_emd_to_zero():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        db.add_contract_template("agent_purchase_agreement", {"earnest_money": 2500}, org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, documenso_svc=RaisingDocumensoService(), generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            include_emd=False,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        # Off means no deposit in the document, so the org default must not leak
        # into the render/audit payload.
        assert generator.calls[0]["include_emd"] is False
        assert generator.calls[0]["earnest_money_deposit"] == 0.0
    asyncio.run(_run())


def test_preview_agent_fee_toggle_reaches_generator():
    async def _run():
        kwargs, _, _ = await _render_call_for(_preview_body(buyer_pays_agent_fees=False))
        assert kwargs["buyer_pays_agent_fees"] is False
    asyncio.run(_run())


def test_preview_included_items_toggle_and_days_reach_generator():
    async def _run():
        kwargs, _, _ = await _render_call_for(
            _preview_body(include_included_items=False, seller_belongings_days=45)
        )
        assert kwargs["include_included_items"] is False
        assert kwargs["seller_belongings_days"] == 45
    asyncio.run(_run())


def test_real_generator_defaults_preserve_current_emd_and_commission_language():
    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"agent_name": "Ann Agent", "brokerage": "Ann Realty"},
        contract_type="agent",
        is_draft=True,
    )
    assert "Earnest Money Deposit (EMD)" in html
    assert "The EMD is nonrefundable" in html
    assert "Buyer agrees to pay all real estate commissions" in html
    assert "Buyer shall not be responsible for any real estate commissions" not in html
    assert "Included Items & Seller Belongings" in html
    assert "thirty (30) calendar days" in html


def test_real_generator_included_items_toggle_and_days():
    from loi.generator import LOIGenerator

    generator = LOIGenerator()
    base = dict(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"agent_name": "Ann Agent", "brokerage": "Ann Realty"},
        contract_type="agent",
        is_draft=True,
    )

    off = generator.generate_cash_loi(**base, include_included_items=False)
    assert "Included Items & Seller Belongings" not in off
    assert "personal belongings" not in off
    # The AS-IS section must not reference the removed Section I period.
    assert "as provided in Section I" not in off
    assert "AS-IS, WHERE-IS condition" in off

    custom_days = generator.generate_cash_loi(
        **base, include_included_items=True, seller_belongings_days=45
    )
    assert "Included Items & Seller Belongings" in custom_days
    assert "45 calendar days" in custom_days
    assert "45-day period" in custom_days
    assert "said 45 days" in custom_days
    assert "45-day period commencing on the day of close to remove personal belongings as provided in Section I" in custom_days


def test_real_generator_emd_toggle_off_removes_all_emd_language():
    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"agent_name": "Ann Agent", "brokerage": "Ann Realty"},
        contract_type="agent",
        is_draft=True,
        include_emd=False,
    )
    assert "EMD" not in html
    assert "Earnest Money" not in html
    assert "earnest money" not in html
    # The rest of the terms still render.
    assert "II. PURCHASE PRICE" in html
    assert "Right to Cancel" in html
    assert "Buyer Default" in html


def test_real_generator_agent_fee_toggle_off_shifts_fees_to_seller():
    from loi.generator import LOIGenerator

    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"agent_name": "Ann Agent", "brokerage": "Ann Realty"},
        contract_type="agent",
        is_draft=True,
        buyer_pays_agent_fees=False,
    )
    assert "Buyer shall not be responsible for any real estate commissions or agent fees" in html
    assert "Buyer agrees to pay all real estate commissions" not in html
    assert "Buyer agrees to pay all fees, taxes, and commissions" not in html
    assert "paid by Seller" in html
    assert "Buyer agrees to pay all fees, taxes, and closing costs" in html


def test_real_generator_option_toggles_apply_to_creative_and_subject_to():
    from loi.generator import LOIGenerator

    generator = LOIGenerator()
    base = dict(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=150000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"agent_name": "Ann Agent", "brokerage": "Ann Realty"},
        contract_type="agent",
        is_draft=True,
        include_emd=False,
        buyer_pays_agent_fees=False,
    )

    creative = generator.generate_cash_loi(
        **base,
        creative_deal=True,
        down_payment=20000.0,
        amortization_period=30,
    )
    assert "EMD" not in creative
    assert "Earnest Money" not in creative
    assert "Buyer shall not be responsible for any real estate commissions or agent fees" in creative
    assert "The balance of the down payment" in creative

    subto = generator.generate_cash_loi(
        **base,
        subto_deal=True,
        cash_to_seller=5000.0,
        loan_balance=100000.0,
        existing_interest_rate=4.5,
        monthly_payment=1200.0,
    )
    assert "earnest money" not in subto.lower()
    assert "Earnest Money Deposit" not in subto
    assert "Buyer shall not be responsible for any real estate commissions or agent fees" in subto


# ─────────────────────────────────────────────────────────────────────────────
# Send-path idempotency (R-5 / R-6): persist-before-send
# ─────────────────────────────────────────────────────────────────────────────

def test_send_offer_stale_ownership_blocks_provider_dispatch():
    """Ownership change during render is rejected at the live dispatch point."""
    from documenso.service import OfferError

    class MutatingGenerator(FakeGenerator):
        def __init__(self, db, lead_id):
            super().__init__()
            self.db = db
            self.lead_id = lead_id

        def generate_pdf_bytes(self, html_content: str) -> bytes:
            # Simulate an ownership transfer racing the dispatch request.
            self.db.leads[self.lead_id]["opportunity_owner_operator_id"] = "op-2"
            return PDF_BYTES

    async def _run():
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="employee", org_id="org-1")
        db.add_operator("op-2", "bob", role="employee", org_id="org-1")
        db.operators["op-1"]["can_send_official_offers"] = 1
        db.add_lead("lead-1", org_id="org-1")
        db.leads["lead-1"]["opportunity_owner_operator_id"] = "op-1"
        db.leads["lead-1"]["assigned_representative_id"] = "op-1"
        generator = MutatingGenerator(db, "lead-1")
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=generator)
        req = SendOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
        )
        try:
            await service.send_offer(req, organization_id="org-1", operator_id="op-1")
            raise AssertionError("stale ownership must block provider dispatch")
        except OfferError as exc:
            assert exc.status_code == 403
        assert documenso.calls == []
        assert db.leads["lead-1"]["kanban_stage"] == "Ingested"

    asyncio.run(_run())


def test_send_offer_permission_revoked_during_render_blocks_provider():
    class RevokeGenerator(FakeGenerator):
        def __init__(self, db):
            super().__init__()
            self.db = db

        def generate_pdf_bytes(self, html_content: str) -> bytes:
            self.db.operators["op-1"]["can_send_official_offers"] = 0
            return PDF_BYTES

    async def _run():
        from documenso.service import OfferError
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="employee", org_id="org-1")
        db.operators["op-1"]["can_send_official_offers"] = 1
        db.add_lead("lead-1", org_id="org-1", address="100 Correct St")
        db.leads["lead-1"]["opportunity_owner_operator_id"] = "op-1"
        db.leads["lead-1"]["assigned_representative_id"] = "op-1"
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=RevokeGenerator(db))
        req = SendOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
        )
        try:
            await service.send_offer(req, organization_id="org-1", operator_id="op-1")
            raise AssertionError("revoked permission must block dispatch")
        except OfferError as exc:
            assert exc.status_code == 403
        assert documenso.calls == []
        assert db.leads["lead-1"]["kanban_stage"] == "Ingested"

    asyncio.run(_run())


def test_send_offer_advanced_stage_never_regresses_and_address_change_blocks():
    async def _run():
        from documenso.service import OfferError
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1", address="100 Correct St")
        db.leads["lead-1"]["kanban_stage"] = "Under Contract"
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=FakeGenerator())
        req = SendOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
        )
        await service.send_offer(req, organization_id="org-1", operator_id="op-1")
        assert len(documenso.calls) == 1
        assert db.leads["lead-1"]["kanban_stage"] == "Under Contract"

        # Concurrent lead-address change during render fails closed at dispatch.
        db2 = OfferSendDB()
        db2.add_operator("op-2", "alice", role="admin", org_id="org-1")
        db2.add_lead("lead-2", org_id="org-1", address="100 Correct St")
        doc2 = RecordingDocumensoService()

        class AddressChangeGenerator(FakeGenerator):
            def generate_pdf_bytes(self, html_content: str) -> bytes:
                db2.leads["lead-2"]["address"] = "999 Different St"
                return PDF_BYTES

        service2 = OfferService(db2, documenso_svc=doc2, generator=AddressChangeGenerator())
        req2 = SendOfferRequest(
            prospect_or_lead_id="lead-2", dialer_source="prospects",
            purchase_price=150000.0, seller_name="John Smith",
            seller_email="seller@example.com",
        )
        try:
            await service2.send_offer(req2, organization_id="org-1", operator_id="op-2")
            raise AssertionError("address change must block dispatch")
        except OfferError as exc:
            assert exc.status_code == 409
        assert doc2.calls == []
        assert db2.leads["lead-2"]["kanban_stage"] == "Ingested"

    asyncio.run(_run())


def test_send_offer_repeated_dispatch_reuses_persisted_document():
    """A retry with identical inputs must not mint a second envelope."""
    async def _run():
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=generator)
        req = SendOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
        )

        first = await service.send_offer(req, organization_id="org-1", operator_id="op-1")
        second = await service.send_offer(req, organization_id="org-1", operator_id="op-1")

        assert first["document_id"] == "env-1"
        # The retry short-circuits on the idempotency key: same envelope, and the
        # provider is called exactly once.
        assert second["document_id"] == "env-1"
        assert len(documenso.calls) == 1
        assert len(db.documents) == 1
        stored = next(iter(db.documents.values()))
        assert stored["status"] == "sent"
        assert stored["documenso_document_id"] == "env-1"

    asyncio.run(_run())


def test_send_offer_distinct_terms_dispatch_separately():
    """A legitimately different offer still dispatches a fresh envelope."""
    async def _run():
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=generator)

        base = dict(prospect_or_lead_id="lead-1", dialer_source="prospects",
                    seller_name="John Smith", seller_email="seller@example.com")
        await service.send_offer(SendOfferRequest(purchase_price=150000.0, **base),
                                 organization_id="org-1", operator_id="op-1")
        await service.send_offer(SendOfferRequest(purchase_price=160000.0, **base),
                                 organization_id="org-1", operator_id="op-1")

        assert len(documenso.calls) == 2
        assert len(db.documents) == 2

    asyncio.run(_run())


def test_send_offer_contract_modifiers_reach_render_and_payload():
    """The three contract-language toggles and belongings days are rendered
    and recorded on the documents row, so the audit trail matches the PDF."""
    async def _run():
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=generator)

        req = SendOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
            include_emd=False,
            buyer_pays_agent_fees=False,
            include_included_items=False,
            seller_belongings_days=45,
        )
        await service.send_offer(req, organization_id="org-1", operator_id="op-1")

        call = generator.calls[0]
        assert call["include_emd"] is False
        assert call["buyer_pays_agent_fees"] is False
        assert call["include_included_items"] is False
        assert call["seller_belongings_days"] == 45
        assert call["earnest_money_deposit"] == 0.0

        stored = next(iter(db.documents.values()))
        payload = json.loads(stored["payload_json"])
        assert payload["include_emd"] is False
        assert payload["buyer_pays_agent_fees"] is False
        assert payload["include_included_items"] is False
        assert payload["seller_belongings_days"] == 45
        assert payload["kind"] == "envelope"

    asyncio.run(_run())


def test_send_offer_modifier_only_change_dispatches_separately():
    """Changing only a contract modifier is a different document: it must not
    be swallowed by the idempotency key of the earlier envelope."""
    async def _run():
        db = OfferSendDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        documenso = RecordingDocumensoService()
        service = OfferService(db, documenso_svc=documenso, generator=generator)

        base = dict(
            prospect_or_lead_id="lead-1",
            dialer_source="agents",
            purchase_price=150000.0,
            seller_name="John Smith",
            seller_email="seller@example.com",
        )
        await service.send_offer(
            SendOfferRequest(include_emd=True, **base),
            organization_id="org-1", operator_id="op-1",
        )
        await service.send_offer(
            SendOfferRequest(include_emd=False, **base),
            organization_id="org-1", operator_id="op-1",
        )

        assert len(documenso.calls) == 2
        assert len(db.documents) == 2

    asyncio.run(_run())
