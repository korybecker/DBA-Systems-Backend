"""
backend/test_contract_archive.py

Tests for the signed-contract archive + Gatekeeper read path:

  1. The Documenso completion webhook archives the signed PDF into R2 under
     the tenant-aware key
       organizations/{org_id}/leads/{lead_id}/contracts/signed_purchase_agreement_{deal_type}.pdf
     for every deal type (dts, dta, creative, novation).
  2. Archiving is idempotent across webhook redeliveries.
  3. NULL-org document rows fall back to DEFAULT_ORG_ID; documents without a
     lead_id are skipped (not failed) and never fail the webhook ACK.
  4. A Documenso download failure is swallowed so the webhook still ACKs 200
     and the row stays unarchived for a later reconciliation pass.
  5. GET /api/documents/{id}/pdf (the Gatekeeper) returns 200 +
     application/pdf for same-org archived documents, identical RFC 7807 404s
     for nonexistent and cross-org documents, 409 for unarchived, 401
     unauthenticated, and 404 when the archived object was deleted from R2.

Sync wrappers over asyncio.run so the suite runs under plain pytest (no
pytest-asyncio dependency), matching the backend test convention.

Run: pytest backend/test_contract_archive.py
"""
import asyncio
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
# WeasyPrint's native libs (libpango) are absent on Windows dev boxes. These
# tests never render HTML, so stub the import before the module graph loads.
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
from core.models import DEFAULT_ORG_ID
from core.storage import R2Storage
import documents.router as documents_router_module
from documents.router import router as documents_router
from documenso.service import OfferService

PDF_BYTES = b"%PDF-1.4 fake signed contract bytes"


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in (pool API: fetch/fetchrow/fetchval/execute)
# ─────────────────────────────────────────────────────────────────────────────

def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


class MockDB:
    def __init__(self):
        self.operators = {}
        self.documents = {}
        self.document_events = []
        self.leads = {}
        self.lead_stage_history = []

    def add_operator(self, op_id, username, role="admin", org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "role": role,
            "organization_id": org_id, "is_active": 1,
            "first_name": "Test", "last_name": "User", "email": f"{username}@example.com",
            "prospect_dialer_access": 1, "agent_dialer_access": 1, "deleted_at": None,
        }

    def add_document(self, doc_id, *, org_id, lead_id, template_key, status="sent",
                     documenso_document_id=None, pdf_storage_key=None):
        self.documents[doc_id] = {
            "id": doc_id, "organization_id": org_id, "lead_id": lead_id,
            "agent_id": None, "kind": "envelope", "template_key": template_key,
            "title": f"Offer — {lead_id}", "status": status,
            "documenso_document_id": documenso_document_id,
            "pdf_storage_key": pdf_storage_key,
            "created_by": None, "payload_json": None, "recipient_json": None,
            "created_at": _now(), "updated_at": _now(),
            "viewed_at": None, "completed_at": None, "deleted_at": None,
        }

    def add_lead(self, lead_id, *, org_id="org-1", kanban_stage="Offer Submitted",
                 documenso_document_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id, "kanban_stage": kanban_stage,
            "documenso_document_id": documenso_document_id,
            "contract_signed_at": None, "updated_at": _now(), "deleted_at": None,
        }

    # ── query emulation ─────────────────────────────────────────────────────

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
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
        # documenso.service completed branch lead-by-envelope lookup
        if "FROM leads WHERE documenso_document_id" in q:
            for lead in self.leads.values():
                if lead.get("documenso_document_id") == params[0] and lead.get("deleted_at") is None:
                    return dict(lead)
            return None
        # documenso completion compare-and-swap (RETURNING id)
        if "UPDATE leads" in q and "SET kanban_stage = 'Under Contract'" in q and "RETURNING id" in q:
            lead = self.leads.get(params[0])
            if (not lead or lead.get("deleted_at") is not None
                    or lead.get("kanban_stage") != params[2]):
                return None
            lead["kanban_stage"] = "Under Contract"
            lead["contract_signed_at"] = lead.get("contract_signed_at") or params[1]
            lead["updated_at"] = params[1]
            return {"id": lead["id"]}
        # archive org resolution from the lead
        if "SELECT organization_id FROM leads WHERE" in q:
            lead = self.leads.get(params[0])
            if not lead or lead.get("deleted_at") is not None:
                return None
            return {"organization_id": lead.get("organization_id")}
        # documenso completion contract-archive attribution (Phase 4F):
        # resolve the envelope document creator/tenant before recording the
        # acquisition_contract_secured contribution.
        if "SELECT id, created_by, organization_id FROM documents WHERE documenso_document_id" in q:
            for doc in self.documents.values():
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None:
                    return {
                        "id": doc["id"],
                        "created_by": doc.get("created_by"),
                        "organization_id": doc.get("organization_id"),
                    }
            return None
        # documents.service.get_document_by_id (org-scoped)
        if "FROM documents WHERE id = $1" in q:
            doc = self.documents.get(params[0])
            if not doc or doc.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and doc.get("organization_id") != params[1]:
                return None
            return dict(doc)
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {' '.join(query.split())}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # webhook mirror id scan
        if "SELECT id FROM documents WHERE documenso_document_id" in q:
            return [
                {"id": doc_id}
                for doc_id, doc in self.documents.items()
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None
            ]
        # archive full-row scan
        if "SELECT * FROM documents WHERE documenso_document_id" in q:
            return [
                dict(doc)
                for doc in self.documents.values()
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        # webhook status mirror
        if q.startswith("UPDATE documents SET status"):
            matched = [
                doc_id for doc_id, doc in self.documents.items()
                if doc.get("documenso_document_id") == params[0] and doc.get("deleted_at") is None
            ]
            for doc_id in matched:
                self.documents[doc_id]["status"] = "completed"
                self.documents[doc_id]["completed_at"] = params[1]
                self.documents[doc_id]["updated_at"] = params[1]
            return f"UPDATE {len(matched)}"
        # archive key stamp (guarded on pdf_storage_key IS NULL)
        if q.startswith("UPDATE documents SET pdf_storage_key"):
            doc = self.documents.get(params[2])
            if doc and doc.get("pdf_storage_key") is None and doc.get("deleted_at") is None:
                doc["pdf_storage_key"] = params[0]
                doc["updated_at"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        # webhook lead promotion
        if q.startswith("UPDATE leads SET kanban_stage"):
            for lead in self.leads.values():
                if lead.get("documenso_document_id") == params[1] and lead.get("deleted_at") is None:
                    lead["kanban_stage"] = "Under Contract"
                    lead["contract_signed_at"] = params[0]
                    lead["updated_at"] = params[0]
            return "UPDATE 1"
        # repeated completion: refresh the signed-at ratchet only
        if q.startswith("UPDATE leads SET contract_signed_at = COALESCE"):
            lead = self.leads.get(params[0])
            if lead and lead.get("deleted_at") is None:
                lead["contract_signed_at"] = lead.get("contract_signed_at") or params[1]
                lead["updated_at"] = params[1]
            return "UPDATE 1"
        if q.startswith("INSERT INTO document_events"):
            self.document_events.append({
                "id": params[0], "document_id": params[1], "event_type": params[2],
                "actor": params[3], "meta_json": params[4] if len(params) > 4 else None,
                "created_at": params[-1],
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO lead_stage_history"):
            # webhook SQL inlines to_stage/operator_id: params are
            # (id, lead_id, from_stage, changed_at)
            self.lead_stage_history.append({
                "id": params[0], "lead_id": params[1], "from_stage": params[2],
                "to_stage": "Under Contract", "operator_id": None, "changed_at": params[-1],
            })
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")


# ─────────────────────────────────────────────────────────────────────────────
# Fakes
# ─────────────────────────────────────────────────────────────────────────────

class FakeDocumensoService:
    """Records download calls; returns deterministic bytes or fails on demand."""

    def __init__(self, payload: bytes = PDF_BYTES, fail_download: bool = False):
        self.payload = payload
        self.fail_download = fail_download
        self.downloaded = []

    async def download_completed_pdf(self, document_id: str) -> bytes:
        if self.fail_download:
            raise RuntimeError("Signature provider download failed.")
        self.downloaded.append(document_id)
        return self.payload


class FakeStorage(R2Storage):
    """Mock-mode R2Storage that also logs every put for assertions."""

    def __init__(self):
        super().__init__(force_mock=True)
        self.put_keys = []

    async def put_object(self, key: str, body: bytes, content_type: str = "application/pdf") -> None:
        self.put_keys.append(key)
        await super().put_object(key, body, content_type)


def make_webhook(document_id: str) -> dict:
    return {"event": "document.completed", "data": {"id": document_id, "status": "COMPLETED"}}


def _auth_header(username: str) -> dict:
    return {"Authorization": f"Bearer {AuthService.create_access_token(subject=username)}"}


# ─────────────────────────────────────────────────────────────────────────────
# Archive-on-completion (webhook) tests
# ─────────────────────────────────────────────────────────────────────────────

async def _test_webhook_archives_signed_contract_with_tenant_key():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_lead("lead-1", org_id="org-1", documenso_document_id="doc-1")
    db.add_document("d-1", org_id="org-1", lead_id="lead-1",
                    template_key="dts_purchase_agreement",
                    documenso_document_id="doc-1")

    storage = FakeStorage()
    documenso = FakeDocumensoService()
    service = OfferService(db, documenso_svc=documenso, storage=storage)

    await service.handle_webhook(make_webhook("doc-1"))

    expected_key = "organizations/org-1/leads/lead-1/contracts/signed_purchase_agreement_dts.pdf"
    assert storage.put_keys == [expected_key]
    assert db.documents["d-1"]["pdf_storage_key"] == expected_key
    assert db.documents["d-1"]["status"] == "completed"
    assert db.leads["lead-1"]["kanban_stage"] == "Under Contract"
    # audit rows: status mirror + archive transition
    assert any(e["actor"] == "system:archive" for e in db.document_events)
    assert documenso.downloaded == ["doc-1"]


async def _test_webhook_archives_every_deal_type(template_key, expected_deal_type):
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_lead("lead-9", org_id="org-1", documenso_document_id="doc-9")
    db.add_document("d-9", org_id="org-1", lead_id="lead-9",
                    template_key=template_key, documenso_document_id="doc-9")

    storage = FakeStorage()
    service = OfferService(db, documenso_svc=FakeDocumensoService(), storage=storage)

    await service.handle_webhook(make_webhook("doc-9"))

    expected_key = (
        f"organizations/org-1/leads/lead-9/contracts/"
        f"signed_purchase_agreement_{expected_deal_type}.pdf"
    )
    assert storage.put_keys == [expected_key]


async def _test_archive_is_idempotent_across_webhook_redelivery():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_lead("lead-1", org_id="org-1", documenso_document_id="doc-1")
    db.add_document("d-1", org_id="org-1", lead_id="lead-1",
                    template_key="novation_agreement", documenso_document_id="doc-1")

    storage = FakeStorage()
    service = OfferService(db, documenso_svc=FakeDocumensoService(), storage=storage)

    await service.handle_webhook(make_webhook("doc-1"))
    await service.handle_webhook(make_webhook("doc-1"))

    expected_key = "organizations/org-1/leads/lead-1/contracts/signed_purchase_agreement_novation.pdf"
    # exactly one upload: the second delivery finds pdf_storage_key already set
    assert storage.put_keys == [expected_key]
    assert db.documents["d-1"]["pdf_storage_key"] == expected_key


async def _test_null_org_document_falls_back_to_default_org():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    # Both the document and its lead carry no org (legacy/NULL-org rows) —
    # only then does the archive fall back to DEFAULT_ORG_ID.
    db.add_lead("lead-1", org_id=None, documenso_document_id="doc-1")
    db.add_document("d-1", org_id=None, lead_id="lead-1",
                    template_key="agent_purchase_agreement", documenso_document_id="doc-1")

    storage = FakeStorage()
    service = OfferService(db, documenso_svc=FakeDocumensoService(), storage=storage)

    await service.handle_webhook(make_webhook("doc-1"))

    expected_key = (
        f"organizations/{DEFAULT_ORG_ID}/leads/lead-1/contracts/"
        f"signed_purchase_agreement_dta.pdf"
    )
    assert storage.put_keys == [expected_key]


async def _test_document_without_lead_id_is_skipped_not_failed():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    # lead_id NULL — cannot build the tenant key
    db.add_document("d-1", org_id="org-1", lead_id=None,
                    template_key="dts_purchase_agreement", documenso_document_id="doc-1")

    storage = FakeStorage()
    documenso = FakeDocumensoService()
    service = OfferService(db, documenso_svc=documenso, storage=storage)

    # must not raise — the webhook ACK is preserved
    await service.handle_webhook(make_webhook("doc-1"))

    assert storage.put_keys == []
    assert documenso.downloaded == []


async def _test_download_failure_does_not_fail_webhook():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_lead("lead-1", org_id="org-1", documenso_document_id="doc-1")
    db.add_document("d-1", org_id="org-1", lead_id="lead-1",
                    template_key="dts_purchase_agreement", documenso_document_id="doc-1")

    storage = FakeStorage()
    documenso = FakeDocumensoService(fail_download=True)
    service = OfferService(db, documenso_svc=documenso, storage=storage)

    await service.handle_webhook(make_webhook("doc-1"))

    # lead still promoted; archive left for reconciliation
    assert db.leads["lead-1"]["kanban_stage"] == "Under Contract"
    assert storage.put_keys == []
    assert db.documents["d-1"]["pdf_storage_key"] is None


def _make_gatekeeper_env(monkeypatch):
    """Mount the documents router on an app with a seeded MockDB."""
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_operator("op-2", "bob", role="admin", org_id="org-2")
    db.add_lead("lead-1", org_id="org-1", documenso_document_id="doc-1")
    db.add_document("d-1", org_id="org-1", lead_id="lead-1",
                    template_key="dts_purchase_agreement", status="completed",
                    documenso_document_id="doc-1",
                    pdf_storage_key="organizations/org-1/leads/lead-1/contracts/signed_purchase_agreement_dts.pdf")

    storage = FakeStorage()
    storage._memory[
        "organizations/org-1/leads/lead-1/contracts/signed_purchase_agreement_dts.pdf"
    ] = PDF_BYTES

    monkeypatch.setattr(documents_router_module, "get_storage", lambda: storage)

    app = FastAPI()
    app.include_router(documents_router)
    app.state.db = db
    return app, db, storage


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_webhook_archives_signed_contract_with_tenant_key():
    asyncio.run(_test_webhook_archives_signed_contract_with_tenant_key())


def test_webhook_archives_dts_deal_type():
    asyncio.run(_test_webhook_archives_every_deal_type("dts_purchase_agreement", "dts"))


def test_webhook_archives_dta_deal_type():
    asyncio.run(_test_webhook_archives_every_deal_type("agent_purchase_agreement", "dta"))


def test_webhook_archives_creative_deal_type():
    asyncio.run(_test_webhook_archives_every_deal_type("creative_agent_agreement", "creative"))


def test_webhook_archives_novation_deal_type():
    asyncio.run(_test_webhook_archives_every_deal_type("novation_agreement", "novation"))


def test_webhook_archives_cash_loi_as_dts():
    asyncio.run(_test_webhook_archives_every_deal_type("cash_purchase_agreement", "dts"))


def test_archive_is_idempotent_across_webhook_redelivery():
    asyncio.run(_test_archive_is_idempotent_across_webhook_redelivery())


def test_null_org_document_falls_back_to_default_org():
    asyncio.run(_test_null_org_document_falls_back_to_default_org())


def test_document_without_lead_id_is_skipped_not_failed():
    asyncio.run(_test_document_without_lead_id_is_skipped_not_failed())


def test_download_failure_does_not_fail_webhook():
    asyncio.run(_test_download_failure_does_not_fail_webhook())


# ── Gatekeeper read endpoint tests (sync, TestClient) ──────────────────────

def test_gatekeeper_requires_auth(monkeypatch):
    app, _, _ = _make_gatekeeper_env(monkeypatch)
    res = TestClient(app).get("/api/documents/d-1/pdf")
    assert res.status_code == 401
    assert res.json()["detail"]["type"].endswith("/errors/auth-failed")


def test_gatekeeper_serves_archived_pdf(monkeypatch):
    app, _, _ = _make_gatekeeper_env(monkeypatch)
    res = TestClient(app).get("/api/documents/d-1/pdf", headers=_auth_header("alice"))
    assert res.status_code == 200
    assert res.headers["content-type"].startswith("application/pdf")
    assert res.content == PDF_BYTES


def test_gatekeeper_404_for_nonexistent_document(monkeypatch):
    app, _, _ = _make_gatekeeper_env(monkeypatch)
    res = TestClient(app).get("/api/documents/nope/pdf", headers=_auth_header("alice"))
    assert res.status_code == 404
    assert res.json()["detail"]["type"].endswith("/errors/not-found")


def test_gatekeeper_404_for_cross_org_document(monkeypatch):
    app, _, _ = _make_gatekeeper_env(monkeypatch)
    # bob belongs to org-2; d-1 belongs to org-1 — identical 404 shape
    res = TestClient(app).get("/api/documents/d-1/pdf", headers=_auth_header("bob"))
    assert res.status_code == 404
    body = res.json()["detail"]
    assert body["type"].endswith("/errors/not-found")
    assert body["detail"] == "Document 'd-1' does not exist."


def test_gatekeeper_409_for_unarchived_document(monkeypatch):
    app, db, _ = _make_gatekeeper_env(monkeypatch)
    db.add_document("d-2", org_id="org-1", lead_id="lead-1",
                    template_key="dts_purchase_agreement", status="completed",
                    documenso_document_id="doc-1")
    res = TestClient(app).get("/api/documents/d-2/pdf", headers=_auth_header("alice"))
    assert res.status_code == 409
    assert res.json()["detail"]["type"].endswith("/errors/conflict")


def test_gatekeeper_404_when_object_missing_from_store(monkeypatch):
    app, db, _ = _make_gatekeeper_env(monkeypatch)
    # row points at an archived key, but the object was removed from the bucket
    db.add_document("d-3", org_id="org-1", lead_id="lead-1",
                    template_key="dts_purchase_agreement", status="completed",
                    documenso_document_id="doc-1",
                    pdf_storage_key="organizations/org-1/leads/lead-1/contracts/signed_purchase_agreement_missing.pdf")
    res = TestClient(app).get("/api/documents/d-3/pdf", headers=_auth_header("alice"))
    assert res.status_code == 404
    assert res.json()["detail"]["type"].endswith("/errors/not-found")
