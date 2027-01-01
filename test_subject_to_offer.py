# backend/test_subject_to_offer.py

"""
Subject-To (existing-financing) contract tests.

  1. Template selection: `subto_deal` renders the subject_to_agreement for both
     the agent and direct-to-seller flows (the seller's existing mortgage stays
     in place either way).
  2. Schema validation: the core existing-mortgage economics (cash to seller,
     loan balance, interest rate, monthly PITI) are required when subto_deal is
     on -> 422 before any render.
  3. POST /api/documenso/template-source resolves subject_to_agreement so the
     per-generation editor seeds from the correct base (manager/admin only).
  4. The rendered subject_to_agreement carries the operative Sub-To language:
     "SUBJECT TO" (not an assumption) and a due-on-sale acknowledgment.
  5. The template is registered in the documents vocabulary mirrors.
  6. property_address overrides the record-derived address in entity mode, so
     an operator-selected agent listing becomes the contract address.

The MockDB.execute() raises on ANY write — the preview/resolve paths must stay
read-only. A WeasyPrint stub is installed because the native libs are absent on
Windows dev boxes.

Run: pytest backend/test_subject_to_offer.py
"""
import asyncio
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

from fastapi import FastAPI
from fastapi.testclient import TestClient

# WeasyPrint's native libs (libpango) are absent on Windows dev boxes — stub it
# before loi.generator is imported so the module loads.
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
from documenso.router import router as documenso_router
from documenso.schemas import PreviewOfferRequest
from documenso.service import OfferError, OfferService
from documents.schemas import TEMPLATE_KEY_TO_DEAL_TYPE, VALID_TEMPLATE_KEYS
from loi.generator import LOIGenerator

PDF_BYTES = b"%PDF-1.4 subject-to contract bytes"

SUBT0_TERMS = {
    "subto_deal": True,
    "cash_to_seller": 10000.0,
    "loan_balance": 180000.0,
    "existing_interest_rate": 3.5,
    "monthly_payment": 1400.0,
    "arrears_amount": 2500.0,
    "loan_servicer": "Acme Servicing",
    "loan_number": "LN-123456",
}


class MockDB:
    """Read-only stand-in: any execute() is a resolution-path violation."""

    def __init__(self):
        self.operators = {}
        self.leads = {}
        self.agents = {}
        self.contract_templates = {}

    def add_operator(self, op_id, username, role="admin", org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "role": role,
            "organization_id": org_id, "is_active": 1,
            "first_name": "Test", "last_name": "User",
            "email": f"{username}@example.com",
            "prospect_dialer_access": 1, "agent_dialer_access": 1, "deleted_at": None,
        }

    def add_lead(self, lead_id, *, org_id="org-1", owner_name="John Smith",
                 owner_email="seller@example.com", address="123 Main St, Nashville, TN 37201",
                 agent_id=None, kanban_stage="Ingested"):
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id, "owner_name": owner_name,
            "owner_email": owner_email, "address": address, "agent_id": agent_id,
            "kanban_stage": kanban_stage, "created_at": "now", "updated_at": "now",
            "deleted_at": None,
        }

    def add_agent(self, agent_id, *, org_id="org-1", full_name="Jane Agent",
                  email="agent@brokerage.com", office_address="456 Commercial Ave, Nashville, TN 37203"):
        self.agents[agent_id] = {
            "id": agent_id, "organization_id": org_id, "full_name": full_name,
            "email": email, "office_address": office_address, "deleted_at": None,
        }

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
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
        if "SELECT * FROM leads WHERE id = $1" in q:
            lead = self.leads.get(params[0])
            if not lead or lead.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and lead.get("organization_id") != params[1]:
                return None
            return dict(lead)
        if "SELECT * FROM agents WHERE id = $1" in q:
            agent = self.agents.get(params[0])
            if not agent or agent.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and agent.get("organization_id") != params[1]:
                return None
            return dict(agent)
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
        if "SELECT defaults_json FROM contract_templates" in q:
            entry = self.contract_templates.get(params[0])
            if entry is None:
                return None
            row_org, defaults = entry
            if row_org == (params[1] if len(params) > 1 else None):
                return {"defaults_json": json.dumps(defaults)}
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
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
            if "LIMIT 2" in q:
                rows = rows[:2]
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {' '.join(query.split())}")

    async def execute(self, query, *params):
        raise AssertionError(
            "Subject-to resolution path performed a WRITE — it must stay read-only: "
            + " ".join(query.split())
        )


class FakeGenerator:
    """Records render kwargs; returns stub HTML + PDF bytes."""

    def __init__(self):
        self.calls = []

    def validate_template_source(self, source: str) -> None:
        pass

    def generate_cash_loi(self, **kwargs) -> str:
        self.calls.append(kwargs)
        return "<html><body>subject-to render</body></html>"

    def generate_pdf_bytes(self, html_content: str) -> bytes:
        return PDF_BYTES

    def extract_placeholder_positions(self, pdf_bytes: bytes):
        return {}


def _auth_header(username: str) -> dict:
    return {"Authorization": f"Bearer {AuthService.create_access_token(subject=username)}"}


def _make_env():
    db = MockDB()
    db.add_operator("op-1", "alice", role="admin", org_id="org-1")
    db.add_operator("op-2", "mgr", role="manager", org_id="org-1")
    db.add_lead("lead-1", org_id="org-1")
    db.add_agent("agent-1", org_id="org-1")
    app = FastAPI()
    app.include_router(documenso_router)
    app.state.db = db
    return app, db


# ─────────────────────────────────────────────────────────────────────────────
# Template selection
# ─────────────────────────────────────────────────────────────────────────────

def test_select_template_name_prefers_subject_to_for_both_flows():
    for contract_type in ("agent", "dts"):
        assert LOIGenerator.select_template_name(contract_type, subto_deal=True) == "subject_to_agreement.html"
        # Without the flag, the existing defaults are unchanged.
        assert LOIGenerator.select_template_name(contract_type) in (
            "agent_purchase_agreement.html", "dts_purchase_agreement.html",
        )


def test_template_key_registered_in_documents_vocabulary():
    assert "subject_to_agreement" in VALID_TEMPLATE_KEYS
    assert TEMPLATE_KEY_TO_DEAL_TYPE["subject_to_agreement"] == "subto"


# ─────────────────────────────────────────────────────────────────────────────
# Schema validation
# ─────────────────────────────────────────────────────────────────────────────

def test_preview_subto_missing_core_terms_returns_422():
    app, _ = _make_env()
    body = {
        "prospect_or_lead_id": "lead-1",
        "dialer_source": "prospects",
        "purchase_price": 200000.0,
        "subto_deal": True,
        "cash_to_seller": 5000.0,
        # loan_balance / existing_interest_rate / monthly_payment omitted
        "preview_mode": "official",
    }
    res = TestClient(app).post(
        "/api/documenso/preview-offer", json=body, headers=_auth_header("alice")
    )
    assert res.status_code == 422
    data = res.json()
    detail = data.get("detail") if isinstance(data.get("detail"), list) else []
    errors = data.get("errors") or detail
    assert any("loan_balance" in str(e) for e in errors)


def test_preview_subto_renders_and_writes_nothing():
    app, db = _make_env()
    body = {
        "prospect_or_lead_id": "lead-1",
        "dialer_source": "prospects",
        "purchase_price": 200000.0,
        **SUBT0_TERMS,
        "preview_mode": "official",
    }
    leads_before = dict(db.leads)
    res = TestClient(app).post(
        "/api/documenso/preview-offer", json=body, headers=_auth_header("alice")
    )
    assert res.status_code == 200
    assert res.content.startswith(b"%PDF")
    # zero side effects
    assert db.leads == leads_before


# ─────────────────────────────────────────────────────────────────────────────
# template-source endpoint resolves the subject-to base
# ─────────────────────────────────────────────────────────────────────────────

def test_template_source_subto_selects_subject_to_template():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/template-source",
        json={"dialer_source": "prospects", "subto_deal": True},
        headers=_auth_header("mgr"),
    )
    assert res.status_code == 200
    body = res.json()
    assert body["template_key"] == "subject_to_agreement"
    assert "SUBJECT TO" in body["html_content"]
    assert "due-on-sale" in body["html_content"]


# ─────────────────────────────────────────────────────────────────────────────
# Rendered contract contains the operative Sub-To language + disclosed terms
# ─────────────────────────────────────────────────────────────────────────────

def test_subject_to_template_renders_terms_and_disclosures():
    html = LOIGenerator().generate_cash_loi(
        lead_id="lead-1",
        address="123 Main St, Nashville, TN 37201",
        purchase_price=200000.0,
        earnest_money_deposit=1000.0,
        closing_date="30 Days from Execution",
        due_diligence_days=14,
        lead_data={"owner_name": "John Smith", "address": "123 Main St, Nashville, TN 37201"},
        contract_type="agent",
        seller_name="John Smith",
        require_agent_signature=False,
        is_draft=True,
        subto_deal=True,
        **{k: v for k, v in SUBT0_TERMS.items() if k != "subto_deal"},
    )
    assert "SUBJECT TO" in html
    assert "not assuming" in html.lower()
    assert "due-on-sale" in html
    assert "Acme Servicing" in html          # loan_servicer rendered
    assert "LN-123456" in html               # loan_number rendered
    assert "3.5" in html                     # existing_interest_rate rendered
    assert "$1,400.00" in html               # monthly PITI rendered
    assert "$180,000.00" in html             # loan balance rendered
    assert "$2,500.00" in html               # arrears rendered


# ─────────────────────────────────────────────────────────────────────────────
# property_address override in entity mode (agent listing selection)
# ─────────────────────────────────────────────────────────────────────────────

def test_property_address_override_on_agent_record():
    async def _run():
        db = MockDB()
        db.add_agent("agent-1", org_id="org-1")
        service = OfferService(db, generator=FakeGenerator())
        _, lead_data, contract_type = await service.resolve_preview_context(
            "agent-1", "agents", "seller@example.com",
            organization_id="org-1",
            property_address="999 Listing Ave, Nashville, TN 37205",
        )
        assert contract_type == "agent"
        assert lead_data["address"] == "999 Listing Ave, Nashville, TN 37205"

    asyncio.run(_run())


def test_property_address_conflict_on_explicit_lead_is_rejected():
    async def _run():
        db = MockDB()
        db.add_lead("lead-1", org_id="org-1", address="123 Main St, Nashville, TN 37201")
        service = OfferService(db, generator=FakeGenerator())
        try:
            await service.resolve_preview_context(
                "lead-1", "agents", "seller@example.com",
                organization_id="org-1",
                property_address="999 Listing Ave, Nashville, TN 37205",
            )
            raise AssertionError("contradictory property identity must be rejected")
        except OfferError as exc:
            assert exc.status_code == 409
        # Matching address remains accepted.
        _, lead_data, _ = await service.resolve_preview_context(
            "lead-1", "agents", "seller@example.com",
            organization_id="org-1",
            property_address="123 Main St, Nashville, TN 37201",
        )
        assert lead_data["address"] == "123 Main St, Nashville, TN 37201"

    asyncio.run(_run())


def test_subto_terms_reach_the_generator():
    async def _run():
        db = MockDB()
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=200000.0,
            preview_mode="official",
            **SUBT0_TERMS,
        )
        await service.preview_offer(req, organization_id="org-1")
        call = generator.calls[0]
        assert call["subto_deal"] is True
        assert call["loan_balance"] == 180000.0
        assert call["monthly_payment"] == 1400.0
        assert call["existing_interest_rate"] == 3.5
        assert call["arrears_amount"] == 2500.0
        assert call["loan_servicer"] == "Acme Servicing"
        assert call["loan_number"] == "LN-123456"
        assert call["cash_to_seller"] == 10000.0

    asyncio.run(_run())
