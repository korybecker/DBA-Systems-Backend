# backend/test_offer_custom_document.py

"""
Tests for per-generation document customization on the offer paths:

  1. POST /api/documenso/template-source seeds the editor with the UNTOUCHED
     base template (manager/admin only; 401 unauthenticated, 403 employee).
  2. `custom_html` (an operator-edited copy of the base template) is rendered
     from string at generation time — the base template file is never written.
  3. Manual-entry mode: no lead/agent id → render purely from operator input
     with ZERO DB reads/writes for resolution (lead_id None).
  4. `custom_html` is a manager/admin capability: an employee request carrying
     it is rejected 403 before any render.
  5. Invalid custom Jinja/HTML is rejected 422, not a 500 at PDF time.

MockDB.execute() raises on ANY write — the preview path must stay read-only.

Run: pytest backend/test_offer_custom_document.py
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

from fastapi import FastAPI
from fastapi.testclient import TestClient

# WeasyPrint's native libs are absent on Windows dev boxes — stub it before
# loi.generator is imported so the module loads. The render pass is never the
# subject of these tests (custom_html is captured at the generator boundary).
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
from documenso.service import OfferService

PDF_BYTES = b"%PDF-1.4 custom document bytes"


class MockDB:
    """Read-only stand-in: execute() is a preview-path violation."""

    def __init__(self):
        self.operators = {}
        self.leads = {}
        self.contract_templates = {}

    def add_operator(self, op_id, username, role="admin", org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "role": role,
            "organization_id": org_id, "is_active": 1,
            "first_name": "Test", "last_name": "User", "email": f"{username}@example.com",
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
        if "SELECT defaults_json FROM contract_templates" in q:
            entry = self.contract_templates.get(params[0])
            if entry is None:
                return None
            row_org, defaults = entry
            if row_org == (params[1] if len(params) > 1 else None):
                import json
                return {"defaults_json": json.dumps(defaults)}
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        raise AssertionError(f"Unexpected fetch: {' '.join(query.split())}")

    async def fetchval(self, query, *params):
        raise AssertionError(f"Unexpected fetchval: {' '.join(query.split())}")

    async def execute(self, query, *params):
        raise AssertionError(
            "Custom-document path performed a WRITE — it must stay read-only: "
            + " ".join(query.split())
        )


class FakeGenerator:
    """Captures the render kwargs; records validation calls."""

    def __init__(self):
        self.calls = []
        self.validated = []

    def validate_template_source(self, source: str) -> None:
        self.validated.append(source)

    def generate_cash_loi(self, **kwargs) -> str:
        self.calls.append(kwargs)
        return "<html><body>custom render</body></html>"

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
    db.add_operator("op-3", "emp", role="employee", org_id="org-1")
    db.add_lead("lead-1", org_id="org-1")
    app = FastAPI()
    app.include_router(documenso_router)
    app.state.db = db
    return app, db


# ─────────────────────────────────────────────────────────────────────────────
# template-source endpoint
# ─────────────────────────────────────────────────────────────────────────────

def test_template_source_requires_auth():
    app, _ = _make_env()
    res = TestClient(app).post("/api/documenso/template-source", json={"dialer_source": "prospects"})
    assert res.status_code == 401


def test_template_source_forbidden_for_employee():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/template-source",
        json={"dialer_source": "prospects"},
        headers=_auth_header("emp"),
    )
    assert res.status_code == 403
    assert res.json()["detail"]["type"].endswith("/errors/forbidden")


def test_template_source_returns_untouched_base_html_for_admin():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/template-source",
        json={"dialer_source": "prospects"},
        headers=_auth_header("alice"),
    )
    assert res.status_code == 200
    body = res.json()
    assert body["template_key"] == "dts_purchase_agreement"
    assert "<!DOCTYPE html>" in body["html_content"]
    # The base source still carries its Jinja variables + raw token blocks.
    assert "{{" in body["html_content"]


def test_template_source_agent_creative_selects_creative_template():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/template-source",
        json={"dialer_source": "agents", "creative_deal": True},
        headers=_auth_header("mgr"),
    )
    assert res.status_code == 200
    assert res.json()["template_key"] == "creative_agent_agreement"


# ─────────────────────────────────────────────────────────────────────────────
# Manual-entry mode (no entity) + custom_html capability
# ─────────────────────────────────────────────────────────────────────────────

def test_preview_manual_entry_without_entity_writes_nothing():
    app, db = _make_env()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json={
            "dialer_source": "prospects",
            "purchase_price": 150000.0,
            "seller_name": "Manual Seller",
            "seller_email": "manual@example.com",
            "property_address": "789 Manual Rd, Nashville, TN 37201",
            "preview_mode": "official",
        },
        headers=_auth_header("alice"),
    )
    assert res.status_code == 200
    assert res.content.startswith(b"%PDF")
    # No lead row was created and nothing was written (MockDB.execute raises).
    assert set(db.leads.keys()) == {"lead-1"}


def test_custom_html_forbidden_for_employee():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json={
            "prospect_or_lead_id": "lead-1",
            "dialer_source": "prospects",
            "purchase_price": 150000.0,
            "custom_html": "<html><body>edited</body></html>",
            "preview_mode": "official",
        },
        headers=_auth_header("emp"),
    )
    assert res.status_code == 403
    assert res.json()["detail"]["type"].endswith("/errors/forbidden")


def test_custom_html_invalid_jinja_returns_422():
    app, _ = _make_env()
    res = TestClient(app).post(
        "/api/documenso/preview-offer",
        json={
            "prospect_or_lead_id": "lead-1",
            "dialer_source": "prospects",
            "purchase_price": 150000.0,
            "custom_html": "{% if broken %}<p>no end tag</p>",
            "preview_mode": "official",
        },
        headers=_auth_header("alice"),
    )
    assert res.status_code == 422
    assert res.json()["detail"]["type"].endswith("/errors/validation")


# ─────────────────────────────────────────────────────────────────────────────
# Service-level: custom_html reaches the generator as html_override
# ─────────────────────────────────────────────────────────────────────────────

def test_custom_html_passed_to_generator_as_html_override():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, generator=generator)
        custom = "<html><body>my edited clause</body></html>"
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            custom_html=custom,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        assert generator.validated == [custom]
        assert generator.calls[0]["html_override"] == custom

    asyncio.run(_run())


def test_no_custom_html_renders_base_template():
    async def _run():
        db = MockDB()
        db.add_operator("op-1", "alice", role="admin", org_id="org-1")
        db.add_lead("lead-1", org_id="org-1")
        generator = FakeGenerator()
        service = OfferService(db, generator=generator)
        req = PreviewOfferRequest(
            prospect_or_lead_id="lead-1",
            dialer_source="prospects",
            purchase_price=150000.0,
            preview_mode="official",
        )
        await service.preview_offer(req, organization_id="org-1")
        assert generator.validated == []
        assert generator.calls[0]["html_override"] is None

    asyncio.run(_run())
