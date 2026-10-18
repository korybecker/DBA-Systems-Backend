"""
backend/test_lead_create_stage.py

Regression: POST /api/leads must honor the 'Agent Listing' kanban-stage
override sent by the pocket-listing flows ("+ Add Pocket Listing" in the power
dialer and the agent details modal).

LeadCreateRequest had no `kanban_stage` field and the router hardcoded
'Ingested', so those pocket listings were silently created as normal inbound
leads — they showed up on the Leads pipeline (and in lead search) instead of
staying as agent listings until promoted. This pins the contract:

  1. kanban_stage='Agent Listing' -> the lead is stored in 'Agent Listing'
  2. kanban_stage omitted -> 'Ingested'
  3. any other stage value -> 'Ingested' (only the Agent Listing override wins)

Uses the in-memory fake DB + TestClient pattern from test_lead_notes.py.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from core.deps import require_prospect_access
from leads.router import router as leads_router

ADMIN = {
    "authenticated": True,
    "sub": "admin",
    "username": "admin",
    "operator_id": "op-1",
    "role": "admin",
    "organization_id": None,
    "prospect_dialer_access": True,
    "agent_dialer_access": True,
}


class MockCreateDB:
    """In-memory asyncpg stand-in covering the lead create path."""

    def __init__(self):
        self.leads: dict[str, dict] = {}
        self.stage_history: list[dict] = []

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO lead_stage_history"):
            # Creation-time funnel row written by record_initial_stage.
            history_id, lead_id, stage, changed_at = params
            self.stage_history.append({
                "id": history_id,
                "lead_id": lead_id,
                "from_stage": None,
                "to_stage": stage,
                "changed_at": changed_at,
            })
            return "INSERT 0 1"
        if q.startswith("INSERT INTO leads"):
            (
                lead_id, source_url, address, listed_price, arv_override,
                owner_name, owner_phone, lead_source, agent_id, beds, baths,
                sqft, year_built, dom, price_cuts, raw_description,
                kanban_stage, created_at, updated_at, organization_id,
            ) = params
            self.leads[lead_id] = {
                "id": lead_id,
                "source_url": source_url,
                "address": address,
                "listed_price": listed_price,
                "owner_name": owner_name,
                "owner_phone": owner_phone,
                "lead_source": lead_source,
                "agent_id": agent_id,
                "kanban_stage": kanban_stage,
                "organization_id": organization_id,
                "created_at": created_at,
                "updated_at": updated_at,
            }
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT * FROM leads WHERE id = $1"):
            row = self.leads.get(params[0])
            return dict(row) if row else None
        raise AssertionError(f"Unexpected fetchrow: {q}")


def make_client(db):
    app = FastAPI()

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Request body contains invalid fields.",
                "instance": str(request.url.path),
                "errors": [
                    {"field": ".".join(str(loc) for loc in e["loc"]), "msg": e["msg"]}
                    for e in exc.errors()
                ],
            },
        )

    app.include_router(leads_router)
    app.state.db = db
    app.dependency_overrides[require_prospect_access] = lambda: ADMIN
    return TestClient(app)


def test_agent_listing_stage_is_honored():
    db = MockCreateDB()
    client = make_client(db)

    res = client.post(
        "/api/leads",
        json={"address": "777 Pocket Ln, Nashville, TN", "lead_source": "Agent Listing", "agent_id": "agent-1", "kanban_stage": "Agent Listing"},
    )

    assert res.status_code == 201, res.text
    assert res.json()["kanban_stage"] == "Agent Listing"
    assert db.leads[res.json()["id"]]["kanban_stage"] == "Agent Listing"
    # The lane entry is seeded so Stage-to-Stage has a denominator (migration 060).
    assert [h["to_stage"] for h in db.stage_history] == ["Agent Listing"]
    assert db.stage_history[0]["from_stage"] is None


def test_omitted_stage_defaults_to_ingested():
    db = MockCreateDB()
    client = make_client(db)

    res = client.post("/api/leads", json={"address": "123 Main St, Nashville, TN", "lead_source": "Referral"})

    assert res.status_code == 201, res.text
    assert res.json()["kanban_stage"] == "Ingested"
    assert db.stage_history[0]["to_stage"] == "Ingested"


def test_non_agent_listing_stage_falls_back_to_ingested():
    db = MockCreateDB()
    client = make_client(db)

    # A caller cannot fast-forward a brand-new lead into a later stage.
    res = client.post(
        "/api/leads",
        json={"address": "1 Contract Way", "lead_source": "Referral", "kanban_stage": "Under Contract"},
    )

    assert res.status_code == 201, res.text
    assert res.json()["kanban_stage"] == "Ingested"


def test_manual_add_requires_a_source():
    """Manual adds must be attributed: an omitted source is a validation error,
    not a silent NULL that Source ROI would have to report as 'Unknown'."""
    db = MockCreateDB()
    client = make_client(db)

    res = client.post("/api/leads", json={"address": "5 Unknown Way"})

    assert res.status_code == 422, res.text
    body = res.json()
    assert body["type"].endswith("/validation")
    assert any("lead_source" in e["field"] for e in body["errors"])
