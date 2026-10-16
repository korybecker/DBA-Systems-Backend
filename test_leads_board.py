"""
backend/test_leads_board.py

Leads page performance contract.

The kanban board renders all five active-pipeline columns at once, so the
Leads page used to walk every page of /api/leads (13+ sequential round-trips)
and then discard Prospect/Agent Listing rows in the browser. This pins the
replacement contract:

  1. GET /api/leads/board returns the whole board in ONE slim query, scoped
     server-side to BOARD_KANBAN_STAGES, with no pagination and no call_logs
     LATERAL join.
  2. The board route is declared before /leads/{lead_id} so 'board' is never
     captured as a lead id.
  3. get_leads gained pipeline_only / lead_source / sort_by / sort_dir; the
     ORDER BY is whitelisted so client input can never reach the SQL text.

Uses the in-memory fake DB + TestClient pattern from test_lead_create_stage.py.
"""

from __future__ import annotations

import asyncio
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
from leads.schemas import BOARD_KANBAN_STAGES
from leads.service import LeadService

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


class RecordingDB:
    """Minimal asyncpg-shaped stub that records every query it is handed."""

    def __init__(self, rows: list[dict] | None = None):
        self.queries: list[str] = []
        self.params: list[tuple] = []
        self.rows = rows or []

    async def fetchval(self, query, *params):
        self.queries.append(" ".join(query.split()))
        self.params.append(params)
        return 0

    async def fetch(self, query, *params):
        self.queries.append(" ".join(query.split()))
        self.params.append(params)
        return self.rows

    async def fetchrow(self, query, *params):  # pragma: no cover - unused
        self.queries.append(" ".join(query.split()))
        return None


class MockBoardDB:
    """Stub exposing ONLY fetch — proves the board path never issues a COUNT."""

    def __init__(self, rows: list[dict]):
        self.rows = rows

    async def fetch(self, query, *params):
        return self.rows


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
            },
        )

    app.include_router(leads_router)
    app.state.db = db
    app.dependency_overrides[require_prospect_access] = lambda: ADMIN
    return TestClient(app)


# ─────────────────────────────────────────────────────────────────────────────
# Service query shape
# ─────────────────────────────────────────────────────────────────────────────

async def _board_query_is_slim_and_stage_scoped():
    db = RecordingDB()
    await LeadService(db).get_board_leads(organization_id="org-1")
    sql = db.queries[-1]
    assert "kanban_stage = ANY($1)" in sql
    assert "AND leads.organization_id = $2" in sql
    # Slim projection: no fat columns, no per-row call_logs join.
    assert "call_logs" not in sql
    assert "raw_description" not in sql
    assert "notes" not in sql
    # Agent attribution rides along for the board's per-stage agent grouping.
    assert "agent_name" in sql
    assert db.params[-1][0] == list(BOARD_KANBAN_STAGES)


async def _board_query_is_unscoped_for_system_calls():
    db = RecordingDB()
    await LeadService(db).get_board_leads()
    assert "organization_id" not in db.queries[-1]


async def _pipeline_only_adds_stage_scope():
    db = RecordingDB()
    await LeadService(db).get_leads(pipeline_only=True)
    assert "leads.kanban_stage = ANY($1)" in db.queries[-1]
    assert db.params[-1][0] == list(BOARD_KANBAN_STAGES)


async def _sort_by_is_whitelisted():
    db = RecordingDB()
    await LeadService(db).get_leads(sort_by="listed_price", sort_dir="asc")
    assert "ORDER BY leads.listed_price ASC NULLS LAST" in db.queries[-1]


async def _unwhitelisted_sort_falls_back_to_default():
    db = RecordingDB()
    await LeadService(db).get_leads(sort_by="listed_price; DROP TABLE leads", sort_dir="desc")
    assert "ORDER BY created_at DESC" in db.queries[-1]
    assert "DROP TABLE" not in db.queries[-1]


async def _lead_source_filter_is_applied():
    db = RecordingDB()
    await LeadService(db).get_leads(lead_source="Facebook")
    assert "leads.lead_source = $1" in db.queries[-1]


# ─────────────────────────────────────────────────────────────────────────────
# HTTP contract
# ─────────────────────────────────────────────────────────────────────────────

def test_board_endpoint_returns_slim_converted_cards():
    db = MockBoardDB(
        [
            {
                "id": "lead-1",
                "address": "123 Main St",
                "owner_name": "John Smith",
                "listed_price": 250000,  # cents
                "lead_source": "Facebook",
                "kanban_stage": "Ingested",
                "created_at": "2026-09-15T00:00:00.000Z",
                "agent_id": "agent-1",
                "agent_name": "Agent Ann",
                "verbal_offer_given_at": "2026-09-16T00:00:00.000Z",
            }
        ]
    )
    client = make_client(db)

    res = client.get("/api/leads/board")

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["total"] == 1
    card = body["items"][0]
    assert card["id"] == "lead-1"
    assert card["listed_price"] == 2500.0  # dollars
    assert card["kanban_stage"] == "Ingested"
    # Agent attribution + verbal marker feed the board grouping/badge.
    assert card["agent_id"] == "agent-1"
    assert card["agent_name"] == "Agent Ann"
    assert card["verbal_offer_given_at"] == "2026-09-16T00:00:00.000Z"
    # Slim payload: heavy fields are absent.
    assert "notes" not in card
    assert "raw_description" not in card


def test_board_route_is_not_captured_as_lead_id():
    # If /leads/{lead_id} shadowed /leads/board, fetchrow would run and 404.
    db = MockBoardDB([])
    client = make_client(db)

    res = client.get("/api/leads/board")

    assert res.status_code == 200, res.text
    assert res.json() == {"items": [], "total": 0}


# ─────────────────────────────────────────────────────────────────────────────
# pytest entrypoints
# ─────────────────────────────────────────────────────────────────────────────

def test_board_query_is_slim_and_stage_scoped():
    asyncio.run(_board_query_is_slim_and_stage_scoped())


def test_board_query_is_unscoped_for_system_calls():
    asyncio.run(_board_query_is_unscoped_for_system_calls())


def test_pipeline_only_adds_stage_scope():
    asyncio.run(_pipeline_only_adds_stage_scope())


def test_sort_by_is_whitelisted():
    asyncio.run(_sort_by_is_whitelisted())


def test_unwhitelisted_sort_falls_back_to_default():
    asyncio.run(_unwhitelisted_sort_falls_back_to_default())


def test_lead_source_filter_is_applied():
    asyncio.run(_lead_source_filter_is_applied())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL LEADS BOARD SCENARIOS PASSED")
