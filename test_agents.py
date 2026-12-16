"""
backend/test_agents.py

Agent endpoint contracts added by audit PR 1.

`agents` was the only paginated endpoint with no clamp in the router or the
service: raw page/per_page reached LIMIT/OFFSET. Both layers now clamp
(router mirrors the service), so out-of-range input is bounded while valid
input is unchanged. Also guards the agents.list_id DDL gap — the service
filters on a column that (before this PR) was never declared in DDL — by
pinning the filter into the generated SQL.

Uses the in-memory asyncpg stand-in convention.

Run: pytest backend/test_agents.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI
from fastapi.testclient import TestClient

from agents.router import router as agents_router
from agents.schemas import AgentUpdateRequest
from agents.service import AgentService
from core.deps import require_agent_access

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


class StubDB:
    """Minimal asyncpg-shaped stand-in that records the statements it receives."""

    def __init__(self, total: int = 0, rows: list | None = None):
        self.total = total
        self.rows = rows or []
        self.fetchval_calls: list[tuple[str, tuple]] = []
        self.fetch_calls: list[tuple[str, tuple]] = []

    async def fetchval(self, query, *params):
        self.fetchval_calls.append((" ".join(query.split()), params))
        return self.total

    async def fetch(self, query, *params):
        self.fetch_calls.append((" ".join(query.split()), params))
        return list(self.rows)


def _limit_params(db: StubDB) -> tuple:
    """The LIMIT/OFFSET params are the last two bound to the list query."""
    _, params = db.fetch_calls[0]
    return params[-2], params[-1]


# ─────────────────────────────────────────────────────────────────────────────
# Service-level clamping
# ─────────────────────────────────────────────────────────────────────────────

def test_service_clamps_large_per_page_and_page():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(page=1, per_page=100000))
    per_page, offset = _limit_params(db)
    assert per_page == 100
    assert offset == 0


def test_service_clamps_page_below_one():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(page=-5, per_page=50))
    per_page, offset = _limit_params(db)
    assert per_page == 50
    assert offset == 0


def test_service_clamps_per_page_below_one():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(page=1, per_page=0))
    per_page, offset = _limit_params(db)
    assert per_page == 1
    assert offset == 0


def test_service_applies_offset_for_valid_page():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(page=3, per_page=25))
    per_page, offset = _limit_params(db)
    assert (per_page, offset) == (25, 50)


# ─────────────────────────────────────────────────────────────────────────────
# list_id filter (guards the DDL gap)
# ─────────────────────────────────────────────────────────────────────────────

def test_list_id_filter_is_applied():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(list_id="agent-no-answer-list"))
    query, params = db.fetchval_calls[0]
    assert "a.list_id = $1" in query
    assert params[0] == "agent-no-answer-list"


# ────────────────────────────────────────────────────────────────────────────
# Ad-hoc queue: exclude ingest-created City/State market lists
# ────────────────────────────────────────────────────────────────────────────

def test_exclude_market_lists_filter_is_applied():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(exclude_market_lists=True))
    query, _ = db.fetchval_calls[0]
    assert "NOT EXISTS" in query
    assert "cl.auto_prune = 1" in query
    assert "cl.list_type = 'AGENT'" in query


def test_exclude_market_lists_is_opt_in():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents())
    query, _ = db.fetchval_calls[0]
    assert "auto_prune" not in query


def test_queue_order_uses_stable_created_at_for_paging():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents(queue_order=True))
    query, _ = db.fetch_calls[0]
    assert "ORDER BY a.created_at ASC, a.id ASC" in query


def test_queue_order_is_opt_in():
    db = StubDB()
    asyncio.run(AgentService(db).get_agents())
    query, _ = db.fetch_calls[0]
    assert "ORDER BY a.last_contacted_at DESC NULLS LAST" in query


class UpdateDB:
    """Records UPDATE statements; serves one agent row for id lookups."""

    def __init__(self):
        self.executed: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        return {
            "id": "a1",
            "full_name": "Jane Broker",
            "phone": "555-0100",
            "email": "jane@example.com",
            "state_licensed": 0,
            "license_number": None,
            "licensed_city": None,
            "licensed_state": None,
            "connection_status": "Cold",
            "last_contacted_at": None,
            "created_at": "2026-01-01T00:00:00+00:00",
            "updated_at": "2026-01-01T00:00:00+00:00",
            "list_id": None,
            "source": None,
        }

    async def execute(self, query, *params):
        self.executed.append((" ".join(query.split()), params))
        return "UPDATE 1"


def test_update_agent_request_normalizes_license_location():
    req = AgentUpdateRequest(
        licensed_city="  nashville ",
        licensed_state=" tn ",
        license_number=" LIC-1 ",
    )
    assert req.licensed_city == "Nashville"
    assert req.licensed_state == "TN"
    assert req.license_number == "LIC-1"

    cleared = AgentUpdateRequest(licensed_city="", licensed_state="")
    assert cleared.licensed_city is None
    assert cleared.licensed_state is None


def test_update_agent_persists_license_location():
    db = UpdateDB()
    asyncio.run(
        AgentService(db).update_agent(
            "a1", {"licensed_city": "Nashville", "licensed_state": "TN"}
        )
    )
    query, params = db.executed[0]
    assert "licensed_city = $1" in query
    assert "licensed_state = $2" in query
    assert params[0] == "Nashville"
    assert params[1] == "TN"


def test_update_agent_clears_license_location_with_null():
    db = UpdateDB()
    asyncio.run(
        AgentService(db).update_agent("a1", {"licensed_city": None, "licensed_state": None})
    )
    query, params = db.executed[0]
    assert "licensed_city = $1" in query
    assert "licensed_state = $2" in query
    assert params[0] is None
    assert params[1] is None


# ─────────────────────────────────────────────────────────────────────────────
# Router-level clamping
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db) -> TestClient:
    app = FastAPI()
    app.include_router(agents_router)
    app.state.db = db
    app.dependency_overrides[require_agent_access] = lambda: ADMIN
    return TestClient(app)


def test_router_clamps_out_of_range_pagination():
    client = make_client(StubDB(total=0, rows=[]))

    res = client.get("/api/agents", params={"page": -5, "per_page": 100000})

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["per_page"] == 100
    assert body["page"] == 1
    assert body["items"] == []


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
