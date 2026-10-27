"""
backend/test_agent_no_answer_flow.py

Contracts for the Agent No-Answer cleanup plan (migration 058):

  1. record_no_answer — the power dialer's No Answer action — is the ONLY
     surface that increments no_answer_count; it also reassigns the agent to
     the No-Answer list, stamps last_contacted_at, and saves the note.
  2. get_agents gates the No-Answer list on the MIN no_answer_count tier, so
     only the lowest-count agents are dialable and a pass always completes.
  3. Emptying an ingest-created (auto_prune) market list silently soft-deletes
     it — on a list change (update_agent) and on a trash (delete_agent).
  4. Restoring a trashed agent revives its auto-pruned market list.
  5. The Texted Back list is registered as a seeded system list.

Uses the in-memory asyncpg stand-in convention (SQL string assertions).

Run: pytest backend/test_agent_no_answer_flow.py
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
from agents.service import (
    AGENT_NO_ANSWER_COUNT_CAP,
    AGENT_NO_ANSWER_LIST_ID,
    AGENT_TEXTED_BACK_LIST_ID,
    AgentService,
)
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

AGENT_ROW = {
    "id": "a1",
    "full_name": "Jane Broker",
    "phone": "+13145550000",
    "email": "jane@example.com",
    "state_licensed": False,
    "license_number": None,
    "connection_status": "Cold",
    "last_contacted_at": None,
    "created_at": "2026-01-01T00:00:00+00:00",
    "updated_at": "2026-01-01T00:00:00+00:00",
    "list_id": "Nashville, TN",
    "source": None,
    "no_answer_count": 0,
}


_UNSET = object()


class RecordingDB:
    """Records every statement; serves one agent row for id lookups."""

    def __init__(self, agent=_UNSET):
        self.agent = dict(AGENT_ROW) if agent is _UNSET else (dict(agent) if agent else None)
        self.executed: list[tuple[str, tuple]] = []
        self.selections: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        self.selections.append((q, params))
        if "FROM agents" in q:
            return dict(self.agent) if self.agent else None
        return None

    async def fetchval(self, query, *params):
        self.selections.append((" ".join(query.split()), params))
        return 0

    async def fetch(self, query, *params):
        self.selections.append((" ".join(query.split()), params))
        return []

    async def execute(self, query, *params):
        self.executed.append((" ".join(query.split()), params))
        return "UPDATE 1"


# ─────────────────────────────────────────────────────────────────────────────
# 1. record_no_answer is the only increment path
# ─────────────────────────────────────────────────────────────────────────────

def test_record_no_answer_increments_and_reassigns():
    db = RecordingDB()
    asyncio.run(AgentService(db).record_no_answer("a1", description="left vm"))

    q, params = db.executed[0]
    assert "no_answer_count = no_answer_count + 1" in q
    assert "list_id = $1" in q
    assert "last_contacted_at" in q
    assert params[0] == AGENT_NO_ANSWER_LIST_ID
    assert "left vm" in params


def test_record_no_answer_missing_agent_returns_none():
    db = RecordingDB(agent=None)
    assert asyncio.run(AgentService(db).record_no_answer("missing")) is None
    assert db.executed == []


def test_no_answer_cap_constant_is_two():
    assert AGENT_NO_ANSWER_COUNT_CAP == 2


# ─────────────────────────────────────────────────────────────────────────────
# 2. Min-count tier gate on the No-Answer queue
# ─────────────────────────────────────────────────────────────────────────────

def test_no_answer_list_gates_on_min_count_tier():
    db = RecordingDB()
    asyncio.run(AgentService(db).get_agents(list_id=AGENT_NO_ANSWER_LIST_ID))
    count_q, _ = db.selections[0]
    assert "a.no_answer_count = (SELECT MIN(a2.no_answer_count) FROM agents a2" in count_q
    assert "a2.list_id = $1" in count_q


def test_other_agent_lists_have_no_min_count_gate():
    db = RecordingDB()
    asyncio.run(AgentService(db).get_agents(list_id="agent-nurture-list"))
    count_q, _ = db.selections[0]
    assert "MIN(a2.no_answer_count)" not in count_q


# ─────────────────────────────────────────────────────────────────────────────
# 3. Auto-prune emptied market lists
# ─────────────────────────────────────────────────────────────────────────────

def test_update_agent_prunes_emptied_market_list():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": "Nashville, TN"})
    asyncio.run(AgentService(db).update_agent("a1", {"list_id": "agent-nurture-list"}))
    prune = [q for q, _ in db.executed if "UPDATE campaign_lists" in q and "NOT EXISTS" in q]
    assert prune, "expected an auto-prune UPDATE after a list change"
    assert "auto_prune = 1" in prune[0]


def test_record_no_answer_prunes_emptied_market_list():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": "Nashville, TN"})
    asyncio.run(AgentService(db).record_no_answer("a1"))
    prune = [(q, p) for q, p in db.executed if "UPDATE campaign_lists" in q and "NOT EXISTS" in q]
    assert prune, "expected an auto-prune after No Answer emptied a market list"
    q, params = prune[0]
    assert "auto_prune = 1" in q
    assert "Nashville, TN" in params


def test_record_no_answer_on_system_list_does_not_prune():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": AGENT_NO_ANSWER_LIST_ID, "no_answer_count": 1})
    asyncio.run(AgentService(db).record_no_answer("a1"))
    assert not [q for q, _ in db.executed if "UPDATE campaign_lists" in q]


def test_update_agent_without_list_change_does_not_prune():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": "Nashville, TN"})
    asyncio.run(AgentService(db).update_agent("a1", {"full_name": "Renamed"}))
    assert not [q for q, _ in db.executed if "UPDATE campaign_lists" in q]


def test_delete_agent_prunes_its_market_list():
    db = RecordingDB()
    assert asyncio.run(AgentService(db).delete_agent("a1")) is True
    prune = [q for q, _ in db.executed if "UPDATE campaign_lists" in q]
    assert prune, "expected a prune after trashing the last member"
    assert "id = (SELECT list_id FROM agents WHERE id = $2)" in prune[0]


# ─────────────────────────────────────────────────────────────────────────────
# 4. Restore revives the auto-pruned market list
# ─────────────────────────────────────────────────────────────────────────────

def test_restore_agent_revives_its_market_list():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": "Nashville, TN"})
    asyncio.run(AgentService(db).restore_agent("a1"))
    revive = [q for q, _ in db.executed if "UPDATE campaign_lists SET deleted_at = NULL" in q]
    assert revive, "expected a revive UPDATE on restore"


def test_bulk_restore_revives_market_lists():
    db = RecordingDB()
    asyncio.run(AgentService(db).bulk_restore(["a1", "a2"]))
    revive = [q for q, _ in db.executed if "UPDATE campaign_lists SET deleted_at = NULL" in q]
    assert revive, "expected a revive UPDATE on bulk restore"


# ─────────────────────────────────────────────────────────────────────────────
# 5. Router contract + system-list registration
# ─────────────────────────────────────────────────────────────────────────────

def test_router_no_answer_records_and_returns_agent():
    db = RecordingDB(agent={**AGENT_ROW, "list_id": AGENT_NO_ANSWER_LIST_ID, "no_answer_count": 1})
    app = FastAPI()
    app.include_router(agents_router)
    app.state.db = db
    app.dependency_overrides[require_agent_access] = lambda: ADMIN
    client = TestClient(app)

    res = client.post("/api/agents/a1/no-answer", json={"description": "VM"})
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["list_id"] == AGENT_NO_ANSWER_LIST_ID
    assert body["no_answer_count"] == 1


def test_texted_back_list_is_a_registered_system_list():
    from db.system_lists import SYSTEM_LIST_IDS

    by_id = {e[0]: e for e in SYSTEM_LIST_IDS}
    assert by_id[AGENT_TEXTED_BACK_LIST_ID][2] == "AGENT"


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
