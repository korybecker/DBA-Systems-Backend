"""
backend/test_draft_sent_stage.py

Unit contract for LeadService.mark_draft_sent — the hook the Marketing send path
uses to record that a draft contract was emailed to a listing agent.

Migration 054 introduced the 'Draft Sent' stage and retired 'Verbal Offer
Submitted'. A dispatched agent draft:
  1. always refreshes leads.draft_sent_at (the 'Drafts Sent' KPI source);
  2. advances to 'Draft Sent' from 'Ingested' or 'Agent Listing' — an agent's
     listings may skip 'Ingested' and land here directly;
  3. never regresses a lead already at/past 'Draft Sent' (timestamp only, no
     stage move, no funnel-audit row);
  4. never pulls a 'Prospect' onto the board (pre-pipeline sourcing is excluded);
  5. returns None for a missing / out-of-scope lead so the caller can skip it.

Uses the in-memory asyncpg stand-in convention (test_verbal_offers.py).

Run: pytest backend/test_draft_sent_stage.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

from leads.service import LeadService

ADVANCE_SQL = "UPDATE leads SET kanban_stage = 'Draft Sent'"
STAMP_SQL = "UPDATE leads SET draft_sent_at = $1"
HISTORY_SQL = "INSERT INTO lead_stage_history"


class StubDB:
    """Minimal asyncpg-shaped stand-in that records the statements it receives."""

    def __init__(self, stage: str | None, *, org_id: str = "org-1"):
        self.stage = stage
        self.org_id = org_id
        self.selects: list[tuple] = []
        self.executes: list[tuple] = []

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        assert q.startswith("SELECT kanban_stage FROM leads WHERE id = $1")
        self.selects.append((q, params))
        if self.stage is None:
            return None
        if "AND organization_id" in q and self.org_id != params[1]:
            return None
        return {"kanban_stage": self.stage}

    async def execute(self, query, *params):
        self.executes.append((" ".join(query.split()), params))
        return "UPDATE 1" if not query.strip().startswith("INSERT") else "INSERT 0 1"


def _advance_variants() -> list[str]:
    return ["Ingested", "Agent Listing"]


def test_ingested_and_agent_listing_advance_to_draft_sent():
    for stage in _advance_variants():
        db = StubDB(stage, org_id="org-1")
        result = asyncio.run(
            LeadService(db).mark_draft_sent("lead-1", operator_id="alice", organization_id="org-1")
        )
        assert result is not None
        assert result["kanban_stage"] == "Draft Sent"
        assert result["draft_sent_at"]
        kinds = [q for q, _ in db.executes]
        assert any(q.startswith(ADVANCE_SQL) for q in kinds), (stage, kinds)
        assert any(q.startswith(HISTORY_SQL) for q in kinds), (stage, kinds)
        # The audit row records the real from_stage (to_stage is the SQL literal).
        history_sql, history_params = next(
            (q, p) for q, p in db.executes if q.startswith(HISTORY_SQL)
        )
        assert "Draft Sent" in history_sql
        assert history_params[2] == stage


def test_already_draft_sent_refreshes_timestamp_only():
    db = StubDB("Draft Sent", org_id="org-1")
    result = asyncio.run(
        LeadService(db).mark_draft_sent("lead-1", operator_id="alice", organization_id="org-1")
    )
    assert result["kanban_stage"] == "Draft Sent"
    kinds = [q for q, _ in db.executes]
    assert any(q.startswith(STAMP_SQL) for q in kinds)
    assert not any(q.startswith(ADVANCE_SQL) for q in kinds)
    assert not any(q.startswith(HISTORY_SQL) for q in kinds)


def test_past_draft_sent_never_regresses():
    db = StubDB("Offer Submitted", org_id="org-1")
    result = asyncio.run(
        LeadService(db).mark_draft_sent("lead-1", operator_id="alice", organization_id="org-1")
    )
    assert result["kanban_stage"] == "Offer Submitted"
    kinds = [q for q, _ in db.executes]
    assert any(q.startswith(STAMP_SQL) for q in kinds)
    assert not any(q.startswith(ADVANCE_SQL) for q in kinds)
    assert not any(q.startswith(HISTORY_SQL) for q in kinds)


def test_prospect_is_not_pulled_onto_the_board():
    db = StubDB("Prospect", org_id="org-1")
    result = asyncio.run(
        LeadService(db).mark_draft_sent("lead-1", operator_id="alice", organization_id="org-1")
    )
    assert result["kanban_stage"] == "Prospect"
    kinds = [q for q, _ in db.executes]
    assert any(q.startswith(STAMP_SQL) for q in kinds)
    assert not any(q.startswith(ADVANCE_SQL) for q in kinds)


def test_missing_and_cross_org_lead_returns_none():
    assert asyncio.run(LeadService(StubDB(None)).mark_draft_sent("missing")) is None
    cross = StubDB("Ingested", org_id="org-2")
    assert (
        asyncio.run(
            LeadService(cross).mark_draft_sent("lead-1", organization_id="org-1")
        )
        is None
    )
    # Out-of-scope means no write at all.
    assert cross.executes == []


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL DRAFT SENT SCENARIOS PASSED")
