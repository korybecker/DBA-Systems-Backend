"""
backend/test_no_answer_rotation_order.py

No-Answer lists are rotation queues: clicking "No Answer" must send the
contact to the BOTTOM of the list, so restarting the dialer surfaces the
least-recently-called contacts first instead of re-opening on the ones just
called.

Ordering contract locked here:
  - Agents  -> agent-no-answer-list sorts `last_contacted_at ASC NULLS LAST`
               (the dialer stamps last_contacted_at = now on No Answer);
               every other agent list keeps the default DESC (recent first).
  - Leads   -> the prospect No-Answer lists sort `updated_at ASC NULLS LAST`
               (the No-Answer PATCH bumps updated_at); every other prospect
               list keeps the default newest-first `created_at DESC`.

The fake DB records the generated SQL; these tests assert the ORDER BY clause
chosen per list rather than standing up a real Postgres sorter.
"""

from __future__ import annotations

import asyncio

from agents.service import AgentService, AGENT_NO_ANSWER_LIST_ID
from leads.service import LeadService, NO_ANSWER_ROTATION_LIST_IDS


class RecordingDB:
    """Minimal asyncpg-shaped stub that records every SELECT it is handed."""

    def __init__(self):
        self.queries: list[str] = []

    async def fetchval(self, query, *params):
        return 0

    async def fetch(self, query, *params):
        self.queries.append(query)
        return []

    async def fetchrow(self, query, *params):  # pragma: no cover - unused here
        self.queries.append(query)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Agents
# ─────────────────────────────────────────────────────────────────────────────

async def _agent_no_answer_list_sorts_oldest_contact_first():
    db = RecordingDB()
    await AgentService(db).get_agents(list_id=AGENT_NO_ANSWER_LIST_ID)
    assert "ORDER BY a.last_contacted_at ASC NULLS LAST" in db.queries[-1]


async def _other_agent_lists_keep_recent_first():
    db = RecordingDB()
    await AgentService(db).get_agents(list_id="agent-nurture-list")
    assert "ORDER BY a.last_contacted_at DESC NULLS LAST" in db.queries[-1]


# ─────────────────────────────────────────────────────────────────────────────
# Prospects
# ─────────────────────────────────────────────────────────────────────────────

async def _prospect_no_answer_lists_sort_oldest_touch_first():
    for list_id in ("prospect-no-answer-list", "prospect-facebook-no-answer-list"):
        db = RecordingDB()
        await LeadService(db).get_leads(list_id=list_id)
        assert "ORDER BY leads.updated_at ASC NULLS LAST" in db.queries[-1], list_id


async def _other_prospect_lists_keep_newest_first():
    db = RecordingDB()
    await LeadService(db).get_leads(list_id="prospect-callbacks-list")
    assert "ORDER BY created_at DESC" in db.queries[-1]


def test_no_answer_rotation_list_vocabulary():
    assert "prospect-no-answer-list" in NO_ANSWER_ROTATION_LIST_IDS
    assert "prospect-facebook-no-answer-list" in NO_ANSWER_ROTATION_LIST_IDS
    assert "prospect-callbacks-list" not in NO_ANSWER_ROTATION_LIST_IDS


def test_agent_no_answer_list_sorts_oldest_contact_first():
    asyncio.run(_agent_no_answer_list_sorts_oldest_contact_first())


def test_other_agent_lists_keep_recent_first():
    asyncio.run(_other_agent_lists_keep_recent_first())


def test_prospect_no_answer_lists_sort_oldest_touch_first():
    asyncio.run(_prospect_no_answer_lists_sort_oldest_touch_first())


def test_other_prospect_lists_keep_newest_first():
    asyncio.run(_other_prospect_lists_keep_newest_first())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL NO-ANSWER ROTATION-ORDER SCENARIOS PASSED")
