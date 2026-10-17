"""
backend/test_phone_key_lookup.py

Dedicated regression test for the FLAGGED caller_lookup normalization fix
(audit PR 4 §5/§12).

Before PR 4, TwilioService.caller_lookup used exact `owner_phone = $1` equality
(with only .strip()), so an inbound call from '(314) 555-1234' never matched a
lead stored as '+13145551234'. It now keys on the persisted owner_phone_key /
phone_key columns, matching every other lookup in the system.

Run: pytest backend/test_phone_key_lookup.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

import pytest

from core.phone import phone_key
from twilio_integration.service import CallService


class _FakePhoneDB:
    """
    Minimal asyncpg-ish fake emulating the two caller_lookup queries against
    the generated *_phone_key columns. Rows store raw phones; the emulator
    normalizes both sides exactly like Postgres does.
    """

    def __init__(self, agents=None, leads=None):
        self.agents = agents or []
        self.leads = leads or []
        self.queries: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        key = params[0]
        self.queries.append((q, params))
        if "FROM agents" in q and "phone_key = $1" in q:
            for row in self.agents:
                if row.get("deleted_at") is None and phone_key(row["phone"]) == key:
                    return row
            return None
        if "FROM leads" in q and "owner_phone_key = $1" in q:
            for row in self.leads:
                if row.get("deleted_at") is None and phone_key(row["owner_phone"]) == key:
                    return row
            return None
        return None


def test_caller_lookup_matches_formatted_inbound_number():
    db = _FakePhoneDB(
        leads=[
            {
                "id": "lead-1",
                "owner_phone": "+13145551234",
                "owner_name": "Jane Seller",
                "address": "123 Main St, Nashville, TN",
                "kanban_stage": "Ingested",
                "deleted_at": None,
            }
        ]
    )
    result = asyncio.run(CallService(db, twilio=object()).caller_lookup("(314) 555-1234"))

    assert result["type"] == "prospect"
    assert result["id"] == "lead-1"
    assert result["name"] == "Jane Seller"
    # The lookup keyed on digits, not the raw formatted string.
    assert any("owner_phone_key = $1" in q for q, _ in db.queries)
    assert all(params[0] == "3145551234" for q, params in db.queries if "phone_key = $1" in q)


def test_caller_lookup_matches_agent_by_key():
    db = _FakePhoneDB(
        agents=[
            {
                "id": "agent-1",
                "full_name": "Listing Agent",
                "phone": "314.555.1234",
                "connection_status": "Nurture",
                "deleted_at": None,
            }
        ]
    )
    result = asyncio.run(CallService(db, twilio=object()).caller_lookup("+1 314-555-1234"))
    assert result["type"] == "agent"
    assert result["id"] == "agent-1"


def test_caller_lookup_returns_unknown_for_unmatched():
    db = _FakePhoneDB()
    result = asyncio.run(CallService(db, twilio=object()).caller_lookup("(999) 555-0000"))
    assert result["type"] == "unknown"
    assert result["id"] is None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
