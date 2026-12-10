"""
backend/test_lead_market_filter.py

Prospect market filter contract for the filtered All power-dialer queue.

The Prospects page filters All Prospects by the persisted lead city/state
(migration 073 backfill) using the same "City, ST" shape as the buyers and
agents market filters. A malformed value must match nothing rather than
silently returning the whole prospect table.

Run: pytest backend/test_lead_market_filter.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

from leads.service import LeadService


class RecordingDB:
    """Minimal asyncpg stand-in that records query text and bound params."""

    def __init__(self) -> None:
        self.queries: list[str] = []
        self.params: list[tuple] = []

    async def fetchval(self, query, *params):
        self.queries.append(" ".join(query.split()))
        self.params.append(params)
        return 0

    async def fetch(self, query, *params):
        self.queries.append(" ".join(query.split()))
        self.params.append(params)
        return []


def test_market_filter_matches_city_and_state_case_insensitively():
    db = RecordingDB()
    asyncio.run(LeadService(db).get_leads(market="Nashville, TN"))

    sql = db.queries[-1]
    assert "lower(leads.city) = lower($1)" in sql
    assert "upper(leads.state) = $2" in sql
    assert db.params[-1][:2] == ("Nashville", "TN")


def test_malformed_market_matches_nothing():
    db = RecordingDB()
    asyncio.run(LeadService(db).get_leads(market="Nashville"))

    assert "1 = 0" in db.queries[-1]


def test_market_filter_is_opt_in():
    db = RecordingDB()
    asyncio.run(LeadService(db).get_leads())

    assert "lower(leads.city)" not in db.queries[-1]


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
