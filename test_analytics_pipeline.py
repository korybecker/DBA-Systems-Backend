"""
backend/test_analytics_pipeline.py

Pins the Analytics pipeline model after the two-lane rework:

  1. Every creation path seeds a `from_stage IS NULL` history row, so entry
     stages have a non-zero base (migration 060).
  2. Stage-to-Stage conversion is a two-lane DAG whose only edges are the ones
     declared in `PIPELINE_LANES`; a backward drag or retired stage never
     produces a conversion.
  3. Funnel and source windows are cohorts of leads created in the selected
     period, including trashed leads.
  4. Source ROI is split by population (seller / listing / buyer); buyer-list
     contacts are separated from listings and never appear in the seller table.
  5. Period `all` resolves to an unbounded lower bound.
  6. Draft speed metrics exist alongside the offer metrics.

The fake DB answers by query shape; it is deliberately narrower than the real
schema so a query rewrite fails loudly here instead of silently returning a
wrong number.
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from analytics.service import (
    ALL_TIME_START,
    AnalyticsService,
    period_bounds,
)
from leads.constants import PIPELINE_EDGES, PIPELINE_LANES, PIPELINE_SKIP_EDGES, STAGE_ORDER


# ─────────────────────────────────────────────────────────────────────────────
# Vocabulary contract
# ─────────────────────────────────────────────────────────────────────────────

def test_pipeline_edges_are_forward_and_unique():
    assert len(PIPELINE_EDGES) == len(set(PIPELINE_EDGES))
    for from_stage, to_stage in PIPELINE_EDGES:
        assert from_stage in STAGE_ORDER, from_stage
        assert to_stage in STAGE_ORDER, to_stage
        # Forward-only: backward drags cannot inflate a conversion rate.
        assert STAGE_ORDER.index(from_stage) < STAGE_ORDER.index(to_stage)


def test_two_lanes_share_the_offer_stage():
    lane_names = [name for name, _edges in PIPELINE_LANES]
    assert lane_names == [
        "Direct / Off-Market",
        "Agent / On-Market",
        "Lane merge",
        "Post-offer",
    ]

    direct = dict(PIPELINE_LANES)["Direct / Off-Market"]
    agent = dict(PIPELINE_LANES)["Agent / On-Market"]
    merge = dict(PIPELINE_LANES)["Lane merge"]

    # The direct lane can accept an offer without ever drafting.
    assert ("Prospect", "Offer Submitted") in direct
    # A pocket listing can be qualified into the pipeline or drafted directly.
    assert ("Agent Listing", "Draft Sent") in agent
    assert ("Agent Listing", "Ingested") in agent
    # Both lanes merge into the offer.
    assert ("Ingested", "Draft Sent") in merge
    assert ("Ingested", "Offer Submitted") in merge
    assert ("Draft Sent", "Offer Submitted") in merge


def test_skip_edge_is_marked():
    assert ("Prospect", "Offer Submitted") in PIPELINE_SKIP_EDGES


# ─────────────────────────────────────────────────────────────────────────────
# Period bounds
# ─────────────────────────────────────────────────────────────────────────────

def test_all_time_period_is_unbounded():
    start, end = period_bounds("all")
    assert start == ALL_TIME_START
    assert end >= start


# ─────────────────────────────────────────────────────────────────────────────
# Funnel service
# ─────────────────────────────────────────────────────────────────────────────

class FakeFunnelDB:
    """Answer-by-shape stand-in for the funnel queries."""

    def __init__(self):
        self.cohort_ids = ["lead-1", "lead-2"]

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT id FROM leads WHERE created_at"):
            return [{"id": lead_id} for lead_id in self.cohort_ids]
        if q.startswith("SELECT to_stage"):
            return [
                {"to_stage": "Prospect", "entries": 2, "unique_leads": 2},
                {"to_stage": "Ingested", "entries": 1, "unique_leads": 1},
            ]
        if q.startswith("SELECT kanban_stage"):
            return [{"kanban_stage": "Ingested", "current_count": 4}]
        if q.startswith("SELECT connection_status"):
            return [{"connection_status": "Cold", "current_count": 3}]
        if q.startswith("SELECT to_status"):
            return [{"to_status": "Cold", "transitions_in": 1}]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT COUNT(DISTINCT lead_id) FILTER"):
            # params: cohort_ids, from_stage, to_stage
            from_stage, to_stage = params[1], params[2]
            table = {
                ("Prospect", "Ingested"): (2, 1),
                ("Prospect", "Offer Submitted"): (2, 1),
                ("Agent Listing", "Ingested"): (0, 0),
                ("Agent Listing", "Draft Sent"): (0, 0),
                ("Ingested", "Draft Sent"): (1, 1),
                ("Ingested", "Offer Submitted"): (1, 0),
                ("Draft Sent", "Offer Submitted"): (1, 0),
                ("Offer Submitted", "Under Contract"): (0, 0),
                ("Under Contract", "Sent to Buyers"): (0, 0),
            }
            base, converted = table[(from_stage, to_stage)]
            return {"base": base, "converted": converted}
        if q.startswith("SELECT COUNT(*) FILTER (WHERE l.kanban_stage = 'Agent Listing'"):
            return {"pocket_listings": 3, "active_agents": 2}
        if q.startswith("WITH cohort AS"):
            return {
                "days_to_draft": 2.0,
                "days_draft_to_offer": 1.5,
                "days_to_offer": 3.5,
                "days_offer_to_contract": 4.0,
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT COALESCE(PERCENTILE_CONT(0.5)"):
            return 1.25
        raise AssertionError(f"Unexpected fetchval: {q}")


def test_funnel_returns_lane_transitions_and_draft_speed():
    service = AnalyticsService(FakeFunnelDB())

    result = asyncio.run(service.get_funnel("2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"))

    assert "lead_conversions" not in result
    transitions = result["lead_transitions"]
    assert len(transitions) == len(PIPELINE_EDGES)
    by_edge = {(t["from_stage"], t["to_stage"]): t for t in transitions}

    assert by_edge[("Prospect", "Ingested")]["converted"] == 1
    assert by_edge[("Prospect", "Ingested")]["base"] == 2
    assert by_edge[("Prospect", "Ingested")]["rate"] == 0.5
    assert by_edge[("Prospect", "Ingested")]["lane"] == "Direct / Off-Market"
    assert by_edge[("Agent Listing", "Draft Sent")]["lane"] == "Agent / On-Market"
    assert by_edge[("Prospect", "Offer Submitted")]["skips_stage"] is True
    assert by_edge[("Ingested", "Draft Sent")]["skips_stage"] is False

    speed = result["speed"]
    assert speed["median_hours_to_first_call"] == 1.25
    assert speed["median_days_to_draft"] == 2.0
    assert speed["median_days_draft_to_offer"] == 1.5
    assert speed["median_days_to_offer"] == 3.5
    assert speed["median_days_offer_to_contract"] == 4.0


# ─────────────────────────────────────────────────────────────────────────────
# Sources service
# ─────────────────────────────────────────────────────────────────────────────

class FakeSourcesDB:
    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT") and "AS population" in q:
            return [
                {
                    "population": "seller", "lead_source": "Prospects",
                    "leads": 4, "drafts": 1, "drafts_converted": 1,
                    "offers": 1, "contracts": 1, "avg_days_to_offer": 2.0,
                    "avg_days_listing_to_draft": 1.0,
                    "avg_days_draft_to_offer": 1.0,
                    "dials": 10, "inbound_calls": 0, "conversations": 2,
                },
                {
                    "population": "listing", "lead_source": "Zillow",
                    "leads": 6, "drafts": 3, "drafts_converted": 1,
                    "offers": 1, "contracts": 0, "avg_days_to_offer": 5.0,
                    "avg_days_listing_to_draft": 2.0,
                    "avg_days_draft_to_offer": 3.0,
                    "dials": 0, "inbound_calls": 0, "conversations": 0,
                },
                {
                    "population": "excluded", "lead_source": "Permit",
                    "leads": 2, "drafts": 0, "drafts_converted": 0,
                    "offers": 0, "contracts": 0, "avg_days_to_offer": None,
                    "avg_days_listing_to_draft": None,
                    "avg_days_draft_to_offer": None,
                    "dials": 0, "inbound_calls": 0, "conversations": 0,
                },
            ]
        if q.startswith("SELECT") and "AS buyer_contacts" in q and "LEFT JOIN call_logs c ON c.buyer_id" in q:
            return [
                {
                    "lead_source": "Propwire Buyer", "buyer_contacts": 8,
                    "qualified_buyers": 2, "dials": 20, "inbound_calls": 0,
                    "conversations": 5,
                },
            ]
        if q.startswith("SELECT") and "NOT EXISTS" in q and "FROM leads l" in q:
            return [
                {
                    "lead_source": "Buyers", "buyer_contacts": 1,
                    "dials": 0, "inbound_calls": 0, "conversations": 0,
                },
            ]
        if q.startswith("SELECT") and "AS qualified_in_period" in q and "FROM buyers b" in q:
            return [{"lead_source": "Propwire Buyer", "qualified_in_period": 1}]
        if q.startswith("SELECT") and "COALESCE(a.source, 'Unknown')" in q:
            return [
                {
                    "source": "Facebook", "agents": 5, "nurtured": 1,
                    "active_deals": 2, "dials": 12, "inbound_calls": 0,
                    "conversations": 4,
                },
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT COUNT(*) FILTER (WHERE deleted_at IS NULL) AS total_buyers"):
            return {
                "total_buyers": 10,
                "qualified_buyers": 2,
                "qualified_in_period": 1,
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")


def test_sources_are_split_by_population():
    service = AnalyticsService(FakeSourcesDB())

    result = asyncio.run(service.get_sources("2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"))

    seller = result["seller_sources"]
    listing = result["listing_sources"]
    buyer = result["buyer_sources"]

    assert [r["lead_source"] for r in seller] == ["Prospects"]
    assert seller[0]["leads"] == 4
    assert seller[0]["offer_rate"] == 0.25

    assert [r["lead_source"] for r in listing] == ["Zillow"]
    assert "dials" not in listing[0]
    assert listing[0]["draft_rate"] == 0.5
    assert listing[0]["draft_to_offer_rate"] == 1 / 3

    by_source = {r["lead_source"]: r for r in buyer}
    propwire = by_source["Propwire Buyer"]
    assert propwire["buyer_contacts"] == 8
    assert propwire["qualified_buyers"] == 2
    assert propwire["qualified_in_period"] == 1
    assert propwire["qualification_rate"] == 0.25
    assert propwire["contact_rate"] == 0.25
    # Unmigrated buyer-intent leads remain contacts only (never qualified).
    assert by_source["Buyers"]["buyer_contacts"] == 1
    assert by_source["Buyers"]["qualified_buyers"] == 0

    # Current inventory vs events in the selected period are explicit.
    assert result["buyer_pipeline"] == {
        "total_buyers": 10,
        "qualified_buyers": 2,
        "unqualified_buyers": 8,
        "qualified_in_period": 1,
    }

    # AGENT-type lists (sourcing destination=agent) are excluded entirely.
    all_sources = {r["lead_source"] for r in seller + listing + buyer}
    assert "Permit" not in all_sources


# ─────────────────────────────────────────────────────────────────────────────
# Draft recipient contract
# ─────────────────────────────────────────────────────────────────────────────

def test_draft_request_accepts_seller_only_for_off_market():
    from documenso.schemas import DraftOfferRequest

    req = DraftOfferRequest(
        purchase_price=250000,
        seller_email="seller@example.com",
        agent_email=None,
    )
    assert req.seller_email == "seller@example.com"


def test_draft_request_requires_some_recipient():
    import pytest
    from pydantic import ValidationError

    from documenso.schemas import DraftOfferRequest

    with pytest.raises(ValidationError):
        DraftOfferRequest(purchase_price=250000)