"""
backend/leads/constants.py

Canonical lead vocabulary (audit PR 4 §2 — Single Source of Truth).

The kanban stages previously lived in four places (leads/schemas.py,
leads/service.py, analytics/service.py, and the DB CHECK recreated by
migration 054) and had already diverged (a retired `"Drip Follow-up"` value).
Stage + lead-source vocabulary now live here and every other copy imports it.
leads/schemas.py and leads/service.py re-export these names so existing
callers keep working.

The DB CHECK constraint (migration 054) cannot import Python — a parity test
(test_vocabulary_parity.py) asserts this tuple matches the CHECK text.
"""

from __future__ import annotations

from typing import Optional

# Kanban stage ordering for the one-way ratchet logic. Lower index = earlier.
# Replaces the former leads/service.py STAGE_ORDER list.
#
# History: 'Offer Generated' was removed (offers go straight to 'Offer
# Submitted'; migration 010). 'Dead' was removed — trash replaces it
# (migration 018). 'Sent to Buyers' was added — the buyer-blaster advances a
# lead here after its Under Contract deal is emailed (migration 019). 'Draft
# Sent' was added and 'Verbal Offer Submitted' retired in migration 054: a
# draft emailed to a listing agent advances its covered leads here, while a
# verbal offer is now only a timestamp/badge.
STAGE_ORDER: tuple[str, ...] = (
    "Prospect",
    "Agent Listing",
    "Ingested",
    "Draft Sent",
    "Offer Submitted",
    "Under Contract",
    "Sent to Buyers",
)

# Every stage the API/DB accepts, derived from the canonical order so the two
# can never drift. Mirrors the leads.kanban_stage CHECK (migration 054) and the
# frontend's stage constants.
VALID_KANBAN_STAGES = frozenset(STAGE_ORDER)

# The active acquisition-pipeline stages, in board column order. Prospect and
# Agent Listing are deliberately excluded — those live in the dialer/agent
# sections, not the acquisition pipeline. The board endpoint and the list
# view's `pipeline_only` filter scope to this set server-side.
BOARD_KANBAN_STAGES: tuple[str, ...] = tuple(
    s for s in STAGE_ORDER if s not in ("Prospect", "Agent Listing")
)

# Active pipeline stages a draft email may advance a lead from (forward-only;
# 'Prospect' is excluded — a prospect is pre-pipeline sourcing), and the
# stages from which a draft recipient advance is allowed.
DRAFT_SENT_ADVANCEABLE_STAGES: tuple[str, ...] = ("Ingested", "Agent Listing")

# ==============================================================================
# Pipeline graph (Analytics Stage-to-Stage conversion)
# ==============================================================================
# The acquisition pipeline is a two-lane DAG, not a single chain. Off-market
# sellers enter from sourcing/dialing ('Prospect') or inbound marketing
# ('Ingested'); on-market listings enter from the agent bookmarklet
# ('Agent Listing') and either get qualified to 'Ingested' or receive a draft
# directly ('Draft Sent'). Both lanes meet at 'Offer Submitted', which is also
# reachable directly from 'Prospect' — a motivated agent who accepts an offer on
# the first call never needs a qualified seller lead.
#
# Only these edges count toward Stage-to-Stage conversion. A lead dragged
# backwards (or any retired stage) produces no matching edge, so the funnel can
# never be inflated by backward movement.
#
# Lanes are ordered groups of edges, not groups of stages: `Agent Listing →
# Ingested` leaves its lane, and both lanes merge into the offer. Grouping by
# edge keeps each arrow in exactly one place in the UI.
PIPELINE_LANES: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "Direct / Off-Market",
        (
            ("Prospect", "Ingested"),
            ("Prospect", "Offer Submitted"),
        ),
    ),
    (
        "Agent / On-Market",
        (
            ("Agent Listing", "Ingested"),
            ("Agent Listing", "Draft Sent"),
        ),
    ),
    (
        "Lane merge",
        (
            ("Ingested", "Draft Sent"),
            ("Ingested", "Offer Submitted"),
            ("Draft Sent", "Offer Submitted"),
        ),
    ),
    (
        "Post-offer",
        (
            ("Offer Submitted", "Under Contract"),
            ("Under Contract", "Sent to Buyers"),
        ),
    ),
)

PIPELINE_EDGES: tuple[tuple[str, str], ...] = tuple(
    edge for _lane, edges in PIPELINE_LANES for edge in edges
)

# Edges that skip the canonical next stage. Surfaced separately in the UI so a
# motivated-seller shortcut is visible without being mistaken for a normal step.
PIPELINE_SKIP_EDGES: frozenset[tuple[str, str]] = frozenset({
    ("Prospect", "Offer Submitted"),
})

# Lead origins written anywhere in the system — the union of the frontend
# LEAD_SOURCES constant (hooks/useLeads.ts), the bookmarklet ingest defaults,
# the public website signup, the Propwire buyer export ("Propwire Buyer"), and
# the S-series sourcing adapters ("Permit", "GC License", "Contractor
# License"). The DB `leads.lead_source` column is free-text (no CHECK), so this
# is the reference set, not a constraint; a parity test keeps the frontend in
# sync.
VALID_LEAD_SOURCES = frozenset({
    "Agent Listing",
    "Zillow",
    "Realtor.com",
    "Homes.com",
    "Trulia",
    "Redfin",
    "Propwire",
    "Propwire Buyer",
    "DealMachine",
    "Referral",
    "Facebook",
    "Website",
    "Drive for Dollars",
    # S1 sourcing adapters (sourcing/adapters/*.py lead_source values).
    "Permit",
    "GC License",
    "Contractor License",
    "Other",
})

# Acquisition-track classification for leads. Direct-to-Agent (agent track)
# covers on-market listing scrapes; Direct-to-Seller (seller track) covers
# off-market/inbound seller records with no agent association. The listing
# predicate mirrors the canonical population classifier in
# analytics/service.py (get_sources) and the Phase 5E workspace tracks.
ACQUISITION_TRACK_AGENT = "agent"
ACQUISITION_TRACK_SELLER = "seller"
LISTING_ACQUISITION_SOURCES = frozenset({"Zillow", "Agent Listing"})


def classify_acquisition_track(
    *,
    kanban_stage: Optional[str] = None,
    lead_source: Optional[str] = None,
    has_agent_association: bool = False,
) -> str:
    """Classify a lead into the canonical agent or seller acquisition track.

    A lead is agent-track when it is an 'Agent Listing', when its attribution
    is a listing source ('Zillow' / 'Agent Listing'), or when it carries an
    agent association (links an agent or carries scraped agent details).
    Everything else is seller-track.
    """
    if kanban_stage == "Agent Listing":
        return ACQUISITION_TRACK_AGENT
    if (lead_source or "").strip() in LISTING_ACQUISITION_SOURCES:
        return ACQUISITION_TRACK_AGENT
    if has_agent_association:
        return ACQUISITION_TRACK_AGENT
    return ACQUISITION_TRACK_SELLER
