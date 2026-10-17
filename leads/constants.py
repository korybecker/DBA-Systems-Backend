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
