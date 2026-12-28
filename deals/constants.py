"""
backend/deals/constants.py

Deal lifecycle, buyer engagement status, and stage vocabulary for Phase 4D.
Mirrors migration 110 CHECK constraints and frontend constants.
"""

from __future__ import annotations

DEAL_STAGES: tuple[str, ...] = (
    "not_started",
    "buyer_interest",
    "negotiating",
    "assignment_pending",
    "assignment_signed",
    "pending_closing",
    "closed",
    "fell_through",
)

STORED_DEAL_STAGES: frozenset[str] = frozenset(
    {
        "buyer_interest",
        "negotiating",
        "assignment_pending",
        "assignment_signed",
        "pending_closing",
        "closed",
        "fell_through",
    }
)

DEAL_STAGE_LABELS: dict[str, str] = {
    "not_started": "Not Started",
    "buyer_interest": "Buyer Interest",
    "negotiating": "Negotiating",
    "assignment_pending": "Assignment Pending",
    "assignment_signed": "Assignment Signed",
    "pending_closing": "Pending Closing",
    "closed": "Closed",
    "fell_through": "Fell Through",
}

ENGAGEMENT_STATUSES: tuple[str, ...] = (
    "interested",
    "negotiating",
    "offer_made",
    "offer_rejected",
    "offer_withdrawn",
    "selected",
    "not_selected",
)

ENGAGEMENT_STATUS_LABELS: dict[str, str] = {
    "interested": "Interested",
    "negotiating": "Negotiating",
    "offer_made": "Offer Made",
    "offer_rejected": "Offer Rejected",
    "offer_withdrawn": "Offer Withdrawn",
    "selected": "Selected",
    "not_selected": "Not Selected",
}

TERMINAL_ENGAGEMENT_STATUSES: frozenset[str] = frozenset(
    {"offer_rejected", "offer_withdrawn", "not_selected"}
)

ENGAGEMENT_CHANNELS: tuple[str, ...] = ("call", "sms", "email", "manual", "other")

VALID_DEAL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "created",
        "stage_changed",
        "assignment_signed",
        "closed",
        "fell_through",
        "financial_updated",
        "funds_received",
        "buyer_engagement_created",
        "buyer_engagement_updated",
        "closing_coordinator_assigned",
        "email_reply_recorded",
        "correction",
    }
)
