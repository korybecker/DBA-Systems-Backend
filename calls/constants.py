"""
backend/calls/constants.py

Shared vocabulary for the Phase 2B Calls workspace. Mirrored by
frontend/src/lib/calls.ts. Update both copies together.
"""

from __future__ import annotations

DIRECTIONS = ("inbound", "outbound")

CALL_VIEWS = ("all", "missed", "inbound", "outbound", "unknown")

CALL_RESPONSIBILITY_FILTERS = (
    "all",
    "my_calls",
    "my_relationships",
    "assigned_to_me",
    "unassigned",
    "team",
    "employee",
)

CONTACT_TYPES = ("agent", "buyer", "lead")

CONTACT_TYPE_LABELS = {
    "agent": "Agent",
    "buyer": "Buyer",
    "lead": "Seller prospect",
}

CALL_OUTCOMES = (
    "no_answer",
    "voicemail",
    "busy",
    "failed",
    "wrong_number",
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
)

CALL_OUTCOME_LABELS = {
    "no_answer": "No Answer",
    "voicemail": "Voicemail",
    "busy": "Busy",
    "failed": "Failed",
    "wrong_number": "Wrong Number",
    "brief_contact": "Brief Contact",
    "productive_conversation": "Productive Conversation",
    "requested_callback": "Requested Callback",
    "not_interested": "Not Interested",
    "do_not_contact": "Do Not Contact",
    "missed": "Missed",
    "answered": "Answered",
    "canceled": "Canceled",
    "in_progress": "In progress",
    "unknown": "No result",
}

CALL_RESULT_CODES = (
    *CALL_OUTCOMES,
    "answered",
    "missed",
    "canceled",
    "in_progress",
    "unknown",
)

RESOLUTION_STATUS_FILTERS = (
    "needs_callback",
    "scheduled",
    "resolved",
    "dismissed",
    "none",
)

RELATIONSHIP_STATUSES = (
    "Cold",
    "Nurture",
    "Active",
    "Dormant",
    "Disqualified",
)

FORMULA_NOTE = (
    "Historical rows preserve legacy dispositions; business_outcome is only "
    "populated when a business outcome was actually recorded."
)
