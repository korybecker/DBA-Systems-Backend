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

CALL_CONTEXTS = ("direct", "queue", "adhoc", "callback", "inbound")

OUTCOME_STATES = ("not_required", "required", "recorded")
OUTCOME_STATE_FILTERS = ("not_required", "required", "recorded")

TECHNICAL_OUTCOMES = ("no_answer", "voicemail", "busy", "failed")
HUMAN_OUTCOMES = (
    "wrong_number",
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
)

# Meaningful-interaction rules (Phase 2D decisions):
# productive_conversation is always meaningful; requested_callback and
# not_interested require explicit confirmation; brief_contact, wrong_number,
# do_not_contact and technical outcomes are never meaningful.
MEANINGFUL_DEFAULT_OUTCOMES = ("productive_conversation",)
MEANINGFUL_CONFIRMABLE_OUTCOMES = ("requested_callback", "not_interested")

OUTCOME_GUIDANCE = {
    "brief_contact": (
        "A live exchange without substantive business discussion - greeting, "
        "immediate rejection, or a simple request to call later."
    ),
    "productive_conversation": (
        "Substantive business information, qualification, relationship "
        "development, or opportunity discussion."
    ),
}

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
