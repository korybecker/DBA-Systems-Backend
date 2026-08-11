"""
backend/events/schemas.py

Pydantic V2 schemas for the polymorphic Events API.

Per SYSTEM_DESIGN.md Section 2.2 & 3.4:
- Events are polymorphic: exactly one of lead_id or agent_id must be set
- event_time is required (ISO 8601 UTC timestamp)
- notes is required

Event lifecycle (DIAGRAMS.md 6c): status transitions are explicit column
updates — 'Completed' for finished meetings/calls, 'Canceled' for called-off
ones. Past events are NEVER auto-soft-deleted; deleted_at is reserved for
manual user deletions only, so historical timelines/analytics stay intact.
Unhandled past events keep status='Pending' and analytics flags them as
overdue via event_time < NOW().
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, field_validator, model_validator

# Mirrors the events.status CHECK constraint in db/connection.py and the
# frontend EventStatus union (lib/types.ts) — update every copy together.
VALID_EVENT_STATUSES = frozenset([
    "Pending",
    "Completed",
    "Canceled",
])


class CreateEventRequest(BaseModel):
    """
    Request schema for POST /api/events.

    Polymorphic constraint: exactly one of lead_id or agent_id must be provided.
    - If both are provided (mutant), reject with 422.
    - If neither is provided (orphan), reject with 422.
    """
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    event_time: str
    notes: str

    @model_validator(mode='after')
    def validate_polymorphic_owner(self) -> 'CreateEventRequest':
        has_lead = self.lead_id is not None
        has_agent = self.agent_id is not None

        if has_lead and has_agent:
            raise ValueError(
                "Polymorphic event must have exactly one owner: "
                "either lead_id or agent_id, not both."
            )

        if not has_lead and not has_agent:
            raise ValueError(
                "Polymorphic event must have exactly one owner: "
                "either lead_id or agent_id."
            )

        return self

class UpdateEventRequest(BaseModel):
    """
    Request schema for PATCH /api/events/{id}.

    `status` is the explicit lifecycle column (DIAGRAMS.md 6c): operators mark
    finished meetings/calls 'Completed' and called-off ones 'Canceled'.
    Omitting it leaves the current status untouched.
    """
    notes: Optional[str] = None
    event_time: Optional[str] = None
    status: Optional[str] = None

    @field_validator("status")
    @classmethod
    def validate_status(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in VALID_EVENT_STATUSES:
            valid = ", ".join(sorted(VALID_EVENT_STATUSES))
            raise ValueError(f"Invalid event status '{v}'. Must be one of: {valid}.")
        return v

class EventResponse(BaseModel):
    """Response schema for a created event."""
    id: str
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    event_time: str
    notes: str
    status: str
    created_at: str
