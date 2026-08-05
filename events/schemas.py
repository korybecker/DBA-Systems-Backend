"""
backend/events/schemas.py

Pydantic V2 schemas for the polymorphic Events API.

Per SYSTEM_DESIGN.md Section 2.2 & 3.4:
- Events are polymorphic: exactly one of lead_id or agent_id must be set
- event_time is required (ISO 8601 UTC timestamp)
- notes is required
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, model_validator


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
    """Request schema for PATCH /api/events/{id}."""
    notes: Optional[str] = None
    event_time: Optional[str] = None

class EventResponse(BaseModel):
    """Response schema for a created event."""
    id: str
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    event_time: str
    notes: str
    created_at: str
