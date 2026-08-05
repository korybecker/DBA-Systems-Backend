"""
backend/communications/schemas.py

Pydantic schemas for Outbound Communications & Drip Scheduling.
Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator
from typing import Literal


class EmailLink(BaseModel):
    """Email link with mailto: href."""
    template_key: str
    label: str
    href: str


class SmsLink(BaseModel):
    """SMS link with sms: href."""
    template_key: str
    label: str
    href: str


class CommunicationsResponse(BaseModel):
    """Response for GET /api/leads/{id}/communications."""
    lead_id: str
    email_links: list[EmailLink]
    sms_links: list[SmsLink]


class DripActionRequest(BaseModel):
    """Single drip action in a schedule request."""
    type: Literal["email", "sms"]
    template_key: str
    scheduled_at: str  # ISO 8601 UTC


class DripScheduleRequest(BaseModel):
    """Request for POST /api/leads/{id}/drip."""
    actions: list[DripActionRequest]


class DripScheduleResponse(BaseModel):
    """Response for POST /api/leads/{id}/drip."""
    drip_ids: list[str]


class DripActionResponse(BaseModel):
    """Single drip action in timeline response."""
    id: str
    action_type: Literal["email", "sms"]
    template_key: str
    scheduled_at: str
    executed_at: str | None
    is_past_due: bool


class DripTimelineResponse(BaseModel):
    """Response for GET /api/drip/{lead_id}."""
    lead_id: str
    actions: list[DripActionResponse]
