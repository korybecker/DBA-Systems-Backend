"""
backend/app_calendar/schemas.py

Pydantic models for the Calendar Full-Month Grid View (Section 3.10).
Polymorphic events system — events can be linked to a lead XOR an agent XOR a
buyer (Task 0.6 first-class buyer follow-ups on the shared calendar).

CalendarDayItem: individual event within a calendar day group
CalendarResponse: top-level response with year, month, days, total_count, day_counts
"""

from __future__ import annotations

import json
from typing import Optional
from pydantic import BaseModel, Field, field_validator


class CalendarDayItem(BaseModel):
    """A single event entry within a calendar day group."""

    id: str = Field(..., description="Event UUID")
    event_time: str = Field(..., description="ISO 8601 UTC timestamp of the event")
    status: str = Field(..., description="Event status: Pending, Completed, or Canceled")

    # Polymorphic foreign keys (exactly one is non-null per row)
    lead_id: Optional[str] = Field(None, description="Lead UUID if this is a lead event")
    agent_id: Optional[str] = Field(None, description="Agent UUID if this is an agent event")
    buyer_id: Optional[str] = Field(None, description="Buyer UUID if this is a buyer event")

    # Operator attribution / appointment assignee (migration 086). `operator_id`
    # is the creator's username; assignee fields are None on legacy rows.
    operator_id: Optional[str] = Field(None, description="Creating operator username")
    assigned_operator_id: Optional[str] = Field(
        None, description="Operator UUID the appointment is assigned to"
    )
    assigned_operator_name: Optional[str] = Field(
        None, description="Display name of the assigned operator"
    )
    assigned_by_operator_id: Optional[str] = Field(
        None, description="Operator UUID who assigned/reassigned the follow-up"
    )
    assigned_by_operator_name: Optional[str] = Field(
        None, description="Display name of the assigning operator"
    )
    completed_by_operator_id: Optional[str] = Field(
        None, description="Operator UUID who completed the follow-up"
    )
    completed_by_operator_name: Optional[str] = Field(
        None, description="Display name of the completing operator"
    )
    created_by_operator_name: Optional[str] = Field(
        None, description="Display name of the original creator"
    )

    # Joined fields from leads table
    address: Optional[str] = Field(None, description="Property address (from lead)")
    kanban_stage: Optional[str] = Field(None, description="Current Kanban stage (from lead)")
    owner_name: Optional[str] = Field(None, description="Seller/owner name (from lead)")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone (from lead)")
    owner_email: Optional[str] = Field(None, description="Seller/owner email (from lead)")
    listed_price: Optional[float] = Field(
        None, description="Listed price in dollars (converted from cents, from lead)"
    )
    lead_source: Optional[str] = Field(None, description="Lead origin channel (from lead)")
    lead_notes: Optional[str] = Field(None, description="Latest note text (from event outcome)")

    # Joined fields from agents table
    agent_name: Optional[str] = Field(None, description="Agent full name (from agent)")
    agent_phone: Optional[str] = Field(None, description="Agent phone (from agent)")
    agent_email: Optional[str] = Field(None, description="Agent email (from agent)")

    # Joined fields from buyers table (Task 0.6)
    buyer_name: Optional[str] = Field(None, description="Buyer full name (from buyer)")
    buyer_phone: Optional[str] = Field(None, description="Buyer phone (from buyer)")
    buyer_email: Optional[str] = Field(None, description="Buyer email (from buyer)")

    # Recurring-series fields (None on plain one-off events). The weekly
    # pattern is denormalized onto every instance so the day modal can badge
    # instances and offer whole-series cancel without extra lookups.
    recurrence_id: Optional[str] = Field(None, description="Series UUID grouping recurring instances")
    recurrence_start: Optional[str] = Field(None, description="YYYY-MM-DD the weekly pattern begins")
    recurrence_weekdays: Optional[list[int]] = Field(None, description="ISO weekdays (1=Mon..7=Sun)")
    recurrence_times: Optional[dict[str, str]] = Field(None, description="ISO weekday -> HH:MM times")
    recurrence_until: Optional[str] = Field(None, description="Inclusive end date, or null for indefinite")
    recurrence_canceled_at: Optional[str] = Field(None, description="Set when the whole series is canceled")
    # Phase 4C appointment taxonomy and attribution.
    event_purpose: Optional[str] = Field(None, description="follow_up, appointment, or callback")
    callback_obligation_id: Optional[str] = Field(
        None, description="Linked callback obligation id when authorized"
    )
    callback_obligation_state: Optional[str] = Field(
        None, description="Linked callback obligation state when authorized"
    )
    callback_scheduled_for: Optional[str] = Field(
        None, description="Linked callback obligation scheduled time when authorized"
    )
    pending_handoff_id: Optional[str] = Field(
        None, description="Phase 5C pending handoff linked to this appointment"
    )
    pending_handoff_to_operator_id: Optional[str] = Field(
        None, description="Proposed recipient of a pending handoff appointment"
    )
    pending_handoff_from_operator_id: Optional[str] = Field(
        None, description="Sender of a pending handoff appointment"
    )
    incoming_pending_handoff: bool = Field(
        False, description="True when the viewer is the proposed incoming handoff recipient"
    )
    booked_by_operator_id: Optional[str] = Field(None, description="Operator UUID who booked the event")
    booked_by_operator_name: Optional[str] = Field(None, description="Display name of booking operator")
    booked_at: Optional[str] = Field(None, description="Booking timestamp")
    assigned_at: Optional[str] = Field(None, description="Assignment timestamp")
    completed_at: Optional[str] = Field(None, description="Completion timestamp")
    no_show_at: Optional[str] = Field(None, description="No-show timestamp")
    rescheduled_at: Optional[str] = Field(None, description="Latest reschedule timestamp")
    reschedule_count: Optional[int] = Field(None, description="Reschedule count")
    conducted_by_operator_id: Optional[str] = Field(None, description="Conducting employee UUID")
    conducted_by_operator_name: Optional[str] = Field(None, description="Display name of conducting employee")
    no_show_by_operator_id: Optional[str] = Field(None, description="Employee who recorded no-show")
    completion_evidence_type: Optional[str] = Field(None, description="Linked outcome evidence type")
    completion_evidence_id: Optional[str] = Field(None, description="Linked outcome evidence reference")

    @field_validator("recurrence_weekdays", "recurrence_times", mode="before")
    @classmethod
    def parse_json_text_columns(cls, v):
        """Parse the JSON-serialized TEXT columns (migration 025) on the wire."""
        if isinstance(v, str) and v:
            try:
                return json.loads(v)
            except (ValueError, TypeError):
                return None
        return v


class CalendarCommitmentItem(BaseModel):
    """Canonical open commitment projected onto the calendar (Phase 5D.6)."""

    canonical_id: str
    canonical_type: str
    label: str
    due_at: str
    overdue: bool = False
    contact_id: str
    assigned_operator_id: Optional[str] = None
    action_url: Optional[str] = None
    detail_href: Optional[str] = None
    source_id: Optional[str] = None
    is_shared_opportunity: bool = False
    metadata: dict = Field(default_factory=dict)


class CalendarResponse(BaseModel):
    """Top-level response for GET /api/calendar."""

    year: int = Field(..., description="Calendar year", ge=1)
    month: int = Field(..., description="Calendar month 1â€“12", ge=1, le=12)
    days: dict[str, list[CalendarDayItem]] = Field(
        ..., description="Events grouped by date string (YYYY-MM-DD)"
    )
    total_count: int = Field(..., description="Total number of events in the month", ge=0)
    day_counts: dict[str, int] = Field(
        ..., description="Per-date count map for lightweight badge rendering"
    )
    commitments: list[CalendarCommitmentItem] = Field(
        default_factory=list,
        description="Canonical open commitments (deal handoffs, transaction tasks, assignment execution) due in the month",
    )
    commitments_count: int = Field(default=0, ge=0)
    commitments_error: Optional[str] = Field(
        default=None,
        description="Explicit error when the canonical commitment projection could not be retrieved (never silently treated as zero)",
    )