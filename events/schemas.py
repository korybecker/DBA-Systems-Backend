"""
backend/events/schemas.py

Pydantic V2 schemas for the polymorphic Events API.

Per SYSTEM_DESIGN.md Section 2.2 & 3.4:
- Events are polymorphic: exactly one of lead_id, agent_id or buyer_id must be
  set (Task 0.6 extends the shared calendar with first-class buyer follow-ups;
  legacy non-contact rows with no owner remain representable in the DB)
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

import json
import re
from datetime import date
from typing import Optional

from pydantic import BaseModel, Field, field_validator, model_validator

# Mirrors the events.status CHECK constraint in db/connection.py and the
# frontend EventStatus union (lib/types.ts) — update every copy together.
VALID_EVENT_STATUSES = frozenset([
    "Pending",
    "Completed",
    "Canceled",
    "No Show",
])

# Phase 2D event purpose vocabulary — mirrors the events_event_purpose_check
# constraint (migration 102) and the frontend EventPurpose union.
VALID_EVENT_PURPOSES = frozenset([
    "follow_up",
    "appointment",
    "callback",
])

# ISO 8601 weekday numbers: 1=Monday .. 7=Sunday (matches date.isoweekday()
# on the backend and Date.getDay()-derived mapping in lib/recurrence.ts).
VALID_RECURRENCE_WEEKDAYS = frozenset(range(1, 8))

# 24-hour "HH:MM" wall-clock times, per selected weekday.
_RECURRENCE_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")

# Inclusive end dates are plain YYYY-MM-DD.
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class CreateEventRequest(BaseModel):
    """
    Request schema for POST /api/events.

    Polymorphic constraint: exactly one of lead_id, agent_id or buyer_id must
    be provided.
    - If more than one is provided (mutant), reject with 422.
    - If none is provided (orphan), reject with 422.

    Optional recurring-series fields (all-or-none):
    - recurrence_weekdays: ISO weekday numbers (1=Mon..7=Sun) the follow-up
      repeats on every week
    - recurrence_times: per-weekday "HH:MM" times (keys must match weekdays)
    - recurrence_until: optional inclusive end date; omitted/None = indefinite
    The pattern starts on the calendar date of event_time (its time component
    is ignored — per-weekday times fully define the schedule).
    """
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    buyer_id: Optional[str] = None
    event_time: str
    notes: str
    # Operator the appointment is for (operators.id). Omitted/None defaults to
    # the creating operator in the router. Immutable after creation.
    assigned_operator_id: Optional[str] = None
    recurrence_weekdays: Optional[list[int]] = None
    recurrence_times: Optional[dict[str, str]] = None
    recurrence_until: Optional[str] = None
    # Phase 2D: follow_up (employee task), appointment (mutually agreed
    # meeting), callback (scheduled callback obligation). Historical rows
    # default to follow_up and are never retroactively reclassified.
    event_purpose: str = "follow_up"
    source_call_log_id: Optional[str] = None

    @field_validator("event_purpose")
    @classmethod
    def validate_event_purpose(cls, v: str) -> str:
        if v not in VALID_EVENT_PURPOSES:
            valid = ", ".join(sorted(VALID_EVENT_PURPOSES))
            raise ValueError(f"Invalid event purpose '{v}'. Must be one of: {valid}.")
        return v

    @model_validator(mode='after')
    def validate_polymorphic_owner(self) -> 'CreateEventRequest':
        has_lead = self.lead_id is not None
        has_agent = self.agent_id is not None
        has_buyer = self.buyer_id is not None
        owner_count = sum((has_lead, has_agent, has_buyer))

        if owner_count > 1:
            raise ValueError(
                "Polymorphic event must have exactly one owner: "
                "either lead_id, agent_id, or buyer_id, not more than one."
            )

        if owner_count == 0:
            raise ValueError(
                "Polymorphic event must have exactly one owner: "
                "either lead_id, agent_id, or buyer_id."
            )

        return self

    @model_validator(mode='after')
    def validate_recurrence(self) -> 'CreateEventRequest':
        """All-or-none recurrence fields, valid weekday/time/date values."""
        has_weekdays = self.recurrence_weekdays is not None
        has_times = self.recurrence_times is not None
        has_until = self.recurrence_until is not None

        if not has_weekdays and not has_times and not has_until:
            return self

        if not has_weekdays or not has_times:
            raise ValueError(
                "Recurring follow-ups require both recurrence_weekdays and "
                "recurrence_times (all-or-none)."
            )

        if self.recurrence_until is not None and not _DATE_RE.match(self.recurrence_until):
            raise ValueError(
                "recurrence_until must be a YYYY-MM-DD date, "
                f"got '{self.recurrence_until}'."
            )

        if not self.recurrence_weekdays:
            raise ValueError("Select at least one weekday for the recurring follow-up.")

        if len(set(self.recurrence_weekdays)) != len(self.recurrence_weekdays):
            raise ValueError("recurrence_weekdays must not contain duplicates.")

        for wd in self.recurrence_weekdays:
            if wd not in VALID_RECURRENCE_WEEKDAYS:
                raise ValueError(
                    f"Invalid weekday '{wd}'. Must be an ISO weekday 1 (Monday) "
                    "through 7 (Sunday)."
                )

        weekday_keys = {str(wd) for wd in self.recurrence_weekdays}
        if set(self.recurrence_times.keys()) != weekday_keys:
            raise ValueError(
                "recurrence_times keys must exactly match recurrence_weekdays "
                "(one time per selected weekday)."
            )

        for wd, t in self.recurrence_times.items():
            if not _RECURRENCE_TIME_RE.match(t):
                raise ValueError(f"Invalid time '{t}' for weekday '{wd}'. Use 24-hour HH:MM.")

        # The pattern's start date comes from event_time; an explicit end date
        # must not precede it (the service would generate zero occurrences).
        start_day = self.event_time[:10]
        if self.recurrence_until is not None:
            try:
                start_date = date.fromisoformat(start_day)
                until_date = date.fromisoformat(self.recurrence_until)
            except ValueError:
                raise ValueError(
                    f"event_time must start with a valid YYYY-MM-DD date, got '{self.event_time}'."
                )
            if until_date < start_date:
                raise ValueError(
                    "recurrence_until must not be earlier than the start date "
                    f"'{start_day}'."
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
    # Reassignment: explicit field presence (including null) changes the
    # assignee. Creation attribution lives in operator_id and is never touched.
    assigned_operator_id: Optional[str] = None
    # Phase 2C: timezone-aware conversion for events linked to callback
    # obligations. Unrelated Calendar events remain backwards compatible when
    # omitted; linked callback reschedules require this field.
    timezone: Optional[str] = Field(
        None, max_length=80,
        description="IANA timezone for converting local event_time to a callback UTC deadline",
    )
    # Phase 4C appointment integrity: conducting employee and outcome evidence
    # are distinct from the completion-recording actor (completed_by).
    conducted_by_operator_id: Optional[str] = None
    completion_evidence_type: Optional[str] = None
    completion_evidence_id: Optional[str] = None
    reschedule_reason: Optional[str] = Field(None, max_length=500)

    @field_validator("status")
    @classmethod
    def validate_status(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in VALID_EVENT_STATUSES:
            valid = ", ".join(sorted(VALID_EVENT_STATUSES))
            raise ValueError(f"Invalid event status '{v}'. Must be one of: {valid}.")
        return v

class EventResponse(BaseModel):
    """Response schema for a created event (or a single instance of a series)."""
    id: str
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    buyer_id: Optional[str] = None
    event_time: str
    notes: str
    status: str
    created_at: str
    # Creator username (events.operator_id) and appointment assignee. The
    # assignee fields are None on legacy rows created before migration 086.
    operator_id: Optional[str] = None
    assigned_operator_id: Optional[str] = None
    assigned_operator_name: Optional[str] = None
    # Follow-up attribution (migration 089): Assigned By / Created By /
    # Completed By are kept distinct from the assignee. Legacy rows stay NULL.
    assigned_by_operator_id: Optional[str] = None
    assigned_by_operator_name: Optional[str] = None
    assigned_at: Optional[str] = None
    completed_by_operator_id: Optional[str] = None
    completed_by_operator_name: Optional[str] = None
    completed_at: Optional[str] = None
    created_by_operator_name: Optional[str] = None
    # Recurring-series fields: set on every instance of a series, None on
    # plain one-off events. recurrence_weekdays/times come back as parsed
    # JSON (list / dict) for direct UI consumption.
    recurrence_id: Optional[str] = None
    recurrence_start: Optional[str] = None
    recurrence_weekdays: Optional[list[int]] = None
    recurrence_times: Optional[dict[str, str]] = None
    recurrence_until: Optional[str] = None
    recurrence_canceled_at: Optional[str] = None
    # Phase 2D appointment/outcome attribution (migration 102).
    event_purpose: Optional[str] = None
    source_call_log_id: Optional[str] = None
    booked_by_operator_id: Optional[str] = None
    booked_by_operator_name: Optional[str] = None
    booked_at: Optional[str] = None
    rescheduled_at: Optional[str] = None
    reschedule_count: Optional[int] = None
    no_show_at: Optional[str] = None
    conducted_by_operator_id: Optional[str] = None
    no_show_by_operator_id: Optional[str] = None
    completion_evidence_type: Optional[str] = None
    completion_evidence_id: Optional[str] = None

    @field_validator("recurrence_weekdays", mode="before")
    @classmethod
    def parse_recurrence_weekdays(cls, v):
        """Parse the JSON-serialized TEXT column (migration 025) on the wire."""
        if isinstance(v, str) and v:
            try:
                return json.loads(v)
            except (ValueError, TypeError):
                return None
        return v

    @field_validator("recurrence_times", mode="before")
    @classmethod
    def parse_recurrence_times(cls, v):
        """Parse the JSON-serialized TEXT column (migration 025) on the wire."""
        if isinstance(v, str) and v:
            try:
                return json.loads(v)
            except (ValueError, TypeError):
                return None
        return v


class RecurringEventCreateResponse(BaseModel):
    """Response schema for creating a recurring follow-up series.

    POST /api/events with recurrence fields materializes every instance up
    front and returns the series handle — the client needs the recurrence_id
    to cancel the whole series and next_occurrence to sync lead-level
    next_follow_up_at without guessing the pattern.
    """
    recurrence_id: str
    event_count: int
    next_occurrence: str


class TrashedEventResponse(EventResponse):
    """One Trash entry.

    Plain events map 1:1 to an event row. A recurring series is collapsed to a
    single entry keyed by its recurrence_id (see EventService.get_trashed_events),
    so `id` is that group key and `instance_count` reports how many trashed
    occurrences the entry stands for. Restoring/permanently deleting the entry
    acts on the whole group.
    """
    instance_count: int = 1

