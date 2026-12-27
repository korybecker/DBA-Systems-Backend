"""
Unit tests for the calendar event lifecycle rules (DIAGRAMS.md 6c).

Covers the contract that keeps historical lead timelines intact:

  1. PATCH with an explicit status ('Completed'/'Canceled') updates the
     status column directly and never touches deleted_at.
  2. PATCH with an invalid status is rejected by schema validation (422
     at the HTTP layer via the global RequestValidationError handler).
  3. Rescheduling (event_time change without explicit status) resets a
     Canceled event back to 'Pending' via a conditional CASE — an explicit
     status in the same request wins over the reset.
  4. A no-op PATCH returns the current row instead of crashing (the old
     code called a get_event() method that never existed).
  5. The calendar month query returns Canceled events (frontend renders
     them with strikethrough) while still excluding trashed rows
     (deleted_at IS NULL) regardless of age.

Run: pytest backend/test_events_lifecycle.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest
from pydantic import ValidationError

from app_calendar.service import CalendarService
from events.schemas import UpdateEventRequest
from events.service import EventService


# ─────────────────────────────────────────────────────────────────────────────
# Minimal asyncpg stand-in: records (query, params) and returns canned rows
# ─────────────────────────────────────────────────────────────────────────────

class FakeDB:
    def __init__(self, row=None):
        self.queries: list[tuple[str, tuple]] = []
        self.row = row

    async def fetchrow(self, query, *params):
        self.queries.append((query, params))
        return self.row

    async def fetch(self, query, *params):
        self.queries.append((query, params))
        return []

    async def execute(self, query, *params):
        self.queries.append((query, params))
        return "UPDATE 1"


EVENT_ROW = {
    "id": "evt-1",
    "lead_id": "lead-1",
    "agent_id": None,
    "event_time": "2026-08-10T15:00:00+00:00",
    "notes": "Follow-up call",
    "status": "Pending",
    "created_at": "2026-08-01T00:00:00+00:00",
    "updated_at": "2026-08-01T00:00:00+00:00",
}


# ─────────────────────────────────────────────────────────────────────────────
# 1. Explicit status transitions use the status column
# ─────────────────────────────────────────────────────────────────────────────

def test_update_event_explicit_completed_status():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        result = await service.update_event(
            "evt-1", UpdateEventRequest(status="Completed")
        )

        query, params = db.queries[0]
        assert "UPDATE events" in query
        assert "status = $1" in query
        assert params[0] == "Completed"
        # Soft-delete column must never be part of a lifecycle update.
        assert "deleted_at =" not in query
        assert result["id"] == "evt-1"  # row echo from RETURNING (canned)

    asyncio.run(run())


def test_update_event_explicit_canceled_status():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        await service.update_event("evt-1", UpdateEventRequest(status="Canceled"))

        query, params = db.queries[0]
        assert "status = $1" in query
        assert params[0] == "Canceled"
        assert "deleted_at =" not in query

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 2. Invalid status rejected at the schema boundary
# ─────────────────────────────────────────────────────────────────────────────

def test_update_event_noop_patch_is_org_scoped():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        result = await service.update_event(
            "evt-1", UpdateEventRequest(), organization_id="org-2"
        )

        query, params = db.queries[0]
        assert "FROM events WHERE id = $1" in query
        assert "organization_id = $2" in query
        assert params == ("evt-1", "org-2")
        assert result is not None

    asyncio.run(run())


def test_update_event_rejects_invalid_status():
    with pytest.raises(ValidationError):
        UpdateEventRequest(status="Done")


def test_update_event_status_omitted_is_allowed():
    req = UpdateEventRequest(notes="hello")
    assert req.status is None


# ─────────────────────────────────────────────────────────────────────────────
# 3. Reschedule resets Canceled -> Pending; explicit status wins
# ─────────────────────────────────────────────────────────────────────────────

def test_reschedule_resets_canceled_to_pending():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        await service.update_event(
            "evt-1", UpdateEventRequest(event_time="2026-08-12T15:00:00+00:00")
        )

        query, _ = db.queries[0]
        assert "event_time = $1" in query
        assert "status = CASE WHEN status = 'Canceled' THEN 'Pending' ELSE status END" in query

    asyncio.run(run())


def test_explicit_status_wins_over_reschedule_reset():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        await service.update_event(
            "evt-1",
            UpdateEventRequest(
                event_time="2026-08-12T15:00:00+00:00", status="Completed"
            ),
        )

        query, params = db.queries[0]
        assert "status = $" in query  # parameterized, not the CASE fallback
        assert "status = CASE WHEN" not in query
        assert "Completed" in params

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. No-op PATCH returns the current row (latent crash fix)
# ─────────────────────────────────────────────────────────────────────────────

def test_noop_patch_returns_current_event():
    async def run():
        db = FakeDB(row=EVENT_ROW)
        service = EventService(db)

        result = await service.update_event("evt-1", UpdateEventRequest())

        query, params = db.queries[0]
        assert "SELECT" in query and "FROM events" in query
        assert params == ("evt-1",)
        assert result["id"] == "evt-1"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. Calendar includes Canceled events; trashed rows stay excluded
# ─────────────────────────────────────────────────────────────────────────────

def test_calendar_month_includes_canceled_not_trashed():
    async def run():
        db = FakeDB()
        service = CalendarService(db)

        result = await service.get_month(2026, 8)

        # The first query is the lazy recurring-series expansion (no series
        # exist in this fake, so it returns []); the calendar month query is
        # the second one issued by CalendarService.get_month.
        calendar_query, params = db.queries[1]
        assert "GROUP BY recurrence_id" in db.queries[0][0]  # expansion runs first
        # Canceled events must be returned so the frontend can strikethrough them.
        assert "status != 'Canceled'" not in calendar_query
        # Trashed events remain excluded regardless of age; month bounds intact.
        assert "e.deleted_at IS NULL" in calendar_query
        assert "e.event_time >= $1" in calendar_query and "e.event_time < $2" in calendar_query
        assert params == ("2026-08-01", "2026-09-01")
        assert result["total_count"] == 0

    asyncio.run(run())
