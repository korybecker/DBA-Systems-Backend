"""
Unit tests for recurring follow-up series (migration 025 + events/service.py).

Covers:

  1. compute_recurrence_instances — the pure pattern-expansion function
     (per-weekday times, start date mid-cycle, until cap, cutoff cap).
  2. CreateEventRequest recurrence validation — all-or-none fields, ISO
     weekday range, no duplicates, times keys exactly matching weekdays,
     HH:MM format, and end date not before the start date.
  3. create_event with recurrence fields materializes every instance as a
     real events row carrying the denormalized series rule, and returns the
     series summary (recurrence_id / event_count / next_occurrence).
  4. expand_recurrences — lazy rolling-window extension: series whose furthest
     instance has fallen behind the cutoff get new instances, deduped against
     existing rows so moved/canceled instances are never re-created.
  5. stop_recurring_series — soft-deletes every remaining instance so the
     series disappears from the calendar (stops future expansion).
  6. Restoring a single instance of a canceled series revives the series
     (clears the cancel marker so expansion resumes).

Run: pytest backend/test_events_recurrence.py
"""
import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest
from pydantic import ValidationError

from events.schemas import CreateEventRequest, UpdateEventRequest
from events.service import EventService, compute_recurrence_instances


# ─────────────────────────────────────────────────────────────────────────────
# In-memory events-table stand-in supporting exactly the SQL shapes the
# recurrence flows issue (multi-column INSERT, group-by expansion query,
# per-series event_time lookup, series template lookup, stop/revive UPDATEs)
# ─────────────────────────────────────────────────────────────────────────────

class FakeEventsDB:
    def __init__(self, rows=None):
        self.rows = list(rows) if rows else []
        self.queries: list[tuple[str, tuple]] = []

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def execute(self, query, *params):
        self.queries.append((query, params))
        if query.strip().startswith("INSERT INTO events"):
            if len(params) >= 19:
                self.rows.append({
                    "id": params[0], "lead_id": params[1], "agent_id": params[2],
                    "buyer_id": params[3], "event_time": params[4],
                    "outcome_notes": params[5], "status": params[6],
                    "operator_id": params[7], "created_at": params[8],
                    "updated_at": params[9], "organization_id": params[10],
                    "recurrence_id": params[11], "recurrence_start": params[12],
                    "recurrence_weekdays": params[13], "recurrence_times": params[14],
                    "recurrence_until": params[15], "recurrence_canceled_at": params[16],
                    "recurrence_occurrence_date": params[17],
                    "assigned_operator_id": params[18],
                    "assigned_by_operator_id": params[19] if len(params) > 19 else None,
                    "assigned_at": params[20] if len(params) > 20 else None,
                })
            return "INSERT 0 1"
        if "UPDATE sms_conversation_commitments" in query:
            return "UPDATE 0"
        if "SET recurrence_canceled_at = NULL" in query:
            rid = params[1]
            for r in self.rows:
                if r["recurrence_id"] == rid and r["recurrence_canceled_at"]:
                    r["recurrence_canceled_at"] = None
            return "UPDATE 0"
        if "SET deleted_at = $1, updated_at = $1" in query:
            rid = params[1]
            n = 0
            for r in self.rows:
                if r["recurrence_id"] == rid and not r.get("deleted_at"):
                    r["deleted_at"] = params[0]
                    n += 1
            return f"UPDATE {n}"
        if query.strip().startswith("UPDATE events") and "WHERE id = $3" in query:
            eid = params[2]
            for r in self.rows:
                if r["id"] == eid:
                    r["status"] = params[0]
                    r["updated_at"] = params[1]
            return "UPDATE 1"
        raise NotImplementedError(f"Unexpected execute: {query}")

    async def fetch(self, query, *params):
        self.queries.append((query, params))
        if "GROUP BY recurrence_id" in query:
            cutoff = params[0]
            groups: dict[str, dict] = {}
            for r in self.rows:
                if not r.get("recurrence_id") or r.get("recurrence_canceled_at") or r.get("deleted_at"):
                    continue
                g = groups.setdefault(r["recurrence_id"], {
                    "recurrence_id": r["recurrence_id"],
                    "start_date": r["recurrence_start"],
                    "weekdays": r["recurrence_weekdays"],
                    "times": r["recurrence_times"],
                    "until_date": r["recurrence_until"],
                    "max_event_time": r["event_time"],
                })
                g["max_event_time"] = max(g["max_event_time"], r["event_time"])
            return [g for g in groups.values() if g["max_event_time"] < cutoff]
        if query.strip().startswith("SELECT event_time, recurrence_occurrence_date FROM events WHERE recurrence_id"):
            rid = params[0]
            return [
                {
                    "event_time": r["event_time"],
                    "recurrence_occurrence_date": r.get("recurrence_occurrence_date"),
                }
                for r in self.rows if r["recurrence_id"] == rid
            ]
        raise NotImplementedError(f"Unexpected fetch: {query}")

    async def fetchrow(self, query, *params):
        self.queries.append((query, params))
        if "RETURNING" in query:
            # An UPDATE ... RETURNING executes the update and returns the row.
            eid = params[2]
            for r in self.rows:
                if r["id"] == eid:
                    previous_event_time = r["event_time"]
                    previous_assigned_operator_id = r.get("assigned_operator_id")
                    r["status"] = params[0]
                    r["updated_at"] = params[1]
                    row = dict(r)
                    row["notes"] = r["outcome_notes"]
                    row["previous_event_time"] = previous_event_time
                    row["previous_assigned_operator_id"] = previous_assigned_operator_id
                    return row
            return None
        if "SELECT recurrence_id FROM events WHERE id" in query:
            for r in self.rows:
                if r["id"] == params[0] and not r.get("deleted_at"):
                    return {"recurrence_id": r["recurrence_id"]}
            return None
        if "FROM events WHERE id = $1" in query:
            # Plain event SELECT (create_event echo) — not needed by assertions.
            return None
        if "SELECT id FROM leads" in query or "SELECT id FROM agents" in query:
            # Ownership validation lookup in EventService._validate_owner.
            return {"id": params[0]}
        if "ORDER BY event_time ASC LIMIT 1" in query:
            cands = [r for r in self.rows if r["recurrence_id"] == params[0] and not r.get("deleted_at")]
            if not cands:
                return None
            t = min(cands, key=lambda r: r["event_time"])
            return {
                "lead_id": t["lead_id"], "agent_id": t["agent_id"],
                "buyer_id": t.get("buyer_id"),
                "notes": t["outcome_notes"], "operator_id": t["operator_id"],
                "organization_id": t["organization_id"],
                "assigned_operator_id": t.get("assigned_operator_id"),
            }
        raise NotImplementedError(f"Unexpected fetchrow: {query}")

    async def fetchval(self, query, *params):
        raise NotImplementedError("fetchval is not used by recurrence flows")


def make_series_row(rec_id, event_time, status="Pending", start="2026-08-01",
                    weekdays="[1,3]", times='{"1":"09:00","3":"14:00"}', until=None,
                    occurrence_date=None):
    return {
        "id": f"evt-{len(rec_id)}{event_time}", "lead_id": "lead-1", "agent_id": None,
        "buyer_id": None,
        "event_time": event_time, "outcome_notes": "Weekly check-in", "status": status,
        "operator_id": "admin", "organization_id": "org-1",
        "created_at": "2026-08-01T00:00:00+00:00", "updated_at": "2026-08-01T00:00:00+00:00",
        "recurrence_id": rec_id, "recurrence_start": start, "recurrence_weekdays": weekdays,
        "recurrence_times": times, "recurrence_until": until, "recurrence_canceled_at": None,
        "recurrence_occurrence_date": occurrence_date if occurrence_date is not None else event_time[:10],
        "assigned_operator_id": None,
    }


# ─────────────────────────────────────────────────────────────────────────────
# 1. Pure pattern-expansion function
# ─────────────────────────────────────────────────────────────────────────────

def test_compute_instances_basic_pattern_and_times():
    instances = compute_recurrence_instances(
        "2026-08-03",  # Monday
        [1, 3, 5],
        {"1": "09:00", "3": "14:00", "5": "10:00"},
        None,
        "2026-08-17",
    )
    assert instances == [
        "2026-08-03T09:00:00",
        "2026-08-05T14:00:00",
        "2026-08-07T10:00:00",
        "2026-08-10T09:00:00",
        "2026-08-12T14:00:00",
        "2026-08-14T10:00:00",
        "2026-08-17T09:00:00",
    ]


def test_compute_instances_start_mid_cycle():
    # Start date is a Tuesday; pattern Mon/Wed — first instance is Wednesday.
    instances = compute_recurrence_instances(
        "2026-08-04", [1, 3], {"1": "09:00", "3": "14:00"}, None, "2026-08-10"
    )
    assert instances[0] == "2026-08-05T14:00:00"
    assert instances[1] == "2026-08-10T09:00:00"


def test_compute_instances_until_caps_window():
    instances = compute_recurrence_instances(
        "2026-08-03", [1, 3], {"1": "09:00", "3": "14:00"}, "2026-08-09", "2026-08-31"
    )
    assert instances == ["2026-08-03T09:00:00", "2026-08-05T14:00:00"]


def test_compute_instances_until_before_start_returns_empty():
    instances = compute_recurrence_instances(
        "2026-08-10", [1], {"1": "09:00"}, "2026-08-03", "2026-09-01"
    )
    assert instances == []


def test_compute_instances_cutoff_caps_window():
    instances = compute_recurrence_instances(
        "2026-08-03", [1], {"1": "09:00"}, None, "2026-08-04"
    )
    assert instances == ["2026-08-03T09:00:00"]


# ─────────────────────────────────────────────────────────────────────────────
# 2. Request validation
# ─────────────────────────────────────────────────────────────────────────────

def test_recurrence_fields_must_be_all_or_none():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[1, 3],
        )


def test_recurrence_rejects_weekday_out_of_range():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[0, 3],
            recurrence_times={"0": "09:00", "3": "14:00"},
        )
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[8],
            recurrence_times={"8": "09:00"},
        )


def test_recurrence_rejects_duplicate_weekdays():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[3, 3],
            recurrence_times={"3": "09:00"},
        )


def test_recurrence_rejects_empty_weekday_selection():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[],
            recurrence_times={},
        )


def test_recurrence_times_keys_must_match_weekdays():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[1, 3],
            recurrence_times={"1": "09:00"},  # missing Wednesday
        )


def test_recurrence_rejects_bad_time_format():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[1],
            recurrence_times={"1": "9am"},
        )


def test_recurrence_until_must_not_precede_start():
    with pytest.raises(ValidationError):
        CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[1],
            recurrence_times={"1": "09:00"},
            recurrence_until="2026-08-18",
        )


def test_recurrence_valid_request_passes():
    req = CreateEventRequest(
        lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
        recurrence_weekdays=[1, 3, 5],
        recurrence_times={"1": "09:00", "3": "14:00", "5": "10:00"},
        recurrence_until="2026-11-30",
    )
    assert req.recurrence_weekdays == [1, 3, 5]


def test_plain_event_without_recurrence_passes():
    req = CreateEventRequest(lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n")
    assert req.recurrence_weekdays is None


# ─────────────────────────────────────────────────────────────────────────────
# 3. Creating a series materializes instances
# ─────────────────────────────────────────────────────────────────────────────

def test_create_recurring_series_materializes_instances():
    async def run():
        db = FakeEventsDB()
        service = EventService(db)
        data = CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="Weekly check-in",
            recurrence_weekdays=[1, 3, 5],
            recurrence_times={"1": "09:00", "3": "14:00", "5": "10:00"},
        )
        result = await service.create_event(data, operator_id="admin", organization_id="org-1")

        assert result["event_count"] == len(db.rows) > 0
        assert result["recurrence_id"]
        # next_occurrence is the first materialized instance (start date is
        # Wednesday 2026-08-19, so the first instance is that Wednesday 14:00).
        assert result["next_occurrence"] == db.rows[0]["event_time"]

        for row in db.rows:
            assert row["recurrence_id"] == result["recurrence_id"]
            assert row["recurrence_weekdays"] == json.dumps([1, 3, 5])
            assert row["recurrence_times"] == json.dumps({"1": "09:00", "3": "14:00", "5": "10:00"})
            assert row["status"] == "Pending"
            assert row["organization_id"] == "org-1"
            assert row["outcome_notes"] == "Weekly check-in"
            # The canonical pattern date is recorded on every instance so a
            # later per-instance reschedule can still block its original slot.
            assert row["recurrence_occurrence_date"] == row["event_time"][:10]

        times = [r["event_time"] for r in db.rows]
        assert "2026-08-19T14:00:00" in times  # Wednesday at Wednesday's time
        assert "2026-08-24T09:00:00" in times  # following Monday
        # ascending order, one instance per pattern date
        assert times == sorted(times)
        assert len(set(times)) == len(times)

    asyncio.run(run())


def test_create_recurring_series_respects_until():
    async def run():
        db = FakeEventsDB()
        service = EventService(db)
        data = CreateEventRequest(
            lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n",
            recurrence_weekdays=[1],
            recurrence_times={"1": "09:00"},
            recurrence_until="2026-08-31",
        )
        result = await service.create_event(data, organization_id="org-1")
        # Mondays from 2026-08-19 through 2026-08-31: 24th + 31st.
        assert result["event_count"] == 2
        assert [r["event_time"] for r in db.rows] == [
            "2026-08-24T09:00:00",
            "2026-08-31T09:00:00",
        ]

    asyncio.run(run())


def test_create_plain_event_has_no_recurrence_columns():
    async def run():
        db = FakeEventsDB()
        service = EventService(db)
        await service.create_event(
            CreateEventRequest(lead_id="lead-1", event_time="2026-08-19T09:00:00", notes="n"),
            organization_id="org-1",
        )
        # Plain path inserts 18 columns (incl. buyer_id, assignee,
        # migration-089 assigned_by/assigned_at and migration-102 Phase 2D
        # purpose/source/booked attribution, no recurrence), then SELECTs back.
        insert_query, params = next(
            (q, p) for q, p in db.queries if "INSERT INTO events" in q
        )
        assert "INSERT INTO events" in insert_query
        assert len(params) == 18
        select_query, _ = next(
            (q, p) for q, p in db.queries if "recurrence_id" in q and q.lstrip().startswith("SELECT")
        )
        assert "recurrence_id" in select_query

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Lazy rolling-window expansion
# ─────────────────────────────────────────────────────────────────────────────

def test_expand_recurrences_generates_future_instances_only():
    async def run():
        # Series started 2026-08-01 (Mon/Wed 09:00/14:00), with instances only
        # through 2026-08-03 — far behind the rolling cutoff.
        db = FakeEventsDB(rows=[
            make_series_row("rec-1", "2026-08-03T09:00:00", start="2026-08-01"),
        ])
        service = EventService(db)
        added = await service.expand_recurrences(organization_id="org-1")

        assert added == len(db.rows) - 1
        times = [r["event_time"] for r in db.rows]
        # Existing instance is preserved untouched.
        assert "2026-08-03T09:00:00" in times
        # Next pattern date after the existing instance.
        assert "2026-08-05T14:00:00" in times
        assert "2026-08-10T09:00:00" in times
        # All rows still carry the series rule.
        for r in db.rows:
            assert r["recurrence_id"] == "rec-1"

    asyncio.run(run())


def test_expand_recurrences_dedupes_existing_instances():
    async def run():
        # Existing instances at the pattern's canonical times; expansion must
        # not duplicate them even though the window starts before them.
        db = FakeEventsDB(rows=[
            make_series_row("rec-1", "2026-08-05T14:00:00", start="2026-08-01"),
            make_series_row("rec-1", "2026-08-10T09:00:00", start="2026-08-01"),
        ])
        service = EventService(db)
        added = await service.expand_recurrences(organization_id="org-1")

        times = [r["event_time"] for r in db.rows]
        assert times.count("2026-08-05T14:00:00") == 1
        assert times.count("2026-08-10T09:00:00") == 1
        assert added == len(db.rows) - 2

    asyncio.run(run())


def test_expand_recurrences_does_not_regenerate_rescheduled_occurrence():
    async def run():
        # One occurrence was rescheduled from Wed 14:00 to Wed 15:00. Its
        # event_time moved, but recurrence_occurrence_date still marks the
        # original pattern date (2026-08-05). Expansion must NOT recreate the
        # vacated 14:00 slot — that was the duplicate-on-reschedule bug.
        db = FakeEventsDB(rows=[
            make_series_row("rec-1", "2026-08-03T09:00:00", start="2026-08-01"),
            make_series_row(
                "rec-1", "2026-08-05T15:00:00", start="2026-08-01",
                occurrence_date="2026-08-05",
            ),
        ])
        service = EventService(db)
        await service.expand_recurrences(organization_id="org-1")

        times = [r["event_time"] for r in db.rows]
        # The moved occurrence survives exactly once, at its new time.
        assert times.count("2026-08-05T15:00:00") == 1
        # Its original canonical slot is never resurrected.
        assert "2026-08-05T14:00:00" not in times
        # The series still rolls forward with future canonical instances.
        assert "2026-08-10T09:00:00" in times

    asyncio.run(run())


def test_expand_recurrences_skips_canceled_and_ended_series():
    async def run():
        # Series A: canceled — must never expand again.
        # Series B: ended (until already passed the start) — nothing to add.
        db = FakeEventsDB(rows=[
            make_series_row("rec-canceled", "2026-08-03T09:00:00", start="2026-08-01"),
            make_series_row("rec-ended", "2026-08-03T09:00:00", start="2026-08-01",
                            until="2026-08-02"),
        ])
        db.rows[0]["recurrence_canceled_at"] = "2026-08-02T00:00:00+00:00"
        service = EventService(db)
        added = await service.expand_recurrences(organization_id="org-1")
        assert added == 0
        assert len(db.rows) == 2

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. Stopping a whole series removes it
# ─────────────────────────────────────────────────────────────────────────────

def test_stop_recurring_series_soft_deletes_every_instance():
    async def run():
        db = FakeEventsDB(rows=[
            make_series_row("rec-1", "2026-08-03T09:00:00", status="Completed"),
            make_series_row("rec-1", "2026-08-05T14:00:00", status="Pending"),
            make_series_row("rec-1", "2026-08-10T09:00:00", status="Pending"),
        ])
        service = EventService(db)
        removed = await service.stop_recurring_series("rec-1", organization_id="org-1")

        # Regression: the org-scope clause must bind $3. The old cancel code
        # reused $2, passing 3 args for a 2-placeholder statement — real
        # Postgres raised InterfaceError, so "Stop Recurring" silently failed
        # for every org-scoped (i.e. all real) request.
        update_queries = [q for q, _ in db.queries if "UPDATE events" in q]
        assert update_queries
        for q in update_queries:
            assert "organization_id = $3" in q, q

        # Every instance — including Completed history — is soft-deleted so the
        # series disappears from the calendar in every month.
        assert removed == 3
        for r in db.rows:
            assert r["deleted_at"] is not None

        # Expansion must no longer touch the stopped series (its rows are gone).
        added = await service.expand_recurrences(organization_id="org-1")
        assert added == 0
        assert len(db.rows) == 3

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 6. Restoring one instance revives a canceled series
# ─────────────────────────────────────────────────────────────────────────────

def test_restore_to_pending_revives_canceled_series():
    async def run():
        db = FakeEventsDB(rows=[
            make_series_row("rec-1", "2026-08-03T09:00:00", status="Canceled"),
            make_series_row("rec-1", "2026-08-05T14:00:00", status="Canceled"),
        ])
        db.rows[0]["id"] = "evt-target"
        for r in db.rows:
            r["recurrence_canceled_at"] = "2026-08-02T00:00:00+00:00"
            r["updated_at"] = "2026-08-02T00:00:00+00:00"

        service = EventService(db)
        updated = await service.update_event(
            "evt-target", UpdateEventRequest(status="Pending"), organization_id="org-1"
        )
        assert updated["status"] == "Pending"
        # The cancel marker is cleared on every remaining instance.
        for r in db.rows:
            assert r["recurrence_canceled_at"] is None

        # Expansion resumes for the revived series.
        added = await service.expand_recurrences(organization_id="org-1")
        assert added == len(db.rows) - 2

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Migration 055 — recurrence occurrence uniqueness (audit PR 1, used by PR 2)
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_055_adds_events_recurrence_unique_index():
    import importlib.util as _ilu

    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "055_integrity_indexes.py",
    )
    spec = _ilu.spec_from_file_location("migration_055", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 55
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    # Dedupe runs before the partial unique index so it can build, and the
    # index only covers true occurrences (both columns non-NULL).
    assert "DELETE FROM events a USING events b" in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_recurrence_occurrence_unique" in sql
    assert "WHERE recurrence_id IS NOT NULL AND recurrence_occurrence_date IS NOT NULL" in sql


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
