"""
backend/test_events_trash_grouping.py

Unit tests for collapsing a stopped recurring follow-up series into a single
Trash entry (events/service.py).

Covers:

  1. get_trashed_events groups by COALESCE(recurrence_id, id) so every
     instance of a series appears as ONE row keyed by its recurrence_id,
     reporting instance_count, and counts groups (not rows) for pagination.
  2. bulk_restore matches on id OR recurrence_id, so restoring a collapsed
     series entry revives every trashed instance.
  3. bulk_permanent_delete matches on id OR recurrence_id, so deleting a
     collapsed series entry wipes every instance.

Run: pytest backend/test_events_trash_grouping.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from events.service import EventService


class FakeTrashDB:
    """Records (query, params); returns canned values for fetch/fetchval."""

    def __init__(self, rows=None, total=0, execute_status="UPDATE 3"):
        self.queries: list[tuple[str, tuple]] = []
        self.rows = rows or []
        self.total = total
        self.execute_status = execute_status

    async def fetchval(self, query, *params):
        self.queries.append((query, params))
        return self.total

    async def fetch(self, query, *params):
        self.queries.append((query, params))
        return self.rows

    async def execute(self, query, *params):
        self.queries.append((query, params))
        return self.execute_status


def test_get_trashed_events_groups_each_series_into_one_entry():
    async def run():
        grouped_row = {
            "id": "rec-1",  # group key = recurrence_id
            "lead_id": "lead-1",
            "agent_id": None,
            "event_time": "2026-08-03T09:00:00",
            "notes": "Weekly check-in",
            "status": "Pending",
            "created_at": "2026-08-01T00:00:00+00:00",
            "updated_at": "2026-08-01T00:00:00+00:00",
            "recurrence_id": "rec-1",
            "recurrence_start": "2026-08-01",
            "recurrence_weekdays": "[1]",
            "recurrence_times": '{"1":"09:00"}',
            "recurrence_until": None,
            "recurrence_canceled_at": None,
            "instance_count": 8,
        }
        db = FakeTrashDB(rows=[grouped_row], total=1)
        service = EventService(db)
        items, total = await service.get_trashed_events(organization_id="org-1")

        # Count query groups, so pagination counts series as one entry.
        count_query, count_params = db.queries[0]
        assert "GROUP BY COALESCE(recurrence_id, id)" in count_query
        assert count_params == ("org-1",)

        # Rows query dedupes per group and reports the occurrence count.
        rows_query, rows_params = db.queries[1]
        assert "DISTINCT ON (COALESCE(recurrence_id, id))" in rows_query
        assert "COUNT(*) OVER (PARTITION BY COALESCE(recurrence_id, id)) AS instance_count" in rows_query
        assert "deleted_at IS NOT NULL" in rows_query
        assert "organization_id = $1" in rows_query
        assert rows_params == ("org-1", 50, 0)

        assert total == 1
        assert len(items) == 1
        assert items[0]["id"] == "rec-1"
        assert items[0]["instance_count"] == 8

    asyncio.run(run())


def test_bulk_restore_matches_recurrence_id():
    async def run():
        db = FakeTrashDB(execute_status="UPDATE 8")
        service = EventService(db)
        restored = await service.bulk_restore(["rec-1"], organization_id="org-1")

        query, params = db.queries[0]
        assert "(id = ANY($2) OR recurrence_id = ANY($2))" in query
        assert "organization_id = $3" in query
        assert params[1] == ["rec-1"]
        assert restored == 8

    asyncio.run(run())


def test_bulk_permanent_delete_matches_recurrence_id():
    async def run():
        db = FakeTrashDB(execute_status="DELETE 8")
        service = EventService(db)
        deleted = await service.bulk_permanent_delete(["rec-1"], organization_id="org-1")

        query, params = db.queries[0]
        assert "(id = ANY($1) OR recurrence_id = ANY($1))" in query
        assert "deleted_at IS NOT NULL" in query
        assert "organization_id = $2" in query
        assert params[0] == ["rec-1"]
        assert deleted == 8

    asyncio.run(run())


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
