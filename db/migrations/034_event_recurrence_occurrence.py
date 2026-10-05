"""
backend/db/migrations/034_event_recurrence_occurrence.py

Migration 034: Track the original pattern date of each recurring instance.

Migration 025 materialized every instance of a weekly recurring series as a
real events row and lazy expansion (`EventService.expand_recurrences`) topped
the series up on reads by comparing canonical pattern timestamps against the
`event_time` values already present. That dedupe broke as soon as a single
occurrence was rescheduled: the moved row no longer sat at its canonical
time, so the next read treated the vacated slot as "not yet materialized"
and inserted a duplicate of the very occurrence the user had moved.

`recurrence_occurrence_date` records which pattern date a row represents,
independent of its (possibly rescheduled) `event_time`:

- On series creation every instance stores its canonical YYYY-MM-DD date.
- Rescheduling a single occurrence (the documented "exception to the series")
  changes `event_time` but leaves `recurrence_occurrence_date` untouched.
- Expansion now dedupes by this column, so a moved occurrence blocks its
  original slot from being regenerated while the rest of the series keeps
  rolling forward.

Existing series rows are backfilled from `event_time` (before this migration
that was by definition the canonical pattern date); NULL only ever appears on
plain one-off events, which carry no recurrence_id.
"""

MIGRATION_VERSION = 34
MIGRATION_NAME = "034_event_recurrence_occurrence"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_occurrence_date TEXT",
        # Backfill existing instances with the date they were generated for.
        "UPDATE events SET recurrence_occurrence_date = substr(event_time, 1, 10) "
        "WHERE recurrence_id IS NOT NULL AND recurrence_occurrence_date IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_events_recurrence_occurrence "
        "ON events(recurrence_id, recurrence_occurrence_date)",
    ]
