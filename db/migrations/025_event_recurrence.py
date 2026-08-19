"""
backend/db/migrations/025_event_recurrence.py

Migration 025: Recurring event series.

Adds recurrence columns to the events table. Every instance of a weekly
recurring follow-up is a real events row (so calendar grouping, per-instance
status lifecycle, analytics, and the daily briefing all work unchanged);
the columns below link instances into a series and carry the denormalized
weekly pattern on every row:

- recurrence_id: groups all instances of one series (NULL for plain events)
- recurrence_start: YYYY-MM-DD the weekly pattern begins
- recurrence_weekdays: JSON array of ISO weekday numbers (1=Monday..7=Sunday)
- recurrence_times: JSON object mapping ISO weekday -> "HH:MM"
- recurrence_until: optional inclusive YYYY-MM-DD end date (NULL = indefinite)
- recurrence_canceled_at: ISO timestamp set when the whole series is canceled
  (stops lazy expansion and marks the series dead)

The rule is denormalized (repeated on every instance) so a series can be
read, expanded, and canceled from any of its rows without a join.
"""

MIGRATION_VERSION = 25
MIGRATION_NAME = "025_event_recurrence"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_id TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_start TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_weekdays TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_times TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_until TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS recurrence_canceled_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_events_recurrence_id ON events(recurrence_id)",
    ]
