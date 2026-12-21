"""
backend/db/migrations/086_event_assignee.py

Migration 086: appointment assignee on the shared events table.

Callers can now schedule an appointment for any operator in their
organization. `assigned_operator_id` stores the assignee's operators.id UUID
(whereas the legacy `operator_id` column keeps the creator's username for
attribution and analytics). Existing appointments are intentionally left
NULL so they stay visible to every calendar view.

Head: 085.
"""

from __future__ import annotations

MIGRATION_VERSION = 86
MIGRATION_NAME = "086_event_assignee"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS assigned_operator_id "
        "TEXT REFERENCES operators(id)",
        "CREATE INDEX IF NOT EXISTS idx_events_assigned_operator_id "
        "ON events (assigned_operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_assigned_operator_event_time "
        "ON events (assigned_operator_id, event_time)",
    ]
