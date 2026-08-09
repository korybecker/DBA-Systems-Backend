"""
backend/db/migrations/001_add_events_deleted_at.py

Migration 001: Add deleted_at column to events table for soft-delete support.
"""

MIGRATION_VERSION = 1
MIGRATION_NAME = "001_add_events_deleted_at"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS deleted_at TEXT",
    ]
