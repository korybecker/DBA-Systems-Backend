"""
backend/db/migrations/016_org_call_recordings_enabled.py

Migration 016:
Adds call_recordings_enabled to organizations so admins can disable Twilio
call recording per organization (cost control). DEFAULT 1 preserves the
pre-toggle behavior — every existing call keeps recording until an admin
explicitly turns it off.
"""

from __future__ import annotations

MIGRATION_VERSION = 16
MIGRATION_NAME = "org_call_recordings_enabled"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE organizations
        ADD COLUMN IF NOT EXISTS call_recordings_enabled INTEGER NOT NULL DEFAULT 1;
        """
    ]
