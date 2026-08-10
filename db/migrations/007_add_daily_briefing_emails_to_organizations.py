"""
backend/db/migrations/007_add_daily_briefing_emails_to_organizations.py

Migration 007:
Adds daily_briefing_emails column to organizations table to support
organization-level recipient lists for daily email briefings.
"""

from __future__ import annotations

MIGRATION_VERSION = 7
MIGRATION_NAME = "add_daily_briefing_emails_to_organizations"


def get_migration_sql() -> list[str]:
    """
    Return SQL statements to execute for this migration.
    """
    return [
        """
        ALTER TABLE organizations 
        ADD COLUMN IF NOT EXISTS daily_briefing_emails TEXT;
        """
    ]