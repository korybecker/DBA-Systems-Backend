"""
backend/db/migrations/040_agent_description.py

Migration 040: agents.description column.

Every agent-side notes write in the power dialer — Qualify to Lead, the other
dispositions, follow-up scheduling, and the No Answer move — PATCHes
`description: <notes>`. AgentService.update_agent writes a `description` column,
and AgentResponse / the frontend Agent type both expose it, but no schema path
ever created the column. Result: every one of those PATCHes raised
`UndefinedColumnError` -> 500, so agent notes were silently unsaveable.

The column is nullable with no default, so this is a safe no-op for existing
rows. Head before this migration: 039.
"""

from __future__ import annotations

MIGRATION_VERSION = 40
MIGRATION_NAME = "040_agent_description"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS description TEXT",
    ]
