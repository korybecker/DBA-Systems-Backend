"""
backend/db/migrations/074_directory_agent_lists.py

Adds the directory-list marker used by Homes.com agent-directory imports.

Directory lists are ordinary AGENT campaign lists operationally (claimable,
power-dialed, auto-pruned when emptied) but carry is_directory=1 so the Agents
sidebar can keep unconfirmed directory agents visually separate from confirmed
active/listing agents and from operator-created campaign lists.

Why a flag instead of list_type='DIRECTORY': existing agent-list queries,
claims, dialer routing, and auto-prune checks are all keyed to list_type AGENT.
A flag keeps those paths intact while still allowing a same-named directory
list ("Saint Louis, MO") to coexist with the active-agent market list.
"""

MIGRATION_VERSION = 74
MIGRATION_NAME = "directory_agent_lists"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE campaign_lists
            ADD COLUMN IF NOT EXISTS is_directory INTEGER NOT NULL DEFAULT 0
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_campaign_lists_directory
            ON campaign_lists (is_directory)
            WHERE deleted_at IS NULL AND is_directory = 1
        """,
    ]
