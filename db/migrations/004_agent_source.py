"""
backend/db/migrations/004_agent_source.py

Migration 004: Agent lead-source tracking.

- agents.source column so manually-created agents can record where the
  contact came from (Facebook, Zillow, etc.), mirroring leads.lead_source.
"""

MIGRATION_VERSION = 4
MIGRATION_NAME = "004_agent_source"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS source TEXT",
        "CREATE INDEX IF NOT EXISTS idx_agents_source ON agents(source)",
    ]
