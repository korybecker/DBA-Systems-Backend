"""
backend/db/migrations/026_agent_license_location.py

Migration 026: Agent license location (website self-signup).

- agents.licensed_city / agents.licensed_state columns so the public
  self-signup form (main website, POST /api/agents/signup) can store where
  an agent is licensed, mirroring how buyer self-signup stores buyer_markets
  instead of silently dropping the fields the form collects.
"""

MIGRATION_VERSION = 26
MIGRATION_NAME = "026_agent_license_location"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS licensed_city TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS licensed_state TEXT",
    ]
