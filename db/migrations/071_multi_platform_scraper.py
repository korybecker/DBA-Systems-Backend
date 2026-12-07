"""
backend/db/migrations/071_multi_platform_scraper.py

Adds the contact-enrichment columns the multi-platform bookmarklet writes and
the per-market platform search configuration used by the Market Search modal.

Agents gain:
  - phone_secondary: broker/office phone when a direct agent phone is primary
    (or the direct phone when only a broker number was available first).
  - phone_type: where the primary phone came from (direct/listing/broker/profile).
  - brokerage: the listing brokerage/office, needed to disambiguate common
    names and to avoid merging agents on shared broker phone numbers.

Markets gain:
  - platform_config: JSON text of per-platform saved search URLs/IDs. Kept as
    TEXT (not JSONB) per the repo's JSON-in-TEXT convention; the service layer
    serializes/deserializes and the API exposes a dict.
"""

MIGRATION_VERSION = 71
MIGRATION_NAME = "multi_platform_scraper"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE agents
            ADD COLUMN IF NOT EXISTS phone_secondary TEXT
        """,
        """
        ALTER TABLE agents
            ADD COLUMN IF NOT EXISTS phone_type TEXT
        """,
        """
        ALTER TABLE agents
            ADD COLUMN IF NOT EXISTS brokerage TEXT
        """,
        """
        ALTER TABLE markets
            ADD COLUMN IF NOT EXISTS platform_config TEXT
        """,
    ]

