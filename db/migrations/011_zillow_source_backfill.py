"""
backend/db/migrations/011_zillow_source_backfill.py

Migration 011: Zillow source backfill for bookmarklet-scraped records.

The Zillow bookmarklet (frontend/src/bookmarklet/) now sends
lead_source='Zillow' and the ingest service stamps source='Zillow' on
newly scraped agents. This backfills rows scraped before that change:

- leads in the 'Agent Listing' stage (only reachable via the bookmarklet
  ingest override) with no lead_source get 'Zillow'.
- agents with a scraped placeholder email (@scraped.com — only ever
  minted by the bookmarklet) and no source get 'Zillow'. Manually created
  agents are untouched.
"""

MIGRATION_VERSION = 11
MIGRATION_NAME = "011_zillow_source_backfill"


def get_migration_sql() -> list[str]:
    return [
        "UPDATE leads SET lead_source = 'Zillow' WHERE kanban_stage = 'Agent Listing' AND lead_source IS NULL",
        "UPDATE agents SET source = 'Zillow' WHERE email LIKE '%@scraped.com' AND source IS NULL",
    ]
