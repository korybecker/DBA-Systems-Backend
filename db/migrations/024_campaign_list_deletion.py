"""
backend/db/migrations/024_campaign_list_deletion.py

Migration 024: Campaign list deletion (soft-delete).

- campaign_lists.deleted_at column so operator-created lists can be removed
  without breaking the leads.list_id / agents.list_id FK references.
  Deleting a list soft-deletes its member prospects/agents first (service
  layer), so the list rows become invisible to every read path.

Seeded system lists are never deleted (enforced in lists/service.py via the
SYSTEM_LIST_IDS registry, mirrored from migration 006).
"""

MIGRATION_VERSION = 24
MIGRATION_NAME = "024_campaign_list_deletion"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS deleted_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_deleted_at ON campaign_lists(deleted_at)",
    ]
