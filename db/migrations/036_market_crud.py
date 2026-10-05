"""
backend/db/migrations/036_market_crud.py

Migration 036: lifecycle columns for the markets table.

The Market Search Engine's market list is now editable from the Agents page
(create / update / deactivate / delete). Soft-delete is the repo-wide default,
so markets gains `deleted_at`; `created_at` / `updated_at` follow the entity
table convention and let the row editor show audit context.

Columns are nullable so the ALTER is a safe no-op for existing seeded rows
(backfilled lazily). Head before this migration: 035.
"""

MIGRATION_VERSION = 36
MIGRATION_NAME = "036_market_crud"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE markets ADD COLUMN IF NOT EXISTS created_at TEXT",
        "ALTER TABLE markets ADD COLUMN IF NOT EXISTS updated_at TEXT",
        "ALTER TABLE markets ADD COLUMN IF NOT EXISTS deleted_at TEXT",
        # Every active-market read filters deleted_at IS NULL.
        "CREATE INDEX IF NOT EXISTS idx_markets_deleted_at ON markets(deleted_at)",
    ]
