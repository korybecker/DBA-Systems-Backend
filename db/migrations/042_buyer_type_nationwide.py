"""
backend/db/migrations/042_buyer_type_nationwide.py

Migration 042: buyer type + nationwide reach.

Two additions to `buyers`:

- `buyer_type` distinguishes ordinary Buyers from Developers (people who buy
  land/teardowns to build). Both live on the Buyers page; the public signup
  form and the admin form let the submitter pick one. Defaults to 'buyer' so
  existing rows and leads qualified from the dialer keep their meaning.
- `is_nationwide` marks a buyer who wants to receive every blast regardless of
  market (the admin/signup form disables the market picker when checked). Stored
  as INTEGER 0/1 per repo convention.

Every statement is idempotent per the migration contract. Head: 041.
"""

from __future__ import annotations

MIGRATION_VERSION = 42
MIGRATION_NAME = "042_buyer_type_nationwide"


def get_migration_sql() -> list[str]:
    return [
        # Enum-like column: DB CHECK mirrors VALID_BUYER_TYPES in
        # buyers/schemas.py and the frontend constants — update all together.
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS buyer_type TEXT NOT NULL DEFAULT 'buyer'",
        # DROP IF EXISTS + ADD is re-runnable and the constraint name is stable.
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_buyer_type_check",
        "ALTER TABLE buyers ADD CONSTRAINT buyers_buyer_type_check "
        "CHECK (buyer_type IN ('buyer', 'developer'))",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS is_nationwide INTEGER NOT NULL DEFAULT 0",
    ]
