"""
backend/db/migrations/049_marketing_send_test_flag.py

Migration 049:
Adds marketing_sends.is_test so the send log can distinguish a deliberate test
send (one recipient, sent while validating the module) from a real broadcast.
Test sends are created by POST /api/marketing/entries/{id}/send-test.

Idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 49
MIGRATION_NAME = "marketing_send_test_flag"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS is_test INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_marketing_sends_is_test ON marketing_sends(is_test)",
    ]
