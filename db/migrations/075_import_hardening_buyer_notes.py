"""
backend/db/migrations/075_import_hardening_buyer_notes.py

Migration 075 — Import hardening + buyer dialer notes.

- buyers.notes: operator-written call notes persisted from the buyer power
  dialer (move/no-answer payloads) and editable by admins through the Buyers
  page details modal.
- campaign_lists.import_request_id: optional client-generated idempotency key
  for CSV bulk imports. A retried request (or a status check after a gateway
  timeout) resolves to the already-created list instead of creating a
  duplicate list; the partial unique index serializes concurrent retries.
"""

MIGRATION_VERSION = 75
MIGRATION_NAME = "import_hardening_buyer_notes"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE buyers
            ADD COLUMN IF NOT EXISTS notes TEXT
        """,
        """
        ALTER TABLE campaign_lists
            ADD COLUMN IF NOT EXISTS import_request_id TEXT
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_campaign_lists_import_request_id
            ON campaign_lists (import_request_id)
            WHERE import_request_id IS NOT NULL
        """,
    ]
