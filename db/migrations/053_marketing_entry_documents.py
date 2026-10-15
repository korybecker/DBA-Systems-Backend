"""
backend/db/migrations/053_marketing_entry_documents.py

Migration 053:
Adds marketing_entry_documents — the versioned set of contract PDFs attached to
an agent-offer marketing entry.

Why: an operator generating an agent-offer contract frequently needs to
preview, regenerate (V2, V3, …) after fixing contract defaults or a wrong
asking price, and revert to an earlier version before the final agent send-off.
Each generation is a persisted R2 object; the marketing send attaches every
listing's *current* version (capped so the Resend payload stays under 25 MB).

Shape:
- (entry_id, lead_id) is the version group; `is_current` marks the version the
  send uses. A partial unique index guarantees at most one current row per
  (entry_id, lead_id) among non-deleted rows.
- `pdf_storage_key` points at the R2 object; `filename` is the attachment name.
- `source` distinguishes generated contracts from future uploaded ones.

Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 53
MIGRATION_NAME = "marketing_entry_documents"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS marketing_entry_documents (
            id TEXT PRIMARY KEY,
            entry_id TEXT NOT NULL REFERENCES marketing_entries(id) ON DELETE CASCADE,
            lead_id TEXT,
            version INTEGER NOT NULL DEFAULT 1,
            is_current INTEGER NOT NULL DEFAULT 1,
            pdf_storage_key TEXT NOT NULL,
            filename TEXT NOT NULL,
            title TEXT,
            source TEXT NOT NULL DEFAULT 'generated'
                CHECK (source IN ('generated', 'uploaded')),
            created_by TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entry_documents_entry_id
            ON marketing_entry_documents(entry_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entry_documents_lead_id
            ON marketing_entry_documents(lead_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entry_documents_deleted_at
            ON marketing_entry_documents(deleted_at);
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS uq_marketing_entry_documents_current
            ON marketing_entry_documents(entry_id, COALESCE(lead_id, ''))
            WHERE is_current = 1 AND deleted_at IS NULL;
        """,
    ]
