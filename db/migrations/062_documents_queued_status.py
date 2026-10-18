"""
backend/db/migrations/062_documents_queued_status.py

Migration 062: allow the persist-before-send `queued` documents status.

`DocumensoService._reserve_document_dispatch` inserts a `documents` row with
status 'queued' BEFORE calling Resend/Documenso, so a retry cannot mint a
second legally binding envelope or draft email. Migration 015's CHECK constraint
was never widened to include that value, so every draft and official dispatch
failed with CheckViolationError instead of sending. This migration widens the
constraint to the full set of statuses the code writes.

Idempotent: drops only the known constraint name and re-adds it.
"""

from __future__ import annotations

MIGRATION_VERSION = 62
MIGRATION_NAME = "documents_queued_status"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE documents DROP CONSTRAINT IF EXISTS documents_status_check",
        """
        ALTER TABLE documents ADD CONSTRAINT documents_status_check
        CHECK (status IN (
            'queued', 'draft_sent', 'sent', 'viewed',
            'completed', 'declined', 'expired', 'voided'
        ))
        """,
    ]