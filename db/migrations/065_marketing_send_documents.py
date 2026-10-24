"""
backend/db/migrations/065_marketing_send_documents.py

Migration 065:
Adds marketing_sends.document_ids so an agent-offer send can persist which
current contract versions it attached.

Why: the send modal now lets the operator send a subset of an entry's current
contracts. The dispatcher builds attachments per send row, so the selection must
travel with the queued row rather than being assumed to be "every current
document". NULL means the historical behavior (all current contracts, or the
legacy single uploaded PDF).

Stored as a JSON array of document ids in a TEXT column, matching the project's
TEXT timestamp/JSON conventions. Idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 65
MIGRATION_NAME = "marketing_send_documents"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS document_ids TEXT",
    ]
