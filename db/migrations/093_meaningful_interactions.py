"""
backend/db/migrations/093_meaningful_interactions.py

Migration 093: durable meaningful-interaction records.

Stores each meaningful conversation/interaction with a reference to its
originating event where one exists (call_sid, SMS message id) or as a manually
logged conversation. Partial unique index on (source_type, source_id) prevents
duplicate records from the same underlying call/SMS event; manual conversations
have no source_id and may repeat.
"""

from __future__ import annotations

MIGRATION_VERSION = 93
MIGRATION_NAME = "093_meaningful_interactions"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS contact_meaningful_interactions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('agent', 'buyer', 'lead')),
            entity_id TEXT NOT NULL,
            source_type TEXT NOT NULL CHECK (
                source_type IN ('call', 'sms', 'manual_conversation')
            ),
            source_id TEXT,
            notes TEXT,
            logged_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            occurred_at TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_meaningful_interactions_source "
        "ON contact_meaningful_interactions(source_type, source_id) "
        "WHERE source_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_meaningful_interactions_entity "
        "ON contact_meaningful_interactions(entity_type, entity_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_meaningful_interactions_org "
        "ON contact_meaningful_interactions(organization_id, occurred_at DESC)",
    ]
