"""
backend/db/migrations/108_phase3c_work_state_ledger.py

Phase 3C additive: per-call outcome contribution ledger so Work State can be
reconciled idempotently (including post-call corrections) without duplicating
no-contact attempts or undoing independent actions.
"""

from __future__ import annotations

MIGRATION_VERSION = 108
MIGRATION_NAME = "108_phase3c_work_state_ledger"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS work_state_call_events (
            id TEXT PRIMARY KEY,
            source_key TEXT NOT NULL UNIQUE,
            source_call_log_id TEXT,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead','agent','buyer')),
            entity_id TEXT NOT NULL,
            outcome TEXT NOT NULL,
            counted_no_contact INTEGER NOT NULL DEFAULT 0,
            completed_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_work_state_call_events_entity ON work_state_call_events(entity_type, entity_id, completed_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_work_state_call_events_call ON work_state_call_events(source_call_log_id)",
        "ALTER TABLE contact_work_state ADD COLUMN IF NOT EXISTS last_inbound_engagement_at TEXT",
        "ALTER TABLE contact_work_state ADD COLUMN IF NOT EXISTS parked_follow_up_at TEXT",
    ]
