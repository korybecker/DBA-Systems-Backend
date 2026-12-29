"""
backend/db/migrations/104_phase2e_response_workflow.py

Phase 2E-2 additive tables for conversation scheduling commitments and
conservative Texted Back migration auditing. No existing columns/constraints
from applied migrations are modified (094-102 remain untouched).
"""

from __future__ import annotations

MIGRATION_VERSION = 104
MIGRATION_NAME = "phase2e_response_workflow"


def get_migration_sql() -> list[str]:
    return [stmt.strip() for stmt in r"""
    -- Scheduled follow-up/appointment/callback commitments created from a
    -- Messages conversation. Kept independent from the response obligation so
    -- scheduled deadlines and unanswered-message deadlines stay independently
    -- measurable (15-minute grace applied by the worker).
    CREATE TABLE IF NOT EXISTS sms_conversation_commitments (
        id TEXT PRIMARY KEY,
        organization_id TEXT NOT NULL,
        conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
        obligation_id TEXT,
        event_id TEXT,
        callback_obligation_id TEXT,
        commitment_type TEXT NOT NULL CHECK (commitment_type IN ('follow_up', 'callback', 'appointment')),
        scheduled_for TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'completed', 'cancelled', 'overdue')),
        notes TEXT,
        created_by_operator_id TEXT,
        assigned_operator_id TEXT,
        overdue_notified_at TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_sms_commitments_conversation
        ON sms_conversation_commitments (conversation_id, status, scheduled_for);
    CREATE INDEX IF NOT EXISTS idx_sms_commitments_org_due
        ON sms_conversation_commitments (organization_id, status, scheduled_for);

    -- One row per legacy Texted Back contact evaluated by the dry-run/apply
    -- migrator, preserving classification counts and read-only review items.
    CREATE TABLE IF NOT EXISTS sms_texted_back_migration_items (
        id TEXT PRIMARY KEY,
        organization_id TEXT,
        legacy_list_id TEXT NOT NULL,
        entity_kind TEXT NOT NULL,
        entity_id TEXT NOT NULL,
        phone_key TEXT,
        category TEXT NOT NULL,
        reason TEXT,
        conversation_id TEXT,
        obligation_id TEXT,
        details TEXT,
        applied INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    CREATE UNIQUE INDEX IF NOT EXISTS uq_sms_tb_migration_item
        ON sms_texted_back_migration_items (legacy_list_id, entity_kind, entity_id);
    CREATE INDEX IF NOT EXISTS idx_sms_tb_migration_org_category
        ON sms_texted_back_migration_items (organization_id, category);
    """.split(";") if stmt.strip()]
