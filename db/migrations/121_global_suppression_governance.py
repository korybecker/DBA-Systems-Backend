"""
backend/db/migrations/121_global_suppression_governance.py

Phase 5F.1B.3 — Global suppression governance.

Additive schema for:
- System-owner designations (out-of-band provisioning only; no seeded owners)
- Delegated global suppression authority grants (auditable lifecycle)
- Append-only governance audit log

No existing suppression rows are rewritten and no authority is granted by the
migration.
"""

from __future__ import annotations

MIGRATION_VERSION = 121
MIGRATION_NAME = "global_suppression_governance"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS system_owner_designations (
            id TEXT PRIMARY KEY,
            operator_id TEXT NOT NULL REFERENCES operators(id),
            operator_identity TEXT NOT NULL,
            designated_by_identity TEXT NOT NULL,
            designated_at TEXT NOT NULL,
            reason TEXT NOT NULL CHECK (length(btrim(reason)) > 0),
            evidence_reference TEXT,
            removed_at TEXT,
            removed_by_identity TEXT,
            removal_reason TEXT,
            CHECK (
                (
                    removed_at IS NULL
                    AND removed_by_identity IS NULL
                    AND removal_reason IS NULL
                )
                OR (
                    removed_at IS NOT NULL
                    AND removed_by_identity IS NOT NULL
                    AND removal_reason IS NOT NULL
                    AND length(btrim(removal_reason)) > 0
                )
            )
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_system_owner_designations_active
            ON system_owner_designations(operator_id)
            WHERE removed_at IS NULL
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_system_owner_designations_operator
            ON system_owner_designations(operator_id, designated_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS global_suppression_grants (
            id TEXT PRIMARY KEY,
            delegate_operator_id TEXT NOT NULL REFERENCES operators(id),
            delegate_identity TEXT NOT NULL,
            granted_by_operator_id TEXT NOT NULL REFERENCES operators(id),
            granted_by_identity TEXT NOT NULL,
            granted_at TEXT NOT NULL,
            reason TEXT NOT NULL CHECK (length(btrim(reason)) > 0),
            revoked_at TEXT,
            revoked_by_operator_id TEXT REFERENCES operators(id),
            revoked_by_identity TEXT,
            revocation_reason TEXT,
            CHECK (
                (
                    revoked_at IS NULL
                    AND revoked_by_operator_id IS NULL
                    AND revoked_by_identity IS NULL
                    AND revocation_reason IS NULL
                )
                OR (
                    revoked_at IS NOT NULL
                    AND revoked_by_operator_id IS NOT NULL
                    AND revoked_by_identity IS NOT NULL
                    AND revocation_reason IS NOT NULL
                    AND length(btrim(revocation_reason)) > 0
                )
            )
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_global_suppression_grants_active
            ON global_suppression_grants(delegate_operator_id)
            WHERE revoked_at IS NULL
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_global_suppression_grants_delegate
            ON global_suppression_grants(delegate_operator_id, granted_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS governance_audit_log (
            seq BIGSERIAL UNIQUE,
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            action TEXT NOT NULL,
            actor_operator_id TEXT,
            actor_identity TEXT NOT NULL,
            target_type TEXT NOT NULL,
            target_id TEXT NOT NULL,
            target_operator_id TEXT,
            target_identity TEXT,
            reason TEXT NOT NULL CHECK (length(btrim(reason)) > 0),
            previous_state JSONB NOT NULL DEFAULT '{}'::jsonb,
            new_state JSONB NOT NULL DEFAULT '{}'::jsonb,
            evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_governance_audit_log_created
            ON governance_audit_log(created_at DESC, seq DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_governance_audit_log_action
            ON governance_audit_log(action, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_governance_audit_log_target
            ON governance_audit_log(target_type, target_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_governance_audit_log_org
            ON governance_audit_log(organization_id, created_at DESC)
        """,
        """
        CREATE OR REPLACE FUNCTION governance_audit_log_append_only()
        RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'governance_audit_log is append-only';
        END;
        $$ LANGUAGE plpgsql
        """,
        """
        DROP TRIGGER IF EXISTS trg_governance_audit_log_append_only
            ON governance_audit_log
        """,
        """
        CREATE TRIGGER trg_governance_audit_log_append_only
            BEFORE UPDATE OR DELETE ON governance_audit_log
            FOR EACH ROW EXECUTE FUNCTION governance_audit_log_append_only()
        """,
    ]
