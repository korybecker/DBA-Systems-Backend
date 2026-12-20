"""
backend/db/migrations/083_buyer_access_audit.py

Task 0.8 — independent buyer/disposition access scope + admin audit trail.

Background: buyer functionality (directory, buyer dialer, buyer follow-ups,
buyer SMS conversations, buyer calls) was historically gated by
`prospect_dialer_access`. Acquisition and disposition duties now need
independently assignable scopes, so this migration:

  1. Adds `operators.buyer_dialer_access` (INTEGER 0/1, default 0).
  2. Backfills it 1:1 from `prospect_dialer_access` for every existing
     operator. This is the documented backward-compatible migration strategy:
     existing users keep exactly the buyer capabilities they already had via
     prospect scope (no new privilege is granted), while newly created users
     start with buyer access disabled unless an administrator explicitly
     enables it. Administrators keep bypassing all scopes.
  3. Creates `admin_audit_log` to record administrative changes to operator
     roles, dialer scopes, account activation and manager assignments.

All statements are safely re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 83
MIGRATION_NAME = "083_buyer_access_audit"


def get_migration_sql() -> list[str]:
    return [
        (
            "ALTER TABLE operators ADD COLUMN IF NOT EXISTS "
            "buyer_dialer_access INTEGER NOT NULL DEFAULT 0"
        ),
        # Backward-compatible backfill: preserve existing buyer capability for
        # operators who previously reached buyer endpoints via prospect scope.
        # New operators default to 0 at the column level, so this does not
        # auto-grant buyer access to anyone created after the migration.
        """
        UPDATE operators
        SET buyer_dialer_access = 1
        WHERE prospect_dialer_access = 1
          AND buyer_dialer_access = 0
        """,
        """
        CREATE TABLE IF NOT EXISTS admin_audit_log (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            actor_operator_id TEXT,
            actor_username TEXT,
            target_operator_id TEXT,
            target_username TEXT,
            action TEXT NOT NULL
                CHECK (action IN ('employee.created', 'employee.updated')),
            changes TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_admin_audit_log_organization_id
            ON admin_audit_log (organization_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_admin_audit_log_target_operator_id
            ON admin_audit_log (target_operator_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_admin_audit_log_created_at
            ON admin_audit_log (created_at)
        """,
    ]
