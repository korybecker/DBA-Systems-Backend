"""
backend/db/migrations/100_phase2c_uncertain_dispatch_reconciliation.py

Phase 2C fourth correction pass: durable uncertain dispatch outcomes and
provider-evidence reconciliation.

The prior dispatch states could only represent "not yet sent" (`initiating`),
"confirmed success" (`initiated`), or "confirmed failure" (`failed`). A timeout
after the provider accepted the participant, or a process crash after the
provider request but before success was persisted, was incorrectly rewritten
to `failed`, allowing a duplicate customer leg on retry.

This migration broadens the dispatch state machine to distinguish:
  - initiating   : claim acquired, provider request NOT sent yet (safe to fail)
  - dispatching  : durable marker written immediately BEFORE provider request
                   (crash here is an interrupted/potentially successful send)
  - uncertain    : ambiguous provider response (timeout/network/5xx)
  - interrupted  : interrupted dispatch discovered after expiry/recovery
  - initiated    : provider customer leg confirmed created (permanent)
  - failed       : confirmed pre-dispatch/provider rejection (retryable)

Audit columns record when the provider request was sent, when an outcome was
uncertain/interrupted/reconciled, the evidence source, and the operator/notes
for safe audited recovery when provider evidence is inconclusive.

Additive and idempotent: ADD COLUMN IF NOT EXISTS, constraint replaced under
guard, index IF NOT EXISTS.
"""

from __future__ import annotations

MIGRATION_VERSION = 100
MIGRATION_NAME = "phase2c_uncertain_dispatch_reconciliation"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_requested_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_uncertain_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_interrupted_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_reconciled_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_reconciliation_source TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_resolved_by_operator_id TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_resolution_notes TEXT",
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'call_logs_outbound_dispatch_state_check'
            ) THEN
                ALTER TABLE call_logs
                DROP CONSTRAINT call_logs_outbound_dispatch_state_check;
            END IF;
            ALTER TABLE call_logs
            ADD CONSTRAINT call_logs_outbound_dispatch_state_check
            CHECK (
                outbound_dispatch_state IS NULL
                OR outbound_dispatch_state IN (
                    'initiating', 'dispatching', 'uncertain',
                    'interrupted', 'initiated', 'failed'
                )
            );
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS idx_call_logs_outbound_dispatch_state "
        "ON call_logs(outbound_dispatch_state) "
        "WHERE outbound_dispatch_state IS NOT NULL",
    ]
