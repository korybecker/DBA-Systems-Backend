"""
backend/db/migrations/099_phase2c_outbound_dispatch_durability.py

Phase 2C third correction pass: durable per-call-SID outbound dispatch state.

The reservation-backed initiation marker only protects a call while the
reservation is active. Once a conference ends (or any release path clears the
reservation), a replayed outbound request with the same agent CallSid used to
dial a second customer leg. These additive columns record the dispatch claim,
the provider-success marker, and verified pre-initiation failures directly on
the durable call_logs row (already unique per call_sid and soft-trimmed with
the rest of the call history), so protection survives reservation release and
completed conferences while a failed initiation can still be retried.

Idempotent: every ADD COLUMN uses IF NOT EXISTS and the CHECK constraint is
guarded by pg_constraint, so re-running is safe.
"""

from __future__ import annotations

MIGRATION_VERSION = 99
MIGRATION_NAME = "phase2c_outbound_dispatch_durability"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_state TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_reservation_id TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_claimed_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_initiated_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_failed_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outbound_dispatch_failure_reason TEXT",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'call_logs_outbound_dispatch_state_check'
            ) THEN
                ALTER TABLE call_logs
                ADD CONSTRAINT call_logs_outbound_dispatch_state_check
                CHECK (
                    outbound_dispatch_state IS NULL
                    OR outbound_dispatch_state IN ('initiating', 'initiated', 'failed')
                );
            END IF;
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS idx_call_logs_outbound_dispatch_state "
        "ON call_logs(outbound_dispatch_state) "
        "WHERE outbound_dispatch_state IS NOT NULL",
    ]
