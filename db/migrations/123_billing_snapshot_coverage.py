"""
backend/db/migrations/123_billing_snapshot_coverage.py

Phase 5F.1B.4 billing snapshot integrity correction.

Additive coverage evidence for provider-synchronized billing snapshots:
- Records that a successful provider synchronization verified the inclusive
  period [period_start, period_end] for a concrete scope (a Twilio usage
  category or a Meta ad account id), including how many sparse rows the
  provider actually returned.
- This is required to distinguish a verified zero-activity period from
  missing/partial cached data, and to preserve that verification across
  process restarts, dry runs and later provider failures without inferring
  completeness from snapshot endpoint dates.
- No historical snapshot rows are rewritten or backfilled by this migration;
  existing cached rows remain historical evidence but are unverified until a
  successful provider synchronization records coverage.
"""

from __future__ import annotations

MIGRATION_VERSION = 123
MIGRATION_NAME = "billing_snapshot_coverage"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS billing_snapshot_coverage (
            provider TEXT NOT NULL,
            scope_key TEXT NOT NULL,
            period_start TEXT NOT NULL,
            period_end TEXT NOT NULL,
            verified_at TEXT NOT NULL,
            record_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (provider, scope_key, period_start, period_end),
            CONSTRAINT chk_billing_snapshot_coverage_provider
                CHECK (provider IN ('twilio', 'meta')),
            CONSTRAINT chk_billing_snapshot_coverage_range
                CHECK (period_start <= period_end),
            CONSTRAINT chk_billing_snapshot_coverage_records
                CHECK (record_count >= 0)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_billing_snapshot_coverage_lookup
            ON billing_snapshot_coverage (provider, period_start, period_end)
        """,
    ]
