"""
backend/db/migrations/070_blast_approval_queue.py

Migration 070:
Turns the buyer blast queue into an explicit approval gate.

Why: a signed Documenso contract previously queued a buyer blast and dispatched
it immediately, so the fully signed offer reached every buyer in the property's
market without a human checkpoint. Blasts now land in `awaiting_approval` and
only an admin approval moves them to `pending`, which is the status the worker
claims before sending.

Shape:
- `blast_queue.status` CHECK widens with `awaiting_approval` and `cancelled`.
- The partial unique index that guarantees "one active blast per lead" now also
  covers `awaiting_approval`, otherwise a redelivered Documenso webhook could
  insert a second queued blast alongside the one awaiting approval.

Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 70
MIGRATION_NAME = "blast_approval_queue"


def get_migration_sql() -> list[str]:
    return [
        # Constraint is dropped/re-added (Postgres has no ADD CONSTRAINT IF NOT
        # EXISTS): the DO block stays re-runnable across startup passes.
        """
        DO $$
        BEGIN
            ALTER TABLE blast_queue DROP CONSTRAINT IF EXISTS blast_queue_status_check;
            ALTER TABLE blast_queue ADD CONSTRAINT blast_queue_status_check
                CHECK (status IN (
                    'awaiting_approval', 'pending', 'in_progress',
                    'completed', 'failed', 'cancelled'
                ));
        END $$;
        """,
        # The old index predicate no longer matches the insert's ON CONFLICT
        # inference, so it must be rebuilt rather than CREATE ... IF NOT EXISTS.
        "DROP INDEX IF EXISTS idx_blast_queue_active_lead",
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_blast_queue_active_lead
          ON blast_queue(lead_id)
          WHERE status IN ('awaiting_approval', 'pending', 'in_progress')
            AND lead_id IS NOT NULL
        """,
    ]
