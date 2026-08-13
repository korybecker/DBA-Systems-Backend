"""
backend/db/migrations/017_buyers_blasts.py

Migration 017:
Adds the automated buyer-blaster schema: buyers (with multiple markets each)
and the blast_queue / blast_recipients pair that drives the "blast every
matching buyer the moment a lead goes Under Contract" workflow.

Design notes:
- A buyer has many buyer_markets rows; `city` NULL means "entire state".
- blast_queue is the idempotency gate: only one pending/in_progress blast per
  lead (the enqueue method checks before inserting; the Documenso webhook can
  fire repeatedly for the same document completion).
- blast_recipients snapshots the recipient list per blast so history is
  immutable and per-email outcomes (sent/failed) are auditable.
- Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 17
MIGRATION_NAME = "buyers_blasts"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS buyers (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            full_name TEXT NOT NULL,
            phone TEXT NOT NULL,
            email TEXT NOT NULL UNIQUE,
            source TEXT NOT NULL DEFAULT 'manual'
                CHECK (source IN ('manual', 'public_form')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyers_deleted_at ON buyers(deleted_at);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyers_organization_id ON buyers(organization_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS buyer_markets (
            id TEXT PRIMARY KEY,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            city TEXT,
            state TEXT NOT NULL CHECK (state ~ '^[A-Z]{2}$'),
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_markets_buyer_id ON buyer_markets(buyer_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_markets_state ON buyer_markets(state);
        """,
        """
        CREATE TABLE IF NOT EXISTS blast_queue (
            id TEXT PRIMARY KEY,
            lead_id TEXT REFERENCES leads(id) ON DELETE SET NULL,
            organization_id TEXT,
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'in_progress', 'completed', 'failed')),
            recipient_count INTEGER NOT NULL DEFAULT 0,
            sent_count INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            created_at TEXT NOT NULL,
            started_at TEXT,
            completed_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_blast_queue_status ON blast_queue(status);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_blast_queue_lead_id ON blast_queue(lead_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_blast_queue_organization_id ON blast_queue(organization_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS blast_recipients (
            id TEXT PRIMARY KEY,
            blast_id TEXT NOT NULL REFERENCES blast_queue(id) ON DELETE CASCADE,
            buyer_id TEXT NOT NULL REFERENCES buyers(id),
            email TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued'
                CHECK (status IN ('queued', 'sent', 'failed')),
            error TEXT,
            sent_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_blast_recipients_blast_id ON blast_recipients(blast_id);
        """,
    ]
