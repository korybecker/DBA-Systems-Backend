"""
backend/db/migrations/047_marketing.py

Migration 047:
Adds the Marketing module schema — the worklist that broadcasts properties to
buyers (flier emails) and dispatches offers to agents.

Tables:
- marketing_entries: one row per marketing work item. `kind` discriminates the
  two flows:
    * 'buyer_broadcast' — a flier PDF marketed to buyers in a market.
    * 'agent_offer'     — an offer PDF to be sent to one agent for a listing.
  `params_json` is the forward-compatible parameter bag: today it carries free
  offer/flier parameters; it is the seam for later automatic flier/offer
  generation, so it is JSON TEXT rather than a column-per-parameter.
- marketing_sends: the per-recipient send log (single + bulk), mirroring the
  buyer blast_recipients pattern so per-email outcomes are auditable.
- email_unsubscribes: the CAN-SPAM one-click suppression list, keyed by a
  lowercased email.

Design notes:
- Manual marketing toggle (no stage coupling): an entry's `status`
  (active/paused/closed) is the toggle; leads are not scanned by stage.
- Market is stored as free-form (market_city, market_state) so a market that is
  not in the global `markets` catalog is still representable; `market_id` is an
  optional catalog link.
- Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 47
MIGRATION_NAME = "marketing"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS marketing_entries (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            kind TEXT NOT NULL
                CHECK (kind IN ('buyer_broadcast', 'agent_offer')),
            title TEXT,
            lead_id TEXT REFERENCES leads(id) ON DELETE SET NULL,
            agent_id TEXT REFERENCES agents(id) ON DELETE SET NULL,
            market_city TEXT,
            market_state TEXT CHECK (market_state IS NULL OR market_state ~ '^[A-Z]{2}$'),
            market_id TEXT,
            offer_type TEXT CHECK (offer_type IN ('Cash', 'Subject-To', 'Seller Finance')),
            params_json TEXT,
            document_storage_key TEXT,
            document_filename TEXT,
            status TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'paused', 'closed')),
            created_by TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entries_deleted_at
            ON marketing_entries(deleted_at);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entries_organization_id
            ON marketing_entries(organization_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entries_kind
            ON marketing_entries(kind);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entries_status
            ON marketing_entries(status);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entries_lead_id
            ON marketing_entries(lead_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS marketing_sends (
            id TEXT PRIMARY KEY,
            entry_id TEXT NOT NULL REFERENCES marketing_entries(id) ON DELETE CASCADE,
            organization_id TEXT,
            audience TEXT NOT NULL CHECK (audience IN ('buyer', 'agent')),
            buyer_id TEXT,
            agent_id TEXT,
            recipient_email TEXT NOT NULL,
            recipient_name TEXT,
            status TEXT NOT NULL DEFAULT 'queued'
                CHECK (status IN ('queued', 'sent', 'failed', 'skipped')),
            error TEXT,
            unsubscribe_token TEXT,
            created_at TEXT NOT NULL,
            sent_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_sends_entry_id
            ON marketing_sends(entry_id);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_sends_status
            ON marketing_sends(status);
        """,
        """
        CREATE TABLE IF NOT EXISTS email_unsubscribes (
            id TEXT PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            reason TEXT,
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_email_unsubscribes_email
            ON email_unsubscribes(email);
        """,
    ]
