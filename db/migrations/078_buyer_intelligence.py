"""
backend/db/migrations/078_buyer_intelligence.py

Migration 078: Structured vendor buyer intelligence (Task 0.3).

PropWire cash-buyer exports carry investor attributes (original buyer
classification, total transactions, average sale price, properties owned,
county, profile URL, last transaction date, contact name, phone slot metadata)
that previously survived only as a free-text raw_description summary and were
discarded by the buyer import branch.

This adds a dedicated `buyer_intelligence` table keyed by (buyer_id, provider):
- Vendor-provided observations stay separate from manually verified buyer
  fields (buyers.buyer_type, contact details, notes are never overwritten).
- Numeric fields are properly typed (INTEGER counts, INTEGER cents for the
  average sale price) and nullable so missing vendor data stays unknown rather
  than becoming zero.
- One row per buyer + provider supports multiple future data providers and
  repeated imports (import_count / first_imported_at / last_imported_at)
  without duplicating the buyer contact.
- source_metadata stores the recognized raw vendor fields (phone slots, DNC
  flags, litigator status) as JSON for auditability.

Every statement is idempotent / re-runnable per the migration contract.
Head: 077.
"""

from __future__ import annotations

MIGRATION_VERSION = 78
MIGRATION_NAME = "buyer_intelligence"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS buyer_intelligence (
            id TEXT PRIMARY KEY,
            buyer_id TEXT NOT NULL,
            organization_id TEXT,
            provider TEXT NOT NULL,
            source_buyer_type TEXT,
            total_transactions INTEGER,
            avg_sale_price_cents INTEGER,
            properties_owned INTEGER,
            county TEXT,
            last_transaction_date TEXT,
            contact_name TEXT,
            source_profile_url TEXT,
            source_metadata TEXT,
            first_imported_at TEXT NOT NULL,
            last_imported_at TEXT NOT NULL,
            import_count INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_intelligence_buyer_provider
            ON buyer_intelligence (buyer_id, provider)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_buyer_id
            ON buyer_intelligence (buyer_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_provider
            ON buyer_intelligence (provider)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_total_transactions
            ON buyer_intelligence (total_transactions)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_properties_owned
            ON buyer_intelligence (properties_owned)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_avg_sale_price_cents
            ON buyer_intelligence (avg_sale_price_cents)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_last_imported_at
            ON buyer_intelligence (last_imported_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_intelligence_deleted_at
            ON buyer_intelligence (deleted_at)
        """,
    ]
