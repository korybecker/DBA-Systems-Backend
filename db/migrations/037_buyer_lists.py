"""
backend/db/migrations/037_buyer_lists.py

Migration 037: buyer-list import support.

Campaign lists can now be flagged as buyer lists (`is_buyer_list`). A buyer
list is still a normal prospect campaign list (list_type = 'PROSPECT') so its
members appear on the Prospects page and in the power dialer, but the flag
tells the dialer that a serious prospect on this list should be upgraded to the
Buyers page ("Qualify to Buyer") rather than into the leads pipeline.

Also widens the buyers.source CHECK to accept 'dialer' so a buyer secured from
the power dialer is distinguishable from an admin manual add ('manual') and the
public website form ('public_form').

Every statement is idempotent per the migration contract. Head: 036.
"""

from __future__ import annotations

MIGRATION_VERSION = 37
MIGRATION_NAME = "037_buyer_lists"


def get_migration_sql() -> list[str]:
    return [
        # Integer 0/1 boolean per repo convention.
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS is_buyer_list INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_is_buyer_list ON campaign_lists(is_buyer_list)",
        # Widen the source enum for dialer-secured buyers. DROP IF EXISTS +
        # ADD is re-runnable and the constraint name is stable (inline CHECK
        # on buyers.source from migration 017).
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_source_check",
        "ALTER TABLE buyers ADD CONSTRAINT buyers_source_check "
        "CHECK (source IN ('manual', 'public_form', 'dialer'))",
    ]
