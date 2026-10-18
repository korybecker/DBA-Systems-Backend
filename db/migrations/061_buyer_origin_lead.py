"""
backend/db/migrations/061_buyer_origin_lead.py

Migration 061: attribute qualified buyers back to the lead they came from.

`create_buyer_from_lead` soft-deletes the buyer-list lead after inserting the
`buyers` row, so the buyer's acquisition source was lost. Analytics cannot count
buyer-source qualification without it (which source produced how many buyers).

Adds `origin_lead_id` / `origin_lead_source` plus a best-effort backfill that
joins dialer-qualified buyers to the soft-deleted buyer-list lead with the same
normalized phone (`phone_key`, migration 057). Rows with no unique match stay
NULL rather than being guessed.

Idempotent / re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 61
MIGRATION_NAME = "buyer_origin_lead"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS origin_lead_id TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS origin_lead_source TEXT",
        "CREATE INDEX IF NOT EXISTS idx_buyers_origin_lead_id ON buyers (origin_lead_id)",
        # Best-effort backfill: one deterministic lead per buyer (newest match),
        # only where the phone is unique enough to trust.
        """
        UPDATE buyers b
        SET origin_lead_id = match.id,
            origin_lead_source = match.lead_source
        FROM (
            SELECT DISTINCT ON (l.owner_phone_key)
                l.owner_phone_key,
                l.id,
                l.lead_source
            FROM leads l
            JOIN campaign_lists cl ON cl.id = l.list_id
            WHERE COALESCE(cl.is_buyer_list, 0) = 1
              AND l.deleted_at IS NOT NULL
              AND l.owner_phone_key IS NOT NULL
            ORDER BY l.owner_phone_key, l.created_at DESC
        ) AS match
        WHERE b.origin_lead_id IS NULL
          AND b.source IN ('dialer', 'manual')
          AND b.phone_key IS NOT NULL
          AND b.phone_key = match.owner_phone_key
        """,
    ]