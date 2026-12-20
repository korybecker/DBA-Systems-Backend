"""
backend/db/migrations/079_buyer_market_geography.py

Migration 079: Separate buyer mailing location from investment markets (Task 0.4).

Why:
- A buyer's mailing address does not indicate where they invest. The old
  buyer import inferred a buyer_markets row from the CSV mailing address,
  misclassifying out-of-state investors and excluding them from relevant
  campaigns.
- Geographic data now keeps five distinct concepts:
  1. mailing address (buyers.mailing_*),
  2. campaign market associations (campaign_list_markets + buyer_markets
     provenance 'campaign_import'),
  3. historically observed transaction markets (buyer_market_observations),
  4. manually confirmed investment markets (buyer_markets provenance
     'manual_confirmation'),
  5. statewide preferences (buyer_markets.city IS NULL) and nationwide
     preferences (buyers.is_nationwide = 1).

Attribution provenance on buyer_markets:
- manual_confirmation
- buyer_self_registration
- campaign_import
- historical_transaction
- legacy_inference (existing rows whose source cannot be reliably established)

Existing buyer_markets rows are preserved untouched with provenance
'legacy_inference' so the admin market-review report can surface them.
Existing campaign_lists.market_city/state values are copied into the new
campaign_list_markets table without altering the legacy columns.

Every statement is idempotent / re-runnable per the migration contract.
Head: 078.
"""

from __future__ import annotations

MIGRATION_VERSION = 79
MIGRATION_NAME = "buyer_market_geography"


def get_migration_sql() -> list[str]:
    return [
        # ── Mailing address (never used for investment-market matching) ──
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS mailing_address TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS mailing_city TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS mailing_state TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS mailing_zip TEXT",
        # ── Buyer market attribution provenance ──────────────────────────
        "ALTER TABLE buyer_markets ADD COLUMN IF NOT EXISTS provenance TEXT "
        "NOT NULL DEFAULT 'legacy_inference'",
        "ALTER TABLE buyer_markets ADD COLUMN IF NOT EXISTS campaign_list_id TEXT",
        "ALTER TABLE buyer_markets DROP CONSTRAINT IF EXISTS buyer_markets_provenance_check",
        "ALTER TABLE buyer_markets ADD CONSTRAINT buyer_markets_provenance_check "
        "CHECK (provenance IN ("
        "'manual_confirmation', 'buyer_self_registration', 'campaign_import', "
        "'historical_transaction', 'legacy_inference'))",
        "CREATE INDEX IF NOT EXISTS idx_buyer_markets_provenance "
        "ON buyer_markets(provenance)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_markets_campaign_list_id "
        "ON buyer_markets(campaign_list_id)",
        # ── Campaign-level investment markets (one or more per list) ─────
        """
        CREATE TABLE IF NOT EXISTS campaign_list_markets (
            id TEXT PRIMARY KEY,
            campaign_list_id TEXT NOT NULL
                REFERENCES campaign_lists(id) ON DELETE CASCADE,
            city TEXT,
            state TEXT NOT NULL CHECK (state ~ '^[A-Z]{2}$'),
            created_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_campaign_list_markets_list_id "
        "ON campaign_list_markets(campaign_list_id)",
        "CREATE INDEX IF NOT EXISTS idx_campaign_list_markets_deleted_at "
        "ON campaign_list_markets(deleted_at)",
        # Preserve existing campaign list markets alongside legacy columns.
        """
        INSERT INTO campaign_list_markets
            (id, campaign_list_id, city, state, created_at)
        SELECT
            gen_random_uuid()::text,
            cl.id,
            NULLIF(BTRIM(cl.market_city), ''),
            UPPER(BTRIM(cl.market_state)),
            COALESCE(
                cl.created_at,
                to_char(now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US') || '+00:00'
            )
        FROM campaign_lists cl
        WHERE cl.market_state IS NOT NULL
          AND UPPER(BTRIM(cl.market_state)) ~ '^[A-Z]{2}$'
          AND NOT EXISTS (
              SELECT 1 FROM campaign_list_markets clm
              WHERE clm.campaign_list_id = cl.id
                AND clm.deleted_at IS NULL
                AND COALESCE(clm.city, '') = COALESCE(NULLIF(BTRIM(cl.market_city), ''), '')
                AND clm.state = UPPER(BTRIM(cl.market_state))
          )
        """,
        # ── Historically observed investment markets (evidence, not consent) ─
        """
        CREATE TABLE IF NOT EXISTS buyer_market_observations (
            id TEXT PRIMARY KEY,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            organization_id TEXT,
            city TEXT,
            state TEXT NOT NULL CHECK (state ~ '^[A-Z]{2}$'),
            postal_code TEXT,
            address TEXT,
            county TEXT,
            observed_at TEXT,
            source TEXT NOT NULL DEFAULT 'import',
            source_detail TEXT,
            provenance TEXT NOT NULL DEFAULT 'historical_transaction'
                CHECK (provenance IN (
                    'manual_confirmation', 'buyer_self_registration',
                    'campaign_import', 'historical_transaction',
                    'legacy_inference'
                )),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_market_observations_buyer_id "
        "ON buyer_market_observations(buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_market_observations_state "
        "ON buyer_market_observations(state)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_market_observations_deleted_at "
        "ON buyer_market_observations(deleted_at)",
    ]
