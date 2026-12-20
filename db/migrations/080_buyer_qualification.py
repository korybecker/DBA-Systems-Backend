"""
backend/db/migrations/080_buyer_qualification.py

Migration 080 (Task 0.5): durable buyer qualification timestamp.

A buyer is "qualified" only after an explicit qualification event. This
migration adds `qualified_at` and `qualification_source` so qualification
survives subsequent moves between dialer queues (buyer-active-deals-list,
buyer-nurture-list, buyer-no-answer-list, ...).

Historical evidence policy:
- Pre-073 buyers created directly through an explicit qualified path
  (source = dialer/manual/public_form/facebook) have a recorded creation
  timestamp; that timestamp is the historical qualification evidence and is
  preserved verbatim (no invented dates).
- CSV imports and buyer-intent leads migrated by migration 073
  (source = 'import') are contact records, NOT qualified buyers. They keep
  qualified_at NULL until an operator explicitly qualifies them (moving them
  into the Active Deals pool). Migration 073 put every pre-existing buyer row
  into Active Deals by default, so list membership alone is NOT evidence of
  qualification and is deliberately not used for backfill.
"""

from __future__ import annotations

MIGRATION_VERSION = 80
MIGRATION_NAME = "080_buyer_qualification"

# Qualification sources: the four explicit creation paths plus the dialer
# Active Deals move. Mirrored by VALID_QUALIFICATION_SOURCES in
# buyers/schemas.py.
_VALID_QUALIFICATION_SOURCES = (
    "'dialer', 'manual', 'public_form', 'facebook', 'active_deals_move'"
)


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS qualified_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS qualification_source TEXT",
        # Preserve historical qualification evidence where a real timestamp
        # exists: direct-add/signup/conversion rows were created as qualified
        # buyers. Imported contacts and migrated buyer-intent leads are
        # excluded so they stay unqualified until explicitly qualified.
        """
        UPDATE buyers
        SET qualified_at = COALESCE(NULLIF(qualified_at, ''), created_at),
            qualification_source = COALESCE(qualification_source, source)
        WHERE NULLIF(qualified_at, '') IS NULL
          AND source IN ('dialer', 'manual', 'public_form', 'facebook')
          AND NULLIF(created_at, '') IS NOT NULL
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_qualification_source_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_qualification_source_check
        CHECK (
            qualification_source IS NULL
            OR qualification_source IN ({_VALID_QUALIFICATION_SOURCES})
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyers_qualified_at "
        "ON buyers (qualified_at) WHERE qualified_at IS NOT NULL",
    ]
