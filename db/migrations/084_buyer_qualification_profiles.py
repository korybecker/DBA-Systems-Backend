"""
backend/db/migrations/084_buyer_qualification_profiles.py

Migration 084 (Task 1.1): structured investor profiles and qualification.

Extends the existing `buyers` row in place — IDs, foreign keys, markets,
intelligence and dialer-queue membership are untouched — with independent
qualification and purchasing-availability dimensions plus structured
relationship fields. Multi-value classifications live in join tables keyed by
the existing buyer id.

Separation of evidence:
- All fields added here are relationship information confirmed by an employee
  or the investor. Vendor-derived observations remain in `buyer_intelligence`.
- `proof_of_funds_status` defaults to 'unknown' (not assessed) and is never
  derived from vendor imports. Only an explicit verification action sets
  'verified' and `proof_of_funds_verified_at`.
- Existing `qualified_at`/`qualification_source` stay the durable Phase 0
  first-qualification analytics signal; rows with a real qualified_at are
  backfilled to qualification_status='qualified' (never 'verified').

All statements are safely re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 84
MIGRATION_NAME = "084_buyer_qualification_profiles"

VALID_INVESTMENT_STRATEGIES = (
    "'fix_and_flip', 'buy_and_hold', 'brrrr', 'developer', "
    "'homebuilder', 'institutional_investor', 'wholesaler_intermediary', 'other'"
)
VALID_PURCHASING_AVAILABILITIES = (
    "'unknown', 'actively_buying', 'selectively_buying', 'temporarily_paused', "
    "'no_longer_buying'"
)
VALID_COMMUNICATION_METHODS = "'phone', 'sms', 'email', 'mail', 'other'"
VALID_CLOSING_TIMEFRAMES = (
    "'within_7_days', 'within_14_days', 'within_30_days', 'within_60_days', "
    "'over_60_days', 'flexible'"
)
VALID_PURCHASE_FREQUENCIES = (
    "'first_purchase', 'occasional', 'one_to_two_per_year', "
    "'three_to_five_per_year', 'six_to_ten_per_year', 'more_than_ten_per_year'"
)
VALID_FUNDING_METHODS = (
    "'cash', 'hard_money', 'private_money', 'conventional_financing', "
    "'seller_financing', 'private_equity', 'syndication', 'other'"
)
VALID_PROOF_OF_FUNDS_STATUSES = (
    "'unknown', 'not_submitted', 'pending', 'verified', 'rejected'"
)
VALID_QUALIFICATION_SOURCES = (
    "'dialer', 'manual', 'public_form', 'facebook', 'active_deals_move', "
    "'qualification_update', 'verification'"
)


def get_migration_sql() -> list[str]:
    return [
        # ── Independent qualification / availability dimensions ─────────────
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS qualification_status TEXT NOT NULL DEFAULT 'unqualified'",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS purchasing_availability TEXT NOT NULL DEFAULT 'unknown'",
        # ── Structured relationship fields (employee/investor confirmed) ────
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS company_name TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS primary_decision_maker TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS preferred_communication_method TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS assigned_representative_id TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS typical_closing_timeframe TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS purchase_frequency TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS last_confirmed_acquisition_date TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS last_qualification_date TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS expected_capital_availability_date TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS proof_of_funds_status TEXT NOT NULL DEFAULT 'unknown'",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS proof_of_funds_verified_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS qualification_notes TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS status_reason TEXT",
        # ── Historical backfill from the Phase 0 qualification timestamp ─────
        # Never fabricate 'verified': historical explicit qualification maps to
        # 'qualified' only. Unknown availability stays 'unknown'.
        """
        UPDATE buyers
        SET qualification_status = 'qualified'
        WHERE qualification_status = 'unqualified'
          AND NULLIF(qualified_at, '') IS NOT NULL
        """,
        """
        UPDATE buyers
        SET last_qualification_date = SUBSTRING(qualified_at FROM 1 FOR 10)
        WHERE last_qualification_date IS NULL
          AND NULLIF(qualified_at, '') IS NOT NULL
        """,
        # ── Enum CHECK constraints ───────────────────────────────────────────
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_qualification_status_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_qualification_status_check
        CHECK (qualification_status IN (
            'unqualified', 'contacted', 'qualified', 'verified', 'disqualified'
        ))
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_purchasing_availability_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_purchasing_availability_check
        CHECK (purchasing_availability IN ({VALID_PURCHASING_AVAILABILITIES}))
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_preferred_communication_method_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_preferred_communication_method_check
        CHECK (
            preferred_communication_method IS NULL
            OR preferred_communication_method IN ({VALID_COMMUNICATION_METHODS})
        )
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_typical_closing_timeframe_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_typical_closing_timeframe_check
        CHECK (
            typical_closing_timeframe IS NULL
            OR typical_closing_timeframe IN ({VALID_CLOSING_TIMEFRAMES})
        )
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_purchase_frequency_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_purchase_frequency_check
        CHECK (
            purchase_frequency IS NULL
            OR purchase_frequency IN ({VALID_PURCHASE_FREQUENCIES})
        )
        """,
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_proof_of_funds_status_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_proof_of_funds_status_check
        CHECK (proof_of_funds_status IN ({VALID_PROOF_OF_FUNDS_STATUSES}))
        """,
        # Widen the Phase 0 source CHECK for the new explicit qualification and
        # verification actions; existing analytics never read the source.
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_qualification_source_check",
        f"""
        ALTER TABLE buyers
        ADD CONSTRAINT buyers_qualification_source_check
        CHECK (
            qualification_source IS NULL
            OR qualification_source IN ({VALID_QUALIFICATION_SOURCES})
        )
        """,
        # ── Indexes ──────────────────────────────────────────────────────────
        "CREATE INDEX IF NOT EXISTS idx_buyers_qualification_status ON buyers (qualification_status)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_purchasing_availability ON buyers (purchasing_availability)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_assigned_representative_id ON buyers (assigned_representative_id)",
        # ── Multi-select investment strategies ───────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_investment_strategies (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            strategy TEXT NOT NULL CHECK (strategy IN ({VALID_INVESTMENT_STRATEGIES})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_investment_strategies_buyer_id "
        "ON buyer_investment_strategies (buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_investment_strategies_strategy "
        "ON buyer_investment_strategies (strategy)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_investment_strategies_deleted_at "
        "ON buyer_investment_strategies (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_investment_strategies_active_unique "
        "ON buyer_investment_strategies (buyer_id, strategy) WHERE deleted_at IS NULL",
        # ── Multi-select funding methods ─────────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_funding_methods (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            method TEXT NOT NULL CHECK (method IN ({VALID_FUNDING_METHODS})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_funding_methods_buyer_id "
        "ON buyer_funding_methods (buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_funding_methods_method "
        "ON buyer_funding_methods (method)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_funding_methods_deleted_at "
        "ON buyer_funding_methods (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_funding_methods_active_unique "
        "ON buyer_funding_methods (buyer_id, method) WHERE deleted_at IS NULL",
        # ── Auditable qualification history (immutable append-only log) ──────
        """
        CREATE TABLE IF NOT EXISTS buyer_qualification_history (
            id TEXT PRIMARY KEY,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            organization_id TEXT,
            actor_operator_id TEXT,
            actor_username TEXT,
            action TEXT NOT NULL CHECK (
                action IN ('profile_updated', 'qualification_updated', 'verification_recorded')
            ),
            changes TEXT NOT NULL DEFAULT '{}',
            summary TEXT NOT NULL DEFAULT '',
            note TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_qualification_history_buyer_id "
        "ON buyer_qualification_history (buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_qualification_history_organization_id "
        "ON buyer_qualification_history (organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_qualification_history_created_at "
        "ON buyer_qualification_history (created_at)",
    ]
