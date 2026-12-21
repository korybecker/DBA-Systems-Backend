"""
backend/db/migrations/085_buyer_buy_boxes.py

Migration 085 (Task 1.2): multiple structured investment buy boxes per buyer.

A buyer can hold any number of independent buy boxes, each describing one
investment strategy + geography combination (e.g. Nashville fix-and-flip vs.
Macon buy-and-hold). Every criterion lives on the buy box row or its child
tables keyed by buy_box_id — there is deliberately no buyer-level flattened
copy, so criteria from unrelated boxes can never be combined into an
artificial match.

Semantics:
- NULL scalar columns and empty child-table sets mean UNSPECIFIED criteria;
  they are never coerced to 0 / false / a default restriction.
- `buyer_buy_box_requirements` lists the criteria designated HARD requirements
  for the box. Any other specified criterion is a lower-priority preference.
  Excluded ZIP codes are always hard exclusions regardless of this list.
- `is_active` toggles a box without deleting it; `archived_at` retires it
  permanently from active matching while keeping the row and its audit trail
  historically accessible.
- Money is stored as integer cents (BIGINT for high-value acquisition/ARV
  bands); the API converts to dollars via core/money.py.
- Audit rows in `buyer_buy_box_history` record who changed what and when.
- Existing buyer_markets / buyer_market_observations rows are untouched: buy
  box markets live in `buyer_buy_box_markets`. Manual buy box geography takes
  precedence over conflicting inferred data at read time (preserving the
  original attribution rows).

Every statement is idempotent / re-runnable per the migration contract.
Head: 084.
"""

from __future__ import annotations

MIGRATION_VERSION = 85
MIGRATION_NAME = "085_buyer_buy_boxes"

VALID_INVESTMENT_STRATEGIES = (
    "'fix_and_flip', 'buy_and_hold', 'brrrr', 'developer', "
    "'homebuilder', 'institutional_investor', 'wholesaler_intermediary', 'other'"
)
VALID_PROPERTY_TYPES = (
    "'single_family', 'duplex', 'triplex', 'fourplex', 'multifamily', "
    "'townhouse', 'condominium', 'manufactured_home', 'vacant_land', 'other'"
)
VALID_RENOVATION_SEVERITIES = (
    "'turnkey', 'cosmetic', 'moderate', 'heavy', 'full_gut', 'teardown'"
)
VALID_COVERAGE_SCOPES = "'local', 'statewide', 'nationwide'"
VALID_OCCUPANCY_PREFERENCES = (
    "'vacant', 'occupied', 'owner_occupied', 'tenant_occupied'"
)
VALID_FUNDING_METHODS = (
    "'cash', 'hard_money', 'private_money', 'conventional_financing', "
    "'seller_financing', 'private_equity', 'syndication', 'other'"
)
VALID_ZIP_KINDS = "'preferred', 'excluded'"
VALID_CRITERIA = (
    "'geography', 'investment_strategy', 'acquisition_price', 'arv', "
    "'property_types', 'bedrooms', 'bathrooms', 'square_feet', 'year_built', "
    "'lot_size', 'renovation_budget', 'renovation_severity', 'occupancy', "
    "'funding', 'max_percent_of_arv', 'min_projected_profit'"
)
VALID_HISTORY_ACTIONS = (
    "'created', 'updated', 'duplicated', 'deactivated', 'reactivated', 'archived'"
)


def get_migration_sql() -> list[str]:
    return [
        # ── Core buy box row ────────────────────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_boxes (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
            investment_strategy TEXT
                CHECK (investment_strategy IS NULL OR investment_strategy IN ({VALID_INVESTMENT_STRATEGIES})),
            coverage_scope TEXT NOT NULL DEFAULT 'local'
                CHECK (coverage_scope IN ({VALID_COVERAGE_SCOPES})),
            min_acquisition_price_cents BIGINT
                CHECK (min_acquisition_price_cents IS NULL OR min_acquisition_price_cents >= 0),
            max_acquisition_price_cents BIGINT
                CHECK (max_acquisition_price_cents IS NULL OR max_acquisition_price_cents >= 0),
            min_arv_cents BIGINT
                CHECK (min_arv_cents IS NULL OR min_arv_cents >= 0),
            max_arv_cents BIGINT
                CHECK (max_arv_cents IS NULL OR max_arv_cents >= 0),
            max_renovation_budget_cents BIGINT
                CHECK (max_renovation_budget_cents IS NULL OR max_renovation_budget_cents >= 0),
            max_percent_of_arv DOUBLE PRECISION
                CHECK (max_percent_of_arv IS NULL OR (max_percent_of_arv > 0 AND max_percent_of_arv <= 100)),
            min_projected_profit_cents BIGINT
                CHECK (min_projected_profit_cents IS NULL OR min_projected_profit_cents >= 0),
            min_bedrooms INTEGER
                CHECK (min_bedrooms IS NULL OR (min_bedrooms >= 0 AND min_bedrooms <= 100)),
            max_bedrooms INTEGER
                CHECK (max_bedrooms IS NULL OR (max_bedrooms >= 0 AND max_bedrooms <= 100)),
            min_bathrooms DOUBLE PRECISION
                CHECK (min_bathrooms IS NULL OR (min_bathrooms >= 0 AND min_bathrooms <= 100)),
            max_bathrooms DOUBLE PRECISION
                CHECK (max_bathrooms IS NULL OR (max_bathrooms >= 0 AND max_bathrooms <= 100)),
            min_square_feet INTEGER
                CHECK (min_square_feet IS NULL OR (min_square_feet >= 0 AND min_square_feet <= 10000000)),
            max_square_feet INTEGER
                CHECK (max_square_feet IS NULL OR (max_square_feet >= 0 AND max_square_feet <= 10000000)),
            min_year_built INTEGER
                CHECK (min_year_built IS NULL OR (min_year_built >= 1000 AND min_year_built <= 2200)),
            max_year_built INTEGER
                CHECK (max_year_built IS NULL OR (max_year_built >= 1000 AND max_year_built <= 2200)),
            min_lot_size_sqft INTEGER
                CHECK (min_lot_size_sqft IS NULL OR (min_lot_size_sqft >= 0 AND min_lot_size_sqft <= 100000000)),
            max_lot_size_sqft INTEGER
                CHECK (max_lot_size_sqft IS NULL OR (max_lot_size_sqft >= 0 AND max_lot_size_sqft <= 100000000)),
            additional_notes TEXT,
            last_confirmed_date TEXT,
            archived_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            created_by_operator_id TEXT,
            created_by_username TEXT,
            updated_by_operator_id TEXT,
            updated_by_username TEXT,
            CHECK (min_acquisition_price_cents IS NULL OR max_acquisition_price_cents IS NULL
                   OR min_acquisition_price_cents <= max_acquisition_price_cents),
            CHECK (min_arv_cents IS NULL OR max_arv_cents IS NULL
                   OR min_arv_cents <= max_arv_cents),
            CHECK (min_bedrooms IS NULL OR max_bedrooms IS NULL
                   OR min_bedrooms <= max_bedrooms),
            CHECK (min_bathrooms IS NULL OR max_bathrooms IS NULL
                   OR min_bathrooms <= max_bathrooms),
            CHECK (min_square_feet IS NULL OR max_square_feet IS NULL
                   OR min_square_feet <= max_square_feet),
            CHECK (min_year_built IS NULL OR max_year_built IS NULL
                   OR min_year_built <= max_year_built),
            CHECK (min_lot_size_sqft IS NULL OR max_lot_size_sqft IS NULL
                   OR min_lot_size_sqft <= max_lot_size_sqft)
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_buyer_id "
        "ON buyer_buy_boxes (buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_organization_id "
        "ON buyer_buy_boxes (organization_id)",
        # Active matching always filters on buyer + is_active and excludes
        # archived boxes, so this partial composite index covers that lookup.
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_active_matching "
        "ON buyer_buy_boxes (buyer_id, is_active) WHERE archived_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_archived_at "
        "ON buyer_buy_boxes (archived_at)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_investment_strategy "
        "ON buyer_buy_boxes (investment_strategy)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_coverage_scope "
        "ON buyer_buy_boxes (coverage_scope)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_acquisition_price "
        "ON buyer_buy_boxes (min_acquisition_price_cents, max_acquisition_price_cents)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_arv "
        "ON buyer_buy_boxes (min_arv_cents, max_arv_cents)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_bedrooms "
        "ON buyer_buy_boxes (min_bedrooms, max_bedrooms)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_bathrooms "
        "ON buyer_buy_boxes (min_bathrooms, max_bathrooms)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_square_feet "
        "ON buyer_buy_boxes (min_square_feet, max_square_feet)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_year_built "
        "ON buyer_buy_boxes (min_year_built, max_year_built)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_lot_size "
        "ON buyer_buy_boxes (min_lot_size_sqft, max_lot_size_sqft)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_renovation_budget "
        "ON buyer_buy_boxes (max_renovation_budget_cents)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_max_percent_of_arv "
        "ON buyer_buy_boxes (max_percent_of_arv)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_min_projected_profit "
        "ON buyer_buy_boxes (min_projected_profit_cents)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_boxes_last_confirmed_date "
        "ON buyer_buy_boxes (last_confirmed_date)",
        # ── Property types (multi-select, indexed for future property match) ─
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_property_types (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            property_type TEXT NOT NULL CHECK (property_type IN ({VALID_PROPERTY_TYPES})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_property_types_buy_box_id "
        "ON buyer_buy_box_property_types (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_property_types_property_type "
        "ON buyer_buy_box_property_types (property_type)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_property_types_deleted_at "
        "ON buyer_buy_box_property_types (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_property_types_active_unique "
        "ON buyer_buy_box_property_types (buy_box_id, property_type) WHERE deleted_at IS NULL",
        # ── Acceptable renovation severities ────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_renovation_severities (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            severity TEXT NOT NULL CHECK (severity IN ({VALID_RENOVATION_SEVERITIES})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_renovation_severities_buy_box_id "
        "ON buyer_buy_box_renovation_severities (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_renovation_severities_severity "
        "ON buyer_buy_box_renovation_severities (severity)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_renovation_severities_deleted_at "
        "ON buyer_buy_box_renovation_severities (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_renovation_severities_active_unique "
        "ON buyer_buy_box_renovation_severities (buy_box_id, severity) WHERE deleted_at IS NULL",
        # ── Occupancy preferences ────────────────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_occupancy_preferences (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            occupancy_preference TEXT NOT NULL
                CHECK (occupancy_preference IN ({VALID_OCCUPANCY_PREFERENCES})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_occupancy_preferences_buy_box_id "
        "ON buyer_buy_box_occupancy_preferences (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_occupancy_preferences_preference "
        "ON buyer_buy_box_occupancy_preferences (occupancy_preference)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_occupancy_preferences_deleted_at "
        "ON buyer_buy_box_occupancy_preferences (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_occupancy_preferences_active_unique "
        "ON buyer_buy_box_occupancy_preferences (buy_box_id, occupancy_preference) WHERE deleted_at IS NULL",
        # ── Funding preferences ──────────────────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_funding_preferences (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            funding_method TEXT NOT NULL CHECK (funding_method IN ({VALID_FUNDING_METHODS})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_funding_preferences_buy_box_id "
        "ON buyer_buy_box_funding_preferences (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_funding_preferences_method "
        "ON buyer_buy_box_funding_preferences (funding_method)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_funding_preferences_deleted_at "
        "ON buyer_buy_box_funding_preferences (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_funding_preferences_active_unique "
        "ON buyer_buy_box_funding_preferences (buy_box_id, funding_method) WHERE deleted_at IS NULL",
        # ── Preferred markets (city NULL = entire state) ─────────────────────
        """
        CREATE TABLE IF NOT EXISTS buyer_buy_box_markets (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            city TEXT,
            state TEXT NOT NULL CHECK (state ~ '^[A-Z]{2}$'),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_markets_buy_box_id "
        "ON buyer_buy_box_markets (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_markets_state_city "
        "ON buyer_buy_box_markets (state, LOWER(city))",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_markets_deleted_at "
        "ON buyer_buy_box_markets (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_markets_active_unique "
        "ON buyer_buy_box_markets (buy_box_id, state, COALESCE(LOWER(city), '')) "
        "WHERE deleted_at IS NULL",
        # ── ZIP codes (preferred + excluded; exclusion is always hard) ───────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_zips (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            zip_code TEXT NOT NULL CHECK (zip_code ~ '^[0-9]{{5}}$'),
            kind TEXT NOT NULL CHECK (kind IN ({VALID_ZIP_KINDS})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_zips_buy_box_id "
        "ON buyer_buy_box_zips (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_zips_zip_code "
        "ON buyer_buy_box_zips (zip_code)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_zips_kind "
        "ON buyer_buy_box_zips (kind)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_zips_deleted_at "
        "ON buyer_buy_box_zips (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_zips_active_unique "
        "ON buyer_buy_box_zips (buy_box_id, zip_code) WHERE deleted_at IS NULL",
        # ── Counties where available ─────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS buyer_buy_box_counties (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            county TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state ~ '^[A-Z]{2}$'),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_counties_buy_box_id "
        "ON buyer_buy_box_counties (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_counties_state_county "
        "ON buyer_buy_box_counties (state, LOWER(county))",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_counties_deleted_at "
        "ON buyer_buy_box_counties (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_counties_active_unique "
        "ON buyer_buy_box_counties (buy_box_id, state, LOWER(county)) WHERE deleted_at IS NULL",
        # ── Hard requirements vs. preferences ────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_requirements (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            buy_box_id TEXT NOT NULL REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            criterion TEXT NOT NULL CHECK (criterion IN ({VALID_CRITERIA})),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_requirements_buy_box_id "
        "ON buyer_buy_box_requirements (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_requirements_criterion "
        "ON buyer_buy_box_requirements (criterion)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_requirements_deleted_at "
        "ON buyer_buy_box_requirements (deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_buyer_buy_box_requirements_active_unique "
        "ON buyer_buy_box_requirements (buy_box_id, criterion) WHERE deleted_at IS NULL",
        # ── Immutable buy box audit trail ────────────────────────────────────
        f"""
        CREATE TABLE IF NOT EXISTS buyer_buy_box_history (
            id TEXT PRIMARY KEY,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            buy_box_id TEXT REFERENCES buyer_buy_boxes(id) ON DELETE CASCADE,
            organization_id TEXT,
            actor_operator_id TEXT,
            actor_username TEXT,
            action TEXT NOT NULL CHECK (action IN ({VALID_HISTORY_ACTIONS})),
            changes TEXT NOT NULL DEFAULT '{{}}',
            summary TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_history_buyer_id "
        "ON buyer_buy_box_history (buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_history_buy_box_id "
        "ON buyer_buy_box_history (buy_box_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_history_organization_id "
        "ON buyer_buy_box_history (organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_buy_box_history_created_at "
        "ON buyer_buy_box_history (created_at)",
    ]
