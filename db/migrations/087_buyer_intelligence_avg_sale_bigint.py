"""
backend/db/migrations/087_buyer_intelligence_avg_sale_bigint.py

Migration 087: widen buyer_intelligence.avg_sale_price_cents to BIGINT.

Migration 078 declared the column as INTEGER (int32), which caps a stored
vendor average sale price at $21,474,836.47. PropWire cash-buyer exports
include institutional/commercial buyers whose average sale price exceeds that
(e.g. $46,000,000 = 4,600,000,000 cents). asyncpg raised
"OverflowError: value out of int32 range" while binding the intelligence
upsert and the entire buyer batch import transaction rolled back.

BIGINT (int64) matches the high-value cent columns introduced in migration
085 and removes the bound while keeping integer-cents storage. The count
columns (total_transactions, properties_owned) stay INTEGER — they are not
money and cannot realistically exceed int32.

Every statement is idempotent / re-runnable per the migration contract.
Head: 086.
"""

from __future__ import annotations

MIGRATION_VERSION = 87
MIGRATION_NAME = "087_buyer_intelligence_avg_sale_bigint"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE buyer_intelligence "
        "ALTER COLUMN avg_sale_price_cents TYPE BIGINT",
    ]
