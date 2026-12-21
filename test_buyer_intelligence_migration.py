"""
backend/test_buyer_intelligence_migration.py

Contract for migration 087: buyer_intelligence.avg_sale_price_cents is BIGINT.

Migration 078 declared avg_sale_price_cents INTEGER, which caps the stored
vendor average sale price at $21,474,836.47. PropWire cash-buyer exports
include institutional/commercial buyers above that bound (e.g. $46,000,000 ->
4,600,000,000 cents), so the buyer import failed with
"OverflowError: value out of int32 range" and rolled back the whole batch.
"""

from __future__ import annotations

import importlib


def test_migration_087_widens_avg_sale_price_cents_to_bigint():
    migration = importlib.import_module(
        "db.migrations.087_buyer_intelligence_avg_sale_bigint"
    )
    assert migration.MIGRATION_VERSION == 87
    assert migration.MIGRATION_NAME == "087_buyer_intelligence_avg_sale_bigint"
    sql = "\n".join(migration.get_migration_sql())
    assert "ALTER TABLE buyer_intelligence" in sql
    assert "ALTER COLUMN avg_sale_price_cents TYPE BIGINT" in sql
