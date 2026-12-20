"""
backend/test_buyer_market_geography_migration.py

Contract for migration 079 (Task 0.4): separates buyer mailing location from
investment markets while preserving existing buyer_markets rows.
"""

from __future__ import annotations

import importlib


def test_079_adds_geography_columns_and_preserves_existing_markets():
    migration = importlib.import_module(
        "db.migrations.079_buyer_market_geography"
    )
    assert migration.MIGRATION_VERSION == 79
    assert migration.MIGRATION_NAME == "buyer_market_geography"
    statements = migration.get_migration_sql()
    sql = "\n".join(statements)

    # Mailing fields live on buyers and are separate from markets.
    for column in (
        "mailing_address", "mailing_city", "mailing_state", "mailing_zip",
    ):
        assert f"ADD COLUMN IF NOT EXISTS {column}" in sql

    # Existing buyer_markets rows are preserved and labeled legacy_inference.
    assert "ADD COLUMN IF NOT EXISTS provenance TEXT NOT NULL DEFAULT 'legacy_inference'" in sql
    assert "ADD COLUMN IF NOT EXISTS campaign_list_id" in sql
    assert "buyer_markets_provenance_check" in sql
    for provenance in (
        "manual_confirmation",
        "buyer_self_registration",
        "campaign_import",
        "historical_transaction",
        "legacy_inference",
    ):
        assert provenance in sql
    assert "DELETE FROM buyer_markets" not in sql
    assert "DROP TABLE buyer_markets" not in sql

    # Campaigns can own multiple markets; existing list markets are backfilled.
    assert "CREATE TABLE IF NOT EXISTS campaign_list_markets" in sql
    assert "INSERT INTO campaign_list_markets" in sql
    assert "FROM campaign_lists cl" in sql

    # Historical observations are stored separately from contactable markets.
    assert "CREATE TABLE IF NOT EXISTS buyer_market_observations" in sql
    assert "observed_at" in sql
