"""
backend/test_auto_prune_market_lists.py

Contract tests for the City/State market-list auto-prune backfill.

Migration 058 introduced `campaign_lists.auto_prune` but did not backfill
pre-existing ingest-created lists, so every market list created before it
stayed at the DEFAULT 0 and could never be pruned when dialed out. Migration
066 closes that hole:

  1. It exposes runner-contract metadata and only issues idempotent UPDATEs
     (a re-run is a no-op for rows already processed).
  2. It adopts AGENT lists using the ingest market shape ("City, ST" plus the
     unknown-market fallback) into the auto-prune lifecycle.
  3. It soft-deletes the market lists that are already empty, using the same
     guarded NOT EXISTS rule as the runtime prune.

Run: pytest backend/test_auto_prune_market_lists.py
"""

import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

_MIGRATION_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "db", "migrations", "066_auto_prune_market_lists.py",
)


def _load_migration():
    spec = importlib.util.spec_from_file_location("migration_066", _MIGRATION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_exposes_runner_contract():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 66
    assert migration.MIGRATION_NAME == "066_auto_prune_market_lists"
    sql = migration.get_migration_sql()
    assert isinstance(sql, list) and sql, "migration must expose a non-empty SQL list"


def test_migration_statements_are_re_runnable():
    for statement in _load_migration().get_migration_sql():
        normalized = " ".join(statement.split()).upper()
        assert normalized.startswith("UPDATE"), (
            f"auto-prune backfill must be an idempotent UPDATE: {statement}"
        )
        assert "AUTO_PRUNE" in normalized


def test_migration_adopts_market_shaped_lists():
    sql = " ".join(" ".join(s.split()) for s in _load_migration().get_migration_sql())
    assert "SET auto_prune = 1" in sql
    assert "list_type = 'AGENT'" in sql
    assert "[[:space:]]*[A-Z]{2}" in sql, "must match the City, ST ingest shape"
    assert "Agent List - Unknown Market" in sql
    assert "auto_prune = 0" in sql


def test_migration_soft_deletes_only_empty_adopted_lists():
    sql = " ".join(" ".join(s.split()) for s in _load_migration().get_migration_sql())
    assert "SET deleted_at = to_char(now() AT TIME ZONE 'UTC'" in sql
    assert "NOT EXISTS" in sql
    assert "a.list_id = cl.id AND a.deleted_at IS NULL" in sql


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL AUTO-PRUNE BACKFILL SCENARIOS PASSED")
