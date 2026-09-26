"""
Contract tests: the Callbacks Unknown queue for unmatched inbound callers.

Guarantees the pieces the Twilio fallback relies on:
  1. Migration 033 exposes the runner contract and is safely re-runnable.
  2. It seeds the shared prospect-callbacks-unknown-list system list and
     repairs the NULL-org leads the old fallback stranded (tenant-scoped reads
     hid them, so the lead never appeared and the notification link 404'd).
  3. The new list is deletion-protected (shared system infrastructure).

Run: pytest backend/test_callbacks_unknown_schema.py
"""
import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lists.service import SYSTEM_LIST_IDS
from twilio_integration.service import (
    PROSPECT_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_UNKNOWN_LIST_ID,
)

_MIGRATION_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "db", "migrations", "033_callbacks_unknown_queue.py",
)


def _load_migration():
    spec = importlib.util.spec_from_file_location("migration_033", _MIGRATION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_exposes_runner_contract():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 33
    assert migration.MIGRATION_NAME == "033_callbacks_unknown_queue"
    sql = migration.get_migration_sql()
    assert isinstance(sql, list) and sql, "migration must expose a non-empty SQL list"


def test_migration_statements_are_idempotent_safe():
    migration = _load_migration()
    for statement in migration.get_migration_sql():
        normalized = " ".join(statement.split()).upper()
        assert (
            "IF NOT EXISTS" in normalized
            or "ON CONFLICT" in normalized
            or normalized.startswith("UPDATE")
        ), f"statement is not safely re-runnable: {statement}"


def test_migration_seeds_unknown_queue_and_repairs_org_scope():
    sql = " ".join(" ".join(s.split()) for s in _load_migration().get_migration_sql())
    assert f"'{PROSPECT_CALLBACKS_UNKNOWN_LIST_ID}'" in sql
    assert "Callbacks Unknown" in sql
    assert "ON CONFLICT (id) DO NOTHING" in sql
    # Repair: NULL-org leads are invisible to scoped reads.
    assert "UPDATE leads SET organization_id" in sql
    assert "WHERE organization_id IS NULL" in sql
    # Untouched auto-created callers move onto the new queue.
    assert "address LIKE 'Inbound Call (%'" in sql


def test_unknown_queue_is_deletion_protected():
    assert PROSPECT_CALLBACKS_UNKNOWN_LIST_ID in SYSTEM_LIST_IDS
    assert PROSPECT_CALLBACKS_LIST_ID in SYSTEM_LIST_IDS


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL CALLBACKS-UNKNOWN SCHEMA SCENARIOS PASSED")
