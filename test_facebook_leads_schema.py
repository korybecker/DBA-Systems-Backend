"""
Phase A1 contract tests: Meta/Facebook lead data foundation.

Guarantees the storage + seed + vocabulary primitives later A-series phases
depend on:
  1. Migration 031 exposes the runner contract (version, name, SQL list) and
     every statement is safely re-runnable.
  2. The migration declares the Facebook provenance columns, the `notes`
     column, and the partial unique replay guard.
  3. The campaign_lists.list_type DDL gap is closed and backfilled without a
     CHECK constraint (custom lists may carry other values).
  4. Both seeded Facebook lists are deletion-protected system lists.

Run: pytest backend/test_facebook_leads_schema.py
"""
import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lists.service import SYSTEM_LIST_IDS

_MIGRATION_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "db", "migrations", "031_facebook_leads.py",
)


def _load_migration():
    spec = importlib.util.spec_from_file_location("migration_031", _MIGRATION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_exposes_runner_contract():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 31
    assert migration.MIGRATION_NAME == "031_facebook_leads"
    sql = migration.get_migration_sql()
    assert isinstance(sql, list) and sql, "migration must expose a non-empty SQL list"


def test_migration_statements_are_idempotent_safe():
    migration = _load_migration()
    for statement in migration.get_migration_sql():
        normalized = " ".join(statement.split()).upper()
        assert (
            "IF NOT EXISTS" in normalized or normalized.startswith("UPDATE")
        ), f"statement is not safely re-runnable: {statement}"


def test_migration_declares_facebook_columns_and_notes():
    sql = " ".join(" ".join(s.split()) for s in _load_migration().get_migration_sql())
    for column in (
        "facebook_lead_id",
        "facebook_form_id",
        "facebook_ad_id",
        "facebook_field_data",
        "notes",
    ):
        assert f"ADD COLUMN IF NOT EXISTS {column} TEXT" in sql, f"missing {column}"
    assert "idx_leads_facebook_lead_id" in sql
    assert "facebook_lead_id IS NOT NULL" in sql, "replay guard must be partial"


def test_migration_closes_list_type_gap_without_check_constraint():
    sql = " ".join(" ".join(s.split()) for s in _load_migration().get_migration_sql())
    assert "ADD COLUMN IF NOT EXISTS list_type TEXT" in sql
    assert "idx_campaign_lists_list_type" in sql
    assert "UPDATE campaign_lists SET list_type = 'PROSPECT'" in sql
    assert "UPDATE campaign_lists SET list_type = 'AGENT'" in sql
    # Existing custom lists may carry other values — never constrain here.
    assert "CHECK" not in sql.upper()


def test_both_facebook_lists_are_deletion_protected():
    assert "prospect-facebook-list" in SYSTEM_LIST_IDS
    assert "prospect-facebook-no-answer-list" in SYSTEM_LIST_IDS


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL FACEBOOK-LEADS SCHEMA SCENARIOS PASSED")
