"""
backend/test_sourcing_migration.py

Migration 059 contract (S1 §3): sourcing_jobs + sourcing_candidates, the
unique (job_id, dedupe_key) index that makes ON CONFLICT DO NOTHING safe, the
`committed` status required by the idempotent commit path, and idempotent DDL.
"""

from __future__ import annotations

import importlib

migration = importlib.import_module("db.migrations.059_prospect_sourcing")


def _sql() -> str:
    return " ".join("\n".join(migration.get_migration_sql()).split())


def test_version_and_name():
    assert migration.MIGRATION_VERSION == 59
    assert migration.MIGRATION_NAME == "prospect_sourcing"


def test_sourcing_jobs_table_and_columns():
    sql = _sql()
    assert "CREATE TABLE IF NOT EXISTS sourcing_jobs" in sql
    for column in (
        "organization_id",
        "created_by",
        "market_city",
        "market_state",
        "zip_codes",
        "destination",
        "include_paid",
        "max_enrich_limit",
        "external_batch_id",
        "enrichment_status",
        "poll_claimed_at",
        "status",
        "sources_json",
        "found_count",
        "phone_count",
        "enriched_count",
        "list_name",
        "error",
        "committed_list_id",
        "started_at",
        "completed_at",
    ):
        assert column in sql


def test_status_check_includes_committed_and_enriching():
    sql = _sql()
    assert (
        "CHECK (status IN ('pending','running','enriching','completed', "
        "'failed','discarded','committed'))" in sql
    )


def test_destination_check_mirrors_vocabulary():
    sql = _sql()
    assert "CHECK (destination IN ('prospect','buyer','agent'))" in sql


def test_candidates_table_columns_and_unique_dedupe_index():
    sql = _sql()
    assert "CREATE TABLE IF NOT EXISTS sourcing_candidates" in sql
    for column in (
        "business_name",
        "owner_name",
        "phone",
        "phone_key",
        "email",
        "address",
        "zip_code",
        "source_slug",
        "source_url",
        "lead_source",
        "kind",
        "has_phone",
        "dedupe_key",
        "name_addr_key",
        "raw",
    ):
        assert column in sql
    assert (
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sourcing_candidates_job_dedupe "
        "ON sourcing_candidates(job_id, dedupe_key)" in sql
    )


def test_candidate_kind_check():
    sql = _sql()
    assert "CHECK (kind IN ('business','owner','buyer'))" in sql


def test_ddl_is_idempotent_and_non_destructive():
    statements = migration.get_migration_sql()
    assert statements
    for statement in statements:
        normalized = " ".join(statement.split())
        assert "IF NOT EXISTS" in normalized, normalized
        assert "DROP " not in normalized.upper()
