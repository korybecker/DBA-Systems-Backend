"""
backend/scripts/ci_prepare_test_database.py

CI-only bootstrap for the disposable PostgreSQL integration-test database.

Safety:
- Requires GITHUB_ACTIONS=true and CI_DISPOSABLE_DB_BOOTSTRAP=true.
- Requires APP_ENV=test, an explicitly configured DATABASE_URL whose database
  name contains test/dev/local/qa, and refuses production write authorization.
- Never loads plain `.env` (the workflow sets DOTENV_FILE to an isolated path).

Creates and verifies:
1. A fresh empty database bootstrapped through the application's actual
   `db.connection.init_database()` migration mechanism to the current head,
   followed by an idempotent re-run.
2. A disposable `*_upgrade` database initialized at migration 110 and then
   upgraded to the full current head, proving representative additive upgrade
   compatibility.
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))


def _require_ci_safety() -> str:
    if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("CI_DISPOSABLE_DB_BOOTSTRAP") != "true":
        raise SystemExit(
            "ci_prepare_test_database.py is CI-only; set GITHUB_ACTIONS=true and "
            "CI_DISPOSABLE_DB_BOOTSTRAP=true and point DATABASE_URL at a disposable test database."
        )
    if str(os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES") or "").strip().lower() in {
        "1", "true", "yes", "on",
    }:
        raise SystemExit("Refusing to bootstrap with ALLOW_PRODUCTION_DATABASE_WRITES set.")
    if str(os.getenv("APP_ENV") or "").strip().lower() != "test":
        raise SystemExit("CI database bootstrap requires APP_ENV=test.")

    from db.environment import validate_database_environment

    try:
        metadata = validate_database_environment("migrate")
    except Exception as exc:  # DatabaseEnvironmentError
        raise SystemExit(f"Unsafe CI database environment: {exc}") from exc
    if metadata["app_env"] != "test":
        raise SystemExit("CI database bootstrap requires APP_ENV=test.")
    return str(os.getenv("DATABASE_URL") or "").strip()


def _ssl_setting() -> bool:
    raw = str(os.getenv("DB_SSL") or "").strip().lower()
    if raw in {"disable", "false", "0", "off"}:
        return False
    return True


def _expected_migration_versions() -> set[int]:
    versions: set[int] = set()
    migrations_dir = BACKEND_DIR / "db" / "migrations"
    for path in sorted(migrations_dir.glob("*.py")):
        if path.name.startswith("__"):
            continue
        match = re.search(
            r"^MIGRATION_VERSION\s*=\s*(\d+)\s*$",
            path.read_text(encoding="utf-8"),
            re.MULTILINE,
        )
        if match:
            versions.add(int(match.group(1)))
    if not versions:
        raise SystemExit("No migration versions discovered.")
    return versions


async def _connect(dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(
        dsn,
        statement_cache_size=0,
        ssl=_ssl_setting(),
        timeout=10,
    )


async def _applied_versions(dsn: str) -> set[int]:
    conn = await _connect(dsn)
    try:
        rows = await conn.fetch("SELECT version FROM _migrations")
        return {int(row["version"]) for row in rows}
    finally:
        await conn.close()


async def _assert_head_schema(dsn: str) -> None:
    conn = await _connect(dsn)
    try:
        columns = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'deal_receipts'
                  AND column_name IN ('idempotency_key', 'request_hash')
                """
            )
        }
        assert columns == {"idempotency_key", "request_hash"}, columns
        indexes = {
            row["indexname"]
            for row in await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename IN ('deal_receipts', 'deal_events')
                  AND indexname IN (
                    'uq_deal_receipts_idempotency', 'uq_deal_events_idempotency'
                  )
                """
            )
        }
        assert indexes == {
            "uq_deal_receipts_idempotency", "uq_deal_events_idempotency"
        }, indexes
        # Migration 113 â€” Phase 5C opportunity responsibility and handoffs.
        lead_columns = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'leads'
                  AND column_name = 'opportunity_owner_operator_id'
                """
            )
        }
        assert lead_columns == {"opportunity_owner_operator_id"}, lead_columns
        handoff_tables = {
            row["table_name"]
            for row in await conn.fetch(
                """
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name IN (
                    'opportunity_handoffs',
                    'opportunity_handoff_events',
                    'lead_opportunity_responsibility_history'
                  )
                """
            )
        }
        assert handoff_tables == {
            "opportunity_handoffs",
            "opportunity_handoff_events",
            "lead_opportunity_responsibility_history",
        }, handoff_tables
        handoff_indexes = {
            row["indexname"]
            for row in await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename = 'opportunity_handoffs'
                  AND indexname IN (
                    'uq_opportunity_handoffs_one_pending',
                    'uq_opportunity_handoffs_idempotency'
                  )
                """
            )
        }
        assert handoff_indexes == {
            "uq_opportunity_handoffs_one_pending",
            "uq_opportunity_handoffs_idempotency",
        }, handoff_indexes
        # Migration 114 â€” Phase 5C ownership/offer permission corrections.
        op_columns = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'operators'
                  AND column_name IN ('can_send_draft_offers', 'can_send_official_offers')
                """
            )
        }
        assert op_columns == {"can_send_draft_offers", "can_send_official_offers"}, op_columns
        handoff_columns = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'opportunity_handoffs'
                  AND column_name IN (
                    'initiated_by_operator_id',
                    'previous_opportunity_owner_operator_id',
                    'previous_relationship_owner_operator_id',
                    'previous_responsible_operator_id',
                    'management_reassignment_needed'
                  )
                """
            )
        }
        assert handoff_columns == {
            "initiated_by_operator_id",
            "previous_opportunity_owner_operator_id",
            "previous_relationship_owner_operator_id",
            "previous_responsible_operator_id",
            "management_reassignment_needed",
        }, handoff_columns
        lead_flag = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'leads'
                  AND column_name = 'opportunity_reassignment_required'
                """
            )
        }
        assert lead_flag == {"opportunity_reassignment_required"}, lead_flag
        integrity_cols = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'opportunity_handoffs'
                  AND column_name IN ('retargeted_from_handoff_id', 'appointment_transferred_on_accept')
                """
            )
        }
        assert integrity_cols == {
            "retargeted_from_handoff_id", "appointment_transferred_on_accept"
        }, integrity_cols
        # Migration 117 â€” Phase 5D departmental responsibility and handoffs.
        phase5d_tables = {
            row["table_name"]
            for row in await conn.fetch(
                """
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name IN (
                    'deal_responsibilities', 'deal_handoffs', 'deal_handoff_events',
                    'deal_responsibility_history', 'deal_collaborators'
                  )
                """
            )
        }
        assert phase5d_tables == {
            "deal_responsibilities", "deal_handoffs", "deal_handoff_events",
            "deal_responsibility_history", "deal_collaborators",
        }, phase5d_tables
        phase5d_idx = {
            row["indexname"]
            for row in await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename = 'deal_handoffs'
                  AND indexname IN (
                    'uq_deal_handoffs_one_pending', 'uq_deal_handoffs_idempotency'
                  )
                """
            )
        }
        assert phase5d_idx == {
            "uq_deal_handoffs_one_pending", "uq_deal_handoffs_idempotency",
        }, phase5d_idx
        phase5d_caps = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'operators'
                  AND column_name IN (
                    'can_manage_dispositions', 'can_prepare_buyer_marketing',
                    'can_approve_buyer_marketing', 'can_dispatch_assignment_agreements',
                    'can_execute_assignment', 'can_coordinate_transactions',
                    'can_close_transactions', 'can_view_deal_financials',
                    'can_manage_deal_financials', 'can_manage_deal_corrections'
                  )
                """
            )
        }
        assert len(phase5d_caps) == 10, phase5d_caps
        # Migration 118 â€” Phase 5D assignment agreement lifecycle.
        agreement_cols = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'deal_assignment_agreements'
                  AND column_name IN (
                    'marketing_cycle_id', 'buyer_engagement_id', 'dispatched_at',
                    'provider_status', 'execution_source', 'execution_applied',
                    'execution_ignored_reason'
                  )
                """
            )
        }
        assert agreement_cols == {
            "marketing_cycle_id", "buyer_engagement_id", "dispatched_at",
            "provider_status", "execution_source", "execution_applied",
            "execution_ignored_reason",
        }, agreement_cols
        lifecycle_cols = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'deals'
                  AND column_name IN (
                    'assignment_failed_at', 'closing_failed_at',
                    'closing_delayed_at', 'reopened_at',
                    'active_marketing_cycle_id'
                  )
                """
            )
        }
        assert lifecycle_cols == {
            "assignment_failed_at", "closing_failed_at", "closing_delayed_at",
            "reopened_at", "active_marketing_cycle_id",
        }, lifecycle_cols
        # Migration 119 — Phase 5D assignment dispatch integrity.
        integrity_cols = {
            row["column_name"]
            for row in await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE (table_name = 'deal_assignment_templates' AND column_name IN ('signatory_name', 'signatory_email'))
                   OR (table_name = 'deal_assignment_agreements' AND column_name = 'provider_completed_at')
                   OR (table_name = 'deals' AND column_name IN (
                        'assignment_execution_evidence_agreement_id',
                        'assignment_execution_evidence_marketing_cycle_id',
                        'assignment_execution_evidence_buyer_id'
                   ))
                """
            )
        }
        assert integrity_cols == {
            "signatory_name", "signatory_email", "provider_completed_at",
            "assignment_execution_evidence_agreement_id",
            "assignment_execution_evidence_marketing_cycle_id",
            "assignment_execution_evidence_buyer_id",
        }, integrity_cols
        # Migration 120 — organization-scoped bookmarklet ingest dedup index.
        ingest_indexes = {
            row["indexname"]
            for row in await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename = 'leads'
                  AND indexname IN (
                    'idx_leads_ingest_key', 'idx_leads_ingest_key_org'
                  )
                """
            )
        }
        assert ingest_indexes == {"idx_leads_ingest_key_org"}, ingest_indexes
        ingest_index_def = await conn.fetchval(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_leads_ingest_key_org'"
        )
        assert "UNIQUE INDEX" in ingest_index_def, ingest_index_def
        assert "(organization_id, ingest_key)" in ingest_index_def, ingest_index_def
        # Migration 121 — Phase 5F.1B.3 global suppression governance.
        governance_tables = {
            row["table_name"]
            for row in await conn.fetch(
                """
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name IN (
                    'system_owner_designations',
                    'global_suppression_grants',
                    'governance_audit_log'
                  )
                """
            )
        }
        assert governance_tables == {
            "system_owner_designations",
            "global_suppression_grants",
            "governance_audit_log",
        }, governance_tables
        governance_indexes = {
            row["indexname"]
            for row in await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename IN (
                    'system_owner_designations', 'global_suppression_grants'
                )
                  AND indexname IN (
                    'idx_system_owner_designations_active',
                    'idx_global_suppression_grants_active'
                  )
                """
            )
        }
        assert governance_indexes == {
            "idx_system_owner_designations_active",
            "idx_global_suppression_grants_active",
        }, governance_indexes
        for index_name in governance_indexes:
            index_def = await conn.fetchval(
                "SELECT indexdef FROM pg_indexes WHERE indexname = $1", index_name
            )
            assert "UNIQUE INDEX" in index_def, index_def
            assert "WHERE (removed_at IS NULL)" in index_def or "WHERE (revoked_at IS NULL)" in index_def, index_def
        audit_trigger = await conn.fetchval(
            "SELECT tgname FROM pg_trigger "
            "WHERE tgname = 'trg_governance_audit_log_append_only'"
        )
        assert audit_trigger == "trg_governance_audit_log_append_only", audit_trigger
        # Migration 122 — Phase 5F.1B.3 governance integrity corrections.
        for table_name, column_name in (
            ("communication_suppressions", "revoked_by_operator_id"),
            ("communication_suppressions", "revocation_reason"),
            ("governance_audit_log", "actor_organization_id"),
            ("system_owner_designations", "suspended_at"),
            ("system_owner_designations", "suspension_reason"),
            ("global_suppression_grants", "granted_by_designation_id"),
            ("global_suppression_grants", "suspended_at"),
            ("global_suppression_grants", "suspension_reason"),
        ):
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_name = $1 AND column_name = $2",
                table_name, column_name,
            ) == 1, (table_name, column_name)
        for trigger_name in (
            "trg_governance_operators_suspend",
            "trg_governance_organizations_suspend",
        ):
            assert await conn.fetchval(
                "SELECT tgname FROM pg_trigger WHERE tgname = $1", trigger_name
            ) == trigger_name
        assert await conn.fetchval(
            "SELECT COUNT(*) FROM system_owner_designations"
        ) == 0
        assert await conn.fetchval("SELECT COUNT(*) FROM global_suppression_grants") == 0
        # Migration 123 - billing snapshot coverage evidence.
        for column_name in (
            "provider", "scope_key", "period_start", "period_end",
            "verified_at", "record_count",
        ):
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_name = 'billing_snapshot_coverage' AND column_name = $1",
                column_name,
            ) == 1, column_name
    finally:
        await conn.close()


async def _verify_head(dsn: str, expected: set[int], label: str) -> set[int]:
    applied = await _applied_versions(dsn)
    missing = expected - applied
    if missing:
        raise SystemExit(f"{label}: missing migrations {sorted(missing)}")
    head = max(expected)
    if max(applied) != head:
        raise SystemExit(f"{label}: applied head {max(applied)} != expected {head}")
    await _assert_head_schema(dsn)
    print(f"{label}: migrations applied={len(applied)} head={head}")
    return applied


async def _fresh_bootstrap(target_dsn: str, expected: set[int]) -> None:
    # Prove migration initialization from an empty schema.
    conn = await _connect(target_dsn)
    try:
        await conn.execute("DROP SCHEMA IF EXISTS public CASCADE")
        await conn.execute("CREATE SCHEMA public")
    finally:
        await conn.close()

    from db.connection import init_database

    await init_database()
    applied_first = await _verify_head(target_dsn, expected, "fresh database")
    await init_database()  # idempotent rerun at head
    applied_second = await _verify_head(target_dsn, expected, "fresh database rerun")
    if applied_second != applied_first:
        raise SystemExit("Idempotent migration rerun changed applied version set.")


def _disposable_upgrade_url(target_dsn: str) -> tuple[str, str, str]:
    parsed = urlparse(target_dsn)
    target_db = (parsed.path or "").lstrip("/")
    upgrade_db = f"{target_db}_upgrade"
    if len(upgrade_db) > 60 or not any(
        marker in upgrade_db.lower() for marker in ("test", "dev", "local", "qa")
    ):
        upgrade_db = "testdb_upgrade"
    maintenance = urlunparse(parsed._replace(path="/postgres"))
    upgrade = urlunparse(parsed._replace(path=f"/{upgrade_db}"))
    return upgrade_db, maintenance, upgrade


async def _upgrade_bootstrap(target_dsn: str, expected: set[int]) -> None:
    upgrade_db, maintenance_dsn, upgrade_dsn = _disposable_upgrade_url(target_dsn)
    admin = await _connect(maintenance_dsn)
    previous_dsn = os.environ.get("DATABASE_URL")
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
        await admin.execute(f'CREATE DATABASE "{upgrade_db}"')

        os.environ["DATABASE_URL"] = upgrade_dsn
        from db.connection import init_database

        await init_database(max_migration_version=110)
        applied_110 = await _applied_versions(upgrade_dsn)
        if any(v in applied_110 for v in (111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123)):
            raise SystemExit("Upgrade bootstrap applied post-110 migrations too early.")
        conn = await _connect(upgrade_dsn)
        try:
            receipts_exists = await conn.fetchval(
                "SELECT to_regclass('public.deal_receipts') IS NOT NULL"
            )
        finally:
            await conn.close()
        if receipts_exists:
            raise SystemExit("Upgrade bootstrap at 110 unexpectedly has deal_receipts.")
        print(f"upgrade database at 110: migrations applied={len(applied_110)} head={max(applied_110)}")

        await init_database()  # upgrade 110 -> current head
        applied_head = await _verify_head(upgrade_dsn, expected, "upgrade database")
        if applied_head - applied_110 != {111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123}:
            raise SystemExit(
                f"Upgrade delta expected {{111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123}}, got {sorted(applied_head - applied_110)}"
            )
    finally:
        if previous_dsn is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_dsn
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
        finally:
            await admin.close()


async def main() -> None:
    target_dsn = _require_ci_safety()
    expected = _expected_migration_versions()
    expected_head = max(expected)
    if expected_head != 123:
        raise SystemExit(f"Expected migration head 123, discovered {expected_head}.")
    await _fresh_bootstrap(target_dsn, expected)
    await _upgrade_bootstrap(target_dsn, expected)
    print(f"CI test database bootstrap verified: migrations={len(expected)} head={expected_head}")


if __name__ == "__main__":
    asyncio.run(main())
