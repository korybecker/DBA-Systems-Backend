"""
backend/scripts/ci_prepare_test_database.py

CI-only bootstrap for the disposable PostgreSQL integration-test database.

Safety:
- Requires GITHUB_ACTIONS=true and CI_DISPOSABLE_DB_BOOTSTRAP=true.
- Requires APP_ENV=test, an explicitly configured DATABASE_URL whose database
  target is accepted by the fail-closed environment guard, and refuses
  production write authorization.
- Never loads plain `.env` (the workflow sets DOTENV_FILE to an isolated path).

Creates and verifies:
1. A fresh empty database bootstrapped through the application's actual
   `db.connection.init_database()` migration mechanism to the current head,
   followed by an idempotent re-run.
2. A disposable `*_upgrade` database initialized at the previous phase's
   migration head and then upgraded to the full current head, proving
   additive upgrade compatibility for this branch's migrations.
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

# Migration head of each phase branch -> the immediately preceding branch's
# migration head. This lets every branch in the sequential PR stack prove an
# upgrade across the migrations it introduces without depending on later phases.
_UPGRADE_BASELINES = {
    95: 93,
    101: 95,
    102: 101,
    103: 102,
    104: 103,
    105: 104,
    106: 105,
    107: 106,
    109: 107,
    112: 110,
}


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
            path.read_text(encoding="utf-8", errors="ignore"),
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


async def _assert_migration_112_schema(dsn: str) -> None:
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
        if columns != {"idempotency_key", "request_hash"}:
            raise SystemExit(f"Migration 112 schema columns missing: got {sorted(columns)}")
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
        if indexes != {
            "uq_deal_receipts_idempotency", "uq_deal_events_idempotency"
        }:
            raise SystemExit(f"Migration 112 schema indexes missing: got {sorted(indexes)}")
    finally:
        await conn.close()


async def _verify_head(
    dsn: str, expected: set[int], label: str, *, check_112: bool = True
) -> set[int]:
    applied = await _applied_versions(dsn)
    missing = expected - applied
    if missing:
        raise SystemExit(f"{label}: missing migrations {sorted(missing)}")
    head = max(expected)
    if max(applied) != head:
        raise SystemExit(f"{label}: applied head {max(applied)} != expected {head}")
    if check_112 and 112 in expected:
        await _assert_migration_112_schema(dsn)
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


def _safe_identifier(name: str) -> str:
    if not re.fullmatch(r"[a-z0-9_]{1,60}", name):
        raise SystemExit("Disposable CI database name must be a short lowercase identifier.")
    return name


def _disposable_upgrade_url(target_dsn: str) -> tuple[str, str, str]:
    parsed = urlparse(target_dsn)
    target_db = (parsed.path or "").lstrip("/").lower()
    upgrade_db = f"{target_db}_upgrade"
    if len(upgrade_db) > 60 or not any(
        marker in upgrade_db for marker in ("test", "dev", "local", "qa")
    ):
        upgrade_db = "testdb_upgrade"
    upgrade_db = _safe_identifier(upgrade_db)
    maintenance = urlunparse(parsed._replace(path="/postgres"))
    upgrade = urlunparse(parsed._replace(path=f"/{upgrade_db}"))
    return upgrade_db, maintenance, upgrade


def _upgrade_baseline(expected: set[int]) -> int:
    head = max(expected)
    baseline = _UPGRADE_BASELINES.get(head)
    if baseline is None:
        lower = sorted(version for version in expected if version < head)
        if not lower:
            raise SystemExit(f"No upgrade baseline available for migration head {head}.")
        baseline = lower[-1]
    if baseline not in expected:
        raise SystemExit(
            f"Upgrade baseline {baseline} for head {head} is not present in migrations."
        )
    return baseline


async def _upgrade_bootstrap(target_dsn: str, expected: set[int]) -> None:
    upgrade_db, maintenance_dsn, upgrade_dsn = _disposable_upgrade_url(target_dsn)
    baseline = _upgrade_baseline(expected)
    expected_base = {version for version in expected if version <= baseline}
    expected_delta = {version for version in expected if version > baseline}
    admin = await _connect(maintenance_dsn)
    previous_dsn = os.environ.get("DATABASE_URL")
    previous_connection_dsn = None
    connection_module = None
    try:
        # PostgreSQL cannot parameterize DDL identifiers; upgrade_db is a
        # strictly validated short lowercase identifier generated above.
        await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
        await admin.execute(f'CREATE DATABASE "{upgrade_db}"')  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query

        os.environ["DATABASE_URL"] = upgrade_dsn
        import db.connection as connection_module

        if hasattr(connection_module, "DATABASE_URL"):
            previous_connection_dsn = connection_module.DATABASE_URL
            connection_module.DATABASE_URL = upgrade_dsn
        init_database = connection_module.init_database

        await init_database(max_migration_version=baseline)
        applied_base = await _applied_versions(upgrade_dsn)
        if applied_base != expected_base:
            raise SystemExit(
                f"Upgrade bootstrap at {baseline}: applied versions "
                f"{sorted(applied_base)} != expected {sorted(expected_base)}"
            )
        if 112 in expected and baseline < 111:
            conn = await _connect(upgrade_dsn)
            try:
                receipts_exists = await conn.fetchval(
                    "SELECT to_regclass('public.deal_receipts') IS NOT NULL"
                )
            finally:
                await conn.close()
            if receipts_exists:
                raise SystemExit(
                    f"Upgrade bootstrap at {baseline} unexpectedly has deal_receipts."
                )
        print(
            f"upgrade database at {baseline}: migrations applied={len(applied_base)} "
            f"head={max(applied_base)}"
        )

        await init_database()  # upgrade baseline -> current head
        applied_head = await _verify_head(
            upgrade_dsn, expected, "upgrade database", check_112=False
        )
        delta = applied_head - applied_base
        if delta != expected_delta:
            raise SystemExit(
                f"Upgrade delta expected {sorted(expected_delta)}, got {sorted(delta)}"
            )
        if 112 in expected:
            await _assert_migration_112_schema(upgrade_dsn)
    finally:
        if previous_dsn is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_dsn
        if connection_module is not None and previous_connection_dsn is not None:
            connection_module.DATABASE_URL = previous_connection_dsn
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
        finally:
            await admin.close()


async def main() -> None:
    target_dsn = _require_ci_safety()
    expected = _expected_migration_versions()
    expected_head = max(expected)
    await _fresh_bootstrap(target_dsn, expected)
    await _upgrade_bootstrap(target_dsn, expected)
    print(f"CI test database bootstrap verified: migrations={len(expected)} head={expected_head}")


if __name__ == "__main__":
    asyncio.run(main())
