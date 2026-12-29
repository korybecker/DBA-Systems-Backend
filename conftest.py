"""backend/conftest.py

Shared pytest policy for the backend suite.

Modes:
- **Unit-only** (``UNIT_ONLY_TESTS=1``): ``test_*_db.py`` PostgreSQL integration
  modules are marked skipped with an explicit reason. Used by the unit-only CI
  job and available for explicit local unit runs.
- **Mandatory PostgreSQL integration** (``REQUIRE_DB_INTEGRATION=1`` and/or
  ``RUN_DB_INTEGRATION_TESTS=1``): fails closed unless APP_ENV=test, a safe
  isolated test DATABASE_URL is configured and reachable, migrations are
  bootstrapped to the current head, at least one ``test_*_db.py`` module is
  collected, and integration tests actually execute (database-unavailable
  skips are converted to failures).
- **Local development default**: when ``backend/.env.test`` configures a test
  DSN the integration tests run normally; if no DSN is configured, pytest fails
  with instructions instead of silently skipping the database suite.
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
from pathlib import Path

import pytest

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

_TRUTHY = {"1", "true", "yes", "on"}
_DB_UNAVAILABLE_MARKERS = (
    "postgresql unreachable",
    "database_url not configured",
    "requires a local test database",
    "skipping postgresql integration",
)
_INTEGRATION_STATS = {
    "collected": 0,
    "passed": 0,
    "failed": 0,
    "skipped": 0,
    "forbidden_skips": [],
}


def _truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in _TRUTHY


def _unit_only() -> bool:
    return _truthy(os.getenv("UNIT_ONLY_TESTS"))


def _integration_required() -> bool:
    return _truthy(os.getenv("REQUIRE_DB_INTEGRATION")) or _truthy(
        os.getenv("RUN_DB_INTEGRATION_TESTS")
    )


def _is_db_item(item) -> bool:
    path = getattr(item, "path", None) or Path(str(item.fspath))
    return Path(str(path)).name.endswith("_db.py")


def _local_test_database_configured() -> bool:
    if (os.getenv("DATABASE_URL") or "").strip():
        return True
    env_file = BACKEND_DIR / ".env.test"
    if not env_file.is_file():
        return False
    try:
        lines = env_file.read_text(encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("DATABASE_URL="):
            return bool(stripped.split("=", 1)[1].strip())
    return False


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
    return versions


async def _verify_integration_database(dsn: str, ssl_flag: bool, expected: set[int]) -> int:
    import asyncpg

    conn = await asyncpg.connect(
        dsn, statement_cache_size=0, ssl=ssl_flag, timeout=8
    )
    try:
        await conn.fetchval("SELECT 1")
        rows = await conn.fetch("SELECT version FROM _migrations")
        applied = {int(row["version"]) for row in rows}
        missing = expected - applied
        if missing:
            raise RuntimeError(
                "test database migrations are missing; run "
                "scripts/ci_prepare_test_database.py or init_database() first"
            )
        head = max(expected)
        if max(applied) != head:
            raise RuntimeError(
                f"test database migration head {max(applied)} != expected {head}"
            )
        return len(applied)
    finally:
        await conn.close()


def pytest_configure(config):  # noqa: ARG001
    _INTEGRATION_STATS.update(
        collected=0,
        passed=0,
        failed=0,
        skipped=0,
        forbidden_skips=[],
    )
    if _unit_only() and _integration_required():
        raise pytest.UsageError(
            "UNIT_ONLY_TESTS and REQUIRE_DB_INTEGRATION/RUN_DB_INTEGRATION_TESTS "
            "cannot be combined."
        )
    if not _integration_required():
        return

    from db.environment import validate_database_environment

    try:
        metadata = validate_database_environment("write")
    except Exception as exc:  # DatabaseEnvironmentError
        raise pytest.UsageError(
            f"PostgreSQL integration gate requires a safe explicit test database: {exc}"
        ) from exc
    if metadata["app_env"] != "test":
        raise pytest.UsageError(
            "PostgreSQL integration gate requires APP_ENV=test "
            f"(got {metadata['app_env']})."
        )
    if _truthy(os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES")):
        raise pytest.UsageError(
            "Refusing to run integration tests with ALLOW_PRODUCTION_DATABASE_WRITES set."
        )
    dsn = str(os.getenv("DATABASE_URL") or "").strip()
    if not dsn:
        raise pytest.UsageError("DATABASE_URL is required for PostgreSQL integration gate.")
    ssl_flag = str(os.getenv("DB_SSL") or "").strip().lower() not in {
        "disable", "false", "0", "off",
    }
    expected = _expected_migration_versions()
    try:
        applied_count = asyncio.run(_verify_integration_database(dsn, ssl_flag, expected))
    except Exception as exc:
        raise pytest.UsageError(
            "PostgreSQL integration gate database check failed for "
            f"{metadata['host']}/{metadata['database']}: {type(exc).__name__}: {exc}"
        ) from exc
    print(
        f"PostgreSQL integration gate environment verified: "
        f"{metadata['host']}/{metadata['database']} migrations={applied_count} "
        f"head={max(expected)}"
    )


def pytest_collection_modifyitems(config, items):  # noqa: ARG001
    if _unit_only():
        skip_marker = pytest.mark.skip(
            reason=(
                "unit-only execution (UNIT_ONLY_TESTS=1); PostgreSQL integration "
                "tests run in the mandatory database CI job"
            )
        )
        for item in items:
            if _is_db_item(item):
                item.add_marker(skip_marker)
        return
    if _integration_required():
        return
    if _local_test_database_configured():
        return
    raise pytest.UsageError(
        "No test database configured. Configure backend/.env.test (local dev) or "
        "run the unit-only mode with UNIT_ONLY_TESTS=1. The complete CI gate runs "
        "PostgreSQL integration tests with REQUIRE_DB_INTEGRATION=1."
    )


def pytest_collection_finish(session):
    if not _integration_required():
        return
    db_items = [item for item in session.items if _is_db_item(item)]
    if not db_items:
        raise pytest.UsageError(
            "PostgreSQL integration gate collected zero test_*_db.py modules."
        )
    _INTEGRATION_STATS["collected"] = len(db_items)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):  # noqa: ARG001
    outcome = yield
    report = outcome.get_result()
    if not _integration_required() or not _is_db_item(item):
        return
    if report.skipped:
        reason = str(report.longrepr).lower()
        if any(marker in reason for marker in _DB_UNAVAILABLE_MARKERS):
            report.outcome = "failed"
            report.longrepr = (
                "PostgreSQL integration test skipped despite mandatory DB gate: "
                f"{report.longrepr}"
            )
            _INTEGRATION_STATS["forbidden_skips"].append(item.nodeid)
    if report.when in {"setup", "call"}:
        if report.failed:
            _INTEGRATION_STATS["failed"] += 1
        elif report.skipped:
            _INTEGRATION_STATS["skipped"] += 1
        elif report.passed and report.when == "call":
            _INTEGRATION_STATS["passed"] += 1


def pytest_sessionfinish(session, exitstatus):  # noqa: ARG001
    if not _integration_required():
        return
    stats = _INTEGRATION_STATS
    line = (
        "PostgreSQL integration gate: "
        f"collected={stats['collected']} executed_passed={stats['passed']} "
        f"executed_failed={stats['failed']} skipped={stats['skipped']} "
        f"forbidden_db_skips={len(stats['forbidden_skips'])}"
    )
    terminal = session.config.pluginmanager.get_plugin("terminalreporter")
    if terminal is not None:
        terminal.write_line(line)
    else:  # pragma: no cover
        print(line)
    if (
        stats["collected"] == 0
        or (stats["passed"] + stats["failed"]) == 0
        or stats["forbidden_skips"]
    ):
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
