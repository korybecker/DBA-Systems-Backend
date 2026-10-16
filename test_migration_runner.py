"""
backend/test_migration_runner.py

Regression tests for db.connection._apply_migrations.

The runner used to apply only migrations whose MIGRATION_VERSION was greater
than MAX(version) already recorded. When a feature branch landed a
higher-numbered migration before a lower one merged (e.g. 039 applied, then
038 merged), the lower migration was skipped forever — which is exactly how
the buyers.email NOT NULL drop in migration 038 never ran in production.

The runner now applies any migration whose version is not recorded yet.
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from db.connection import _apply_migrations

MIGRATIONS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "db", "migrations")


def _all_versions() -> list[int]:
    """Load every migration module and collect its declared version."""
    versions: list[int] = []
    for filename in sorted(os.listdir(MIGRATIONS_DIR)):
        if not filename.endswith(".py") or filename.startswith("__"):
            continue
        spec = importlib.util.spec_from_file_location(
            f"db.migrations.{filename[:-3]}", os.path.join(MIGRATIONS_DIR, filename)
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        if hasattr(module, "MIGRATION_VERSION"):
            versions.append(module.MIGRATION_VERSION)
    return sorted(versions)


class FakeMigrationConn:
    """Minimal asyncpg stand-in for the migration runner's two calls."""

    def __init__(self, applied: set[int]):
        self.applied = set(applied)
        self.executed: list[str] = []
        self.inserted: list[int] = []

    async def fetch(self, query: str, *params):
        if "SELECT version FROM _migrations" in " ".join(query.split()):
            return [{"version": v} for v in sorted(self.applied)]
        raise AssertionError(f"Unexpected fetch: {query}")

    async def execute(self, query: str, *params):
        normalized = " ".join(query.split())
        self.executed.append(normalized)
        if normalized.startswith("INSERT INTO _migrations"):
            self.inserted.append(params[0])
            self.applied.add(params[0])
        return "OK"


def test_runner_applies_lower_version_missing_above_max():
    # Simulate: everything is recorded EXCEPT 38 (the skipped one), including
    # higher versions that were applied first.
    all_versions = _all_versions()
    assert 38 in all_versions
    conn = FakeMigrationConn(set(all_versions) - {38})

    asyncio.run(_apply_migrations(conn))

    assert conn.inserted == [38]
    # The DROP NOT NULL from 038 actually executed.
    assert any("DROP NOT NULL" in sql for sql in conn.executed)


def test_runner_skips_already_applied_migrations():
    conn = FakeMigrationConn(set(_all_versions()))

    asyncio.run(_apply_migrations(conn))

    assert conn.inserted == []


def test_runner_applies_all_when_empty():
    conn = FakeMigrationConn(set())

    asyncio.run(_apply_migrations(conn))

    assert conn.inserted == _all_versions()


def test_migration_055_is_registered():
    """PR 1 lands migration 055 (integrity_indexes) as the next free version."""
    assert 55 in _all_versions()
