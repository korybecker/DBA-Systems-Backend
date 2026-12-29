"""backend/conftest.py

Shared pytest policy for the backend suite. PostgreSQL integration tests are
named ``test_*_db.py`` and require an explicitly configured local test database
(``.env.test`` or ``DATABASE_URL``). In CI there is no database service and no
``.env.test`` file, so those integration modules must report as skipped rather
than failing while trying to bootstrap a nonexistent local test environment.
Mock/in-memory tests always run.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest


def _local_test_database_configured() -> bool:
    if (os.getenv("DATABASE_URL") or "").strip():
        return True
    env_file = Path(__file__).with_name(".env.test")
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


def pytest_collection_modifyitems(config, items):  # noqa: ARG001
    if _local_test_database_configured():
        return
    skip_marker = pytest.mark.skip(
        reason=(
            "PostgreSQL integration test requires a local test database "
            "configuration (.env.test or DATABASE_URL)"
        )
    )
    for item in items:
        path = getattr(item, "path", None) or Path(str(item.fspath))
        if Path(str(path)).name.endswith("_db.py"):
            item.add_marker(skip_marker)
