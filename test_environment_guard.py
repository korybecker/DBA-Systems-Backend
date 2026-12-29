"""
backend/test_environment_guard.py

Regression tests for fail-closed environment/database-target safeguards.
These tests use pure validation and mock spies only — they NEVER connect to
production or any external database.
"""

from __future__ import annotations

import asyncio
import os

import pytest

from db.environment import (
    DatabaseEnvironmentError,
    resolve_app_env,
    validate_database_environment,
)

PROD_URL = "postgresql://produser:supersecret@aws-1-us-east-2.pooler.supabase.com:6543/postgres?sslmode=require"
LOCAL_URL = "postgresql://devuser:devpass@localhost:5432/testdb"
LOCAL_DEV_URL = "postgresql://devuser:devpass@127.0.0.1:5432/dba_dev"


def test_missing_app_env_fails_closed():
    env = {"DATABASE_URL": LOCAL_URL}
    with pytest.raises(DatabaseEnvironmentError) as exc:
        validate_database_environment("write", env)
    assert "APP_ENV" in str(exc.value)
    # Credentials never appear in errors.
    assert "devpass" not in str(exc.value)


def test_conflicting_or_invalid_app_env_fails_closed():
    with pytest.raises(DatabaseEnvironmentError):
        resolve_app_env({"APP_ENV": "test", "ENVIRONMENT": "production"})
    with pytest.raises(DatabaseEnvironmentError):
        resolve_app_env({"APP_ENV": "staging"})
    assert resolve_app_env({"APP_ENV": "TEST", "DATABASE_URL": LOCAL_URL}) == "test"
    assert resolve_app_env({"ENVIRONMENT": "development"}) == "development"


def test_non_production_refuses_production_host_and_never_leaks_password():
    with pytest.raises(DatabaseEnvironmentError) as exc:
        validate_database_environment(
            "seed", {"APP_ENV": "development", "DATABASE_URL": PROD_URL}
        )
    message = str(exc.value)
    assert "production" in message.lower() or "managed" in message.lower()
    assert "supersecret" not in message


def test_non_production_refuses_unallowlisted_remote_and_ambiguous_db_names():
    remote = "postgresql://u:p@db.internal.example.com:5432/qa_test"
    with pytest.raises(DatabaseEnvironmentError):
        validate_database_environment("write", {"APP_ENV": "test", "DATABASE_URL": remote})
    # Explicit allowlist permits a non-production remote host with a test-like DB.
    ok = validate_database_environment(
        "write",
        {
            "APP_ENV": "test",
            "DATABASE_URL": remote,
            "DEV_DATABASE_ALLOWED_HOSTS": "db.internal.example.com",
        },
    )
    assert ok["host"] == "db.internal.example.com"
    # But production-like managed hosts stay refused even if allowlisted.
    with pytest.raises(DatabaseEnvironmentError):
        validate_database_environment(
            "write",
            {
                "APP_ENV": "test",
                "DATABASE_URL": PROD_URL,
                "DEV_DATABASE_ALLOWED_HOSTS": "aws-1-us-east-2.pooler.supabase.com",
            },
        )
    # Ambiguous database name refused on localhost.
    with pytest.raises(DatabaseEnvironmentError):
        validate_database_environment(
            "write",
            {"APP_ENV": "test", "DATABASE_URL": "postgresql://u:p@localhost:5432/postgres"},
        )


def test_local_test_targets_are_allowed():
    assert validate_database_environment(
        "migrate", {"APP_ENV": "test", "DATABASE_URL": LOCAL_URL}
    )["database"] == "testdb"
    assert validate_database_environment(
        "seed", {"APP_ENV": "development", "DATABASE_URL": LOCAL_DEV_URL}
    )["app_env"] == "development"


def test_production_requires_explicit_flag_for_migrate_seed_write_but_allows_read():
    env = {"APP_ENV": "production", "DATABASE_URL": PROD_URL}
    assert validate_database_environment("read", env)["app_env"] == "production"
    for op in ("write", "migrate", "seed", "initialize"):
        with pytest.raises(DatabaseEnvironmentError) as exc:
            validate_database_environment(op, env)
        assert "ALLOW_PRODUCTION_DATABASE_WRITES" in str(exc.value)
    allowed = {**env, "ALLOW_PRODUCTION_DATABASE_WRITES": "true"}
    for op in ("write", "migrate", "seed", "initialize"):
        assert validate_database_environment(op, allowed)["operation"] == op
    # Production refuses loopback and test/dev-like database names.
    with pytest.raises(DatabaseEnvironmentError):
        validate_database_environment(
            "migrate",
            {
                "APP_ENV": "production",
                "DATABASE_URL": LOCAL_URL,
                "ALLOW_PRODUCTION_DATABASE_WRITES": "true",
            },
        )
    with pytest.raises(DatabaseEnvironmentError):
        validate_database_environment(
            "migrate",
            {
                "APP_ENV": "production",
                "DATABASE_URL": "postgresql://u:p@db.prod.example.com:5432/qa_prod",
                "ALLOW_PRODUCTION_DATABASE_WRITES": "true",
            },
        )


def test_invalid_database_urls_fail_closed():
    for url in ("", "mysql://u:p@localhost/db", "postgresql://u:p@/testdb", "postgresql://u:p@localhost:5432/"):
        with pytest.raises(DatabaseEnvironmentError):
            validate_database_environment("write", {"APP_ENV": "test", "DATABASE_URL": url})


def test_init_database_blocks_missing_env_before_any_connection(monkeypatch):
    import db.connection as connection

    called = {"connect": False}

    async def fake_connect(*args, **kwargs):
        called["connect"] = True
        raise AssertionError("asyncpg.connect must not be called")

    monkeypatch.setattr(connection.asyncpg, "connect", fake_connect)
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("ALLOW_PRODUCTION_DATABASE_WRITES", raising=False)
    monkeypatch.setenv("DATABASE_URL", PROD_URL)

    with pytest.raises(DatabaseEnvironmentError):
        asyncio.run(connection.init_database())
    assert called["connect"] is False


def test_init_database_blocks_production_target_from_test_env_before_connect(monkeypatch):
    import db.connection as connection

    called = {"connect": False}

    async def fake_connect(*args, **kwargs):
        called["connect"] = True
        raise AssertionError("asyncpg.connect must not be called")

    monkeypatch.setattr(connection.asyncpg, "connect", fake_connect)
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("ALLOW_PRODUCTION_DATABASE_WRITES", raising=False)
    monkeypatch.setenv("DATABASE_URL", PROD_URL)
    monkeypatch.delenv("DEV_DATABASE_ALLOWED_HOSTS", raising=False)

    with pytest.raises(DatabaseEnvironmentError):
        asyncio.run(connection.init_database())
    assert called["connect"] is False


def test_get_db_context_blocks_unsafe_target_before_connect(monkeypatch):
    import db.connection as connection

    called = {"connect": False}

    async def fake_connect(*args, **kwargs):
        called["connect"] = True
        raise AssertionError("asyncpg.connect must not be called")

    monkeypatch.setattr(connection.asyncpg, "connect", fake_connect)
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@remote.example.com:5432/prod_main")
    monkeypatch.delenv("DEV_DATABASE_ALLOWED_HOSTS", raising=False)

    async def use_context():
        async with connection.get_db_context():
            pass

    with pytest.raises(DatabaseEnvironmentError):
        asyncio.run(use_context())
    assert called["connect"] is False


def test_validate_required_config_fails_closed_for_missing_or_prod_env(monkeypatch):
    import main as app_main

    monkeypatch.setattr(app_main, "SECRET_KEY", "x" * 64)
    monkeypatch.setattr(app_main, "ALGORITHM", "HS256")
    monkeypatch.setattr(app_main, "DATABASE_URL", PROD_URL)
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("ALLOW_PRODUCTION_DATABASE_WRITES", raising=False)
    monkeypatch.setenv("DATABASE_URL", PROD_URL)

    with pytest.raises(RuntimeError) as exc:
        app_main.validate_required_config()
    assert "APP_ENV" in str(exc.value)

    # Production startup requires explicit write confirmation.
    monkeypatch.setenv("APP_ENV", "production")
    with pytest.raises(RuntimeError) as exc2:
        app_main.validate_required_config()
    assert "ALLOW_PRODUCTION_DATABASE_WRITES" in str(exc2.value)

    # Explicit production config passes validation without any database call.
    monkeypatch.setenv("ALLOW_PRODUCTION_DATABASE_WRITES", "true")
    app_main.validate_required_config()


def test_seed_script_blocks_unsafe_target_before_connect(monkeypatch):
    import scripts.seed_phase2d_qa as seed_script

    called = {"connect": False}

    async def fake_connect(*args, **kwargs):
        called["connect"] = True
        raise AssertionError("asyncpg.connect must not be called")

    monkeypatch.setattr(seed_script.asyncpg, "connect", fake_connect)
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setenv("DATABASE_URL", PROD_URL)
    monkeypatch.delenv("DEV_DATABASE_ALLOWED_HOSTS", raising=False)

    with pytest.raises(DatabaseEnvironmentError):
        asyncio.run(seed_script.main())
    assert called["connect"] is False


def test_reconcile_report_and_dev_helpers_use_explicit_environment_guards():
    from pathlib import Path

    root = Path(__file__).resolve().parent
    scripts = {
        "backfill_contract_archives.py": 'assert_safe_database_environment("write")',
        "callback_numbers.py": 'assert_safe_database_environment("write")',
        "process_callback_overdue.py": 'assert_safe_database_environment("write")',
        "reconcile_callbacks.py": 'assert_safe_database_environment("write" if apply else "read")',
        "report_phase1_backfill.py": 'assert_safe_database_environment("read")',
        "report_phase2_backfill.py": 'assert_safe_database_environment("read")',
        "run_report.py": 'assert_safe_database_environment("write")',
        "seed_academy_sample.py": 'assert_safe_database_environment("write")',
        "seed_phase1_qa.py": 'assert_safe_database_environment("seed")',
        "seed_phase2_qa.py": 'assert_safe_database_environment("seed")',
        "seed_phase2d_qa.py": 'assert_safe_database_environment("seed")',
    }
    for filename, expected in scripts.items():
        text = (root / "scripts" / filename).read_text(encoding="utf-8")
        assert expected in text, f"{filename} missing environment guard"
    dev_ps1 = (root / "scripts" / "dev.ps1").read_text(encoding="utf-8")
    assert '$env:APP_ENV = "test"' in dev_ps1
    workflow = (root / ".github" / "workflows" / "reports.yml").read_text(encoding="utf-8")
    assert "APP_ENV: production" in workflow
    assert "ALLOW_PRODUCTION_DATABASE_WRITES" in workflow
    # Local .env.test (when present) must identify itself as test.
    env_test = root / ".env.test"
    if env_test.exists():
        assert "APP_ENV=test" in env_test.read_text(encoding="utf-8")
