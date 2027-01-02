"""
backend/test_phase5f_rehearsal_migrate.py

Targeted unit tests for the Phase 5F.1B.7 migration-only rehearsal runner.
These tests never connect to production or any database; they verify the
fail-closed target guard, isolated env-file handling, migration discovery and
error redaction.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.phase5f_rehearsal_migrate import (
    RehearsalGuardError,
    _sanitize_error,
    expected_migration_versions,
    load_rehearsal_env,
    validate_rehearsal_environment,
)


def _valid_env(dsn: str = "postgresql://rehearsal_admin:localpass@127.0.0.1:55432/prod_rehearsal_test") -> dict[str, str]:
    return {"APP_ENV": "test", "DATABASE_URL": dsn, "DB_SSL": "disable"}


def test_valid_loopback_rehearsal_target_is_accepted_without_credentials():
    metadata = validate_rehearsal_environment(_valid_env())
    assert metadata == {
        "app_env": "test",
        "host": "127.0.0.1",
        "port": 55432,
        "database": "prod_rehearsal_test",
    }
    assert "localpass" not in str(metadata)


def test_loopback_aliases_and_disposable_rehearsal_database_are_supported():
    assert validate_rehearsal_environment(
        _valid_env("postgresql://u:p@localhost:55432/prod_rehearsal_test")
    )["host"] == "localhost"
    assert validate_rehearsal_environment(
        _valid_env("postgresql://u:p@[::1]:55432/prod_rehearsal_test")
    )["host"] == "::1"
    assert validate_rehearsal_environment(
        _valid_env("postgresql://u:p@127.0.0.1:55432/synthetic_rehearsal_test")
    )["database"] == "synthetic_rehearsal_test"


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://u:supersecret@aws-0-us-east-1.pooler.supabase.com:5432/postgres",
        "postgresql://u:supersecret@db.example.com:55432/prod_rehearsal_test",
        "postgresql://u:supersecret@host.docker.internal:55432/prod_rehearsal_test",
        "postgresql://u:supersecret@10.0.0.5:55432/prod_rehearsal_test",
    ],
)
def test_non_loopback_hosts_are_rejected_without_leaking_password(dsn):
    with pytest.raises(RehearsalGuardError) as exc:
        validate_rehearsal_environment(_valid_env(dsn))
    assert "supersecret" not in str(exc.value)
    assert "loopback" in str(exc.value).lower()


@pytest.mark.parametrize(
    "database",
    ["testdb", "postgres", "prod_rehearsal", "rehearsal_test", "dba_dev"],
)
def test_non_rehearsal_database_names_are_rejected(database):
    with pytest.raises(RehearsalGuardError) as exc:
        validate_rehearsal_environment(
            _valid_env(f"postgresql://u:p@127.0.0.1:55432/{database}")
        )
    assert "_rehearsal_test" in str(exc.value)


def test_existing_development_port_is_rejected():
    with pytest.raises(RehearsalGuardError) as exc:
        validate_rehearsal_environment(
            _valid_env("postgresql://u:p@127.0.0.1:5432/prod_rehearsal_test")
        )
    assert "5432" in str(exc.value)


def test_missing_port_is_rejected():
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_environment(
            _valid_env("postgresql://u:p@127.0.0.1/prod_rehearsal_test")
        )


@pytest.mark.parametrize("app_env", ["production", "development", "", "staging"])
def test_non_test_app_env_is_rejected(app_env):
    env = _valid_env()
    env["APP_ENV"] = app_env
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_environment(env)


def test_production_write_flag_and_tls_requirement_are_rejected():
    env = _valid_env()
    env["ALLOW_PRODUCTION_DATABASE_WRITES"] = "true"
    with pytest.raises(RehearsalGuardError) as exc:
        validate_rehearsal_environment(env)
    assert "ALLOW_PRODUCTION_DATABASE_WRITES" in str(exc.value)
    for ssl_value in ("require", "verify-full", "prefer", ""):
        env = _valid_env()
        env["DB_SSL"] = ssl_value
        with pytest.raises(RehearsalGuardError):
            validate_rehearsal_environment(env)


def test_env_file_loader_only_reads_rehearsal_safe_keys(tmp_path: Path):
    env_file = tmp_path / ".env.rehearsal"
    env_file.write_text(
        "\n".join(
            [
                "APP_ENV=test",
                "DATABASE_URL='postgresql://u:p@127.0.0.1:55432/prod_rehearsal_test'",
                "DB_SSL=disable",
                "TWILIO_ACCOUNT_SID=should-not-load",
                "RESEND_API_KEY=should-not-load",
                "SECRET_KEY=should-not-load",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    values = load_rehearsal_env(env_file)
    assert values == {
        "APP_ENV": "test",
        "DATABASE_URL": "postgresql://u:p@127.0.0.1:55432/prod_rehearsal_test",
        "DB_SSL": "disable",
    }


@pytest.mark.parametrize("name", [".env", ".env.test", ".env.test.example"])
def test_env_loader_refuses_production_and_qa_env_files(tmp_path: Path, name: str):
    env_file = tmp_path / name
    env_file.write_text("APP_ENV=test\n", encoding="utf-8")
    with pytest.raises(RehearsalGuardError) as exc:
        load_rehearsal_env(env_file)
    assert "separate" in str(exc.value)


def test_missing_env_file_is_refused(tmp_path: Path):
    with pytest.raises(RehearsalGuardError):
        load_rehearsal_env(tmp_path / ".env.rehearsal")


def test_expected_migration_versions_discover_repository_head():
    versions = expected_migration_versions()
    assert 123 in versions
    assert min(versions) >= 1


def test_error_redaction_removes_connection_credentials():
    sanitized = _sanitize_error(
        RuntimeError("could not connect: postgresql://user:topsecret@127.0.0.1:55432/prod_rehearsal_test")
    )
    assert "topsecret" not in sanitized["message"]
    assert "***@127.0.0.1" in sanitized["message"]
    assert sanitized["type"] == "RuntimeError"
