"""
backend/test_phase5f_rehearsal_migrate.py

Targeted unit tests for the Phase 5F.1B.7 migration-only rehearsal runner and
preservation helpers (safety correction). These tests never connect to
production or any database; they verify fail-closed target guards, env-file and
output-path restrictions, Docker identity validation, safe error summaries,
aggregate preservation comparisons, and audit-failure redaction.
"""

from __future__ import annotations

import json
import subprocess
import types
from pathlib import Path

import pytest

from scripts.phase5f_rehearsal_migrate import (
    BACKEND_DIR,
    DOCKER_DB_CONTAINER,
    DOCKER_EDGE_NETWORK,
    DOCKER_NETWORK,
    DOCKER_PROXY_CONTAINER,
    DOCKER_VOLUME,
    RehearsalGuardError,
    _run_reconciliation_audit,
    _sanitize_error,
    expected_migration_versions,
    parse_args,
    resolve_storage_attestation,
    load_rehearsal_env,
    sanitize_postgres_diagnostic,
    validate_local_docker_endpoint,
    validate_output_directory,
    validate_rehearsal_environment,
    validate_rehearsal_runtime_identity,
)
from scripts.phase5f_rehearsal_preservation import (
    compare_migration_preservation,
    compare_restore_aggregates,
    parse_source_aggregates,
)


def _valid_env(
    dsn: str = "postgresql://rehearsal_admin:localpass@127.0.0.1:55432/prod_rehearsal_test",
) -> dict[str, str]:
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


@pytest.mark.parametrize(
    "name",
    [".env", ".env.test", ".env.test.example", ".env.production", "config.env"],
)
def test_env_loader_refuses_production_qa_and_unrelated_env_files(tmp_path: Path, name: str):
    env_file = tmp_path / name
    env_file.write_text("APP_ENV=test\n", encoding="utf-8")
    with pytest.raises(RehearsalGuardError) as exc:
        load_rehearsal_env(env_file)
    assert "separate" in str(exc.value) or ".env.rehearsal" in str(exc.value)


def test_env_loader_allows_suffixed_rehearsal_file(tmp_path: Path):
    env_file = tmp_path / ".env.rehearsal.synthetic"
    env_file.write_text(
        "APP_ENV=test\nDATABASE_URL=postgresql://u:p@127.0.0.1:55432/synthetic_rehearsal_test\nDB_SSL=disable\n",
        encoding="utf-8",
    )
    assert load_rehearsal_env(env_file)["APP_ENV"] == "test"


def test_missing_env_file_is_refused(tmp_path: Path):
    with pytest.raises(RehearsalGuardError):
        load_rehearsal_env(tmp_path / ".env.rehearsal")


def test_expected_migration_versions_discover_repository_head():
    versions = expected_migration_versions()
    assert 123 in versions
    assert min(versions) >= 1


def test_error_sanitization_omits_raw_messages_credentials_and_row_values():
    generic = _sanitize_error(
        RuntimeError(
            "INSERT failed: Key (email)=(alice@example.com), phone=(555-0100), "
            "postgresql://user:topsecret@127.0.0.1:55432/prod_rehearsal_test"
        )
    )
    assert generic == {
        "type": "RuntimeError",
        "category": "operation_error",
        "reason": "operation_failed",
    }
    assert "alice" not in json.dumps(generic)
    assert "topsecret" not in json.dumps(generic)

    guard = _sanitize_error(
        RehearsalGuardError(
            "refused postgresql://user:topsecret@127.0.0.1:55432/prod_rehearsal_test"
        )
    )
    assert "topsecret" not in json.dumps(guard)
    assert "***@127.0.0.1" in guard["message"]


def test_postgres_diagnostic_keeps_only_sqlstate_and_safe_identifiers():
    safe = sanitize_postgres_diagnostic(
        exception_type="UniqueViolationError",
        sqlstate="23505",
        schema_name="public",
        table_name="leads",
        column_name="email",
        constraint_name="leads_email_key",
    )
    assert safe == {
        "type": "UniqueViolationError",
        "category": "postgres_error",
        "sqlstate": "23505",
        "reason": "integrity_constraint_violation",
        "schema_name": "public",
        "table_name": "leads",
        "column_name": "email",
        "constraint_name": "leads_email_key",
    }
    # Unsafe identifier-like values are omitted entirely.
    sanitized = sanitize_postgres_diagnostic(
        exception_type="PostgresError",
        sqlstate="22P02",
        table_name="alice@example.com",
        constraint_name="555-0100",
    )
    assert "table_name" not in sanitized
    assert "constraint_name" not in sanitized
    assert "alice" not in json.dumps(sanitized)


def test_storage_attestation_requires_exactly_one_mutually_exclusive_option():
    with pytest.raises(RehearsalGuardError):
        resolve_storage_attestation(
            production_copy=True,
            confirm_encrypted_storage=False,
            confirm_unencrypted_storage_exception=False,
        )
    with pytest.raises(RehearsalGuardError):
        resolve_storage_attestation(
            production_copy=True,
            confirm_encrypted_storage=True,
            confirm_unencrypted_storage_exception=True,
        )
    with pytest.raises(RehearsalGuardError):
        resolve_storage_attestation(
            production_copy=False,
            confirm_encrypted_storage=True,
            confirm_unencrypted_storage_exception=True,
        )

    encrypted = resolve_storage_attestation(
        production_copy=True,
        confirm_encrypted_storage=True,
        confirm_unencrypted_storage_exception=False,
    )
    assert encrypted == {
        "storage_encryption_confirmed_by_operator": True,
        "unencrypted_storage_exception_acknowledged_by_operator": False,
        "storage_encryption_status": "encrypted_confirmed",
    }
    exception = resolve_storage_attestation(
        production_copy=True,
        confirm_encrypted_storage=False,
        confirm_unencrypted_storage_exception=True,
    )
    assert exception == {
        "storage_encryption_confirmed_by_operator": False,
        "unencrypted_storage_exception_acknowledged_by_operator": True,
        "storage_encryption_status": "temporary_unencrypted_exception_approved",
    }
    synthetic = resolve_storage_attestation(
        production_copy=False,
        confirm_encrypted_storage=False,
        confirm_unencrypted_storage_exception=False,
    )
    assert synthetic["storage_encryption_status"] == "not_attested_non_production_copy"


def test_cli_storage_acknowledgement_flags_are_mutually_exclusive():
    with pytest.raises(SystemExit):
        parse_args(
            [
                "--output-dir",
                "unused_output_never_created",
                "--confirm-encrypted-storage",
                "--confirm-unencrypted-storage-exception",
            ]
        )
    parsed = parse_args(
        [
            "--output-dir",
            "unused_output_never_created",
            "--confirm-unencrypted-storage-exception",
        ]
    )
    assert parsed.confirm_unencrypted_storage_exception is True
    assert parsed.confirm_encrypted_storage is False


def test_output_directory_rejects_repo_workspace_cloud_and_accepts_external(tmp_path: Path):
    with pytest.raises(RehearsalGuardError):
        validate_output_directory(
            BACKEND_DIR / "outputs" / "phase5f_test_never_created",
            production_copy=False,
        )
    with pytest.raises(RehearsalGuardError):
        validate_output_directory(
            BACKEND_DIR.parent / "outputs" / "phase5f_test_never_created",
            production_copy=True,
        )
    with pytest.raises(RehearsalGuardError):
        validate_output_directory(
            tmp_path / "OneDrive" / "phase5f_output",
            production_copy=False,
        )
    accepted = validate_output_directory(
        tmp_path / "rehearsal_output", production_copy=False
    )
    assert accepted.is_dir()
    assert accepted == (tmp_path / "rehearsal_output").resolve()


def test_docker_endpoint_must_be_local():
    assert validate_local_docker_endpoint(
        "npipe:////./pipe/dockerDesktopLinuxEngine"
    ).startswith("npipe://")
    assert validate_local_docker_endpoint("unix:///var/run/docker.sock").endswith(
        "/docker.sock"
    )
    for endpoint in ("tcp://10.0.0.5:2376", "ssh://ops@example.com", ""):
        with pytest.raises(RehearsalGuardError):
            validate_local_docker_endpoint(endpoint)


def _valid_identity_payloads():
    db_info = {
        "State": {"Running": True},
        "Config": {
            "Labels": {
                "phase5f.rehearsal": "true",
                "phase5f.rehearsal.role": "database",
            }
        },
        "NetworkSettings": {"Networks": {DOCKER_NETWORK: {}}},
        "Mounts": [
            {
                "Type": "volume",
                "Name": DOCKER_VOLUME,
                "Destination": "/var/lib/postgresql",
            }
        ],
    }
    proxy_info = {
        "State": {"Running": True},
        "Config": {
            "Labels": {
                "phase5f.rehearsal": "true",
                "phase5f.rehearsal.role": "proxy",
                "phase5f.rehearsal.port": "55432",
            }
        },
        "NetworkSettings": {
            "Networks": {DOCKER_EDGE_NETWORK: {}, DOCKER_NETWORK: {}}
        },
        "HostConfig": {
            "PortBindings": {
                "5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "55432"}]
            }
        },
    }
    network_info = {"Internal": True}
    return db_info, proxy_info, network_info


def test_rehearsal_runtime_identity_accepts_only_expected_local_environment():
    db_info, proxy_info, network_info = _valid_identity_payloads()
    metadata = validate_rehearsal_runtime_identity(
        db_info=db_info,
        proxy_info=proxy_info,
        network_info=network_info,
        target_port=55432,
    )
    assert metadata["database_container"] == DOCKER_DB_CONTAINER
    assert metadata["proxy_container"] == DOCKER_PROXY_CONTAINER
    assert metadata["target_port_loopback_only"] is True

    bad_db = json.loads(json.dumps(db_info))
    bad_db["NetworkSettings"]["Networks"][DOCKER_EDGE_NETWORK] = {}
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_runtime_identity(
            db_info=bad_db,
            proxy_info=proxy_info,
            network_info=network_info,
            target_port=55432,
        )

    bad_volume = json.loads(json.dumps(db_info))
    bad_volume["Mounts"][0]["Name"] = "unexpected_volume"
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_runtime_identity(
            db_info=bad_volume,
            proxy_info=proxy_info,
            network_info=network_info,
            target_port=55432,
        )

    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_runtime_identity(
            db_info=db_info,
            proxy_info=proxy_info,
            network_info={"Internal": False},
            target_port=55432,
        )

    bad_proxy = json.loads(json.dumps(proxy_info))
    bad_proxy["HostConfig"]["PortBindings"]["5432/tcp"][0]["HostIp"] = "0.0.0.0"
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_runtime_identity(
            db_info=db_info,
            proxy_info=bad_proxy,
            network_info=network_info,
            target_port=55432,
        )

    bad_label = json.loads(json.dumps(db_info))
    bad_label["Config"]["Labels"]["phase5f.rehearsal.role"] = "proxy"
    with pytest.raises(RehearsalGuardError):
        validate_rehearsal_runtime_identity(
            db_info=bad_label,
            proxy_info=proxy_info,
            network_info=network_info,
            target_port=55432,
        )


def test_audit_failure_never_exposes_subprocess_stderr(tmp_path: Path, monkeypatch):
    secret_stderr = (
        "ERROR: duplicate key value violates unique constraint "
        '"leads_email_key" DETAIL: Key (email)=(alice@example.com) already exists. '
        "postgresql://user:topsecret@127.0.0.1:55432/prod_rehearsal_test"
    )

    def _fake_run(*args, **kwargs):
        return types.SimpleNamespace(returncode=1, stdout="", stderr=secret_stderr)

    monkeypatch.setattr(subprocess, "run", _fake_run)
    values = _valid_env()
    empty = tmp_path / ".env.rehearsal.empty"
    empty.write_text("", encoding="utf-8")
    audit = _run_reconciliation_audit(values, empty, tmp_path)
    serialized = json.dumps(audit)
    assert audit["exit_code"] == 1
    assert audit["raw_output_suppressed"] is True
    assert audit["failure_reason"] == "audit_subprocess_nonzero_exit"
    assert "alice@example.com" not in serialized
    assert "topsecret" not in serialized
    assert "stderr_tail" not in audit


def test_parse_source_aggregates_accepts_only_safe_material_counts(tmp_path: Path):
    good = tmp_path / "before.txt"
    good.write_text("META|server_version|18.6\nleads|42\nevents|7\n", encoding="utf-8")
    assert parse_source_aggregates(good) == {"leads": 42, "events": 7}

    malformed = tmp_path / "malformed.txt"
    malformed.write_text("leads|notanumber\n", encoding="utf-8")
    with pytest.raises(ValueError):
        parse_source_aggregates(malformed)

    unknown = tmp_path / "unknown.txt"
    unknown.write_text("secret_table|1\n", encoding="utf-8")
    with pytest.raises(ValueError):
        parse_source_aggregates(unknown)


def test_restore_aggregate_comparison_handles_stable_concurrent_and_mismatch():
    before = {"leads": 100, "events": 50, "deals": 10, "agents": 5}
    after = {"leads": 100, "events": 53, "deals": 9, "agents": 5}
    restored = {"leads": 100, "events": 51, "deals": 10, "agents": 5}
    result = compare_restore_aggregates(before, after, restored)
    assert result["status"] == "verified_with_concurrent_source_activity"
    assert set(result["preserved_tables"]) == {"leads", "agents"}
    concurrent_tables = {item["table"] for item in result["concurrent_source_activity"]}
    assert concurrent_tables == {"events", "deals"}
    assert result["mismatches"] == []

    mismatch = compare_restore_aggregates(
        before, after, {"leads": 99, "events": 51, "deals": 9, "agents": 5}
    )
    assert mismatch["status"] == "failed"
    assert any(item["table"] == "leads" for item in mismatch["mismatches"])

    missing = compare_restore_aggregates(before, after, {"agents": 5})
    assert missing["status"] == "failed"
    assert any(item["reason"] == "missing_in_restored" for item in missing["mismatches"])


def test_migration_preservation_explains_expected_changes_and_fails_unexpected():
    before = {"leads": 10, "events": 20, "campaign_lists": 5, "call_logs": 30}
    after = {"leads": 10, "events": 18, "campaign_lists": 7, "call_logs": 30}
    migration_sql = {
        55: "DELETE FROM events a USING events b WHERE a.id > b.id;",
        33: "INSERT INTO campaign_lists (id, name) VALUES ('x', 'y');",
    }
    result = compare_migration_preservation(
        before,
        after,
        [33, 55],
        migration_sql,
        system_lists_before=4,
        system_lists_after=5,
    )
    assert result["status"] == "verified_with_expected_changes"
    assert result["unchanged_tables"] == ["call_logs", "leads"]
    changed = {item["table"]: item for item in result["expected_changed_tables"]}
    assert changed["events"]["matching_migration_versions"] == [55]
    assert changed["campaign_lists"]["matching_migration_versions"] == [33]

    unexpected = compare_migration_preservation(
        before,
        {**after, "leads": 9},
        [33, 55],
        migration_sql,
        system_lists_before=5,
        system_lists_after=5,
    )
    assert unexpected["status"] == "failed"
    assert unexpected["unexpected_changes"][0]["table"] == "leads"
    assert unexpected["unexpected_changes"][0]["classification"] == "unexpected_change"

    seeded = compare_migration_preservation(
        {"campaign_lists": 5},
        {"campaign_lists": 6},
        [],
        {},
        system_lists_before=4,
        system_lists_after=5,
    )
    assert seeded["status"] == "verified_with_expected_changes"
    assert seeded["expected_changed_tables"][0]["explanations"] == [
        "canonical_system_list_seed"
    ]
