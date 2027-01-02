"""
backend/scripts/phase5f_rehearsal_migrate.py

Migration-only rehearsal runner for an isolated restored production copy
(Phase 5F.1B.7 safety correction). It reuses the canonical repository migration
implementation (`db.connection.init_database`) without starting the FastAPI
application, seeding QA/demo data, running SMS backfills, or starting workers.

Safety contract:
- Only loopback PostgreSQL hosts, a non-development port, an explicit
  `*_rehearsal_test` database name, `APP_ENV=test`, and `DB_SSL=disable` are
  accepted. Production hosts/credentials are refused before any connection.
- The environment file must be a `.env.rehearsal[.suffix]` file separate from
  `.env`/.env.test; plain `.env` is never loaded.
- Local Docker context, rehearsal container identity, internal network, volume,
  proxy loopback port, and target database are verified before migration.
- Output paths must be explicit, outside Git/workspace and cloud-sync roots,
  and are created with restricted permissions. Production-copy runs require an
  explicit operator attestation that the Docker Desktop/WSL backing storage is
  encrypted.
- Errors are reduced to safe structured diagnostics (exception type/category,
  PostgreSQL SQLSTATE and schema identifiers only) without raw database
  messages, row values, SQL parameters, credentials, or subprocess stderr.
- Reports include aggregate counts/identities only; individual customer rows
  are never emitted. Material table row counts are captured before/after
  migration to verify preservation while accounting for known migration data
  statements and canonical system-list seeding.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))
DEFAULT_ENV_FILE = BACKEND_DIR / ".env.rehearsal"
AUDIT_SCRIPT = BACKEND_DIR / "scripts" / "phase5f_reconciliation_audit.py"
REQUIRED_FINAL_HEAD = 123
REPORT_FILENAME = "migration_rehearsal_report.json"
PRODUCTION_COPY_DATABASE = "prod_rehearsal_test"

DOCKER_DB_CONTAINER = "dba_prod_rehearsal_test"
DOCKER_PROXY_CONTAINER = "dba_prod_rehearsal_test_proxy"
DOCKER_NETWORK = "dba_prod_rehearsal_test_net"
DOCKER_EDGE_NETWORK = "dba_prod_rehearsal_test_edge_net"
DOCKER_VOLUME = "dba_prod_rehearsal_test_pgdata"

REHEARSAL_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
REHEARSAL_DB_NAME_RE = re.compile(r"^[a-z0-9_]+_rehearsal_test$")
REHEARSAL_ENV_NAME_RE = re.compile(r"^\.env\.rehearsal(?:\.[a-z0-9_-]+)?$", re.IGNORECASE)
ALLOWED_ENV_KEYS = ("APP_ENV", "DATABASE_URL", "DB_SSL")
SSL_DISABLED_VALUES = frozenset({"disable", "false", "0", "off"})
TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})
SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,63}$")
SQLSTATE_RE = re.compile(r"^[0-9A-Z]{5}$")
CLOUD_SYNC_PATH_MARKERS = ("onedrive", "dropbox", "google drive", "googledrive", "iclouddrive")
CLOUD_SYNC_ENV_ROOTS = ("OneDrive", "OneDriveConsumer", "OneDriveCommercial")
SCRUBBED_ENV_PREFIXES = (
    "TWILIO_",
    "RESEND_",
    "NEXT_PRIVATE_RESEND_",
    "DOCUMENSO_",
    "R2_",
    "FACEBOOK_",
    "META_",
)
SUBPROCESS_ENV_ALLOWLIST = (
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "PYTHONIOENCODING",
    "PYTHONUTF8",
)


class RehearsalGuardError(RuntimeError):
    """Raised when a rehearsal target or environment file is not safe."""


def _truthy(value: Any) -> bool:
    return str(value or "").strip().lower() in TRUTHY_VALUES


def _redact_credentials(text: str) -> str:
    return re.sub(
        r"(?i)(postgres(?:ql)?://)([^/@\s]+)@",
        r"\1***@",
        str(text),
    )


def _sqlstate_reason(sqlstate: str | None) -> str:
    code = str(sqlstate or "").strip().upper()
    if not SQLSTATE_RE.match(code):
        return "database_error"
    if code.startswith("23"):
        return "integrity_constraint_violation"
    if code.startswith("22"):
        return "data_exception"
    if code.startswith("42"):
        return "schema_or_access_error"
    if code.startswith("40"):
        return "transaction_rollback"
    if code.startswith("53"):
        return "insufficient_resources"
    if code.startswith("57"):
        return "operator_intervention_or_shutdown"
    if code.startswith("58"):
        return "system_error"
    if code.startswith("08"):
        return "connection_exception"
    return "database_error"


def sanitize_postgres_diagnostic(
    *,
    exception_type: str,
    sqlstate: str | None = None,
    schema_name: str | None = None,
    table_name: str | None = None,
    column_name: str | None = None,
    constraint_name: str | None = None,
) -> dict[str, Any]:
    """Return only safe schema metadata and a generic reason for DB errors."""
    safe_type = exception_type if SAFE_IDENT_RE.match(exception_type) else "PostgresError"
    code = str(sqlstate or "").strip().upper()
    safe: dict[str, Any] = {
        "type": safe_type,
        "category": "postgres_error",
        "sqlstate": code if SQLSTATE_RE.match(code) else "unknown",
        "reason": _sqlstate_reason(code),
    }
    for field, value in (
        ("schema_name", schema_name),
        ("table_name", table_name),
        ("column_name", column_name),
        ("constraint_name", constraint_name),
    ):
        text = str(value or "").strip()
        if text and SAFE_IDENT_RE.match(text):
            safe[field] = text
    return safe


def _sanitize_error(exc: BaseException) -> dict[str, Any]:
    """Reduce any failure to safe diagnostic fields without raw content."""
    if isinstance(exc, RehearsalGuardError):
        return {
            "type": "RehearsalGuardError",
            "category": "rehearsal_guard",
            "message": _redact_credentials(str(exc))[:500],
        }
    if isinstance(exc, asyncpg.PostgresConnectionError):
        safe_type = type(exc).__name__
        return {
            "type": safe_type if SAFE_IDENT_RE.match(safe_type) else "PostgresConnectionError",
            "category": "postgres_connection_error",
            "reason": "database_connection_failed",
        }
    if isinstance(exc, asyncpg.PostgresError):
        return sanitize_postgres_diagnostic(
            exception_type=type(exc).__name__,
            sqlstate=getattr(exc, "sqlstate", None),
            schema_name=getattr(exc, "schema_name", None),
            table_name=getattr(exc, "table_name", None),
            column_name=getattr(exc, "column_name", None),
            constraint_name=getattr(exc, "constraint_name", None),
        )
    if isinstance(exc, (OSError, TimeoutError)):
        safe_type = type(exc).__name__
        return {
            "type": safe_type if SAFE_IDENT_RE.match(safe_type) else "OSError",
            "category": "io_error",
            "reason": "filesystem_or_network_operation_failed",
        }
    safe_type = type(exc).__name__
    return {
        "type": safe_type if SAFE_IDENT_RE.match(safe_type) else "Exception",
        "category": "operation_error",
        "reason": "operation_failed",
    }


def load_rehearsal_env(path: Path) -> dict[str, str]:
    """Read only rehearsal-safe keys from an isolated rehearsal env file."""
    resolved = path.expanduser().resolve()
    if not REHEARSAL_ENV_NAME_RE.match(resolved.name):
        raise RehearsalGuardError(
            "Rehearsal env file must be named .env.rehearsal (or "
            ".env.rehearsal.<suffix>) and separate from production .env and "
            "QA .env.test; refusing unrelated configuration files."
        )
    if not resolved.is_file():
        raise RehearsalGuardError(
            f"Rehearsal env file not found: {resolved} (expected backend/.env.rehearsal)."
        )
    values: dict[str, str] = {}
    for raw in resolved.read_text(encoding="utf-8", errors="strict").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key in ALLOWED_ENV_KEYS:
            values[key] = value
    return values


def validate_rehearsal_environment(env: Mapping[str, Any]) -> dict[str, Any]:
    """Fail closed unless the target is an isolated loopback rehearsal DB."""
    app_env = str(env.get("APP_ENV") or "").strip().lower()
    if app_env != "test":
        raise RehearsalGuardError(
            "Rehearsal migrations require APP_ENV=test in the rehearsal env file."
        )
    if _truthy(env.get("ALLOW_PRODUCTION_DATABASE_WRITES")):
        raise RehearsalGuardError(
            "Refusing rehearsal migration while ALLOW_PRODUCTION_DATABASE_WRITES is set."
        )
    db_ssl = str(env.get("DB_SSL") or "").strip().lower()
    if db_ssl not in SSL_DISABLED_VALUES:
        raise RehearsalGuardError(
            "Rehearsal env file must set DB_SSL=disable for the local container."
        )
    dsn = str(env.get("DATABASE_URL") or "").strip()
    if not dsn:
        raise RehearsalGuardError("Rehearsal DATABASE_URL is not set.")
    try:
        parsed = urlsplit(dsn)
        port = parsed.port
    except ValueError as exc:
        raise RehearsalGuardError("Rehearsal DATABASE_URL is not a valid URL.") from exc
    if parsed.scheme not in ("postgres", "postgresql"):
        raise RehearsalGuardError(
            "Rehearsal DATABASE_URL must use the postgres:// or postgresql:// scheme."
        )
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if host not in REHEARSAL_LOOPBACK_HOSTS:
        raise RehearsalGuardError(
            "Rehearsal migrations refuse non-loopback database hosts; use the local "
            "isolated rehearsal container on 127.0.0.1."
        )
    if port is None:
        raise RehearsalGuardError(
            "Rehearsal DATABASE_URL must include the explicit loopback container port "
            "(for example 55432)."
        )
    if port == 5432:
        raise RehearsalGuardError(
            "Rehearsal migrations refuse port 5432 so the existing development/test "
            "PostgreSQL on that port is never touched; use the rehearsal container port."
        )
    if not (1024 <= port <= 65535):
        raise RehearsalGuardError("Rehearsal database port is out of range.")
    database = (parsed.path or "").lstrip("/").strip().lower()
    if not REHEARSAL_DB_NAME_RE.match(database):
        raise RehearsalGuardError(
            "Rehearsal database name must end with '_rehearsal_test' "
            "(standard target: prod_rehearsal_test)."
        )
    return {
        "app_env": "test",
        "host": host,
        "port": port,
        "database": database,
    }


def resolve_storage_attestation(
    *,
    production_copy: bool,
    confirm_encrypted_storage: bool,
    confirm_unencrypted_storage_exception: bool,
) -> dict[str, Any]:
    """Require exactly one mutually exclusive storage attestation for prod copy."""
    if confirm_encrypted_storage and confirm_unencrypted_storage_exception:
        raise RehearsalGuardError(
            "Storage attestation options are mutually exclusive: choose either "
            "--confirm-encrypted-storage or --confirm-unencrypted-storage-exception, "
            "not both."
        )
    if production_copy and not (
        confirm_encrypted_storage or confirm_unencrypted_storage_exception
    ):
        raise RehearsalGuardError(
            "Production-copy rehearsal requires exactly one storage acknowledgement: "
            "--confirm-encrypted-storage after verifying the Docker Desktop/WSL VHDX "
            "backing drive is encrypted, or --confirm-unencrypted-storage-exception "
            "for the approved temporary unencrypted local-storage exception. The "
            "output path must remain external/restricted; see "
            "docs/PHASE5F_BACKUP_AND_REHEARSAL.md."
        )
    if confirm_encrypted_storage:
        status = "encrypted_confirmed"
    elif confirm_unencrypted_storage_exception:
        status = "temporary_unencrypted_exception_approved"
    else:
        status = "not_attested_non_production_copy"
    return {
        "storage_encryption_confirmed_by_operator": bool(confirm_encrypted_storage),
        "unencrypted_storage_exception_acknowledged_by_operator": bool(
            confirm_unencrypted_storage_exception
        ),
        "storage_encryption_status": status,
    }


def _path_inside(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_output_directory(path: Path, *, production_copy: bool) -> Path:
    """Require an explicit external, non-synced, restricted output directory."""
    resolved = path.expanduser().resolve()
    if resolved.exists() and not resolved.is_dir():
        raise RehearsalGuardError("Output path exists and is not a directory.")
    if _path_inside(resolved, BACKEND_DIR):
        raise RehearsalGuardError(
            "Refusing output inside the backend repository; choose an explicit "
            "external restricted path outside Git and cloud-synced folders."
        )
    if production_copy and _path_inside(resolved, BACKEND_DIR.parent):
        raise RehearsalGuardError(
            "Production-copy outputs must be outside the workspace entirely; choose "
            "an explicit external restricted path on an encrypted local volume."
        )
    for ancestor in (resolved, *resolved.parents):
        if (ancestor / ".git").exists():
            raise RehearsalGuardError(
                "Refusing output inside a Git repository; choose an explicit "
                "external path outside version control."
            )
    lowered_parts = [part.lower() for part in resolved.parts]
    if any(
        marker in part
        for part in lowered_parts
        for marker in CLOUD_SYNC_PATH_MARKERS
    ):
        raise RehearsalGuardError(
            "Refusing output inside a cloud-synchronized folder; choose an explicit "
            "external local encrypted path."
        )
    for env_name in CLOUD_SYNC_ENV_ROOTS:
        root = os.environ.get(env_name)
        if not root:
            continue
        try:
            root_path = Path(root).expanduser().resolve()
        except OSError:
            continue
        if _path_inside(resolved, root_path):
            raise RehearsalGuardError(
                "Refusing output inside a cloud-synchronized folder; choose an "
                "explicit external local encrypted path."
            )
    try:
        resolved.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise RehearsalGuardError("Could not create output directory.") from exc
    if os.name == "nt":
        username = os.environ.get("USERNAME", "").strip()
        if not username:
            raise RehearsalGuardError(
                "Cannot determine Windows user for output directory ACL restriction."
            )
        result = subprocess.run(
            [
                "icacls",
                str(resolved),
                "/inheritance:r",
                "/grant:r",
                f"{username}:(OI)(CI)F",
                "SYSTEM:(OI)(CI)F",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise RehearsalGuardError(
                "Failed to restrict NTFS permissions on output directory."
            )
    else:
        try:
            resolved.chmod(0o700)
        except OSError as exc:
            raise RehearsalGuardError(
                "Failed to restrict permissions on output directory."
            ) from exc
    return resolved


def validate_local_docker_endpoint(endpoint: str) -> str:
    normalized = str(endpoint or "").strip().lower()
    if normalized.startswith("npipe://") or normalized == "unix:///var/run/docker.sock":
        return normalized
    raise RehearsalGuardError(
        "Docker context is not a local Docker Desktop/Linux socket; refusing to "
        "verify or modify a remote/unknown Docker host."
    )


def validate_rehearsal_runtime_identity(
    *,
    db_info: Mapping[str, Any],
    proxy_info: Mapping[str, Any],
    network_info: Mapping[str, Any],
    target_port: int,
) -> dict[str, Any]:
    """Validate parsed Docker inspect objects without raw Docker output."""
    def _labels(info: Mapping[str, Any]) -> Mapping[str, str]:
        config = info.get("Config") or {}
        labels = config.get("Labels") or {}
        return labels if isinstance(labels, Mapping) else {}

    def _running(info: Mapping[str, Any]) -> bool:
        state = info.get("State") or {}
        return isinstance(state, Mapping) and bool(state.get("Running"))

    if not _running(db_info):
        raise RehearsalGuardError("Rehearsal database container is not running.")
    db_labels = _labels(db_info)
    if db_labels.get("phase5f.rehearsal") != "true" or db_labels.get("phase5f.rehearsal.role") != "database":
        raise RehearsalGuardError(
            "Rehearsal database container identity labels do not match."
        )
    db_networks = ((db_info.get("NetworkSettings") or {}).get("Networks") or {})
    if set(db_networks.keys()) != {DOCKER_NETWORK}:
        raise RehearsalGuardError(
            "Rehearsal database container must be attached only to the internal "
            "rehearsal network."
        )
    mounts = db_info.get("Mounts") or []
    volume_ok = any(
        isinstance(mount, Mapping)
        and mount.get("Type") == "volume"
        and mount.get("Name") == DOCKER_VOLUME
        and mount.get("Destination") == "/var/lib/postgresql"
        for mount in mounts
    )
    if not volume_ok:
        raise RehearsalGuardError(
            "Rehearsal database container is not using the expected dedicated volume."
        )
    if network_info.get("Internal") is not True:
        raise RehearsalGuardError(
            "Rehearsal database network must be internal-only."
        )

    if not _running(proxy_info):
        raise RehearsalGuardError("Rehearsal loopback proxy is not running.")
    proxy_labels = _labels(proxy_info)
    if proxy_labels.get("phase5f.rehearsal") != "true" or proxy_labels.get("phase5f.rehearsal.role") != "proxy":
        raise RehearsalGuardError("Rehearsal proxy container identity labels do not match.")
    if proxy_labels.get("phase5f.rehearsal.port") != str(int(target_port)):
        raise RehearsalGuardError("Rehearsal proxy port label does not match target port.")
    proxy_networks = ((proxy_info.get("NetworkSettings") or {}).get("Networks") or {})
    if not {DOCKER_NETWORK, DOCKER_EDGE_NETWORK}.issubset(set(proxy_networks.keys())):
        raise RehearsalGuardError(
            "Rehearsal proxy must be attached to the edge and internal rehearsal networks."
        )
    port_bindings = ((proxy_info.get("HostConfig") or {}).get("PortBindings") or {})
    bindings = port_bindings.get("5432/tcp") or []
    loopback_only = bool(bindings) and all(
        isinstance(binding, Mapping)
        and binding.get("HostIp") == "127.0.0.1"
        and str(binding.get("HostPort")) == str(int(target_port))
        for binding in bindings
    )
    if not loopback_only:
        raise RehearsalGuardError(
            "Rehearsal proxy must publish only 127.0.0.1 on the expected port."
        )
    return {
        "docker_context": "",
        "database_container": DOCKER_DB_CONTAINER,
        "proxy_container": DOCKER_PROXY_CONTAINER,
        "network": DOCKER_NETWORK,
        "volume": DOCKER_VOLUME,
        "target_port_loopback_only": True,
    }


def verify_local_rehearsal_infrastructure(target: Mapping[str, Any]) -> dict[str, Any]:
    """Verify local Docker context/container/network/volume/proxy identity."""
    def _docker(args: list[str]) -> str:
        try:
            result = subprocess.run(
                ["docker", *args],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
        except OSError as exc:
            raise RehearsalGuardError(
                "Docker CLI is unavailable for local rehearsal verification."
            ) from exc
        if result.returncode != 0:
            raise RehearsalGuardError(
                f"Local Docker verification command failed (exit {result.returncode})."
            )
        return result.stdout

    docker_host = os.environ.get("DOCKER_HOST", "").strip()
    if docker_host:
        validate_local_docker_endpoint(docker_host)
    context_name = _docker(["context", "show"]).strip()
    endpoint = _docker(
        ["context", "inspect", "--format", "{{.Endpoints.docker.Host}}"]
    ).strip()
    validate_local_docker_endpoint(endpoint)
    try:
        db_payload = json.loads(_docker(["inspect", DOCKER_DB_CONTAINER]))
        proxy_payload = json.loads(_docker(["inspect", DOCKER_PROXY_CONTAINER]))
        network_payload = json.loads(_docker(["network", "inspect", DOCKER_NETWORK]))
        if not (
            isinstance(db_payload, list)
            and db_payload
            and isinstance(proxy_payload, list)
            and proxy_payload
            and isinstance(network_payload, list)
            and network_payload
        ):
            raise ValueError("unexpected inspect payload")
        metadata = validate_rehearsal_runtime_identity(
            db_info=db_payload[0],
            proxy_info=proxy_payload[0],
            network_info=network_payload[0],
            target_port=int(target["port"]),
        )
    except RehearsalGuardError:
        raise
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise RehearsalGuardError(
            "Local rehearsal infrastructure identity could not be verified."
        ) from exc
    metadata["docker_context"] = context_name if SAFE_IDENT_RE.match(context_name) else "local"
    return metadata


def expected_migration_versions(migrations_dir: Path | None = None) -> set[int]:
    """Discover canonical migration versions from the repository modules."""
    directory = migrations_dir or (BACKEND_DIR / "db" / "migrations")
    versions: set[int] = set()
    for path in sorted(directory.glob("*.py")):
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
        raise RehearsalGuardError("No migration versions discovered in db/migrations.")
    return versions


def _load_applied_migration_sql(
    versions: list[int], migrations_dir: Path | None = None
) -> dict[int, str]:
    directory = migrations_dir or (BACKEND_DIR / "db" / "migrations")
    by_version: dict[int, Path] = {}
    for path in sorted(directory.glob("*.py")):
        if path.name.startswith("__"):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        match = re.search(r"^MIGRATION_VERSION\s*=\s*(\d+)\s*$", text, re.MULTILINE)
        if match:
            by_version[int(match.group(1))] = path
    result: dict[int, str] = {}
    for version in sorted(int(item) for item in versions):
        path = by_version.get(version)
        if not path:
            continue
        sql_text = ""
        try:
            spec = importlib.util.spec_from_file_location(
                f"phase5f_rehearsal_migration_{version}", path
            )
            if spec and spec.loader:
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                sql_text = "\n".join(str(stmt) for stmt in module.get_migration_sql())
        except Exception:
            sql_text = path.read_text(encoding="utf-8", errors="replace")
        result[version] = sql_text
    return result


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _scrub_environment() -> None:
    for key in list(os.environ):
        if key.startswith(SCRUBBED_ENV_PREFIXES):
            os.environ.pop(key, None)
    for key in (
        "ALLOW_PRODUCTION_DATABASE_WRITES",
        "ENVIRONMENT",
        "DEV_DATABASE_ALLOWED_HOSTS",
    ):
        os.environ.pop(key, None)


def _apply_runtime_environment(values: Mapping[str, str], empty_dotenv: Path) -> None:
    _scrub_environment()
    os.environ["APP_ENV"] = "test"
    os.environ["DB_SSL"] = "disable"
    os.environ["DATABASE_URL"] = str(values["DATABASE_URL"])
    os.environ["DOTENV_FILE"] = str(empty_dotenv)


def _safe_subprocess_environment(values: Mapping[str, str], empty_dotenv: Path) -> dict[str, str]:
    env = {
        key: os.environ[key]
        for key in SUBPROCESS_ENV_ALLOWLIST
        if key in os.environ
    }
    env.update(
        {
            "APP_ENV": "test",
            "DB_SSL": "disable",
            "DATABASE_URL": str(values["DATABASE_URL"]),
            "DOTENV_FILE": str(empty_dotenv),
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUTF8": "1",
        }
    )
    return env


async def _connect(dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(
        dsn,
        statement_cache_size=0,
        ssl=False,
        timeout=10,
    )


async def gather_database_state(dsn: str) -> dict[str, Any]:
    """Read-only metadata snapshot used for before/after rehearsal evidence."""
    conn = await _connect(dsn)
    try:
        current_database = await conn.fetchval("SELECT current_database()")
        server_version = await conn.fetchval("SHOW server_version")
        has_migrations = bool(
            await conn.fetchval("SELECT to_regclass('public._migrations') IS NOT NULL")
        )
        migration_rows: list[dict[str, Any]] = []
        if has_migrations:
            rows = await conn.fetch(
                "SELECT version, name FROM _migrations ORDER BY version"
            )
            migration_rows = [
                {"version": int(row["version"]), "name": str(row["name"])}
                for row in rows
            ]
        objects = await conn.fetchrow(
            """
            SELECT
              (SELECT count(*) FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')) AS tables,
              (SELECT count(*) FROM pg_indexes WHERE schemaname = 'public') AS indexes,
              (SELECT count(*) FROM pg_constraint co
                 JOIN pg_class c ON c.oid = co.conrelid
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public') AS constraints,
              (SELECT count(*) FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relkind = 'S') AS sequences,
              (SELECT count(*) FROM pg_trigger t
                 JOIN pg_class c ON c.oid = t.tgrelid
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND NOT t.tgisinternal) AS triggers,
              (SELECT count(*) FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public') AS functions
            """
        )
        extension_rows = await conn.fetch("SELECT extname FROM pg_extension ORDER BY extname")
        versions = [row["version"] for row in migration_rows]
        return {
            "current_database": str(current_database),
            "server_version": str(server_version),
            "migration_head": max(versions) if versions else None,
            "migrations": migration_rows,
            "schema_objects": {key: int(objects[key]) for key in objects.keys()},
            "extensions": [str(row["extname"]) for row in extension_rows],
        }
    finally:
        await conn.close()


async def collect_material_counts(dsn: str) -> dict[str, int]:
    from scripts.phase5f_rehearsal_preservation import collect_material_aggregates

    conn = await _connect(dsn)
    try:
        return await collect_material_aggregates(conn)
    finally:
        await conn.close()


async def collect_system_list_count(dsn: str) -> int:
    from db.system_lists import SYSTEM_LIST_IDS

    expected_ids = sorted({item[0] for item in SYSTEM_LIST_IDS})
    conn = await _connect(dsn)
    try:
        has_table = bool(
            await conn.fetchval("SELECT to_regclass('public.campaign_lists') IS NOT NULL")
        )
        if not has_table:
            return 0
        rows = await conn.fetch(
            "SELECT id FROM campaign_lists WHERE id = ANY($1::text[])",
            expected_ids,
        )
        return len({str(row["id"]) for row in rows})
    finally:
        await conn.close()


async def _validate_after_migration(
    dsn: str,
    initial_state: dict[str, Any],
    final_state: dict[str, Any],
    expected_head: int,
) -> dict[str, Any]:
    from db.system_lists import SYSTEM_LIST_IDS
    from scripts.phase5f_reconciliation_audit import (
        REQUIRED_MIGRATION_HEAD,
        verify_schema_compatibility,
    )

    conn = await _connect(dsn)
    try:
        compatibility = await verify_schema_compatibility(conn)
        expected_list_ids = sorted({item[0] for item in SYSTEM_LIST_IDS})
        rows = await conn.fetch(
            "SELECT id FROM campaign_lists WHERE id = ANY($1::text[])",
            expected_list_ids,
        )
        present_list_ids = {str(row["id"]) for row in rows}
    finally:
        await conn.close()

    initial_versions = {row["version"] for row in initial_state.get("migrations", [])}
    final_versions = {row["version"] for row in final_state.get("migrations", [])}
    applied_versions = sorted(final_versions - initial_versions)
    applied_details = [
        row for row in final_state.get("migrations", []) if row["version"] in applied_versions
    ]
    final_head = final_state.get("migration_head")
    validation = {
        "final_head_matches_expected": final_head == expected_head,
        "final_head_at_least_required_audit_head": final_head is not None
        and final_head >= REQUIRED_MIGRATION_HEAD,
        "schema_compatibility": compatibility,
        "system_lists_expected": len(expected_list_ids),
        "system_lists_present": len(present_list_ids & set(expected_list_ids)),
        "all_system_lists_present": set(expected_list_ids) <= present_list_ids,
    }
    return {
        "applied_migrations": applied_details,
        "applied_versions": applied_versions,
        "validation": validation,
    }


def _write_report(output_dir: Path, report: dict[str, Any]) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_dir / REPORT_FILENAME
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=True) + "\n",
        encoding="utf-8",
    )
    return report_path


def _run_reconciliation_audit(
    values: Mapping[str, str],
    empty_dotenv: Path,
    output_dir: Path,
) -> dict[str, Any]:
    audit_dir = output_dir / "reconciliation_audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    result = subprocess.run(
        [
            sys.executable,
            str(AUDIT_SCRIPT),
            "--mode",
            "audit",
            "--output-dir",
            str(audit_dir),
        ],
        cwd=str(BACKEND_DIR),
        env=_safe_subprocess_environment(values, empty_dotenv),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    duration = round(time.monotonic() - started, 3)
    manifest_path = audit_dir / "reconciliation_manifest.json"
    audit: dict[str, Any] = {
        "mode": "audit",
        "exit_code": result.returncode,
        "duration_seconds": duration,
        "output_dir": str(audit_dir),
        "manifest_path": str(manifest_path) if manifest_path.is_file() else None,
        "raw_output_suppressed": True,
    }
    if manifest_path.is_file():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            audit["manifest_checksum"] = manifest.get("manifest_checksum")
            audit["migration_head"] = manifest.get("target", {}).get("migration_head")
            audit["proposals_count"] = len(manifest.get("proposals", []))
            audit["ambiguities_count"] = len(manifest.get("ambiguities", []))
            audit["worklist_total"] = (
                manifest.get("management_review", {}).get("total_items")
            )
        except (OSError, ValueError, TypeError):
            audit["manifest_parse_error"] = True
    if result.returncode != 0:
        audit["failure_reason"] = "audit_subprocess_nonzero_exit"
    return audit


async def run_rehearsal_migrate(
    *,
    env_file: Path,
    output_dir: Path,
    run_audit: bool,
    confirm_encrypted_storage: bool,
    confirm_unencrypted_storage_exception: bool = False,
) -> tuple[dict[str, Any], Path]:
    values = load_rehearsal_env(env_file)
    target = validate_rehearsal_environment(values)
    production_copy = target["database"] == PRODUCTION_COPY_DATABASE
    attestation = resolve_storage_attestation(
        production_copy=production_copy,
        confirm_encrypted_storage=confirm_encrypted_storage,
        confirm_unencrypted_storage_exception=confirm_unencrypted_storage_exception,
    )
    resolved_output_dir = validate_output_directory(
        output_dir, production_copy=production_copy
    )
    expected_versions = expected_migration_versions()
    expected_head = max(expected_versions)
    if expected_head < REQUIRED_FINAL_HEAD:
        raise RehearsalGuardError(
            f"Repository migration head {expected_head} is below required {REQUIRED_FINAL_HEAD}."
        )

    started_at = _utc_now()
    overall_started = time.monotonic()
    report: dict[str, Any] = {
        "tool": "phase5f_rehearsal_migrate",
        "schema_version": 3,
        "status": "running",
        "target": target,
        "env_file": str(env_file.expanduser().resolve()),
        "storage_encryption_confirmed_by_operator": attestation[
            "storage_encryption_confirmed_by_operator"
        ],
        "unencrypted_storage_exception_acknowledged_by_operator": attestation[
            "unencrypted_storage_exception_acknowledged_by_operator"
        ],
        "storage_encryption_status": attestation["storage_encryption_status"],
        "runtime_verification": None,
        "started_at": started_at,
        "finished_at": None,
        "duration_seconds": None,
        "migration": {
            "initial_head": None,
            "final_head": None,
            "expected_head": expected_head,
            "seed_system_lists_mode": "canonical_init_database",
            "application_started": False,
            "qa_demo_seeds_run": False,
            "sms_backfills_run": False,
            "background_workers_started": False,
            "applied_migrations": [],
            "applied_versions": [],
            "duration_seconds": None,
        },
        "schema_objects_before": None,
        "schema_objects_after": None,
        "extensions_before": [],
        "extensions_after": [],
        "preservation": None,
        "validation": None,
        "audit": None,
        "error": None,
    }

    fd, empty_dotenv_name = tempfile.mkstemp(prefix="phase5f_rehearsal_empty_", suffix=".env")
    os.close(fd)
    empty_dotenv = Path(empty_dotenv_name)
    try:
        report["runtime_verification"] = verify_local_rehearsal_infrastructure(target)
        _apply_runtime_environment(values, empty_dotenv)
        dsn = str(values["DATABASE_URL"])

        initial_state = await gather_database_state(dsn)
        if initial_state.get("current_database") != target["database"]:
            raise RehearsalGuardError(
                "Connected database identity does not match the rehearsal target."
            )
        report["migration"]["initial_head"] = initial_state.get("migration_head")
        report["schema_objects_before"] = initial_state.get("schema_objects")
        report["extensions_before"] = initial_state.get("extensions", [])
        material_before = await collect_material_counts(dsn)
        system_lists_before = await collect_system_list_count(dsn)

        from db.connection import init_database

        migration_started = time.monotonic()
        try:
            await init_database()
        except Exception as exc:
            report["migration"]["duration_seconds"] = round(
                time.monotonic() - migration_started, 3
            )
            report["status"] = "failed"
            report["error"] = _sanitize_error(exc)
            try:
                failure_state = await gather_database_state(dsn)
                report["migration"]["final_head"] = failure_state.get("migration_head")
                report["schema_objects_after"] = failure_state.get("schema_objects")
                report["extensions_after"] = failure_state.get("extensions", [])
            except Exception:
                pass
            raise
        report["migration"]["duration_seconds"] = round(
            time.monotonic() - migration_started, 3
        )

        final_state = await gather_database_state(dsn)
        report["migration"]["final_head"] = final_state.get("migration_head")
        report["schema_objects_after"] = final_state.get("schema_objects")
        report["extensions_after"] = final_state.get("extensions", [])

        details = await _validate_after_migration(
            dsn, initial_state, final_state, expected_head
        )
        report["migration"]["applied_migrations"] = details["applied_migrations"]
        report["migration"]["applied_versions"] = details["applied_versions"]
        report["validation"] = details["validation"]

        material_after = await collect_material_counts(dsn)
        system_lists_after = await collect_system_list_count(dsn)
        migration_sql = _load_applied_migration_sql(details["applied_versions"])
        from scripts.phase5f_rehearsal_preservation import (
            compare_migration_preservation,
        )

        preservation = compare_migration_preservation(
            material_before,
            material_after,
            details["applied_versions"],
            migration_sql,
            system_lists_before=system_lists_before,
            system_lists_after=system_lists_after,
        )
        report["preservation"] = preservation
        report["validation"]["material_preservation_status"] = preservation["status"]

        validation = details["validation"]
        if not validation["final_head_matches_expected"]:
            raise RehearsalGuardError(
                f"Final migration head {report['migration']['final_head']} does not "
                f"match expected head {expected_head}."
            )
        if not validation["final_head_at_least_required_audit_head"]:
            raise RehearsalGuardError(
                f"Final migration head is below audit requirement {REQUIRED_FINAL_HEAD}."
            )
        if not validation["all_system_lists_present"]:
            raise RehearsalGuardError(
                "Canonical system campaign lists are missing after migration rehearsal."
            )
        if preservation["status"] == "failed":
            raise RehearsalGuardError(
                "Material-table preservation check failed after migration rehearsal; "
                "see the report's aggregate preservation section."
            )

        if run_audit:
            report["audit"] = _run_reconciliation_audit(values, empty_dotenv, resolved_output_dir)
            if report["audit"]["exit_code"] != 0:
                raise RehearsalGuardError(
                    "Reconciliation audit failed after migration rehearsal; see report."
                )

        report["status"] = "passed"
    except RehearsalGuardError as exc:
        if report["status"] != "failed":
            report["status"] = "failed"
            report["error"] = _sanitize_error(exc)
    except Exception as exc:
        if report["status"] != "failed":
            report["status"] = "failed"
            report["error"] = _sanitize_error(exc)
    finally:
        report["finished_at"] = _utc_now()
        report["duration_seconds"] = round(time.monotonic() - overall_started, 3)
        try:
            empty_dotenv.unlink(missing_ok=True)
        except OSError:
            pass
        report_path = _write_report(resolved_output_dir, report)

    return report, report_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Migration-only rehearsal runner for an isolated restored production "
            "copy; applies canonical migrations without starting the application."
        )
    )
    parser.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_FILE),
        help="Isolated rehearsal env file (default: backend/.env.rehearsal).",
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        help=(
            "Explicit external, restricted output directory (outside Git/workspace "
            "and cloud-synced folders)."
        ),
    )
    parser.add_argument(
        "--run-audit",
        action="store_true",
        help="Run the read-only reconciliation audit after migration reaches head 123.",
    )
    attestation = parser.add_mutually_exclusive_group()
    attestation.add_argument(
        "--confirm-encrypted-storage",
        action="store_true",
        help=(
            "Mutually exclusive storage acknowledgement for prod_rehearsal_test after "
            "verifying the Docker Desktop/WSL VHDX backing drive is encrypted."
        ),
    )
    attestation.add_argument(
        "--confirm-unencrypted-storage-exception",
        action="store_true",
        help=(
            "Mutually exclusive acknowledgement of the approved temporary unencrypted "
            "local-storage exception for prod_rehearsal_test; requires encrypted "
            "storage acknowledgement otherwise."
        ),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    env_file = Path(args.env_file).expanduser().resolve()
    output_dir = Path(args.output_dir).expanduser().resolve()
    try:
        report, report_path = asyncio.run(
            run_rehearsal_migrate(
                env_file=env_file,
                output_dir=output_dir,
                run_audit=bool(args.run_audit),
                confirm_encrypted_storage=bool(args.confirm_encrypted_storage),
                confirm_unencrypted_storage_exception=bool(
                    args.confirm_unencrypted_storage_exception
                ),
            )
        )
    except RehearsalGuardError as exc:
        print(f"phase5f_rehearsal_migrate: refused: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        error = _sanitize_error(exc)
        print(
            "phase5f_rehearsal_migrate: failed: "
            f"{error.get('type')} {error.get('reason', '')}".strip(),
            file=sys.stderr,
        )
        return 1

    migration = report.get("migration", {})
    target = report.get("target", {})
    print(
        "phase5f_rehearsal_migrate: "
        f"target={target.get('app_env')}@{target.get('host')}:{target.get('port')}/"
        f"{target.get('database')} initial_head={migration.get('initial_head')} "
        f"final_head={migration.get('final_head')} expected_head={migration.get('expected_head')} "
        f"applied={len(migration.get('applied_versions') or [])} "
        f"duration={report.get('duration_seconds')}s status={report.get('status')}"
    )
    preservation = report.get("preservation") or {}
    if preservation:
        print(
            "phase5f_rehearsal_migrate: preservation "
            f"status={preservation.get('status')} "
            f"tables_checked={preservation.get('tables_checked')} "
            f"expected_changes={len(preservation.get('expected_changed_tables', []))} "
            f"unexpected_changes={len(preservation.get('unexpected_changes', []))}"
        )
    audit = report.get("audit")
    if audit:
        print(
            "phase5f_rehearsal_migrate: audit "
            f"exit_code={audit.get('exit_code')} manifest={audit.get('manifest_path')} "
            f"checksum={audit.get('manifest_checksum')}"
        )
    print(f"phase5f_rehearsal_migrate: report={report_path}")
    if report.get("status") != "passed":
        error = report.get("error") or {}
        print(
            f"phase5f_rehearsal_migrate: failed: {error.get('type', 'Error')} "
            f"{error.get('reason') or error.get('message') or ''}".strip(),
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
