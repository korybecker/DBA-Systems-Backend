"""
backend/scripts/phase5f_rehearsal_migrate.py

Migration-only rehearsal runner for an isolated restored production copy
(Phase 5F.1B.7). It reuses the canonical repository migration implementation
(`db.connection.init_database`) without starting the FastAPI application,
seeding QA/demo data, running SMS backfills, or starting background workers.

Safety contract:
- Only loopback PostgreSQL hosts, a non-development port, an explicit
  `*_rehearsal_test` database name, `APP_ENV=test`, and `DB_SSL=disable` are
  accepted. Production hosts/credentials are refused before any connection.
- The environment file must be separate from `.env` and `.env.test`; only
  APP_ENV/DATABASE_URL/DB_SSL are read from it. Plain `.env` is never loaded
  (an empty DOTENV_FILE is forced before importing database modules).
- Provider credentials are scrubbed from the process environment and the
  optional reconciliation-audit subprocess receives a minimal safe environment.
- Reports contain target metadata, migration heads, timings, object counts and
  validation results only; credentials and customer rows are never emitted.
"""

from __future__ import annotations

import argparse
import asyncio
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
DEFAULT_OUTPUT_DIR = BACKEND_DIR.parent / "outputs" / "phase5f_rehearsal"
AUDIT_SCRIPT = BACKEND_DIR / "scripts" / "phase5f_reconciliation_audit.py"
REQUIRED_FINAL_HEAD = 123
REPORT_FILENAME = "migration_rehearsal_report.json"

REHEARSAL_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
REHEARSAL_DB_NAME_RE = re.compile(r"^[a-z0-9_]+_rehearsal_test$")
EXCLUDED_ENV_FILE_NAMES = frozenset({".env", ".env.test", ".env.test.example"})
ALLOWED_ENV_KEYS = ("APP_ENV", "DATABASE_URL", "DB_SSL")
SSL_DISABLED_VALUES = frozenset({"disable", "false", "0", "off"})
TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})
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


def load_rehearsal_env(path: Path) -> dict[str, str]:
    """Read only rehearsal-safe keys from an isolated env file."""
    resolved = path.expanduser().resolve()
    if resolved.name.lower() in EXCLUDED_ENV_FILE_NAMES:
        raise RehearsalGuardError(
            "Rehearsal env file must be separate from production .env and QA .env.test."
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


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_error(exc: BaseException) -> dict[str, str]:
    message = re.sub(
        r"(?i)(postgres(?:ql)?://)([^/@\s]+)@",
        r"\1***@",
        str(exc),
    )
    return {"type": type(exc).__name__, "message": message[:2000]}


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
            "server_version": str(server_version),
            "migration_head": max(versions) if versions else None,
            "migrations": migration_rows,
            "schema_objects": {key: int(objects[key]) for key in objects.keys()},
            "extensions": [str(row["extname"]) for row in extension_rows],
        }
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
        except (OSError, ValueError):
            audit["manifest_parse_error"] = True
    if result.returncode != 0:
        stderr = re.sub(
            r"(?i)(postgres(?:ql)?://)([^/@\s]+)@",
            r"\1***@",
            (result.stderr or "").strip(),
        )
        audit["stderr_tail"] = stderr[-1000:]
    return audit


async def run_rehearsal_migrate(
    *,
    env_file: Path,
    output_dir: Path,
    run_audit: bool,
) -> tuple[dict[str, Any], Path]:
    values = load_rehearsal_env(env_file)
    target = validate_rehearsal_environment(values)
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
        "schema_version": 1,
        "status": "running",
        "target": target,
        "env_file": str(env_file.expanduser().resolve()),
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
        "validation": None,
        "audit": None,
        "error": None,
    }

    fd, empty_dotenv_name = tempfile.mkstemp(prefix="phase5f_rehearsal_empty_", suffix=".env")
    os.close(fd)
    empty_dotenv = Path(empty_dotenv_name)
    try:
        _apply_runtime_environment(values, empty_dotenv)
        dsn = str(values["DATABASE_URL"])

        initial_state = await gather_database_state(dsn)
        report["migration"]["initial_head"] = initial_state.get("migration_head")
        report["schema_objects_before"] = initial_state.get("schema_objects")
        report["extensions_before"] = initial_state.get("extensions", [])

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

        if run_audit:
            report["audit"] = _run_reconciliation_audit(values, empty_dotenv, output_dir)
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
        report_path = _write_report(output_dir, report)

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
        default=str(DEFAULT_OUTPUT_DIR),
        help="Directory for the rehearsal report and optional audit artifacts.",
    )
    parser.add_argument(
        "--run-audit",
        action="store_true",
        help="Run the read-only reconciliation audit after migration reaches head 123.",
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
            )
        )
    except RehearsalGuardError as exc:
        print(f"phase5f_rehearsal_migrate: refused: {exc}", file=sys.stderr)
        return 2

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
            f"phase5f_rehearsal_migrate: failed: {error.get('type', 'Error')}: "
            f"{error.get('message', 'unknown error')}",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
