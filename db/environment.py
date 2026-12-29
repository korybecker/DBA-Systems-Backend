"""
backend/db/environment.py

Fail-closed environment and database-target safeguards (Phase 2D correction).
Nothing in local development, QA, tests, seed scripts, or migrations may
silently connect to production. Every connection that passes through the
application connection helpers, and every direct-connect seed/ops script,
must first identify its environment explicitly (APP_ENV) and prove that the
DATABASE_URL target is safe for that environment.

Deployment contract:
- Production services must set:
      APP_ENV=production
      ALLOW_PRODUCTION_DATABASE_WRITES=true
- Non-production environments must use APP_ENV=development or APP_ENV=test
  with a loopback database (localhost / 127.0.0.1 / ::1 / host.docker.internal)
  whose database name contains test/dev/local/qa, or an explicitly allowlisted
  DEV_DATABASE_ALLOWED_HOSTS entry with a dev/test-like database name.
"""

from __future__ import annotations

import os
from typing import Any, Mapping, Optional
from urllib.parse import urlparse

VALID_APP_ENVS = ("development", "test", "production")
WRITE_OPERATIONS = ("write", "migrate", "seed", "initialize")
LOCAL_HOSTS = frozenset({
    "localhost",
    "127.0.0.1",
    "::1",
    "host.docker.internal",
})
PRODUCTION_HOST_MARKERS = (
    "supabase.co",
    "supabase.com",
    "render.com",
    "neon.tech",
    "railway.app",
    "fly.dev",
)
SAFE_NON_PROD_DB_NAME_MARKERS = ("test", "dev", "local", "qa")
TRUTHY = ("1", "true", "yes", "on")


class DatabaseEnvironmentError(RuntimeError):
    """Raised when environment identification or database target is unsafe."""


def _env(environ: Optional[Mapping[str, Any]]) -> Mapping[str, Any]:
    return os.environ if environ is None else environ


def _flag(value: Any) -> bool:
    return str(value or "").strip().lower() in TRUTHY


def resolve_app_env(environ: Optional[Mapping[str, Any]] = None) -> str:
    env = _env(environ)
    raw_primary = str(env.get("APP_ENV") or "").strip().lower()
    raw_legacy = str(env.get("ENVIRONMENT") or "").strip().lower()
    if raw_primary and raw_legacy and raw_primary != raw_legacy:
        raise DatabaseEnvironmentError(
            "APP_ENV and ENVIRONMENT disagree; set exactly one explicit environment "
            "('development', 'test', or 'production')."
        )
    value = raw_primary or raw_legacy
    if not value:
        raise DatabaseEnvironmentError(
            "APP_ENV is not set. Refusing database access without an explicit "
            "environment identification ('development', 'test', or 'production')."
        )
    if value not in VALID_APP_ENVS:
        raise DatabaseEnvironmentError(
            "APP_ENV must be one of 'development', 'test', or 'production'."
        )
    return value


def parse_database_target(database_url: str) -> tuple[str, str]:
    """Return (lowercase_hostname, lowercase_database_name) without credentials."""
    raw = (database_url or "").strip()
    if not raw:
        raise DatabaseEnvironmentError("DATABASE_URL is not set.")
    try:
        parsed = urlparse(raw)
    except ValueError as exc:
        raise DatabaseEnvironmentError("DATABASE_URL is not a valid URL.") from exc
    if parsed.scheme not in ("postgres", "postgresql"):
        raise DatabaseEnvironmentError(
            "DATABASE_URL must use the postgres:// or postgresql:// scheme."
        )
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    database = (parsed.path or "").lstrip("/").strip().lower()
    if not host:
        raise DatabaseEnvironmentError("DATABASE_URL is missing a database host.")
    if not database:
        raise DatabaseEnvironmentError("DATABASE_URL is missing a database name.")
    return host, database


def validate_database_environment(
    operation: str = "read",
    environ: Optional[Mapping[str, Any]] = None,
) -> dict[str, str]:
    """Validate APP_ENV + DATABASE_URL for an operation; return safe metadata.

    `operation` is 'read', 'write', 'migrate', 'seed', or 'initialize'.
    Raises DatabaseEnvironmentError before any connection is attempted.
    """
    env = _env(environ)
    op = (operation or "read").strip().lower()
    app_env = resolve_app_env(env)
    database_url = str(env.get("DATABASE_URL") or "").strip()
    host, database = parse_database_target(database_url)

    local_host = host in LOCAL_HOSTS
    test_like_db = any(marker in database for marker in SAFE_NON_PROD_DB_NAME_MARKERS)

    if app_env == "production":
        if local_host:
            raise DatabaseEnvironmentError(
                "APP_ENV=production refuses a loopback database host."
            )
        if test_like_db:
            raise DatabaseEnvironmentError(
                "APP_ENV=production refuses a database whose name looks like a "
                "development/test target."
            )
        if op in WRITE_OPERATIONS and not _flag(env.get("ALLOW_PRODUCTION_DATABASE_WRITES")):
            raise DatabaseEnvironmentError(
                "Refusing production database writes without explicit confirmation. "
                "Set ALLOW_PRODUCTION_DATABASE_WRITES=true in the production "
                "deployment configuration."
            )
        return {"app_env": app_env, "host": host, "database": database, "operation": op}

    # Non-production environments are fail-closed against remote/production
    # targets. Allowlist parsing is explicit and still rejects managed
    # production-looking hosts and non-dev/test database names.
    allowlist = {
        item.strip().lower().rstrip(".")
        for item in str(env.get("DEV_DATABASE_ALLOWED_HOSTS") or "").split(",")
        if item.strip()
    }
    if any(marker in host for marker in PRODUCTION_HOST_MARKERS):
        raise DatabaseEnvironmentError(
            f"APP_ENV={app_env} refuses a database host that looks like managed "
            "production infrastructure. Use a local/test database."
        )
    if not local_host and host not in allowlist:
        raise DatabaseEnvironmentError(
            f"APP_ENV={app_env} refuses non-local database host '{host}'. "
            "Use localhost or explicitly allowlist a non-production host via "
            "DEV_DATABASE_ALLOWED_HOSTS."
        )
    if not test_like_db:
        raise DatabaseEnvironmentError(
            f"APP_ENV={app_env} refuses database '{database}': non-production "
            "database names must contain test, dev, local, or qa."
        )
    return {"app_env": app_env, "host": host, "database": database, "operation": op}


def assert_safe_database_environment(
    operation: str = "read",
    environ: Optional[Mapping[str, Any]] = None,
) -> dict[str, str]:
    """Compatibility alias that always raises on unsafe environments."""
    return validate_database_environment(operation=operation, environ=environ)
