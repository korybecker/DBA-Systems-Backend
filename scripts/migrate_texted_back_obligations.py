"""
backend/scripts/migrate_texted_back_obligations.py

Dry-run by default; pass --apply to create response obligations from clear
Texted Back SMS evidence. Restricted to the isolated local test database.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]


def _load_test_env() -> str:
    if os.getenv("APP_ENV") != "test" or os.getenv("DOTENV_FILE") != ".env.test":
        raise SystemExit("Refusing to run: set APP_ENV=test and DOTENV_FILE=.env.test explicitly.")
    env_path = ROOT / ".env.test"
    if not env_path.exists():
        raise SystemExit("Refusing to run: backend/.env.test not found.")
    for line in env_path.read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key in ("APP_ENV", "DOTENV_FILE"):
            continue
        os.environ.setdefault(key, value.strip())
    if os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes"):
        raise SystemExit("Refusing to run with ALLOW_PRODUCTION_DATABASE_WRITES set.")
    dsn = os.getenv("DATABASE_URL") or ""
    parsed = urlparse(dsn)
    if parsed.hostname not in ("localhost", "127.0.0.1") or (parsed.path.lstrip("/") or "") != "testdb":
        raise SystemExit("Refusing to run: DATABASE_URL is not the local isolated testdb.")
    os.environ["APP_ENV"] = "test"
    os.environ["DOTENV_FILE"] = ".env.test"
    return dsn


async def main() -> None:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dry-run", action="store_true", default=True)
    group.add_argument("--apply", action="store_true")
    parser.add_argument("--organization-id", default=None)
    args = parser.parse_args()
    dsn = _load_test_env()
    from db.environment import assert_safe_database_environment
    assert_safe_database_environment("write" if args.apply else "read")
    import asyncpg
    from sms.legacy_backfill import migrate_texted_back

    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        result = await migrate_texted_back(
            pool,
            apply=bool(args.apply),
            organization_id=args.organization_id,
        )
    finally:
        await pool.close()
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    asyncio.run(main())
