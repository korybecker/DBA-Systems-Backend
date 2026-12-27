"""
backend/scripts/reconcile_callbacks.py

Phase 2C legacy callback reconciliation.

Default is a dry run; pass --apply to mutate. Re-runnable/idempotent. Covers:
migration 095 obligations + legacy_review rows, callback-list activity after
095, addressed entries, secondary phone evidence, ambiguous records, and the
transitional sweep after activation. Notifications are not sent for bulk
historic backfill (the Calls workspace/badge exposes the work).

Run:
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/reconcile_callbacks.py
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/reconcile_callbacks.py --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from callbacks.service import CallbackService  # noqa: E402
from db.connection import get_db_context  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402


async def run(apply: bool) -> dict:
    assert_safe_database_environment("write" if apply else "read")
    async with get_db_context(operation="write" if apply else "read") as conn:
        summary = await CallbackService(conn).reconcile_legacy_callbacks(apply=apply)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 2C legacy callback reconciliation")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dry-run", action="store_true", help="Report without writing (default)")
    group.add_argument("--apply", action="store_true", help="Apply reconciliation changes")
    args = parser.parse_args()
    if args.apply and os.getenv("ALLOW_NON_TEST_DB") != "1":
        dsn = os.getenv("DATABASE_URL", "")
        if "testdb" not in dsn:
            raise SystemExit(
                "Refusing to --apply against a non-test database (set ALLOW_NON_TEST_DB=1 to override)."
            )
    summary = asyncio.run(run(bool(args.apply)))
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
