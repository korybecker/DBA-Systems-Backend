"""
backend/scripts/process_callback_overdue.py

Standalone Phase 2C overdue-callback processor, suitable for external cron.
Uses the same idempotent CallbackService.process_overdue_callbacks function as
the lightweight in-process lifecycle worker. Concurrent invocations are safe:
notifications are deduplicated per recipient/occurrence and failed delivery is
retried on the next run.

Run:
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/process_callback_overdue.py
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from callbacks.service import CallbackService  # noqa: E402
from db.connection import get_db_context  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402


def _parse_now(raw: str | None) -> datetime | None:
    if not raw:
        return None
    parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise SystemExit("--now must be a timezone-aware ISO timestamp")
    return parsed.astimezone(timezone.utc)


async def run(limit: int, now: datetime | None) -> dict:
    assert_safe_database_environment("write")
    async with get_db_context(operation="write") as conn:
        return await CallbackService(conn).process_overdue_callbacks(now=now, limit=limit)


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 2C callback overdue processor")
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--now", help="Timezone-aware ISO timestamp (testing/backfill only)")
    args = parser.parse_args()
    summary = asyncio.run(run(max(1, min(2000, args.limit)), _parse_now(args.now)))
    print(json.dumps(summary, sort_keys=True))
    return 1 if summary.get("failed") else 0


if __name__ == "__main__":
    raise SystemExit(main())
