"""
backend/scripts/report_phase2_backfill.py

Read-only Phase 2A backfill/migration report for local or production review.

Run from backend/ with the target environment loaded:
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/report_phase2_backfill.py

Reports verifiable attribution/backfill coverage, open/terminal obligations,
legacy callback-list review candidates, and intake exceptions. Never modifies
data.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from db.environment import assert_safe_database_environment  # noqa: E402


async def main() -> None:
    assert_safe_database_environment("read")
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise SystemExit("DATABASE_URL missing")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        async def scalar(sql: str, *params):
            return await conn.fetchval(sql, *params)

        async def rows(sql: str, *params):
            return [dict(r) for r in await conn.fetch(sql, *params)]

        report = {
            "migrations": await rows(
                """
                SELECT version, name, applied_at
                FROM _migrations
                WHERE version >= 94
                ORDER BY version
                """
            ),
            "call_logs": {
                "total": await scalar("SELECT COUNT(*) FROM call_logs"),
                "with_organization_id": await scalar(
                    "SELECT COUNT(*) FROM call_logs WHERE organization_id IS NOT NULL"
                ),
                "legacy_operator_present": await scalar(
                    "SELECT COUNT(*) FROM call_logs WHERE operator_id IS NOT NULL"
                ),
                "initiated_by_uuid_backfilled": await scalar(
                    "SELECT COUNT(*) FROM call_logs WHERE direction='outbound' AND initiated_by_operator_id IS NOT NULL"
                ),
                "answered_by_uuid_backfilled": await scalar(
                    "SELECT COUNT(*) FROM call_logs WHERE direction='inbound' AND answered_by_operator_id IS NOT NULL"
                ),
                "relationship_owner_snapshot": await scalar(
                    "SELECT COUNT(*) FROM call_logs WHERE relationship_owner_operator_id_at_call IS NOT NULL"
                ),
            },
            "communication_obligations": {
                "by_origin_state": await rows(
                    """
                    SELECT origin, kind, state, COUNT(*)::INTEGER AS count
                    FROM communication_obligations
                    GROUP BY origin, kind, state
                    ORDER BY origin, kind, state
                    """
                ),
                "total_sources": await scalar(
                    "SELECT COUNT(*) FROM communication_obligation_sources"
                ),
                "total_events": await scalar(
                    "SELECT COUNT(*) FROM communication_obligation_events"
                ),
                "open_callbacks": await scalar(
                    "SELECT COUNT(*) FROM communication_obligations WHERE kind='callback' AND state IN ('needs_callback','scheduled')"
                ),
            },
            "legacy_callback_review": {
                "by_reason_status": await rows(
                    """
                    SELECT reason, status, COUNT(*)::INTEGER AS count
                    FROM communication_legacy_review
                    GROUP BY reason, status
                    ORDER BY reason, status
                    """
                )
            },
            "identity": {
                "phone_associations": await scalar(
                    "SELECT COUNT(*) FROM contact_phone_associations WHERE deleted_at IS NULL"
                ),
                "number_mappings": await scalar(
                    "SELECT COUNT(*) FROM organization_communication_numbers WHERE deleted_at IS NULL AND is_active=1"
                ),
                "intake_exceptions_by_status": await rows(
                    """
                    SELECT status, COUNT(*)::INTEGER AS count
                    FROM communication_intake_exceptions
                    GROUP BY status ORDER BY status
                    """
                ),
            },
            "communication_notes": await scalar(
                "SELECT COUNT(*) FROM communication_notes"
            ),
        }
        print(json.dumps(report, indent=2, default=str))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
