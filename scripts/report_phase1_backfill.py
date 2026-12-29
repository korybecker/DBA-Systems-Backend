"""
backend/scripts/report_phase1_backfill.py

Report the relationship-status / acquisition / campaign-membership
classification produced by migration 092 (read-only). Used to document the
migration summary in PR review.

Run:  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/report_phase1_backfill.py [organization_id]
"""

from __future__ import annotations

import asyncio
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
        raise SystemExit("DATABASE_URL missing in .env.test")
    org = os.sys.argv[1] if len(os.sys.argv) > 1 else None
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        org_clause = " AND organization_id = $1" if org else ""
        params = (org,) if org else ()

        async def report(title: str, sql: str) -> None:
            print(f"\n{title}")
            rows = await conn.fetch(sql, *params)
            if not rows:
                print("  (none)")
            for row in rows:
                print("  " + ", ".join(f"{k}={v}" for k, v in dict(row).items()))

        await report(
            "Agents current relationship status",
            f"SELECT connection_status AS value, COUNT(*) AS count FROM agents "
            f"WHERE deleted_at IS NULL{org_clause} GROUP BY connection_status ORDER BY count DESC",
        )
        await report(
            "Buyers relationship status backfill classification",
            f"SELECT relationship_status AS value, COUNT(*) AS count FROM buyers "
            f"WHERE deleted_at IS NULL{org_clause} GROUP BY relationship_status ORDER BY count DESC",
        )
        await report(
            "Agents original acquisition method",
            f"SELECT acquisition_method AS value, COUNT(*) AS count FROM agents "
            f"WHERE deleted_at IS NULL{org_clause} GROUP BY acquisition_method ORDER BY count DESC",
        )
        await report(
            "Buyers original acquisition method",
            f"SELECT acquisition_method AS value, COUNT(*) AS count FROM buyers "
            f"WHERE deleted_at IS NULL{org_clause} GROUP BY acquisition_method ORDER BY count DESC",
        )
        await report(
            "Leads original acquisition method",
            f"SELECT acquisition_method AS value, COUNT(*) AS count FROM leads "
            f"WHERE deleted_at IS NULL{org_clause} GROUP BY acquisition_method ORDER BY count DESC",
        )
        await report(
            "Campaign memberships by entity type/origin",
            f"SELECT entity_type, membership_origin, COUNT(*) AS count FROM campaign_memberships "
            f"WHERE removed_at IS NULL{org_clause} GROUP BY entity_type, membership_origin "
            f"ORDER BY entity_type, count DESC",
        )
        await report(
            "Unknown-attribution contacts requiring administrative review",
            "SELECT 'agent' AS entity, COUNT(*) AS count FROM agents "
            "WHERE deleted_at IS NULL AND acquisition_method IN ('unknown','') "
            f"{org_clause} UNION ALL SELECT 'buyer', COUNT(*) FROM buyers "
            "WHERE deleted_at IS NULL AND acquisition_method IN ('unknown','') "
            f"{org_clause} UNION ALL SELECT 'lead', COUNT(*) FROM leads "
            "WHERE deleted_at IS NULL AND acquisition_method IN ('unknown','') "
            f"{org_clause}",
        )
        await report(
            "Meaningful interaction records by source",
            f"SELECT source_type, COUNT(*) AS count FROM contact_meaningful_interactions "
            f"WHERE 1=1{org_clause} GROUP BY source_type ORDER BY count DESC",
        )
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
