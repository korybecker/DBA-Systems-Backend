"""
backend/scripts/phase3_reconcile.py

Phase 3 read-only reconciliation report for the local test database, with an
optional idempotent `--mark-review` pass that flags ambiguous legacy unowned
Cold contacts in `contact_work_state.needs_review` (never assigning owners or
inventing outreach timestamps).

Safety: requires explicit APP_ENV=test + DOTENV_FILE=.env.test, refuses any
non-local/testdb DATABASE_URL or ALLOW_PRODUCTION_DATABASE_WRITES=true.

Run:
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test';
  backend/venv/Scripts/python backend/scripts/phase3_reconcile.py [--mark-review] [--json]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))

LEGACY_OPERATIONAL_LISTS = (
    "agent-no-answer-list", "agent-call-again-list", "agent-callbacks-list",
    "agent-texted-back-list", "agent-nurture-list", "agent-active-deals-list",
    "buyer-no-answer-list", "buyer-call-again-list", "buyer-callbacks-list",
    "buyer-texted-back-list", "buyer-nurture-list", "buyer-active-deals-list",
    "prospect-no-answer-list", "prospect-call-again-list", "prospect-callbacks-list",
    "prospect-callbacks-unknown-list", "prospect-texted-back-list",
    "prospect-nurture-list", "prospect-facebook-list", "prospect-facebook-no-answer-list",
)


def load_test_env() -> str:
    if os.getenv("APP_ENV") != "test" or os.getenv("DOTENV_FILE") != ".env.test":
        raise SystemExit("Set APP_ENV=test and DOTENV_FILE=.env.test explicitly before running.")
    env_path = BACKEND_DIR / ".env.test"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key in ("APP_ENV", "DOTENV_FILE"):
            continue
        os.environ.setdefault(key, value.strip().strip('"').strip("'"))
    dsn = os.getenv("DATABASE_URL") or ""
    lowered = dsn.lower()
    if (
        "testdb" not in lowered
        or not ("localhost" in lowered or "127.0.0.1" in lowered)
        or os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes")
    ):
        raise SystemExit("Refusing: only local isolated testdb is allowed.")
    return dsn


async def build_report(conn) -> dict:
    campaign_roles = {
        r["campaign_role"]: r["count"]
        for r in await conn.fetch(
            "SELECT campaign_role, COUNT(*) AS count FROM campaign_lists WHERE deleted_at IS NULL GROUP BY campaign_role ORDER BY campaign_role"
        )
    }
    domain_report = {}
    tables = {
        "agent": ("agents", "owner_operator_id", "connection_status"),
        "buyer": ("buyers", "assigned_representative_id", "relationship_status"),
        "lead": ("leads", "assigned_representative_id", "kanban_stage"),
    }
    for entity_type, (table, owner_col, status_col) in tables.items():
        status_condition = (
            "COALESCE(t.kanban_stage,'Prospect') = 'Prospect'"
            if entity_type == "lead"
            else f"COALESCE(t.{status_col},'Cold') = 'Cold'"
        )
        call_col = f"{entity_type}_id"
        sms_kind = "prospect" if entity_type == "lead" else entity_type
        extra_evidence = (
            "OR COALESCE(t.no_answer_count, 0) > 0 OR COALESCE(t.last_contacted_at, '') <> ''"
            if entity_type in ("agent", "buyer") else ""
        )
        total = await conn.fetchval(f"SELECT COUNT(*) FROM {table} t WHERE t.deleted_at IS NULL")
        owned_cold = await conn.fetchval(
            f"SELECT COUNT(*) FROM {table} t WHERE t.deleted_at IS NULL AND t.{owner_col} IS NOT NULL AND {status_condition}"
        )
        unowned_cold = await conn.fetchval(
            f"SELECT COUNT(*) FROM {table} t WHERE t.deleted_at IS NULL AND t.{owner_col} IS NULL AND {status_condition}"
        )
        established_unowned = await conn.fetchval(
            f"SELECT COUNT(*) FROM {table} t WHERE t.deleted_at IS NULL AND t.{owner_col} IS NULL "
            + ("AND COALESCE(t.kanban_stage,'Prospect') <> 'Prospect'" if entity_type == "lead" else f"AND COALESCE(t.{status_col},'Cold') IN ('Nurture','Active','Dormant')")
        )
        # Evidence of prior/current work: calls, messages, events, obligations,
        # ownership history, legacy no-answer/contact stamps, or legacy
        # operational list placement.
        evidence_sql = f"""
            SELECT COUNT(*) FROM {table} t
            WHERE t.deleted_at IS NULL AND t.{owner_col} IS NULL AND {status_condition}
              AND (
                EXISTS (SELECT 1 FROM call_logs cl WHERE cl.{call_col} = t.id)
                OR EXISTS (SELECT 1 FROM sms_conversations sc WHERE sc.entity_kind = $1 AND sc.entity_id = t.id)
                OR EXISTS (SELECT 1 FROM events e WHERE e.{call_col} = t.id AND e.deleted_at IS NULL)
                OR EXISTS (SELECT 1 FROM communication_obligations co WHERE co.contact_type = $2 AND co.contact_id = t.id)
                OR EXISTS (SELECT 1 FROM relationship_ownership_history h WHERE h.entity_type = $2 AND h.entity_id = t.id)
                OR COALESCE(t.list_id, '') = ANY($3::TEXT[])
                {extra_evidence}
              )
        """
        unowned_cold_with_evidence = await conn.fetchval(
            evidence_sql, sms_kind, entity_type, list(LEGACY_OPERATIONAL_LISTS)
        )
        original_campaign_null = await conn.fetchval(
            f"SELECT COUNT(*) FROM {table} t WHERE t.deleted_at IS NULL AND t.original_campaign_list_id IS NULL"
        )
        domain_report[entity_type] = {
            "active_total": total,
            "owned_cold": owned_cold,
            "unowned_cold": unowned_cold,
            "unowned_cold_with_legacy_evidence": unowned_cold_with_evidence,
            "unowned_cold_without_evidence_candidate": max(0, unowned_cold - unowned_cold_with_evidence),
            "unowned_established_relationships": established_unowned,
            "original_campaign_null": original_campaign_null,
        }

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "campaign_roles": campaign_roles,
        "domains": domain_report,
        "existing_allocations": await conn.fetchval("SELECT COUNT(*) FROM work_allocations"),
        "active_claims": await conn.fetchval(
            "SELECT COUNT(*) FROM campaign_lists WHERE claimed_by_user_id IS NOT NULL AND deleted_at IS NULL"
        ),
        "open_callback_obligations": await conn.fetchval(
            "SELECT COUNT(*) FROM communication_obligations WHERE kind='callback' AND state IN ('needs_callback','scheduled')"
        ),
        "open_message_response_obligations": await conn.fetchval(
            "SELECT COUNT(*) FROM communication_obligations WHERE kind='message_response' AND state='needs_response'"
        ),
        "needs_review_flagged": await conn.fetchval(
            "SELECT COUNT(*) FROM contact_work_state WHERE needs_review = 1"
        ),
    }


async def mark_review(conn) -> dict:
    """Flag unowned Cold contacts with any legacy work evidence as Needs Review.

    Untouched candidates are NOT flagged. No ownership/timestamps are written.
    """
    now = datetime.now(timezone.utc).isoformat()
    marked = 0
    tables = {
        "agent": ("agents", "owner_operator_id", "COALESCE(t.connection_status,'Cold') = 'Cold'", True),
        "buyer": ("buyers", "assigned_representative_id", "COALESCE(t.relationship_status,'Cold') = 'Cold'", True),
        "lead": ("leads", "assigned_representative_id", "COALESCE(t.kanban_stage,'Prospect') = 'Prospect'", False),
    }
    for entity_type, (table, owner_col, status_condition, has_last_contacted) in tables.items():
        call_col = f"{entity_type}_id"
        sms_kind = "prospect" if entity_type == "lead" else entity_type
        extra_evidence = (
            "OR COALESCE(t.no_answer_count, 0) > 0 OR COALESCE(t.last_contacted_at, '') <> ''"
            if has_last_contacted else ""
        )
        evidence = f"""
            EXISTS (SELECT 1 FROM call_logs cl WHERE cl.{call_col} = t.id)
            OR EXISTS (SELECT 1 FROM sms_conversations sc WHERE sc.entity_kind = $1 AND sc.entity_id = t.id)
            OR EXISTS (SELECT 1 FROM events e WHERE e.{call_col} = t.id AND e.deleted_at IS NULL)
            OR EXISTS (SELECT 1 FROM communication_obligations co WHERE co.contact_type = $2 AND co.contact_id = t.id)
            OR EXISTS (SELECT 1 FROM relationship_ownership_history h WHERE h.entity_type = $2 AND h.entity_id = t.id)
            OR COALESCE(t.list_id, '') = ANY($3::TEXT[])
            {extra_evidence}
        """
        rows = await conn.fetch(
            f"""
            SELECT t.id, t.organization_id
            FROM {table} t
            WHERE t.deleted_at IS NULL
              AND t.{owner_col} IS NULL
              AND {status_condition}
              AND ({evidence})
            """,
            sms_kind, entity_type, list(LEGACY_OPERATIONAL_LISTS),
        )
        if not rows:
            continue
        existing = await conn.fetch(
            "SELECT entity_id FROM contact_work_state WHERE entity_type = $1 AND entity_id = ANY($2::TEXT[])",
            entity_type, [r["id"] for r in rows],
        )
        existing_ids = {r["entity_id"] for r in existing}
        for row in rows:
            if row["id"] in existing_ids:
                continue
            result = await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, needs_review,
                    review_reason, created_at, updated_at
                ) VALUES ($1, $2, $3, 1, $4, $5, $5)
                ON CONFLICT (entity_type, entity_id) DO NOTHING
                """,
                entity_type, row["id"], row["organization_id"],
                "Legacy unowned Cold record has prior outreach/list evidence; confirm before treating as shared inventory.",
                now,
            )
            if result.endswith(" 1"):
                marked += 1
    return {"newly_flagged": marked}


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mark-review", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    dsn = load_test_env()
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        if args.mark_review:
            outcome = await mark_review(conn)
            if not args.json:
                print(f"Marked {outcome['newly_flagged']} contacts as Needs Review.")
        report = await build_report(conn)
    finally:
        await conn.close()
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print("Phase 3 reconciliation report")
        for key, value in report.items():
            print(f"  {key}: {value}")


if __name__ == "__main__":
    asyncio.run(main())
