"""
backend/scripts/seed_phase2d_qa.py

Seed a clearly-marked Phase 2D manual-QA dataset into the LOCAL DEV database
(DATABASE_URL from backend/.env.test). Idempotent: all previous phase2d-qa- rows
are removed and recreated. Never calls Twilio, Resend, or any external service.

Depends on the Phase 2 QA operators created by scripts/seed_phase2_qa.py:
  phase2.qa.rep.a / phase2.qa.rep.b / phase2.qa.manager / phase2.qa.inbound
(same password as the seeded dev admin: SEED_ADMIN_PASSWORD in .env.test).

Run:
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/seed_phase2d_qa.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from core.phone import phone_key  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402

PREFIX = "phase2d-qa-"
ORG_ID = "org-driven-by-assets"
AGENT_LIST = f"{PREFIX}agent-list"
BUYER_LIST = f"{PREFIX}buyer-list"
PROSPECT_LIST = f"{PREFIX}prospect-list"


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def main() -> None:
    assert_safe_database_environment("seed")
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise SystemExit("DATABASE_URL missing in .env.test")
    if "testdb" not in dsn and os.getenv("ALLOW_NON_TEST_DB") != "1":
        raise SystemExit("Refusing to seed a non-test database (set ALLOW_NON_TEST_DB=1).")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        now = datetime.now(timezone.utc)
        now_iso = iso(now)
        ops = {
            r["username"]: r["id"]
            for r in await conn.fetch(
                "SELECT id, username FROM operators WHERE organization_id=$1 "
                "AND username LIKE 'phase2.qa.%' AND deleted_at IS NULL",
                ORG_ID,
            )
        }
        rep_a = ops.get("phase2.qa.rep.a")
        rep_b = ops.get("phase2.qa.rep.b")
        if not rep_a or not rep_b:
            raise SystemExit("Run scripts/seed_phase2_qa.py first (Phase 2 QA operators missing).")

        # ── Cleanup prior phase2d QA rows ────────────────────────────────
        calls = await conn.fetch(
            "SELECT id, call_sid FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2",
            f"{PREFIX}%", "CA-phase2d-qa-%",
        )
        call_ids = [r["id"] for r in calls]
        call_sids = [r["call_sid"] for r in calls if r["call_sid"]]
        obs = await conn.fetch(
            """
            SELECT DISTINCT o.id FROM communication_obligations o
            LEFT JOIN communication_obligation_sources s
              ON s.obligation_id = o.id AND s.source_type='call_log'
            WHERE o.id LIKE $1 OR o.context_key LIKE $1 OR o.contact_id LIKE $1
               OR s.source_id = ANY($2::TEXT[])
            """,
            f"{PREFIX}%", call_ids,
        )
        ob_ids = [r["id"] for r in obs]
        if ob_ids:
            await conn.execute(
                "DELETE FROM communication_obligation_events WHERE obligation_id = ANY($1::TEXT[])",
                ob_ids,
            )
            await conn.execute(
                "DELETE FROM communication_obligation_sources WHERE obligation_id = ANY($1::TEXT[])",
                ob_ids,
            )
            await conn.execute(
                "DELETE FROM communication_notes WHERE obligation_id = ANY($1::TEXT[])",
                ob_ids,
            )
            await conn.execute(
                "DELETE FROM communication_obligations WHERE id = ANY($1::TEXT[])", ob_ids
            )
        await conn.execute(
            "DELETE FROM call_outcome_submissions WHERE call_log_id LIKE $1 OR call_sid = ANY($2::TEXT[])",
            f"{PREFIX}%", call_sids,
        )
        await conn.execute(
            "DELETE FROM communication_notes WHERE call_log_id = ANY($1::TEXT[]) OR id LIKE $2",
            call_ids, f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM contact_meaningful_interactions WHERE id LIKE $1 OR source_id = ANY($2::TEXT[])",
            f"{PREFIX}%", call_sids,
        )
        await conn.execute(
            "DELETE FROM relationship_status_history WHERE entity_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "UPDATE communication_suppressions SET revoked_at=$2 WHERE source_entity_id LIKE $1 AND revoked_at IS NULL",
            f"{PREFIX}%", now_iso,
        )
        await conn.execute(
            "DELETE FROM event_assignment_history WHERE event_id LIKE $1 OR event_id IN "
            "(SELECT id FROM events WHERE lead_id LIKE $2 OR agent_id LIKE $2 OR buyer_id LIKE $2)",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM events WHERE id LIKE $1 OR lead_id LIKE $2 OR agent_id LIKE $2 OR buyer_id LIKE $2 "
            "OR source_call_log_id LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM call_logs WHERE id = ANY($1::TEXT[]) OR call_sid = ANY($2::TEXT[])",
            call_ids, call_sids,
        )
        await conn.execute(
            "DELETE FROM campaign_memberships WHERE id LIKE $1 OR campaign_list_id LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM buyer_markets WHERE id LIKE $1 OR buyer_id LIKE $2", f"{PREFIX}%", f"{PREFIX}%"
        )
        await conn.execute("DELETE FROM leads WHERE id LIKE $1", f"{PREFIX}%")
        await conn.execute("DELETE FROM agents WHERE id LIKE $1", f"{PREFIX}%")
        await conn.execute("DELETE FROM buyers WHERE id LIKE $1", f"{PREFIX}%")
        await conn.execute("DELETE FROM campaign_lists WHERE id LIKE $1", f"{PREFIX}%")

        # ── QA lists ─────────────────────────────────────────────────────
        for list_id, name, list_type, is_buyer in (
            (AGENT_LIST, "Phase 2D QA Agents", "AGENT", 0),
            (BUYER_LIST, "Phase 2D QA Buyers", "BUYER", 1),
            (PROSPECT_LIST, "Phase 2D QA Prospects", "PROSPECT", 0),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_lists
                    (id, name, created_at, organization_id, list_type, is_buyer_list, auto_prune)
                VALUES ($1, $2, $3, $4, $5, $6, 0)
                """,
                list_id, name, now_iso, ORG_ID, list_type, is_buyer,
            )

        # ── QA contacts ──────────────────────────────────────────────────
        agent_id = f"{PREFIX}agent"
        agent_auto_id = f"{PREFIX}agent-auto"
        buyer_id = f"{PREFIX}buyer"
        lead_id = f"{PREFIX}lead"
        await conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, source, created_at, updated_at,
                organization_id, list_id, connection_status, do_not_contact,
                owner_operator_id, brokerage, licensed_city, licensed_state
            ) VALUES (
                $1,'QA Phase2D Agent','6155558001','manual',$2,$2,
                $3,$4,'Cold',0,NULL,'QA Realty','Nashville','TN'
            )
            """,
            agent_id, now_iso, ORG_ID, AGENT_LIST,
        )
        await conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, source, created_at, updated_at,
                organization_id, list_id, connection_status, do_not_contact,
                owner_operator_id, brokerage, licensed_city, licensed_state
            ) VALUES (
                $1,'QA Phase2D Agent Auto','6155558005','manual',$2,$2,
                $3,$4,'Cold',0,NULL,'QA Realty','Nashville','TN'
            )
            """,
            agent_auto_id, now_iso, ORG_ID, AGENT_LIST,
        )
        await conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source, created_at,
                updated_at, list_id, assigned_representative_id,
                relationship_status, do_not_contact
            ) VALUES ($1,$2,'QA Phase2D Buyer','6155558002','manual',$3,$3,$4,$5,'Active',0)
            """,
            buyer_id, ORG_ID, now_iso, BUYER_LIST, rep_a,
        )
        await conn.execute(
            """
            INSERT INTO buyer_markets (id, buyer_id, city, state, provenance, created_at)
            VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)
            """,
            f"{PREFIX}buyer-market", buyer_id, now_iso,
        )
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, list_id, buyer_intent,
                do_not_contact, assigned_representative_id, city, state
            ) VALUES (
                $1,'https://example.test/phase2d-qa','303 Phase2D Lane, Nashville, TN',
                'QA Phase2D Seller','6155558003','Prospect',$2,$2,$3,$4,1,0,$5,'Nashville','TN'
            )
            """,
            lead_id, now_iso, ORG_ID, PROSPECT_LIST, rep_a,
        )
        for mem_id, etype, eid, campaign_id in (
            (f"{PREFIX}mem-agent", "agent", agent_id, AGENT_LIST),
            (f"{PREFIX}mem-agent-auto", "agent", agent_auto_id, AGENT_LIST),
            (f"{PREFIX}mem-buyer", "buyer", buyer_id, BUYER_LIST),
            (f"{PREFIX}mem-lead", "lead", lead_id, PROSPECT_LIST),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id, campaign_list_id,
                    added_at, added_by_operator_id, membership_origin
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'manual')
                """,
                mem_id, ORG_ID, etype, eid, campaign_id, now_iso, rep_a,
            )

        # ── QA calls ─────────────────────────────────────────────────────
        # Unknown answered inbound caller awaiting an outcome.
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, direction, duration, disposition, created_at,
                operator_id, organization_id, contact_phone, contact_phone_key,
                contact_name_snapshot, from_phone_key, to_phone_key, provider_status,
                answered_by_operator_id, answered_at, ended_at,
                call_context, outcome_state
            ) VALUES (
                $1,$2,'inbound',45,NULL,$3,$4,$5,'6155558004',$6,NULL,$6,$7,'completed',
                $8,$3,$3,'inbound','required'
            )
            """,
            f"{PREFIX}call-unknown-inbound", "CA-phase2d-qa-unknown",
            iso(now - timedelta(minutes=35)), "phase2.qa.rep.a", ORG_ID,
            phone_key("6155558004"), phone_key("6155559000"), rep_a,
        )
        # Direct outbound call to QA buyer whose outcome is still outstanding
        # (for the Calls outstanding filter / resume flow).
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
                disposition, created_at, operator_id, organization_id,
                contact_phone, contact_phone_key, contact_name_snapshot,
                from_phone_key, to_phone_key, provider_status,
                initiated_by_operator_id, answered_at, ended_at,
                relationship_owner_operator_id_at_call, context_list_id,
                call_context, outcome_state
            ) VALUES (
                $1,$2,NULL,NULL,$3,'outbound',60,NULL,$4,$5,$6,
                '6155558002',$7,'QA Phase2D Buyer',$8,$7,'completed',
                $9,$4,$4,$9,$10,'direct','required'
            )
            """,
            f"{PREFIX}call-outstanding", "CA-phase2d-qa-outstanding",
            buyer_id, iso(now - timedelta(minutes=18)), "phase2.qa.rep.a", ORG_ID,
            phone_key("6155558002"), phone_key("6155558002"), rep_a, BUYER_LIST,
        )
        # Direct outbound call to QA lead whose outcome is still outstanding.
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
                disposition, created_at, operator_id, organization_id,
                contact_phone, contact_phone_key, contact_name_snapshot,
                from_phone_key, to_phone_key, provider_status,
                initiated_by_operator_id, answered_at, ended_at,
                relationship_owner_operator_id_at_call, context_list_id,
                call_context, outcome_state
            ) VALUES (
                $1,$2,$3,NULL,NULL,'outbound',55,NULL,$4,$5,$6,
                '6155558003',$7,'QA Phase2D Seller',$8,$7,'completed',
                $9,$4,$4,$9,$10,'direct','required'
            )
            """,
            f"{PREFIX}call-lead-outstanding", "CA-phase2d-qa-lead-outstanding",
            lead_id, iso(now - timedelta(minutes=12)), "phase2.qa.rep.a", ORG_ID,
            phone_key("6155558003"), phone_key("6155558003"), rep_a, PROSPECT_LIST,
        )
        # Earlier historical direct call for correction/backfill demonstrations.
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
                disposition, created_at, operator_id, organization_id,
                contact_phone, contact_phone_key, contact_name_snapshot,
                from_phone_key, to_phone_key, provider_status,
                initiated_by_operator_id, answered_at, ended_at,
                relationship_owner_operator_id_at_call, context_list_id,
                call_context, outcome_state, business_outcome, business_outcome_source,
                outcome_recorded_at, outcome_recorded_by_operator_id
            ) VALUES (
                $1,$2,NULL,NULL,$3,'outbound',80,'Answered',$4,$5,$6,
                '6155558002',$7,'QA Phase2D Buyer',$8,$7,'completed',
                $9,$4,$4,$9,$10,'direct','recorded','productive_conversation','employee',
                $4,$9
            )
            """,
            f"{PREFIX}call-recorded", "CA-phase2d-qa-recorded",
            buyer_id, iso(now - timedelta(minutes=8)), "phase2.qa.rep.a", ORG_ID,
            phone_key("6155558002"), phone_key("6155558002"), rep_a, BUYER_LIST,
        )
        await conn.execute(
            """
            UPDATE call_logs SET meaningful_interaction = 1 WHERE id = $1
            """,
            f"{PREFIX}call-recorded",
        )
        await conn.execute(
            """
            INSERT INTO contact_meaningful_interactions (
                id, organization_id, entity_type, entity_id, occurred_at,
                notes, logged_by_operator_id, source_type, source_id,
                created_at
            ) VALUES (
                $1,$2,'buyer',$3,$4,'Seeded meaningful conversation',
                $5,'call',$6,$4
            )
            """,
            f"{PREFIX}mi-recorded", ORG_ID, buyer_id,
            iso(now - timedelta(minutes=8)), rep_a, "CA-phase2d-qa-recorded",
        )

        # Linked appointment + relationship history on the recorded call so
        # the Calls detail attribution/actions timeline is demonstrable.
        future_at = iso(now + timedelta(days=1, hours=2))
        await conn.execute(
            """
            INSERT INTO events (
                id, buyer_id, event_time, outcome_notes, status, operator_id,
                created_at, updated_at, organization_id, assigned_operator_id,
                assigned_by_operator_id, assigned_at, event_purpose,
                source_call_log_id, booked_by_operator_id, booked_at
            ) VALUES (
                $1,$2,$3,'QA Phase2D appointment linked to recorded call','Pending',$4,
                $5,$5,$6,$7,$8,$5,'appointment',$9,$8,$5
            )
            """,
            f"{PREFIX}event-recorded", buyer_id, future_at, "phase2.qa.rep.a",
            iso(now - timedelta(minutes=7)), ORG_ID, rep_b, rep_a,
            f"{PREFIX}call-recorded",
        )
        await conn.execute(
            """
            INSERT INTO relationship_status_history (
                id, organization_id, entity_type, entity_id, previous_status,
                new_status, reason, notes, changed_by_operator_id, trigger_source,
                source_call_log_id, created_at
            ) VALUES (
                $1,$2,'buyer',$3,'Cold','Active',NULL,'QA Phase2D relationship update',
                $4,'call_outcome',$5,$6
            )
            """,
            f"{PREFIX}relhist-recorded", ORG_ID, buyer_id, rep_a,
            f"{PREFIX}call-recorded", iso(now - timedelta(minutes=7)),
        )

        print("Phase 2D QA seed complete (LOCAL testdb only).")
        print(f"Organization: {ORG_ID}")
        print(f"QA agent:   {agent_id} (6155558001) — /dialer/{AGENT_LIST}?type=agent")
        print(f"QA buyer:   {buyer_id} (6155558002) — /dialer/{BUYER_LIST}?type=buyer")
        print(f"QA lead:    {lead_id} (6155558003) — /dialer/{PROSPECT_LIST}?type=prospect")
        print(f"Unknown inbound call: {PREFIX}call-unknown-inbound")
        print(f"Outstanding direct call: {PREFIX}call-outstanding")
        print(f"Recorded call (correction/calls detail): {PREFIX}call-recorded")
        print("Logins: phase2.qa.rep.a / phase2.qa.rep.b / phase2.qa.manager — same password as dev admin")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
