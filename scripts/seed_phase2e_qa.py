"""
backend/scripts/seed_phase2e_qa.py

Seed clearly-marked synthetic Phase 2E Messages QA data into the LOCAL test DB
only. Idempotent: all phase2e-qa-* rows are deleted and recreated; unrelated QA
data (phase2-qa-*, phase2d-qa-*) is preserved. Never calls external services.

Run:
  APP_ENV=test DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/seed_phase2e_qa.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))

PREFIX = "phase2e-qa-"
ORG_ID = "org-driven-by-assets"
COMPANY_NUMBER = "+16155559000"
BUSINESS_PHONE = "+16155559000"
SETTINGS_DEFAULT = {
    "overdue_monitoring_enabled": 1,
    "timezone": "America/New_York",
    "business_days": "1,2,3,4,5",
    "business_start_minutes": 540,
    "business_end_minutes": 1020,
    "response_threshold_minutes": 120,
}


def now_dt() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def load_test_env() -> str:
    if os.getenv("APP_ENV") != "test" or os.getenv("DOTENV_FILE") != ".env.test":
        raise SystemExit("Set APP_ENV=test and DOTENV_FILE=.env.test explicitly before running.")
    env_path = BACKEND_DIR / ".env.test"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        if k in ("APP_ENV", "DOTENV_FILE"):
            continue
        os.environ.setdefault(k, v.strip())
    dsn = os.getenv("DATABASE_URL") or ""
    if "testdb" not in dsn or os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes"):
        raise SystemExit("Refusing: only local isolated testdb is allowed.")
    os.environ["APP_ENV"] = "test"
    os.environ["DOTENV_FILE"] = ".env.test"
    return dsn


async def cleanup(conn) -> None:
    like = f"{PREFIX}%"
    convs = await conn.fetch(
        "SELECT id FROM sms_conversations WHERE id LIKE $1",
        like,
    )
    conv_ids = [r["id"] for r in convs]
    if conv_ids:
        await conn.execute("DELETE FROM sms_message_media WHERE message_id IN (SELECT id FROM sms_messages WHERE conversation_id = ANY($1::text[]))", conv_ids)
        await conn.execute("DELETE FROM sms_message_status_events WHERE conversation_id = ANY($1::text[])", conv_ids)
        await conn.execute("DELETE FROM sms_messages WHERE conversation_id = ANY($1::text[])", conv_ids)
        await conn.execute("DELETE FROM sms_conversation_reads WHERE conversation_id = ANY($1::text[])", conv_ids)
        await conn.execute("DELETE FROM sms_conversation_identity_history WHERE conversation_id = ANY($1::text[])", conv_ids)
        await conn.execute("DELETE FROM sms_conversation_assignment_history WHERE conversation_id = ANY($1::text[])", conv_ids)
        await conn.execute("DELETE FROM sms_conversation_commitments WHERE conversation_id = ANY($1::text[])", conv_ids)
    obs = await conn.fetch(
        "SELECT id FROM communication_obligations WHERE conversation_id = ANY($1::text[]) OR id LIKE $2",
        conv_ids, like,
    )
    ob_ids = [r["id"] for r in obs]
    if ob_ids:
        await conn.execute("DELETE FROM communication_obligation_events WHERE obligation_id = ANY($1::text[])", ob_ids)
        await conn.execute("DELETE FROM communication_obligation_sources WHERE obligation_id = ANY($1::text[])", ob_ids)
        await conn.execute("DELETE FROM communication_notes WHERE obligation_id = ANY($1::text[]) OR conversation_id = ANY($2::text[])", ob_ids, conv_ids)
        await conn.execute("DELETE FROM communication_obligations WHERE id = ANY($1::text[])", ob_ids)
    await conn.execute("DELETE FROM sms_conversations WHERE id = ANY($1::text[])", conv_ids)
    await conn.execute("DELETE FROM contact_meaningful_interactions WHERE id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM events WHERE id LIKE $1 OR lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1", like)
    await conn.execute("DELETE FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2 OR lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1", like, "CA-phase2e-qa-%")
    await conn.execute("DELETE FROM communication_suppressions WHERE source_entity_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM buyer_markets WHERE id LIKE $1 OR buyer_id LIKE $1", like)
    await conn.execute("DELETE FROM leads WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM agents WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM buyers WHERE id LIKE $1", like)
    # Also remove stray synthetic contacts created during manual QA
    # (explicit "create contact" uses generated ids, not the QA prefix).
    for table, name_col in (("leads", "owner_name"), ("agents", "full_name"), ("buyers", "full_name")):
        try:
            await conn.execute(
                f"DELETE FROM {table} WHERE organization_id=$1 AND {name_col} LIKE 'QA Phase 2E%'",
                ORG_ID,
            )
        except Exception:
            pass
    await conn.execute("DELETE FROM campaign_lists WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM notifications WHERE entity_id LIKE $1 OR link LIKE $2", like, "%phase2e-qa-%")


async def main() -> None:
    dsn = load_test_env()
    from db.environment import assert_safe_database_environment
    assert_safe_database_environment("seed")
    from core.phone import phone_key
    from communications.obligations import CommunicationObligationService

    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        now = now_dt()
        now_iso = iso(now)
        ops = {
            r["username"]: r["id"]
            for r in await conn.fetch(
                "SELECT id, username FROM operators WHERE organization_id=$1 AND deleted_at IS NULL",
                ORG_ID,
            )
        }
        rep_a = ops.get("phase2.qa.rep.a")
        rep_b = ops.get("phase2.qa.rep.b")
        manager = ops.get("phase2.qa.manager")
        admin = ops.get("admin")
        if not (rep_a and rep_b and manager and admin):
            raise SystemExit("QA operators missing; run scripts/seed_phase2_qa.py first.")

        await cleanup(conn)
        await conn.execute(
            """
            INSERT INTO sms_response_settings (
                organization_id, overdue_monitoring_enabled, timezone,
                business_days, business_start_minutes, business_end_minutes,
                response_threshold_minutes, updated_by_operator_id, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (organization_id) DO UPDATE SET
                overdue_monitoring_enabled = EXCLUDED.overdue_monitoring_enabled,
                timezone = EXCLUDED.timezone,
                business_days = EXCLUDED.business_days,
                business_start_minutes = EXCLUDED.business_start_minutes,
                business_end_minutes = EXCLUDED.business_end_minutes,
                response_threshold_minutes = EXCLUDED.response_threshold_minutes,
                updated_by_operator_id = EXCLUDED.updated_by_operator_id,
                updated_at = EXCLUDED.updated_at
            """,
            ORG_ID, 1, "America/New_York", "1,2,3,4,5", 540, 1020, 120, admin, now_iso,
        )

        async def add_lead(suffix: str, phone: str, owner, *, dnc=0, address=None):
            lead_id = f"{PREFIX}lead-{suffix}"
            await conn.execute(
                """
                INSERT INTO leads (
                    id, source_url, address, owner_name, owner_phone, kanban_stage,
                    created_at, updated_at, organization_id, lead_source, buyer_intent,
                    do_not_contact, assigned_representative_id, city, state, notes
                ) VALUES ($1,'https://example.test',$2,$3,$4,'Prospect',$5,$5,$6,'phase2e_qa',0,$7,$8,'Nashville','TN',$9)
                """,
                lead_id, address or f"{suffix.replace('-', ' ').title()} Phase 2E Way, Nashville, TN",
                f"QA Phase 2E Seller {suffix.title()}", phone, now_iso, ORG_ID, dnc,
                owner, "Synthetic Phase 2E QA lead",
            )
            return lead_id

        async def add_agent(suffix: str, phone: str, owner):
            agent_id = f"{PREFIX}agent-{suffix}"
            await conn.execute(
                """
                INSERT INTO agents (
                    id, full_name, phone, source, created_at, updated_at,
                    organization_id, connection_status, do_not_contact,
                    owner_operator_id, brokerage, licensed_city, licensed_state
                ) VALUES ($1,$2,$3,'phase2e_qa',$4,$4,$5,'Active',0,$6,'QA Realty','Nashville','TN')
                """,
                agent_id, f"QA Phase 2E Agent {suffix.title()}", phone, now_iso, ORG_ID, owner,
            )
            return agent_id

        async def add_buyer(suffix: str, phone: str, owner):
            buyer_id = f"{PREFIX}buyer-{suffix}"
            await conn.execute(
                """
                INSERT INTO buyers (
                    id, organization_id, full_name, phone, source, created_at,
                    updated_at, assigned_representative_id, relationship_status,
                    do_not_contact, qualification_status
                ) VALUES ($1,$2,$3,$4,'manual',$5,$5,$6,'Active',0,'qualified')
                """,
                buyer_id, ORG_ID, f"QA Phase 2E Buyer {suffix.title()}", phone, now_iso, owner,
            )
            await conn.execute(
                "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) "
                "VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
                f"{PREFIX}bm-{suffix}", buyer_id, now_iso,
            )
            return buyer_id

        async def add_conversation(
            conv_id: str, kind: str, entity_id, phone: str, name: str,
            *, assigned=None, status="open", opted_out_at=None, created_at=None,
        ):
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    contact_name, status, opted_out_at, last_message_at, created_at,
                    deleted_at, assigned_operator_id, assigned_at, assigned_by_operator_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NULL,$11,$12,$13)
                """,
                conv_id, ORG_ID, kind, entity_id, phone, name, status, opted_out_at,
                created_at or now_iso, created_at or now_iso, assigned,
                (created_at or now_iso) if assigned else None,
                admin if assigned else None,
            )

        async def add_message(
            msg_id: str, conv_id: str, direction: str, body: str, created_at: datetime,
            *, operator_username=None, sender_id=None, status="sent", provider_status="delivered",
            origin="manual", is_batch=0, error_code=None, classification=None,
            from_phone=None, to_phone=None, template_key=None, batch_id=None,
        ) -> str:
            pkey = phone_key(from_phone) if from_phone else None
            tkey = phone_key(to_phone) if to_phone else None
            await conn.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status, message_sid,
                    operator_id, created_at, num_media, is_batch, organization_id,
                    from_phone, from_phone_key, to_phone, to_phone_key,
                    company_number, sender_operator_id, origin, classification,
                    provider_status, error_code, status_updated_at, template_key, batch_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$8,$21,$22)
                """,
                msg_id, conv_id, direction, body, status,
                f"SM-{msg_id}", operator_username, iso(created_at), is_batch, ORG_ID,
                from_phone, pkey, to_phone, tkey,
                (to_phone if direction == "inbound" else from_phone),
                sender_id, origin, classification,
                provider_status, error_code, template_key, batch_id,
            )
            await conn.execute(
                """
                INSERT INTO sms_message_status_events (
                    id, organization_id, conversation_id, message_id, message_sid,
                    provider_status, normalized_status, error_code, received_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT DO NOTHING
                """,
                f"evt-{msg_id}", ORG_ID, conv_id, msg_id, f"SM-{msg_id}",
                provider_status, status, error_code, iso(created_at),
            )
            await conn.execute(
                """
                UPDATE sms_conversations
                SET last_message_at=$2,
                    last_inbound_at=CASE WHEN $3='inbound' THEN $2 ELSE last_inbound_at END,
                    last_outbound_at=CASE WHEN $3='outbound' THEN $2 ELSE last_outbound_at END,
                    last_human_outbound_at=CASE WHEN $3='outbound' AND $4=0 THEN $2 ELSE last_human_outbound_at END
                WHERE id=$1
                """,
                conv_id, iso(created_at), direction, is_batch,
            )
            return msg_id

        ob_svc = CommunicationObligationService(conn)

        # 1) Needs Response (overdue) — relationship owner rep.a, unread inbound.
        lead_needs = await add_lead("needs", "+16155557001", rep_a)
        conv_needs = f"{PREFIX}conv-needs"
        await add_conversation(conv_needs, "prospect", lead_needs, "+16155557001", "QA Phase 2E Seller Needs", created_at=iso(now - timedelta(days=3)))
        in1 = await add_message(
            f"{PREFIX}msg-needs-in", conv_needs, "inbound",
            "Hi, I need to sell my property quickly. Can you make a cash offer?",
            now - timedelta(hours=4), from_phone="+16155557001", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        ob_needs = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_needs, message_id=in1,
            occurred_at=iso(now - timedelta(days=3)), relationship_owner_id=rep_a,
        )
        await conn.execute(
            "UPDATE communication_obligations SET cycle_started_at=$2, first_required_attention_at=$2 WHERE id=$1",
            ob_needs["id"], iso(now - timedelta(days=3)),
        )
        # Recent answered call for the Needs Response seller so the Messages
        # context panel demonstrates "Resolve text with this call" (cross-channel).
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, direction, duration, disposition,
                created_at, operator_id, organization_id, answered_at,
                provider_status, business_outcome, meaningful_interaction, contact_phone
            ) VALUES ($1,$2,$3,'outbound',140,'Answered',$4,'phase2.qa.rep.a',$5,$4,'completed','brief_contact',0,$6)
            """,
            f"{PREFIX}call-needs", "CA-phase2e-qa-needs", lead_needs,
            iso(now - timedelta(minutes=45)), ORG_ID, "+16155557001",
        )
        # Callback obligation for the same seller/phone so Calls → Resolve can
        # demonstrate the contact-scoped SMS evidence picker against these messages.
        callback_ob_id = f"{PREFIX}callback-sms-evidence"
        await conn.execute(
            """
            INSERT INTO communication_obligations (
                id, organization_id, kind, channel, state, phone_key, context_key,
                contact_type, contact_id, origin, relationship_owner_id,
                first_required_attention_at, last_activity_at,
                source_count, attempt_count, created_at, updated_at
            ) VALUES ($1,$2,'callback','call','needs_callback',$3,'',
                      'lead',$4,'employee_created',$5,$6,$6,0,0,$6,$6)
            """,
            callback_ob_id, ORG_ID, phone_key("+16155557001"), lead_needs,
            rep_a, now_iso,
        )
        await conn.execute(
            "INSERT INTO communication_notes (id, organization_id, conversation_id, obligation_id, author_operator_id, body, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7)",
            f"{PREFIX}note-needs", ORG_ID, conv_needs, ob_needs["id"], rep_a,
            "QA internal note: seller mentioned a fast closing timeline.", iso(now - timedelta(hours=1)),
        )

        # 2) Awaiting Customer + meaningful episode + successful manual reply.
        lead_await = await add_lead("awaiting", "+16155557002", rep_a)
        conv_await = f"{PREFIX}conv-awaiting"
        await add_conversation(conv_await, "prospect", lead_await, "+16155557002", "QA Phase 2E Seller Awaiting", assigned=rep_a, created_at=iso(now - timedelta(days=1)))
        in2 = await add_message(
            f"{PREFIX}msg-await-in", conv_await, "inbound",
            "Yes, I am interested in a cash offer for my house.",
            now - timedelta(hours=5), from_phone="+16155557002", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        ob_await = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_await, message_id=in2,
            occurred_at=iso(now - timedelta(hours=5)), relationship_owner_id=rep_a,
        )
        out2 = await add_message(
            f"{PREFIX}msg-await-out", conv_await, "outbound",
            "Thanks! I can walk you through the process today. What time works best?",
            now - timedelta(hours=4), operator_username="phase2.qa.rep.a", sender_id=rep_a,
            status="delivered", provider_status="delivered", origin="manual",
            from_phone=COMPANY_NUMBER, to_phone="+16155557002",
        )
        await ob_svc.record_outbound_message(
            organization_id=ORG_ID, conversation_id=conv_await, message_id=out2,
            occurred_at=iso(now - timedelta(hours=4)), operator_id=rep_a,
        )
        await conn.execute(
            "INSERT INTO contact_meaningful_interactions (id, organization_id, entity_type, entity_id, source_type, source_id, notes, logged_by_operator_id, occurred_at, created_at) "
            "VALUES ($1,$2,'lead',$3,'sms_episode',$4,$5,$6,$7,$7)",
            f"{PREFIX}meaningful-await", ORG_ID, lead_await,
            f"{ob_await['id']}:{ob_await.get('cycle_started_at') or iso(now - timedelta(hours=5))}",
            "Synthetic QA meaningful SMS episode", rep_a, iso(now - timedelta(hours=4)),
        )

        # 3) Unassigned shared-queue Needs Response.
        lead_unassigned = await add_lead("unassigned", "+16155557003", None)
        conv_unassigned = f"{PREFIX}conv-unassigned"
        await add_conversation(conv_unassigned, "prospect", lead_unassigned, "+16155557003", "QA Phase 2E Seller Unassigned", created_at=iso(now - timedelta(hours=1)))
        in3 = await add_message(
            f"{PREFIX}msg-unassigned-in", conv_unassigned, "inbound",
            "Is anyone available to talk about my house?",
            now - timedelta(hours=1), from_phone="+16155557003", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_unassigned, message_id=in3,
            occurred_at=iso(now - timedelta(hours=1)), relationship_owner_id=None,
        )

        # 4) Scheduled appointment commitment (Awaiting Customer).
        lead_sched = await add_lead("scheduled", "+16155557004", rep_b)
        conv_sched = f"{PREFIX}conv-scheduled"
        await add_conversation(conv_sched, "prospect", lead_sched, "+16155557004", "QA Phase 2E Seller Scheduled", assigned=rep_b, created_at=iso(now - timedelta(days=1)))
        in4 = await add_message(
            f"{PREFIX}msg-sched-in", conv_sched, "inbound",
            "Thursday afternoon would work for a walkthrough.",
            now - timedelta(days=1), from_phone="+16155557004", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        ob_sched = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_sched, message_id=in4,
            occurred_at=iso(now - timedelta(days=1)), relationship_owner_id=rep_b,
        )
        out4 = await add_message(
            f"{PREFIX}msg-sched-out", conv_sched, "outbound",
            "Thursday at 2 PM is confirmed. I will bring the offer details.",
            now - timedelta(hours=23), operator_username="phase2.qa.rep.b", sender_id=rep_b,
            status="delivered", provider_status="delivered", origin="manual",
            from_phone=COMPANY_NUMBER, to_phone="+16155557004",
        )
        await ob_svc.record_outbound_message(
            organization_id=ORG_ID, conversation_id=conv_sched, message_id=out4,
            occurred_at=iso(now - timedelta(hours=23)), operator_id=rep_b,
        )
        sched_time = now + timedelta(days=1)
        event_id = f"{PREFIX}event-appointment"
        await conn.execute(
            """
            INSERT INTO events (
                id, lead_id, event_time, outcome_notes, status, created_at,
                updated_at, operator_id, organization_id, assigned_operator_id,
                assigned_by_operator_id, assigned_at, event_purpose,
                booked_by_operator_id, booked_at
            ) VALUES ($1,$2,$3,'QA Phase 2E walkthrough','Pending',$4,$4,'phase2.qa.rep.b',$5,$6,$6,$4,'appointment',$6,$4)
            """,
            event_id, lead_sched, iso(sched_time), now_iso, ORG_ID, rep_b,
        )
        await conn.execute(
            """
            INSERT INTO sms_conversation_commitments (
                id, organization_id, conversation_id, obligation_id, event_id,
                commitment_type, scheduled_for, status, notes,
                created_by_operator_id, assigned_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,'appointment',$6,'pending','QA Phase 2E walkthrough',$7,$8,$9,$9)
            """,
            f"{PREFIX}commit-sched", ORG_ID, conv_sched, ob_sched["id"], event_id,
            iso(sched_time), rep_b, rep_b, now_iso,
        )

        # 5) Overdue scheduled follow-up commitment.
        lead_overdue = await add_lead("overdue-commit", "+16155557005", rep_b)
        conv_overdue = f"{PREFIX}conv-overdue"
        await add_conversation(conv_overdue, "prospect", lead_overdue, "+16155557005", "QA Phase 2E Follow-up Overdue", assigned=rep_b, created_at=iso(now - timedelta(days=2)))
        in5 = await add_message(
            f"{PREFIX}msg-overdue-in", conv_overdue, "inbound",
            "Can you follow up with me next week?",
            now - timedelta(days=2), from_phone="+16155557005", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_overdue, message_id=in5,
            occurred_at=iso(now - timedelta(days=2)), relationship_owner_id=rep_b,
        )
        out5 = await add_message(
            f"{PREFIX}msg-overdue-out", conv_overdue, "outbound",
            "I will follow up next week as requested.",
            now - timedelta(days=2) + timedelta(hours=1), operator_username="phase2.qa.rep.b", sender_id=rep_b,
            status="delivered", provider_status="delivered", origin="manual",
            from_phone=COMPANY_NUMBER, to_phone="+16155557005",
        )
        await ob_svc.record_outbound_message(
            organization_id=ORG_ID, conversation_id=conv_overdue, message_id=out5,
            occurred_at=iso(now - timedelta(days=2) + timedelta(hours=1)), operator_id=rep_b,
        )
        overdue_at = now - timedelta(minutes=45)
        event5 = f"{PREFIX}event-followup"
        await conn.execute(
            """
            INSERT INTO events (
                id, lead_id, event_time, outcome_notes, status, created_at,
                updated_at, operator_id, organization_id, assigned_operator_id,
                assigned_by_operator_id, assigned_at, event_purpose,
                booked_by_operator_id, booked_at
            ) VALUES ($1,$2,$3,'QA overdue follow-up','Pending',$4,$4,'phase2.qa.rep.b',$5,$6,$6,$4,'follow_up',$6,$4)
            """,
            event5, lead_overdue, iso(overdue_at), now_iso, ORG_ID, rep_b,
        )
        await conn.execute(
            """
            INSERT INTO sms_conversation_commitments (
                id, organization_id, conversation_id, event_id, commitment_type,
                scheduled_for, status, notes, created_by_operator_id,
                assigned_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,'follow_up',$5,'pending','QA overdue follow-up',$6,$7,$8,$8)
            """,
            f"{PREFIX}commit-overdue", ORG_ID, conv_overdue, event5,
            iso(overdue_at), rep_b, rep_b, now_iso,
        )

        # 6) Unknown sender (triage).
        conv_unknown = f"{PREFIX}conv-unknown"
        await add_conversation(conv_unknown, "unknown", None, "+16155557006", None, created_at=iso(now - timedelta(minutes=20)))
        in6 = await add_message(
            f"{PREFIX}msg-unknown-in", conv_unknown, "inbound",
            "Who is this? I got a text about my property.",
            now - timedelta(minutes=20), from_phone="+16155557006", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_unknown, message_id=in6,
            occurred_at=iso(now - timedelta(minutes=20)), relationship_owner_id=None,
        )

        # 7) Restricted / DNC opted-out thread.
        lead_dnc = await add_lead("dnc", "+16155557007", rep_b, dnc=1)
        conv_dnc = f"{PREFIX}conv-dnc"
        await add_conversation(conv_dnc, "prospect", lead_dnc, "+16155557007", "QA Phase 2E Restricted DNC", status="closed", opted_out_at=iso(now - timedelta(hours=3)), created_at=iso(now - timedelta(hours=4)))
        await add_message(
            f"{PREFIX}msg-dnc-in", conv_dnc, "inbound", "STOP",
            now - timedelta(hours=3), from_phone="+16155557007", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="opt_out",
        )
        await conn.execute(
            "INSERT INTO communication_suppressions (id, organization_id, organization_scope, channel, scope, address_key, reason, source, source_entity_type, source_entity_id, created_at) "
            "VALUES ($1,$2,'organization','all','all',$3,'do_not_contact','manual_dnc','lead',$4,$5)",
            f"{PREFIX}supp-dnc", ORG_ID, phone_key("+16155557007"), lead_dnc, iso(now - timedelta(hours=3)),
        )

        # 8) Shared phone requiring triage (two lead records share one number).
        await add_lead("shared-one", "+16155557008", None)
        await add_lead("shared-two", "+16155557008", None)
        conv_shared = f"{PREFIX}conv-shared"
        await add_conversation(conv_shared, "unknown", None, "+16155557008", None, created_at=iso(now - timedelta(hours=2)))
        in8 = await add_message(
            f"{PREFIX}msg-shared-in", conv_shared, "inbound",
            "Which of my properties is this about?",
            now - timedelta(hours=2), from_phone="+16155557008", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_shared, message_id=in8,
            occurred_at=iso(now - timedelta(hours=2)), relationship_owner_id=None,
        )

        # 9) Agent thread with failed outbound message + retry control.
        agent_failed = await add_agent("retry", "+16155557009", rep_a)
        conv_agent = f"{PREFIX}conv-agent-failed"
        await add_conversation(conv_agent, "agent", agent_failed, "+16155557009", "QA Phase 2E Agent Retry", assigned=rep_a, created_at=iso(now - timedelta(hours=3)))
        in9 = await add_message(
            f"{PREFIX}msg-agent-in", conv_agent, "inbound",
            "Please send me the offer details for 42 Oak Street.",
            now - timedelta(hours=3), from_phone="+16155557009", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        ob_agent = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_agent, message_id=in9,
            occurred_at=iso(now - timedelta(hours=3)), relationship_owner_id=rep_a,
        )
        await add_message(
            f"{PREFIX}msg-agent-out-failed", conv_agent, "outbound",
            "Here are the offer details for 42 Oak Street.",
            now - timedelta(hours=2), operator_username="phase2.qa.rep.a", sender_id=rep_a,
            status="failed", provider_status="undelivered", error_code="provider_http_500",
            origin="manual", from_phone=COMPANY_NUMBER, to_phone="+16155557009",
        )

        # 10) Buyer thread explicitly resolved using linked call evidence.
        buyer_res = await add_buyer("resolved", "+16155557010", rep_a)
        conv_buyer = f"{PREFIX}conv-buyer-resolved"
        await add_conversation(conv_buyer, "buyer", buyer_res, "+16155557010", "QA Phase 2E Buyer Resolved", assigned=rep_a, created_at=iso(now - timedelta(hours=6)))
        in10 = await add_message(
            f"{PREFIX}msg-buyer-in", conv_buyer, "inbound",
            "Can we discuss the assignment fee?",
            now - timedelta(hours=6), from_phone="+16155557010", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="human",
        )
        ob_buyer = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_buyer, message_id=in10,
            occurred_at=iso(now - timedelta(hours=6)), relationship_owner_id=rep_a,
        )
        call_id = f"{PREFIX}call-buyer"
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, buyer_id, direction, duration, disposition,
                created_at, operator_id, organization_id, answered_at,
                provider_status, business_outcome, meaningful_interaction, contact_phone
            ) VALUES ($1,$2,$3,'outbound',210,'Answered',$4,'phase2.qa.rep.a',$5,$4,'completed','productive_conversation',1,$6)
            """,
            call_id, f"CA-phase2e-qa-buyer", buyer_res, iso(now - timedelta(hours=5)), ORG_ID, "+16155557010",
        )
        await ob_svc.resolve(
            ob_buyer["id"], organization_id=ORG_ID, actor_operator_id=rep_a,
            reason="phone_call", source_type="call_log", source_id=call_id,
            resolution_channel="call",
        )
        await conn.execute(
            "INSERT INTO communication_notes (id, organization_id, conversation_id, obligation_id, author_operator_id, body, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7)",
            f"{PREFIX}note-buyer", ORG_ID, conv_buyer, ob_buyer["id"], rep_a,
            "QA resolved by phone call (linked call evidence).", iso(now - timedelta(hours=5)),
        )

        # 11) Dismissed spam thread.
        lead_spam = await add_lead("spam", "+16155557011", None)
        conv_spam = f"{PREFIX}conv-dismissed"
        await add_conversation(conv_spam, "prospect", lead_spam, "+16155557011", "QA Phase 2E Dismissed Spam", status="closed", created_at=iso(now - timedelta(hours=8)))
        in11 = await add_message(
            f"{PREFIX}msg-spam-in", conv_spam, "inbound",
            "We offer SEO and website design services for real estate investors.",
            now - timedelta(hours=8), from_phone="+16155557011", to_phone=COMPANY_NUMBER,
            status="sent", provider_status="received", origin="inbound", classification="spam",
        )
        ob_spam = await ob_svc.record_inbound_message(
            organization_id=ORG_ID, conversation_id=conv_spam, message_id=in11,
            occurred_at=iso(now - timedelta(hours=8)), relationship_owner_id=None,
        )
        await ob_svc.dismiss(
            ob_spam["id"], organization_id=ORG_ID, actor_operator_id=admin,
            reason="spam", notes="Synthetic QA spam vendor",
        )

        # ── Synthetic Directory campaigns for empty-state QA ────────────────
        # Preserves the existing Phase 1 "QA Phase 1: Nashville Directory"
        # scenario untouched; these are separate phase2e-qa-* campaigns.
        synthetic_dir_list = f"{PREFIX}directory-mixed"
        empty_campaign_list = f"{PREFIX}directory-empty"
        for lid, name in (
            (synthetic_dir_list, "QA Phase 2E Synthetic Directory (Mixed Eligibility)"),
            (empty_campaign_list, "QA Phase 2E Empty Campaign (0 Agents)"),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, list_type,
                    is_directory, auto_prune
                ) VALUES ($1,$2,$3,$4,'AGENT',1,0)
                """,
                lid, name, now_iso, ORG_ID,
            )
        directory_agents = [
            # (id, full_name, phone, owner, status, dnc)
            (f"{PREFIX}agent-dir-eligible", "QA Phase 2E Directory Eligible", "+16155557101", None, "Cold", 0),
            (f"{PREFIX}agent-dir-owned", "QA Phase 2E Directory Owned", "+16155557102", rep_a, "Cold", 0),
            (f"{PREFIX}agent-dir-active", "QA Phase 2E Directory Active", "+16155557103", None, "Active", 0),
            (f"{PREFIX}agent-dir-dnc", "QA Phase 2E Directory DNC", "+16155557104", None, "Cold", 1),
            (f"{PREFIX}agent-dir-disqualified", "QA Phase 2E Directory Disqualified", "+16155557105", None, "Disqualified", 0),
        ]
        for aid, full_name, phone, owner, status, dnc in directory_agents:
            await conn.execute(
                """
                INSERT INTO agents (
                    id, full_name, phone, source, created_at, updated_at,
                    organization_id, list_id, connection_status,
                    do_not_contact, owner_operator_id, brokerage, phone_type,
                    licensed_city, licensed_state
                ) VALUES ($1,$2,$3,'phase2e_qa',$4,$4,$5,$6,$7,$8,$9,'QA Phase 2E Realty','directory','Nashville','TN')
                """,
                aid, full_name, phone, now_iso, ORG_ID, synthetic_dir_list,
                status, dnc, owner,
            )

        print(json.dumps({
            "seeded": True,
            "prefix": PREFIX,
            "conversations": 11,
            "qa_directory_campaign": synthetic_dir_list,
            "qa_empty_campaign": empty_campaign_list,
            "qa_directory_expected": {
                "scope_total": 5,
                "eligible_shared_cold": 1,
                "excluded": {
                    "assigned_to_representative": 1,
                    "established_relationship": 1,
                    "suppressed": 1,
                    "disqualified": 1,
                },
            },
            "accounts": ["admin", "phase2.qa.manager", "phase2.qa.rep.a", "phase2.qa.rep.b"],
            "password_source": "SEED_ADMIN_PASSWORD in backend/.env.test",
            "company_number": COMPANY_NUMBER,
        }, indent=2))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
