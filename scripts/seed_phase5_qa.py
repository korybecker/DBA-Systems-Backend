"""
backend/scripts/seed_phase5_qa.py

Idempotent Phase 5A/5B QA seed (local isolated testdb ONLY). Builds on the
synthetic Phase 2-4 QA scenarios without modifying them: all rows use the
`phase5-qa-` prefix and are deleted/recreated on each run. Never calls any
external integration.

Seeds representative Agents, Buyers and Seller Prospects with overlapping but
explicitly linked calls, SMS, Calendar commitments, callback/SMS obligations,
notes, ownership/relationship history, deal/transaction evidence and bulk
communication recipient records.

Run:
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test';
  backend/venv/Scripts/python backend/scripts/seed_phase5_qa.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))

PREFIX = "phase5-qa-"
ORG_ID = "org-driven-by-assets"
PHONE_BASE = "61555595"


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
        os.environ.setdefault(k, v.strip().strip('"').strip("'"))
    dsn = os.getenv("DATABASE_URL") or ""
    lower = dsn.lower()
    if (
        "testdb" not in lower
        or not ("localhost" in lower or "127.0.0.1" in lower)
        or os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes")
    ):
        raise SystemExit("Refusing: only local isolated testdb is allowed.")
    os.environ["APP_ENV"] = "test"
    os.environ["DOTENV_FILE"] = ".env.test"
    return dsn


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def cleanup(conn: asyncpg.Connection) -> None:
    like = f"{PREFIX}%"
    statements = [
        ("sms_batch_recipients", "id LIKE $1 OR batch_id LIKE $1", (like,)),
        ("sms_batches", "id LIKE $1", (like,)),
        ("sms_conversation_commitments", "id LIKE $1 OR conversation_id LIKE $1", (like,)),
        ("sms_conversation_identity_history", "id LIKE $1 OR conversation_id LIKE $1", (like,)),
        ("communication_notes", "id LIKE $1", (like,)),
        ("communication_obligation_events", "id LIKE $1 OR obligation_id LIKE $1", (like,)),
        ("communication_obligation_sources", "obligation_id LIKE $1", (like,)),
        ("communication_obligations", "id LIKE $1", (like,)),
        ("contact_meaningful_interactions", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("sms_message_status_events", "id LIKE $1 OR message_id LIKE $1", (like,)),
        ("sms_messages", "id LIKE $1 OR conversation_id LIKE $1", (like,)),
        ("sms_conversations", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("call_outcome_submissions", "id LIKE $1 OR call_log_id LIKE $1", (like,)),
        ("call_logs", "id LIKE $1 OR call_sid LIKE $2", (like, "CA-phase5-qa-%")),
        ("document_events", "id LIKE $1 OR document_id LIKE $1", (like,)),
        ("deal_task_events", "id LIKE $1 OR deal_id LIKE $1 OR task_id LIKE $1", (like,)),
        ("deal_tasks", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_handoff_events", "id LIKE $1 OR handoff_id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_handoffs", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_assignment_agreements", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_assignment_templates", "id LIKE $1", (like,)),
        ("deal_responsibility_history", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_responsibilities", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_marketing_cycles", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_collaborators", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_readiness_items", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("documents", "id LIKE $1", (like,)),
        ("deal_events", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_receipts", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deal_buyer_engagements", "id LIKE $1 OR deal_id LIKE $1", (like,)),
        ("deals", "id LIKE $1", (like,)),
        ("blast_recipients", "id LIKE $1 OR blast_id LIKE $1", (like,)),
        ("blast_queue", "id LIKE $1", (like,)),
        ("marketing_sends", "id LIKE $1 OR entry_id LIKE $1", (like,)),
        ("marketing_entries", "id LIKE $1", (like,)),
        ("event_reschedule_history", "id LIKE $1 OR event_id LIKE $1", (like,)),
        ("event_assignment_history", "id LIKE $1 OR event_id LIKE $1", (like,)),
        ("opportunity_handoff_events", "id LIKE $1 OR handoff_id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("opportunity_handoffs", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("lead_opportunity_responsibility_history", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("events", "id LIKE $1 OR lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1", (like,)),
        ("lead_stage_history", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("work_allocations", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("buyer_qualification_history", "id LIKE $1 OR buyer_id LIKE $1", (like,)),
        ("relationship_status_history", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("relationship_ownership_history", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("contact_acquisition_events", "id LIKE $1 OR entity_id LIKE $1", (like,)),
        ("contact_work_state", "entity_id LIKE $1", (like,)),
        ("leads", "id LIKE $1", (like,)),
        ("agents", "id LIKE $1", (like,)),
        ("buyers", "id LIKE $1", (like,)),
        ("operator_presence", "operator_id LIKE $1", (like,)),
        ("operators", "id LIKE $1 OR username LIKE $2", (like, "phase5.qa.%")),
    ]
    for table, where, params in statements:
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {where}", *params)
        except Exception as exc:
            print(f"cleanup skip {table}: {exc}")


async def resolve_operators(conn: asyncpg.Connection) -> dict[str, str]:
    rows = await conn.fetch(
        "SELECT id, username FROM operators WHERE organization_id = $1 AND deleted_at IS NULL",
        ORG_ID,
    )
    by_name = {r["username"]: r["id"] for r in rows}
    by_id = {r["id"]: r["username"] for r in rows}
    admin = by_name.get("admin")
    if not admin:
        admin_row = await conn.fetchrow(
            "SELECT id FROM operators WHERE organization_id=$1 AND role='admin' AND deleted_at IS NULL LIMIT 1",
            ORG_ID,
        )
        admin = admin_row["id"] if admin_row else None
    rep = by_name.get("phase4.qa.setter") or by_name.get("phase4.qa.fullcycle") or admin
    other = by_name.get("phase4.qa.fullcycle") or by_name.get("phase4.qa.dispo") or admin
    manager = by_name.get("phase4.qa.manager") or admin
    if not (rep and other and manager):
        raise SystemExit("No local operators found in org-driven-by-assets; run Phase 2-4 seeds first.")
    return {
        "rep": rep,
        "other": other,
        "manager": manager,
        "admin": admin or manager,
        "rep_username": by_id.get(rep, "admin"),
        "other_username": by_id.get(other, by_id.get(rep, "admin")),
    }


async def seed(conn: asyncpg.Connection, ops: dict[str, str]) -> None:
    now = datetime.now(timezone.utc)
    # Training-restricted synthetic account (shares the dev QA password hash;
    # no production access; training context is isolated to its sandbox).
    admin_hash = await conn.fetchval(
        "SELECT password_hash FROM operators WHERE organization_id=$1 AND username='admin' AND deleted_at IS NULL",
        ORG_ID,
    )
    if admin_hash:
        await conn.execute(
            """
            INSERT INTO operators (
                id, username, password_hash, created_at, first_name, last_name,
                role, organization_id, is_active, prospect_dialer_access,
                agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
                training_required, training_requalification_required,
                training_qualified_at
            ) VALUES ($1,'phase5.qa.training',$2,$3,'Phase5','QA Training','employee',$4,1,0,0,0,0,1,0,NULL)
            """,
            f"{PREFIX}operator-training", admin_hash, iso(now - timedelta(days=1)), ORG_ID,
        )
        # Department-restricted QA accounts for Messages identity authorization.
        for suffix, first, prospect, agent, buyer in (
            ("acquisitions", "Acquisitions", 1, 0, 0),
            ("dispositions", "Dispositions", 0, 0, 1),
        ):
            await conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, prospect_dialer_access,
                    agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
                    training_required, training_requalification_required,
                    training_qualified_at
                ) VALUES ($1,$2,$3,$4,$5,'QA','employee',$6,1,$7,$8,$9,0,0,0,NULL)
                """,
                f"{PREFIX}operator-{suffix}", f"phase5.qa.{suffix}", admin_hash,
                iso(now - timedelta(days=1)), first, ORG_ID, prospect, agent, buyer,
            )
    rep = ops["rep"]
    other = ops["other"]
    rep_username = ops["rep_username"]

    # â”€â”€ Agent: shared phone duplicate + explicit conversation + treatment â”€â”€
    agent_a = f"{PREFIX}agent-a"
    agent_b = f"{PREFIX}agent-b"
    for aid, name, phone, owner in (
        (agent_a, "Phase5 QA Agent Alice", f"{PHONE_BASE}01", rep),
        (agent_b, "Phase5 QA Agent Bob (shared line)", f"{PHONE_BASE}01", other),
    ):
        await conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, created_at, updated_at, source, organization_id,
                connection_status, owner_operator_id, relationship_established_at,
                last_meaningful_interaction_at, next_check_in_at, licensed_city,
                licensed_state, do_not_contact
            ) VALUES ($1,$2,$3,$4,$4,'manual',$5,'Active',$6,$7,$8,NULL,'Nashville','TN',0)
            """,
            aid, name, phone, iso(now - timedelta(days=60)), ORG_ID, owner,
            iso(now - timedelta(days=50)), iso(now - timedelta(days=25)),
        )
    # Agent call + SMS individual + upcoming callback event + bulk SMS.
    call_agent = f"{PREFIX}call-agent-1"
    await conn.execute(
        """
        INSERT INTO call_logs (
            id, call_sid, agent_id, direction, duration, created_at, operator_id,
            organization_id, business_outcome, business_outcome_source,
            outcome_recorded_at, outcome_recorded_by_operator_id,
            initiated_by_operator_id, outcome_state, provider_status
        ) VALUES ($1,$2,$3,'outbound',78,$4,$5,$6,'productive_conversation','employee',$4,$7,$7,'recorded','completed')
        """,
        call_agent, f"CA-{PREFIX}agent-1", agent_a, iso(now - timedelta(days=3)),
        None, ORG_ID, rep,
    )
    conv_agent = f"{PREFIX}conv-agent-a"
    await conn.execute(
        """
        INSERT INTO sms_conversations (
            id, organization_id, entity_kind, entity_id, contact_phone, contact_name,
            status, last_message_at, created_at, assigned_operator_id
        ) VALUES ($1,$2,'agent',$3,$4,'Phase5 QA Agent Alice','open',$5,$5,$6)
        """,
        conv_agent, ORG_ID, agent_a, f"{PHONE_BASE}01", iso(now - timedelta(days=10)), rep,
    )
    for idx, (direction, body, status, delta, sender) in enumerate(
        [
            ("inbound", "Yes, send me the details for 123 Main St.", "delivered", 4, None),
            ("outbound", "Just sent â€” let me know your thoughts.", "delivered", 3, rep),
        ]
    ):
        await conn.execute(
            """
            INSERT INTO sms_messages (
                id, conversation_id, direction, body, status, created_at,
                organization_id, is_batch, sender_operator_id
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,0,$8)
            """,
            f"{PREFIX}sms-agent-{idx}", conv_agent, direction, body, status,
            iso(now - timedelta(days=delta)), ORG_ID, sender,
        )
    agent_event = f"{PREFIX}event-agent-callback"
    await conn.execute(
        """
        INSERT INTO events (
            id, agent_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at, assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'callback',$7,$4,$7)
        """,
        agent_event, agent_a, iso(now + timedelta(hours=4)), iso(now - timedelta(hours=2)),
        rep_username, ORG_ID, rep,
    )
    await conn.execute(
        """
        INSERT INTO communication_obligations (
            id, organization_id, kind, channel, state, phone_key, context_key,
            contact_type, contact_id, scheduled_event_id, scheduled_for, origin,
            first_required_attention_at, last_activity_at, source_count, attempt_count,
            created_at, updated_at, assigned_operator_id, relationship_owner_id,
            scheduled_by_operator_id
        ) VALUES ($1,$2,'callback','call','scheduled',$3,'','agent',$4,$5,$6,'missed_inbound_call',$7,$7,1,0,$8,$8,$9,$9,$9)
        """,
        f"{PREFIX}ob-callback-agent", ORG_ID, f"{PHONE_BASE}01", agent_a, agent_event,
        iso(now + timedelta(hours=4)), iso(now - timedelta(hours=3)), iso(now - timedelta(hours=3)), rep,
    )
    await conn.execute(
        """
        INSERT INTO sms_batches (id, organization_id, created_by_operator_id, template_key, body_preview, status, created_at, updated_at)
        VALUES ($1,$2,$3,'agent_listing_alert','New listing alert for your market','completed',$4,$4)
        """,
        f"{PREFIX}batch-agent", ORG_ID, rep, iso(now - timedelta(days=6)),
    )
    await conn.execute(
        """
        INSERT INTO sms_batch_recipients (id, batch_id, organization_id, entity_kind, entity_id, phone, status, created_at, updated_at)
        VALUES ($1,$2,$3,'agent',$4,$5,'sent',$6,$6)
        """,
        f"{PREFIX}batch-recip-agent", f"{PREFIX}batch-agent", ORG_ID, agent_a,
        f"{PHONE_BASE}01", iso(now - timedelta(days=6)),
    )

    # â”€â”€ Buyer: call, SMS, appointment, parked review, bulk blast + deal link â”€â”€
    buyer_id = f"{PREFIX}buyer-1"
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, source, created_at, updated_at,
            assigned_representative_id, relationship_status, do_not_contact,
            relationship_established_at, last_meaningful_interaction_at
        ) VALUES ($1,$2,'Phase5 QA Buyer Carla',$3,'import',$4,$4,$5,'Nurture',0,$6,$7)
        """,
        buyer_id, ORG_ID, f"{PHONE_BASE}02", iso(now - timedelta(days=45)), rep,
        iso(now - timedelta(days=40)), iso(now - timedelta(days=30)),
    )
    call_buyer = f"{PREFIX}call-buyer-1"
    await conn.execute(
        """
        INSERT INTO call_logs (
            id, call_sid, buyer_id, direction, duration, created_at, operator_id,
            organization_id, business_outcome, business_outcome_source,
            outcome_recorded_at, outcome_recorded_by_operator_id,
            initiated_by_operator_id, outcome_state, provider_status
        ) VALUES ($1,$2,$3,'inbound',120,$4,NULL,$5,'productive_conversation','employee',$4,$6,$7,'recorded','completed')
        """,
        call_buyer, f"CA-{PREFIX}buyer-1", buyer_id, iso(now - timedelta(days=2)),
        ORG_ID, rep, rep,
    )
    conv_buyer = f"{PREFIX}conv-buyer-1"
    await conn.execute(
        """
        INSERT INTO sms_conversations (
            id, organization_id, entity_kind, entity_id, contact_phone, contact_name,
            status, last_message_at, created_at, assigned_operator_id
        ) VALUES ($1,$2,'buyer',$3,$4,'Phase5 QA Buyer Carla','open',$5,$5,$6)
        """,
        conv_buyer, ORG_ID, buyer_id, f"{PHONE_BASE}02", iso(now - timedelta(days=8)), rep,
    )
    await conn.execute(
        """
        INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id)
        VALUES ($1,$2,'inbound','I can close quickly for the right assignment fee.','delivered',$3,$4,0,NULL)
        """,
        f"{PREFIX}sms-buyer-0", conv_buyer, iso(now - timedelta(days=1)), ORG_ID,
    )
    await conn.execute(
        """
        INSERT INTO communication_obligations (
            id, organization_id, kind, channel, state, phone_key, context_key,
            contact_type, contact_id, conversation_id, origin, cycle_started_at,
            first_required_attention_at, last_activity_at, source_count, attempt_count,
            created_at, updated_at
        ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','buyer',$4,$5,'inbound_message',$6,$6,$6,1,0,$6,$6)
        """,
        f"{PREFIX}ob-response-buyer", ORG_ID, f"{PHONE_BASE}02", buyer_id, conv_buyer,
        iso(now - timedelta(minutes=30)),
    )
    buyer_event = f"{PREFIX}event-buyer-appt"
    await conn.execute(
        """
        INSERT INTO events (
            id, buyer_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at, assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'appointment',$7,$4,$7)
        """,
        buyer_event, buyer_id, iso(now + timedelta(days=1, hours=2)), iso(now - timedelta(days=1)),
        rep_username, ORG_ID, rep,
    )
    # Parked buyer review for a second buyer (read-only review date, stays parked).
    buyer_parked = f"{PREFIX}buyer-parked"
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, source, created_at, updated_at,
            assigned_representative_id, relationship_status, do_not_contact
        ) VALUES ($1,$2,'Phase5 QA Buyer Parked',$3,'import',$4,$4,$5,'Nurture',0)
        """,
        buyer_parked, ORG_ID, f"{PHONE_BASE}03", iso(now - timedelta(days=20)), rep,
    )
    await conn.execute(
        """
        INSERT INTO contact_work_state (
            entity_type, entity_id, organization_id, parked_at, parked_note,
            parked_follow_up_at, created_at, updated_at
        ) VALUES ('buyer',$1,$2,$3,'Review financing in two days',$4,$3,$3)
        """,
        buyer_parked, ORG_ID, iso(now - timedelta(days=1)), iso(now + timedelta(days=2)),
    )
    await conn.execute(
        """
        INSERT INTO relationship_status_history (
            id, organization_id, entity_type, entity_id, previous_status,
            new_status, changed_by_operator_id, reason, created_at
        ) VALUES ($1,$2,'buyer',$3,'Cold','Nurture',$4,'Initial conversation',$5)
        """,
        f"{PREFIX}relstatus-buyer-1", ORG_ID, buyer_id, rep, iso(now - timedelta(days=30)),
    )
    await conn.execute(
        """
        INSERT INTO buyer_qualification_history (
            id, organization_id, buyer_id, action, summary, actor_operator_id, created_at
        ) VALUES ($1,$2,$3,'qualification_updated','Buyer qualification verified',$4,$5)
        """,
        f"{PREFIX}buyerqual-1", ORG_ID, buyer_id, rep, iso(now - timedelta(days=12)),
    )

    # â”€â”€ Seller Prospect: call + outcome correction + SMS + milestones + deal â”€â”€
    lead_id = f"{PREFIX}lead-1"
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, buyer_intent, do_not_contact,
            assigned_representative_id, city, state, offer_submitted_at,
            verbal_offer_given_at, contract_signed_at, notes
        ) VALUES ($1,'https://phase5-qa.example/lead-1','742 Phase Five Lane','Phase5 QA Seller',$2,
                  'Under Contract',$3,$3,$4,0,0,$5,'Nashville','TN',$6,$7,$8,'QA synthetic seller prospect')
        """,
        lead_id, f"{PHONE_BASE}04", iso(now - timedelta(days=35)), ORG_ID, rep,
        iso(now - timedelta(days=10)), iso(now - timedelta(days=9)), iso(now - timedelta(days=6)),
    )
    # Buyer marketing blast recipient and campaign send (recipient-level only).
    blast_id = f"{PREFIX}blast-1"
    await conn.execute(
        """
        INSERT INTO blast_queue (
            id, organization_id, lead_id, subject, html_body, status, created_at,
            completed_at, approved_by, approved_at, recipient_count, sent_count,
            failed_count, suppressed_count
        ) VALUES ($1,$2,$3,'New assignment opportunity','<p>Check this deal out</p>','completed',$4,$4,$5,$4,1,1,0,0)
        """,
        blast_id, ORG_ID, f"{PREFIX}lead-1", iso(now - timedelta(days=5)), rep,
    )
    await conn.execute(
        """
        INSERT INTO blast_recipients (
            id, blast_id, buyer_id, email, status, sent_at
        ) VALUES ($1,$2,$3,'phase5.qa.buyer@example.test','sent',$4)
        """,
        f"{PREFIX}blast-recip-1", blast_id, buyer_id, iso(now - timedelta(days=5)),
    )
    entry_id = f"{PREFIX}marketing-entry-1"
    await conn.execute(
        """
        INSERT INTO marketing_entries (
            id, organization_id, kind, title, lead_id, created_by, status,
            created_at, updated_at
        ) VALUES ($1,$2,'buyer_broadcast','New Assignment Opportunity',$3,$4,'active',$5,$5)
        """,
        entry_id, ORG_ID, f"{PREFIX}lead-1", f"phase4.qa.marketing", iso(now - timedelta(days=5)),
    )
    await conn.execute(
        """
        INSERT INTO marketing_sends (
            id, entry_id, organization_id, audience, buyer_id, status,
            created_at, sent_at, is_test, recipient_email
        ) VALUES ($1,$2,$3,'buyer',$4,'sent',$5,$5,0,'phase5.qa.buyer@example.test')
        """,
        f"{PREFIX}marketing-send-1", entry_id, ORG_ID, buyer_id, iso(now - timedelta(days=5)),
    )
    await conn.execute(
        """
        INSERT INTO contact_acquisition_events (
            id, organization_id, entity_type, entity_id, acquisition_method,
            acquisition_source, acquired_by_operator_id, acquired_at, created_at
        ) VALUES ($1,$2,'lead',$3,'import','phase5-qa',$4,$5,$5)
        """,
        f"{PREFIX}acq-lead-1", ORG_ID, lead_id, rep, iso(now - timedelta(days=35)),
    )
    await conn.execute(
        """
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, changed_at, operator_id)
        VALUES ($1,$2,'Prospect','Offer Submitted',$3,$4)
        """,
        f"{PREFIX}stage-lead-1", lead_id, iso(now - timedelta(days=10)), rep_username,
    )
    await conn.execute(
        """
        INSERT INTO relationship_ownership_history (
            id, organization_id, entity_type, entity_id, action,
            previous_owner_operator_id, new_owner_operator_id, changed_by_operator_id,
            trigger_source, reason, created_at
        ) VALUES ($1,$2,'lead',$3,'reassigned',$4,$5,$6,'manual_allocation','QA ownership rotation',$7)
        """,
        f"{PREFIX}ownership-lead-1", ORG_ID, lead_id, other, rep, ops["manager"],
        iso(now - timedelta(days=20)),
    )
    call_lead = f"{PREFIX}call-lead-1"
    await conn.execute(
        """
        INSERT INTO call_logs (
            id, call_sid, lead_id, direction, duration, created_at, operator_id,
            organization_id, business_outcome, business_outcome_source,
            outcome_recorded_at, outcome_recorded_by_operator_id,
            initiated_by_operator_id, outcome_state, provider_status
        ) VALUES ($1,$2,$3,'outbound',240,$4,NULL,$5,'productive_conversation','employee',$4,$6,$7,'recorded','completed')
        """,
        call_lead, f"CA-{PREFIX}lead-1", lead_id, iso(now - timedelta(days=10)),
        ORG_ID, rep, rep,
    )
    await conn.execute(
        """
        INSERT INTO call_outcome_submissions (
            id, call_log_id, organization_id, idempotency_key, submission_type,
            business_outcome, previous_outcome, actor_operator_id, created_at,
            payload_json, result_json
        ) VALUES ($1,$2,$3,$4,'submission','productive_conversation',NULL,$5,$6,'{}','{}')
        """,
        f"{PREFIX}sub-lead-1", call_lead, ORG_ID, f"{PREFIX}sub-key-1", rep,
        iso(now - timedelta(days=10)),
    )
    await conn.execute(
        """
        INSERT INTO call_outcome_submissions (
            id, call_log_id, organization_id, idempotency_key, submission_type,
            business_outcome, previous_outcome, correction_reason,
            actor_operator_id, created_at, payload_json, result_json
        ) VALUES ($1,$2,$3,$4,'correction','productive_conversation','not_interested',
                  'Outcome mis-tagged during QA review',$5,$6,'{}','{}')
        """,
        f"{PREFIX}corr-lead-1", call_lead, ORG_ID, f"{PREFIX}corr-key-1", other,
        iso(now - timedelta(days=9)),
    )
    await conn.execute(
        """
        INSERT INTO contact_meaningful_interactions (
            id, organization_id, entity_type, entity_id, source_type, source_id,
            notes, logged_by_operator_id, occurred_at, created_at
        ) VALUES ($1,$2,'lead',$3,'call',$4,'Seller ready to sign assignment',$5,$6,$6)
        """,
        f"{PREFIX}meaningful-lead-1", ORG_ID, lead_id, call_lead, rep,
        iso(now - timedelta(days=10)),
    )
    conv_lead = f"{PREFIX}conv-lead-1"
    await conn.execute(
        """
        INSERT INTO sms_conversations (
            id, organization_id, entity_kind, entity_id, contact_phone, contact_name,
            status, last_message_at, created_at, assigned_operator_id
        ) VALUES ($1,$2,'prospect',$3,$4,'Phase5 QA Seller','open',$5,$5,$6)
        """,
        conv_lead, ORG_ID, lead_id, f"{PHONE_BASE}04", iso(now - timedelta(days=12)), rep,
    )
    for idx, (direction, body, status, delta, sender) in enumerate(
        [
            ("outbound", "Offer is ready for your signature.", "delivered", 11, rep),
            ("inbound", "Great â€” send the contract over.", "delivered", 10, None),
        ]
    ):
        await conn.execute(
            """
            INSERT INTO sms_messages (
                id, conversation_id, direction, body, status, created_at,
                organization_id, is_batch, sender_operator_id
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,0,$8)
            """,
            f"{PREFIX}sms-lead-{idx}", conv_lead, direction, body, status,
            iso(now - timedelta(days=delta)), ORG_ID, sender,
        )
    await conn.execute(
        """
        INSERT INTO communication_notes (
            id, organization_id, contact_type, contact_id, author_operator_id, body, created_at
        ) VALUES ($1,$2,'lead',$3,$4,'Seller prefers closing after the 15th; verified title clear.',$5)
        """,
        f"{PREFIX}note-lead-1", ORG_ID, lead_id, rep, iso(now - timedelta(days=8)),
    )
    completed_ev = f"{PREFIX}event-lead-completed"
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at, completed_by_operator_id, completed_at, conducted_by_operator_id,
            assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Completed',$4,$4,$5,$6,$7,'appointment',$7,$4,$7,$3,$7,$7)
        """,
        completed_ev, lead_id, iso(now - timedelta(days=6)), iso(now - timedelta(days=8)),
        rep_username, ORG_ID, rep,
    )
    pending_ev = f"{PREFIX}event-lead-pending"
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at, assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'follow_up',$7,$4,$7)
        """,
        pending_ev, lead_id, iso(now + timedelta(hours=6)), iso(now - timedelta(days=2)),
        rep_username, ORG_ID, rep,
    )
    doc_id = f"{PREFIX}doc-lead-1"
    await conn.execute(
        """
        INSERT INTO documents (
            id, organization_id, lead_id, kind, template_key, title, status,
            created_at, updated_at, created_by
        ) VALUES ($1,$2,$3,'envelope','purchase_agreement','Phase5 QA Purchase Agreement','completed',$4,$4,$5)
        """,
        doc_id, ORG_ID, lead_id, iso(now - timedelta(days=7)), rep,
    )
    await conn.execute(
        """
        INSERT INTO document_events (id, document_id, event_type, actor, created_at)
        VALUES ($1,$2,'sent',$3,$4)
        """,
        f"{PREFIX}docevent-lead-1", doc_id, rep, iso(now - timedelta(days=7)),
    )
    deal_id = f"{PREFIX}deal-lead-1"
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, created_by_operator_id,
            updated_by_operator_id, acquisition_purchase_price_cents,
            buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at
        ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,18500000,22500000,$5,$6,$6)
        """,
        deal_id, ORG_ID, lead_id, rep, buyer_id, iso(now - timedelta(days=6)),
    )
    await conn.execute(
        """
        INSERT INTO deal_buyer_engagements (
            id, deal_id, lead_id, organization_id, buyer_id, status, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6)
        """,
        f"{PREFIX}engagement-1", deal_id, lead_id, ORG_ID, buyer_id, iso(now - timedelta(days=5)),
    )
    await conn.execute(
        """
        INSERT INTO deal_events (
            id, organization_id, deal_id, lead_id, event_type, from_stage, to_stage,
            actor_operator_id, performed_by_operator_id, occurred_at, created_at
        ) VALUES ($1,$2,$3,$4,'stage_changed','buyer_interest','assignment_pending',$5,$5,$6,$6)
        """,
        f"{PREFIX}dealevent-1", ORG_ID, deal_id, lead_id, rep, iso(now - timedelta(days=6)),
    )
    # SMS conversation commitment linked to a Calendar event (Phase 5B sync demo).
    sms_cm_event = f"{PREFIX}event-sms-commit"
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at, assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'follow_up',$7,$4,$7)
        """,
        sms_cm_event, lead_id, iso(now + timedelta(days=2)), iso(now - timedelta(hours=5)),
        rep_username, ORG_ID, rep,
    )
    await conn.execute(
        """
        INSERT INTO sms_conversation_commitments (
            id, organization_id, conversation_id, event_id, commitment_type,
            scheduled_for, status, created_at, updated_at, assigned_operator_id,
            created_by_operator_id
        ) VALUES ($1,$2,$3,$4,'follow_up',$5,'pending',$6,$6,$7,$7)
        """,
        f"{PREFIX}sms-commit-1", ORG_ID, conv_lead, sms_cm_event,
        iso(now + timedelta(days=2)), iso(now - timedelta(hours=5)), rep,
    )

    # â”€â”€ Phase 5C: Acquisition handoff QA scenarios â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    # Covers pending (with appointment), accepted, declined, returned,
    # reassigned, appointment-less and self-originated opportunities.
    manager = ops["manager"]

    async def _qa_lead(suffix: str, *, address: str, stage: str, agent_id=None,
                       assigned=None, opp_owner=None, owner_phone: str = f"{PHONE_BASE}60"):
        lid = f"{PREFIX}lead-handoff-{suffix}"
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, buyer_intent,
                do_not_contact, agent_id, assigned_representative_id,
                opportunity_owner_operator_id, city, state, lead_source,
                acquisition_source, acquisition_method, acquired_by_operator_id
            ) VALUES ($1,'https://example.test/handoff',$2,$3,$4,$5,$6,$6,$7,0,0,$8,$9,$10,'Nashville','TN','Phase5 QA','csv_import','bulk_import',$11)
            """,
            lid, address, f"QA Handoff Owner {suffix}", owner_phone, stage,
            iso(now - timedelta(days=1)), ORG_ID, agent_id,
            assigned, opp_owner, rep,
        )
        return lid

    async def _qa_handoff(suffix: str, lead: str, *, status: str, from_id: str,
                          to_id: str, appointment_id=None, transfer_relationship=False,
                          request_note=None, response_reason=None, created_delta_hours=4,
                          accepted_delta_hours=None, manager_assignment=False):
        hid = f"{PREFIX}handoff-{suffix}"
        created = iso(now - timedelta(hours=created_delta_hours))
        accepted = iso(now - timedelta(hours=accepted_delta_hours)) if accepted_delta_hours is not None else None
        closed = accepted if status in ("accepted", "returned", "reassigned") else iso(now - timedelta(hours=1))
        initiated_by = manager if (manager_assignment or suffix == "reassigned") else from_id
        await conn.execute(
            """
            INSERT INTO opportunity_handoffs (
                id, organization_id, lead_id, status, from_operator_id, to_operator_id,
                appointment_id, transfer_relationship, expected_opportunity_owner_operator_id,
                expected_relationship_owner_operator_id, request_note, response_reason,
                manager_assignment, created_by_operator_id, created_at, updated_at,
                accepted_at, closed_at,
                initiated_by_operator_id, previous_opportunity_owner_operator_id,
                previous_relationship_owner_operator_id, previous_responsible_operator_id
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$5,$14,$15,$16,$17,$18,$5,$5,$5)
            """,
            hid, ORG_ID, lead, status, from_id, to_id, appointment_id,
            1 if transfer_relationship else 0, from_id, from_id,
            request_note, response_reason, 1 if manager_assignment else 0,
            created, closed, accepted, closed, initiated_by,
        )
        return hid

    async def _qa_history(hid: str, lead: str, event_type: str, from_status, to_status,
                          actor_id: str, from_id: str, to_id: str, created: str,
                          reason=None):
        await conn.execute(
            """
            INSERT INTO opportunity_handoff_events (
                id, organization_id, handoff_id, lead_id, event_type, from_status,
                to_status, actor_operator_id, from_operator_id, to_operator_id,
                reason, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            """,
            f"{PREFIX}handoff-event-{hid.split('handoff-', 1)[-1]}-{event_type}-{uuid.uuid4().hex[:4]}",
            ORG_ID, hid, lead, event_type, from_status, to_status, actor_id,
            from_id, to_id, reason, created,
        )

    # Pending with a real appointment (appointment remains with sender until accepted).
    lead_pending = await _qa_lead(
        "pending", address="701 Handoff Pending Way", stage="Agent Listing",
        agent_id=agent_a, assigned=None, opp_owner=rep,
    )
    appt_pending = f"{PREFIX}event-handoff-pending-appt"
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose,
            booked_by_operator_id, booked_at, assigned_by_operator_id
        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'appointment',$7,$4,$7)
        """,
        appt_pending, lead_pending, iso(now + timedelta(days=1)), iso(now - timedelta(hours=4)),
        rep_username, ORG_ID, rep,
    )
    h_pending = await _qa_handoff(
        "pending", lead_pending, status="pending", from_id=rep, to_id=other,
        appointment_id=appt_pending, request_note="Agent-listed distressed property; seller appointment booked.",
    )
    await _qa_history(h_pending, lead_pending, "created", None, "pending", rep, rep, other,
                      iso(now - timedelta(hours=4)), "Agent-listed distressed property; seller appointment booked.")

    # Appointment-less pending for the same team (direct-to-seller).
    lead_pending_no_appt = await _qa_lead(
        "pending-no-appt", address="704 Handoff No Appointment Ln", stage="Ingested",
        assigned=rep, opp_owner=rep,
    )
    h_pending_no_appt = await _qa_handoff(
        "pending-no-appt", lead_pending_no_appt, status="pending", from_id=rep, to_id=other,
        transfer_relationship=True, request_note="Qualified seller, needs underwriting follow-up.",
    )
    await _qa_history(h_pending_no_appt, lead_pending_no_appt, "created", None, "pending",
                      rep, rep, other, iso(now - timedelta(hours=4)),
                      "Qualified seller, needs underwriting follow-up.")

    # Accepted handoff (seller relationship transferred).
    lead_accepted = await _qa_lead(
        "accepted", address="702 Handoff Accepted Rd", stage="Offer Submitted",
        assigned=other, opp_owner=other,
    )
    await conn.execute(
        "UPDATE leads SET assigned_representative_id=$1, opportunity_owner_operator_id=$1 WHERE id=$2",
        other, lead_accepted,
    )
    h_accepted = await _qa_handoff(
        "accepted", lead_accepted, status="accepted", from_id=rep, to_id=other,
        transfer_relationship=True, request_note="Seller ready for offer.",
        response_reason=None, created_delta_hours=8, accepted_delta_hours=7,
    )
    await _qa_history(h_accepted, lead_accepted, "created", None, "pending", rep, rep, other,
                      iso(now - timedelta(hours=8)), "Seller ready for offer.")
    await _qa_history(h_accepted, lead_accepted, "accepted", "pending", "accepted", other, rep, other,
                      iso(now - timedelta(hours=7)))
    await conn.execute(
        """
        INSERT INTO lead_opportunity_responsibility_history (
            id, organization_id, lead_id, previous_operator_id, new_operator_id,
            changed_by_operator_id, change_source, reason, handoff_id, created_at
        ) VALUES ($1,$2,$3,$4,$5,$5,'handoff_accepted','Accepted handoff',$6,$7)
        """,
        f"{PREFIX}opp-history-accepted", ORG_ID, lead_accepted, rep, other,
        h_accepted, iso(now - timedelta(hours=7)),
    )

    # Declined handoff (responsibility stays with sender).
    lead_declined = await _qa_lead(
        "declined", address="703 Handoff Declined Ct", stage="Ingested",
        assigned=rep, opp_owner=rep,
    )
    h_declined = await _qa_handoff(
        "declined", lead_declined, status="declined", from_id=rep, to_id=other,
        transfer_relationship=True, request_note="Possible deal, low equity.",
        response_reason="Outside my underwriting criteria", created_delta_hours=10,
    )
    await _qa_history(h_declined, lead_declined, "created", None, "pending", rep, rep, other,
                      iso(now - timedelta(hours=10)), "Possible deal, low equity.")
    await _qa_history(h_declined, lead_declined, "declined", "pending", "declined", other, rep, other,
                      iso(now - timedelta(hours=9)), "Outside my underwriting criteria")

    # Returned after acceptance (seller responsibility restored; stage progress preserved).
    lead_returned = await _qa_lead(
        "returned", address="705 Handoff Returned Ave", stage="Offer Submitted",
        assigned=rep, opp_owner=rep,
    )
    await conn.execute(
        "UPDATE leads SET offer_submitted_at=$1, offer_price=16000000 WHERE id=$2",
        iso(now - timedelta(hours=2)), lead_returned,
    )
    h_returned = await _qa_handoff(
        "returned", lead_returned, status="returned", from_id=rep, to_id=other,
        transfer_relationship=True, request_note="Seller motivated; offer being negotiated.",
        response_reason="Returning to original setter for relationship continuity",
        created_delta_hours=12, accepted_delta_hours=11,
    )
    await _qa_history(h_returned, lead_returned, "created", None, "pending", rep, rep, other,
                      iso(now - timedelta(hours=12)), "Seller motivated; offer being negotiated.")
    await _qa_history(h_returned, lead_returned, "accepted", "pending", "accepted", other, rep, other,
                      iso(now - timedelta(hours=11)))
    await _qa_history(h_returned, lead_returned, "returned", "accepted", "returned", other, other, rep,
                      iso(now - timedelta(hours=3)), "Returning to original setter for relationship continuity")

    # Manager-reassigned accepted handoff.
    lead_reassigned = await _qa_lead(
        "reassigned", address="706 Handoff Reassigned Pl", stage="Under Contract",
        assigned=manager, opp_owner=manager,
    )
    await conn.execute(
        "UPDATE leads SET contract_signed_at=$1, offer_price=17500000 WHERE id=$2",
        iso(now - timedelta(hours=1)), lead_reassigned,
    )
    h_reassigned = await _qa_handoff(
        "reassigned", lead_reassigned, status="reassigned", from_id=rep, to_id=manager,
        transfer_relationship=True, request_note="Handed to full-cycle for closing.",
        response_reason="Manager reassigned after rep capacity change",
        created_delta_hours=16, accepted_delta_hours=15, manager_assignment=True,
    )
    await _qa_history(h_reassigned, lead_reassigned, "created", None, "pending", rep, rep, manager,
                      iso(now - timedelta(hours=16)), "Handed to full-cycle for closing.")
    await _qa_history(h_reassigned, lead_reassigned, "reassigned", "pending", "reassigned", manager,
                      rep, manager, iso(now - timedelta(hours=14)),
                      "Manager reassigned after rep capacity change")

    # Self-originated full-cycle opportunity: no handoff or appointment required.
    await _qa_lead(
        "self-originated", address="707 Self Originated St", stage="Ingested",
        assigned=other, opp_owner=other,
    )
    await conn.execute(
        """
        INSERT INTO lead_opportunity_responsibility_history (
            id, organization_id, lead_id, previous_operator_id, new_operator_id,
            changed_by_operator_id, change_source, reason, created_at
        ) VALUES ($1,$2,$3,NULL,$4,$4,'self_assignment','Self-originated during outbound follow-up',$5)
        """,
        f"{PREFIX}opp-history-self", ORG_ID, f"{PREFIX}lead-handoff-self-originated",
        other, iso(now - timedelta(hours=5)),
    )

    # â”€â”€ Phase 5D QA scenarios: responsibilities, handoffs, marketing,
    # assignment agreement, TC tasks, closing readiness/commitments â”€â”€â”€â”€â”€â”€
    admin_hash = admin_hash or await conn.fetchval(
        "SELECT password_hash FROM operators WHERE organization_id=$1 AND username='admin' AND deleted_at IS NULL",
        ORG_ID,
    )
    qa_disp = f"{PREFIX}operator-dispowner"
    qa_tc = f"{PREFIX}operator-tcowner"
    qa_mgr = f"{PREFIX}operator-dmgr"
    if admin_hash:
        for op_id, username, first, role, caps in (
            (
                qa_disp, "phase5.qa.dispowner", "Dispositions", "employee",
                dict(
                    can_manage_dispositions=1, can_prepare_buyer_marketing=1,
                    can_approve_buyer_marketing=1,
                    can_dispatch_assignment_agreements=1, can_execute_assignment=1,
                    can_view_deal_financials=1,
                ),
            ),
            (
                qa_tc, "phase5.qa.tcowner", "Coordinator", "employee",
                dict(
                    can_coordinate_transactions=1, can_execute_assignment=1,
                    can_view_deal_financials=1,
                ),
            ),
            (
                qa_mgr, "phase5.qa.dmgr", "Manager", "manager",
                dict(
                    can_manage_dispositions=1, can_coordinate_transactions=1,
                    can_close_transactions=1, can_view_deal_financials=1,
                    can_manage_deal_financials=1, can_manage_deal_corrections=1,
                    can_dispatch_assignment_agreements=1, can_execute_assignment=1,
                ),
            ),
        ):
            exists = await conn.fetchval("SELECT 1 FROM operators WHERE id=$1", op_id)
            if not exists:
                await conn.execute(
                    """
                    INSERT INTO operators (
                        id, username, password_hash, created_at, first_name, last_name,
                        role, organization_id, is_active, prospect_dialer_access,
                        agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
                        training_required, training_requalification_required,
                        training_qualified_at,
                        can_manage_dispositions, can_prepare_buyer_marketing,
                        can_approve_buyer_marketing, can_dispatch_assignment_agreements,
                        can_execute_assignment, can_coordinate_transactions,
                        can_close_transactions, can_view_deal_financials,
                        can_manage_deal_financials, can_manage_deal_corrections
                    ) VALUES (
                        $1,$2,$3,$4,$5,'QA',$6,$7,1,0,0,0,0,0,0,NULL,
                        $8,$9,$10,$11,$12,$13,$14,$15,$16,$17
                    )
                    """,
                    op_id, username, admin_hash, iso(now - timedelta(days=2)),
                    first, role, ORG_ID,
                    caps.get("can_manage_dispositions", 0),
                    caps.get("can_prepare_buyer_marketing", 0),
                    caps.get("can_approve_buyer_marketing", 0),
                    caps.get("can_dispatch_assignment_agreements", 0),
                    caps.get("can_execute_assignment", 0),
                    caps.get("can_coordinate_transactions", 0),
                    caps.get("can_close_transactions", 0),
                    caps.get("can_view_deal_financials", 0),
                    caps.get("can_manage_deal_financials", 0),
                    caps.get("can_manage_deal_corrections", 0),
                )

    # Approved assignment template (synthetic QA material, not production legal terms).
    tpl_id = f"{PREFIX}assignment-template-1"
    await conn.execute(
        """
        INSERT INTO deal_assignment_templates (
            id, organization_id, name, html_content, version, is_active,
            notes, signatory_name, signatory_email,
            created_by_operator_id, approved_by_operator_id, approved_at,
            created_at, updated_at
        ) VALUES ($1,$2,'Phase5 QA Assignment Template',$3,1,1,
                  'Synthetic QA template only','Phase5 QA Signatory',
                  'phase5.qa.signatory@example.test',$4,$4,$5,$5,$5)
        """,
        tpl_id, ORG_ID,
        "<h1>Assignment Agreement (QA)</h1><p>Property: {{property_address}}</p>"
        "<p>Assignor: {{assignor_name}}</p><p>Assignee: {{buyer_name}}</p>"
        "<p>Acquisition price: {{acquisition_price}}</p>"
        "<p>Buyer assignment price: {{buyer_assignment_price}}</p>"
        "<p>{{signature, r1}} {{signature, r2}}</p>",
        ops["admin"], iso(now - timedelta(days=2)),
    )

    qa_lead = f"{PREFIX}lead-deal5d"
    qa_doc = f"{PREFIX}doc-deal5d"
    qa_deal = f"{PREFIX}deal-5d-1"
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, buyer_intent, do_not_contact,
            assigned_representative_id, opportunity_owner_operator_id,
            city, state, contract_signed_at, notes
        ) VALUES ($1,'https://phase5-qa.example/deal5d','801 Phase Five Deal Way',
                  'Phase5 QA Seller 5D',$2,'Under Contract',$3,$3,$4,0,0,$5,$5,
                  'Nashville','TN',$6,'Phase 5D QA deal responsibilities/tasks')
        """,
        qa_lead, f"{PHONE_BASE}11", iso(now - timedelta(days=8)), ORG_ID,
        ops["rep"], iso(now - timedelta(days=4)),
    )
    await conn.execute(
        """
        INSERT INTO documents (
            id, organization_id, lead_id, kind, template_key, title, status,
            created_at, updated_at, created_by
        ) VALUES ($1,$2,$3,'envelope','purchase_agreement',
                  'Phase5 QA Executed Agreement','completed',$4,$4,$5)
        """,
        qa_doc, ORG_ID, qa_lead, iso(now - timedelta(days=4)), ops["rep"],
    )
    await conn.execute(
        """
        INSERT INTO document_events (id, document_id, event_type, actor, created_at)
        VALUES ($1,$2,'completed',$3,$4)
        """,
        f"{PREFIX}doc-event-deal5d", qa_doc, ops["rep"], iso(now - timedelta(days=4)),
    )
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, created_by_operator_id,
            updated_by_operator_id, acquisition_purchase_price_cents,
            buyer_assignment_price_cents, expected_assignment_fee_cents,
            assignment_buyer_id, assignment_signed_at,
            assignment_execution_evidence_type,
            assignment_execution_evidence_document_id,
            assignment_execution_evidence_reference,
            assignment_execution_evidence_recorded_by_operator_id,
            assignment_execution_evidence_recorded_at,
            assignment_execution_evidence_agreement_id,
            assignment_execution_evidence_buyer_id,
            contract_execution_evidence_type,
            contract_execution_evidence_document_id,
            contract_execution_evidence_reference,
            external_contract_executed_at,
            closing_target_date, created_at, updated_at
        ) VALUES ($1,$2,$3,'assignment_signed',$4,$4,19500000,23000000,3500000,
                  $5,$6,'external',NULL,'Phase5 QA Contract',
                  $4,$6,$7,$5,'documenso',$8,'Phase5 QA Contract',$6,
                  '2027-01-15',$9,$9)
        """,
        qa_deal, ORG_ID, qa_lead, ops["rep"], buyer_id,
        iso(now - timedelta(days=3)), f"{PREFIX}assignment-agr-1",
        qa_doc, iso(now - timedelta(days=5)),
    )
    await conn.execute(
        """
        INSERT INTO deal_buyer_engagements (
            id, organization_id, deal_id, lead_id, buyer_id, status,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6,$7,$7)
        """,
        f"{PREFIX}engagement-5d", ORG_ID, qa_deal, qa_lead, buyer_id,
        ops["rep"], iso(now - timedelta(days=5)),
    )
    await conn.execute(
        """
        INSERT INTO deal_assignment_agreements (
            id, organization_id, deal_id, lead_id, buyer_id, source_type,
            status, executed_at, execution_evidence, execution_source,
            execution_notes, executed_recorded_by_operator_id,
            execution_recorded_at, execution_applied, execution_applied_at,
            created_by_operator_id, created_at, updated_at, idempotency_key,
            provider_payload_hash
        ) VALUES ($1,$2,$3,$4,$5,'external','executed',$6,
                  'QA external assignment agreement','external_recorded',
                  'QA seeded executed agreement',$7,$6,1,$6,$7,$6,$6,$8,'qa-hash')
        """,
        f"{PREFIX}assignment-agr-1", ORG_ID, qa_deal, qa_lead, buyer_id,
        iso(now - timedelta(days=2)), ops["admin"],
        f"phase5-qa-agr-{uuid.uuid4().hex[:6]}",
    )
    # Departamental responsibilities and history.
    await conn.execute(
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at,
            accepted_at, created_at, updated_at
        ) VALUES
          ($1,$2,$3,$4,'dispositions',$5,'accepted_handoff',$6,$7,$7,$7,$7),
          ($8,$2,$3,$4,'transaction_coordination',$9,'accepted_handoff',$6,$7,$7,$7,$7)
        """,
        f"{PREFIX}responsibility-disp", ORG_ID, qa_deal, qa_lead, qa_disp,
        ops["admin"], iso(now - timedelta(days=5)),
        f"{PREFIX}responsibility-tc", qa_tc,
    )
    await conn.execute(
        """
        INSERT INTO deal_responsibility_history (
            id, organization_id, deal_id, lead_id, department, action,
            previous_operator_id, new_operator_id, assignment_source,
            changed_by_operator_id, reason, metadata_json, created_at
        ) VALUES
          ($1,$2,$3,$4,'dispositions','assigned',NULL,$5,'manager_assignment',$6,
           'QA disposition assignment','{}',$7),
          ($8,$2,$3,$4,'transaction_coordination','assigned',NULL,$9,
           'accepted_handoff',$10,'QA TC acceptance','{}',$7)
        """,
        f"{PREFIX}resp-history-disp", ORG_ID, qa_deal, qa_lead, qa_disp,
        ops["admin"], iso(now - timedelta(days=5)),
        f"{PREFIX}resp-history-tc", qa_tc, qa_tc,
    )
    # Marketing cycle active.
    cycle_id = f"{PREFIX}marketing-cycle-5d"
    await conn.execute(
        """
        INSERT INTO deal_marketing_cycles (
            id, organization_id, deal_id, lead_id, cycle_number, status,
            opened_by_operator_id, opened_at, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,1,'active',$5,$6,$6,$6)
        """,
        cycle_id, ORG_ID, qa_deal, qa_lead, ops["admin"], iso(now - timedelta(days=5)),
    )
    await conn.execute(
        "UPDATE deals SET active_marketing_cycle_id=$1 WHERE id=$2",
        cycle_id, qa_deal,
    )
    # Handoff history (accepted dispositions handoff) and a pending queue offer
    # on the existing lead-1 assignment_pending deal for manual QA.
    qa_handoff = f"{PREFIX}deal-handoff-accepted"
    await conn.execute(
        """
        INSERT INTO deal_handoffs (
            id, organization_id, deal_id, lead_id, department, status,
            from_operator_id, to_operator_id, initiated_by_operator_id,
            queue_offer, expected_operator_id, request_note,
            management_assignment, resolved_at, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,'dispositions','accepted',$5,$6,$5,0,$6,
                  'QA disposition handoff',0,$7,$8,$7)
        """,
        qa_handoff, ORG_ID, qa_deal, qa_lead, ops["rep"], qa_disp,
        iso(now - timedelta(days=5)), iso(now - timedelta(days=6)),
    )
    await conn.execute(
        """
        INSERT INTO deal_handoff_events (
            id, organization_id, handoff_id, deal_id, lead_id, event_type,
            from_status, to_status, actor_operator_id, from_operator_id,
            to_operator_id, reason, metadata_json, created_at
        ) VALUES
          ($1,$2,$3,$4,$5,'created',NULL,'pending',$6,$6,$7,
           'QA disposition handoff','{}',$8),
          ($9,$2,$3,$4,$5,'accepted','pending','accepted',$7,$6,$7,
           'QA accepted','{}',$10)
        """,
        f"{PREFIX}deal-handoff-event-created", ORG_ID, qa_handoff, qa_deal,
        qa_lead, ops["rep"], qa_disp, iso(now - timedelta(days=6)),
        f"{PREFIX}deal-handoff-event-accepted", iso(now - timedelta(days=5)),
    )
    qa_queue_handoff = f"{PREFIX}deal-handoff-queue"
    await conn.execute(
        """
        INSERT INTO deal_handoffs (
            id, organization_id, deal_id, lead_id, department, status,
            from_operator_id, to_operator_id, initiated_by_operator_id,
            queue_offer, expected_operator_id, request_note,
            management_assignment, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,'dispositions','pending',$5,NULL,$5,1,$6,
                  'QA shared queue handoff',0,$7,$7)
        """,
        qa_queue_handoff, ORG_ID, deal_id, lead_id, ops["rep"], qa_disp,
        iso(now - timedelta(hours=6)),
    )
    await conn.execute(
        """
        INSERT INTO deal_handoff_events (
            id, organization_id, handoff_id, deal_id, lead_id, event_type,
            from_status, to_status, actor_operator_id, from_operator_id,
            to_operator_id, metadata_json, created_at
        ) VALUES ($1,$2,$3,$4,$5,'created',NULL,'pending',$6,$6,
                  NULL,'{"queue_offer": true}',$7)
        """,
        f"{PREFIX}deal-handoff-event-queue", ORG_ID, qa_queue_handoff,
        deal_id, lead_id, ops["rep"], iso(now - timedelta(hours=6)),
    )
    # Structured TC tasks for manual QA walkthrough.
    task_specs = (
        (
            f"{PREFIX}task-closing-pending", "closing_completion",
            "Coordinate closing signing package", "transaction_coordination",
            qa_tc, iso(now + timedelta(days=1)), "pending",
        ),
        (
            f"{PREFIX}task-funds-overdue", "funds_reconciliation",
            "Reconcile earnest money receipt", "transaction_coordination",
            qa_tc, iso(now - timedelta(hours=12)), "pending",
        ),
        (
            f"{PREFIX}task-earnest-done", "earnest_money",
            "Confirm earnest money instructions", "dispositions",
            qa_disp, iso(now - timedelta(days=1)), "completed",
        ),
    )
    for tid, ttype, ttitle, tdept, top, due, status in task_specs:
        await conn.execute(
            """
            INSERT INTO deal_tasks (
                id, organization_id, deal_id, lead_id, task_type, title,
                description, responsible_department, responsible_operator_id,
                due_at, status, completion_evidence, completion_notes,
                completed_at, completed_by_operator_id, created_by_operator_id,
                updated_by_operator_id, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,'QA seeded task',$7,$8,$9,$10,
                      $11,$12,$13,$14,$15,$15,$16,$16)
            """,
            tid, ORG_ID, qa_deal, qa_lead, ttype, ttitle, tdept, top, due, status,
            ("QA completion evidence" if status == "completed" else None),
            ("QA completed task note" if status == "completed" else None),
            (iso(now - timedelta(hours=6)) if status == "completed" else None),
            (qa_disp if status == "completed" else None),
            ops["admin"], iso(now - timedelta(days=2)),
        )
        await conn.execute(
            """
            INSERT INTO deal_task_events (
                id, organization_id, task_id, deal_id, event_type,
                actor_operator_id, from_status, to_status, reason,
                metadata_json, created_at
            ) VALUES ($1,$2,$3,$4,'created',$5,NULL,'pending',NULL,
                      '{"qa": true}',$6)
            """,
            f"{tid}-ev-created", ORG_ID, tid, qa_deal, ops["admin"],
            iso(now - timedelta(days=2)),
        )
        if status == "completed":
            await conn.execute(
                """
                INSERT INTO deal_task_events (
                    id, organization_id, task_id, deal_id, event_type,
                    actor_operator_id, from_status, to_status, reason,
                    metadata_json, created_at
                ) VALUES ($1,$2,$3,$4,'completed',$5,'pending','completed',
                          'QA completion',$6,$7)
                """,
                f"{tid}-ev-completed", ORG_ID, tid, qa_deal, qa_disp,
                json.dumps({
                    "completion_evidence": "QA completion evidence",
                    "performed_by_operator_id": qa_disp,
                }), iso(now - timedelta(hours=6)),
            )
    print(f"Seeded Phase 5 QA data under prefix {PREFIX}")


async def main() -> None:
    dsn = load_test_env()
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        await cleanup(conn)
        ops = await resolve_operators(conn)
        await seed(conn, ops)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())


