"""
backend/scripts/seed_phase2_qa.py

Seed a clearly-marked Phase 2A/2B manual-QA dataset into the LOCAL DEV database
(DATABASE_URL from backend/.env.test). Idempotent: all previous phase2-qa- rows
are removed and recreated. Never calls Twilio, Resend, or any external service.

Run:
  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/seed_phase2_qa.py

QA logins (same password as the seeded dev admin):
  phase2.qa.manager
  phase2.qa.rep.a
  phase2.qa.rep.b
  phase2.qa.inbound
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
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from callbacks.service import CallbackService  # noqa: E402
from communications.notes import CommunicationNoteService  # noqa: E402
from communications.obligations import CommunicationObligationService  # noqa: E402
from core.phone import phone_key  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402

PREFIX = "phase2-qa-"
ORG_ID = "org-driven-by-assets"
BUSINESS_PHONE = "6155559000"
CAMPAIGN_ID = f"{PREFIX}campaign"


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
        admin = await conn.fetchrow(
            """
            SELECT id, password_hash FROM operators
            WHERE organization_id = $1 AND role = 'admin'
              AND is_active = 1 AND deleted_at IS NULL
            ORDER BY created_at LIMIT 1
            """,
            ORG_ID,
        )
        if admin is None:
            raise SystemExit("No active dev admin found in org-driven-by-assets.")

        # ── Cleanup prior QA rows ─────────────────────────────────────────
        qa_calls = await conn.fetch(
            "SELECT id FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        qa_call_ids = [r["id"] for r in qa_calls]
        # Service-created obligations use random UUIDs; find them through their
        # QA call sources/context so reruns replace them instead of merging into
        # an orphaned obligation whose operators were deleted.
        qa_ob_ids = [
            r["id"] for r in await conn.fetch(
                """
                SELECT DISTINCT o.id
                FROM communication_obligations o
                LEFT JOIN communication_obligation_sources s
                  ON s.obligation_id = o.id AND s.source_type = 'call_log'
                WHERE o.id LIKE $1
                   OR o.context_key LIKE $1
                   OR o.contact_id LIKE $1
                   OR s.source_id = ANY($2::TEXT[])
                """,
                f"{PREFIX}%", qa_call_ids,
            )
        ]
        if qa_ob_ids:
            await conn.execute(
                "DELETE FROM contact_reservations WHERE obligation_id = ANY($1::TEXT[])",
                qa_ob_ids,
            )
            await conn.execute(
                "DELETE FROM notifications WHERE entity_id = ANY($1::TEXT[]) OR entity_id LIKE $2",
                qa_ob_ids, f"{PREFIX}%",
            )
            await conn.execute(
                "DELETE FROM communication_notes WHERE obligation_id = ANY($1::TEXT[]) "
                "OR call_log_id = ANY($2::TEXT[])",
                qa_ob_ids, qa_call_ids,
            )
            await conn.execute(
                "DELETE FROM communication_obligation_events WHERE obligation_id = ANY($1::TEXT[])",
                qa_ob_ids,
            )
            await conn.execute(
                "DELETE FROM communication_obligation_sources WHERE obligation_id = ANY($1::TEXT[])",
                qa_ob_ids,
            )
            await conn.execute(
                "DELETE FROM communication_obligations WHERE id = ANY($1::TEXT[])",
                qa_ob_ids,
            )
        await conn.execute(
            "DELETE FROM communication_notes WHERE id LIKE $1 OR call_log_id = ANY($2::TEXT[])",
            f"{PREFIX}%", qa_call_ids,
        )
        await conn.execute(
            "DELETE FROM communication_legacy_review WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM contact_phone_associations WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM communication_phone_classifications WHERE id LIKE $1",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM communication_intake_exceptions WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM organization_communication_numbers WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM contact_meaningful_interactions WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM campaign_memberships WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM sms_messages WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM sms_conversation_reads WHERE conversation_id IN "
            "(SELECT id FROM sms_conversations WHERE id LIKE $1)",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM sms_conversations WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM contact_reservations WHERE entity_id LIKE $1 OR operator_id LIKE $1 OR call_sid LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM event_assignment_history WHERE event_id IN "
            "(SELECT id FROM events WHERE lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1)",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM events WHERE lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM leads WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM agents WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM buyers WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM campaign_lists WHERE id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM notifications WHERE recipient_operator_id LIKE $1 OR entity_id LIKE $1",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM operator_presence WHERE operator_id LIKE $1",
            f"{PREFIX}%",
        )
        await conn.execute(
            "DELETE FROM operator_call_occupancy WHERE operator_id LIKE $1 OR call_sid LIKE $2",
            f"{PREFIX}%", f"{PREFIX}%",
        )
        # QA operators are deterministic and may be referenced by later QA
        # phases (events, responsibilities, etc.). Preserve them across reruns
        # and upsert their seed state below instead of deleting/recreating IDs.

        # ── QA operators ──────────────────────────────────────────────────
        mgr_id = f"{PREFIX}op-manager"
        rep_a_id = f"{PREFIX}op-rep-a"
        rep_b_id = f"{PREFIX}op-rep-b"
        inbound_id = f"{PREFIX}op-inbound"
        for op_id, username, first, last, role, prospect, agent, buyer, inbound, manager_id in [
            (mgr_id, "phase2.qa.manager", "QA", "Manager", "manager", 1, 1, 1, 1, admin["id"]),
            (rep_a_id, "phase2.qa.rep.a", "QA", "Rep A", "employee", 1, 1, 1, 1, mgr_id),
            (rep_b_id, "phase2.qa.rep.b", "QA", "Rep B", "employee", 1, 1, 1, 1, mgr_id),
            (inbound_id, "phase2.qa.inbound", "QA", "Inbound", "employee", 0, 0, 0, 1, mgr_id),
        ]:
            await conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, prospect_dialer_access,
                    agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
                    manager_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,1,$9,$10,$11,$12,$13)
                ON CONFLICT (id) DO UPDATE SET
                    username = EXCLUDED.username,
                    password_hash = EXCLUDED.password_hash,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    role = EXCLUDED.role,
                    organization_id = EXCLUDED.organization_id,
                    is_active = EXCLUDED.is_active,
                    prospect_dialer_access = EXCLUDED.prospect_dialer_access,
                    agent_dialer_access = EXCLUDED.agent_dialer_access,
                    buyer_dialer_access = EXCLUDED.buyer_dialer_access,
                    receives_inbound_calls = EXCLUDED.receives_inbound_calls,
                    manager_id = EXCLUDED.manager_id,
                    deleted_at = NULL
                """,
                op_id, username, admin["password_hash"], iso(now),
                first, last, role, ORG_ID, prospect, agent, buyer, inbound,
                manager_id,
            )

        await conn.execute(
            """
            INSERT INTO organization_communication_numbers (
                id, organization_id, phone, phone_key, messaging_service_sid,
                label, is_active, created_at
            ) VALUES ($1,$2,$3,$4,$5,'Phase 2 QA main line',1,$6)
            """,
            f"{PREFIX}number-main", ORG_ID, BUSINESS_PHONE,
            phone_key(BUSINESS_PHONE), f"{PREFIX}MG", iso(now),
        )

        await conn.execute(
            """
            INSERT INTO campaign_lists (
                id, name, created_at, organization_id
            ) VALUES ($1,$2,$3,$4)
            """,
            CAMPAIGN_ID, "Phase 2 QA Campaign", iso(now), ORG_ID,
        )

        # ── Contacts ──────────────────────────────────────────────────────
        agent_a = f"{PREFIX}agent-a"
        agent_b = f"{PREFIX}agent-b"
        buyer_a = f"{PREFIX}buyer-a"
        buyer_b = f"{PREFIX}buyer-b"
        lead_a = f"{PREFIX}lead-a"
        lead_b = f"{PREFIX}lead-b"
        now_iso = iso(now)
        await conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, source, created_at, updated_at,
                organization_id, list_id, connection_status, do_not_contact,
                owner_operator_id, brokerage, licensed_city, licensed_state
            ) VALUES (
                $1,'QA Agent Alpha','6155559101','manual',$2,$2,
                $3,$4,'Active',0,$5,'QA Realty','Nashville','TN'
            )
            """,
            agent_a, now_iso, ORG_ID, CAMPAIGN_ID, rep_a_id,
        )
        await conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, source, created_at, updated_at,
                organization_id, list_id, connection_status, do_not_contact,
                owner_operator_id, brokerage, licensed_city, licensed_state
            ) VALUES (
                $1,'QA Agent Beta','6155559102','manual',$2,$2,
                $3,$4,'Nurture',0,$5,'QA Realty','Franklin','TN'
            )
            """,
            agent_b, now_iso, ORG_ID, CAMPAIGN_ID, rep_b_id,
        )
        await conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source, created_at,
                updated_at, list_id, assigned_representative_id,
                relationship_status, do_not_contact
            ) VALUES (
                $1,$2,'QA Buyer Alpha','6155559201','manual',$3,$3,$4,$5,'Active',0
            )
            """,
            buyer_a, ORG_ID, now_iso, CAMPAIGN_ID, rep_a_id,
        )
        await conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source, created_at,
                updated_at, list_id, assigned_representative_id,
                relationship_status, do_not_contact
            ) VALUES (
                $1,$2,'QA Buyer Beta','6155559202','manual',$3,$3,$4,$5,'Cold',0
            )
            """,
            buyer_b, ORG_ID, now_iso, CAMPAIGN_ID, rep_b_id,
        )
        for buyer_id, owner_id in ((buyer_a, rep_a_id), (buyer_b, rep_b_id)):
            await conn.execute(
                "INSERT INTO buyer_markets (id, buyer_id, city, state, provenance, created_at) "
                "VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
                f"{PREFIX}market-{buyer_id}", buyer_id, now_iso,
            )
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, list_id, buyer_intent,
                do_not_contact, agent_id, assigned_representative_id, city, state,
                potential_contacts
            ) VALUES (
                $1,'https://example.test/qa-1','101 QA Lane, Nashville, TN','QA Seller One',
                '6155559301','Prospect',$2,$2,$3,$4,1,0,$5,$6,'Nashville','TN',$7
            )
            """,
            lead_a, now_iso, ORG_ID, CAMPAIGN_ID, agent_a, rep_a_id,
            json.dumps([{"name": "QA Co-Owner", "phones": ["6155559399"]}]),
        )
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, list_id, buyer_intent,
                do_not_contact, agent_id, assigned_representative_id, city, state,
                potential_contacts
            ) VALUES (
                $1,'https://example.test/qa-2','202 QA Lane, Nashville, TN','QA Seller Two',
                '6155559302','Prospect',$2,$2,$3,$4,0,0,NULL,$5,'Nashville','TN',NULL
            )
            """,
            lead_b, now_iso, ORG_ID, CAMPAIGN_ID, rep_b_id,
        )
        for mem_id, entity_type, entity_id in (
            (f"{PREFIX}mem-agent", "agent", agent_a),
            (f"{PREFIX}mem-buyer", "buyer", buyer_a),
            (f"{PREFIX}mem-lead", "lead", lead_a),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id, campaign_list_id,
                    added_at, added_by_operator_id, membership_origin
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'manual')
                """,
                mem_id, ORG_ID, entity_type, entity_id, CAMPAIGN_ID,
                iso(now), rep_a_id,
            )

        # Manual phone association -> lead A. Used by unknown-caller QA candidate display.
        await conn.execute(
            """
            INSERT INTO contact_phone_associations (
                id, organization_id, phone_key, phone, entity_type, entity_id,
                label, source, created_by_operator_id, created_at
            ) VALUES ($1,$2,$3,'6155559399','lead',$4,'QA co-owner phone','manual',$5,$6)
            """,
            f"{PREFIX}assoc-lead-a", ORG_ID, phone_key("6155559399"), lead_a,
            rep_a_id, iso(now),
        )

        # ── Calls ─────────────────────────────────────────────────────────
        def ago(**kwargs) -> str:
            return iso(now - timedelta(**kwargs))

        async def add_call(
            suffix: str,
            *,
            direction: str,
            contact_type: str | None = None,
            contact_id: str | None = None,
            contact_phone: str | None = None,
            contact_name: str | None = None,
            created_at: str | None = None,
            duration: int = 0,
            disposition: str | None = None,
            provider_status: str | None = None,
            business_outcome: str | None = None,
            operator_id: str | None = None,
            initiated_by: str | None = None,
            answered_by: str | None = None,
            owner_at_call: str | None = None,
            recording_sid: str | None = None,
        ) -> str:
            call_id = f"{PREFIX}call-{suffix}"
            lead_id = contact_id if contact_type == "lead" else None
            agent_id = contact_id if contact_type == "agent" else None
            buyer_id = contact_id if contact_type == "buyer" else None
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
                    disposition, created_at, operator_id, organization_id,
                    contact_phone, contact_phone_key, contact_name_snapshot,
                    from_phone_key, to_phone_key, provider_status,
                    initiated_by_operator_id, answered_by_operator_id,
                    relationship_owner_operator_id_at_call, business_outcome,
                    recording_sid, context_list_id
                ) VALUES (
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23
                )
                """,
                call_id, f"CA-{call_id}", lead_id, agent_id, buyer_id, direction,
                duration, disposition, created_at or ago(minutes=5),
                operator_id, ORG_ID, contact_phone,
                phone_key(contact_phone) if contact_phone else None,
                contact_name,
                phone_key(contact_phone) if direction == "inbound" else None,
                phone_key(BUSINESS_PHONE) if direction == "inbound" else phone_key(contact_phone),
                provider_status, initiated_by, answered_by, owner_at_call,
                business_outcome, recording_sid, CAMPAIGN_ID,
            )
            return call_id

        # Agent A: three missed calls -> one grouped callback obligation.
        agent_a_old = await add_call(
            "agent-a-missed-old", direction="inbound", contact_type="agent",
            contact_id=agent_a, contact_phone="6155559101", contact_name="QA Agent Alpha",
            created_at=ago(days=45), disposition="missed", provider_status="missed",
            owner_at_call=rep_a_id,
        )
        agent_a_missed_1 = await add_call(
            "agent-a-missed-1", direction="inbound", contact_type="agent",
            contact_id=agent_a, contact_phone="6155559101", contact_name="QA Agent Alpha",
            created_at=ago(days=2), disposition="missed", provider_status="missed",
            owner_at_call=rep_a_id,
        )
        agent_a_missed_2 = await add_call(
            "agent-a-missed-2", direction="inbound", contact_type="agent",
            contact_id=agent_a, contact_phone="6155559101", contact_name="QA Agent Alpha",
            created_at=ago(hours=20), disposition="missed", provider_status="missed",
            owner_at_call=rep_a_id,
        )

        # Agent B owned by rep B, handled by rep A (coverage/collaboration).
        agent_b_call = await add_call(
            "agent-b-handled-by-a", direction="outbound", contact_type="agent",
            contact_id=agent_b, contact_phone="6155559102", contact_name="QA Agent Beta",
            created_at=ago(hours=3), duration=185, disposition="Answered",
            provider_status="completed", business_outcome="productive_conversation",
            operator_id="phase2.qa.rep.a", initiated_by=rep_a_id,
            answered_by=rep_a_id, owner_at_call=rep_b_id,
            recording_sid=f"{PREFIX}RE-agent-b",
        )

        # Buyer A owned by rep A, answered inbound by rep B.
        buyer_a_call = await add_call(
            "buyer-a-answered-by-b", direction="inbound", contact_type="buyer",
            contact_id=buyer_a, contact_phone="6155559201", contact_name="QA Buyer Alpha",
            created_at=ago(hours=2), duration=65, disposition="Answered",
            provider_status="completed", business_outcome="brief_contact",
            operator_id="phase2.qa.rep.b", answered_by=rep_b_id,
            owner_at_call=rep_a_id,
        )

        # Buyer B outbound unsuccessful attempts.
        await add_call(
            "buyer-b-no-answer", direction="outbound", contact_type="buyer",
            contact_id=buyer_b, contact_phone="6155559202", contact_name="QA Buyer Beta",
            created_at=ago(days=1), duration=0, disposition="No Answer",
            provider_status="no_answer", operator_id="phase2.qa.rep.b",
            initiated_by=rep_b_id, owner_at_call=rep_b_id,
        )
        await add_call(
            "buyer-b-voicemail-drop", direction="outbound", contact_type="buyer",
            contact_id=buyer_b, contact_phone="6155559202", contact_name="QA Buyer Beta",
            created_at=ago(hours=6), duration=0, disposition="No Answer (VM Drop)",
            provider_status="no_answer", operator_id="phase2.qa.rep.b",
            initiated_by=rep_b_id, owner_at_call=rep_b_id,
        )

        # Lead A: outbound unsuccessful + answered inbound.
        await add_call(
            "lead-a-no-answer", direction="outbound", contact_type="lead",
            contact_id=lead_a, contact_phone="6155559301", contact_name="QA Seller One",
            created_at=ago(days=3), duration=0, disposition="No Answer",
            provider_status="no_answer", operator_id="phase2.qa.rep.a",
            initiated_by=rep_a_id, owner_at_call=rep_a_id,
        )
        lead_a_call = await add_call(
            "lead-a-answered", direction="inbound", contact_type="lead",
            contact_id=lead_a, contact_phone="6155559301", contact_name="QA Seller One",
            created_at=ago(hours=5), duration=240, disposition="Answered",
            provider_status="completed", business_outcome="productive_conversation",
            operator_id="phase2.qa.rep.a", answered_by=rep_a_id,
            owner_at_call=rep_a_id,
        )

        # Unknown inbound missed ORG-scoped, no CRM record created.
        unknown_call = await add_call(
            "unknown-missed", direction="inbound", contact_type=None,
            contact_phone="6155559999", created_at=ago(minutes=30),
            disposition="missed", provider_status="missed",
        )
        # Unknown handled by inbound-only employee.
        await add_call(
            "unknown-answered-inbound", direction="inbound", contact_type=None,
            contact_phone="6155559998", created_at=ago(hours=1), duration=40,
            disposition="Answered", provider_status="completed",
            business_outcome="brief_contact", operator_id="phase2.qa.inbound",
            answered_by=inbound_id,
        )
        # Unknown number associated with lead A (manual association candidate).
        associated_unknown = await add_call(
            "unknown-associated-number", direction="inbound", contact_type=None,
            contact_phone="6155559399", created_at=ago(hours=8), duration=0,
            disposition="missed", provider_status="missed",
        )
        # Old answered call for date filtering.
        old_buyer_call = await add_call(
            "buyer-a-old", direction="outbound", contact_type="buyer",
            contact_id=buyer_a, contact_phone="6155559201", contact_name="QA Buyer Alpha",
            created_at=ago(days=50), duration=150, disposition="Answered",
            provider_status="completed", operator_id="phase2.qa.rep.a",
            initiated_by=rep_a_id, owner_at_call=rep_a_id,
        )

        # ── Obligations (read-only in 2B) ─────────────────────────────────
        ob_svc = CommunicationObligationService(conn)
        ob_agent_a = await ob_svc.create_or_merge_callback(
            organization_id=ORG_ID,
            phone="6155559101",
            context_key=f"agent:{agent_a}",
            contact_type="agent",
            contact_id=agent_a,
            origin="missed_inbound_call",
            assigned_operator_id=rep_a_id,
            assignment_source="relationship_owner",
            actor_operator_id=rep_a_id,
            first_required_attention_at=ago(days=45),
            sources=[
                {"source_type": "call_log", "source_id": agent_a_old, "source_role": "missed_call"},
                {"source_type": "call_log", "source_id": agent_a_missed_1, "source_role": "missed_call"},
                {"source_type": "call_log", "source_id": agent_a_missed_2, "source_role": "missed_call"},
            ],
        )
        ob_unknown = await ob_svc.create_or_merge_callback(
            organization_id=ORG_ID,
            phone="6155559999",
            context_key="",
            origin="missed_inbound_call",
            actor_operator_id=admin["id"],
            first_required_attention_at=ago(minutes=30),
            sources=[
                {"source_type": "call_log", "source_id": unknown_call, "source_role": "missed_call"},
            ],
        )
        await ob_svc.create_or_merge_callback(
            organization_id=ORG_ID,
            phone="6155559399",
            context_key="",
            origin="missed_inbound_call",
            actor_operator_id=admin["id"],
            first_required_attention_at=ago(hours=8),
            sources=[
                {"source_type": "call_log", "source_id": associated_unknown, "source_role": "missed_call"},
            ],
        )

        # ── Messages + meaningful interaction + notes ─────────────────────
        conv_agent_a = f"{PREFIX}conv-agent-a"
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                contact_name, status, last_message_at, created_at,
                assigned_operator_id
            ) VALUES ($1,$2,'agent',$3,'6155559101','QA Agent Alpha','open',$4,$4,$5)
            """,
            conv_agent_a, ORG_ID, agent_a, ago(hours=4), rep_a_id,
        )
        for idx, (direction, body, minutes) in enumerate(
            (("outbound", "Hi, returning your call.", 240), ("inbound", "Thanks, call me tomorrow.", 230)),
            start=1,
        ):
            await conn.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status, created_at, operator_id
                ) VALUES ($1,$2,$3,$4,'delivered',$5,$6)
                """,
                f"{PREFIX}msg-agent-a-{idx}", conv_agent_a, direction, body,
                ago(minutes=minutes), "phase2.qa.rep.a" if direction == "outbound" else None,
            )

        await conn.execute(
            """
            INSERT INTO contact_meaningful_interactions (
                id, organization_id, entity_type, entity_id, source_type, source_id,
                notes, logged_by_operator_id, occurred_at, created_at
            ) VALUES ($1,$2,'agent',$3,'call',$4,'QA productive conversation',$5,$6,$6)
            """,
            f"{PREFIX}meaningful-agent-b", ORG_ID, agent_b, f"CA-{agent_b_call}",
            rep_a_id, ago(hours=3),
        )
        await conn.execute(
            "UPDATE call_logs SET meaningful_interaction = 1 WHERE id = $1",
            agent_b_call,
        )
        notes_svc = CommunicationNoteService(conn)
        await notes_svc.create_note(
            organization_id=ORG_ID,
            author_operator_id=rep_a_id,
            body="QA note: caller asked for a return call after 10am.",
            call_log_id=agent_a_missed_2,
            obligation_id=ob_agent_a["id"],
            contact_type="agent",
            contact_id=agent_a,
        )

        # ── Phase 2C callback operations QA scenarios ─────────────────────
        def qa_user(username: str, op_id: str, role: str, *, prospect: int, agent: int, buyer: int, inbound: int) -> dict:
            return {
                "sub": username,
                "username": username,
                "operator_id": op_id,
                "role": role,
                "organization_id": ORG_ID,
                "prospect_dialer_access": bool(prospect),
                "agent_dialer_access": bool(agent),
                "buyer_dialer_access": bool(buyer),
                "receives_inbound_calls": bool(inbound),
            }

        rep_a_user = qa_user(
            "phase2.qa.rep.a", rep_a_id, "employee",
            prospect=1, agent=1, buyer=1, inbound=1,
        )
        rep_b_user = qa_user(
            "phase2.qa.rep.b", rep_b_id, "employee",
            prospect=1, agent=1, buyer=1, inbound=1,
        )
        mgr_user = qa_user(
            "phase2.qa.manager", mgr_id, "manager",
            prospect=1, agent=1, buyer=1, inbound=1,
        )
        cb_svc = CallbackService(conn)

        # Scheduled-overdue callback for rep A (existing grouped agent callback).
        await cb_svc.schedule_callback(
            ob_agent_a["id"], rep_a_user,
            scheduled_for=ago(minutes=30),
            timezone_name="America/Chicago",
            notes="Phase 2C QA overdue callback follow-up",
        )

        # Upcoming scheduled callback for rep B on lead B.
        lead_b_missed = await add_call(
            "cb-lead-b-missed", direction="inbound", contact_type="lead",
            contact_id=lead_b, contact_phone="6155559302", contact_name="QA Seller Two",
            created_at=ago(minutes=25), disposition="missed", provider_status="missed",
            owner_at_call=rep_b_id,
        )
        lead_b_cb = await cb_svc.handle_missed_inbound_call(
            call_log_id=lead_b_missed, organization_id=ORG_ID,
            from_number="6155559302", occurred_at=ago(minutes=25),
        )
        await cb_svc.schedule_callback(
            lead_b_cb["obligation_id"], rep_b_user,
            scheduled_for=iso(now + timedelta(hours=2)),
            timezone_name="America/Chicago",
            notes="Phase 2C QA upcoming callback follow-up",
        )

        # Restricted (DNC) contact with a missed call: visible in Restricted tab,
        # disabled for outbound communication.
        restricted_lead = f"{PREFIX}lead-restricted"
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone,
                kanban_stage, created_at, updated_at, organization_id, list_id,
                buyer_intent, do_not_contact, agent_id, assigned_representative_id,
                city, state
            ) VALUES (
                $1,'https://example.test/qa-restricted','303 QA Lane, Nashville, TN',
                'QA Restricted Seller','6155559303','Prospect',$2,$2,$3,$4,0,1,NULL,$5,
                'Nashville','TN'
            )
            """,
            restricted_lead, iso(now), ORG_ID, CAMPAIGN_ID, rep_a_id,
        )
        restricted_call = await add_call(
            "cb-restricted-missed", direction="inbound", contact_type="lead",
            contact_id=restricted_lead, contact_phone="6155559303",
            contact_name="QA Restricted Seller", created_at=ago(minutes=15),
            disposition="missed", provider_status="missed", owner_at_call=rep_a_id,
        )
        await cb_svc.handle_missed_inbound_call(
            call_log_id=restricted_call, organization_id=ORG_ID,
            from_number="6155559303", occurred_at=ago(minutes=15),
        )

        # Forwarded — Handling Unconfirmed call awaiting review.
        fwd_call = await add_call(
            "cb-forwarded-unconfirmed", direction="inbound", contact_type="lead",
            contact_id=lead_b, contact_phone="6155559302", contact_name="QA Seller Two",
            created_at=ago(minutes=12), duration=18, disposition=None,
            provider_status="completed", owner_at_call=rep_b_id,
        )
        await conn.execute(
            "UPDATE call_logs SET inbound_handling = 'forwarded_unconfirmed' WHERE id = $1",
            fwd_call,
        )

        # Ambiguous legacy callback entry for the manager/admin review queue.
        await conn.execute(
            """
            INSERT INTO communication_legacy_review (
                id, organization_id, legacy_list_id, entity_type, entity_id,
                contact_name, contact_phone, latest_missed_at, reason, status,
                evidence, created_at, updated_at
            ) VALUES ($1,$2,'prospect-callbacks-list','lead',$3,'QA Legacy Seller',
                      '6155559303',$4,'legacy_list_ambiguous','pending','Phase 2C QA seed',$5,$5)
            """,
            f"{PREFIX}legacy-review", ORG_ID, restricted_lead, ago(days=3), iso(now),
        )

        print("Phase 2 QA seed complete.")
        print(f"Organization: {ORG_ID}")
        print("Operators: phase2.qa.manager, phase2.qa.rep.a, phase2.qa.rep.b, phase2.qa.inbound")
        print("Password: same as the seeded dev admin (SEED_ADMIN_PASSWORD)")
        print(f"Agent A grouped callback: {ob_agent_a['id']} (3 missed calls)")
        print(f"Unknown unassigned callback: {ob_unknown['id']} (phone 6155559999)")
        print("Includes agent/buyer/seller calls, inbound/outbound, missed, answered, unsuccessful, unknown, old-date, and coverage calls.")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
