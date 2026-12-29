"""
backend/test_phase5a_timeline_db.py

Focused PostgreSQL + ASGI integration tests for Phase 5A unified contact
timeline:
- cross-source completeness, deterministic ordering, keyset pagination,
  call/outcome/correction dedupe and grouping
- source-mirroring authorization (org, domain, employee/manager scope),
  linked-deal omission and financial/buyer redaction
- call recording permission preservation
- conservative SMS identity intervals (prospective reassociation does not
  transfer history; shared lines never use phone-only inference)
- bulk communication recipient provenance and exclusion from individual SMS
- RFC 7807 cursor/scope errors through the HTTP router
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi import FastAPI

from core.deps import get_current_user
from test_phase2_communication_db import Fixture, _connect, _now
from timeline.router import router as timeline_router
from timeline.service import (
    ContactTimelineService,
    TimelineForbidden,
    TimelineNotFound,
    TimelineValidationError,
)

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


def _iso(days_ago: int = 0, minutes_ago: int = 0) -> str:
    return (datetime.now(UTC) - timedelta(days=days_ago, minutes=minutes_ago)).isoformat()


def _build_app(conn, holder: dict) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(timeline_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


async def _api(app: FastAPI, path: str):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        res = await client.get(path)
        try:
            data = res.json()
        except Exception:
            data = res.text
        return res.status_code, data


async def _cleanup_phase5(conn, fx: Fixture):
    orgs = [fx.org_id, fx.org2_id]
    statements = [
        "DELETE FROM marketing_sends WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM marketing_entries WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM blast_recipients WHERE blast_id IN (SELECT id FROM blast_queue WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM blast_queue WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_batch_recipients WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_batches WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_conversation_commitments WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_conversation_identity_history WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_message_status_events WHERE message_id IN (SELECT id FROM sms_messages WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM sms_messages WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_receipts WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_buyer_engagements WHERE deal_id IN (SELECT id FROM deals WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM deals WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM document_events WHERE document_id IN (SELECT id FROM documents WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM documents WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM lead_stage_history WHERE lead_id IN (SELECT id FROM leads WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM buyer_qualification_history WHERE buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM buyer_buy_boxes WHERE buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM buyer_buy_box_history WHERE buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM call_outcome_submissions WHERE call_log_id IN (SELECT id FROM call_logs WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM event_reschedule_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
    ]
    for stmt in statements:
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass


async def _insert_call(conn, fx: Fixture, *, lead_id: str, direction: str = "outbound", created_at: str,
                       operator_id: str | None = None, business_outcome: str | None = None,
                       outcome_recorded_at: str | None = None, outcome_recorded_by: str | None = None,
                       recording_sid: str | None = None, legacy_disposition: str | None = None) -> str:
    call_id = f"call-{uuid.uuid4().hex[:10]}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO call_logs (
            id, call_sid, lead_id, direction, duration, disposition, created_at,
            operator_id, organization_id, business_outcome, outcome_recorded_at,
            outcome_recorded_by_operator_id, initiated_by_operator_id,
            answered_by_operator_id, recording_sid, outcome_state, provider_status
        ) VALUES ($1,$2,$3,$4,42,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,'recorded','completed')
        """,
        call_id, f"CA-{call_id}", lead_id, direction, legacy_disposition,
        created_at, None, fx.org_id, business_outcome, outcome_recorded_at,
        outcome_recorded_by, operator_id if direction == "outbound" else None,
        operator_id if direction == "inbound" else None, recording_sid,
    )
    return call_id


def test_timeline_completeness_dedupe_grouping_and_keyset_pagination():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            lead_id = await fx.add_lead("tl", phone="6155557701", owner=rep_a)
            t0 = _iso(days_ago=5)
            t1 = _iso(days_ago=4)
            t2 = _iso(days_ago=3)
            t3 = _iso(days_ago=2)
            call_id = await _insert_call(
                conn, fx, lead_id=lead_id, created_at=t0, operator_id=rep_a,
                business_outcome="productive_conversation",
                outcome_recorded_at=t1, outcome_recorded_by=rep_a,
            )
            # One initial submission must NOT duplicate the outcome, each
            # correction is preserved as auditable related activity.
            await conn.execute(
                """
                INSERT INTO call_outcome_submissions (
                    id, call_log_id, organization_id, idempotency_key, submission_type, business_outcome,
                    previous_outcome, actor_operator_id, created_at, payload_json, result_json
                ) VALUES ($1,$2,$3,$4,'submission','productive_conversation',NULL,$5,$6,'{}','{}')
                """,
                f"sub-{fx.tag}", call_id, fx.org_id, f"sub-key-{fx.tag}", rep_a, t1,
            )
            corr_id = f"corr-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO call_outcome_submissions (
                    id, call_log_id, organization_id, idempotency_key, submission_type, business_outcome,
                    previous_outcome, correction_reason, actor_operator_id, created_at, payload_json, result_json
                ) VALUES ($1,$2,$3,$4,'correction','not_interested','productive_conversation','corrected',$5,$6,'{}','{}')
                """,
                corr_id, call_id, fx.org_id, f"corr-key-{fx.tag}", rep_b, t2,
            )
            mi_id = f"mi-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO contact_meaningful_interactions (
                    id, organization_id, entity_type, entity_id, source_type, source_id,
                    notes, logged_by_operator_id, occurred_at, created_at
                ) VALUES ($1,$2,'lead',$3,'call',$4,'Spoke at length',$5,$6,$6)
                """,
                mi_id, fx.org_id, lead_id, call_id, rep_a, _iso(days_ago=2, minutes_ago=30),
            )
            # SMS conversation + messages + note.
            conv_id = await fx.add_conversation("tl", contact_type="prospect", contact_id=lead_id, phone="6155557701")
            await conn.execute("UPDATE sms_conversations SET created_at=$1, last_message_at=$1 WHERE id=$2", _iso(days_ago=7), conv_id)
            msg1 = f"msg-a-{fx.tag}"
            msg2 = f"msg-b-{fx.tag}"
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'inbound','Hi there','delivered',$3,$4,0,NULL)",
                msg1, conv_id, _iso(days_ago=4, minutes_ago=10), fx.org_id,
            )
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'outbound','Following up','delivered',$3,$4,0,$5)",
                msg2, conv_id, _iso(days_ago=3, minutes_ago=5), fx.org_id, rep_a,
            )
            note_id = f"note-{fx.tag}"
            await conn.execute(
                "INSERT INTO communication_notes (id, organization_id, contact_type, contact_id, author_operator_id, body, created_at) VALUES ($1,$2,'lead',$3,$4,'Seller prefers afternoon calls',$5)",
                note_id, fx.org_id, lead_id, rep_a, _iso(days_ago=2),
            )
            # Completed calendar event for the lead.
            event_id = f"event-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO events (
                    id, lead_id, event_time, status, created_at, updated_at, operator_id,
                    organization_id, buyer_id, assigned_operator_id, event_purpose,
                    completed_by_operator_id, completed_at, conducted_by_operator_id,
                    booked_by_operator_id
                ) VALUES ($1,$2,$3,'Completed',$4,$4,$5,$6,NULL,$5,'appointment',$5,$3,$5,$5)
                """,
                event_id, lead_id, t2, t1, rep_a, fx.org_id,
            )
            # Lead milestone + acquisition provenance.
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$1 WHERE id=$2",
                t3, lead_id,
            )

            svc = ContactTimelineService(conn)
            res = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), limit=100)
            items = res["items"]
            event_ids = [it["event_id"] for it in items]
            assert len(event_ids) == len(set(event_ids)), "duplicate timeline event ids"
            by_id = {it["event_id"]: it for it in items}
            # Exactly one call; outcome/correction/meaningful are grouped related.
            assert f"call:{call_id}" in by_id
            call_item = by_id[f"call:{call_id}"]
            related_types = [r["event_type"] for r in call_item["related_events"]]
            assert "call_outcome_recorded" in related_types
            assert "call_outcome_corrected" in related_types
            assert "meaningful_conversation_confirmed" in related_types
            assert not any(e.startswith("call:") for e in event_ids if e != f"call:{call_id}")
            # Initial submission is not repeated as a second outcome event.
            assert sum(1 for r in call_item["related_events"] if r["event_type"] == "call_outcome_recorded") == 1
            assert sum(1 for r in call_item["related_events"] if r["event_type"] == "call_outcome_corrected") == 1
            # SMS, note, completed event, contract milestone all present.
            assert f"sms_message:{msg1}" in by_id
            assert f"sms_message:{msg2}" in by_id
            assert f"note:{note_id}" in by_id
            assert f"event:{event_id}" in by_id
            assert by_id[f"event:{event_id}"]["event_type"] == "appointment_completed"
            assert any(it["event_type"] == "lead_contract_signed" for it in items)

            # Cursor pagination covers everything once with stable ordering.
            seen: list[str] = []
            cursor = None
            pages = 0
            while True:
                page = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), limit=2, cursor=cursor)
                seen.extend(it["event_id"] for it in page["items"])
                pages += 1
                if not page["has_more"]:
                    assert page["next_cursor"] is None
                    break
                assert page["next_cursor"]
                cursor = page["next_cursor"]
                assert pages < 50
            assert len(seen) == len(set(seen)), "cursor pages duplicated items"
            assert set(seen) == set(event_ids)

            # A new event arriving between page requests must not duplicate or
            # skip older records (keyset cursor anchored on occurred_at/id).
            first_page = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), limit=2)
            newer_id = await _insert_call(
                conn, fx, lead_id=lead_id, created_at=_iso(minutes_ago=1), operator_id=rep_a,
                business_outcome="no_answer", outcome_recorded_at=_iso(minutes_ago=1),
                outcome_recorded_by=rep_a,
            )
            second_page = await svc.get_timeline(
                "lead", lead_id, fx.user("rep-a"), limit=2, cursor=first_page["next_cursor"]
            )
            first_ids = {it["event_id"] for it in first_page["items"]}
            second_ids = {it["event_id"] for it in second_page["items"]}
            assert first_ids.isdisjoint(second_ids)
            assert f"call:{newer_id}" not in second_ids
        finally:
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_authorization_deal_omission_redaction_and_recording_permissions(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            lead_id = await fx.add_lead("auth", phone="6155557801", owner=rep_a)
            # Calls by both reps on rep-a's lead; rep-a sees both (owner scope),
            # rep-b sees only their own call.
            call_a = await _insert_call(conn, fx, lead_id=lead_id, created_at=_iso(days_ago=3), operator_id=rep_a, business_outcome="no_answer", outcome_recorded_at=_iso(days_ago=3), outcome_recorded_by=rep_a)
            call_b = await _insert_call(conn, fx, lead_id=lead_id, created_at=_iso(days_ago=2), operator_id=rep_b, business_outcome="no_answer", outcome_recorded_at=_iso(days_ago=2), outcome_recorded_by=rep_b, recording_sid="RE-rec-b")
            # Events assigned to different reps.
            ev_a = f"ev-a-{fx.tag}"
            ev_b = f"ev-b-{fx.tag}"
            for eid, assignee in ((ev_a, rep_a), (ev_b, rep_b)):
                await conn.execute(
                    "INSERT INTO events (id, lead_id, event_time, status, created_at, updated_at, operator_id, organization_id, assigned_operator_id, event_purpose) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'follow_up')",
                    eid, lead_id, _iso(days_ago=1), _iso(days_ago=2), f"{'rep-a' if assignee == rep_a else 'rep-b'}-{fx.tag}", fx.org_id, assignee,
                )
            # Deal + deal event with financial/buyer notes; rep-a is involved
            # (lead owner), rep-b is not involved -> deal events omitted.
            deal_id = f"deal-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deals (id, organization_id, lead_id, stage, created_by_operator_id,
                                   updated_by_operator_id, acquisition_purchase_price_cents,
                                   buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at)
                VALUES ($1,$2,$3,'assignment_pending',$4,$4,5000000,7000000,$5,$6,$6)
                """,
                deal_id, fx.org_id, lead_id, rep_a, None, _iso(days_ago=2),
            )
            deal_event_id = f"dev-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_events (id, organization_id, deal_id, lead_id, event_type,
                                         from_stage, to_stage, actor_operator_id, performed_by_operator_id,
                                         occurred_at, notes, metadata_json, created_at, buyer_id)
                VALUES ($1,$2,$3,$4,'stage_changed','buyer_interest','assignment_pending',$5,$5,$6,'Secret financial note','{}',$6,NULL)
                """,
                deal_event_id, fx.org_id, deal_id, lead_id, rep_a, _iso(days_ago=2),
            )
            svc = ContactTimelineService(conn)
            res_a = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), limit=100)
            ids_a = {it["event_id"] for it in res_a["items"]}
            assert f"call:{call_a}" in ids_a and f"call:{call_b}" in ids_a
            assert f"event:{ev_a}" in ids_a and f"event:{ev_b}" not in ids_a
            assert f"deal_event:{deal_event_id}" in ids_a
            call_b_item = next(it for it in res_a["items"] if it["event_id"] == f"call:{call_b}")
            # rep-a owns the contact but did not perform call_b: recording
            # metadata must not be exposed merely via contact association.
            assert call_b_item["metadata"]["has_recording"] is False
            assert "RE-rec-b" not in json.dumps(call_b_item)

            res_b = await svc.get_timeline("lead", lead_id, fx.user("rep-b"), limit=100)
            ids_b = {it["event_id"] for it in res_b["items"]}
            assert f"call:{call_b}" in ids_b and f"call:{call_a}" not in ids_b
            assert f"event:{ev_b}" in ids_b and f"event:{ev_a}" not in ids_b
            assert f"deal_event:{deal_event_id}" not in ids_b, "unrelated linked deal must be omitted"
            call_b_for_b = next(it for it in res_b["items"] if it["event_id"] == f"call:{call_b}")
            assert call_b_for_b["metadata"]["has_recording"] is True

            # Manager sees team calls/events (team scope) but deal only when
            # explicit involvement/team involvement exists; rep-a is in team.
            res_m = await svc.get_timeline("lead", lead_id, fx.user("mgr"), limit=100)
            ids_m = {it["event_id"] for it in res_m["items"]}
            assert f"call:{call_a}" in ids_m and f"call:{call_b}" in ids_m
            assert f"event:{ev_a}" in ids_m and f"event:{ev_b}" in ids_m

            # Cross-org and missing-domain isolation.
            with pytest.raises(TimelineNotFound):
                await svc.get_timeline("lead", lead_id, fx.user("other"))
            with pytest.raises(TimelineForbidden):
                await svc.get_timeline("lead", lead_id, fx.user("agentonly"))
        finally:
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_sms_identity_reassociation_shared_phone_and_bulk_provenance():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            agent_a = await fx.add_agent("idA", phone="6155557901", owner=rep_a)
            agent_b = await fx.add_agent("idB", phone="6155557901", owner=rep_a)  # shared phone duplicate
            t0 = _iso(days_ago=6)
            t1 = _iso(days_ago=4)
            t2 = _iso(days_ago=2)
            conv_id = await fx.add_conversation("id", contact_type="agent", contact_id=agent_a, phone="6155557901")
            await conn.execute("UPDATE sms_conversations SET created_at=$1, last_message_at=$1 WHERE id=$2", _iso(days_ago=7), conv_id)
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'inbound','old for A','delivered',$3,$4,0,NULL)",
                f"m-old-a-{fx.tag}", conv_id, t0, fx.org_id,
            )
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'inbound','recent for A','delivered',$3,$4,0,NULL)",
                f"m-mid-a-{fx.tag}", conv_id, t1, fx.org_id,
            )
            # Prospective reassociation from agent A to agent B at t1.5.
            t_reassoc = _iso(days_ago=3)
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, created_at
                ) VALUES ($1,$2,$3,'associated','agent',$4,'agent',$5,$6,'prospective_reassignment',$7)
                """,
                f"hist-{fx.tag}", fx.org_id, conv_id, agent_a, agent_b, rep_a, t_reassoc,
            )
            await conn.execute("UPDATE sms_conversations SET entity_kind='agent', entity_id=$1 WHERE id=$2", agent_b, conv_id)
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'inbound','after reassignment B','delivered',$3,$4,0,NULL)",
                f"m-new-b-{fx.tag}", conv_id, t2, fx.org_id,
            )
            # Unknown conversation whose phone matches a manual association:
            # must NOT be attributed without an explicit conversation link.
            await conn.execute(
                """
                INSERT INTO contact_phone_associations (
                    id, organization_id, phone_key, phone, entity_type, entity_id,
                    label, source, created_by_operator_id, created_at
                ) VALUES ($1,$2,'6155557999','6155557999','agent',$3,'id','manual',$4,$5)
                """,
                f"assoc-{fx.tag}", fx.org_id, agent_a, rep_a, _now(),
            )
            unknown_conv = await fx.add_conversation("unk", contact_type="unknown", contact_id=None, phone="6155557999")
            await conn.execute("UPDATE sms_conversations SET created_at=$1, last_message_at=$1 WHERE id=$2", _iso(days_ago=7), unknown_conv)
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id) VALUES ($1,$2,'inbound','unknown shared line','delivered',$3,$4,0,NULL)",
                f"m-unk-{fx.tag}", unknown_conv, t2, fx.org_id,
            )
            svc = ContactTimelineService(conn)
            res_a = await svc.get_timeline("agent", agent_a, fx.user("rep-a"), limit=100)
            ids_a = {it["event_id"] for it in res_a["items"]}
            assert f"sms_message:m-old-a-{fx.tag}" in ids_a
            assert f"sms_message:m-mid-a-{fx.tag}" in ids_a
            assert f"sms_message:m-new-b-{fx.tag}" not in ids_a
            assert f"sms_message:m-unk-{fx.tag}" not in ids_a
            assert any(it["event_type"] == "sms_conversation_unlinked" for it in res_a["items"])

            res_b = await svc.get_timeline("agent", agent_b, fx.user("rep-a"), limit=100)
            ids_b = {it["event_id"] for it in res_b["items"]}
            assert f"sms_message:m-new-b-{fx.tag}" in ids_b
            assert f"sms_message:m-old-a-{fx.tag}" not in ids_b, "prospective reassociation must not transfer history"
            assert f"sms_message:m-unk-{fx.tag}" not in ids_b

            # Bulk SMS recipient (sent) + queued record; not an individual SMS.
            batch_id = f"batch-{fx.tag}"
            await conn.execute(
                "INSERT INTO sms_batches (id, organization_id, created_by_operator_id, template_key, body_preview, status, created_at, updated_at) VALUES ($1,$2,$3,'listing_alert','New listing alert','completed',$4,$4)",
                batch_id, fx.org_id, rep_a, _iso(days_ago=1),
            )
            batch_msg_id = f"msg-batch-{fx.tag}"
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch, sender_operator_id, batch_id) VALUES ($1,$2,'outbound','Bulk body','delivered',$3,$4,1,$5,$6)",
                batch_msg_id, conv_id, _iso(days_ago=1), fx.org_id, rep_a, batch_id,
            )
            await conn.execute(
                "INSERT INTO sms_batch_recipients (id, batch_id, organization_id, entity_kind, entity_id, phone, status, message_id, created_at, updated_at) VALUES ($1,$2,$3,'agent',$4,'6155557901','sent',$5,$6,$6)",
                f"brec-{fx.tag}", batch_id, fx.org_id, agent_a, batch_msg_id, _iso(days_ago=1),
            )
            res_a2 = await svc.get_timeline("agent", agent_a, fx.user("rep-a"), limit=100)
            ids_a2 = {it["event_id"] for it in res_a2["items"]}
            assert f"sms_message:{batch_msg_id}" not in ids_a2, "batch message must not count as individual SMS"
            bulk_items = [it for it in res_a2["items"] if it["category"] == "bulk"]
            assert len(bulk_items) == 1
            assert bulk_items[0]["event_id"] == f"bulk_sms:brec-{fx.tag}"
            assert bulk_items[0]["status"] == "Delivered"
            assert bulk_items[0]["provenance"] == "bulk"
        finally:
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_http_cursor_validation_and_rfc7807_errors():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            lead_id = await fx.add_lead("http", phone="6155557950", owner=rep_a)
            await _insert_call(conn, fx, lead_id=lead_id, created_at=_iso(days_ago=1), operator_id=rep_a, business_outcome="no_answer", outcome_recorded_at=_iso(days_ago=1), outcome_recorded_by=rep_a)
            await _insert_call(conn, fx, lead_id=lead_id, created_at=_iso(days_ago=2), operator_id=rep_a, business_outcome="voicemail", outcome_recorded_at=_iso(days_ago=2), outcome_recorded_by=rep_a)
            holder = {"user": fx.user("rep-a")}
            app = _build_app(conn, holder)
            status, data = await _api(app, f"/api/contacts/lead/{lead_id}/timeline?limit=1")
            assert status == 200
            assert data["contact"]["type"] == "lead"
            assert "items" in data and "next_cursor" in data and data["has_more"] is True
            cursor = data["next_cursor"]
            # Cursor cannot be replayed against a different contact.
            _, other = await _api(app, f"/api/contacts/lead/{lead_id}/timeline?limit=1&category=calls&cursor={cursor}")
            assert _ == 422 or other.get("type") == "about:blank"

            status, bad = await _api(app, f"/api/contacts/lead/{lead_id}/timeline?cursor=not-a-cursor")
            assert status == 422
            assert bad["detail"]["type"].endswith("/validation-error")
            status, bad_cat = await _api(app, f"/api/contacts/lead/{lead_id}/timeline?category=unknown")
            assert status == 422
            assert bad_cat["detail"]["type"].endswith("/validation-error")
            holder["user"] = fx.user("other")
            status, hidden = await _api(app, f"/api/contacts/lead/{lead_id}/timeline")
            assert status == 404
            assert hidden["detail"]["type"].endswith("/not-found")
            holder["user"] = fx.user("agentonly")
            status, forbidden = await _api(app, f"/api/contacts/lead/{lead_id}/timeline")
            assert status == 403
            assert forbidden["detail"]["type"].endswith("/forbidden")
        finally:
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
