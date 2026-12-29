"""
backend/test_phase5b_commitments_db.py

Focused PostgreSQL + ASGI integration tests for Phase 5B:
- linked SMS conversation commitment synchronization on Calendar event
  reschedule/completion/cancellation/reassignment, including conservative
  handling of stale linked rows
- callback occurrence completion never resolves the callback obligation
- relationship check-in completion, deferral and stale-commitment suppression
- commitment responsibility vs relationship ownership, parked review safety
- Dashboard/My Work/Calendar consistency and Calendar callback-context
  authorization
- RFC 7807 commitment/summary API auth, scope and pagination
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi import FastAPI

from app_calendar.service import CalendarService
from commitments.router import router as commitments_router
from commitments.service import (
    CommitmentService,
    collect_contact_commitments,
    collect_operator_commitments,
)
from core.deps import get_current_user
from events.schemas import UpdateEventRequest
from events.service import EventService
from test_phase2_communication_db import Fixture, _connect
from work.service import WorkService
from timeline.service import ContactTimelineService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


async def _cleanup(conn, fx: Fixture):
    orgs = [fx.org_id, fx.org2_id]
    statements = [
        "DELETE FROM sms_conversation_commitments WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM communication_obligation_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM communication_obligation_sources WHERE obligation_id IN (SELECT id FROM communication_obligations WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_messages WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM event_reschedule_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM event_assignment_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM events WHERE organization_id = ANY($1::TEXT[])",
    ]
    for stmt in statements:
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass


async def _insert_event(
    conn, fx: Fixture, *, contact_type: str, contact_id: str, event_time: str,
    purpose: str = "appointment", status: str = "Pending", assigned: str | None = None,
    creator_username: str | None = None, event_id: str | None = None,
) -> str:
    eid = event_id or f"ev-{fx.tag}-{uuid.uuid4().hex[:8]}"
    col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[contact_type]
    await conn.execute(
        f"""
        INSERT INTO events (
            id, {col}, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose, booked_by_operator_id,
            booked_at
        ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,$8,$5)
        """,
        eid, contact_id, event_time, status, _iso(datetime.now(UTC)),
        creator_username or f"rep-a-{fx.tag}", fx.org_id, assigned, purpose,
    )
    return eid


async def _insert_callback_obligation(
    conn, fx: Fixture, *, contact_type: str, contact_id: str, assigned: str | None,
    state: str = "needs_callback", scheduled_for: str | None = None,
    scheduled_event_id: str | None = None, relationship_owner_id: str | None = None,
) -> str:
    oid = f"cb-{fx.tag}-{uuid.uuid4().hex[:8]}"
    await conn.execute(
        """
        INSERT INTO communication_obligations (
            id, organization_id, kind, channel, state, phone_key, context_key,
            contact_type, contact_id, scheduled_event_id, scheduled_for, origin,
            first_required_attention_at, last_activity_at, source_count,
            attempt_count, created_at, updated_at, assigned_operator_id,
            relationship_owner_id
        ) VALUES ($1,$2,'callback','call',$3,$4,'',$5,$6,$7,$8,'missed_inbound_call',$9,$9,1,0,$9,$9,$10,$11)
        """,
        oid, fx.org_id, state, f"phone-{fx.tag}-{oid}", contact_type, contact_id,
        scheduled_event_id, scheduled_for, _iso(datetime.now(UTC)),
        assigned, relationship_owner_id,
    )
    return oid


async def _insert_response_obligation(conn, fx: Fixture, *, conv_id: str, contact_type: str,
                                      contact_id: str, cycle_started_at: str) -> str:
    oid = f"msgob-{fx.tag}-{uuid.uuid4().hex[:8]}"
    await conn.execute(
        """
        INSERT INTO communication_obligations (
            id, organization_id, kind, channel, state, phone_key, context_key,
            contact_type, contact_id, conversation_id, origin, cycle_started_at,
            first_required_attention_at, last_activity_at, source_count,
            attempt_count, created_at, updated_at
        ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'',$4,$5,$6,'inbound_message',$7,$7,$7,1,0,$8,$8)
        """,
        oid, fx.org_id, f"phone-{fx.tag}", contact_type, contact_id, conv_id,
        cycle_started_at, _iso(datetime.now(UTC)),
    )
    return oid


async def _insert_sms_commitment(conn, fx: Fixture, *, conv_id: str, event_id: str | None,
                                 scheduled_for: str, assigned: str | None,
                                 status: str = "pending") -> str:
    cid = f"smscm-{fx.tag}-{uuid.uuid4().hex[:8]}"
    now = _iso(datetime.now(UTC))
    await conn.execute(
        """
        INSERT INTO sms_conversation_commitments (
            id, organization_id, conversation_id, event_id, commitment_type,
            scheduled_for, status, created_at, updated_at, assigned_operator_id,
            created_by_operator_id
        ) VALUES ($1,$2,$3,$4,'follow_up',$5,$6,$7,$7,$8,$8)
        """,
        cid, fx.org_id, conv_id, event_id, scheduled_for, status, now, assigned,
    )
    return cid


def test_sms_event_lifecycle_sync_and_stale_link_projection(monkeypatch):
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            buyer_id = await fx.add_buyer("life", phone="6155558101", owner=rep_a)
            conv = await fx.add_conversation("life", contact_type="buyer", contact_id=buyer_id,
                                             phone="6155558101", assigned_operator_id=rep_a)
            t1 = datetime.now(UTC) + timedelta(hours=3)
            t2 = datetime.now(UTC) + timedelta(hours=6)
            ev = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                     event_time=_iso(t1), purpose="follow_up", assigned=rep_a)
            cm = await _insert_sms_commitment(conn, fx, conv_id=conv, event_id=ev,
                                              scheduled_for=_iso(t1), assigned=rep_a)
            # Reschedule through the canonical EventService.
            await EventService(conn).update_event(
                ev, UpdateEventRequest(event_time=_iso(t2), reschedule_reason="seller asked"),
                organization_id=fx.org_id, actor_operator_id=rep_a,
            )
            row = await conn.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", cm)
            assert row["status"] == "pending"
            assert row["scheduled_for"] == _iso(t2), "linked SMS commitment time must reschedule"
            # Rescheduling is not completion.
            raw = await collect_operator_commitments(
                conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a,
            )
            event_commitments = [c for c in raw if c["commitment_id"] == f"event:{ev}"]
            assert len(event_commitments) == 1
            assert not any(c["commitment_id"] == f"sms_commitment:{cm}" for c in raw)
            assert event_commitments[0]["deadline"] == _iso(t2)

            # Reassignment updates linked commitment responsibility and canonical
            # responsibility without transferring relationship ownership.
            await EventService(conn).update_event(
                ev, UpdateEventRequest(assigned_operator_id=rep_b),
                organization_id=fx.org_id, actor_operator_id=rep_a,
            )
            row = await conn.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", cm)
            assert row["assigned_operator_id"] == rep_b
            raw_a = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            raw_b = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_b)
            assert not any(c["commitment_id"] == f"event:{ev}" for c in raw_a)
            assert any(c["commitment_id"] == f"event:{ev}" for c in raw_b)
            buyer_owner = await conn.fetchval("SELECT assigned_representative_id FROM buyers WHERE id=$1", buyer_id)
            assert buyer_owner == rep_a, "commitment reassignment must not change relationship ownership"

            # Completion syncs status and removes it from actionable matters.
            await EventService(conn).update_event(
                ev, UpdateEventRequest(status="Completed"),
                organization_id=fx.org_id, actor_operator_id=rep_b,
            )
            row = await conn.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", cm)
            assert row["status"] == "completed"
            raw_b = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_b)
            assert not any(c["commitment_id"] == f"event:{ev}" for c in raw_b)

            # Trash cancels linked commitment; restore reopens it.
            ev2 = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                      event_time=_iso(t2), purpose="follow_up", assigned=rep_a)
            cm2 = await _insert_sms_commitment(conn, fx, conv_id=conv, event_id=ev2,
                                               scheduled_for=_iso(t2), assigned=rep_a)
            assert await EventService(conn).soft_delete_event(ev2, organization_id=fx.org_id) is True
            row2 = await conn.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", cm2)
            assert row2["status"] == "cancelled"

            # Stale linked row: projection uses the authoritative event time and
            # never surfaces the stale sms_commitment row as a second commitment.
            ev3 = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                      event_time=_iso(t2), purpose="follow_up", assigned=rep_a)
            cm3 = await _insert_sms_commitment(conn, fx, conv_id=conv, event_id=ev3,
                                               scheduled_for=_iso(t1), assigned=rep_b, status="pending")
            raw_a = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            assert any(c["commitment_id"] == f"event:{ev3}" and c["deadline"] == _iso(t2) for c in raw_a)
            assert not any(c["commitment_id"] == f"sms_commitment:{cm3}" for c in raw_a)
            # A stale linked row whose event is already completed is hidden.
            await conn.execute("UPDATE events SET status='Completed' WHERE id=$1", ev2)
            await conn.execute("UPDATE sms_conversation_commitments SET status='pending' WHERE id=$1", cm2)
            raw_a = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            assert not any("event:" + ev2 == c["commitment_id"] for c in raw_a)
            assert not any(c["commitment_id"] == f"sms_commitment:{cm2}" for c in raw_a)
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_callback_occurrence_completion_does_not_resolve_obligation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            buyer_id = await fx.add_buyer("cb", phone="6155558201", owner=rep_a)
            event_time = _iso(datetime.now(UTC) + timedelta(hours=2))
            ev = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                     event_time=event_time, purpose="callback", assigned=rep_a)
            cb = await _insert_callback_obligation(
                conn, fx, contact_type="buyer", contact_id=buyer_id, assigned=rep_a,
                state="scheduled", scheduled_for=event_time, scheduled_event_id=ev,
                relationship_owner_id=rep_a,
            )
            raw = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            callbacks = [c for c in raw if c["commitment_id"] == f"callback:{cb}"]
            assert len(callbacks) == 1
            assert not any(c["commitment_id"] == f"event:{ev}" for c in raw)
            assert callbacks[0]["status"] == "scheduled"

            # Completing the Calendar occurrence releases the schedule back to
            # needs_callback; it must NOT resolve the obligation.
            await EventService(conn).update_event(
                ev, UpdateEventRequest(status="Completed"),
                organization_id=fx.org_id, actor_operator_id=rep_a,
            )
            row = await conn.fetchrow("SELECT state FROM communication_obligations WHERE id=$1", cb)
            assert row["state"] == "needs_callback"
            raw2 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            cb2 = next(c for c in raw2 if c["commitment_id"] == f"callback:{cb}")
            assert cb2["immediate"] is True
            assert cb2["status"] == "needs_callback"
            assert "cancelled" not in cb2["status"] and "completed" not in cb2["status"]

            # Only obligation resolution removes it from open commitments.
            now = _iso(datetime.now(UTC))
            await conn.execute(
                "UPDATE communication_obligations SET state='resolved', resolved_at=$1, resolved_by_operator_id=$2 WHERE id=$3",
                now, rep_a, cb,
            )
            raw3 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a)
            assert not any(c["commitment_id"] == f"callback:{cb}" for c in raw3)
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_relationship_checkin_semantics_deferral_and_suppression(monkeypatch):
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            agent_id = await fx.add_agent("checkin", phone="6155558301", owner=rep_a, status="Active")
            now = datetime.now(UTC)
            established = _iso(now - timedelta(days=30))
            await conn.execute(
                "UPDATE agents SET relationship_established_at=$1, last_meaningful_interaction_at=NULL, next_check_in_at=NULL WHERE id=$2",
                established, agent_id,
            )
            raw = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            checkin = next(c for c in raw if c["commitment_id"] == f"relationship_check_in:agent:{agent_id}")
            assert checkin["type"] == "relationship_check_in"
            due_dt = datetime.fromisoformat(checkin["deadline"])
            assert due_dt < now  # Active = 21 days after establishment (30 days ago)

            # A stale/overdue pending event or completed/canceled event must not
            # suppress the maintenance check-in.
            stale_ev = await _insert_event(conn, fx, contact_type="agent", contact_id=agent_id,
                                           event_time=_iso(now - timedelta(days=1)),
                                           purpose="follow_up", assigned=rep_a)
            raw_stale = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert any(c["commitment_id"] == f"relationship_check_in:agent:{agent_id}" for c in raw_stale)
            await conn.execute("UPDATE events SET status='Canceled' WHERE id=$1", stale_ev)
            raw_canceled = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert any(c["commitment_id"] == f"relationship_check_in:agent:{agent_id}" for c in raw_canceled)
            await conn.execute("UPDATE events SET status='Completed' WHERE id=$1", stale_ev)
            raw_completed = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert any(c["commitment_id"] == f"relationship_check_in:agent:{agent_id}" for c in raw_completed)

            # A genuine upcoming related commitment suppresses the duplicate
            # maintenance reminder.
            future_ev = await _insert_event(conn, fx, contact_type="agent", contact_id=agent_id,
                                            event_time=_iso(now + timedelta(days=1)),
                                            purpose="follow_up", assigned=rep_a)
            raw_future = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert not any(c["commitment_id"] == f"relationship_check_in:agent:{agent_id}" for c in raw_future)
            assert any(c["commitment_id"] == f"event:{future_ev}" for c in raw_future)

            # Deferral: changing next_check_in_at reschedules the check-in; it
            # does not count as meaningful interaction/completion.
            await conn.execute("UPDATE events SET status='Canceled' WHERE id=$1", future_ev)
            deferred = _iso(now + timedelta(days=2))
            await conn.execute(
                "UPDATE agents SET next_check_in_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                deferred, agent_id,
            )
            raw_deferred = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            checkin2 = next(c for c in raw_deferred if c["commitment_id"] == f"relationship_check_in:agent:{agent_id}")
            assert checkin2["deadline"] == deferred
            assert checkin2["evidence"]["explicit_override"] is True
            last_meaningful = await conn.fetchval("SELECT last_meaningful_interaction_at FROM agents WHERE id=$1", agent_id)
            assert last_meaningful is None

            # Work queue consumes the canonical projection: deferred check-in is
            # due (2 days ahead) but not overdue.
            work = WorkService(conn)
            due_items = await work.list_items(current_user=fx.user("rep-a"), domain="agent", queue="followups_due")
            assert agent_id in {i["id"] for i in due_items["items"]}
            assert any(i["commitment_type"] == "relationship_check_in" for i in due_items["items"])
            overdue_items = await work.list_items(current_user=fx.user("rep-a"), domain="agent", queue="overdue")
            assert agent_id not in {i["id"] for i in overdue_items["items"]}

            # A meaningful interaction satisfies maintenance and recalculates
            # the next check-in from the interaction baseline.
            interaction_at = _iso(now)
            await conn.execute(
                "UPDATE agents SET next_check_in_at=NULL, last_meaningful_interaction_at=$1 WHERE id=$2",
                interaction_at, agent_id,
            )
            raw_done = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            checkin3 = next(c for c in raw_done if c["commitment_id"] == f"relationship_check_in:agent:{agent_id}")
            due3 = datetime.fromisoformat(checkin3["deadline"])
            assert now < due3 < now + timedelta(days=22)
            # Default My Work horizon (7 days) does not include it as due yet.
            due_default = await work.list_items(current_user=fx.user("rep-a"), domain="agent", queue="followups_due")
            assert agent_id not in {i["id"] for i in due_default["items"]}
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_commitment_responsibility_parked_safety_calendar_and_dashboard_consistency(monkeypatch):
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            buyer_id = await fx.add_buyer("resp", phone="6155558401", owner=rep_a, status="Cold")
            now = datetime.now(UTC)
            soon = now + timedelta(seconds=5)
            past = now - timedelta(hours=2)
            due_event = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                            event_time=_iso(soon), purpose="follow_up", assigned=rep_b,
                                            creator_username=f"rep-b-{fx.tag}")
            overdue_event = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                                event_time=_iso(past), purpose="follow_up", assigned=rep_b,
                                                creator_username=f"rep-b-{fx.tag}")
            cb = await _insert_callback_obligation(
                conn, fx, contact_type="buyer", contact_id=buyer_id, assigned=rep_b,
                state="needs_callback", relationship_owner_id=rep_a,
            )
            # Parked review belongs to the relationship owner (rep-a); it must
            # stay parked and never auto-unpark.
            parked_at = _iso(now)
            parked_due = _iso(now + timedelta(seconds=10))
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, parked_at, parked_note,
                    parked_follow_up_at, created_at, updated_at
                ) VALUES ('buyer',$1,$2,$3,'follow up later',$4,$3,$3)
                """,
                buyer_id, fx.org_id, parked_at, parked_due,
            )
            owner = await conn.fetchval("SELECT assigned_representative_id FROM buyers WHERE id=$1", buyer_id)
            assert owner == rep_a

            raw_b = await collect_operator_commitments(
                conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_b,
                include_beyond_horizon=True,
            )
            ids_b = {c["commitment_id"] for c in raw_b}
            assert f"event:{due_event}" in ids_b
            assert f"event:{overdue_event}" in ids_b
            assert f"callback:{cb}" in ids_b
            assert not any(c["type"] == "parked_review" for c in raw_b)
            raw_a = await collect_operator_commitments(
                conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert any(c["type"] == "parked_review" for c in raw_a)
            assert not any(c["commitment_id"] in (f"event:{due_event}", f"event:{overdue_event}", f"callback:{cb}") for c in raw_a)
            # Read-only projection: parked state unchanged, no unpark/dial side effect.
            ws = await conn.fetchrow(
                "SELECT parked_at, parked_follow_up_at FROM contact_work_state WHERE entity_type='buyer' AND entity_id=$1",
                buyer_id,
            )
            assert ws["parked_at"] == parked_at and ws["parked_follow_up_at"] == parked_due

            # My Work queues use commitment responsibility, not contact ownership.
            work = WorkService(conn)
            due_b = await work.list_items(current_user=fx.user("rep-b"), domain="buyer", queue="followups_due")
            assert buyer_id in {i["id"] for i in due_b["items"]}
            over_b = await work.list_items(current_user=fx.user("rep-b"), domain="buyer", queue="overdue")
            over_row = next(i for i in over_b["items"] if i["id"] == buyer_id)
            assert over_row["commitment_type"] == "follow_up"
            due_a = await work.list_items(current_user=fx.user("rep-a"), domain="buyer", queue="followups_due")
            assert buyer_id in {i["id"] for i in due_a["items"]}
            assert any(i["commitment_type"] == "parked_follow_up" for i in due_a["items"])

            # Dashboard summary uses the same canonical projection and does not
            # double count callback occurrence events or overdue items.
            svc = CommitmentService(conn)
            summary_b = await svc.summary(fx.user("rep-b"))
            assert summary_b["overdue"] == 1  # overdue_event only
            # due_today: needs_callback immediate + due_event (future same UTC day;
            # guard around midnight by checking the canonical event deadline date).
            expected_due_today = 1 + (1 if soon.astimezone(UTC).date() == now.astimezone(UTC).date() else 0)
            assert summary_b["due_today"] == expected_due_today
            assert summary_b["by_domain"]["buyer"]["overdue"] == 1
            assert "definitions" in summary_b and "UTC" in summary_b["timezone"]

            # Calendar exposes callback context only when the callback itself is
            # authorized (assigned/owner/team/unassigned), and preserves existing
            # occurrence status.
            cal_b = await CalendarService(conn).get_month(
                now.year, now.month, organization_id=fx.org_id,
                viewer_operator_id=rep_b, viewer_username=f"rep-b-{fx.tag}",
                scoped_operator_ids=[rep_b], viewer_is_admin=False,
            )
            day_items = [it for day in cal_b["days"].values() for it in day]
            ev_b = next(it for it in day_items if it["id"] == due_event)
            assert ev_b["callback_obligation_id"] is None  # not a callback event

            # Unassigned callback event visible to both; obligation assigned to
            # rep_b, relationship owner rep-a-without-team -> rep_a sees event
            # occurrence but not callback context; rep_b sees callback context.
            cb_event = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                           event_time=_iso(soon), purpose="callback", assigned=None,
                                           creator_username=f"rep-a-{fx.tag}")
            cb2 = await _insert_callback_obligation(
                conn, fx, contact_type="buyer", contact_id=buyer_id, assigned=rep_b,
                state="scheduled", scheduled_for=_iso(soon), scheduled_event_id=cb_event,
                relationship_owner_id=None,
            )
            cal_a = await CalendarService(conn).get_month(
                now.year, now.month, organization_id=fx.org_id,
                viewer_operator_id=rep_a, viewer_username=f"rep-a-{fx.tag}",
                scoped_operator_ids=[rep_a], viewer_is_admin=False,
            )
            cal_b2 = await CalendarService(conn).get_month(
                now.year, now.month, organization_id=fx.org_id,
                viewer_operator_id=rep_b, viewer_username=f"rep-b-{fx.tag}",
                scoped_operator_ids=[rep_b], viewer_is_admin=False,
            )
            item_a = next(it for day in cal_a["days"].values() for it in day if it["id"] == cb_event)
            item_b = next(it for day in cal_b2["days"].values() for it in day if it["id"] == cb_event)
            assert item_a["callback_obligation_id"] is None
            assert item_b["callback_obligation_id"] == cb2
            assert item_b["callback_obligation_state"] == "scheduled"

            # Timeline upcoming commitments mirror the same canonical source:
            # only viewer-authorized commitments and no callback/event duplicate.
            timeline = ContactTimelineService(conn)
            tl_b = await timeline.get_timeline("buyer", buyer_id, fx.user("rep-b"), limit=50)
            up_b = {u["commitment_id"] for u in tl_b["upcoming_commitments"]}
            assert f"event:{due_event}" in up_b and f"event:{overdue_event}" in up_b
            assert f"callback:{cb}" in up_b
            assert not any(u["commitment_type"] == "parked_review" for u in tl_b["upcoming_commitments"])
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_commitments_api_scope_pagination_and_rfc7807():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            buyer_id = await fx.add_buyer("api", phone="6155558501", owner=rep_a, status="Cold")
            now = datetime.now(UTC)
            ev1 = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                      event_time=_iso(now + timedelta(seconds=5)),
                                      purpose="follow_up", assigned=rep_a)
            ev2 = await _insert_event(conn, fx, contact_type="buyer", contact_id=buyer_id,
                                      event_time=_iso(now + timedelta(hours=1)),
                                      purpose="appointment", assigned=rep_a)
            holder = {"user": fx.user("rep-a")}

            app = FastAPI()
            app.include_router(commitments_router)
            app.dependency_overrides[get_current_user] = lambda: holder["user"]
            app.dependency_overrides[__import__("core.deps", fromlist=["get_db"]).get_db] = lambda: conn

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                res = await client.get("/api/commitments/summary")
                assert res.status_code == 200
                summary = res.json()
                assert summary["operator_id"] == rep_a
                assert "due_today" in summary and "overdue" in summary
                assert summary["by_domain"]["buyer"]["due_today"] >= 1

                res = await client.get("/api/commitments?domain=buyer&per_page=1&page=1")
                assert res.status_code == 200
                body = res.json()
                assert body["per_page"] == 1 and body["total"] >= 2
                assert len(body["items"]) == 1
                assert body["pages"] >= 2
                item = body["items"][0]
                assert item["contact_name"] and item["commitment_id"]
                ids_page1 = [item["commitment_id"]]
                res2 = await client.get("/api/commitments?domain=buyer&per_page=1&page=2")
                assert res2.status_code == 200
                assert res2.json()["items"][0]["commitment_id"] not in ids_page1

                # Domain filtering + type filtering + unauthorised domain.
                res = await client.get("/api/commitments?domain=buyer&type=appointment")
                assert res.status_code == 200
                assert all(i["type"] == "appointment" for i in res.json()["items"])
                holder["user"] = fx.user("agentonly")
                res = await client.get("/api/commitments?domain=buyer")
                assert res.status_code == 403
                assert res.json()["detail"]["type"].endswith("/forbidden")
                res = await client.get("/api/commitments/summary")
                assert res.status_code == 200
                assert "buyer" not in res.json()["by_domain"]
                holder["user"] = fx.user("rep-b")
                res = await client.get(f"/api/commitments?operator_id={rep_a}")
                assert res.status_code == 403
                res = await client.get("/api/commitments?status=bogus")
                assert res.status_code == 422
                assert res.json()["detail"]["type"].endswith("/validation-error")
                holder["user"] = fx.user("other")
                res = await client.get("/api/commitments/summary")
                assert res.status_code == 200
                res = await client.get("/api/commitments?domain=buyer")
                assert res.status_code == 200 and res.json()["total"] == 0
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
