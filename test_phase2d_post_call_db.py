"""
backend/test_phase2d_post_call_db.py

Phase 2D PostgreSQL-backed post-call outcome tests: coordinated submissions,
idempotency, meaningful-interaction rules, relationship/appointment actions,
callback resolution/requested callbacks, DNC, automatic technical outcomes,
corrections, Calls read extensions, and foundational outcome metrics.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from analytics.outcomes import OutcomeMetricsService
from analytics.service import period_bounds
from callbacks.schemas import KeepOutstandingRequest
from callbacks.service import CallbackService
from calls.service import CallService
from core.phone import phone_key
from events.schemas import UpdateEventRequest
from events.service import EventService
from post_call.schemas import (
    AssignRepresentativeAction,
    CallbackResolutionAction,
    CreateContactAction,
    DoNotContactAction,
    PostCallOutcomeCorrectionRequest,
    PostCallOutcomeSubmitRequest,
    RelationshipUpdateAction,
    ScheduleEventAction,
)
from post_call.service import (
    PostCallConflict,
    PostCallForbidden,
    PostCallNotFound,
    PostCallService,
    PostCallValidation,
)
from test_phase2_communication_db import Fixture, _connect, _now


def _run(coro):
    return asyncio.run(coro)


def _future(hours: int = 2) -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=hours)).isoformat()


async def _queue_call(conn, fx: Fixture, **kwargs):
    call_context = kwargs.pop("call_context", "queue")
    outcome_state = kwargs.pop("outcome_state", "required")
    call_id = await fx.add_call(**kwargs)
    await conn.execute(
        """
        UPDATE call_logs
        SET call_context = $2, outcome_state = $3
        WHERE id = $1
        """,
        call_id,
        call_context,
        outcome_state,
    )
    return call_id


def test_productive_conversation_relationship_appointment_idempotency_and_correction():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            agent_id = await fx.add_agent("pc", phone="6155557001", owner=None)
            call_id = await fx.add_call(
                contact_type="agent", contact_id=agent_id,
                contact_phone="6155557001", contact_name="Agent pc",
                initiated_by=rep_a["operator_id"],
                operator_id=rep_a["username"],
                owner_at_call=None,
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required' WHERE id=$1",
                call_id,
            )
            svc = PostCallService(conn)
            future = _future(4)
            req = PostCallOutcomeSubmitRequest(
                call_id=call_id,
                business_outcome="productive_conversation",
                note="Discussed pocket listing and next steps.",
                actions=[
                    RelationshipUpdateAction(
                        contact_type="agent", status="Active",
                        notes="Move to active",
                    ),
                    ScheduleEventAction(
                        purpose="appointment",
                        event_time=future,
                        assigned_operator_id=rep_b["operator_id"],
                        notes="Listing walkthrough",
                    ),
                ],
            )
            key = f"sub-{uuid.uuid4().hex}"
            result = await svc.submit_outcome(rep_a, req, idempotency_key=key)
            assert result["business_outcome"] == "productive_conversation"
            assert result["outcome_state"] == "recorded"
            assert result["meaningful_interaction"] is True
            assert result["meaningful_created"] is True
            assert len(result["actions"]["note_ids"]) == 1
            assert len(result["actions"]["event_ids"]) == 1
            assert result["actions"]["relationship_change"]["new_status"] == "Active"
            assert result["idempotent_replay"] is False

            # Relationship ownership established explicitly; appointment
            # assignee differs from booker and relationship owner is untouched.
            agent = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent_id)
            assert agent["connection_status"] == "Active"
            assert agent["owner_operator_id"] == rep_a["operator_id"]
            event = await conn.fetchrow(
                "SELECT * FROM events WHERE id=$1", result["actions"]["event_ids"][0]
            )
            assert event["event_purpose"] == "appointment"
            assert event["source_call_log_id"] == call_id
            assert event["booked_by_operator_id"] == rep_a["operator_id"]
            assert event["assigned_operator_id"] == rep_b["operator_id"]
            assert event["operator_id"] == rep_a["username"]

            # Idempotent replay creates no duplicate note/interaction/event.
            replay = await svc.submit_outcome(rep_a, req, idempotency_key=key)
            assert replay["idempotent_replay"] is True
            assert len(replay["actions"]["event_ids"]) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id=$1", call_id
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_meaningful_interactions "
                "WHERE source_type='call' AND source_id=$1",
                result["call_sid"],
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_notes WHERE call_log_id=$1", call_id
            ) == 1

            # Duplicate submission without idempotency key -> conflict.
            with pytest.raises(PostCallConflict):
                await svc.submit_outcome(rep_a, req.model_copy(update={"actions": []}))

            # Calls detail carries outcome attribution + linked actions.
            detail = await CallService(conn).get_call_detail(call_id, rep_a)
            call_item = detail["call"]
            assert call_item["business_outcome"] == "productive_conversation"
            assert call_item["outcome_state"] == "recorded"
            assert call_item["outcome_recorded_by_name"]
            assert call_item["can_correct_outcome"] is True
            linked = detail["linked_actions"]
            assert len(linked["events"]) == 1
            assert linked["events"][0]["event_purpose"] == "appointment"
            assert linked["events"][0]["assigned_operator_id"] == rep_b["operator_id"]
            assert len(linked["relationship_changes"]) == 1
            assert linked["meaningful_interaction"] is not None

            # Correction by another plain employee is forbidden; manager and
            # recorder may correct. Meaningful attribution is corrected.
            with pytest.raises(PostCallForbidden):
                await svc.correct_outcome(
                    rep_b, call_id=call_id,
                    req=PostCallOutcomeCorrectionRequest(
                        business_outcome="brief_contact",
                        reason="Reclassified after review",
                    ),
                )
            corrected = await svc.correct_outcome(
                mgr, call_id=call_id,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="brief_contact",
                    reason="Only a short greeting",
                ),
            )
            assert corrected["business_outcome"] == "brief_contact"
            assert corrected["meaningful_interaction"] is False
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_meaningful_interactions "
                "WHERE source_type='call' AND source_id=$1",
                result["call_sid"],
            ) == 0
            call_row = await conn.fetchrow("SELECT * FROM call_logs WHERE id=$1", call_id)
            assert call_row["meaningful_interaction"] == 0
            # Independent appointment/relationship actions are not reversed.
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id=$1", call_id
            ) == 1
            agent = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent_id)
            assert agent["connection_status"] == "Active"
            audit = await conn.fetch(
                "SELECT * FROM call_outcome_submissions WHERE call_log_id=$1 ORDER BY created_at",
                call_id,
            )
            assert len(audit) == 2
            assert audit[1]["submission_type"] == "correction"
            assert audit[1]["previous_outcome"] == "productive_conversation"
            assert audit[1]["correction_reason"] == "Only a short greeting"

            # Explicit meaningful confirmation is only valid for RC/NI.
            with pytest.raises(PostCallValidation):
                await svc.correct_outcome(
                    mgr, call_id=call_id,
                    req=PostCallOutcomeCorrectionRequest(
                        business_outcome="brief_contact",
                        reason="Still brief",
                        meaningful_confirmed=True,
                    ),
                )
            # A correction to meaningful explicit Not Interested restores it.
            ni = await svc.correct_outcome(
                mgr, call_id=call_id,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="not_interested",
                    reason="Actually declined after discussion",
                    meaningful_confirmed=True,
                ),
            )
            assert ni["meaningful_interaction"] is True
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_meaningful_interactions "
                "WHERE source_type='call' AND source_id=$1",
                result["call_sid"],
            ) == 1
        finally:
            await conn.close()

    _run(run())


def test_callback_resolution_requested_callback_and_dnc():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            admin = fx.user("admin")
            other = fx.user("other")
            shared_phone = "6155557100"
            buyer_id = await fx.add_buyer("cb", phone=shared_phone, owner=rep_a["operator_id"])
            unrelated_buyer = await fx.add_buyer("othersame", phone="6155557101", owner=rep_b["operator_id"])
            call1 = await _queue_call(
                conn, fx,
                direction="inbound", contact_type="buyer", contact_id=buyer_id,
                contact_phone=shared_phone, contact_name="Buyer cb",
                disposition="missed", provider_status="missed",
                from_phone=shared_phone, to_phone="6155559900",
                org=fx.org_id, call_context="inbound", outcome_state="not_required",
            )
            callback_svc = CallbackService(conn)
            created = await callback_svc.handle_missed_inbound_call(
                call_log_id=call1, organization_id=fx.org_id,
                from_number=shared_phone, occurred_at=_now(),
            )
            obligation_id = created["obligation_id"]
            # Callback return call linked by phone/contact.
            call2 = await fx.add_call(
                direction="outbound", contact_type="buyer", contact_id=buyer_id,
                contact_phone=shared_phone, contact_name="Buyer cb",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='callback', outcome_state='required', "
                "provider_status='completed', duration=120, answered_at=$2 WHERE id=$1",
                call2, _now(),
            )
            svc = PostCallService(conn)
            # Connected callback return requires explicit resolution.
            with pytest.raises(PostCallValidation):
                await svc.submit_outcome(
                    rep_a,
                    PostCallOutcomeSubmitRequest(
                        call_id=call2,
                        business_outcome="productive_conversation",
                    ),
                )
            resolved = await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call2,
                    business_outcome="productive_conversation",
                    meaningful_confirmed=False,
                    actions=[
                        CallbackResolutionAction(
                            obligation_id=obligation_id,
                            resolution="resolve",
                            notes="Reached buyer and discussed criteria",
                        )
                    ],
                ),
            )
            assert resolved["actions"]["callback_resolution"] == "resolve"
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id=$1", obligation_id)
            assert ob["state"] == "resolved"
            assert ob["first_successful_contact_at"] is not None

            # Requested callback on a non-callback call creates one obligation
            # and one linked scheduled event; no duplicate on replay.
            lead_id = await fx.add_lead("req", phone="6155557102", owner=rep_a["operator_id"])
            call3 = await _queue_call(
                conn, fx, contact_type="lead", contact_id=lead_id,
                contact_phone="6155557102", contact_name="Owner req",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
                call_context="direct", duration=60, provider_status="completed",
            )
            schedule_at = _future(24)
            req = PostCallOutcomeSubmitRequest(
                call_id=call3,
                business_outcome="requested_callback",
                meaningful_confirmed=True,
                note="Owner asked to call back tomorrow afternoon.",
                requested_callback_scheduled_for=schedule_at,
                requested_callback_timezone="America/Chicago",
                requested_callback_assignee_id=rep_a["operator_id"],
                actions=[],
            )
            rc = await svc.submit_outcome(rep_a, req, idempotency_key=f"rc-{call3}")
            assert rc["actions"]["callback_obligation_id"]
            assert rc["actions"]["callback_resolution"] == "schedule_next"
            assert rc["actions"]["callback_event_id"]
            assert rc["meaningful_created"] is True
            rc_ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id=$1",
                rc["actions"]["callback_obligation_id"],
            )
            assert rc_ob["origin"] == "requested_callback"
            assert rc_ob["state"] == "scheduled"
            event = await conn.fetchrow(
                "SELECT * FROM events WHERE id=$1", rc["actions"]["callback_event_id"]
            )
            assert event["assigned_operator_id"] == rep_a["operator_id"]

            # DNC: suppression all channels org-wide, only linked contact flag,
            # open callbacks dismissed with audited reason, unrelated contact
            # sharing nothing is untouched. Requires confirmation.
            call4 = await _queue_call(
                conn, fx, contact_type="lead", contact_id=lead_id,
                contact_phone="6155557102", contact_name="Owner req",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
                call_context="direct", duration=30, provider_status="completed",
            )
            with pytest.raises(PostCallValidation):
                await svc.submit_outcome(
                    rep_a,
                    PostCallOutcomeSubmitRequest(
                        call_id=call4,
                        business_outcome="do_not_contact",
                    ),
                )
            from pydantic import ValidationError as PydanticValidationError

            with pytest.raises(PydanticValidationError):
                DoNotContactAction(confirmed=False, reason="Asked")
            with pytest.raises(PostCallValidation):
                await svc.submit_outcome(
                    rep_a,
                    PostCallOutcomeSubmitRequest(
                        call_id=call4,
                        business_outcome="do_not_contact",
                        actions=[DoNotContactAction(confirmed=True, reason="Asked"),
                                 CallbackResolutionAction(resolution="dismiss")],
                    ),
                )
            dnc = await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call4,
                    business_outcome="do_not_contact",
                    meaningful_confirmed=False,
                    actions=[DoNotContactAction(confirmed=True, reason="Asked to stop calling")],
                ),
            )
            assert dnc["actions"]["suppression_id"]
            assert rc["actions"]["callback_obligation_id"] in dnc["actions"]["dismissed_obligation_ids"]
            dnc_ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id=$1",
                rc["actions"]["callback_obligation_id"],
            )
            assert dnc_ob["state"] == "dismissed"
            assert dnc_ob["dismissal_reason"] == "do_not_contact"
            suppression = await conn.fetchrow(
                "SELECT * FROM communication_suppressions WHERE id=$1",
                dnc["actions"]["suppression_id"],
            )
            assert suppression["channel"] == "all"
            assert suppression["scope"] == "all"
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["do_not_contact"] == 1
            unrelated = await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", unrelated_buyer)
            assert unrelated["do_not_contact"] == 0
            assert dnc["meaningful_interaction"] is False
            # Only administrators may revoke the suppression via the existing
            # admin suppression endpoint; employee general suppression admin is
            # not granted (checked in API tests).

            # Other-org employee cannot view or submit.
            other_call = await _queue_call(
                conn, fx, contact_type="lead", contact_id=lead_id,
                contact_phone="6155557102", contact_name="Owner req",
                org=fx.org_id, call_context="direct",
            )
            with pytest.raises(PostCallNotFound):
                await svc.submit_outcome(
                    other,
                    PostCallOutcomeSubmitRequest(call_id=other_call, business_outcome="brief_contact"),
                )
        finally:
            await conn.close()

    _run(run())


def test_automatic_technical_outcomes_queue_mechanics_and_employee_precedence(monkeypatch):
    # Legacy scalar-list mechanics are explicitly the rollback path; Phase 3
    # dynamic queue behavior is covered in test_phase3_corrections_db.py.
    for flag in ("PHASE3_ALLOCATION_ENABLED", "PHASE3_WORK_QUEUES_ENABLED"):
        monkeypatch.setenv(flag, "0")
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            agent_id = await fx.add_agent(
                "tech", phone="6155557200", owner=rep_a["operator_id"], list_id=fx.list_id
            )
            # Queue no-answer calls: auto outcome + No Answer mechanics once.
            call1 = await fx.add_call(
                contact_type="agent", contact_id=agent_id,
                contact_phone="6155557200", contact_name="Agent tech",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='queue', outcome_state='required' WHERE id=$1",
                call1,
            )
            svc = PostCallService(conn)
            result = await svc.record_automatic_technical_outcome(
                (await conn.fetchrow("SELECT call_sid FROM call_logs WHERE id=$1", call1))["call_sid"],
                "no_answer", source="provider",
            )
            assert result["status"] == "recorded"
            assert result["queue_mechanics_applied"] is True
            again = await svc.record_automatic_technical_outcome(
                (await conn.fetchrow("SELECT call_sid FROM call_logs WHERE id=$1", call1))["call_sid"],
                "no_answer", source="provider",
            )
            assert again["status"] == "already_recorded"
            agent = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent_id)
            assert agent["list_id"] == "agent-no-answer-list"
            assert agent["no_answer_count"] == 1
            call_row = await conn.fetchrow("SELECT * FROM call_logs WHERE id=$1", call1)
            assert call_row["business_outcome"] == "no_answer"
            assert call_row["business_outcome_source"] == "provider"
            assert call_row["outcome_state"] == "recorded"
            assert call_row["disposition"] == "No Answer"

            # Ad-hoc call must not mutate lists/counters.
            agent2 = await fx.add_agent(
                "adhoc", phone="6155557201", owner=rep_a["operator_id"], list_id=fx.list_id
            )
            call2 = await fx.add_call(
                contact_type="agent", contact_id=agent2,
                contact_phone="6155557201", contact_name="Agent adhoc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='adhoc', outcome_state='required' WHERE id=$1",
                call2,
            )
            await svc.record_automatic_technical_outcome(
                (await conn.fetchrow("SELECT call_sid FROM call_logs WHERE id=$1", call2))["call_sid"],
                "no_answer", source="provider",
            )
            agent2_row = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent2)
            assert agent2_row["list_id"] == fx.list_id
            assert agent2_row["no_answer_count"] == 0

            # Busy/Failed must never move lists or increment counters.
            agent3 = await fx.add_agent(
                "busy", phone="6155557202", owner=rep_a["operator_id"], list_id=fx.list_id
            )
            call3 = await fx.add_call(
                contact_type="agent", contact_id=agent3,
                contact_phone="6155557202", contact_name="Agent busy",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='queue', outcome_state='required' WHERE id=$1",
                call3,
            )
            call3_sid = (await conn.fetchrow("SELECT call_sid FROM call_logs WHERE id=$1", call3))["call_sid"]
            await svc.record_automatic_technical_outcome(call3_sid, "busy", source="provider")
            agent3_row = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent3)
            assert agent3_row["list_id"] == fx.list_id
            assert agent3_row["no_answer_count"] == 0

            # Employee-confirmed outcome is never overwritten by a late event.
            call4 = await fx.add_call(
                contact_type="agent", contact_id=agent3,
                contact_phone="6155557202", contact_name="Agent busy",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required' WHERE id=$1",
                call4,
            )
            call4_sid = (await conn.fetchrow("SELECT call_sid FROM call_logs WHERE id=$1", call4))["call_sid"]
            await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call4, business_outcome="brief_contact",
                    actions=[],
                ),
            )
            late = await svc.record_automatic_technical_outcome(call4_sid, "voicemail", source="provider")
            assert late["status"] == "skipped_employee_outcome"
            row4 = await conn.fetchrow("SELECT * FROM call_logs WHERE id=$1", call4)
            assert row4["business_outcome"] == "brief_contact"
            assert row4["business_outcome_source"] == "employee"
        finally:
            await conn.close()

    _run(run())


def test_lead_post_call_workflow_assignment_appointment_no_show_and_outcome_metrics():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            lead_id = await fx.add_lead(
                "seller", phone="6155557300", owner=None
            )
            await conn.execute(
                "UPDATE leads SET assigned_representative_id=$2 WHERE id=$1",
                lead_id, rep_a["operator_id"],
            )
            call_id = await fx.add_call(
                contact_type="lead", contact_id=lead_id,
                contact_phone="6155557300", contact_name="Owner seller",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=None, org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='queue', outcome_state='required' WHERE id=$1",
                call_id,
            )
            svc = PostCallService(conn)
            appt_time = _future(6)
            res = await svc.submit_outcome(
                mgr,
                PostCallOutcomeSubmitRequest(
                    call_id=call_id,
                    business_outcome="productive_conversation",
                    note="Seller interested in a cash offer discussion.",
                    actions=[
                        AssignRepresentativeAction(operator_id=rep_b["operator_id"]),
                        ScheduleEventAction(
                            purpose="appointment",
                            event_time=appt_time,
                            assigned_operator_id=rep_b["operator_id"],
                            notes="Walk through property",
                        ),
                    ],
                ),
            )
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["assigned_representative_id"] == rep_b["operator_id"]
            # Booking another rep does not transfer lead assignment beyond the
            # explicit assignment action; appointment event booked_by is mgr.
            event_id = res["actions"]["event_ids"][0]
            event = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert event["event_purpose"] == "appointment"
            assert event["booked_by_operator_id"] == mgr["operator_id"]
            assert event["assigned_operator_id"] == rep_b["operator_id"]
            assert event["status"] == "Pending"

            # Reschedule + No Show are distinguishable for analytics.
            events_svc = EventService(conn)
            new_local = (
                datetime.now(timezone.utc) + timedelta(days=2)
            ).replace(microsecond=0)
            await events_svc.update_event(
                event_id,
                UpdateEventRequest(event_time=new_local.isoformat(timespec="seconds")),
                organization_id=fx.org_id, actor_operator_id=rep_b["operator_id"],
            )
            ev = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert ev["reschedule_count"] == 1
            assert ev["rescheduled_at"] is not None
            assert ev["booked_by_operator_id"] == mgr["operator_id"]
            await events_svc.update_event(
                event_id,
                UpdateEventRequest(status="No Show"),
                organization_id=fx.org_id, actor_operator_id=rep_b["operator_id"],
            )
            no_show = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert no_show["status"] == "No Show"
            assert no_show["no_show_at"] is not None
            assert no_show["completed_at"] is None
            assert no_show["completed_by_operator_id"] is None

            # Foundational outcome metrics: human outcomes exclude wrong number
            # from human contacts; productive counts; appointments/no-shows and
            # assignment contribution are distinguishable.
            wrong_lead = await fx.add_lead("wrong", phone="6155557301")
            wrong_call = await fx.add_call(
                contact_type="lead", contact_id=wrong_lead,
                contact_phone="6155557301", contact_name="Owner wrong",
                initiated_by=rep_b["operator_id"], operator_id=rep_b["username"],
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required' WHERE id=$1",
                wrong_call,
            )
            await svc.submit_outcome(
                rep_b,
                PostCallOutcomeSubmitRequest(
                    call_id=wrong_call, business_outcome="wrong_number", actions=[]
                ),
            )
            start, end = period_bounds("monthly")
            metrics = await OutcomeMetricsService(conn).get_outcome_metrics(
                start, end, organization_id=fx.org_id
            )
            totals = metrics["totals"]
            assert totals["human_contacts"] >= 1
            assert totals["productive_conversations"] >= 1
            assert totals["wrong_numbers"] >= 1
            assert totals["appointments_booked"] >= 1
            assert totals["appointments_assigned"] >= 1
            assert totals["appointment_no_shows"] >= 1
            by_emp = {row["operator_id"]: row for row in metrics["by_employee"]}
            assert by_emp[mgr["operator_id"]]["appointments_booked"] >= 1
            assert by_emp[rep_b["operator_id"]]["appointments_assigned"] >= 1
            assert by_emp[rep_b["operator_id"]]["appointment_no_shows"] >= 1
            assert any(row["contact_type"] == "lead" for row in metrics["by_contact_type"])
        finally:
            await conn.close()

    _run(run())


def test_correction_to_dnc_applies_suppression_flags_dismissal_audit_and_no_auto_revoke():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            buyer_id = await fx.add_buyer(
                "corrdnc", phone="6155558101", owner=rep_a["operator_id"]
            )
            call1 = await fx.add_call(
                contact_type="buyer", contact_id=buyer_id,
                contact_phone="6155558101", contact_name="Buyer corrdnc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=60, answered_at=$2 WHERE id=$1",
                call1, _now(),
            )
            svc = PostCallService(conn)
            initial = await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call1,
                    business_outcome="productive_conversation",
                    note="Initial productive conversation.",
                ),
            )
            assert initial["meaningful_created"] is True

            # Create an open scheduled callback obligation for the same buyer
            # so the DNC correction must dismiss it and reconcile its event.
            call2 = await fx.add_call(
                contact_type="buyer", contact_id=buyer_id,
                contact_phone="6155558101", contact_name="Buyer corrdnc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=45, answered_at=$2 WHERE id=$1",
                call2, _now(),
            )
            rc = await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call2,
                    business_outcome="requested_callback",
                    meaningful_confirmed=True,
                    requested_callback_scheduled_for=_future(24),
                    requested_callback_timezone="America/Chicago",
                    requested_callback_assignee_id=rep_a["operator_id"],
                    actions=[],
                ),
            )
            ob_id = rc["actions"]["callback_obligation_id"]
            event_id = rc["actions"]["callback_event_id"]
            assert ob_id and event_id

            from pydantic import ValidationError as PydanticValidationError

            # DNC correction requires explicit confirmation and rejects other actions.
            with pytest.raises(PydanticValidationError):
                PostCallOutcomeCorrectionRequest(
                    business_outcome="do_not_contact",
                    reason="Asked not to be contacted",
                )
            with pytest.raises(PydanticValidationError):
                PostCallOutcomeCorrectionRequest(
                    business_outcome="brief_contact",
                    reason="Not DNC",
                    actions=[DoNotContactAction(confirmed=True)],
                )

            key = f"dnc-corr-{uuid.uuid4().hex}"
            corrected = await svc.correct_outcome(
                rep_a,
                call_id=call1,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="do_not_contact",
                    reason="Buyer asked to stop all contact",
                    actions=[DoNotContactAction(confirmed=True, reason="Asked to stop")],
                ),
                idempotency_key=key,
            )
            assert corrected["business_outcome"] == "do_not_contact"
            assert corrected["meaningful_interaction"] is False
            suppression_id = corrected["actions"]["suppression_id"]
            assert suppression_id
            assert ob_id in corrected["actions"]["dismissed_obligation_ids"]

            sup_rows = await conn.fetch(
                "SELECT * FROM communication_suppressions "
                "WHERE source_entity_id=$1 AND source_entity_type='call_log'",
                call1,
            )
            assert len(sup_rows) == 1
            assert sup_rows[0]["id"] == suppression_id
            assert sup_rows[0]["channel"] == "all"
            assert sup_rows[0]["scope"] == "all"
            assert sup_rows[0]["revoked_at"] is None
            buyer = await conn.fetchrow("SELECT do_not_contact FROM buyers WHERE id=$1", buyer_id)
            assert buyer["do_not_contact"] == 1
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id=$1", ob_id)
            assert ob["state"] == "dismissed"
            assert ob["dismissal_reason"] == "do_not_contact"
            event = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert event["status"] == "Canceled"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_meaningful_interactions "
                "WHERE source_type='call' AND source_id=$1",
                initial["call_sid"],
            ) == 0

            audit = await conn.fetchrow(
                "SELECT * FROM call_outcome_submissions WHERE call_log_id=$1 AND idempotency_key=$2",
                call1, key,
            )
            assert audit["submission_type"] == "correction"
            assert audit["previous_outcome"] == "productive_conversation"
            assert audit["business_outcome"] == "do_not_contact"
            assert audit["correction_reason"] == "Buyer asked to stop all contact"
            result_payload = json.loads(audit["result_json"])
            assert result_payload["actions"]["suppression_id"] == suppression_id
            assert ob_id in result_payload["actions"]["dismissed_obligation_ids"]

            # Idempotent replay applies nothing twice.
            replay = await svc.correct_outcome(
                rep_a, call_id=call1,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="do_not_contact",
                    reason="Buyer asked to stop all contact",
                    actions=[DoNotContactAction(confirmed=True, reason="Asked to stop")],
                ),
                idempotency_key=key,
            )
            assert replay["idempotent_replay"] is True
            assert replay["actions"]["suppression_id"] == suppression_id
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_suppressions WHERE source_entity_id=$1",
                call1,
            ) == 1

            # A second DNC correction on another call for the same phone reuses
            # the existing suppression and does not duplicate it.
            call_dnc2 = await fx.add_call(
                contact_type="buyer", contact_id=buyer_id,
                contact_phone="6155558101", contact_name="Buyer corrdnc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=30, answered_at=$2 WHERE id=$1",
                call_dnc2, _now(),
            )
            await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call_dnc2, business_outcome="brief_contact", actions=[]
                ),
            )
            corrected2 = await svc.correct_outcome(
                rep_a, call_id=call_dnc2,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="do_not_contact",
                    reason="Confirmed DNC request",
                    actions=[DoNotContactAction(confirmed=True, reason="Confirmed")],
                ),
            )
            assert corrected2["actions"]["suppression_id"] == suppression_id
            active_sups = await conn.fetch(
                "SELECT id FROM communication_suppressions "
                "WHERE address_key=$1 AND organization_id=$2 AND revoked_at IS NULL",
                sup_rows[0]["address_key"], fx.org_id,
            )
            assert len(active_sups) == 1

            # Correcting away from DNC never automatically revokes suppression
            # or clears the entity flag, and keeps audit history.
            away = await svc.correct_outcome(
                rep_a, call_id=call1,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="brief_contact",
                    reason="Reclassified after review; suppression stays",
                ),
            )
            assert away["business_outcome"] == "brief_contact"
            sup_after = await conn.fetchrow(
                "SELECT * FROM communication_suppressions WHERE id=$1", suppression_id
            )
            assert sup_after["revoked_at"] is None
            buyer_after = await conn.fetchrow(
                "SELECT do_not_contact FROM buyers WHERE id=$1", buyer_id
            )
            assert buyer_after["do_not_contact"] == 1
            audit_rows = await conn.fetch(
                "SELECT submission_type, business_outcome, previous_outcome, correction_reason "
                "FROM call_outcome_submissions WHERE call_log_id=$1 ORDER BY created_at",
                call1,
            )
            assert len(audit_rows) == 3
            assert audit_rows[-1]["previous_outcome"] == "do_not_contact"
            assert audit_rows[-1]["business_outcome"] == "brief_contact"
        finally:
            await conn.close()

    _run(run())


def test_correction_to_requested_callback_creates_or_links_obligation_with_schedule_and_assignee():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            buyer_id = await fx.add_buyer(
                "corrrc", phone="6155558102", owner=rep_a["operator_id"]
            )
            svc = PostCallService(conn)

            call3 = await fx.add_call(
                contact_type="buyer", contact_id=buyer_id,
                contact_phone="6155558102", contact_name="Buyer corrrc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=40, answered_at=$2 WHERE id=$1",
                call3, _now(),
            )
            await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call3, business_outcome="brief_contact",
                    note="Initial brief contact", actions=[],
                ),
            )

            key = f"rc-corr-{uuid.uuid4().hex}"
            sched = _future(30)
            corr = await svc.correct_outcome(
                rep_a,
                call_id=call3,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="requested_callback",
                    reason="Buyer asked for a callback about inventory",
                    meaningful_confirmed=True,
                    requested_callback_scheduled_for=sched,
                    requested_callback_timezone="America/Chicago",
                    requested_callback_assignee_id=rep_b["operator_id"],
                ),
                idempotency_key=key,
            )
            assert corr["business_outcome"] == "requested_callback"
            assert corr["meaningful_interaction"] is True
            ob_id = corr["actions"]["callback_obligation_id"]
            event_id = corr["actions"]["callback_event_id"]
            assert ob_id and event_id
            assert corr["actions"]["callback_resolution"] == "schedule_next"

            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id=$1", ob_id)
            assert ob["origin"] == "requested_callback"
            assert ob["state"] == "scheduled"
            assert ob["contact_type"] == "buyer"
            assert ob["contact_id"] == buyer_id
            assert ob["assigned_operator_id"] == rep_b["operator_id"]
            assert ob["scheduled_event_id"] == event_id
            event = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert event["event_purpose"] == "callback"
            assert event["assigned_operator_id"] == rep_b["operator_id"]
            assert event["source_call_log_id"] == call3
            assert event["status"] == "Pending"
            src = await conn.fetch(
                "SELECT * FROM communication_obligation_sources "
                "WHERE source_type='call_log' AND source_id=$1 AND source_role='requested_callback'",
                call3,
            )
            assert len(src) == 1
            assert src[0]["obligation_id"] == ob_id

            audit = await conn.fetchrow(
                "SELECT * FROM call_outcome_submissions WHERE call_log_id=$1 AND idempotency_key=$2",
                call3, key,
            )
            assert audit["submission_type"] == "correction"
            assert audit["previous_outcome"] == "brief_contact"
            assert audit["business_outcome"] == "requested_callback"
            payload_result = json.loads(audit["result_json"])
            assert payload_result["actions"]["callback_obligation_id"] == ob_id

            # Idempotent replay: no duplicate obligation/event/source.
            replay = await svc.correct_outcome(
                rep_a, call_id=call3,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="requested_callback",
                    reason="Buyer asked for a callback about inventory",
                    meaningful_confirmed=True,
                    requested_callback_scheduled_for=sched,
                    requested_callback_timezone="America/Chicago",
                    requested_callback_assignee_id=rep_b["operator_id"],
                ),
                idempotency_key=key,
            )
            assert replay["idempotent_replay"] is True
            assert replay["actions"]["callback_obligation_id"] == ob_id
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations "
                "WHERE organization_id=$1 AND phone_key=$2",
                fx.org_id, phone_key("6155558102"),
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id=$1", call3
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligation_sources "
                "WHERE source_type='call_log' AND source_id=$1 AND source_role='requested_callback'",
                call3,
            ) == 1

            # Correcting away preserves independent callback obligation/event.
            away = await svc.correct_outcome(
                rep_a, call_id=call3,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="not_interested",
                    reason="Declined after all",
                ),
            )
            assert away["business_outcome"] == "not_interested"
            assert await conn.fetchval(
                "SELECT state FROM communication_obligations WHERE id=$1", ob_id
            ) == "scheduled"
            assert await conn.fetchval(
                "SELECT status FROM events WHERE id=$1", event_id
            ) == "Pending"

            # Correcting back to Requested Callback (no time/assignee) links the
            # existing open obligation rather than creating a duplicate.
            back = await svc.correct_outcome(
                rep_a, call_id=call3,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="requested_callback",
                    reason="Actually did request a callback",
                    meaningful_confirmed=True,
                ),
            )
            assert back["actions"]["callback_obligation_id"] == ob_id
            assert back["actions"]["callback_resolution"] == "keep_outstanding"
            assert back["actions"]["callback_event_id"] == event_id
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations "
                "WHERE organization_id=$1 AND phone_key=$2",
                fx.org_id, phone_key("6155558102"),
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id=$1", call3
            ) == 1

            # A second call for the same buyer links the same open obligation
            # (no duplicate obligations or calendar events).
            call4 = await fx.add_call(
                contact_type="buyer", contact_id=buyer_id,
                contact_phone="6155558102", contact_name="Buyer corrrc",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=20, answered_at=$2 WHERE id=$1",
                call4, _now(),
            )
            await svc.submit_outcome(
                mgr,
                PostCallOutcomeSubmitRequest(
                    call_id=call4,
                    business_outcome="brief_contact",
                    actions=[
                        CallbackResolutionAction(
                            obligation_id=ob_id, resolution="keep_outstanding"
                        )
                    ],
                ),
            )
            linked = await svc.correct_outcome(
                mgr, call_id=call4,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="requested_callback",
                    reason="Same buyer still wants callback",
                ),
            )
            assert linked["actions"]["callback_obligation_id"] == ob_id
            assert linked["actions"]["callback_obligation_state"] == "scheduled"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations "
                "WHERE organization_id=$1 AND phone_key=$2",
                fx.org_id, phone_key("6155558102"),
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id IN ($1, $2)",
                call3, call4,
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligation_sources "
                "WHERE source_type='call_log' AND source_id=$1 AND source_role='requested_callback'",
                call4,
            ) == 1

            # Unscheduled requested callback correction creates an outstanding
            # obligation with the selected assignee and no calendar event.
            buyer2 = await fx.add_buyer(
                "corrrc2", phone="6155558103", owner=rep_a["operator_id"]
            )
            call5 = await fx.add_call(
                contact_type="buyer", contact_id=buyer2,
                contact_phone="6155558103", contact_name="Buyer corrrc2",
                initiated_by=rep_a["operator_id"], operator_id=rep_a["username"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='direct', outcome_state='required', "
                "provider_status='completed', duration=20, answered_at=$2 WHERE id=$1",
                call5, _now(),
            )
            await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call5, business_outcome="brief_contact", actions=[]
                ),
            )
            unscheduled = await svc.correct_outcome(
                rep_a, call_id=call5,
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="requested_callback",
                    reason="Inbound caller wants a callback",
                    requested_callback_assignee_id=rep_b["operator_id"],
                ),
            )
            ob_uns = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id=$1",
                unscheduled["actions"]["callback_obligation_id"],
            )
            assert ob_uns["state"] == "needs_callback"
            assert ob_uns["origin"] == "requested_callback"
            assert ob_uns["assigned_operator_id"] == rep_b["operator_id"]
            assert ob_uns["scheduled_event_id"] is None
            assert unscheduled["actions"]["callback_resolution"] == "keep_outstanding"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE source_call_log_id=$1", call5
            ) == 0
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligation_sources "
                "WHERE source_type='call_log' AND source_id=$1 AND source_role='requested_callback'",
                call5,
            ) == 1
        finally:
            await conn.close()

    _run(run())


def test_unknown_caller_create_contact_and_shared_phone_scoping():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            call_id = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone="6155557400", contact_name=None,
                answered_by=rep_a["operator_id"],
                operator_id=rep_a["username"],
                from_phone="6155557400", to_phone="6155559900",
                provider_status="completed", duration=45,
                org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET call_context='inbound', outcome_state='required' WHERE id=$1",
                call_id,
            )
            svc = PostCallService(conn)
            res = await svc.submit_outcome(
                rep_a,
                PostCallOutcomeSubmitRequest(
                    call_id=call_id,
                    business_outcome="productive_conversation",
                    note="Unknown seller asking about offer.",
                    actions=[
                        CreateContactAction(
                            contact_type="lead",
                            full_name="Unknown Seller",
                            address="123 New St, Nashville, TN",
                        )
                    ],
                ),
            )
            created = res["actions"]["created_contact"]
            assert created["contact_type"] == "lead"
            call_row = await conn.fetchrow("SELECT * FROM call_logs WHERE id=$1", call_id)
            assert call_row["lead_id"] == created["contact_id"]
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", created["contact_id"])
            assert lead["owner_phone"] == "(615) 555-7400" or "6155557400" in (lead["owner_phone"] or "").replace("-", "").replace(" ", "").replace("(", "").replace(")", "")
            assert res["meaningful_interaction"] is True
        finally:
            await conn.close()

    _run(run())
