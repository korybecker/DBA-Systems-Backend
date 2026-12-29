"""
backend/test_phase2c_callbacks_db.py

Phase 2C PostgreSQL-backed callback workflow tests: consolidation,
authorization, scheduling/event synchronization, classification, association,
overdue processing, legacy review, and concurrency protections.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from callbacks.service import CallbackService
from events.schemas import UpdateEventRequest
from events.service import EventService, EventValidationError
from test_phase2_communication_db import Fixture, _connect, _now


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _enable_phase2c_flag(monkeypatch):
    monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "true")


def _future(hours: int = 2) -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=hours)).isoformat()


async def _user(conn, fixture: Fixture, username: str) -> dict:
    return fixture.user(username)


def test_callback_consolidation_claim_schedule_resolve_and_timeline():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            inbound = fx.user("inbound")
            lead_id = await fx.add_lead("cb-a", phone="6155559001", owner=rep_a["operator_id"])
            call1 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559001", disposition="missed", provider_status="missed",
                from_phone="6155559001", to_phone="6155559900", org=fx.org_id,
            )
            call2 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559001", disposition="missed", provider_status="missed",
                from_phone="6155559001", to_phone="6155559900", org=fx.org_id,
            )
            svc = CallbackService(conn)
            first = await svc.handle_missed_inbound_call(
                call_log_id=call1, organization_id=fx.org_id,
                from_number="6155559001", occurred_at=_now(),
            )
            assert first["created"] is True and not first["skipped"]
            ob_id = first["obligation_id"]
            # Duplicate provider event / second call merges into one obligation.
            dup = await svc.handle_missed_inbound_call(
                call_log_id=call1, organization_id=fx.org_id,
                from_number="6155559001", occurred_at=_now(),
            )
            second = await svc.handle_missed_inbound_call(
                call_log_id=call2, organization_id=fx.org_id,
                from_number="6155559001", occurred_at=_now(),
            )
            assert dup["created"] is False and second["created"] is False
            assert second["source_inserted"] is True
            row = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id
            )
            assert row["source_count"] == 2
            assert row["assigned_operator_id"] == rep_a["operator_id"]
            assert row["context_key"] == f"lead:{lead_id}"

            listed = await svc.list_callbacks(rep_a)
            assert listed["total"] == 1
            item = listed["items"][0]
            assert item["id"] == ob_id and item["source_count"] == 2
            assert item["permissions"]["can_call"] is True
            summary = await svc.get_summary(rep_a)
            assert summary["badge"] == 1 and summary["personal"] == 1

            # Queue visibility respects domain/org; agent-only cannot see seller.
            agent_only = fx.user("agentonly")
            assert (await svc.list_callbacks(agent_only))["total"] == 0
            other = fx.user("other")
            assert (await svc.list_callbacks(other))["total"] == 0

            # Claim conflict: already assigned to rep A, rep B cannot steal.
            from communications.obligations import ObligationConflict, ObligationForbidden

            with pytest.raises(ObligationConflict):
                await svc.claim(ob_id, rep_b)
            # Employee cannot delegate another employee's work.
            with pytest.raises(ObligationForbidden):
                await svc.assign(ob_id, rep_b, rep_b["operator_id"])

            # Manager can cover/act within scope without changing assignee.
            prepared = await svc.prepare_return_call(ob_id, mgr)
            assert prepared["obligation"]["assigned_operator_id"] == rep_a["operator_id"]
            await svc.release_reservation_for_operator(ob_id, operator_id=mgr["operator_id"])

            # Schedule with aware UTC + timezone creates one linked event.
            deadline = _future(3)
            detail = await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=deadline,
                timezone_name="America/Chicago", notes="Call after 5pm",
            )
            assert detail["obligation"]["state"] == "scheduled"
            assert detail["obligation"]["is_overdue"] is False
            event_id = detail["obligation"]["scheduled_event_id"]
            assert event_id
            event = await conn.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
            assert event["status"] == "Pending"
            assert event["assigned_operator_id"] == rep_a["operator_id"]
            # Wall-clock local time in Chicago, not UTC.
            expected_local = datetime.fromisoformat(deadline).astimezone(
                __import__("zoneinfo").ZoneInfo("America/Chicago")
            ).replace(tzinfo=None).isoformat(timespec="seconds")
            assert event["event_time"] == expected_local

            # Calendar reschedule + timezone updates obligation deadline.
            svc_events = EventService(conn)
            new_deadline = datetime.now(timezone.utc) + timedelta(hours=5)
            new_local = new_deadline.astimezone(
                __import__("zoneinfo").ZoneInfo("America/New_York")
            ).replace(tzinfo=None).isoformat(timespec="seconds")
            await svc_events.update_event(
                event_id,
                UpdateEventRequest(event_time=new_local, timezone="America/New_York"),
                organization_id=fx.org_id, actor_operator_id=rep_a["operator_id"],
            )
            ob_after_resched = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob_after_resched["scheduled_for"] == new_deadline.replace(microsecond=0).isoformat()
            assert ob_after_resched["overdue_notified_at"] is None

            # Reassignment from Calendar syncs obligation assignment.
            await svc_events.update_event(
                event_id,
                UpdateEventRequest(assigned_operator_id=rep_b["operator_id"]),
                organization_id=fx.org_id, actor_operator_id=mgr["operator_id"],
            )
            ob_after_assign = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob_after_assign["assigned_operator_id"] == rep_b["operator_id"]
            # Rep A (former assignee) may still see via relationship owner, but cannot resolve.
            assert (await svc.get_obligation_detail(ob_id, rep_a))["obligation"]["id"] == ob_id
            with pytest.raises(ObligationForbidden):
                await svc.resolve(ob_id, rep_a, reason="not mine", successful_contact=True)

            # Assign back from Calendar, then resolve successfully; event completes.
            await svc_events.update_event(
                event_id,
                UpdateEventRequest(assigned_operator_id=rep_a["operator_id"]),
                organization_id=fx.org_id, actor_operator_id=mgr["operator_id"],
            )
            resolved = await svc.resolve(
                ob_id, rep_a, reason="Spoke with seller", channel="call",
                successful_contact=True, note="Resolved by phone",
            )
            assert resolved["obligation"]["state"] == "resolved"
            assert resolved["obligation"]["first_successful_contact_at"]
            ev_done = await conn.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
            assert ev_done["status"] == "Completed"
            assert ev_done["completed_by_operator_id"] == rep_a["operator_id"]

            timeline = await svc.get_timeline(ob_id, rep_a)
            event_types = [e["event_type"] for e in timeline["events"]]
            assert "created" in event_types and "scheduled" in event_types
            assert "rescheduled" in event_types and "resolved" in event_types
            roles = {s["source_role"] for s in timeline["sources"]}
            assert "missed_call" in roles

            # Reopen preserves prior event history and returns to Needs Callback.
            reopened = await svc.reopen(ob_id, rep_a, reason="Called back again")
            assert reopened["obligation"]["state"] == "needs_callback"
            assert reopened["obligation"]["scheduled_event_id"] is None
            ev_after_reopen = await conn.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
            assert ev_after_reopen["status"] == "Completed"

            # A repeat missed call after reopen creates no second open obligation.
            call3 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559001", disposition="missed", provider_status="missed",
                from_phone="6155559001", to_phone="6155559900", org=fx.org_id,
            )
            third = await svc.handle_missed_inbound_call(
                call_log_id=call3, organization_id=fx.org_id,
                from_number="6155559001", occurred_at=_now(),
            )
            assert third["obligation_id"] == ob_id and third["created"] is False
            assert (await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE phone_key = '6155559001' AND state IN ('needs_callback','scheduled')"
            )) == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_reopen_merges_into_newer_open_obligation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("merge-a", phone="6155559002", owner=rep_a["operator_id"])
            call1 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559002", disposition="missed", provider_status="missed",
                from_phone="6155559002", org=fx.org_id,
            )
            svc = CallbackService(conn)
            first = await svc.handle_missed_inbound_call(
                call_log_id=call1, organization_id=fx.org_id, from_number="6155559002"
            )
            old_id = first["obligation_id"]
            await svc.resolve(old_id, rep_a, reason="done", successful_contact=True)
            call2 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559002", disposition="missed", provider_status="missed",
                from_phone="6155559002", org=fx.org_id,
            )
            new = await svc.handle_missed_inbound_call(
                call_log_id=call2, organization_id=fx.org_id, from_number="6155559002"
            )
            new_id = new["obligation_id"]
            assert new_id != old_id
            merged = await svc.reopen(old_id, rep_a, reason="old callback reopened")
            assert merged["obligation"]["id"] == new_id
            assert merged["obligation"]["source_count"] == 2
            old_row = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", old_id)
            assert old_row["state"] == "resolved"
            assert old_row["merged_into_obligation_id"] == new_id
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE phone_key = '6155559002' AND state IN ('needs_callback','scheduled')"
            ) == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_classification_association_forward_review_and_restrictions():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            admin = fx.user("admin")
            lead_id = await fx.add_lead("assoc-a", phone="6155559003", owner=rep_a["operator_id"])
            agent_id = await fx.add_agent("assoc-b", phone="6155559004", owner=rep_b["operator_id"])
            # Unknown number call, not auto-prospected.
            unknown_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone="6155559005", from_phone="6155559005",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=unknown_call, organization_id=fx.org_id,
                from_number="6155559005",
            )
            ob_id = created["obligation_id"]
            assert created["created"] is True
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", ob_id)
            assert ob["contact_type"] is None and ob["assigned_operator_id"] is None
            # Inbound-only sees unknown; agent-only doesn't.
            inbound = fx.user("inbound")
            assert (await svc.list_callbacks(inbound))["total"] == 1
            # Unassigned unknown can be claimed by inbound-eligible employee, but
            # not by seller-only rep A (no inbound eligibility for unknown).
            prepared = await svc.prepare_return_call(ob_id, inbound)
            assert prepared["obligation"]["assigned_operator_id"] == inbound["operator_id"]
            await svc.release_reservation_for_operator(ob_id, operator_id=inbound["operator_id"])

            from callbacks.schemas import AssociateContactRequest, ClassifyPhoneRequest

            assoc = await svc.associate_contact(
                ob_id, inbound,
                AssociateContactRequest(
                    contact_type="lead", contact_id=lead_id,
                    persist_phone_association=True,
                ),
            )
            assert assoc["obligation"]["context_key"] == f"lead:{lead_id}"
            # Claimed by inbound employee stays assigned to them after association.
            assert assoc["obligation"]["assigned_operator_id"] == inbound["operator_id"]
            call_row = await conn.fetchrow("SELECT * FROM call_logs WHERE id = $1", unknown_call)
            assert call_row["lead_id"] == lead_id
            assoc_row = await conn.fetchrow(
                "SELECT * FROM contact_phone_associations WHERE organization_id = $1 AND phone_key = '6155559005' AND deleted_at IS NULL",
                fx.org_id,
            )
            assert assoc_row is not None

            # Wrong number classification is association-specific: dismisses
            # linked obligations, removes manual association, but does not
            # globally suppress the number (another contact remains matchable).
            wrong = await svc.classify_phone(
                ob_id, admin,
                ClassifyPhoneRequest(
                    classification="wrong_number", confirm=True,
                    notes="Belongs to someone else", dismiss_current=True,
                ),
            )
            assert wrong["obligation"]["state"] == "dismissed"
            assert wrong["obligation"]["dismissal_reason"] == "wrong_number"
            assoc_after = await conn.fetchrow(
                "SELECT * FROM contact_phone_associations WHERE id = $1", assoc_row["id"]
            )
            assert assoc_after["deleted_at"] is not None

            # Spam classification suppresses future actionable callback creation.
            spam_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone="6155559006", from_phone="6155559006",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            spam_created = await svc.handle_missed_inbound_call(
                call_log_id=spam_call, organization_id=fx.org_id, from_number="6155559006"
            )
            spam_id = spam_created["obligation_id"]
            await svc.classify_phone(
                spam_id, mgr,
                ClassifyPhoneRequest(classification="spam", confirm=True, notes="Robocall"),
            )
            # Existing open obligation dismissed and future calls skipped.
            spam_ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", spam_id)
            assert spam_ob["state"] == "dismissed" and spam_ob["dismissal_reason"] == "spam"
            spam_call2 = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone="6155559006", from_phone="6155559006",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            skipped = await svc.handle_missed_inbound_call(
                call_log_id=spam_call2, organization_id=fx.org_id, from_number="6155559006"
            )
            assert skipped["skipped"] is True
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE phone_key = '6155559006' AND state IN ('needs_callback','scheduled')"
            ) == 0
            # Spam classification also blocks outbound eligibility.
            from communications.eligibility import CommunicationEligibilityService, PURPOSE_PROMOTIONAL, REASON_PHONE_CLASSIFIED
            decision = await CommunicationEligibilityService(conn).evaluate(
                channel="call", purpose=PURPOSE_PROMOTIONAL,
                organization_id=fx.org_id, phone="6155559006",
            )
            assert not decision.eligible and decision.reason == REASON_PHONE_CLASSIFIED

            # Forwarded-unconfirmed call review: not attributed/resolved; can create work.
            fwd_call = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559003", from_phone="6155559003",
                disposition=None, provider_status="completed", duration=12, org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET inbound_handling = 'forwarded_unconfirmed' WHERE id = $1",
                fwd_call,
            )
            reviewed = await svc.review_forwarded_call(
                fwd_call, admin, action="create_callback", notes="Carrier VM likely",
            )
            assert reviewed["status"] == "callback_created"
            assert reviewed["obligation_id"]
            assert reviewed["obligation"]["state"] == "needs_callback"
            # Confirming handling later does not resolve existing obligations.
            fwd_call2 = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559003", from_phone="6155559003",
                disposition=None, provider_status="completed", duration=7, org=fx.org_id,
            )
            await conn.execute(
                "UPDATE call_logs SET inbound_handling = 'forwarded_unconfirmed' WHERE id = $1",
                fwd_call2,
            )
            confirmed = await svc.review_forwarded_call(fwd_call2, admin, action="confirm_handling")
            assert confirmed["status"] == "confirmed"
            call_after = await conn.fetchrow("SELECT * FROM call_logs WHERE id = $1", fwd_call2)
            assert call_after["inbound_handling"] == "forwarded_confirmed"
            assert call_after["forward_reviewed_by_operator_id"] == admin["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_overdue_processor_dedupes_for_concurrent_workers_and_reschedules():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            admin = fx.user("admin")
            lead_id = await fx.add_lead("overdue-a", phone="6155559007", owner=rep_a["operator_id"])
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559007", from_phone="6155559007",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559007"
            )
            ob_id = created["obligation_id"]
            deadline = (datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=deadline, timezone_name="America/Chicago"
            )
            # Two concurrent processors must not duplicate notifications.
            os.environ["CALLBACK_WORKFLOW_ENABLED"] = "true"
            conn2 = await _connect()
            try:
                results = await asyncio.gather(
                    svc.process_overdue_callbacks(),
                    CallbackService(conn2).process_overdue_callbacks(),
                )
            finally:
                await conn2.close()
            total_notified = sum(r["notified"] for r in results)
            # Notification delivery is deduped at the DB level; a racing worker
            # may also attempt the same occurrence but cannot insert a duplicate.
            assert total_notified >= 1, results
            notif_count = await conn.fetchval(
                "SELECT COUNT(*) FROM notifications WHERE entity_type = 'callback_obligation' AND entity_id = $1 AND event_type = 'callback.overdue'",
                ob_id,
            )
            assert notif_count == 1
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", ob_id)
            assert ob["overdue_notified_at"] is not None
            # Running again produces no second notification.
            again = await svc.process_overdue_callbacks()
            assert again["notified"] == 0

            # Reschedule into the past creates a new occurrence and notification.
            later_deadline = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=later_deadline,
                timezone_name="America/Chicago", reschedule=True,
            )
            after_resched = await conn.fetchrow(
                "SELECT overdue_notified_at FROM communication_obligations WHERE id = $1", ob_id
            )
            assert after_resched["overdue_notified_at"] is None
            res = await svc.process_overdue_callbacks()
            assert res["notified"] == 1
            notif_count2 = await conn.fetchval(
                "SELECT COUNT(*) FROM notifications WHERE entity_type = 'callback_obligation' AND entity_id = $1 AND event_type = 'callback.overdue'",
                ob_id,
            )
            assert notif_count2 == 2
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_deactivation_releases_callbacks_and_preserves_schedule():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            mgr = fx.user("mgr")
            lead_id = await fx.add_lead("deact-a", phone="6155559008", owner=rep_a["operator_id"])
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559008", from_phone="6155559008",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559008"
            )
            ob_id = created["obligation_id"]
            detail = await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=_future(2), timezone_name="America/Chicago"
            )
            event_id = detail["obligation"]["scheduled_event_id"]
            res = await svc.release_callbacks_for_deactivated_operator(
                operator_id=rep_a["operator_id"], organization_id=fx.org_id,
                actor_id=mgr["operator_id"], actor_username=mgr["username"],
            )
            assert ob_id in res["obligation_ids"]
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", ob_id)
            assert ob["state"] == "scheduled"
            assert ob["assigned_operator_id"] is None
            assert ob["scheduled_event_id"] == event_id
            ev = await conn.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
            assert ev["status"] == "Pending"
            assert ev["assigned_operator_id"] is None
            notif = await conn.fetchval(
                "SELECT COUNT(*) FROM notifications WHERE entity_id = $1 AND event_type = 'callback.reassignment_required'",
                ob_id,
            )
            assert notif >= 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_legacy_review_convert_and_dismiss():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.user("admin")
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("legacy-a", phone="6155559009", owner=rep_a["operator_id"])
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559009", from_phone="6155559009",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            review_id = f"rev-{uuid.uuid4().hex[:8]}"
            await conn.execute(
                """
                INSERT INTO communication_legacy_review (
                    id, organization_id, legacy_list_id, entity_type, entity_id,
                    contact_name, contact_phone, latest_missed_at,
                    reason, status, evidence, created_at, updated_at
                ) VALUES ($1,$2,'prospect-callbacks-list','lead',$3,'Legacy Lead','6155559009',$4,'legacy_list_ambiguous','pending','seed',$5,$5)
                """,
                review_id, fx.org_id, lead_id, _now(), _now(),
            )
            svc = CallbackService(conn)
            listed = await svc.list_legacy_review(admin)
            assert any(r["id"] == review_id for r in listed["items"])
            res = await svc.resolve_legacy_review(review_id, admin, action="convert")
            assert res["status"] == "converted" and res["obligation_id"]
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", res["obligation_id"]
            )
            assert ob["contact_id"] == lead_id
            roles = await conn.fetch(
                "SELECT source_role, source_id FROM communication_obligation_sources WHERE obligation_id = $1",
                res["obligation_id"],
            )
            assert any(r["source_id"] == call_id and r["source_role"] == "missed_call" for r in roles)
            entry = await conn.fetchrow(
                "SELECT * FROM communication_legacy_review WHERE id = $1", review_id
            )
            assert entry["status"] == "converted"

            # Dismissing another entry removes only the legacy list pointer.
            await conn.execute("UPDATE leads SET list_id = 'prospect-callbacks-list' WHERE id = $1", lead_id)
            review2 = f"rev-{uuid.uuid4().hex[:8]}"
            await conn.execute(
                """
                INSERT INTO communication_legacy_review (
                    id, organization_id, legacy_list_id, entity_type, entity_id,
                    contact_name, contact_phone, latest_missed_at, reason, status,
                    evidence, created_at, updated_at
                ) VALUES ($1,$2,'prospect-callbacks-list','lead',$3,'Legacy Lead','6155559009',$4,'legacy_list_without_missed_call','pending','seed',$5,$5)
                """,
                review2, fx.org_id, lead_id, _now(), _now(),
            )
            dismissed = await svc.resolve_legacy_review(review2, admin, action="dismiss")
            assert dismissed["status"] == "dismissed"
            lead_after = await conn.fetchrow("SELECT list_id FROM leads WHERE id = $1", lead_id)
            assert lead_after["list_id"] is None
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_return_call_reservation_attempt_dedupe_and_campaign_hold():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            lead_id = await fx.add_lead(
                "hold-a", phone="6155559011", owner=rep_a["operator_id"], list_id=fx.list_id
            )
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559011", from_phone="6155559011",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559011"
            )
            ob_id = created["obligation_id"]
            from communications.obligations import ObligationConflict

            prepared = await svc.prepare_return_call(ob_id, rep_a)
            assert prepared["reservation_id"]
            # Another authorized employee is blocked by the active phone lock.
            with pytest.raises(ObligationConflict):
                await svc.prepare_return_call(ob_id, mgr)
            # Campaign queue excludes the contact while callback work is open.
            from dialer.service import DialerQueueService

            result = await DialerQueueService(conn).acquire_next(
                current_user=rep_b, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert result is None
            # Legacy callback lists are no longer dialable.
            with pytest.raises(ValueError):
                await DialerQueueService(conn).acquire_next(
                    current_user=rep_b, entity_type="lead",
                    list_id="prospect-callbacks-list", mode="shared",
                    exclude_ids=[lead_id],
                )

            # Initiated provider call records one attempt; duplicate provider
            # events for the same call do not increment again.
            out_call_id = str(uuid.uuid4())
            out_sid = f"CA-out-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, provider_status,
                    initiated_by_operator_id, to_phone_key
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155559011','6155559011','initiated',$6,'6155559011')
                """,
                out_call_id, out_sid, _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            first = await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out_call_id, call_sid=out_sid,
                actor_operator_id=rep_a["operator_id"], organization_id=fx.org_id,
            )
            second = await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out_call_id, call_sid=out_sid,
                actor_operator_id=rep_a["operator_id"], organization_id=fx.org_id,
            )
            assert first["recorded"] is True and second["duplicate"] is True
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob["attempt_count"] == 1
            assert ob["last_attempt_by_operator_id"] == rep_a["operator_id"]
            assert ob["first_addressed_by_operator_id"] == rep_a["operator_id"]
            await svc.release_reservation_for_operator(
                ob_id, operator_id=rep_a["operator_id"], call_sid=out_sid
            )
            # Unused/frontend release requests must NOT release a confirmed call.
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert active == 1
            confirmed = await conn.fetchval(
                "SELECT confirmed_at FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert confirmed is not None
            # Only the provider call-end path releases the confirmed reservation.
            await svc.release_active_call_reservation(out_sid, reason="call_completed")
            active_end = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert active_end == 0

            # Successful resolution may reference the recorded attempt call.
            resolved = await svc.resolve(
                ob_id, rep_a, channel="call", source_type="call_log",
                source_id=out_sid, successful_contact=False, reason="Spoke, done",
            )
            assert resolved["obligation"]["state"] == "resolved"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligation_sources WHERE obligation_id = $1 AND source_role = 'resolution'",
                ob_id,
            ) == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_attempt_schedule_rules_and_keep_outstanding():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("sched-att", phone="6155559012", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559012", from_phone="6155559012",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155559012"
            )
            ob_id = created["obligation_id"]
            past = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=past, timezone_name="America/Chicago"
            )
            ev_id = await conn.fetchval(
                "SELECT scheduled_event_id FROM communication_obligations WHERE id = $1", ob_id
            )
            # Record an attempt at/after the scheduled deadline, then mark it
            # unsuccessful/outstanding: obligation returns to Needs Callback and
            # the linked commitment is recorded as attempted/completed.
            out_call_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, provider_status,
                    initiated_by_operator_id
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155559012','6155559012','initiated',$6)
                """,
                out_call_id, f"CA-s-{fx.tag}", _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out_call_id,
                call_sid=f"CA-s-{fx.tag}", actor_operator_id=rep_a["operator_id"],
                organization_id=fx.org_id,
            )
            from callbacks.schemas import KeepOutstandingRequest

            kept = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(call_sid=f"CA-s-{fx.tag}", successful_contact=True)
            )
            assert kept["obligation"]["state"] == "needs_callback"
            assert kept["obligation"]["scheduled_event_id"] is None
            assert kept["obligation"]["first_successful_contact_at"] is not None
            ev = await conn.fetchrow("SELECT * FROM events WHERE id = $1", ev_id)
            assert ev["status"] == "Completed"
            assert "confirmed human contact" in (ev["outcome_notes"] or "").lower()

            # An early unsuccessful attempt preserves a future schedule.
            future = (datetime.now(timezone.utc) + timedelta(hours=3)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=future, timezone_name="America/Chicago"
            )
            ev2 = await conn.fetchval(
                "SELECT scheduled_event_id FROM communication_obligations WHERE id = $1", ob_id
            )
            out2 = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, provider_status,
                    initiated_by_operator_id
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155559012','6155559012','initiated',$6)
                """,
                out2, f"CA-s2-{fx.tag}", _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out2, call_sid=f"CA-s2-{fx.tag}",
                actor_operator_id=rep_a["operator_id"], organization_id=fx.org_id,
            )
            kept_early = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(call_sid=f"CA-s2-{fx.tag}")
            )
            assert kept_early["obligation"]["state"] == "scheduled"
            assert kept_early["obligation"]["scheduled_event_id"] == ev2
            ev2_row = await conn.fetchrow("SELECT * FROM events WHERE id = $1", ev2)
            assert ev2_row["status"] == "Pending"
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_event_soft_delete_and_permanent_delete_guard_and_shared_ambiguity():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            admin = fx.user("admin")
            lead_id = await fx.add_lead("del-evt", phone="6155559013", owner=rep_a["operator_id"])
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559013", from_phone="6155559013",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559013"
            )
            ob_id = created["obligation_id"]
            detail = await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=_future(2), timezone_name="America/Chicago"
            )
            event_id = detail["obligation"]["scheduled_event_id"]
            events = EventService(conn)
            # Permanent deletion of an actively linked scheduled event is blocked.
            from communications.obligations import ObligationConflict

            with pytest.raises(ObligationConflict):
                await events.permanent_delete_event(event_id, organization_id=fx.org_id)
            # Trashing the linked event returns callback to Needs Callback.
            assert await events.soft_delete_event(
                event_id, organization_id=fx.org_id,
                actor_operator_id=admin["operator_id"], actor_username=admin["username"],
            )
            ob = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", ob_id)
            assert ob["state"] == "needs_callback"
            assert ob["scheduled_event_id"] is None
            # Restoring the trashed event does not auto-reschedule the callback.
            await events.restore_event(event_id, organization_id=fx.org_id)
            ob2 = await conn.fetchrow("SELECT * FROM communication_obligations WHERE id = $1", ob_id)
            assert ob2["state"] == "needs_callback"
            assert ob2["scheduled_event_id"] is None

            # Shared phone matching multiple contacts is genuinely ambiguous;
            # no identity is inferred solely because callbacks exist.
            shared_phone = "6155559014"
            await fx.add_agent("shared-ag", phone=shared_phone)
            await fx.add_lead("shared-ld", phone=shared_phone, owner=rep_a["operator_id"])
            amb_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone=shared_phone, from_phone=shared_phone,
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            ambiguous = await svc.handle_missed_inbound_call(
                call_log_id=amb_call, organization_id=fx.org_id, from_number=shared_phone
            )
            amb_ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ambiguous["obligation_id"]
            )
            assert amb_ob["contact_type"] is None and amb_ob["contact_id"] is None
            assert amb_ob["context_key"] == ""
            assert amb_ob["assigned_operator_id"] is None
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_legacy_reconciliation_dry_run_apply_and_addressed_cleanup():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            admin = fx.user("admin")
            # 1) reliable missed evidence
            lead1 = await fx.add_lead(
                "rec-1", phone="6155559021", owner=rep_a["operator_id"],
                list_id="prospect-callbacks-list",
            )
            missed_call = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead1,
                contact_phone="6155559021", from_phone="6155559021",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            # 2) addressed entry (missed then later answered)
            lead2 = await fx.add_lead(
                "rec-2", phone="6155559022", owner=rep_a["operator_id"],
                list_id="prospect-callbacks-list",
            )
            await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead2,
                contact_phone="6155559022", from_phone="6155559022",
                disposition="missed", provider_status="missed",
                created_at="2026-01-01T10:00:00+00:00", org=fx.org_id,
            )
            await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead2,
                contact_phone="6155559022", from_phone="6155559022",
                disposition="answered", provider_status="completed", duration=60,
                created_at="2026-01-01T10:04:00+00:00", org=fx.org_id,
            )
            # 3) ambiguous entry with no missed evidence
            lead3 = await fx.add_lead(
                "rec-3", phone="6155559023", owner=rep_a["operator_id"],
                list_id="prospect-callbacks-list",
            )
            svc = CallbackService(conn)
            dry = await svc.reconcile_legacy_callbacks(apply=False)
            assert dry["converted"] == 1
            assert dry["addressed_cleaned"] == 1
            assert dry["review_created"] == 1
            # Dry-run made no changes.
            assert (await conn.fetchrow("SELECT list_id FROM leads WHERE id = $1", lead1))["list_id"] == "prospect-callbacks-list"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1", fx.org_id
            ) == 0

            applied = await svc.reconcile_legacy_callbacks(apply=True)
            assert applied["converted"] == 1
            assert applied["addressed_cleaned"] == 1
            assert applied["review_created"] == 1
            # pointers cleared, campaign/membership/contact preserved
            assert (await conn.fetchrow("SELECT list_id FROM leads WHERE id = $1", lead1))["list_id"] is None
            assert (await conn.fetchrow("SELECT list_id FROM leads WHERE id = $1", lead2))["list_id"] is None
            assert (await conn.fetchrow("SELECT list_id FROM leads WHERE id = $1", lead3))["list_id"] == "prospect-callbacks-list"
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE organization_id = $1 AND phone_key = '6155559021'",
                fx.org_id,
            )
            assert ob and ob["contact_id"] == lead1
            assert ob["origin"] == "legacy_callback_list"
            assert ob["source_count"] == 1
            source = await conn.fetchrow(
                "SELECT * FROM communication_obligation_sources WHERE obligation_id = $1",
                ob["id"],
            )
            assert source["source_id"] == missed_call
            review = await conn.fetchrow(
                "SELECT * FROM communication_legacy_review WHERE entity_id = $1 AND reason = 'legacy_list_without_missed_call'",
                lead3,
            )
            assert review and review["status"] == "pending"
            added_review = await conn.fetchrow(
                "SELECT * FROM communication_legacy_review WHERE entity_id = $1 AND reason = 'legacy_already_addressed'",
                lead2,
            )
            assert added_review and added_review["status"] == "dismissed"
            # Re-running is idempotent: only the still-pending ambiguous entry remains.
            second = await svc.reconcile_legacy_callbacks(apply=True)
            assert second["converted"] == 0 and second["addressed_cleaned"] == 0
            assert second["candidates"] == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_concurrent_claims_and_return_reservations_only_one_winner():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            inbound = fx.user("inbound")
            rep_b = fx.user("rep-b")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1 WHERE id = ANY($1::TEXT[])",
                [rep_a["operator_id"], rep_b["operator_id"]],
            )
            rep_a["receives_inbound_calls"] = True
            rep_b["receives_inbound_calls"] = True
            call_id = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone="6155559030", from_phone="6155559030",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            created = await CallbackService(conn).handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559030"
            )
            ob_id = created["obligation_id"]
            conn2 = await _connect()
            conn3 = await _connect()
            try:
                results = await asyncio.gather(
                    CallbackService(conn).claim(ob_id, rep_a),
                    CallbackService(conn2).claim(ob_id, rep_b),
                    return_exceptions=True,
                )
            finally:
                await conn2.close()
                await conn3.close()
            successes = [r for r in results if isinstance(r, dict)]
            from communications.obligations import ObligationConflict

            conflicts = [r for r in results if isinstance(r, ObligationConflict)]
            assert len(successes) == 1 and len(conflicts) == 1, results
            ob = await conn.fetchrow(
                "SELECT assigned_operator_id FROM communication_obligations WHERE id = $1", ob_id
            )
            winner = ob["assigned_operator_id"]
            assert winner in (rep_a["operator_id"], rep_b["operator_id"])

            # Concurrent return attempts acquire at most one active reservation.
            c1, c2 = await _connect(), await _connect()
            try:
                winner_user = rep_a if winner == rep_a["operator_id"] else rep_b
                mgr = fx.user("mgr")
                ret = await asyncio.gather(
                    CallbackService(c1).prepare_return_call(ob_id, winner_user),
                    CallbackService(c2).prepare_return_call(ob_id, mgr),
                    return_exceptions=True,
                )
            finally:
                await c1.close()
                await c2.close()
            ret_ok = [r for r in ret if isinstance(r, dict)]
            ret_conflict = [r for r in ret if isinstance(r, ObligationConflict)]
            assert len(ret_ok) == 1 and len(ret_conflict) == 1
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert active == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_timezone_dst_and_midnight_conversion_helpers():
    from callbacks.service import (
        local_wall_clock_from_utc,
        utc_from_local_wall_clock,
    )

    # US DST spring-forward 2026-03-08: 06:30Z = 01:30 EST; 07:30Z = 03:30 EDT.
    assert local_wall_clock_from_utc(
        datetime(2026, 3, 8, 6, 30, tzinfo=timezone.utc), "America/New_York"
    ) == "2026-03-08T01:30:00"
    assert local_wall_clock_from_utc(
        datetime(2026, 3, 8, 7, 30, tzinfo=timezone.utc), "America/New_York"
    ) == "2026-03-08T03:30:00"
    assert utc_from_local_wall_clock(
        "2026-03-08T03:30:00", "America/New_York"
    ) == datetime(2026, 3, 8, 7, 30, tzinfo=timezone.utc)
    # Late evening local time crossing UTC date boundary.
    assert utc_from_local_wall_clock(
        "2026-07-04T23:30:00", "America/Los_Angeles"
    ) == datetime(2026, 7, 5, 6, 30, tzinfo=timezone.utc)
    assert local_wall_clock_from_utc(
        datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc), "America/Los_Angeles"
    ) == "2025-12-31T18:00:00"

def test_dnc_restricted_missed_call_is_created_but_not_actionable_or_badged():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("dnc-a", phone="6155559041", owner=rep_a["operator_id"])
            await conn.execute("UPDATE leads SET do_not_contact = 1 WHERE id = $1", lead_id)
            call_id = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155559041", from_phone="6155559041",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_id, organization_id=fx.org_id, from_number="6155559041"
            )
            assert created["created"] is True and created["restricted"] is True
            ob_id = created["obligation_id"]
            # Historical call and obligation preserved; DNC not revoked.
            lead = await conn.fetchrow("SELECT do_not_contact FROM leads WHERE id = $1", lead_id)
            assert lead["do_not_contact"] == 1
            assert (await svc.list_callbacks(rep_a))["total"] == 0
            restricted_list = await svc.list_callbacks(rep_a, state="active", restricted="true")
            assert restricted_list["total"] == 1
            item = restricted_list["items"][0]
            assert item["id"] == ob_id and item["is_restricted"] is True
            assert any("do_not_contact" in r for r in item["restriction_reasons"])
            assert item["permissions"]["can_call"] is False
            summary = await svc.get_summary(rep_a)
            assert summary["badge"] == 0 and summary["restricted"] == 1
            from communications.obligations import ObligationConflict

            with pytest.raises(ObligationConflict):
                await svc.prepare_return_call(ob_id, rep_a)
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
