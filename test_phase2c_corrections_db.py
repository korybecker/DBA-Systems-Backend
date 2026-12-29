"""
backend/test_phase2c_corrections_db.py

Phase 2C correction-pass regression tests: universal reservations, shared phone
locking, ordinary inbound protection, failed provider initiation, scheduled
attempt occurrence rules, inbound routing scopes, activation contracts, and
cross-timezone Calendar synchronization. Uses real PostgreSQL fixtures and
mocked telephony only (no external calls/texts/emails).
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from callbacks.reservations import ReservationService
from callbacks.service import CallbackService
from calls.service import CallService as CallsHistoryService
from communications.eligibility import CommunicationSuppressed
from communications.obligations import ObligationConflict, ObligationInvalid
from dialer.service import DialerQueueService
from events.schemas import UpdateEventRequest
from events.service import EventService
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase2c_telephony_db import _cleanup, _map_number, _presence
from twilio_integration.service import (
    SCOPE_REJECT_TWIML,
    CallService as TwilioCallService,
)


def _run(coro):
    return asyncio.run(coro)


class SimulatedProviderRejection(RuntimeError):
    """Definitive structured provider rejection (HTTP 400) for retry tests."""

    status = 400


class FakeParticipants:
    def __init__(self, twilio):
        self.twilio = twilio

    def create(self, **kwargs):
        if self.twilio.fail_participant:
            raise SimulatedProviderRejection(
                "simulated definitive provider rejection before customer leg"
            )
        if self.twilio.participant_delay:
            time.sleep(self.twilio.participant_delay)
        self.twilio.participant_calls.append(kwargs)
        return SimpleNamespace(sid=f"CA-cust-{uuid.uuid4().hex[:8]}")


class FakeTwilioClient:
    def __init__(self, twilio):
        self.twilio = twilio
        self.participants = FakeParticipants(twilio)

    def conferences(self, name):
        return self


class MockProviderTwilio:
    def __init__(
        self, *, fail_participant: bool = False, configured: bool = True,
        participant_delay: float = 0.0,
    ):
        self.configured = configured
        self.fail_participant = fail_participant
        self.participant_delay = participant_delay
        self.participant_calls: list[dict] = []
        self.client = FakeTwilioClient(self)

    def is_configured(self) -> bool:
        return self.configured

    def get_active_caller_ids(self) -> list[str]:
        return []

    def get_next_caller_id(self) -> str:
        return "+15005550006"

    def delete_recording(self, sid):
        return {"sid": sid}


async def _extra_cleanup(conn, fx: Fixture) -> None:
    await conn.execute(
        "DELETE FROM active_call_sessions WHERE operator_id LIKE $1",
        f"{fx.tag}%",
    )
    # Operators use generated IDs unrelated to tag; remove sessions by the
    # fixture's operator IDs regardless.
    op_ids = list(fx.operator_ids.values())
    await conn.execute(
        "DELETE FROM active_call_sessions WHERE operator_id = ANY($1::TEXT[])",
        op_ids,
    )
    await conn.execute(
        "DELETE FROM active_call_sessions WHERE lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1",
        f"%-{fx.tag}",
    )
    await _cleanup(conn, fx)


def _future(hours: int = 3) -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=hours)).isoformat()


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "true")
    monkeypatch.setenv("CALLBACK_OVERDUE_WORKER_ENABLED", "false")


def test_manual_call_cannot_conflict_with_callback_return_and_failed_initiation_keeps_schedule():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            lead_id = await fx.add_lead("corr-cb", phone="6155558401", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558401", from_phone="6155558401",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558401"
            )
            ob_id = created["obligation_id"]
            past = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=past, timezone_name="America/Chicago"
            )
            ev_id = await conn.fetchval(
                "SELECT scheduled_event_id FROM communication_obligations WHERE id = $1", ob_id
            )

            # Callback return acquires/confirms via actual outbound provider path.
            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            # First prepare return call holds the phone (as frontend does).
            prepared = await svc.prepare_return_call(ob_id, rep_a)
            assert prepared["reservation_id"]
            # Manual direct call by another employee to the same phone is blocked
            # BEFORE any customer leg is initiated.
            twiml_blocked = await call_svc.prepare_outbound_call(
                lead_id=None, agent_id=None, to_number="+16155558401",
                operator_id=rep_b["username"], call_sid=f"CA-direct-block-{fx.tag}",
                dial_mode="adhoc",
            )
            assert twiml_blocked == SCOPE_REJECT_TWIML
            assert twilio.participant_calls == []

            # Rep A starts callback return; simulated provider failure before
            # customer-leg initiation must not record an attempt or consume the
            # scheduled commitment, and must release the unused hold.
            twilio.fail_participant = True
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number=None,
                operator_id=rep_a["username"], call_sid=f"CA-cb-fail-{fx.tag}",
                callback_obligation_id=ob_id,
            )
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob["state"] == "scheduled"
            assert ob["attempt_count"] == 0
            assert ob["last_attempt_at"] is None
            assert ob["last_attempt_scheduled_for"] is None
            ev = await conn.fetchrow("SELECT * FROM events WHERE id = $1", ev_id)
            assert ev["status"] == "Pending"
            # Provider failure released the unused reservation (confirmed_at null).
            active_confirmed = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE obligation_id = $1 AND status = 'active' AND confirmed_at IS NOT NULL",
                ob_id,
            )
            assert active_confirmed == 0
            # Keep Outstanding with no qualifying recorded attempt leaves schedule intact.
            from callbacks.schemas import KeepOutstandingRequest

            kept = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(successful_contact=False)
            )
            assert kept["obligation"]["state"] == "scheduled"
            assert kept["obligation"]["scheduled_event_id"] == ev_id

            # Successful confirmed callback return blocks a concurrent manual call.
            twilio.fail_participant = False
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number=None,
                operator_id=rep_a["username"], call_sid=f"CA-cb-ok-{fx.tag}",
                callback_obligation_id=ob_id,
            )
            assert len(twilio.participant_calls) == 1
            active_res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert active_res and active_res["confirmed_at"] is not None
            twiml_blocked2 = await call_svc.prepare_outbound_call(
                lead_id=None, agent_id=None, to_number="+16155558401",
                operator_id=rep_b["username"], call_sid=f"CA-direct-block2-{fx.tag}",
                dial_mode="adhoc",
            )
            assert twiml_blocked2 == SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_manual_call_cannot_conflict_with_campaign_and_shared_phone_records():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            lead_a = await fx.add_lead(
                "corr-camp-a", phone="6155558402", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            # Actual campaign queue allocation holds the contact.
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]
            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            blocked = await call_svc.prepare_outbound_call(
                lead_id=None, agent_id=None, to_number="+16155558402",
                operator_id=rep_b["username"], call_sid=f"CA-direct-camp-{fx.tag}",
                dial_mode="adhoc",
            )
            assert blocked == SCOPE_REJECT_TWIML
            assert twilio.participant_calls == []

            # Shared phone across two different contact records cannot be dialed
            # simultaneously even when the entity differs.
            shared_phone = "6155558403"
            lead_shared = await fx.add_lead(
                "corr-shared", phone=shared_phone, owner=rep_a["operator_id"]
            )
            await fx.add_agent("corr-shared-ag", phone=shared_phone, owner=rep_b["operator_id"])
            # Rep A direct call to lead_shared succeeds and confirms phone hold.
            await call_svc.prepare_outbound_call(
                lead_id=lead_shared, agent_id=None, to_number="+16155558403",
                operator_id=rep_a["username"], call_sid=f"CA-shared-a-{fx.tag}",
                dial_mode="adhoc",
            )
            assert len(twilio.participant_calls) == 1
            # Rep B dialing the agent record sharing the same phone is blocked.
            blocked_shared = await call_svc.prepare_outbound_call(
                lead_id=None, agent_id=None, to_number="+16155558403",
                operator_id=rep_b["username"], call_sid=f"CA-shared-b-{fx.tag}",
                dial_mode="adhoc",
            )
            assert blocked_shared == SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE phone_key = '6155558403' AND status = 'active'"
            )
            assert res and res["confirmed_at"] is not None
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_ordinary_inbound_conversation_prevents_outbound_until_call_end():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1 WHERE id = $1",
                rep_a["operator_id"],
            )
            await _map_number(conn, fx, "6155559905")
            await _presence(conn, fx, "rep-a", online=True)
            lead_id = await fx.add_lead("corr-inbound", phone="6155558404", owner=rep_a["operator_id"])
            svc = TwilioCallService(conn, twilio=MockProviderTwilio())
            call_sid = f"CA-inb-{fx.tag}"
            await svc.handle_inbound_voice("6155558404", "6155559905", call_sid)
            await svc.attribute_inbound_call(
                call_sid, rep_a["username"], fx.org_id, operator_uuid=rep_a["operator_id"]
            )
            # No callback obligation exists, yet an inbound phone hold must exist.
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 0
            hold = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE phone_key = '6155558404' AND status = 'active'"
            )
            assert hold and hold["purpose"] == "inbound" and hold["call_sid"] == call_sid
            assert hold["confirmed_at"] is not None

            # Outbound direct call by another employee is blocked while inbound live.
            twilio = MockProviderTwilio()
            out_svc = TwilioCallService(conn, twilio=twilio)
            blocked = await out_svc.prepare_outbound_call(
                lead_id=None, agent_id=None, to_number="+16155558404",
                operator_id=rep_b["username"], call_sid=f"CA-out-block-{fx.tag}",
                dial_mode="adhoc",
            )
            assert blocked == SCOPE_REJECT_TWIML
            assert twilio.participant_calls == []

            # Provider reports inbound completed -> confirmed hold released.
            await svc.handle_voice_fallback(
                "6155558404", "6155559905", call_sid, "completed", 42, stage="priority"
            )
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE phone_key = '6155558404' AND status = 'active'"
            )
            assert active == 0
            allowed = await out_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558404",
                operator_id=rep_b["username"], call_sid=f"CA-out-ok-{fx.tag}",
                dial_mode="adhoc",
            )
            assert allowed != SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_keep_outstanding_default_does_not_record_successful_contact_or_consume_without_attempt():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("corr-success", phone="6155558405", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558405", from_phone="6155558405",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            ob_id = (await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558405"
            ))["obligation_id"]
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=_future(2), timezone_name="America/Chicago"
            )
            from callbacks.schemas import KeepOutstandingRequest

            # No attempt recorded: even if deadline were in the past, current
            # time cannot be used to consume the scheduled commitment.
            await conn.execute(
                "UPDATE communication_obligations SET scheduled_for = $2 WHERE id = $1",
                ob_id, (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),
            )
            kept = await svc.keep_outstanding(
                ob_id, rep_a,
                KeepOutstandingRequest(
                    successful_contact=False,
                    note="Tried calling, browser disconnected before customer connect",
                ),
            )
            assert kept["obligation"]["state"] == "scheduled"
            assert kept["obligation"]["first_successful_contact_at"] is None
            assert kept["obligation"]["first_addressed_at"] is None

            # Early recorded attempt on a future occurrence preserves schedule.
            await conn.execute(
                "UPDATE communication_obligations SET scheduled_for = $2 WHERE id = $1",
                ob_id, _future(3),
            )
            out_id = str(uuid.uuid4())
            out_sid = f"CA-att-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, provider_status,
                    initiated_by_operator_id
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155558405','6155558405','initiated',$6)
                """,
                out_id, out_sid, _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out_id, call_sid=out_sid,
                actor_operator_id=rep_a["operator_id"], organization_id=fx.org_id,
            )
            early = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(successful_contact=False)
            )
            assert early["obligation"]["state"] == "scheduled"
            assert early["obligation"]["first_successful_contact_at"] is None

            # Rescheduling to a deadline earlier than the old attempt time resets
            # the occurrence marker; the OLD attempt must not consume the NEW
            # occurrence without a new qualifying attempt.
            new_past_deadline = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
            await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=new_past_deadline,
                timezone_name="America/Chicago", reschedule=True,
            )
            marker_after = await conn.fetchval(
                "SELECT last_attempt_scheduled_for FROM communication_obligations WHERE id = $1",
                ob_id,
            )
            assert marker_after is None
            not_consumed = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(successful_contact=False)
            )
            assert not_consumed["obligation"]["state"] == "scheduled"

            # Explicit confirmed resolution separates resolution from success flags.
            resolved = await svc.resolve(
                ob_id, rep_a, reason="Resolved manually", successful_contact=False
            )
            assert resolved["obligation"]["state"] == "resolved"
            assert resolved["obligation"]["first_successful_contact_at"] is None
            assert resolved["obligation"]["resolved_at"] is not None
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_inbound_routing_filters_known_contacts_by_scope_and_unknown_general_inbound():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            buyer_only = fx.user("agentonly")
            acquisitions = fx.user("inbound")
            await conn.execute(
                """
                UPDATE operators
                SET receives_inbound_calls = 1,
                    buyer_dialer_access = 1, agent_dialer_access = 0, prospect_dialer_access = 0
                WHERE id = $1
                """,
                buyer_only["operator_id"],
            )
            await conn.execute(
                """
                UPDATE operators
                SET receives_inbound_calls = 1,
                    prospect_dialer_access = 1, agent_dialer_access = 0, buyer_dialer_access = 0
                WHERE id = $1
                """,
                acquisitions["operator_id"],
            )
            buyer_only["receives_inbound_calls"] = True
            aquisitions_user = acquisitions
            await _map_number(conn, fx, "6155559906")
            await _presence(conn, fx, "agentonly", online=True)
            await _presence(conn, fx, "inbound", online=True)
            await fx.add_buyer("corr-scope", phone="6155558406", owner=buyer_only["operator_id"])
            await fx.add_lead("corr-scope", phone="6155558407", owner=acquisitions["operator_id"])

            svc = TwilioCallService(conn, twilio=MockProviderTwilio())
            # Buyer call -> buyer-only employee receives priority stage; acquisitions-only excluded.
            buyer_xml = await svc.handle_inbound_voice(
                "6155558406", "6155559906", f"CA-scope-b-{fx.tag}"
            )
            assert f"<Client>{buyer_only['username']}</Client>" in buyer_xml
            assert f"<Client>{acquisitions['username']}</Client>" not in buyer_xml
            # Seller call -> acquisitions/prospect employee; buyer-only excluded.
            seller_xml = await svc.handle_inbound_voice(
                "6155558407", "6155559906", f"CA-scope-l-{fx.tag}"
            )
            assert f"<Client>{acquisitions['username']}</Client>" in seller_xml
            assert f"<Client>{buyer_only['username']}</Client>" not in seller_xml
            # Unknown caller -> authorized general inbound pool includes both.
            unknown_xml = await svc.handle_inbound_voice(
                "6155559299", "6155559906", f"CA-scope-u-{fx.tag}"
            )
            assert "stage=pool" in unknown_xml
            assert f"<Client>{buyer_only['username']}</Client>" in unknown_xml
            assert f"<Client>{acquisitions['username']}</Client>" in unknown_xml
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_activation_flag_controls_legacy_access_config_and_existing_obligation_visibility(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("corr-flag", phone="6155558408", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558408", from_phone="6155558408",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            ob_id = (await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558408"
            ))["obligation_id"]

            # Disabled (rollback): existing migrated obligation remains visible/actionable.
            monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "false")
            from callbacks.service import callback_workflow_enabled, get_ring_config
            from callbacks.router import callback_workflow_config

            assert callback_workflow_enabled() is False
            listed = await svc.list_callbacks(rep_a)
            assert any(i["id"] == ob_id for i in listed["items"])
            # Legacy callback lists become dialable again for rollback.
            rep_b = fx.user("rep-b")
            await fx.add_lead("flag-campaign", phone="6155558409", list_id="prospect-callbacks-list")
            legacy_queue = await DialerQueueService(conn).acquire_next(
                current_user=rep_b, entity_type="lead",
                list_id="prospect-callbacks-list", mode="shared", exclude_ids=[lead_id],
            )
            assert legacy_queue is not None
            # Overdue notifications pause while disabled (no consumption).
            overdue = await svc.process_overdue_callbacks()
            assert overdue.get("enabled") is False
            # Backend config contract reports effective disabled state.
            cfg = await callback_workflow_config(
                request=SimpleNamespace(), current_user=rep_a
            )
            assert cfg["enabled"] is False

            # Transitional / re-enabled state reports enabled and legacy list redirects.
            monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "true")
            cfg2 = await callback_workflow_config(
                request=SimpleNamespace(), current_user=rep_a
            )
            assert cfg2["enabled"] is True
            assert await svc.list_callbacks(rep_a)
            with pytest.raises(ValueError):
                await DialerQueueService(conn).acquire_next(
                    current_user=rep_b, entity_type="lead",
                    list_id="prospect-callbacks-list", mode="shared", exclude_ids=[],
                )
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_cross_timezone_unchanged_calendar_reschedule_preserves_utc_deadline():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            central_user = fx.user("rep-a")
            eastern_user = fx.user("rep-b")
            lead_id = await fx.add_lead("corr-tz", phone="6155558410", owner=central_user["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558410", from_phone="6155558410",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            ob_id = (await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558410"
            ))["obligation_id"]
            # Central employee schedules 9:00 AM Central (15:00Z during CST).
            original_deadline = "2026-12-15T15:00:00+00:00"
            detail = await svc.schedule_callback(
                ob_id, central_user,
                scheduled_for=original_deadline, timezone_name="America/Chicago",
            )
            event_id = detail["obligation"]["scheduled_event_id"]
            ev = await conn.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
            assert ev["event_time"] == "2026-12-15T09:00:00"

            # Eastern employee opens Calendar/reschedule form and submits the
            # unchanged displayed event_time (09:00) with their own timezone
            # (America/New_York). Must not shift the UTC deadline.
            events = EventService(conn)
            await events.update_event(
                event_id,
                UpdateEventRequest(
                    event_time="2026-12-15T09:00:00",
                    timezone="America/New_York",
                ),
                organization_id=fx.org_id,
                actor_operator_id=eastern_user["operator_id"],
            )
            ob = await conn.fetchrow(
                "SELECT scheduled_for FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob["scheduled_for"] == original_deadline

            # A real change by the Eastern employee converts their local time
            # to UTC correctly (9:30 AM EST = 14:30Z).
            await events.update_event(
                event_id,
                UpdateEventRequest(
                    event_time="2026-12-15T09:30:00",
                    timezone="America/New_York",
                ),
                organization_id=fx.org_id,
                actor_operator_id=eastern_user["operator_id"],
            )
            ob_changed = await conn.fetchrow(
                "SELECT scheduled_for FROM communication_obligations WHERE id = $1", ob_id
            )
            assert ob_changed["scheduled_for"] == "2026-12-15T14:30:00+00:00"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_unknown_assigned_callback_preferred_when_context_unambiguous_and_not_ambig_shared():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            inbound = fx.user("inbound")
            mgr = fx.user("mgr")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = ANY($1::TEXT[])",
                [rep_a["operator_id"], rep_b["operator_id"], inbound["operator_id"]],
            )
            for uname in ("rep-a", "rep-b", "inbound"):
                await _presence(conn, fx, uname, online=True)
            await _map_number(conn, fx, "6155559907")
            unknown_phone = "6155558408"
            call_in = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                contact_phone=unknown_phone, from_phone=unknown_phone,
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            created = await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number=unknown_phone
            )
            ob_id = created["obligation_id"]
            # Manager assigns explicitly to rep A.
            await svc.assign(ob_id, mgr, rep_a["operator_id"])
            twilio_svc = TwilioCallService(conn, twilio=MockProviderTwilio())
            xml = await twilio_svc.handle_inbound_voice(
                unknown_phone, "6155559907", f"CA-unknown-pref-{fx.tag}"
            )
            assert "stage=priority" in xml
            assert f"<Client>{rep_a['username']}</Client>" in xml
            assert f"<Client>{rep_b['username']}</Client>" not in xml
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_management_stale_release_blocked_while_confirmed_live_and_audited_when_stale():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            mgr = fx.user("mgr")
            reservations = ReservationService(conn)
            res = await reservations.acquire_outbound(
                organization_id=fx.org_id, operator_id=rep_a["operator_id"],
                phone="+16155558409", purpose="direct",
            )
            await reservations.confirm_started(
                call_sid=f"CA-live-{fx.tag}", reservation_id=res["id"]
            )
            # Confirmed unexpired reservation cannot be force-released even by management.
            with pytest.raises(ObligationConflict):
                await reservations.management_release(
                    res["id"], actor_operator_id=mgr["operator_id"],
                    actor_role="manager", team_ids=[rep_a["operator_id"]], notes="stale?",
                )
            # Even after expiry, an active call session/occupancy protects a live call.
            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $2 WHERE id = $1",
                res["id"], past,
            )
            await conn.execute(
                "INSERT INTO operator_call_occupancy (operator_id, organization_id, call_sid, direction, occupied_at, expires_at) "
                "VALUES ($1,$2,$3,'inbound',$4,$5)",
                rep_a["operator_id"], fx.org_id, f"CA-live-{fx.tag}",
                _now(), _future(1),
            )
            with pytest.raises(ObligationConflict):
                await reservations.management_release(
                    res["id"], actor_operator_id=mgr["operator_id"],
                    actor_role="manager", team_ids=[rep_a["operator_id"]], notes="stale?",
                )
            await conn.execute(
                "DELETE FROM operator_call_occupancy WHERE call_sid = $1",
                f"CA-live-{fx.tag}",
            )
            released = await reservations.management_release(
                res["id"], actor_operator_id=mgr["operator_id"],
                actor_role="manager", team_ids=[rep_a["operator_id"]],
                notes="Call ended; stale hold verified",
            )
            assert released["status"] == "released"
            assert released["released_by_operator_id"] == mgr["operator_id"]
            assert released["release_reason"] == "management_stale_release"
            assert released["release_notes"] == "Call ended; stale hold verified"
            # Phone is now available to another authorized call attempt.
            res2 = await reservations.acquire_outbound(
                organization_id=fx.org_id, operator_id=rep_a["operator_id"],
                phone="+16155558409", purpose="direct",
            )
            assert res2["id"] != res["id"]
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_inbound_answer_supersedes_unused_campaign_reservation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            lead_id = await fx.add_lead(
                "inb-camp", phone="6155558501", owner=rep_b["operator_id"],
                list_id=fx.list_id,
            )
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = $1",
                rep_a["operator_id"],
            )
            await _map_number(conn, fx, "6155559908")
            await _presence(conn, fx, "rep-a", online=True)
            # rep B reserves via campaign queue but does not initiate a call.
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_b, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_b["operator_id"],
            )
            assert campaign and campaign["reservation"]
            orig_res_id = campaign["reservation"]["id"]

            # rep A answers an inbound call from the same contact.
            inbound_sid = f"CA-inb-supersede-{fx.tag}"
            svc = TwilioCallService(conn, twilio=MockProviderTwilio())
            xml = await svc.handle_inbound_voice("6155558501", "6155559908", inbound_sid)
            assert f"<Client>{rep_a['username']}</Client>" in xml
            await svc.attribute_inbound_call(
                inbound_sid, rep_a["username"], fx.org_id,
                operator_uuid=rep_a["operator_id"],
            )
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE phone_key = '6155558501' AND status = 'active'"
            )
            assert res["id"] == orig_res_id  # same row superseded
            assert res["purpose"] == "inbound"
            assert res["operator_id"] == rep_a["operator_id"]
            assert res["call_sid"] == inbound_sid
            assert res["confirmed_at"] is not None
            assert res["initiation_call_sid"] is None

            # rep B's previously reserved outbound call cannot initiate.
            twilio = MockProviderTwilio()
            out_svc = TwilioCallService(conn, twilio=twilio)
            blocked = await out_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558501",
                operator_id=rep_b["username"], call_sid=f"CA-out-after-inb-{fx.tag}",
                dial_mode="queue",
            )
            assert blocked == SCOPE_REJECT_TWIML
            assert twilio.participant_calls == []
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_same_operator_outbound_initiation_consumes_reservation_once():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "conc-out", phone="6155558502", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]
            res_id = campaign["reservation"]["id"]
            twilio = MockProviderTwilio(participant_delay=0.35)
            svc = TwilioCallService(conn, twilio=twilio)
            sid1 = f"CA-overlap-1-{fx.tag}"
            sid2 = f"CA-overlap-2-{fx.tag}"
            conn2 = await _connect()
            try:
                svc2 = TwilioCallService(conn2, twilio=twilio)
                results = await asyncio.gather(
                    svc.prepare_outbound_call(
                        lead_id=lead_id, agent_id=None, to_number="+16155558502",
                        operator_id=rep_a["username"], call_sid=sid1, dial_mode="queue",
                    ),
                    svc2.prepare_outbound_call(
                        lead_id=lead_id, agent_id=None, to_number="+16155558502",
                        operator_id=rep_a["username"], call_sid=sid2, dial_mode="queue",
                    ),
                )
            finally:
                await conn2.close()
            blocked = [r for r in results if r == SCOPE_REJECT_TWIML]
            allowed = [r for r in results if r != SCOPE_REJECT_TWIML]
            assert len(blocked) == 1 and len(allowed) == 1, results
            assert len(twilio.participant_calls) == 1
            winning_sid = sid1 if results[0] != SCOPE_REJECT_TWIML else sid2
            res = await conn.fetchrow("SELECT * FROM contact_reservations WHERE id = $1", res_id)
            assert res["confirmed_at"] is not None
            assert res["call_sid"] == winning_sid
            assert res["initiation_call_sid"] == winning_sid
            # Duplicate request for the same winning call SID is idempotent: no
            # second customer leg is initiated.
            duplicate = await svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558502",
                operator_id=rep_a["username"], call_sid=winning_sid, dial_mode="queue",
            )
            assert duplicate != SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_voicemail_and_negative_call_evidence_rejected_for_successful_contact():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("vm-evidence", phone="6155558503", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558503", from_phone="6155558503",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            ob_id = (await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558503"
            ))["obligation_id"]
            vm_call_id = str(uuid.uuid4())
            vm_sid = f"CA-vm-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, from_phone_key,
                    to_phone_key, provider_status, disposition, duration,
                    initiated_by_operator_id, answered_at
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155558503','6155558503',NULL,
                          '6155558503','completed','No Answer (VM Drop)',30,$6,NULL)
                """,
                vm_call_id, vm_sid, _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            from callbacks.schemas import KeepOutstandingRequest

            # Keep Outstanding rejects VM drop despite completed provider status.
            with pytest.raises(ObligationInvalid):
                await svc.keep_outstanding(
                    ob_id, rep_a,
                    KeepOutstandingRequest(call_sid=vm_sid, successful_contact=True),
                )
            # Resolve with the VM-drop call as source rejects successful contact.
            with pytest.raises(ObligationInvalid):
                await svc.resolve(
                    ob_id, rep_a, channel="call", source_type="call_log",
                    source_id=vm_sid, successful_contact=True, reason="spoke",
                )
            # Schedule Next rejects the VM-drop supporting call.
            with pytest.raises(ObligationInvalid):
                await svc.schedule_callback(
                    ob_id, rep_a, scheduled_for=_future(2),
                    timezone_name="America/Chicago", successful_contact=True,
                    successful_contact_call_sid=vm_sid,
                )
            ob = await conn.fetchrow(
                "SELECT state, first_successful_contact_at FROM communication_obligations WHERE id = $1",
                ob_id,
            )
            assert ob["state"] == "needs_callback"
            assert ob["first_successful_contact_at"] is None

            # Additional negative technical/disposition cases are rejected.
            negatives = [
                ("No Answer", "completed", None, 0),
                (None, "no_answer", None, 0),
                ("busy", "completed", None, 10),
                (None, "failed", None, 0),
                (None, "completed", "forwarded_unconfirmed", 20),
            ]
            for disp, status, handling, dur in negatives:
                await conn.execute(
                    """
                    UPDATE call_logs
                    SET disposition = $2, provider_status = $3,
                        inbound_handling = $4, duration = $5,
                        answered_at = NULL, answered_by_operator_id = NULL
                    WHERE id = $1
                    """,
                    vm_call_id, disp, status, handling, dur,
                )
                with pytest.raises(ObligationInvalid):
                    await svc.keep_outstanding(
                        ob_id, rep_a,
                        KeepOutstandingRequest(call_sid=vm_sid, successful_contact=True),
                    )

            # Explicit confirmation on a legitimate answered call succeeds.
            await conn.execute(
                """
                UPDATE call_logs
                SET disposition = 'Answered', provider_status = 'completed',
                    inbound_handling = NULL, duration = 45,
                    answered_at = $2
                WHERE id = $1
                """,
                vm_call_id, _now(),
            )
            kept = await svc.keep_outstanding(
                ob_id, rep_a,
                KeepOutstandingRequest(call_sid=vm_sid, successful_contact=True),
            )
            assert kept["obligation"]["first_successful_contact_at"] is not None
            assert kept["obligation"]["state"] == "needs_callback"

            # Wrong phone/contact context is rejected even with answered status.
            other_lead = await fx.add_lead("vm-other", phone="6155558599", owner=rep_a["operator_id"])
            await conn.execute(
                "UPDATE call_logs SET lead_id = $2, contact_phone = '6155558599', contact_phone_key = '6155558599', to_phone_key = '6155558599' WHERE id = $1",
                vm_call_id, other_lead,
            )
            with pytest.raises(ObligationInvalid):
                await svc.resolve(
                    ob_id, rep_a, channel="call", source_type="call_log",
                    source_id=vm_sid, successful_contact=True, reason="spoke",
                )
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_calendar_reschedule_invalidates_attempt_marker_across_away_and_back():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead("cal-marker", phone="6155558504", owner=rep_a["operator_id"])
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_id,
                contact_phone="6155558504", from_phone="6155558504",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            svc = CallbackService(conn)
            ob_id = (await svc.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558504"
            ))["obligation_id"]
            d1_iso = (datetime.now(timezone.utc) - timedelta(minutes=10)).replace(microsecond=0).isoformat()
            detail = await svc.schedule_callback(
                ob_id, rep_a, scheduled_for=d1_iso, timezone_name="America/Chicago"
            )
            event_id = detail["obligation"]["scheduled_event_id"]
            ev = await conn.fetchrow("SELECT event_time FROM events WHERE id = $1", event_id)
            original_event_time = ev["event_time"]
            original_scheduled_for = (await conn.fetchrow(
                "SELECT scheduled_for FROM communication_obligations WHERE id = $1", ob_id
            ))["scheduled_for"]

            # Record a qualifying attempt for occurrence D1.
            out_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, created_at, organization_id,
                    lead_id, contact_phone, contact_phone_key, provider_status,
                    initiated_by_operator_id
                ) VALUES ($1,$2,'outbound',$3,$4,$5,'6155558504','6155558504','initiated',$6)
                """,
                out_id, f"CA-cal-{fx.tag}", _now(), fx.org_id, lead_id, rep_a["operator_id"],
            )
            await svc.record_callback_attempt(
                obligation_id=ob_id, call_log_id=out_id,
                call_sid=f"CA-cal-{fx.tag}", actor_operator_id=rep_a["operator_id"],
                organization_id=fx.org_id,
            )
            marker = await conn.fetchval(
                "SELECT last_attempt_scheduled_for FROM communication_obligations WHERE id = $1", ob_id
            )
            assert marker == original_scheduled_for

            # Calendar reschedule away invalidates marker.
            from zoneinfo import ZoneInfo
            future_local = (datetime.now(timezone.utc) + timedelta(hours=3)).astimezone(
                ZoneInfo("America/Chicago")
            ).replace(tzinfo=None).isoformat(timespec="seconds")
            events = EventService(conn)
            await events.update_event(
                event_id, UpdateEventRequest(event_time=future_local, timezone="America/Chicago"),
                organization_id=fx.org_id, actor_operator_id=rep_a["operator_id"],
            )
            ob = await conn.fetchrow(
                "SELECT scheduled_for, last_attempt_scheduled_for FROM communication_obligations WHERE id = $1",
                ob_id,
            )
            assert ob["scheduled_for"] != original_scheduled_for
            assert ob["last_attempt_scheduled_for"] is None

            # Calendar reschedule back to the original deadline must not resurrect old attempt.
            await events.update_event(
                event_id, UpdateEventRequest(event_time=original_event_time, timezone="America/Chicago"),
                organization_id=fx.org_id, actor_operator_id=rep_a["operator_id"],
            )
            ob_back = await conn.fetchrow(
                "SELECT scheduled_for, last_attempt_scheduled_for FROM communication_obligations WHERE id = $1",
                ob_id,
            )
            assert ob_back["scheduled_for"] == original_scheduled_for
            assert ob_back["last_attempt_scheduled_for"] is None
            from callbacks.schemas import KeepOutstandingRequest

            kept = await svc.keep_outstanding(
                ob_id, rep_a, KeepOutstandingRequest(successful_contact=False)
            )
            assert kept["obligation"]["state"] == "scheduled"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
