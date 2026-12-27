"""
backend/test_phase2c_duplicate_dialing_db.py

Phase 2C third correction-pass regression tests: ordinary reservation release
paths must respect the in-flight initiation marker, and a previously processed
agent CallSid must never initiate a second customer leg even after reservation
release and conference completion. PostgreSQL-backed; telephony is mocked and
assertions count actual provider participant-creation calls.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from callbacks.reservations import ReservationService
from callbacks.service import CallbackService
from dialer.service import DialerQueueService
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase2c_corrections_db import (
    FakeParticipants,
    MockProviderTwilio,
    _extra_cleanup,
    _future,
)
from twilio_integration.service import (
    SCOPE_REJECT_TWIML,
    CallService as TwilioCallService,
)


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "true")
    monkeypatch.setenv("CALLBACK_OVERDUE_WORKER_ENABLED", "false")


async def _wait_for_initiation(conn, call_sid: str, timeout: float = 2.0) -> dict:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        row = await conn.fetchrow(
            "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
            call_sid,
        )
        if row:
            return dict(row)
        await asyncio.sleep(0.02)
    raise AssertionError(f"Reservation initiation marker not observed for {call_sid}")


def test_release_by_reservation_id_during_initiation_is_refused():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            lead_id = await fx.add_lead(
                "dup-rel-id", phone="6155558610", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]
            res_id = campaign["reservation"]["id"]

            twilio = MockProviderTwilio(participant_delay=0.35)
            call_svc = TwilioCallService(conn, twilio=twilio)
            task_conn = await _connect()
            sid1 = f"CA-rel-id-init-{fx.tag}"
            sid2 = f"CA-rel-id-second-{fx.tag}"
            first = asyncio.create_task(TwilioCallService(task_conn, twilio=twilio).prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558610",
                operator_id=rep_a["username"], call_sid=sid1, dial_mode="queue",
            ))
            probe_conn = await _connect()
            try:
                res = await _wait_for_initiation(probe_conn, sid1)
                assert res["id"] == res_id
                assert res["call_sid"] is None and res["confirmed_at"] is None

                queue = DialerQueueService(conn)
                assert await queue.release_reservation(
                    res_id, operator_id=rep_a["operator_id"], reason="skip",
                ) is False
                # Admin path must also refuse to free an in-flight initiation.
                assert await queue.release_reservation(
                    res_id, operator_id=rep_b["operator_id"], is_admin=True,
                    reason="skip",
                ) is False
                still = await conn.fetchrow(
                    "SELECT * FROM contact_reservations WHERE id = $1", res_id,
                )
                assert still["status"] == "active"
                assert still["initiation_call_sid"] == sid1

                # A competing outbound request cannot create a second customer leg.
                blocked = await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number="+16155558610",
                    operator_id=rep_a["username"], call_sid=sid2, dial_mode="queue",
                )
                assert blocked == SCOPE_REJECT_TWIML
                result1 = await first
                assert result1 != SCOPE_REJECT_TWIML
                assert len(twilio.participant_calls) == 1
            finally:
                if not first.done():
                    first.cancel()
                    try:
                        await first
                    except BaseException:
                        pass
                await task_conn.close()
                await probe_conn.close()
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_release_by_entity_during_initiation_is_refused():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            lead_id = await fx.add_lead(
                "dup-rel-entity", phone="6155558611", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]
            res_id = campaign["reservation"]["id"]

            twilio = MockProviderTwilio(participant_delay=0.35)
            call_svc = TwilioCallService(conn, twilio=twilio)
            task_conn = await _connect()
            sid1 = f"CA-rel-entity-init-{fx.tag}"
            sid2 = f"CA-rel-entity-second-{fx.tag}"
            first = asyncio.create_task(TwilioCallService(task_conn, twilio=twilio).prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558611",
                operator_id=rep_a["username"], call_sid=sid1, dial_mode="queue",
            ))
            probe_conn = await _connect()
            try:
                res = await _wait_for_initiation(probe_conn, sid1)
                assert res["id"] == res_id

                queue = DialerQueueService(conn)
                assert await queue.release_active_for_entity(
                    "lead", lead_id, operator_id=rep_a["operator_id"], reason="skip",
                ) is False
                assert await queue.release_active_for_entity(
                    "lead", lead_id, operator_id=rep_b["operator_id"], is_admin=True,
                    reason="skip",
                ) is False
                still = await conn.fetchrow(
                    "SELECT * FROM contact_reservations WHERE id = $1", res_id,
                )
                assert still["status"] == "active"
                assert still["initiation_call_sid"] == sid1

                blocked = await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number="+16155558611",
                    operator_id=rep_a["username"], call_sid=sid2, dial_mode="queue",
                )
                assert blocked == SCOPE_REJECT_TWIML
                result1 = await first
                assert result1 != SCOPE_REJECT_TWIML
                assert len(twilio.participant_calls) == 1
            finally:
                if not first.done():
                    first.cancel()
                    try:
                        await first
                    except BaseException:
                        pass
                await task_conn.close()
                await probe_conn.close()
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_duplicate_same_sid_after_conference_completion_never_redials():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "dup-after-end", phone="6155558612", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]

            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-dupe-after-end-{fx.tag}"
            first = await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558612",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert first != SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
            session = await conn.fetchrow(
                "SELECT id FROM active_call_sessions WHERE agent_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert session
            await call_svc.handle_conference_event(
                session["id"], "conference-end", sid, f"CF-{fx.tag}",
            )
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE phone_key = '6155558612' AND status = 'active'"
            )
            assert active == 0
            dispatch = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert dispatch["outbound_dispatch_state"] == "initiated"

            # Exact replay after completion must not dial a second customer leg.
            duplicate = await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558612",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert duplicate != SCOPE_REJECT_TWIML
            assert "<Conference" not in duplicate
            assert len(twilio.participant_calls) == 1
            # The guard must not strand a fresh active reservation from the replay.
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE phone_key = '6155558612' AND status = 'active'"
            )
            assert active == 0

            # Concurrent replays are equally idempotent.
            conn2 = await _connect()
            try:
                svc2 = TwilioCallService(conn2, twilio=twilio)
                results = await asyncio.gather(
                    call_svc.prepare_outbound_call(
                        lead_id=lead_id, agent_id=None, to_number="+16155558612",
                        operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                    ),
                    svc2.prepare_outbound_call(
                        lead_id=lead_id, agent_id=None, to_number="+16155558612",
                        operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                    ),
                )
            finally:
                await conn2.close()
            assert len(twilio.participant_calls) == 1
            assert all(r != SCOPE_REJECT_TWIML for r in results)
            active = await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE phone_key = '6155558612' AND status = 'active'"
            )
            assert active == 0
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_new_sid_after_conference_completion_can_dial_normally():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "new-sid-after-end", phone="6155558613", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid1 = f"CA-new-sid-1-{fx.tag}"
            sid2 = f"CA-new-sid-2-{fx.tag}"
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558613",
                operator_id=rep_a["username"], call_sid=sid1, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            session = await conn.fetchrow(
                "SELECT id FROM active_call_sessions WHERE agent_call_sid = $1 AND status = 'active'",
                sid1,
            )
            await call_svc.handle_conference_event(
                session["id"], "conference-end", sid1, f"CF-{fx.tag}",
            )
            # A genuinely new provider call SID is a legitimate subsequent call.
            second = await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558613",
                operator_id=rep_a["username"], call_sid=sid2, dial_mode="queue",
            )
            assert second != SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 2
            states = await conn.fetch(
                "SELECT call_sid, outbound_dispatch_state FROM call_logs "
                "WHERE call_sid = ANY($1::TEXT[]) ORDER BY call_sid",
                [sid1, sid2],
            )
            assert {r["call_sid"]: r["outbound_dispatch_state"] for r in states} == {
                sid1: "initiated",
                sid2: "initiated",
            }
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_retry_same_sid_after_verified_provider_failure():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "retry-after-fail", phone="6155558614", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio(fail_participant=True)
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-retry-same-sid-{fx.tag}"
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558614",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert twilio.participant_calls == []
            failed_state = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert failed_state["outbound_dispatch_state"] == "failed"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE phone_key = '6155558614' AND status = 'active'"
            ) == 0

            twilio.fail_participant = False
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558614",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            ok_state = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert ok_state["outbound_dispatch_state"] == "initiated"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


class _SimulatedAbandon(BaseException):
    pass


class _AbandoningParticipants:
    def create(self, **kwargs):
        raise _SimulatedAbandon()


def test_retry_same_sid_after_abandoned_initiation_is_recovered_by_expiry():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "retry-after-abandon", phone="6155558615", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            twilio.client.participants = _AbandoningParticipants()
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-retry-abandoned-{fx.tag}"
            with pytest.raises(_SimulatedAbandon):
                await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number="+16155558615",
                    operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                )
            abandoned_claim = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert abandoned_claim["outbound_dispatch_state"] == "initiating"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            # Stale verification: close the stranded session and expire the
            # abandoned initiation (the normal stale-recovery path).
            await conn.execute(
                "UPDATE active_call_sessions SET status = 'ended', ended_at = $2 "
                "WHERE agent_call_sid = $1 AND status = 'active'",
                sid, _now(),
            )
            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $2 WHERE id = $1",
                res["id"], past,
            )
            await ReservationService(conn).release_expired(conn, fx.org_id)
            expired_row = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1", res["id"],
            )
            assert expired_row["status"] == "released"
            failed_claim = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert failed_claim["outbound_dispatch_state"] == "failed"

            # Legitimate retry with the same SID now succeeds exactly once.
            twilio.client.participants = FakeParticipants(twilio)
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558615",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            ok_claim = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert ok_claim["outbound_dispatch_state"] == "initiated"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_normal_campaign_dialing_and_callback_return_each_initiate_once():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_campaign = await fx.add_lead(
                "normal-camp", phone="6155558616", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            campaign = await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            assert campaign and campaign["reservation"]
            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid_campaign = f"CA-campaign-{fx.tag}"
            await call_svc.prepare_outbound_call(
                lead_id=lead_campaign, agent_id=None, to_number="+16155558616",
                operator_id=rep_a["username"], call_sid=sid_campaign, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            session = await conn.fetchrow(
                "SELECT id FROM active_call_sessions WHERE agent_call_sid = $1 AND status = 'active'",
                sid_campaign,
            )
            await call_svc.handle_conference_event(
                session["id"], "conference-end", sid_campaign, f"CF-{fx.tag}",
            )

            lead_cb = await fx.add_lead(
                "normal-cb", phone="6155558617", owner=rep_a["operator_id"],
            )
            call_in = await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_cb,
                contact_phone="6155558617", from_phone="6155558617",
                disposition="missed", provider_status="missed", org=fx.org_id,
            )
            cb = CallbackService(conn)
            ob_id = (await cb.handle_missed_inbound_call(
                call_log_id=call_in, organization_id=fx.org_id, from_number="6155558617"
            ))["obligation_id"]
            await cb.schedule_callback(
                ob_id, rep_a, scheduled_for=_future(2), timezone_name="America/Chicago"
            )
            prepared = await cb.prepare_return_call(ob_id, rep_a)
            assert prepared["reservation_id"]
            sid_cb = f"CA-callback-{fx.tag}"
            await call_svc.prepare_outbound_call(
                lead_id=lead_cb, agent_id=None, to_number=None,
                operator_id=rep_a["username"], call_sid=sid_cb,
                callback_obligation_id=ob_id,
            )
            assert len(twilio.participant_calls) == 2
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob_id,
            )
            assert ob["attempt_count"] == 1
            active_res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE obligation_id = $1 AND status = 'active'",
                ob_id,
            )
            assert active_res and active_res["confirmed_at"] is not None
            assert active_res["call_sid"] == sid_cb
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
