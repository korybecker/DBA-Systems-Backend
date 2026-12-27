"""
backend/test_phase2c_duplicate_dialing_db.py

Phase 2C correction-pass regression tests: ordinary reservation release paths
must respect the in-flight initiation marker; a previously processed agent
CallSid must never initiate a second customer leg even after reservation
release, conference completion, ambiguous provider responses, or interrupted
dispatches; provider evidence absence is inconclusive; and an active provider
leg retains phone/entity reservation protection. PostgreSQL-backed; telephony
is mocked and assertions count actual provider participant-creation calls.
"""

from __future__ import annotations

import asyncio
import json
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
    _classify_provider_dispatch_exception,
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


class _SimulatedCrash(BaseException):
    pass


def _provider_participant_rows(
    calls: list[dict], *, status: str = "in-progress"
) -> list[dict]:
    return [
        {
            "call_sid": f"CA-provider-cust-{i}",
            "to": call.get("to"),
            "status": status,
        }
        for i, call in enumerate(calls)
    ]


class _TimeoutAfterAcceptParticipants:
    """Provider accepts the participant, then the SDK raises a timeout."""

    def __init__(
        self, twilio, *, expose_list: bool = False, participant_status: str = "in-progress"
    ):
        self.twilio = twilio
        self.expose_list = expose_list
        self.participant_status = participant_status

    def create(self, **kwargs):
        self.twilio.participant_calls.append(kwargs)
        raise TimeoutError("simulated SDK timeout after provider accepted participant")

    def list(self):
        if not self.expose_list:
            raise AttributeError("participants.list unavailable")
        return _provider_participant_rows(
            self.twilio.participant_calls, status=self.participant_status
        )


class _CrashAfterAcceptParticipants:
    """Provider accepts the participant, then the app crashes before persisting."""

    def __init__(
        self, twilio, *, expose_list: bool = False, participant_status: str = "in-progress"
    ):
        self.twilio = twilio
        self.expose_list = expose_list
        self.participant_status = participant_status

    def create(self, **kwargs):
        self.twilio.participant_calls.append(kwargs)
        raise _SimulatedCrash()

    def list(self):
        if not self.expose_list:
            raise AttributeError("participants.list unavailable")
        return _provider_participant_rows(
            self.twilio.participant_calls, status=self.participant_status
        )


class _NoMatchEvidenceAfterAcceptParticipants:
    """Provider accepts the participant, then times out; list lacks a match."""

    def __init__(self, twilio, agent_call_sid: str, mode: str):
        self.twilio = twilio
        self.agent_call_sid = agent_call_sid
        self.mode = mode

    def create(self, **kwargs):
        self.twilio.participant_calls.append(kwargs)
        raise TimeoutError("simulated SDK timeout after provider accepted participant")

    def list(self):
        if self.mode == "empty":
            return []
        if self.mode == "agent_only":
            return [{
                "call_sid": self.agent_call_sid,
                "to": None,
                "status": "in-progress",
            }]
        return [{
            "call_sid": "CA-someone-else",
            "to": "+15550000000",
            "status": "in-progress",
        }]


class _ParseErrorAfterAcceptParticipants:
    """Provider accepts the participant, then response parsing/decoding fails."""

    def __init__(self, twilio, kind: str):
        self.twilio = twilio
        self.kind = kind

    def create(self, **kwargs):
        self.twilio.participant_calls.append(kwargs)
        if self.kind == "json":
            raise json.JSONDecodeError("Expecting value", "<html>gateway</html>", 0)
        raise RuntimeError("provider returned 422 invalid rejected response body")


def test_classifier_only_fails_on_structured_provider_rejection():
    class _Rejected(Exception):
        status = 400

    class _AmbiguousStatus(Exception):
        status = 504

    class _ResponseRejected(Exception):
        response = type("Resp", (), {"status_code": 422})()

    for exc in (
        ValueError("could not decode body"),
        TypeError("unexpected type"),
        KeyError("missing field"),
        json.JSONDecodeError("Expecting value", "", 0),
        RuntimeError("provider returned 422 invalid rejected bad request"),
        TimeoutError("timed out"),
        ConnectionError("connection reset"),
        _AmbiguousStatus("gateway timeout"),
    ):
        outcome, _reason = _classify_provider_dispatch_exception(exc)
        assert outcome == "uncertain", type(exc).__name__
    outcome, reason = _classify_provider_dispatch_exception(_Rejected("bad request"))
    assert outcome == "failed" and "http_400" in reason
    outcome, reason = _classify_provider_dispatch_exception(_ResponseRejected())
    assert outcome == "failed" and "http_422" in reason


def test_timeout_after_provider_acceptance_reconciles_by_provider_evidence():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "timeout-evidence", phone="6155558615", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            twilio.client.participants = _TimeoutAfterAcceptParticipants(
                twilio, expose_list=True
            )
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-timeout-evidence-{fx.tag}"

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558615",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            state = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_reconciliation_source "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            assert state["outbound_dispatch_state"] == "initiated"
            assert state["outbound_dispatch_reconciliation_source"] == "provider_participants"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is not None

            # Retrying the same CallSid never creates a second customer leg.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558615",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1

            # Provider call-end webhook releases the reservation (no strand).
            session = await conn.fetchrow(
                "SELECT id FROM active_call_sessions WHERE agent_call_sid = $1 AND status = 'active'",
                sid,
            )
            await call_svc.handle_conference_event(
                session["id"], "conference-end", sid, f"CF-{fx.tag}",
            )
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            ) == 0
            # Same SID stays blocked; a genuinely new SID can dial normally.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558615",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            twilio.client.participants = FakeParticipants(twilio)
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558615",
                operator_id=rep_a["username"], call_sid=f"CA-timeout-next-{fx.tag}",
                dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 2
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_inconclusive_timeout_keeps_reservation_protected_until_audited_release():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            mgr = fx.user("mgr")
            lead_id = await fx.add_lead(
                "timeout-inconclusive", phone="6155558616",
                owner=rep_a["operator_id"], list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            twilio.client.participants = _TimeoutAfterAcceptParticipants(
                twilio, expose_list=False
            )
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-timeout-inconclusive-{fx.tag}"

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558616",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            state = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert state["outbound_dispatch_state"] == "uncertain"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            # Retry is blocked while inconclusive.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558616",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1

            # Expiry must not release a potentially-successful dispatch.
            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $2 WHERE id = $1",
                res["id"], past,
            )
            await ReservationService(conn).release_expired(conn, fx.org_id)
            still = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1", res["id"],
            )
            assert still["status"] == "active"
            assert (await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            ))["outbound_dispatch_state"] == "uncertain"

            # Safe audited recovery unblocks the contact (reservation released,
            # stale session closed) without authorizing same-SID redispatch.
            released = await ReservationService(conn).management_release(
                res["id"], actor_operator_id=mgr["operator_id"],
                actor_role="admin", team_ids=[rep_a["operator_id"]],
                notes="Provider evidence inconclusive; verified stale and releasing hold",
            )
            assert released["status"] == "released"
            audit = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_reconciliation_source, "
                "outbound_dispatch_resolved_by_operator_id, outbound_dispatch_resolution_notes "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            assert audit["outbound_dispatch_state"] == "uncertain"
            assert audit["outbound_dispatch_reconciliation_source"] == "management_audited_release"
            assert audit["outbound_dispatch_resolved_by_operator_id"] == mgr["operator_id"]
            assert "inconclusive" in (audit["outbound_dispatch_resolution_notes"] or "")
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM active_call_sessions "
                "WHERE agent_call_sid = $1 AND status = 'active'", sid,
            ) == 0

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558616",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            # A genuinely new SID is a legitimate subsequent call.
            twilio.client.participants = FakeParticipants(twilio)
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558616",
                operator_id=rep_a["username"], call_sid=f"CA-timeout-new-{fx.tag}",
                dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 2
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_crash_after_provider_acceptance_is_not_retried_on_expiry():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "crash-after-accept", phone="6155558617",
                owner=rep_a["operator_id"], list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            participants = _CrashAfterAcceptParticipants(twilio, expose_list=False)
            twilio.client.participants = participants
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-crash-accept-{fx.tag}"

            with pytest.raises(_SimulatedCrash):
                await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number="+16155558617",
                    operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                )
            assert len(twilio.participant_calls) == 1
            crash_state = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert crash_state["outbound_dispatch_state"] == "dispatching"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            # Backdate expiry; expiry transitions dispatching -> interrupted and
            # MUST NOT release the potentially-live hold or allow redispatch.
            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $2 WHERE id = $1",
                res["id"], past,
            )
            await ReservationService(conn).release_expired(conn, fx.org_id)
            after_expiry = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert after_expiry["outbound_dispatch_state"] == "interrupted"
            held = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1", res["id"],
            )
            assert held["status"] == "active"

            # Retry with inconclusive provider evidence is blocked (count stays 1).
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558617",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1

            # Provider evidence reconciliation confirms the leg existed and,
            # because the provider reports it TERMINAL (completed), releases the
            # stale reservation/session without stranding them.
            participants.participant_status = "completed"
            participants.expose_list = True
            reconciled = await call_svc.reconcile_outbound_dispatch(
                sid, reason="test_provider_evidence"
            )
            assert reconciled["status"] == "reconciled_existing_leg"
            assert reconciled["state"] == "initiated"
            final_state = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_reconciliation_source "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            assert final_state["outbound_dispatch_state"] == "initiated"
            assert final_state["outbound_dispatch_reconciliation_source"] == "provider_participants"
            assert (await conn.fetchrow(
                "SELECT status FROM contact_reservations WHERE id = $1", res["id"],
            ))["status"] == "released"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM active_call_sessions "
                "WHERE agent_call_sid = $1 AND status = 'active'", sid,
            ) == 0

            # Old SID stays permanently blocked; new SID dials normally.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558617",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            twilio.client.participants = FakeParticipants(twilio)
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558617",
                operator_id=rep_a["username"], call_sid=f"CA-crash-next-{fx.tag}",
                dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 2
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_retry_same_sid_after_pre_dispatch_abandonment_is_recovered_by_expiry():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "retry-after-abandon", phone="6155558618", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-retry-predispatch-{fx.tag}"

            async def _crash_before_dispatch(*args, **kwargs):
                raise _SimulatedCrash()

            original_marker = call_svc._mark_outbound_dispatching
            call_svc._mark_outbound_dispatching = _crash_before_dispatch
            try:
                with pytest.raises(_SimulatedCrash):
                    await call_svc.prepare_outbound_call(
                        lead_id=lead_id, agent_id=None, to_number="+16155558618",
                        operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                    )
            finally:
                call_svc._mark_outbound_dispatching = original_marker

            assert twilio.participant_calls == []
            claim = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert claim["outbound_dispatch_state"] == "initiating"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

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

            # Provider request was never sent, so same-SID retry is legitimate.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558618",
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


@pytest.mark.parametrize("mode", ["empty", "agent_only", "other_to"])
def test_absent_participant_evidence_is_inconclusive_and_keeps_same_sid_guard(mode):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "absent-evidence", phone="6155558619", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            sid = f"CA-absent-evidence-{mode}-{fx.tag}"
            twilio.client.participants = _NoMatchEvidenceAfterAcceptParticipants(
                twilio, sid, mode
            )
            call_svc = TwilioCallService(conn, twilio=twilio)

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558619",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            state = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_reconciliation_source "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            # Absence/empty evidence is inconclusive, NEVER definitive failure.
            assert state["outbound_dispatch_state"] == "uncertain"
            assert state["outbound_dispatch_reconciliation_source"] is None
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            # Same-SID replay stays blocked; contact hold stays protected from a
            # new SID too while the outcome is unresolved.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558619",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            blocked = await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558619",
                operator_id=rep_a["username"], call_sid=f"CA-absent-new-{fx.tag}",
                dial_mode="queue",
            )
            assert blocked == SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1
            still = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert still["outbound_dispatch_state"] == "uncertain"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


@pytest.mark.parametrize("kind", ["json", "keyword"])
def test_response_parsing_failure_after_provider_acceptance_is_ambiguous(kind):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "parse-error", phone="6155558620", owner=rep_a["operator_id"],
                list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            twilio.client.participants = _ParseErrorAfterAcceptParticipants(twilio, kind)
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-parse-error-{kind}-{fx.tag}"

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558620",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            state = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_failure_reason "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            assert state["outbound_dispatch_state"] == "uncertain"
            assert state["outbound_dispatch_failure_reason"] == "provider_outcome_unknown"
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558620",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            after_retry = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert after_retry["outbound_dispatch_state"] == "uncertain"
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_expired_reservation_with_active_provider_leg_stays_protected_until_terminal():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            lead_id = await fx.add_lead(
                "active-leg-expired", phone="6155558621",
                owner=rep_a["operator_id"], list_id=fx.list_id,
            )
            await DialerQueueService(conn).acquire_next(
                current_user=rep_a, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep_a["operator_id"],
            )
            twilio = MockProviderTwilio()
            participants = _CrashAfterAcceptParticipants(
                twilio, expose_list=False, participant_status="in-progress"
            )
            twilio.client.participants = participants
            call_svc = TwilioCallService(conn, twilio=twilio)
            sid = f"CA-active-leg-{fx.tag}"

            with pytest.raises(_SimulatedCrash):
                await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number="+16155558621",
                    operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
                )
            assert len(twilio.participant_calls) == 1
            res = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE initiation_call_sid = $1 AND status = 'active'",
                sid,
            )
            assert res and res["confirmed_at"] is None

            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $2 WHERE id = $1",
                res["id"], past,
            )
            await ReservationService(conn).release_expired(conn, fx.org_id)
            interrupted = await conn.fetchrow(
                "SELECT outbound_dispatch_state FROM call_logs WHERE call_sid = $1", sid,
            )
            assert interrupted["outbound_dispatch_state"] == "interrupted"

            # Provider evidence now reports an ACTIVE in-progress customer leg.
            participants.expose_list = True
            # Retrying the same SID triggers reconciliation, which must retain
            # and renew reservation protection rather than releasing it.
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558621",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            dispatch = await conn.fetchrow(
                "SELECT outbound_dispatch_state, outbound_dispatch_reconciliation_source "
                "FROM call_logs WHERE call_sid = $1", sid,
            )
            assert dispatch["outbound_dispatch_state"] == "initiated"
            assert dispatch["outbound_dispatch_reconciliation_source"] == "provider_participants"
            renewed = await conn.fetchrow(
                "SELECT * FROM contact_reservations WHERE id = $1", res["id"],
            )
            assert renewed["status"] == "active"
            assert renewed["confirmed_at"] is not None
            assert renewed["call_sid"] == sid
            assert renewed["expires_at"] > (
                datetime.now(timezone.utc) + timedelta(hours=3)
            ).isoformat()
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM active_call_sessions "
                "WHERE agent_call_sid = $1 AND status = 'active'", sid,
            ) == 1

            # New-SID dialing is blocked while the provider reports an active
            # customer call; no second customer participant may be created.
            new_sid = f"CA-active-leg-new-{fx.tag}"
            blocked = await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558621",
                operator_id=rep_a["username"], call_sid=new_sid, dial_mode="queue",
            )
            assert blocked == SCOPE_REJECT_TWIML
            assert len(twilio.participant_calls) == 1

            # Terminal evidence (actual conference-end handler) releases the
            # hold; the old SID stays blocked and a genuinely new SID dials.
            session = await conn.fetchrow(
                "SELECT id FROM active_call_sessions WHERE agent_call_sid = $1 AND status = 'active'",
                sid,
            )
            await call_svc.handle_conference_event(
                session["id"], "conference-end", sid, f"CF-{fx.tag}",
            )
            released = await conn.fetchrow(
                "SELECT status FROM contact_reservations WHERE id = $1", res["id"],
            )
            assert released["status"] == "released"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM active_call_sessions "
                "WHERE agent_call_sid = $1 AND status = 'active'", sid,
            ) == 0
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558621",
                operator_id=rep_a["username"], call_sid=sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 1
            twilio.client.participants = FakeParticipants(twilio)
            await call_svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number="+16155558621",
                operator_id=rep_a["username"], call_sid=new_sid, dial_mode="queue",
            )
            assert len(twilio.participant_calls) == 2
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
