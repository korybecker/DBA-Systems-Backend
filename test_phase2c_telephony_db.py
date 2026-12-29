"""
backend/test_phase2c_telephony_db.py

Phase 2C inbound routing, staged priority ringing, forwarding, voicemail,
out-of-order provider events, callback association and attempt tests.

No real telephony calls are made; signed-webhook *semantics* are simulated
through the service layer with mocked Twilio configuration.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest

from callbacks.service import CallbackService
from calls.service import CallService
from core.phone import phone_key
from test_phase2_communication_db import Fixture, _connect, _now
from twilio_integration.service import CallService as TwilioVoiceService


class DummyTwilio:
    def is_configured(self) -> bool:
        return False

    def get_active_caller_ids(self) -> list[str]:
        return []


def _run(coro):
    return asyncio.run(coro)


async def _presence(conn, fixture: Fixture, username: str, *, online: bool = True) -> None:
    op_id = fixture.operator_ids[username]
    await conn.execute(
        """
        INSERT INTO operator_presence (operator_id, organization_id, is_online, last_seen_at)
        VALUES ($1,$2,$3,$4)
        ON CONFLICT (operator_id) DO UPDATE SET
            organization_id = EXCLUDED.organization_id,
            is_online = EXCLUDED.is_online,
            last_seen_at = EXCLUDED.last_seen_at
        """,
        op_id, fixture.org_id, 1 if online else 0, _now(),
    )


async def _cleanup(conn, fixture: Fixture) -> None:
    await conn.execute("DELETE FROM operator_presence WHERE organization_id = $1", fixture.org_id)
    await conn.execute("DELETE FROM operator_call_occupancy WHERE organization_id = $1", fixture.org_id)
    await conn.execute("DELETE FROM organization_communication_numbers WHERE organization_id = $1", fixture.org_id)
    await conn.execute("UPDATE organizations SET offline_forward_number = NULL WHERE id = $1", fixture.org_id)


async def _map_number(conn, fixture: Fixture, number: str) -> None:
    await conn.execute(
        """
        INSERT INTO organization_communication_numbers (
            id, organization_id, phone, phone_key, label, is_active, created_at
        ) VALUES ($1,$2,$3,$4,'QA receiving line',1,$5)
        """,
        f"num-{uuid.uuid4().hex[:8]}", fixture.org_id, number, phone_key(number), _now(),
    )


@pytest.fixture(autouse=True)
def _phase2c_flag(monkeypatch):
    monkeypatch.setenv("CALLBACK_WORKFLOW_ENABLED", "true")
    monkeypatch.setenv("CALLBACK_PRIORITY_RING_SECONDS", "10")
    monkeypatch.setenv("CALLBACK_POOL_RING_SECONDS", "15")
    monkeypatch.setenv("CALLBACK_OVERDUE_WORKER_ENABLED", "false")


def test_staged_ringing_priority_reject_to_pool_to_voicemail_and_consolidation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            inbound = fx.user("inbound")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = ANY($1::TEXT[])",
                [rep_a["operator_id"], inbound["operator_id"]],
            )
            lead_id = await fx.add_lead("tel-a", phone="6155559101", owner=rep_a["operator_id"])
            await _map_number(conn, fx, "6155559900")
            await _presence(conn, fx, "rep-a", online=True)
            await _presence(conn, fx, "inbound", online=True)
            svc = TwilioVoiceService(conn, twilio=DummyTwilio())
            call_sid = f"CA-p2c-{fx.tag}"

            xml = await svc.handle_inbound_voice("6155559101", "6155559900", call_sid)
            # Preferred relationship owner gets the priority stage alone.
            assert "stage=priority" in xml
            assert 'timeout="10"' in xml
            assert f"<Client>{rep_a['username']}</Client>" in xml
            assert f"<Client>{inbound['username']}</Client>" not in xml
            call = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
            assert call["organization_id"] == fx.org_id
            assert call["lead_id"] == lead_id
            assert call["inbound_primary_username"] == rep_a["username"]
            assert call["runtime_routing_stage"] == "priority"
            # No callback work until the call genuinely goes unanswered.
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 0

            # Preferred rejects: next stage rings remaining available pool (inbound).
            xml2 = await svc.handle_voice_fallback(
                "6155559101", "6155559900", call_sid, "busy", 0, stage="priority"
            )
            assert "stage=pool" in xml2
            assert 'timeout="15"' in xml2
            assert f"<Client>{inbound['username']}</Client>" in xml2
            assert f"<Client>{rep_a['username']}</Client>" not in xml2
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 0

            # Pool times out: voicemail + one obligation, assigned to owner.
            xml3 = await svc.handle_voice_fallback(
                "6155559101", "6155559900", call_sid, "no-answer", 0, stage="pool"
            )
            assert "<Record" in xml3
            call_after = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
            assert call_after["provider_status"] == "missed"
            assert call_after["disposition"] == "missed"
            assert call_after["inbound_handling"] == "missed"
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            )
            assert ob["assigned_operator_id"] == rep_a["operator_id"]
            assert ob["source_count"] == 1
            assert ob["context_key"] == f"lead:{lead_id}"

            # Duplicate provider fallback retry is idempotent: no second source,
            # no second obligation, and no duplicate notification update row.
            await svc.handle_voice_fallback(
                "6155559101", "6155559900", call_sid, "no-answer", 0, stage="pool"
            )
            ob_after = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob["id"]
            )
            assert ob_after["source_count"] == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 1

            # Voicemail recording duration is stored separately and never
            # converts the missed call into an answered call.
            await svc.handle_voicemail(
                call_sid, "RE-1", "https://api.twilio.com/rec/1", duration=25
            )
            call_vm = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
            assert call_vm["duration"] == 0
            assert call_vm["recording_duration"] == 25
            assert call_vm["inbound_handling"] == "voicemail"
            admin = fx.user("admin")
            detail = await CallService(conn).get_call_detail(call["id"], admin)
            assert detail["call"]["is_missed"] is True
            assert detail["call"]["duration"] == 0

            # Repeated missed call merges into the same obligation.
            repeater = f"CA-p2c-rep-{fx.tag}"
            await svc.handle_inbound_voice("6155559101", "6155559900", repeater)
            # Pool no-answer -> merges source into the existing obligation.
            await svc.handle_voice_fallback(
                "6155559101", "6155559900", repeater, "no-answer", 0, stage="pool"
            )
            ob_final = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob["id"]
            )
            assert ob_final["source_count"] == 2
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 1
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_busy_preferred_is_skipped_and_stage_config_is_centralized():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            inbound = fx.user("inbound")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = ANY($1::TEXT[])",
                [rep_a["operator_id"], inbound["operator_id"]],
            )
            await fx.add_lead("tel-b", phone="6155559102", owner=rep_a["operator_id"])
            await _map_number(conn, fx, "6155559901")
            await _presence(conn, fx, "rep-a", online=True)
            await _presence(conn, fx, "inbound", online=True)
            # Mark rep A busy with an unexpired call occupancy lock.
            from datetime import timedelta

            await conn.execute(
                """
                INSERT INTO operator_call_occupancy (
                    operator_id, organization_id, call_sid, direction, occupied_at, expires_at
                ) VALUES ($1,$2,'CA-busy','outbound',$3,$4)
                """,
                rep_a["operator_id"], fx.org_id, _now(),
                (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            )
            os.environ["CALLBACK_POOL_RING_SECONDS"] = "22"
            svc = TwilioVoiceService(conn, twilio=DummyTwilio())
            call_sid = f"CA-busy-{fx.tag}"
            xml = await svc.handle_inbound_voice("6155559102", "6155559901", call_sid)
            assert "stage=pool" in xml
            assert 'timeout="22"' in xml
            assert f"<Client>{inbound['username']}</Client>" in xml
            assert f"<Client>{rep_a['username']}</Client>" not in xml
        finally:
            os.environ["CALLBACK_POOL_RING_SECONDS"] = "15"
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_forwarded_completed_is_unconfirmed_and_delayed_fallback_cannot_downgrade_answered():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            await _map_number(conn, fx, "6155559902")
            # No online operators; configure offline forward.
            forward_number = "6155559999"
            await conn.execute(
                "UPDATE organizations SET offline_forward_number = $2 WHERE id = $1",
                fx.org_id, forward_number,
            )
            svc = TwilioVoiceService(conn, twilio=DummyTwilio())
            call_sid = f"CA-fwd-{fx.tag}"
            xml = await svc.handle_inbound_voice("6155559103", "6155559902", call_sid)
            assert forward_number in xml
            assert "stage=forward" in xml
            # Forwarded leg completes — no employee attribution, no obligation.
            xml2 = await svc.handle_voice_fallback(
                "6155559103", "6155559902", call_sid, "completed", 42, stage="forward"
            )
            assert xml2.strip().endswith("<Response></Response>")
            call = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
            assert call["provider_status"] == "completed"
            assert call["duration"] == 42
            assert call["inbound_handling"] == "forwarded_unconfirmed"
            assert call["answered_by_operator_id"] is None
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 0
            # A delayed non-answer fallback must not downgrade the terminal result.
            await svc.handle_voice_fallback(
                "6155559103", "6155559902", call_sid, "no-answer", 0, stage="forward"
            )
            call_after = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call_sid)
            assert call_after["provider_status"] == "completed"
            assert call_after["inbound_handling"] == "forwarded_unconfirmed"
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            ) == 0

            # Browser answered call: zero-duration completed still finalizes, and
            # a delayed fallback cannot turn it into missed callback work.
            inbound = fx.user("inbound")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = $1",
                inbound["operator_id"],
            )
            await _presence(conn, fx, "inbound", online=True)
            # Remove forwarding so the browser pool rings.
            await conn.execute(
                "UPDATE organizations SET offline_forward_number = NULL WHERE id = $1", fx.org_id
            )
            lead_id = await fx.add_lead("tel-c", phone="6155559104", owner=inbound["operator_id"])
            call2 = f"CA-ans-{fx.tag}"
            xml_ring = await svc.handle_inbound_voice("6155559104", "6155559902", call2)
            assert f"<Client>{inbound['username']}</Client>" in xml_ring
            attributed = await svc.attribute_inbound_call(
                call2, inbound["username"], fx.org_id, operator_uuid=inbound["operator_id"]
            )
            assert attributed["status"] == "attributed"
            # Delayed no-answer fallback after attribution cannot downgrade.
            await svc.handle_voice_fallback(
                "6155559104", "6155559902", call2, "no-answer", 0, stage="pool"
            )
            call_ans = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call2)
            assert call_ans["inbound_handling"] == "answered_employee"
            assert call_ans["answered_by_operator_id"] == inbound["operator_id"]
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE contact_id = $1",
                lead_id,
            ) == 0
            # Completed with duration 0 finalizes without becoming missed.
            await svc.handle_voice_fallback(
                "6155559104", "6155559902", call2, "completed", 0, stage="pool"
            )
            call_zero = await conn.fetchrow("SELECT * FROM call_logs WHERE call_sid = $1", call2)
            assert call_zero["provider_status"] == "completed"
            assert call_zero["ended_at"] is not None
            assert call_zero["inbound_handling"] == "answered_employee"
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_inbound_answer_links_callback_without_auto_resolution_and_unknown_no_prospect():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            inbound = fx.user("inbound")
            await _map_number(conn, fx, "6155559903")
            await _presence(conn, fx, "inbound", online=True)
            # Unknown caller missed -> obligation, no prospect created.
            leads_before = await conn.fetchval(
                "SELECT COUNT(*) FROM leads WHERE organization_id = $1", fx.org_id
            )
            call_sid = f"CA-unk-{fx.tag}"
            svc = TwilioVoiceService(conn, twilio=DummyTwilio())
            xml = await svc.handle_inbound_voice("6155559199", "6155559903", call_sid)
            assert f"<Client>{inbound['username']}</Client>" in xml
            await svc.handle_voice_fallback(
                "6155559199", "6155559903", call_sid, "no-answer", 0, stage="pool"
            )
            leads_after = await conn.fetchval(
                "SELECT COUNT(*) FROM leads WHERE organization_id = $1", fx.org_id
            )
            assert leads_after == leads_before
            ob = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE organization_id = $1",
                fx.org_id,
            )
            assert ob["contact_type"] is None and ob["contact_id"] is None
            assert ob["context_key"] == ""
            assert ob["assigned_operator_id"] is None

            # Inbound-only is eligible to prepare/return unknown callback.
            cb = CallbackService(conn)
            prepared = await cb.prepare_return_call(ob["id"], inbound)
            assert prepared["obligation"]["assigned_operator_id"] == inbound["operator_id"]
            await cb.release_reservation_for_operator(
                ob["id"], operator_id=inbound["operator_id"]
            )

            # Contact calls again and is answered: links source, does NOT auto resolve
            # and does NOT mark successful contact.
            call2 = f"CA-unk-ans-{fx.tag}"
            xml2 = await svc.handle_inbound_voice("6155559199", "6155559903", call2)
            assert f"<Client>{inbound['username']}</Client>" in xml2
            attributed = await svc.attribute_inbound_call(
                call2, inbound["username"], fx.org_id, operator_uuid=inbound["operator_id"]
            )
            assert attributed["callback_obligation"]
            assert attributed["callback_obligation"]["obligation_id"] == ob["id"]
            ob_mid = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1", ob["id"]
            )
            assert ob_mid["state"] == "needs_callback"
            assert ob_mid["first_successful_contact_at"] is None
            source = await conn.fetchrow(
                """
                SELECT * FROM communication_obligation_sources
                WHERE obligation_id = $1 AND source_role = 'inbound_answered'
                """,
                ob["id"],
            )
            assert source is not None

            # While answered, another employee's return is blocked by the inbound
            # phone/contact reservation.
            from communications.obligations import ObligationConflict

            with pytest.raises(ObligationConflict):
                await cb.prepare_return_call(ob["id"], fx.user("mgr"))
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_signed_provider_webhook_sequence_ring_fallback_and_duplicate():
    async def run():
        import httpx
        from fastapi import FastAPI
        from twilio.request_validator import RequestValidator
        from twilio_integration.router import router as twilio_router

        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            import os as _os
            _os.environ["CALLBACK_WORKFLOW_ENABLED"] = "true"
            _os.environ["TWILIO_AUTH_TOKEN"] = "test-twilio-auth-token"
            _os.environ["TWILIO_ACCOUNT_SID"] = ""

            rep_a = fx.user("rep-a")
            inbound = fx.user("inbound")
            await conn.execute(
                "UPDATE operators SET receives_inbound_calls = 1, prospect_dialer_access = 1 WHERE id = ANY($1::TEXT[])",
                [rep_a["operator_id"], inbound["operator_id"]],
            )
            await fx.add_lead("signed-a", phone="6155559040", owner=rep_a["operator_id"])
            await _map_number(conn, fx, "6155559904")
            await _presence(conn, fx, "rep-a", online=True)
            await _presence(conn, fx, "inbound", online=True)

            app = FastAPI()
            app.state.db = conn
            app.include_router(twilio_router)
            validator = RequestValidator(_os.environ["TWILIO_AUTH_TOKEN"])

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                ring_url = "http://testserver/api/twilio/webhooks/voice/inbound"
                ring_params = {
                    "From": "+16155559040", "To": "+16155559904",
                    "CallSid": f"CA-signed-{fx.tag}",
                }
                ring_sig = validator.compute_signature(ring_url, ring_params)
                r1 = await client.post(
                    "/api/twilio/webhooks/voice/inbound",
                    data=ring_params,
                    headers={"X-Twilio-Signature": ring_sig},
                )
                assert r1.status_code == 200, r1.text
                assert "stage=priority" in r1.text
                assert "stage=priority" in r1.text and f"<Client>{rep_a['username']}</Client>" in r1.text

                fb_url = "http://testserver/api/twilio/webhooks/voice/fallback?stage=priority"
                fb_params = {
                    "From": "+16155559040", "To": "+16155559904",
                    "CallSid": f"CA-signed-{fx.tag}",
                    "DialCallStatus": "busy", "DialCallDuration": "0",
                }
                fb_sig = validator.compute_signature(fb_url, fb_params)
                r2 = await client.post(
                    "/api/twilio/webhooks/voice/fallback?stage=priority",
                    data=fb_params,
                    headers={"X-Twilio-Signature": fb_sig},
                )
                assert r2.status_code == 200, r2.text
                assert "stage=pool" in r2.text
                assert f"<Client>{inbound['username']}</Client>" in r2.text
                # No callback before the whole call is answered/missed.
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                    fx.org_id,
                ) == 0

                pool_url = "http://testserver/api/twilio/webhooks/voice/fallback?stage=pool"
                pool_params = {
                    "From": "+16155559040", "To": "+16155559904",
                    "CallSid": f"CA-signed-{fx.tag}",
                    "DialCallStatus": "no-answer", "DialCallDuration": "0",
                }
                pool_sig = validator.compute_signature(pool_url, pool_params)
                r3 = await client.post(
                    "/api/twilio/webhooks/voice/fallback?stage=pool",
                    data=pool_params,
                    headers={"X-Twilio-Signature": pool_sig},
                )
                assert r3.status_code == 200, r3.text
                assert "<Record" in r3.text
                # Duplicate signed webhook retry is idempotent.
                r4 = await client.post(
                    "/api/twilio/webhooks/voice/fallback?stage=pool",
                    data=pool_params,
                    headers={"X-Twilio-Signature": pool_sig},
                )
                assert r4.status_code == 200
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                    fx.org_id,
                ) == 1
                assert await conn.fetchval(
                    "SELECT source_count FROM communication_obligations WHERE organization_id = $1",
                    fx.org_id,
                ) == 1

                # Bad signature is rejected without creating/changing work.
                bad = await client.post(
                    "/api/twilio/webhooks/voice/fallback?stage=pool",
                    data=pool_params,
                    headers={"X-Twilio-Signature": "invalid-signature"},
                )
                assert bad.status_code == 403
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM communication_obligations WHERE organization_id = $1",
                    fx.org_id,
                ) == 1
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
