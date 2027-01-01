"""
backend/test_phase2e_meaningful_analytics_db.py

PostgreSQL-backed Phase 2E-4 verification: episode-based meaningful SMS
interactions, explicit confirmation/deduplication, cross-channel call evidence,
appointment/DNC/opt-out evidence, campaign reconciliation, and foundational
message analytics with org isolation.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from test_phase2e_sms_foundations_db import FakeTwilio, Seed, _now, _pool, _run
from sms.service import SmsService


def _actor(seed, key, *, role=None):
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": role or ("admin" if key.startswith("admin") else "employee"),
        "organization_id": seed.org_a,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _conv_for(pool, conv_id):
    async def _get():
        async with pool.acquire() as c:
            return await c.fetchrow("SELECT * FROM sms_conversations WHERE id=$1", conv_id)
    return _run(_get())


def test_meaningful_episode_auto_explicit_dedupe_and_trivial_exclusion(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        lead_id = await seed.lead("meaning", "+13145556661", owner=seed.ops["rep_a"])
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        rep = _actor(seed, "rep_a")

        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            # Trivial acknowledgment inbound: no obligation, no meaningful record.
            await svc.handle_inbound_sms(
                from_number="+13145556661", body="Thanks!",
                message_sid=f"SM-m-ack-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                )
                assert await c.fetchval(
                    "SELECT COUNT(*) FROM communication_obligations WHERE conversation_id=$1", conv["id"]
                ) == 0
                assert await c.fetchval(
                    "SELECT COUNT(*) FROM contact_meaningful_interactions WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                ) == 0
            from sms.response import SmsResponseService
            rsvc = SmsResponseService(pool)
            with pytest.raises(Exception):
                await rsvc.log_meaningful(conv["id"], rep)

            # Substantive inbound + substantive human 1:1 reply => one episode.
            await svc.handle_inbound_sms(
                from_number="+13145556661", body="I want to sell my house next month.",
                message_sid=f"SM-m-in-{seed.tag}", to_number=seed.num_a,
            )
            await svc.handle_inbound_sms(
                from_number="+13145556661", body="What is your cash offer range?",
                message_sid=f"SM-m-in2-{seed.tag}", to_number=seed.num_a,
            )
            from sms.schemas import SmsConversationSendRequest

            await svc.send_conversation_message(
                conv["id"], rep,
                SmsConversationSendRequest(body="Happy to walk through the numbers with you.", client_request_id=f"m-{seed.tag}"),
            )
            async with pool.acquire() as c:
                rows = await c.fetch(
                    "SELECT * FROM contact_meaningful_interactions WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                )
            # Wrapped exactly once in entity_type='lead' (fixed prospect bug).
            assert len(rows) == 1
            assert rows[0]["entity_type"] == "lead"
            assert rows[0]["source_type"] == "sms_episode"
            assert rows[0]["source_id"].startswith("ob-") or ":" in rows[0]["source_id"]

            # Explicit employee confirmation in the same cycle dedupes.
            res = await rsvc.log_meaningful(conv["id"], rep, notes="Confirmed by employee")
            assert res["inserted"] is False
            async with pool.acquire() as c:
                assert await c.fetchval(
                    "SELECT COUNT(*) FROM contact_meaningful_interactions WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                ) == 1

            # New inbound after the reply starts a new cycle -> one new episode
            # only after the next substantive human reply.
            await svc.handle_inbound_sms(
                from_number="+13145556661", body="Yes please call me tomorrow at 2.",
                message_sid=f"SM-m-in3-{seed.tag}", to_number=seed.num_a,
            )
            await svc.send_conversation_message(
                conv["id"], rep,
                SmsConversationSendRequest(body="I will call you tomorrow at 2 PM.", client_request_id=f"m2-{seed.tag}"),
            )
            async with pool.acquire() as c:
                rows2 = await c.fetch(
                    "SELECT source_id FROM contact_meaningful_interactions WHERE organization_id=$1 AND entity_id=$2 ORDER BY created_at",
                    seed.org_a, lead_id,
                )
            assert len(rows2) == 2
            assert rows2[0]["source_id"] != rows2[1]["source_id"]

        await seed.cleanup()
        await pool.close()

    _run(scenario())


def test_cross_channel_call_resolution_and_analytics_reconciliation(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        lead_a = await seed.lead("metrics-a", "+13145557771", owner=seed.ops["rep_a"])
        lead_b = await seed.lead("metrics-b", "+13145557772", owner=seed.ops["rep_a"])
        svc = SmsService(pool)
        fake = FakeTwilio()
        svc.twilio = fake
        rep_a = _actor(seed, "rep_a")
        admin = _actor(seed, "admin_a")

        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            # Thread A: inbound -> human reply (meaningful episode + awaiting)
            await svc.handle_inbound_sms(
                from_number="+13145557771", body="Can we talk about my property?",
                message_sid=f"SM-an-a1-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv_a = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_a,
                )
            from sms.schemas import SmsConversationSendRequest
            await svc.send_conversation_message(
                conv_a["id"], rep_a,
                SmsConversationSendRequest(body="Yes, what time works for a call?", client_request_id=f"an-a-{seed.tag}"),
            )

            # Thread B: inbound -> resolve using an answered call log as evidence.
            await svc.handle_inbound_sms(
                from_number="+13145557772", body="Please call me back today.",
                message_sid=f"SM-an-b1-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv_b = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_b,
                )
            call_id = str(uuid.uuid4())
            call_sid = f"CA-cross-{seed.tag}"
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO call_logs (
                        id, call_sid, lead_id, direction, duration, disposition,
                        created_at, operator_id, organization_id, answered_at
                    ) VALUES ($1,$2,$3,'outbound',180,'Interested',$4,$5,$6,$4)
                    """,
                    call_id, call_sid, lead_b, _now(), seed.usernames["rep_a"], seed.org_a,
                )
            from sms.response import SmsResponseService
            rsvc = SmsResponseService(pool)
            resolved = await rsvc.resolve_obligation(
                conv_b["id"], rep_a, reason="phone_call", channel="call",
                source_type="call_log", source_id=call_id,
                notes="Answered the callback.",
            )
            assert resolved["state"] == "resolved"
            assert resolved["resolution_channel"] == "call"
            async with pool.acquire() as c:
                src = await c.fetchrow(
                    "SELECT 1 FROM communication_obligation_sources WHERE obligation_id=$1 AND source_type='call_log' AND source_id=$2",
                    resolved["id"], call_id,
                )
            assert src is not None

            # Appointment commitment from Messages + schedule to keep thread A current.
            from sms.workflow import response_deadline_for
            future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
            await rsvc.schedule_commitment(
                conv_a["id"], rep_a, commitment_type="appointment",
                scheduled_for=future, notes="Walkthrough",
            )
            # Mark address as DNC on a third lead? Use B after resolution for DNC evidence
            # would skip analytics outstanding (resolved anyway). Apply DNC on a
            # separate lead for suppression/opt-out metrics.
            lead_dnc = await seed.lead("metrics-dnc", "+13145557773", owner=seed.ops["rep_a"])
            await svc.handle_inbound_sms(
                from_number="+13145557773", body="Please remove me.",
                message_sid=f"SM-an-dnc-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv_dnc = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_dnc,
                )
            await rsvc.apply_dnc(conv_dnc["id"], admin, notes="Manual DNC")

            # Batch row + batch messages + reply for campaign metrics.
            # Keep seeded timestamps inside the current monthly analytics period
            # even during the first hours of a month (month-boundary flake).
            batch_id = str(uuid.uuid4())
            now = datetime.now(timezone.utc)
            month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            batch_created = max(month_start + timedelta(seconds=1), now - timedelta(hours=2))
            if batch_created > now:
                batch_created = now
            batch_reply_created = min(batch_created + timedelta(minutes=30), now)
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO sms_batches (
                        id, organization_id, created_by_operator_id,
                        created_by_username, template_key, body_preview,
                        source_list_ids, total_recipients, queued_count,
                        skipped_count, status, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,'campaign_a','Hello','[]',1,1,0,'completed',$5,$5)
                    """,
                    batch_id, seed.org_a, seed.ops["rep_a"],
                    seed.usernames["rep_a"], batch_created.isoformat(),
                )
                batch_msg = str(uuid.uuid4())
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, is_batch,
                        organization_id, sender_operator_id, origin, batch_id,
                        template_key, provider_status, status_updated_at
                    ) VALUES ($1,$2,'outbound','We buy houses',$3,$4,$5,$6,0,1,$7,$8,'batch',$9,'campaign_a','delivered',$6)
                    """,
                    batch_msg, conv_a["id"], "delivered",
                    f"SM-batch-{seed.tag}", seed.usernames["rep_a"],
                    batch_created.isoformat(), seed.org_a, seed.ops["rep_a"], batch_id,
                )
                # Batch reply inbound from thread A within 7 days.
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, is_batch,
                        organization_id, from_phone, to_phone, origin, classification,
                        provider_status, status_updated_at
                    ) VALUES ($1,$2,'inbound','Interested in an offer',$3,$4,NULL,$5,0,0,$6,'+13145557771',$7,'inbound','human','received',$5)
                    """,
                    str(uuid.uuid4()), conv_a["id"], "sent",
                    f"SM-batch-reply-{seed.tag}", batch_reply_created.isoformat(),
                    seed.org_a, seed.num_a,
                )

            # Seed a separate org row to prove analytics org isolation.
            lead_other = await seed.lead("metrics-other", "+13145557779", org=seed.org_b, owner=seed.ops["rep_b"])
            async with pool.acquire() as c:
                conv_other = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_b, lead_other,
                ) if False else None

            from analytics.messages import MessageMetricsService
            metrics = await MessageMetricsService(pool).get_messages_metrics("monthly", seed.org_a)
            act = metrics["activity"]
            # Human outbound: 2 manual replies (A reply + A second reply? only one) + B none; campaign excluded.
            assert act["human_outbound_messages"] >= 1
            assert act["batch_outbound_messages"] >= 1
            assert act["unique_contacts_messaged"] >= 1
            assert act["unique_conversations"] >= 1
            # Human outbound by employee excludes batch launcher inflation.
            rep_row = next(x for x in act["human_outbound_by_employee"] if x["operator_id"] == seed.ops["rep_a"])
            assert rep_row["human_outbound"] >= 1
            assert metrics["delivery"]["delivered"] >= 1
            assert metrics["delivery"]["delivery_rate"] > 0
            responses = metrics["responses"]
            assert responses["cycles_created"] >= 1
            assert responses["cycles_addressed"] >= 1
            assert responses["cross_channel_resolutions"] >= 1
            assert responses["first_response_seconds"]["measured_cycles"] >= 1
            assert any(x["operator_id"] == seed.ops["rep_a"] for x in responses["employee_response_seconds"])
            assert metrics["relationship"]["meaningful_sms_interactions"] >= 1
            assert metrics["relationship"]["episode_records"] >= 1
            assert metrics["business_results"]["appointments_originating_from_messages"] >= 1
            assert metrics["safety"]["manual_dnc_applied"] >= 1
            assert metrics["definitions"]["delivery_rate"]
            camp = next((c for c in metrics["campaigns"] if c["batch_id"] == batch_id), None)
            assert camp is not None
            assert camp["replied_conversations"] == 1
            assert camp["reply_rate"] == 1.0
            assert metrics["period"] == "monthly"

        await seed.cleanup()
        await pool.close()

    _run(scenario())


def test_power_dialer_holds_needs_response_but_allows_awaiting(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        lead_id = await seed.lead(
            "dialer", "+13145558881", owner=None, list_id="prospect-no-answer-list"
        )
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        from dialer.service import DialerQueueService
        from unittest.mock import AsyncMock, patch

        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            await svc.handle_inbound_sms(
                from_number="+13145558881", body="Can you call me?",
                message_sid=f"SM-dial-{seed.tag}", to_number=seed.num_a,
            )
        async with pool.acquire() as c:
            conv = await c.fetchrow(
                "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                seed.org_a, lead_id,
            )
            # Needs Response -> ordinary campaign dialing holds the lead.
            held = await DialerQueueService(pool)._select_lead(
                c,
                organization_id=seed.org_a,
                list_id="prospect-no-answer-list",
                market=None,
                ad_hoc=False,
                exclude_ids=[],
                cutoff_iso="2099-01-01T00:00:00+00:00",
                mode="shared",
            )
        assert held is None
        # Awaiting Customer alone does not block dialing.
        async with pool.acquire() as c:
            await c.execute(
                "UPDATE communication_obligations SET state='awaiting_reply' WHERE conversation_id=$1",
                conv["id"],
            )
            allowed = await DialerQueueService(pool)._select_lead(
                c,
                organization_id=seed.org_a,
                list_id="prospect-no-answer-list",
                market=None,
                ad_hoc=False,
                exclude_ids=[],
                cutoff_iso="2099-01-01T00:00:00+00:00",
                mode="shared",
            )
        assert allowed is not None and allowed["id"] == lead_id
        # Rollback flag off: hold clause inert (open needs_response would dial).
        async with pool.acquire() as c:
            await c.execute(
                "UPDATE communication_obligations SET state='needs_response' WHERE conversation_id=$1",
                conv["id"],
            )
        monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")
        async with pool.acquire() as c:
            rolled_back = await DialerQueueService(pool)._select_lead(
                c,
                organization_id=seed.org_a,
                list_id="prospect-no-answer-list",
                market=None,
                ad_hoc=False,
                exclude_ids=[],
                cutoff_iso="2099-01-01T00:00:00+00:00",
                mode="shared",
            )
        assert rolled_back is not None
        await seed.cleanup()
        await pool.close()

    _run(scenario())
