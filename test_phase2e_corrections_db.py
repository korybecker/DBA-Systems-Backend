"""
backend/test_phase2e_corrections_db.py

Targeted PostgreSQL-backed regressions for the Phase 2E review corrections:
No Answer starvation, empty-state eligibility counts, shared cold outreach
eligibility, stale pre-dispatch SMS/DNC/ownership/disqualification/callback
holds, deliberate direct calls, contact search, and contact-scoped SMS
evidence.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from test_phase2e_sms_foundations_db import FakeTwilio, Seed, _now, _pool, _run
from core.phone import phone_key
from sms.service import SmsService
from sms.contact_search import search_contacts, list_contact_messages
from dialer.service import DialerQueueService
from dialer.queue_eligibility import inspect_queue_eligibility, revalidate_campaign_dispatch
from twilio_integration.service import CallService, CampaignDispatchSkipped
from communications.eligibility import CommunicationSuppressed


def _actor(seed, key, *, role="employee"):
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": role,
        "organization_id": seed.org_a,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _phones(seed):
    base = int(seed.tag, 16)
    return [f"+1314555{(base + i * 37) % 10000:04d}" for i in range(1, 40)]


async def _update_agent(pool, agent_id, **fields):
    sets = []
    vals = []
    for idx, (k, v) in enumerate(fields.items(), start=1):
        sets.append(f"{k} = ${idx}")
        vals.append(v)
    vals.append(agent_id)
    async with pool.acquire() as c:
        await c.execute(f"UPDATE agents SET {', '.join(sets)} WHERE id = ${len(vals)}", *vals)


def test_no_answer_min_count_ignores_ineligible_lower_count_agent_and_buyer(monkeypatch):
    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        try:
            rep_a = _actor(seed, "rep_a")
            rep_b = _actor(seed, "rep_b")
            # Agents: A (other rep, count 1) must not starve B (rep_a, count 2).
            a_other = await seed.agent("na-other", p[0], owner=None)
            a_mine = await seed.agent("na-mine", p[1], owner=None)
            await _update_agent(pool, a_other, list_id="agent-no-answer-list", no_answer_count=1, owner_operator_id=seed.ops["rep_b"], connection_status="Cold")
            await _update_agent(pool, a_mine, list_id="agent-no-answer-list", no_answer_count=2, owner_operator_id=seed.ops["rep_a"], connection_status="Cold")

            res = await DialerQueueService(pool).acquire_next(
                current_user=rep_a, entity_type="agent",
                list_id="agent-no-answer-list", mode="mine", owner_operator_id=None,
            )
            assert res is not None and res["contact"]["id"] == a_mine

            # Buyers: same starvation shape.
            b_other = await seed.buyer("na-b-other", p[2], owner=None)
            b_mine = await seed.buyer("na-b-mine", p[3], owner=None)
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE buyers SET list_id='buyer-no-answer-list', no_answer_count=1, assigned_representative_id=$2, relationship_status='Cold' WHERE id=$1",
                    b_other, seed.ops["rep_b"],
                )
                await c.execute(
                    "UPDATE buyers SET list_id='buyer-no-answer-list', no_answer_count=2, assigned_representative_id=$2, relationship_status='Cold' WHERE id=$1",
                    b_mine, seed.ops["rep_a"],
                )
            bres = await DialerQueueService(pool).acquire_next(
                current_user=rep_a, entity_type="buyer",
                list_id="buyer-no-answer-list", mode="mine", owner_operator_id=None,
            )
            assert bres is not None and bres["contact"]["id"] == b_mine

            # Seller prospects have no min-count floor; other-rep low-count lead
            # must not starve an eligible owned lead.
            l_other = await seed.lead("na-l-other", p[4], owner=seed.ops["rep_b"], list_id="prospect-no-answer-list")
            l_mine = await seed.lead("na-l-mine", p[5], owner=seed.ops["rep_a"], list_id="prospect-no-answer-list")
            lres = await DialerQueueService(pool).acquire_next(
                current_user=rep_a, entity_type="lead",
                list_id="prospect-no-answer-list", mode="mine", owner_operator_id=seed.ops["rep_a"],
            )
            assert lres is not None and lres["contact"]["id"] == l_mine
        finally:
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_empty_vs_no_eligible_shared_cold_eligibility_and_counts():
    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        try:
            rep = _actor(seed, "rep_a")
            other = _actor(seed, "rep_b")
            list_owned = f"phase2e-qa-owned-{seed.tag}"
            list_empty = f"phase2e-qa-empty-{seed.tag}"
            list_cold = f"phase2e-qa-cold-{seed.tag}"
            list_b = f"phase2e-qa-coldbuyer-{seed.tag}"
            list_l = f"phase2e-qa-coldlead-{seed.tag}"
            await _ensure_list(pool, list_owned, seed.org_a, "AGENT")
            await _ensure_list(pool, list_empty, seed.org_a, "AGENT")
            await _ensure_list(pool, list_cold, seed.org_a, "AGENT")
            await _ensure_list(pool, list_b, seed.org_a, "BUYER")
            await _ensure_list(pool, list_l, seed.org_a, "PROSPECT")

            a1 = await seed.agent("elig-owned1", p[6], owner=None)
            a2 = await seed.agent("elig-owned2", p[7], owner=None)
            await _update_agent(pool, a1, list_id=list_owned, owner_operator_id=seed.ops["rep_b"], connection_status="Active")
            await _update_agent(pool, a2, list_id=list_owned, owner_operator_id=seed.ops["rep_a"], connection_status="Cold")

            empty = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_empty,
                mode="shared",
            )
            assert empty["scope_total"] == 0 and empty["eligible_count"] == 0

            no_elig = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_owned,
                mode="shared",
            )
            assert no_elig["scope_total"] == 2
            assert no_elig["eligible_count"] == 0
            assert no_elig["excluded"].get("assigned_to_representative") == 2
            assert no_elig["dominant_reason"] == "assigned_to_representative"

            # Cold unassigned directory agent IS eligible in shared queue.
            cold = await seed.agent("elig-cold", p[8], owner=None)
            await _update_agent(pool, cold, list_id=list_cold, connection_status="Cold", owner_operator_id=None)
            elig = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_cold,
                mode="shared",
            )
            assert elig["scope_total"] == 1 and elig["eligible_count"] == 1
            acq = await DialerQueueService(pool).acquire_next(
                current_user=rep, entity_type="agent", list_id=list_cold, mode="shared",
            )
            assert acq is not None and acq["contact"]["id"] == cold

            # Established unassigned relationship is NOT dialable in shared cold
            # outreach and its original list is not expanded.
            established = await seed.agent("elig-established", p[9], owner=None)
            await _update_agent(pool, established, list_id=list_cold, connection_status="Active", owner_operator_id=None)
            elig2 = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_cold,
                mode="shared",
            )
            assert elig2["eligible_count"] == 0
            assert elig2["excluded"].get("established_relationship") == 1

            # Buyer equivalent: company/owned excluded from shared, unassigned Cold eligible.
            buyer_owned = await seed.buyer("elig-b-owned", p[10], owner=seed.ops["rep_b"])
            buyer_cold = await seed.buyer("elig-b-cold", p[11], owner=None)
            async with pool.acquire() as c:
                await c.execute("UPDATE buyers SET list_id=$2, relationship_status='Active' WHERE id=$1", buyer_owned, list_b)
                await c.execute("UPDATE buyers SET list_id=$2, relationship_status='Cold', assigned_representative_id=NULL WHERE id=$1", buyer_cold, list_b)
            binsp = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="buyer", list_id=list_b, mode="shared",
            )
            assert binsp["scope_total"] == 2
            assert binsp["eligible_count"] == 1
            assert binsp["excluded"].get("assigned_to_representative") == 1

            # Seller prospect: assigned lead excluded from shared, unassigned eligible.
            lead_assigned = await seed.lead("elig-l-assigned", p[12], owner=seed.ops["rep_b"], list_id=list_l)
            lead_free = await seed.lead("elig-l-free", p[13], owner=None, list_id=list_l)
            linsp = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="lead", list_id=list_l, mode="shared",
            )
            assert linsp["scope_total"] == 2 and linsp["eligible_count"] == 1
            assert linsp["excluded"].get("assigned_to_representative") == 1
        finally:
            await seed.cleanup()
            await _drop_lists(pool, [list_owned, list_empty, list_cold, list_b, list_l])
            await pool.close()

    _run(scenario())


def test_sms_hold_after_prefetch_blocks_campaign_dispatch_until_awaiting(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        try:
            rep = _actor(seed, "rep_a")
            agent_id = await seed.agent("hold-agent", p[14], owner=None)
            list_id = f"phase2e-qa-hold-{seed.tag}"
            await _ensure_list(pool, list_id, seed.org_a, "AGENT")
            await _update_agent(pool, agent_id, list_id=list_id, connection_status="Cold", owner_operator_id=None)

            qsvc = DialerQueueService(pool)
            prefetched = await qsvc.acquire_next(
                current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert prefetched is not None
            reservation_id = prefetched["reservation"]["id"]

            sms_svc = SmsService(pool)
            sms_svc.twilio = FakeTwilio()
            with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
                await sms_svc.handle_inbound_sms(
                    from_number=p[14], body="Can you tell me about the listing?",
                    message_sid=f"SM-hold-{seed.tag}", to_number=seed.num_a,
                )
            # Queue eligibility now explains the holds while contact is queued.
            insp = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert insp["eligible_count"] == 0
            assert insp["excluded"].get("sms_hold") == 1

            call_svc = CallService(pool)
            with pytest.raises(CampaignDispatchSkipped) as exc:
                await call_svc.initiate_mock_call(
                    agent_id=agent_id, operator_id=seed.usernames["rep_a"],
                    to_number=p[14], dial_mode="queue", queue_mode="shared",
                    queue_list_id=list_id,
                )
            assert exc.value.reason == "sms_hold"
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT COUNT(*) FROM call_logs WHERE agent_id=$1", agent_id) == 0
                res = await c.fetchrow("SELECT status FROM contact_reservations WHERE id=$1", reservation_id)
                agent = await c.fetchrow("SELECT no_answer_count, last_contacted_at FROM agents WHERE id=$1", agent_id)
            assert res["status"] in ("released", "expired")
            assert int(agent["no_answer_count"] or 0) == 0
            assert agent["last_contacted_at"] is None

            # Human reply -> Awaiting Customer -> contact eligible again (no hold).
            with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
                await sms_svc.send_message(
                    kind="agent", entity_id=agent_id, body="Sure, are you available today?",
                    operator_id=seed.usernames["rep_a"], organization_id=seed.org_a,
                    sender_operator_id=seed.ops["rep_a"], actor=rep,
                    client_request_id=f"reply-{seed.tag}",
                )
                await sms_svc.update_message_status(
                    # keep state accepted then mark delivered is optional; accepted already awaits
                    (await pool.fetchrow(
                        "SELECT message_sid FROM sms_messages WHERE conversation_id IN (SELECT id FROM sms_conversations WHERE entity_id=$1) AND direction='outbound' ORDER BY created_at DESC LIMIT 1",
                        agent_id,
                    ))["message_sid"], "delivered",
                )
            insp2 = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert insp2["eligible_count"] == 1
            acq2 = await qsvc.acquire_next(
                current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert acq2 is not None and acq2["contact"]["id"] == agent_id
        finally:
            await seed.cleanup()
            await _drop_lists(pool, [list_id])
            await pool.close()

    _run(scenario())


def test_stale_ownership_disqualification_dnc_callback_holds_and_direct_calls(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        try:
            rep = _actor(seed, "rep_a")
            qsvc = DialerQueueService(pool)
            call_svc = CallService(pool)
            list_id = f"phase2e-qa-stale-{seed.tag}"
            await _ensure_list(pool, list_id, seed.org_a, "AGENT")

            async def make_agent(suffix, idx):
                aid = await seed.agent(suffix, p[idx], owner=None)
                await _update_agent(pool, aid, list_id=list_id, connection_status="Cold", owner_operator_id=None, do_not_contact=0)
                return aid

            # 1) Ownership reassignment during prefetch -> skip.
            a_own = await make_agent("stale-own", 15)
            await qsvc.acquire_next(current_user=rep, entity_type="agent", list_id=list_id, mode="shared")
            await _update_agent(pool, a_own, owner_operator_id=seed.ops["rep_b"])
            with pytest.raises(CampaignDispatchSkipped) as exc:
                await call_svc.initiate_mock_call(
                    agent_id=a_own, operator_id=seed.usernames["rep_a"], to_number=p[15],
                    dial_mode="queue", queue_mode="shared", queue_list_id=list_id,
                )
            assert exc.value.reason == "ownership_changed"
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT COUNT(*) FROM call_logs WHERE agent_id=$1", a_own) == 0

            # 2) Disqualification during prefetch -> skip.
            a_disq = await make_agent("stale-disq", 16)
            await qsvc.acquire_next(current_user=rep, entity_type="agent", list_id=list_id, mode="shared")
            await _update_agent(pool, a_disq, connection_status="Disqualified")
            with pytest.raises(CampaignDispatchSkipped) as exc:
                await call_svc.initiate_mock_call(
                    agent_id=a_disq, operator_id=seed.usernames["rep_a"], to_number=p[16],
                    dial_mode="queue", queue_mode="shared", queue_list_id=list_id,
                )
            assert exc.value.reason == "disqualified"

            # 3) DNC set during prefetch -> blocked by central eligibility and
            #    prefetched unused reservation released.
            a_dnc = await make_agent("stale-dnc", 17)
            pref = await qsvc.acquire_next(current_user=rep, entity_type="agent", list_id=list_id, mode="shared")
            assert pref and pref["contact"]["id"] == a_dnc
            await _update_agent(pool, a_dnc, do_not_contact=1)
            with pytest.raises(CommunicationSuppressed):
                await call_svc.initiate_mock_call(
                    agent_id=a_dnc, operator_id=seed.usernames["rep_a"], to_number=p[17],
                    dial_mode="queue", queue_mode="shared", queue_list_id=list_id,
                )
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT COUNT(*) FROM call_logs WHERE agent_id=$1", a_dnc) == 0
                res = await c.fetchrow("SELECT status FROM contact_reservations WHERE id=$1", pref["reservation"]["id"])
            assert res["status"] in ("released", "expired")

            # 4) Callback hold created during prefetch -> skip.
            a_cb = await make_agent("stale-cb", 18)
            await qsvc.acquire_next(current_user=rep, entity_type="agent", list_id=list_id, mode="shared")
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO communication_obligations (
                        id, organization_id, kind, channel, state, phone_key,
                        context_key, origin, first_required_attention_at,
                        last_activity_at, source_count, attempt_count,
                        created_at, updated_at
                    ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','employee_created',$4,$4,0,0,$4,$4)
                    """,
                    str(uuid.uuid4()), seed.org_a, phone_key(p[18]), _now(),
                )
            with pytest.raises(CampaignDispatchSkipped) as exc:
                await call_svc.initiate_mock_call(
                    agent_id=a_cb, operator_id=seed.usernames["rep_a"], to_number=p[18],
                    dial_mode="queue", queue_mode="shared", queue_list_id=list_id,
                )
            assert exc.value.reason == "callback_hold"
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT COUNT(*) FROM call_logs WHERE agent_id=$1", a_cb) == 0

            # 5) Deliberate direct call still works even with open Needs Response SMS.
            a_direct = await make_agent("direct", 19)
            sms_svc = SmsService(pool)
            sms_svc.twilio = FakeTwilio()
            with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
                await sms_svc.handle_inbound_sms(
                    from_number=p[19], body="Please call me",
                    message_sid=f"SM-direct-{seed.tag}", to_number=seed.num_a,
                )
            direct = await call_svc.initiate_mock_call(
                agent_id=a_direct, operator_id=seed.usernames["rep_a"], to_number=p[19],
                dial_mode="direct",
            )
            assert direct.get("call_sid")
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT COUNT(*) FROM call_logs WHERE agent_id=$1", a_direct) == 1
        finally:
            await seed.cleanup()
            await _drop_lists(pool, [list_id])
            await pool.close()

    _run(scenario())


def test_contact_search_and_contact_scoped_sms_evidence(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        try:
            rep = _actor(seed, "rep_a")
            lead_id = await seed.lead(
                "picker", p[20], owner=seed.ops["rep_a"],
            )
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE leads SET address='742 Evergreen Terrace, Nashville, TN' WHERE id=$1",
                    lead_id,
                )
            agent_id = await seed.agent("picker", p[21], owner=seed.ops["rep_a"])
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE agents SET full_name='QA Broker Picker', brokerage='Evergreen Brokerage' WHERE id=$1",
                    agent_id,
                )
            buyer_id = await seed.buyer("picker", p[22], owner=seed.ops["rep_a"])
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE buyers SET full_name='QA Buyer Picker', company_name='Evergreen Capital LLC' WHERE id=$1",
                    buyer_id,
                )

            # Name/address/brokerage/company/phone search per type.
            by_addr = await search_contacts(pool, rep, q="Evergreen Terrace")
            assert any(i["entity_kind"] == "prospect" and i["entity_id"] == lead_id for i in by_addr["items"])
            by_brokerage = await search_contacts(pool, rep, q="Brokerage", kind="agent")
            assert [i["entity_id"] for i in by_brokerage["items"] if i["entity_kind"] == "agent"] == [agent_id]
            assert by_brokerage["items"][0]["subtitle"] == "Evergreen Brokerage"
            by_company = await search_contacts(pool, rep, q="Evergreen Capital", kind="buyer")
            assert any(i["entity_id"] == buyer_id for i in by_company["items"])
            by_phone = await search_contacts(pool, rep, q=p[20][-4:], kind="prospect")
            assert any(i["entity_id"] == lead_id for i in by_phone["items"])

            # Domain authorization: prospect-only employee cannot see agents/buyers.
            prospect_only = {**rep, "agent_dialer_access": 0, "buyer_dialer_access": 0}
            restricted = await search_contacts(pool, prospect_only, q="picker")
            assert all(i["entity_kind"] == "prospect" for i in restricted["items"])

            # Suggested match for unknown conversation phone.
            svc = SmsService(pool)
            conv = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="unknown", entity_id=None,
                contact_phone=p[20], contact_name=None, last_message_at=_now(),
            )
            suggested = await search_contacts(pool, rep, q="", conversation_id=conv["id"])
            assert suggested["items"][0]["entity_id"] == lead_id
            assert suggested["items"][0]["suggested"] is True
            # Promote the unknown thread to the known relationship for the
            # contact-scoped evidence check (mirrors explicit association).
            conv = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="prospect", entity_id=lead_id,
                contact_phone=p[20], contact_name="Owner Picker", last_message_at=_now(),
            )

            # Contact-scoped SMS evidence: messages for this phone only, with
            # direction/timestamp/employee attribution; another phone excluded.
            other_lead = await seed.lead("picker-other", p[23], owner=seed.ops["rep_a"])
            other_conv = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="prospect", entity_id=other_lead,
                contact_phone=p[23], contact_name="Owner Other", last_message_at=_now(),
            )
            in_id = str(uuid.uuid4()); out_id = str(uuid.uuid4()); other_msg = str(uuid.uuid4())
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, is_batch, organization_id,
                        from_phone, to_phone, origin, classification, provider_status, status_updated_at
                    ) VALUES ($1,$2,'inbound','Can we talk about the offer?','sent',$3,NULL,$4,0,0,$5,$6,$7,'inbound','human','received',$4)
                    """,
                    in_id, conv["id"], f"SM-evi-in-{seed.tag}", _now(), seed.org_a, p[20], seed.num_a,
                )
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, is_batch, organization_id,
                        to_phone, company_number, sender_operator_id, origin, provider_status, status_updated_at
                    ) VALUES ($1,$2,'outbound','Yes, calling you shortly.','delivered',$3,$4,$5,0,0,$6,$7,$8,$9,'manual','delivered',$5)
                    """,
                    out_id, conv["id"], f"SM-evi-out-{seed.tag}", seed.usernames["rep_a"],
                    _now(), seed.org_a, p[20], seed.num_a, seed.ops["rep_a"],
                )
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, is_batch, organization_id,
                        from_phone, to_phone, origin, classification, provider_status, status_updated_at
                    ) VALUES ($1,$2,'inbound','Other phone message','sent',$3,NULL,$4,0,0,$5,$6,$7,'inbound','human','received',$4)
                    """,
                    other_msg, other_conv["id"], f"SM-evi-other-{seed.tag}", _now(), seed.org_a, p[23], seed.num_a,
                )

            evidence = await list_contact_messages(
                pool, rep, contact_type="lead", contact_id=lead_id,
                phone_key_value=phone_key(p[20]), limit=10,
            )
            ids = [m["id"] for m in evidence]
            assert in_id in ids and out_id in ids
            assert other_msg not in ids
            # Newest first; outbound attributed to employee, inbound has contact context.
            out_row = next(m for m in evidence if m["id"] == out_id)
            assert out_row["operator_name"] and out_row["operator_name"] == "Test User"
            assert out_row["direction"] == "outbound"
            assert out_row["body"] == "Yes, calling you shortly."
        finally:
            await seed.cleanup()
            await pool.close()

    _run(scenario())


async def _ensure_list(pool, list_id: str, org: str, list_type: str):
    async with pool.acquire() as c:
        await c.execute(
            "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
            "VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING",
            list_id, list_id, _now(), org, list_type,
        )


async def _drop_lists(pool, list_ids):
    async with pool.acquire() as c:
        for lid in list_ids:
            try:
                await c.execute("DELETE FROM campaign_lists WHERE id=$1", lid)
            except Exception:
                pass


def test_real_provider_dispatch_revalidates_sms_hold_after_prefetch(monkeypatch):
    """Independent-repro shape: prefetch -> inbound SMS -> provider dispatch yields 0 customer legs."""
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")
    from test_phase2_communication_db import Fixture, _connect
    from test_phase2c_corrections_db import MockProviderTwilio, _extra_cleanup
    from twilio_integration.service import CallService as RealCallService
    from communications.obligations import CommunicationObligationService

    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep = fx.user("rep-a")
            digits = str(int(fx.tag, 16) % 10000).zfill(4)
            raw_phone = f"615555{digits}"
            lead_id = await fx.add_lead(
                "holdreal", phone=raw_phone, owner=rep["operator_id"], list_id=fx.list_id,
            )
            acquired = await DialerQueueService(conn).acquire_next(
                current_user=rep, entity_type="lead", list_id=fx.list_id,
                mode="mine", owner_operator_id=rep["operator_id"],
            )
            assert acquired and acquired["contact"]["id"] == lead_id
            res_id = acquired["reservation"]["id"]
            conv_id = await fx.add_conversation(
                "holdreal", contact_type="prospect", contact_id=lead_id,
                phone=raw_phone, assigned_operator_id=rep["operator_id"],
            )
            msg_id = await fx.add_message(conv_id, "inbound", "Please call me about the offer")
            await CommunicationObligationService(conn).record_inbound_message(
                organization_id=fx.org_id, conversation_id=conv_id,
                message_id=msg_id, occurred_at=_now(),
                relationship_owner_id=rep["operator_id"],
            )
            twilio = MockProviderTwilio(participant_delay=0)
            svc = RealCallService(conn, twilio=twilio)
            sid = f"CA-hold-sms-{fx.tag}"
            xml = await svc.prepare_outbound_call(
                lead_id=lead_id, agent_id=None, to_number=raw_phone,
                operator_id=rep["username"], call_sid=sid, dial_mode="queue",
                queue_mode="mine", queue_list_id=fx.list_id,
            )
            assert "Needs Response" in xml or "skipped" in xml.lower()
            assert len(twilio.participant_calls) == 0
            assert await conn.fetchval("SELECT COUNT(*) FROM call_logs WHERE lead_id=$1", lead_id) == 0
            res = await conn.fetchrow("SELECT status FROM contact_reservations WHERE id=$1", res_id)
            assert res["status"] in ("released", "expired")
        finally:
            await _extra_cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(scenario())
