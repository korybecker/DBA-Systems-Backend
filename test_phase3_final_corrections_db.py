"""
backend/test_phase3_final_corrections_db.py

Focused final-correction PostgreSQL + mocked-provider regressions:
- Park before acquisition and after acquisition (zero provider participant
  creation), park/unpark across Agents, Buyers and Seller Prospects, relationship
  maintenance exclusion, Call Again exclusivity, parked follow-up deadlines;
- Return Untouched consistency for parked/manual/provider-failure contacts;
- strict valid vs malformed/truncated scoped dialing keys (never widens).
"""

from __future__ import annotations

import base64
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from test_phase2c_corrections_db import MockProviderTwilio
from test_phase3_corrections_db import _campaign, _iso, _phones, _user
import test_phase3_corrections_db as corrections_helpers
from dialer.queue_eligibility import inspect_queue_eligibility, revalidate_campaign_dispatch
from dialer.service import DialerQueueService
from inventory.service import InventoryService
from twilio_integration.service import SCOPE_REJECT_TWIML, CallService as TwilioCallService
from work.queues import (
    WorkQueueScopeError,
    decode_work_queue_key,
    encode_work_queue_key,
)
from work.service import WorkService
from work.state import record_provider_failure


async def _cleanup(pool, seed):
    orgs = [seed.org_a, seed.org_b]
    async with pool.acquire() as c:
        await c.execute("DELETE FROM active_call_sessions WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM sms_messages WHERE conversation_id LIKE $1 OR conversation_id IN (SELECT id FROM sms_conversations WHERE organization_id = ANY($2::TEXT[]))", f"%{seed.tag}%", orgs)
    await corrections_helpers._cleanup(pool, seed)


async def _alloc_contact(pool, seed, domain, idx, *, status=None):
    rep = _user(seed, "rep_a")
    now = _iso(datetime.now(timezone.utc))
    cid = f"camp-final-{domain}-{seed.tag}"
    async with pool.acquire() as c:
        existing = await c.fetchval("SELECT 1 FROM campaign_lists WHERE id=$1", cid)
        if not existing:
            list_type = {"agent": "AGENT", "buyer": "BUYER", "lead": "PROSPECT"}[domain]
            await _campaign(pool, seed.org_a, cid, list_type)
    ph = _phones(seed, 30)[idx]
    if domain == "agent":
        contact_id = await seed.agent(f"final-a{idx}", ph, owner=None)
        owner_table, owner_col = "agents", "owner_operator_id"
    elif domain == "buyer":
        contact_id = await seed.buyer(f"final-b{idx}", ph, owner=None)
        owner_table, owner_col = "buyers", "assigned_representative_id"
    else:
        contact_id = await seed.lead(f"final-l{idx}", ph, owner=None)
        owner_table, owner_col = "leads", "assigned_representative_id"
    async with pool.acquire() as c:
        await c.execute(
            f"UPDATE {owner_table} SET original_campaign_list_id=$2 WHERE id=$1",
            contact_id, cid,
        )
    alloc = await InventoryService(pool).allocate(
        current_user=rep, domain=domain, campaign_id=cid, count=1,
        entity_id=contact_id,
    )
    assert alloc["allocated_count"] == 1
    if status:
        async with pool.acquire() as c:
            if domain == "agent":
                await c.execute("UPDATE agents SET connection_status=$2 WHERE id=$1", contact_id, status)
            elif domain == "buyer":
                await c.execute("UPDATE buyers SET relationship_status=$2 WHERE id=$1", contact_id, status)
    return contact_id, cid, ph


def _b64(obj) -> str:
    return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")


def test_park_before_after_acquisition_unpark_all_domains_and_zero_provider_leg(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            rep = _user(seed, "rep_a")
            admin = _user(seed, "admin_a")
            work = WorkService(pool)
            inv = InventoryService(pool)
            dialer = DialerQueueService(pool)
            now = datetime.now(timezone.utc)
            for i, domain in enumerate(("agent", "buyer", "lead")):
                contact_id, cid, phone = await _alloc_contact(pool, seed, domain, i)
                # Park before acquisition: excluded from Work Queue and acquisition.
                await work.park_contact(current_user=rep, domain=domain, entity_id=contact_id, note="Paused manually")
                summary = await work.get_summary(current_user=rep, domain=domain)
                assert summary["counts"]["work_queue"] == 0 and summary["counts"]["parked"] == 1
                assert summary["counts"]["blocked"] == 0
                wq_items = await work.list_items(current_user=rep, domain=domain, queue="work_queue")
                assert wq_items["total"] == 0
                assert await dialer.acquire_next(
                    current_user=rep, entity_type=domain, list_id="work:work_queue", mode="mine",
                ) is None
                # Unpark restores untouched Work Queue without changing ownership/history.
                await work.unpark_contact(current_user=rep, domain=domain, entity_id=contact_id)
                summary2 = await work.get_summary(current_user=rep, domain=domain)
                assert summary2["counts"]["work_queue"] == 1 and summary2["counts"]["parked"] == 0
                assert summary2["counts"]["blocked"] == 0
                async with pool.acquire() as c:
                    ws = await c.fetchrow("SELECT first_outreach_completed_at, last_completed_outcome, no_contact_attempt_count, parked_at FROM contact_work_state WHERE entity_type=$1 AND entity_id=$2", domain, contact_id)
                    assert ws["first_outreach_completed_at"] is None
                    assert ws["last_completed_outcome"] is None and ws["no_contact_attempt_count"] == 0
                    assert ws["parked_at"] is None

            # Relationship maintenance exclusion for a parked Active agent.
            active_id, _, _ = await _alloc_contact(pool, seed, "agent", 5, status="Active")
            # Active relationship removes it from Work Queue; park/unpark leaves status intact.
            await work.park_contact(current_user=rep, domain="agent", entity_id=active_id, note="Paused relationship")
            rel = await work.get_summary(current_user=rep, domain="agent")
            assert rel["counts"]["relationships"]["active"] == 0
            assert rel["counts"]["parked"] >= 1
            assert await dialer.acquire_next(
                current_user=rep, entity_type="agent", list_id="work:relationship_active", mode="mine",
            ) is None
            await work.unpark_contact(current_user=rep, domain="agent", entity_id=active_id)
            async with pool.acquire() as c:
                assert await c.fetchval("SELECT connection_status FROM agents WHERE id=$1", active_id) == "Active"
            rel2 = await work.get_summary(current_user=rep, domain="agent")
            assert rel2["counts"]["relationships"]["active"] == 1

            # Park after acquisition -> final provider dispatch blocked with 0 participant calls.
            lead_id, _, lead_phone = await _alloc_contact(pool, seed, "lead", 6)
            scoped_key = encode_work_queue_key("work_queue", {"entity_ids": [lead_id]})
            acquired = await dialer.acquire_next(
                current_user=rep, entity_type="lead", list_id=scoped_key, mode="mine",
            )
            assert acquired is not None and acquired["contact"]["id"] == lead_id
            reservation_id = acquired["reservation"]["id"]
            await work.park_contact(current_user=rep, domain="lead", entity_id=lead_id, note="Parked mid-session")
            # Caveat: parking is a manual state change; keep the same reservation to prove dispatch blocking.
            twilio = MockProviderTwilio()
            async with pool.acquire() as call_conn:
                call_svc = TwilioCallService(call_conn, twilio=twilio)
                result = await call_svc.prepare_outbound_call(
                    lead_id=lead_id, agent_id=None, to_number=lead_phone,
                    operator_id=seed.usernames["rep_a"], call_sid=f"CA-park-{seed.tag}",
                    dial_mode="queue", queue_mode="mine",
                    queue_list_id=scoped_key, queue_owner_operator_id=None,
                )
            assert "<Conference" not in result and "<Hangup" in result
            assert "parked" in result.lower()
            assert twilio.participant_calls == []
            async with pool.acquire() as c:
                call_row = await c.fetchrow("SELECT outbound_dispatch_state FROM call_logs WHERE call_sid=$1", f"CA-park-{seed.tag}")
                assert call_row is None or call_row["outbound_dispatch_state"] != "initiated"
                # No customer participant leg / no attempt counter consumed.
                ws = await c.fetchrow("SELECT first_outreach_completed_at, no_contact_attempt_count, last_attempt_at FROM contact_work_state WHERE entity_type='lead' AND entity_id=$1", lead_id)
                assert ws["first_outreach_completed_at"] is None and ws["no_contact_attempt_count"] == 0
                await c.execute("UPDATE contact_reservations SET status='released', released_at=$2 WHERE id=$1", reservation_id, _iso(now))
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_call_again_exclusivity_parked_followups_and_return_untouched(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            rep = _user(seed, "rep_a")
            work = WorkService(pool)
            inv = InventoryService(pool)
            dialer = DialerQueueService(pool)
            now = datetime.now(timezone.utc)

            # Call Again removes an untouched contact from initial Work Queue and Blocked.
            ca_id, ca_cid, _ = await _alloc_contact(pool, seed, "agent", 10)
            await work.mark_call_again(current_user=rep, domain="agent", entity_id=ca_id)
            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["work_queue"] == 0 and summary["counts"]["blocked"] == 0
            assert summary["counts"]["call_again"] == 1
            assert await dialer.acquire_next(current_user=rep, entity_type="agent", list_id="work:work_queue", mode="mine") is None
            assert await dialer.acquire_next(current_user=rep, entity_type="agent", list_id="work:no_answer", mode="mine") is None
            ca = await dialer.acquire_next(current_user=rep, entity_type="agent", list_id="work:call_again", mode="mine")
            assert ca is not None and ca["contact"]["id"] == ca_id
            async with pool.acquire() as c:
                await c.execute("UPDATE contact_reservations SET status='released', released_at=$2 WHERE id=$1", ca["reservation"]["id"], _iso(now))
            # Unworked Call Again contact still counts toward the active-unworked allocation cap.
            capacity = await inv.get_capacity(current_user=rep, domain="agent")
            assert capacity["active_unworked"] >= 1
            # Clear Call Again returns it to initial Work Queue without resetting history.
            await work.clear_call_again_contact(current_user=rep, domain="agent", entity_id=ca_id)
            summary2 = await work.get_summary(current_user=rep, domain="agent")
            assert summary2["counts"]["work_queue"] == 1 and summary2["counts"]["call_again"] == 0

            # Worked No Answer contact: Call Again leaves No Answer; clearing restores it.
            na_id, _, _ = await _alloc_contact(pool, seed, "agent", 11)
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO contact_work_state (entity_type, entity_id, organization_id, first_outreach_completed_at,
                        last_completed_attempt_at, last_completed_outcome, no_contact_attempt_count, created_at, updated_at)
                    VALUES ('agent',$1,$2,$3,$3,'no_answer',1,$3,$3)
                    ON CONFLICT (entity_type, entity_id) DO UPDATE SET last_completed_outcome='no_answer',
                        first_outreach_completed_at=$3, last_completed_attempt_at=$3, no_contact_attempt_count=1
                    """,
                    na_id, seed.org_a, _iso(now - timedelta(hours=6)),
                )
            assert (await work.get_summary(current_user=rep, domain="agent"))["counts"]["no_answer"] == 1
            await work.mark_call_again(current_user=rep, domain="agent", entity_id=na_id)
            summary3 = await work.get_summary(current_user=rep, domain="agent")
            assert summary3["counts"]["no_answer"] == 0 and summary3["counts"]["call_again"] == 1
            await work.clear_call_again_contact(current_user=rep, domain="agent", entity_id=na_id)
            summary4 = await work.get_summary(current_user=rep, domain="agent")
            assert summary4["counts"]["no_answer"] == 1 and summary4["counts"]["call_again"] == 0
            async with pool.acquire() as c:
                ws = await c.fetchrow("SELECT no_contact_attempt_count, last_completed_outcome FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", na_id)
                assert ws["no_contact_attempt_count"] == 1 and ws["last_completed_outcome"] == "no_answer"

            # Parked follow-up dates surface in Follow-ups Due / Overdue without unparking or dialing.
            due_id, due_cid, _ = await _alloc_contact(pool, seed, "buyer", 12)
            await work.park_contact(
                current_user=rep, domain="buyer", entity_id=due_id,
                note="Follow up soon", follow_up_at=_iso(now + timedelta(hours=3)),
            )
            over_id, over_cid, _ = await _alloc_contact(pool, seed, "buyer", 13)
            await work.park_contact(
                current_user=rep, domain="buyer", entity_id=over_id,
                note="Follow up overdue", follow_up_at=_iso(now - timedelta(hours=3)),
            )
            due_items = await work.list_items(current_user=rep, domain="buyer", queue="followups_due")
            assert due_id in {i["id"] for i in due_items["items"]}
            due_row = next(i for i in due_items["items"] if i["id"] == due_id)
            assert due_row["commitment_type"] == "parked_follow_up"
            assert due_row["commitment_action_url"] == "/work?domain=buyer&queue=parked"
            overdue_items = await work.list_items(current_user=rep, domain="buyer", queue="overdue")
            assert over_id in {i["id"] for i in overdue_items["items"]}
            # Still parked, still excluded from acquisition.
            b_summary = await work.get_summary(current_user=rep, domain="buyer")
            assert b_summary["counts"]["parked"] == 2 and b_summary["counts"]["work_queue"] == 0
            assert await dialer.acquire_next(current_user=rep, entity_type="buyer", list_id="work:work_queue", mode="mine") is None

            # Return Untouched rejects parked/manual; clears and then restores available inventory.
            parked_ret = await inv.return_untouched(current_user=rep, domain="buyer", entity_ids=[due_id])
            assert parked_ret["returned_count"] == 0
            assert parked_ret["skipped"][0]["reason"] == "parked_unpark_first"
            await work.unpark_contact(current_user=rep, domain="buyer", entity_id=due_id)
            ok_ret = await inv.return_untouched(current_user=rep, domain="buyer", entity_ids=[due_id])
            assert ok_ret["returned_count"] == 1
            due_summary = await inv.get_campaign_summary(
                domain="buyer", campaign_id=due_cid, organization_id=seed.org_a, current_user=rep,
            )
            assert due_summary["counts"]["available"] == 1

            # Call Again untouched contact cannot return until explicitly cleared.
            ca_ret_id, ca_ret_cid, _ = await _alloc_contact(pool, seed, "agent", 15)
            await work.mark_call_again(current_user=rep, domain="agent", entity_id=ca_ret_id)
            ca_ret = await inv.return_untouched(current_user=rep, domain="agent", entity_ids=[ca_ret_id])
            assert ca_ret["returned_count"] == 0
            assert ca_ret["skipped"][0]["reason"] == "call_again_clear_first"
            await work.clear_call_again_contact(current_user=rep, domain="agent", entity_id=ca_ret_id)
            ca_ret2 = await inv.return_untouched(current_user=rep, domain="agent", entity_ids=[ca_ret_id])
            assert ca_ret2["returned_count"] == 1
            ca_summary = await inv.get_campaign_summary(
                domain="agent", campaign_id=ca_ret_cid, organization_id=seed.org_a, current_user=rep,
            )
            assert ca_summary["counts"]["available"] == 1

            # Provider-failure attempt does not block returning untouched inventory.
            fail_id, fail_cid, fail_phone = await _alloc_contact(pool, seed, "lead", 14)
            async with pool.acquire() as c:
                await record_provider_failure(
                    c, entity_type="lead", entity_id=fail_id, organization_id=seed.org_a,
                )
                await c.execute(
                    "INSERT INTO call_logs (id, call_sid, lead_id, direction, created_at, organization_id, business_outcome) VALUES ($1,$2,$3,'outbound',$4,$5,'failed')",
                    f"cl-fail-{seed.tag}", f"CA-fail-return-{seed.tag}", fail_id, _iso(now), seed.org_a,
                )
            fail_ret = await inv.return_untouched(current_user=rep, domain="lead", entity_ids=[fail_id])
            assert fail_ret["returned_count"] == 1
            fail_summary = await inv.get_campaign_summary(
                domain="lead", campaign_id=fail_cid, organization_id=seed.org_a, current_user=rep,
            )
            assert fail_summary["counts"]["available"] == 1
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_valid_vs_malformed_scoped_dialing_selections(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            rep = _user(seed, "rep_a")
            ids = []
            for idx in range(16, 18):
                contact_id, _, phone = await _alloc_contact(pool, seed, "agent", idx)
                ids.append((contact_id, phone))
            dialer = DialerQueueService(pool)

            # Unfiltered valid key and valid filtered/exact scopes.
            assert decode_work_queue_key("work:work_queue") == ("work_queue", {})
            valid_exact = encode_work_queue_key("work_queue", {"entity_ids": [ids[1][0]]})
            assert decode_work_queue_key(valid_exact) == ("work_queue", {"entity_ids": [ids[1][0]]})
            assert decode_work_queue_key(encode_work_queue_key("work_queue", {"market": "Nashville", "readiness": "ready"}))[1] == {"market": "Nashville", "readiness": "ready"}
            assert decode_work_queue_key(encode_work_queue_key("work_queue", {})) == ("work_queue", {})
            acquired = await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=valid_exact, mode="mine")
            assert acquired is not None and acquired["contact"]["id"] == ids[1][0]
            async with pool.acquire() as c:
                await c.execute("UPDATE contact_reservations SET status='released', released_at=$2 WHERE id=$1", acquired["reservation"]["id"], _iso(datetime.now(timezone.utc)))

            truncated_exact = valid_exact[:-6]
            malformed_keys = [
                truncated_exact,
                "work:work_queue:",
                "work:work_queue:!!!",
                f"work:work_queue:{_b64(['not', 'an', 'object'])}",
                f"work:work_queue:{_b64({'unknown_filter': 'x'})}",
                f"work:work_queue:{_b64({'entity_ids': []})}",
                f"work:work_queue:{_b64({'readiness': 'weird'})}",
                f"work:work_queue:{_b64({'search': 123})}",
            ]
            for key in malformed_keys:
                with pytest.raises(WorkQueueScopeError):
                    decode_work_queue_key(key)
                with pytest.raises(Exception) as excinfo:
                    await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=key, mode="mine")
                assert isinstance(excinfo.value, WorkQueueScopeError)
                with pytest.raises(WorkQueueScopeError):
                    await inspect_queue_eligibility(
                        pool, current_user=rep, entity_type="agent", list_id=key, mode="mine",
                    )
                pre = await revalidate_campaign_dispatch(
                    pool,
                    entity_type="agent",
                    entity_id=ids[0][0],
                    phone=ids[0][1],
                    organization_id=seed.org_a,
                    operator_id=seed.ops["rep_a"],
                    queue_mode="mine",
                    queue_list_id=key,
                )
                assert pre["allowed"] is False and pre["reason"] == "invalid_scope"

            # A malformed selection must never acquire a different contact (both remain untouched in WQ).
            async with pool.acquire() as c:
                count = await c.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE id = ANY($1::TEXT[]) AND owner_operator_id=$2",
                    [i[0] for i in ids], seed.ops["rep_a"],
                )
                assert count == 2
                reservations = await c.fetchval(
                    "SELECT COUNT(*) FROM contact_reservations WHERE entity_id = ANY($1::TEXT[]) AND status='active'",
                    [i[0] for i in ids],
                )
                assert reservations == 0
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
