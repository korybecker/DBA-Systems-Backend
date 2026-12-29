"""
backend/test_phase3_corrections_db.py

Targeted PostgreSQL regressions for the Phase 3 correction pass:
- automatic Busy/Voicemail/provider failure, canonical outcome correction and
  historical attempt preservation through PostCallService;
- follow-up responsibility across two employees, SMS business-hours deadlines,
  callback/event dedup and pending-event cancellation restoring Work Queue;
- buyer paused after reservation blocked at final dispatch, exact-contact queue
  scope, legacy/ad hoc rejection and coverage mode on dynamic queues;
- single-transaction balanced allocation failure/idempotency and caps;
- campaign depletion in existing Agents/Buyers/Leads list interfaces and org
  isolation for inconsistent membership records.
"""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from agents.service import AgentService
from buyers.service import BuyerService
from leads.service import LeadService
from dialer.service import DialerQueueService
from dialer.queue_eligibility import revalidate_campaign_dispatch
from inventory.service import InventoryCapError, InventoryService
from post_call.schemas import PostCallOutcomeCorrectionRequest
from post_call.service import PostCallService
from work.service import WorkService
from work.state import record_call_outcome
from sms.service import SmsService


def _user(seed, key, role=None):
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": role or ("admin" if key.startswith("admin") else "employee"),
        "organization_id": seed.org_a,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _phones(seed, n=20):
    base = int(seed.tag[:6], 16)
    return [f"+1314555{(base + i * 71) % 10000:04d}" for i in range(1, n + 1)]


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


async def _campaign(pool, org, cid, list_type="AGENT"):
    async with pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO campaign_lists (id,name,created_at,organization_id,list_type,campaign_role)
            VALUES ($1,$2,$3,$4,$5,'import_inventory')
            """,
            cid, f"QA {cid}", _iso(datetime.now(timezone.utc)), org, list_type,
        )
    return cid


async def _cleanup(pool, seed):
    orgs = [seed.org_a, seed.org_b]
    async with pool.acquire() as c:
        await c.execute("DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM relationship_status_history WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_state_call_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM allocation_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute(
            """
            DELETE FROM events
            WHERE agent_id IN (SELECT id FROM agents WHERE organization_id = ANY($1::TEXT[]))
               OR buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[]))
               OR lead_id IN (SELECT id FROM leads WHERE organization_id = ANY($1::TEXT[]))
            """,
            orgs,
        )
        await c.execute("DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM call_outcome_submissions WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM call_logs WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("UPDATE organizations SET default_allocation_cap=100, continuous_allocation_enabled=0, continuous_allocation_batch_size=10 WHERE id = ANY($1::TEXT[])", orgs)
        await c.execute("UPDATE campaign_lists SET archived_at=NULL WHERE id LIKE $1", "camp-%-" + seed.tag + "%")
    await seed.cleanup()


async def _insert_call(conn, *, seed, entity_type, entity_id, call_sid, created_at, context="queue", operator_id=None):
    cid = f"cl-{uuid.uuid4().hex[:12]}"
    col = {"agent": "agent_id", "buyer": "buyer_id", "lead": "lead_id"}[entity_type]
    await conn.execute(
        f"""
        INSERT INTO call_logs (id, call_sid, {col}, direction, call_context, created_at, operator_id, organization_id)
        VALUES ($1,$2,$3,'outbound',$4,$5,$6,$7)
        """,
        cid, call_sid, entity_id, context, created_at, operator_id or seed.ops["rep_a"], seed.org_a,
    )
    return cid


def test_automatic_outcomes_provider_failure_correction_and_historical_attempts(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-auto-{seed.tag}"
        try:
            p = _phones(seed, 8)
            ids = [await seed.agent(f"a{i}", p[i], owner=None) for i in range(6)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
            rep = _user(seed, "rep_a")
            admin = _user(seed, "admin_a")
            inv = InventoryService(pool)
            allocated = await inv.allocate(current_user=rep, domain="agent", campaign_id=cid, count=6)
            assert allocated["allocated_count"] == 6
            work = WorkService(pool)
            pc = PostCallService(pool)
            now = datetime.now(timezone.utc)
            busy_id, vm_id, fail_id, corr_id, hist_id, untouched_id = allocated["contact_ids"]

            # Automatic Busy and Voicemail create No Answer/retry queue entries.
            async with pool.acquire() as c:
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=busy_id, call_sid=f"CA-busy-{seed.tag}", created_at=_iso(now - timedelta(minutes=2)))
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=vm_id, call_sid=f"CA-vm-{seed.tag}", created_at=_iso(now - timedelta(minutes=2)))
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=fail_id, call_sid=f"CA-fail-{seed.tag}", created_at=_iso(now - timedelta(minutes=1)))
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=corr_id, call_sid=f"CA-corr-{seed.tag}", created_at=_iso(now - timedelta(minutes=10)))
            assert (await pc.record_automatic_technical_outcome(f"CA-busy-{seed.tag}", "busy"))["status"] == "recorded"
            assert (await pc.record_automatic_technical_outcome(f"CA-vm-{seed.tag}", "voicemail"))["status"] == "recorded"
            assert (await pc.record_automatic_technical_outcome(f"CA-fail-{seed.tag}", "failed"))["status"] == "recorded"
            assert (await pc.record_automatic_technical_outcome(f"CA-corr-{seed.tag}", "no_answer"))["status"] == "recorded"

            async with pool.acquire() as c:
                busy_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", busy_id)
                vm_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", vm_id)
                fail_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", fail_id)
                assert busy_ws["last_completed_outcome"] == "busy" and busy_ws["no_contact_attempt_count"] == 1
                assert vm_ws["last_completed_outcome"] == "voicemail" and vm_ws["no_contact_attempt_count"] == 1
                assert fail_ws["first_outreach_completed_at"] is None
                assert fail_ws["last_completed_outcome"] is None and fail_ws["no_contact_attempt_count"] == 0

            no_answer_ids = {
                r["id"] for r in (
                    await work.list_items(current_user=rep, domain="agent", queue="no_answer", per_page=100)
                )["items"]
            }
            assert busy_id in no_answer_ids and vm_id in no_answer_ids
            work_ids = {
                r["id"] for r in (
                    await work.list_items(current_user=rep, domain="agent", queue="work_queue", per_page=100)
                )["items"]
            }
            assert fail_id in work_ids and untouched_id in work_ids
            assert busy_id not in work_ids and vm_id not in work_ids

            # Employee/manager correction of automatic No Answer -> Not Interested.
            correction = await pc.correct_outcome(
                admin, call_sid=f"CA-corr-{seed.tag}",
                req=PostCallOutcomeCorrectionRequest(
                    business_outcome="not_interested",
                    reason="Manager reviewed recording",
                    meaningful_confirmed=True,
                ),
            )
            assert correction["business_outcome"] == "not_interested"
            async with pool.acquire() as c:
                corr_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", corr_id)
                assert corr_ws["last_completed_outcome"] == "not_interested"
                assert corr_ws["no_contact_attempt_count"] == 0
            no_answer_ids = {
                r["id"] for r in (
                    await work.list_items(current_user=rep, domain="agent", queue="no_answer", per_page=100)
                )["items"]
            }
            assert corr_id not in no_answer_ids
            dialer = DialerQueueService(pool)
            acquired = await dialer.acquire_next(
                current_user=rep, entity_type="agent", list_id="work:no_answer", mode="mine",
            )
            assert acquired is None or acquired["contact"]["id"] != corr_id

            # Preserve historical attempts when initializing the call ledger.
            old = now - timedelta(days=2)
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO contact_work_state (
                        entity_type, entity_id, organization_id, first_outreach_completed_at,
                        last_completed_attempt_at, last_completed_outcome,
                        no_contact_attempt_count, created_at, updated_at
                    ) VALUES ('agent',$1,$2,$3,$3,'no_answer',1,$3,$3)
                    """,
                    hist_id, seed.org_a, _iso(old),
                )
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=hist_id, call_sid=f"CA-hist-{seed.tag}", created_at=_iso(now - timedelta(minutes=25)))
            await pc.record_automatic_technical_outcome(f"CA-hist-{seed.tag}", "voicemail")
            async with pool.acquire() as c:
                hist_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", hist_id)
                assert hist_ws["no_contact_attempt_count"] == 2
                ledger_count = await c.fetchval(
                    "SELECT COUNT(*) FROM work_state_call_events WHERE entity_type='agent' AND entity_id=$1",
                    hist_id,
                )
                assert ledger_count >= 2
            # Correcting the newer call to a productive conversation keeps the
            # historical no-contact attempt (count drops 2 -> 1, not 0).
            await pc.correct_outcome(
                admin, call_sid=f"CA-hist-{seed.tag}",
                    req=PostCallOutcomeCorrectionRequest(
                        business_outcome="productive_conversation",
                        reason="Corrected newer call",
                    ),
            )
            async with pool.acquire() as c:
                hist_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", hist_id)
                assert hist_ws["no_contact_attempt_count"] == 1
                assert hist_ws["last_completed_outcome"] == "productive_conversation"
                # A newer call becomes the current outcome; correcting the older
                # call must not overwrite the newer outcome or duplicate attempts.
                await _insert_call(c, seed=seed, entity_type="agent", entity_id=hist_id, call_sid=f"CA-hist-new-{seed.tag}", created_at=_iso(now - timedelta(minutes=5)))
            await pc.record_automatic_technical_outcome(f"CA-hist-new-{seed.tag}", "no_answer")
            await pc.correct_outcome(
                admin, call_sid=f"CA-hist-{seed.tag}",
                req=PostCallOutcomeCorrectionRequest(business_outcome="not_interested", reason="Correct older call"),
            )
            async with pool.acquire() as c:
                hist_ws = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", hist_id)
                assert hist_ws["last_completed_outcome"] == "no_answer"
                assert hist_ws["no_contact_attempt_count"] == 2  # historical + newer call
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_followup_assignment_responsibility_sms_deadlines_and_event_cancel(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-fu-{seed.tag}"
        try:
            p = _phones(seed, 6)
            ids = [await seed.agent(f"f{i}", p[i], owner=None) for i in range(3)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
            rep_a = _user(seed, "rep_a")
            rep_b = _user(seed, "rep_a2")
            inv = InventoryService(pool)
            await inv.allocate(current_user=rep_a, domain="agent", campaign_id=cid, count=3)
            work = WorkService(pool)
            now = datetime.now(timezone.utc)
            untouched, assigned_follow, sms_contact = ids

            # Pending event blocks untouched contact; cancellation restores WQ.
            ev_id = f"ev-{seed.tag}-cancel"
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO events (id, agent_id, event_time, status, created_at, updated_at, assigned_operator_id, event_purpose) VALUES ($1,$2,$3,'Pending',$4,$4,$5,'follow_up')",
                    ev_id, untouched, _iso(now + timedelta(hours=2)), _iso(now), seed.ops["rep_a"],
                )
            summary = await work.get_summary(current_user=rep_a, domain="agent")
            assert summary["counts"]["work_queue"] == 2 and summary["counts"]["blocked"] == 1
            async with pool.acquire() as c:
                await c.execute("UPDATE events SET status='Canceled' WHERE id=$1", ev_id)
            summary = await work.get_summary(current_user=rep_a, domain="agent")
            assert summary["counts"]["work_queue"] == 3 and summary["counts"]["blocked"] == 0

            # Event assigned to Caller B; Caller B sees it, Caller A does not.
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO events (id, agent_id, event_time, status, created_at, updated_at, assigned_operator_id, event_purpose) VALUES ($1,$2,$3,'Pending',$4,$4,$5,'follow_up')",
                    f"ev-{seed.tag}-shared", assigned_follow, _iso(now + timedelta(hours=3)), _iso(now), seed.ops["rep_a2"],
                )
            b_items = await work.list_items(current_user=rep_b, domain="agent", queue="followups_due")
            b_ids = {i["id"] for i in b_items["items"]}
            assert assigned_follow in b_ids
            a_items = await work.list_items(current_user=rep_a, domain="agent", queue="followups_due")
            a_ids = {i["id"] for i in a_items["items"]}
            assert assigned_follow not in a_ids
            assert (await work.get_summary(current_user=rep_a, domain="agent"))["counts"]["work_queue"] == 2  # pending commitment blocks

            # Missed-call callback actionable now is due, not overdue; it also dedupes its linked event.
            linked_event = f"ev-{seed.tag}-linked"
            cb_id = f"cb-{seed.tag}"
            conv1 = f"conv-{seed.tag}-new"
            conv2 = f"conv-{seed.tag}-old"
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO events (id, agent_id, event_time, status, created_at, updated_at, assigned_operator_id, event_purpose) VALUES ($1,$2,$3,'Pending',$4,$4,$5,'callback')",
                    linked_event, sms_contact, _iso(now + timedelta(hours=1)), _iso(now), seed.ops["rep_a"],
                )
                await c.execute(
                    """
                    INSERT INTO communication_obligations (
                        id, organization_id, kind, channel, state, phone_key, context_key,
                        contact_type, contact_id, scheduled_event_id, origin,
                        first_required_attention_at, last_activity_at, source_count,
                        attempt_count, created_at, updated_at
                    ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','agent',$4,$5,'missed_inbound_call',$6,$6,1,0,$6,$6)
                    """,
                    cb_id, seed.org_a, p[2], sms_contact, linked_event, _iso(now - timedelta(hours=10)),
                )
                for conv_id, cycle, target_contact in ((conv1, now, sms_contact), (conv2, now - timedelta(days=10), untouched)):
                    await c.execute(
                        "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, status, last_message_at, created_at, assigned_operator_id) VALUES ($1,$2,'agent',$3,$4,'open',$5,$5,$6)",
                        conv_id, seed.org_a, target_contact, p[2], _iso(now), seed.ops["rep_a"],
                    )
                    await c.execute(
                        """
                        INSERT INTO communication_obligations (
                            id, organization_id, kind, channel, state, phone_key, context_key,
                            contact_type, contact_id, conversation_id, origin, cycle_started_at,
                            first_required_attention_at, last_activity_at, source_count,
                            attempt_count, created_at, updated_at
                        ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','agent',$4,$5,'inbound_message',$6,$6,$6,1,0,$7,$7)
                        """,
                        f"ob-{conv_id}", seed.org_a, p[2], target_contact, conv_id, _iso(cycle), _iso(now),
                    )
                a_overdue = await work.list_items(current_user=rep_a, domain="agent", queue="overdue")
                # Only the 10-day-old text obligation is overdue. The fresh text
                # (business-hours deadline) and 10-hour-old needs_callback (due
                # now, not overdue) are not immediately overdue; linked callback
                # event is deduped.
                assert untouched in {i["id"] for i in a_overdue["items"]}
                assert sms_contact not in {i["id"] for i in a_overdue["items"]}
                assert a_overdue["total"] == 1
                # Resolve/clear the old text obligation; no immediate overdue remains
                # for the fresh text or new missed call.
                async with pool.acquire() as c:
                    await c.execute("DELETE FROM communication_obligations WHERE id=$1", f"ob-{conv2}")
                a_overdue2 = await work.list_items(current_user=rep_a, domain="agent", queue="overdue")
                assert a_overdue2["total"] == 0
                a_due = await work.list_items(current_user=rep_a, domain="agent", queue="followups_due")
                assert sms_contact in {i["id"] for i in a_due["items"]}
                assert a_due["total"] == 1  # callback + linked event + fresh text dedupe to one contact
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_buyer_status_after_reservation_exact_contact_scope_restrictions_and_coverage(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        buyer_cid = f"camp-buyer-{seed.tag}"
        agent_cid = f"camp-agent-{seed.tag}"
        try:
            p = _phones(seed, 8)
            buyers = [await seed.buyer(f"b{i}", p[i], owner=None) for i in range(2)]
            agents = [await seed.agent(f"g{i}", p[2 + i], owner=None) for i in range(2)]
            await _campaign(pool, seed.org_a, buyer_cid, "BUYER")
            await _campaign(pool, seed.org_a, agent_cid, "AGENT")
            async with pool.acquire() as c:
                await c.execute("UPDATE buyers SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", buyers, buyer_cid)
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", agents, agent_cid)
            rep = _user(seed, "rep_a")
            admin = _user(seed, "admin_a")
            inv = InventoryService(pool)
            assert (await inv.allocate(current_user=rep, domain="buyer", campaign_id=buyer_cid, count=2))["allocated_count"] == 2
            assert (await inv.allocate(current_user=rep, domain="agent", campaign_id=agent_cid, count=2))["allocated_count"] == 2
            dialer = DialerQueueService(pool)

            # Buyer acquired then paused after reservation -> final dispatch blocks.
            acq = await dialer.acquire_next(current_user=rep, entity_type="buyer", list_id="work:work_queue", mode="mine")
            assert acq is not None
            bid = acq["contact"]["id"]
            async with pool.acquire() as c:
                await c.execute("UPDATE buyers SET purchasing_availability='temporarily_paused' WHERE id=$1", bid)
            pre = await revalidate_campaign_dispatch(
                pool, entity_type="buyer", entity_id=bid, phone=acq["contact"]["phone"],
                organization_id=seed.org_a, operator_id=seed.ops["rep_a"],
                queue_mode="mine", queue_list_id="work:work_queue",
                exclude_reservation_id=acq["reservation"]["id"],
            )
            assert pre["allowed"] is False and pre["reason"] == "buyer_paused"

            # Exact-contact scoped work queue only returns the selected contact.
            async with pool.acquire() as c:
                await c.execute("DELETE FROM contact_reservations WHERE organization_id=$1", seed.org_a)
            payload = base64.urlsafe_b64encode(json.dumps({"entity_ids": [agents[1]]}).encode()).decode().rstrip("=")
            scoped_key = f"work:work_queue:{payload}"
            acq_exact = await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=scoped_key, mode="mine")
            assert acq_exact is not None and acq_exact["contact"]["id"] == agents[1]
            acq_again = await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=scoped_key, mode="mine")
            assert acq_again is None  # never silently selects the other contact
            async with pool.acquire() as c:
                await c.execute("DELETE FROM contact_reservations WHERE organization_id=$1", seed.org_a)

            # Legacy campaign and ad hoc queue routes cannot bypass Phase 3 lifecycle.
            with pytest.raises(ValueError):
                await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=agent_cid, mode="mine")
            with pytest.raises(ValueError):
                await dialer.acquire_next(current_user=rep, entity_type="agent", list_id=None, mode="mine", ad_hoc=True)

            # Authorized coverage works on dynamic work queue without ownership transfer.
            covered = await dialer.acquire_next(
                current_user=admin, entity_type="agent", list_id="work:work_queue",
                mode="owner", owner_operator_id=seed.ops["rep_a"],
            )
            assert covered is not None
            async with pool.acquire() as c:
                owner = await c.fetchval("SELECT owner_operator_id FROM agents WHERE id=$1", covered["contact"]["id"])
                assert owner == seed.ops["rep_a"]
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_sms_status_transitions_bulk_exclusion_and_all_domain_automatic_outcomes(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            p = _phones(seed, 8)
            now = _iso(datetime.now(timezone.utc))
            agent_id = await seed.agent("sms-a", p[0], owner=seed.ops["rep_a"])
            bulk_agent = await seed.agent("sms-b", p[1], owner=None)
            buyer_id = await seed.buyer("auto-b", p[2], owner=seed.ops["rep_a"])
            lead_id = await seed.lead("auto-l", p[3], owner=seed.ops["rep_a"])
            conv_id = f"conv-sms-{seed.tag}"
            bulk_conv = f"conv-bulk-{seed.tag}"
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, status, last_message_at, created_at, assigned_operator_id) VALUES ($1,$2,'agent',$3,$4,'open',$5,$5,$6)",
                    conv_id, seed.org_a, agent_id, p[0], now, seed.ops["rep_a"],
                )
                await c.execute(
                    "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, status, last_message_at, created_at) VALUES ($1,$2,'agent',$3,$4,'open',$5,$5)",
                    bulk_conv, seed.org_a, bulk_agent, p[1], now,
                )
            sms = SmsService(pool)

            async def insert_msg(sid, conv, *, is_batch=0, origin="manual", entity_id=agent_id):
                mid = f"msg-{sid}"
                async with pool.acquire() as c:
                    await c.execute(
                        """
                        INSERT INTO sms_messages (
                            id, conversation_id, direction, body, status, message_sid,
                            operator_id, created_at, organization_id, sender_operator_id,
                            is_batch, origin, provider_status, status_updated_at
                        ) VALUES ($1,$2,'outbound','Test message','queued',$3,$4,$5,$6,$4,$7,$8,'queued',$5)
                        """,
                        mid, conv, sid, seed.ops["rep_a"], now, seed.org_a, is_batch, origin,
                    )
                return mid

            await insert_msg("SM-trans-1", conv_id)
            await sms.update_message_status("SM-trans-1", "queued")
            assert await pool.fetchval("SELECT first_outreach_completed_at FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", agent_id) is None
            await sms.update_message_status("SM-trans-1", "sent")
            ws = await pool.fetchrow("SELECT first_outreach_completed_at, last_completed_outcome FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", agent_id)
            assert ws["first_outreach_completed_at"] is not None and ws["last_completed_outcome"] == "sms_outreach"
            await sms.update_message_status("SM-trans-1", "failed")
            ws = await pool.fetchrow("SELECT first_outreach_completed_at, last_completed_outcome FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", agent_id)
            assert ws["first_outreach_completed_at"] is None and ws["last_completed_outcome"] is None

            await insert_msg("SM-trans-2", conv_id)
            await sms.update_message_status("SM-trans-2", "delivered")
            ws = await pool.fetchrow("SELECT first_outreach_completed_at, last_completed_outcome FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", agent_id)
            assert ws["first_outreach_completed_at"] is not None and ws["last_completed_outcome"] == "sms_outreach"

            # Bulk marketing send never consumes initial outreach.
            await insert_msg("SM-bulk-1", bulk_conv, is_batch=1, origin="batch", entity_id=bulk_agent)
            await sms.update_message_status("SM-bulk-1", "delivered")
            assert await pool.fetchval("SELECT first_outreach_completed_at FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", bulk_agent) is None

            # Automatic voicemail works for buyer and lead domains too.
            pc = PostCallService(pool)
            async with pool.acquire() as c:
                await _insert_call(c, seed=seed, entity_type="buyer", entity_id=buyer_id, call_sid=f"CA-bvm-{seed.tag}", created_at=now)
                await _insert_call(c, seed=seed, entity_type="lead", entity_id=lead_id, call_sid=f"CA-lvm-{seed.tag}", created_at=now)
            await pc.record_automatic_technical_outcome(f"CA-bvm-{seed.tag}", "voicemail")
            await pc.record_automatic_technical_outcome(f"CA-lvm-{seed.tag}", "voicemail")
            for etype, eid in (("buyer", buyer_id), ("lead", lead_id)):
                ws = await pool.fetchrow("SELECT last_completed_outcome, no_contact_attempt_count FROM contact_work_state WHERE entity_type=$1 AND entity_id=$2", etype, eid)
                assert ws["last_completed_outcome"] == "voicemail" and ws["no_contact_attempt_count"] == 1
        finally:
            async with pool.acquire() as c:
                await c.execute("DELETE FROM sms_messages WHERE conversation_id IN (SELECT id FROM sms_conversations WHERE organization_id=$1)", seed.org_a)
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_balanced_allocation_atomic_failure_idempotency_and_campaign_depletion_org_isolation(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            p = _phones(seed, 20)
            admin = _user(seed, "admin_a")
            rep_a = _user(seed, "rep_a")
            rep_b = _user(seed, "rep_a2")
            # Balanced failure must not leave partial allocations.
            cid = f"camp-bal-{seed.tag}"
            ids = [await seed.agent(f"bal{i}", p[i], owner=None) for i in range(6)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
                await c.execute("UPDATE organizations SET default_allocation_cap=3 WHERE id=$1", seed.org_a)
            inv = InventoryService(pool)
            # Use 2 of rep_b's 3 capacity so total remaining cap (rep_a 3 + rep_b 1) < 5.
            await inv.allocate(current_user=rep_b, domain="agent", campaign_id=cid, count=2)
            before = await pool.fetchval("SELECT COUNT(*) FROM work_allocations WHERE allocated_to_operator_id=$1 AND state='active' AND entity_type='agent'", seed.ops["rep_a"])
            with pytest.raises(InventoryCapError):
                await inv.allocate_balanced(
                    current_user=admin, domain="agent", campaign_id=cid, count=5,
                    target_operator_ids=[seed.ops["rep_a"], seed.ops["rep_a2"]], idempotency_key="bal-fail",
                )
            after = await pool.fetchval("SELECT COUNT(*) FROM work_allocations WHERE allocated_to_operator_id=$1 AND state='active' AND entity_type='agent'", seed.ops["rep_a"])
            assert before == after == 0
            assert await pool.fetchval("SELECT COUNT(*) FROM allocation_batches WHERE idempotency_key='bal-fail'") == 0

            # Balanced success + idempotent retry.
            bal = await inv.allocate_balanced(
                current_user=admin, domain="agent", campaign_id=cid, count=4,
                target_operator_ids=[seed.ops["rep_a"], seed.ops["rep_a2"]], idempotency_key="bal-ok",
            )
            assert bal["allocated_count"] == 4
            assert sum(b["allocated_count"] for b in bal["batches"]) == 4
            replay = await inv.allocate_balanced(
                current_user=admin, domain="agent", campaign_id=cid, count=4,
                target_operator_ids=[seed.ops["rep_a"], seed.ops["rep_a2"]], idempotency_key="bal-ok",
            )
            assert replay["idempotent_replay"] is True and replay["batch_id"] == bal["batch_id"]
            assert replay["allocated_count"] == 4

            # Existing campaign list interfaces default to remaining available inventory.
            async with pool.acquire() as c:
                await c.execute("UPDATE organizations SET default_allocation_cap=100 WHERE id=$1", seed.org_a)
            dep_cid = f"camp-dep-{seed.tag}"
            dep_ids = [await seed.agent(f"dep{i}", p[8 + i], owner=None) for i in range(3)]
            await _campaign(pool, seed.org_a, dep_cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", dep_ids, dep_cid)
            dep_alloc = await inv.allocate(current_user=admin, domain="agent", campaign_id=dep_cid, count=1)
            listed, total = await AgentService(pool).get_agents(
                list_id=dep_cid, organization_id=seed.org_a, page=1, per_page=50,
            )
            assert total == 2
            assert {r["id"] for r in listed} == set(dep_ids) - set(dep_alloc["contact_ids"])

            # Buyers and seller prospects campaign interfaces deplete too.
            buyer_cid = f"camp-dep-b-{seed.tag}"
            buyer_ids = [await seed.buyer(f"depb{i}", p[13 + i], owner=None) for i in range(2)]
            lead_cid = f"camp-dep-l-{seed.tag}"
            lead_ids = [await seed.lead(f"depl{i}", p[15 + i], owner=None) for i in range(2)]
            await _campaign(pool, seed.org_a, buyer_cid, "BUYER")
            await _campaign(pool, seed.org_a, lead_cid, "PROSPECT")
            async with pool.acquire() as c:
                await c.execute("UPDATE buyers SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", buyer_ids, buyer_cid)
                await c.execute("UPDATE leads SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", lead_ids, lead_cid)
            b_alloc = await inv.allocate(current_user=admin, domain="buyer", campaign_id=buyer_cid, count=1)
            l_alloc = await inv.allocate(current_user=admin, domain="lead", campaign_id=lead_cid, count=1)
            b_list, b_total = await BuyerService(pool).list_buyers(
                list_id=buyer_cid, organization_id=seed.org_a, page=1, per_page=50,
            )
            assert b_total == 1 and {r["id"] for r in b_list} == set(buyer_ids) - set(b_alloc["contact_ids"])
            l_list, l_total = await LeadService(pool).get_leads(
                list_id=lead_cid, organization_id=seed.org_a, page=1, per_page=50,
            )
            assert l_total == 1 and {r["id"] for r in l_list} == set(lead_ids) - set(l_alloc["contact_ids"])

            # Org isolation: a campaign in org A cannot expose/allocate a contact
            # from org B even with an inconsistent membership row.
            iso_cid = f"camp-iso-{seed.tag}"
            other_agent = await seed.agent("orgb", p[12], owner=None, org=seed.org_b)
            await _campaign(pool, seed.org_a, iso_cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id=$1", other_agent, iso_cid)
                await c.execute(
                    "INSERT INTO campaign_memberships (id, organization_id, entity_type, entity_id, campaign_list_id, added_at, membership_origin) VALUES ($1,$2,'agent',$3,$4,$5,'import')",
                    f"mem-iso-{seed.tag}", seed.org_a, other_agent, iso_cid, _iso(datetime.now(timezone.utc)),
                )
            summary = await inv.get_campaign_summary(domain="agent", campaign_id=iso_cid, organization_id=seed.org_a, current_user=rep_a)
            assert summary["counts"]["available"] == 0 and summary["counts"]["unique_total"] == 0
            history = await inv.list_campaign_contacts(domain="agent", campaign_id=iso_cid, organization_id=seed.org_a, current_user=rep_a, view="history")
            assert all(row["id"] != other_agent for row in history["items"])
            iso_list, iso_total = await AgentService(pool).get_agents(list_id=iso_cid, organization_id=seed.org_a, page=1, per_page=50)
            assert iso_total == 0 and iso_list == []
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
