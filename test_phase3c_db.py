"""
backend/test_phase3c_db.py

Targeted Phase 3C work-state and dynamic queue regressions:
- completed outcome ledger/replay/correction, provider failure, server-side cap;
- Work Queue depletion, No Answer, Call Again, Needs Follow-up, Parked;
- Power Dialer acquisition for work queue keys and preflight queue matching.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from core.db import transaction
from dialer.service import DialerQueueService
from dialer.queue_eligibility import inspect_queue_eligibility, revalidate_campaign_dispatch
from inventory.service import InventoryService
from work.service import WorkService
from work.state import (
    record_call_outcome,
    record_provider_failure,
    set_call_again,
    set_parked,
)


def _user(seed, key):
    role = "admin" if key.startswith("admin") else "employee"
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": role,
        "organization_id": seed.org_a,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _phones(seed, n=12):
    base = int(seed.tag[:6], 16)
    return [f"+1314555{(base + i * 53) % 10000:04d}" for i in range(1, n + 1)]


async def _campaign(pool, org, cid):
    now = datetime.now(timezone.utc).isoformat()
    async with pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type, campaign_role)
            VALUES ($1,$2,$3,$4,'AGENT','import_inventory')
            """,
            cid, f"QA {cid}", now, org,
        )


async def _cleanup(pool, seed):
    orgs = [seed.org_a, seed.org_b]
    async with pool.acquire() as c:
        await c.execute("DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_state_call_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM allocation_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM call_logs WHERE agent_id IN (SELECT id FROM agents WHERE organization_id = ANY($1::TEXT[]))", orgs)
    await seed.cleanup()


def test_work_state_ledger_failure_cap_and_dynamic_queues(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-work-{seed.tag}"
        try:
            p = _phones(seed, 6)
            ids = [await seed.agent(f"w{i}", p[i], owner=None) for i in range(5)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
            rep = _user(seed, "rep_a")
            inv = InventoryService(pool)
            alloc = await inv.allocate(current_user=rep, domain="agent", campaign_id=cid, count=5)
            assert alloc["allocated_count"] == 5
            work = WorkService(pool)

            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["work_queue"] == 5
            assert summary["counts"]["unworked_assigned"] == 5
            items = await work.list_items(current_user=rep, domain="agent", queue="work_queue")
            assert items["total"] == 5 and items["dialer_queue_key"] == "work:work_queue"

            # Power Dialer acquires from the synthetic work queue.
            dialer = DialerQueueService(pool)
            acquired = await dialer.acquire_next(
                current_user=rep, entity_type="agent", list_id="work:work_queue", mode="mine",
            )
            assert acquired is not None and acquired["contact"]["id"] in ids
            first_id = acquired["contact"]["id"]
            pre = await revalidate_campaign_dispatch(
                pool, entity_type="agent", entity_id=first_id, phone=acquired["contact"]["phone"],
                organization_id=seed.org_a, operator_id=seed.ops["rep_a"],
                queue_mode="mine", queue_list_id="work:work_queue",
                exclude_reservation_id=acquired["reservation"]["id"],
            )
            assert pre["allowed"] is True, pre
            eligibility = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id="work:work_queue", mode="mine",
            )
            # The acquired contact's active reservation removes it from ready
            # eligibility until released, leaving the other four available.
            assert eligibility["eligible_count"] == 4
            assert eligibility["scope_total"] == 5

            # Completed No Answer consumes initial outreach exactly once.
            async with pool.acquire() as c:
                await record_call_outcome(
                    c, entity_type="agent", entity_id=first_id, organization_id=seed.org_a,
                    outcome="no_answer", source_call_log_id="call-1", source_key="call:call-1",
                )
                await record_call_outcome(
                    c, entity_type="agent", entity_id=first_id, organization_id=seed.org_a,
                    outcome="no_answer", source_call_log_id="call-1", source_key="call:call-1",
                )
                state = await c.fetchrow(
                    "SELECT first_outreach_completed_at, last_completed_outcome, no_contact_attempt_count FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1",
                    first_id,
                )
                assert state["first_outreach_completed_at"] is not None
                assert state["last_completed_outcome"] == "no_answer"
                assert state["no_contact_attempt_count"] == 1

            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["work_queue"] == 4
            assert summary["counts"]["no_answer"] == 1

            # Correction to a human outcome reconciles count without duplication.
            async with pool.acquire() as c:
                await record_call_outcome(
                    c, entity_type="agent", entity_id=first_id, organization_id=seed.org_a,
                    outcome="productive_conversation", source_call_log_id="call-1", source_key="call:call-1",
                )
                state = await c.fetchrow(
                    "SELECT last_completed_outcome, no_contact_attempt_count FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1",
                    first_id,
                )
                assert state["last_completed_outcome"] == "productive_conversation"
                assert state["no_contact_attempt_count"] == 0
            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["no_answer"] == 0

            # Provider failure never completes initial outreach or counts.
            second_id = ids[1]
            async with pool.acquire() as c:
                await record_provider_failure(
                    c, entity_type="agent", entity_id=second_id, organization_id=seed.org_a,
                )
                state = await c.fetchrow("SELECT * FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", second_id)
                assert state["first_outreach_completed_at"] is None
                assert state["no_contact_attempt_count"] == 0
            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["work_queue"] == 4

            # Two no-contact attempts cap and surface Needs Follow-up.
            async with pool.acquire() as c:
                await record_call_outcome(
                    c, entity_type="agent", entity_id=second_id, organization_id=seed.org_a,
                    outcome="no_answer", source_key="call:second-1",
                )
                await record_call_outcome(
                    c, entity_type="agent", entity_id=second_id, organization_id=seed.org_a,
                    outcome="voicemail", source_key="call:second-2",
                )
            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["no_answer"] == 0
            # Both the capped contact and the earlier Productive Conversation
            # (worked Cold requiring a decision) are visible in Needs Follow-up.
            assert summary["counts"]["needs_followup"] == 2
            needs_items = await work.list_items(current_user=rep, domain="agent", queue="needs_followup")
            assert {i["id"] for i in needs_items["items"]} == {first_id, second_id}

            # Manual Call Again is its own queue and retry-exempt.
            third_id = ids[2]
            async with pool.acquire() as c:
                await set_call_again(
                    c, entity_type="agent", entity_id=third_id, organization_id=seed.org_a,
                )
                await record_call_outcome(
                    c, entity_type="agent", entity_id=third_id, organization_id=seed.org_a,
                    outcome="no_answer", source_key="call:third-1",
                )
                # Call Again set BEFORE the call -> completed attempt clears flag.
                cleared = await c.fetchrow("SELECT manual_call_again_at FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1", third_id)
                assert cleared["manual_call_again_at"] is None
                await set_call_again(
                    c, entity_type="agent", entity_id=third_id, organization_id=seed.org_a,
                )
            fourth_id = ids[3]
            async with pool.acquire() as c:
                await set_parked(
                    c, entity_type="agent", entity_id=fourth_id, organization_id=seed.org_a,
                    note="Parked for later",
                )
            summary = await work.get_summary(current_user=rep, domain="agent")
            assert summary["counts"]["call_again"] == 1
            assert summary["counts"]["parked"] == 1
            call_again_item = await work.list_items(current_user=rep, domain="agent", queue="call_again")
            assert call_again_item["total"] == 1

            # Call Again dials even though a recent No Answer exists (retry-exempt).
            acquired_ca = await dialer.acquire_next(
                current_user=rep, entity_type="agent", list_id="work:call_again", mode="mine",
            )
            assert acquired_ca is not None and acquired_ca["contact"]["id"] == third_id
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
