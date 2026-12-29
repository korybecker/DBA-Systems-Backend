"""
backend/test_phase3d_db.py

Targeted Phase 3D management regressions: reassignment with audited commitment
transfer, active reservation guard, balanced distribution, continuous
allocation bounds, workload/inactive-owner views and deactivation return.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from inventory.service import (
    InventoryForbiddenError,
    InventoryService,
    InventoryValidationError,
)
from dialer.service import DialerQueueService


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


def _phones(seed, n=20):
    base = int(seed.tag[:6], 16)
    return [f"+1314555{(base + i * 61) % 10000:04d}" for i in range(1, n + 1)]


async def _cleanup(pool, seed):
    orgs = [seed.org_a, seed.org_b]
    async with pool.acquire() as c:
        await c.execute("DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_state_call_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM allocation_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM events WHERE agent_id IN (SELECT id FROM agents WHERE organization_id = ANY($1::TEXT[]))", orgs)
        await c.execute("DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("UPDATE organizations SET default_allocation_cap=100, continuous_allocation_enabled=0, continuous_allocation_batch_size=10 WHERE id = ANY($1::TEXT[])", orgs)
        await c.execute("UPDATE operators SET is_active=1 WHERE id = ANY($1::TEXT[])", list(seed.ops.values()))
    await seed.cleanup()


def test_reassign_balanced_continuous_workload_and_deactivation(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-mgmt-{seed.tag}"
        now = datetime.now(timezone.utc).isoformat()
        try:
            p = _phones(seed, 12)
            ids = [await seed.agent(f"m{i}", p[i], owner=None) for i in range(12)]
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO campaign_lists (id,name,created_at,organization_id,list_type,campaign_role) VALUES ($1,$2,$3,$4,'AGENT','import_inventory')",
                    cid, f"QA {cid}", now, seed.org_a,
                )
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
            inv = InventoryService(pool)
            rep = _user(seed, "rep_a")
            rep2 = _user(seed, "rep_a2")
            admin = _user(seed, "admin_a")
            alloc = await inv.allocate(current_user=rep, domain="agent", campaign_id=cid, count=4)
            assert alloc["allocated_count"] == 4
            first, second, third, fourth = alloc["contact_ids"]

            # Commitments owned by rep_a on the first contact.
            conv_id = f"conv-3d-{seed.tag}"
            cb_id = f"cb-3d-{seed.tag}"
            ev_id = f"ev-3d-{seed.tag}"
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, status, last_message_at, created_at, assigned_operator_id) VALUES ($1,$2,'agent',$3,$4,'open',$5,$5,$6)",
                    conv_id, seed.org_a, first, p[0], now, seed.ops["rep_a"],
                )
                await c.execute(
                    """
                    INSERT INTO communication_obligations (
                        id, organization_id, kind, channel, state, phone_key, context_key,
                        contact_type, contact_id, origin, assigned_operator_id,
                        first_required_attention_at, last_activity_at, source_count,
                        attempt_count, created_at, updated_at
                    ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','agent',$4,'missed_inbound_call',$5,$6,$6,1,0,$6,$6)
                    """,
                    cb_id, seed.org_a, p[0], first, seed.ops["rep_a"], now,
                )
                await c.execute(
                    "INSERT INTO events (id, agent_id, event_time, status, created_at, updated_at, assigned_operator_id) VALUES ($1,$2,$3,'Pending',$4,$4,$5)",
                    ev_id, first, (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(), now, seed.ops["rep_a"],
                )
            # Active reservation blocks reassignment.
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO contact_reservations (id, organization_id, entity_type, entity_id, operator_id, phone_key, status, acquired_at, expires_at, purpose)
                    VALUES ($1,$2,'agent',$3,$4,$5,'active',$6,$7,'campaign')
                    """,
                    str(uuid.uuid4()), seed.org_a, first, seed.ops["rep_a"], p[0], now,
                    (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
                )
            blocked = await inv.reassign_allocations(
                current_user=admin, domain="agent", entity_ids=[first],
                target_operator_id=seed.ops["rep_a2"], transfer_commitments=True,
            )
            assert blocked["reassigned_count"] == 0
            assert blocked["skipped"][0]["reason"] == "active_call_or_reservation"
            async with pool.acquire() as c:
                await c.execute("DELETE FROM contact_reservations WHERE entity_id=$1 AND status='active'", first)

            moved = await inv.reassign_allocations(
                current_user=admin, domain="agent", entity_ids=[first],
                target_operator_id=seed.ops["rep_a2"], transfer_commitments=True,
                reason="Territory coverage",
            )
            assert moved["reassigned_count"] == 1
            assert moved["transferred"] == {"events": 1, "callbacks": 1, "conversations": 1}
            async with pool.acquire() as c:
                owner = await c.fetchval("SELECT owner_operator_id FROM agents WHERE id=$1", first)
                assert owner == seed.ops["rep_a2"]
                states = await c.fetch("SELECT state FROM work_allocations WHERE entity_type='agent' AND entity_id=$1 ORDER BY allocated_at", first)
                assert [r["state"] for r in states] == ["reassigned", "active"]
                assert await c.fetchval("SELECT assigned_operator_id FROM communication_obligations WHERE id=$1", cb_id) == seed.ops["rep_a2"]
                assert await c.fetchval("SELECT assigned_operator_id FROM sms_conversations WHERE id=$1", conv_id) == seed.ops["rep_a2"]
                assert await c.fetchval("SELECT assigned_operator_id FROM events WHERE id=$1", ev_id) == seed.ops["rep_a2"]

            # Balanced distribution: 5 contacts across two reps -> 3 + 2.
            balanced = await inv.allocate_balanced(
                current_user=admin, domain="agent", campaign_id=cid, count=5,
                target_operator_ids=[seed.ops["rep_a"], seed.ops["rep_a2"]],
                idempotency_key="bal-1",
            )
            assert balanced["allocated_count"] == 5
            assert [b["allocated_count"] for b in balanced["batches"]] == [3, 2]
            assert balanced["batches"][0]["contact_ids"] or balanced["batches"][1]["contact_ids"]

            # Continuous allocation: disabled/bounded/self-only.
            async with pool.acquire() as c:
                await c.execute("UPDATE organizations SET continuous_allocation_enabled=1, continuous_allocation_batch_size=2 WHERE id=$1", seed.org_a)
            with pytest.raises(InventoryValidationError):
                await inv.allocate(current_user=rep, domain="agent", campaign_id=cid, count=3, method="continuous_pull")
            cont = await inv.allocate(current_user=rep, domain="agent", campaign_id=cid, count=2, method="continuous_pull")
            assert cont["allocated_count"] == 2
            with pytest.raises(InventoryForbiddenError):
                await inv.allocate(
                    current_user=admin, domain="agent", campaign_id=cid, count=1,
                    target_operator_id=seed.ops["rep_a"], method="continuous_pull",
                )

            # Workload and inactive-owner attention.
            workload = await inv.workload_summary(current_user=admin, domain="agent")
            assert workload["total"] >= 2
            assert workload["totals"]["total_owned"] > 0
            async with pool.acquire() as c:
                await c.execute("UPDATE operators SET is_active=0 WHERE id=$1", seed.ops["rep_a"])
            attention = await inv.list_needs_attention(current_user=admin, domain="agent")
            assert attention["total"] > 0
            assert any(i["id"] in ids for i in attention["items"])

            # Deactivation return helper returns only untouched allocations for rep_a.
            returned = await inv.return_untouched_for_operator(
                current_user=admin, operator_id=seed.ops["rep_a"], domain="agent",
            )
            assert returned["returned_count"] > 0
            async with pool.acquire() as c:
                remaining = await c.fetchval(
                    "SELECT COUNT(*) FROM work_allocations WHERE entity_type='agent' AND allocated_to_operator_id=$1 AND state='active'",
                    seed.ops["rep_a"],
                )
                assert remaining == 0
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
