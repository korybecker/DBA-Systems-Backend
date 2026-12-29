"""
backend/test_phase3b_db.py

Targeted PostgreSQL-backed Phase 3B regressions:
- transactional allocation depletion, idempotency, concurrent non-overlap;
- same-rep cap serialization, manager override attribution, untouched returns,
  worked-return rejection, campaign archive;
- duplicate lead import attaches membership/evidence without duplicating.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from inventory.service import (
    InventoryCapError,
    InventoryConflictError,
    InventoryService,
)
from leads.service import insert_leads_into_list


def _user(seed, key):
    role = "admin" if key.startswith("admin") else "employee"
    org = seed.org_b if key.endswith("_b") else seed.org_a
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": role,
        "organization_id": org,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _phones(seed, n=40):
    base = int(seed.tag[:6], 16)
    return [f"+1314555{(base + i * 37) % 10000:04d}" for i in range(1, n + 1)]


async def _campaign(pool, org, cid, *, role="import_inventory", list_type="AGENT"):
    now = datetime.now(timezone.utc).isoformat()
    async with pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO campaign_lists (
                id, name, created_at, organization_id, list_type, campaign_role
            ) VALUES ($1,$2,$3,$4,$5,$6)
            """,
            cid, f"QA {cid}", now, org, list_type, role,
        )
    return cid


async def _cleanup(pool, seed):
    orgs = [seed.org_a, seed.org_b]
    async with pool.acquire() as c:
        await c.execute("DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM allocation_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])", orgs)
        await c.execute("DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])", orgs)
    await seed.cleanup()


def test_allocation_depletion_idempotency_and_concurrent_non_overlap(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-alloc-{seed.tag}"
        try:
            p = _phones(seed, 20)
            ids = [await seed.agent(f"a{i}", p[i], owner=None) for i in range(20)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
            svc = InventoryService(pool)
            rep_a = _user(seed, "rep_a")
            rep_a2 = _user(seed, "rep_a2")
            summary = await svc.get_campaign_summary(domain="agent", campaign_id=cid, organization_id=seed.org_a, current_user=rep_a)
            assert summary["counts"]["available"] == 20
            assert summary["counts"]["unique_total"] == 20

            first = await svc.allocate(
                current_user=rep_a, domain="agent", campaign_id=cid, count=5, idempotency_key="pull-1",
            )
            assert first["allocated_count"] == 5 and not first["idempotent_replay"]
            assert first["remaining_eligible"] == 15
            again = await svc.allocate(
                current_user=rep_a, domain="agent", campaign_id=cid, count=5, idempotency_key="pull-1",
            )
            assert again["idempotent_replay"] is True
            assert again["allocated_count"] == 5
            assert set(again["contact_ids"]) == set(first["contact_ids"])
            summary2 = await svc.get_campaign_summary(domain="agent", campaign_id=cid, organization_id=seed.org_a, current_user=rep_a)
            assert summary2["counts"]["available"] == 15
            assert summary2["counts"]["assigned_unworked_ready"] == 5

            # Two simultaneous requests by different reps never overlap.
            a, b = await asyncio.gather(
                svc.allocate(current_user=rep_a, domain="agent", campaign_id=cid, count=5, idempotency_key="race-a"),
                svc.allocate(current_user=rep_a2, domain="agent", campaign_id=cid, count=5, idempotency_key="race-b"),
            )
            assert a["allocated_count"] == 5 and b["allocated_count"] == 5
            assert set(a["contact_ids"]).isdisjoint(set(b["contact_ids"]))
            assert set(first["contact_ids"]).isdisjoint(set(a["contact_ids"]) | set(b["contact_ids"]))
            summary3 = await svc.get_campaign_summary(domain="agent", campaign_id=cid, organization_id=seed.org_a, current_user=rep_a)
            assert summary3["counts"]["available"] == 5
            assert summary3["counts"]["assigned_unworked_ready"] == 15
            async with pool.acquire() as c:
                owners = await c.fetch(
                    "SELECT id, owner_operator_id FROM agents WHERE id = ANY($1::TEXT[]) AND owner_operator_id IS NOT NULL",
                    ids,
                )
                assert len(owners) == 15
                assert len({r["owner_operator_id"] for r in owners}) == 2
                history = await c.fetchval(
                    "SELECT COUNT(*) FROM relationship_ownership_history WHERE operation_id = ANY($1::TEXT[])",
                    [first["batch_id"], a["batch_id"], b["batch_id"]],
                )
                assert history == 15
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_same_rep_cap_serialization_override_return_and_archive(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        cid = f"camp-cap-{seed.tag}"
        try:
            p = _phones(seed, 14)
            ids = [await seed.agent(f"c{i}", p[i], owner=None) for i in range(12)]
            await _campaign(pool, seed.org_a, cid)
            async with pool.acquire() as c:
                await c.execute("UPDATE agents SET original_campaign_list_id=$2 WHERE id = ANY($1::TEXT[])", ids, cid)
                await c.execute("UPDATE organizations SET default_allocation_cap=5 WHERE id=$1", seed.org_a)
            svc = InventoryService(pool)
            rep = _user(seed, "rep_a")
            admin = _user(seed, "admin_a")
            # Two simultaneous same-rep requests must not exceed the cap.
            r1, r2 = await asyncio.gather(
                svc.allocate(current_user=rep, domain="agent", campaign_id=cid, count=4),
                svc.allocate(current_user=rep, domain="agent", campaign_id=cid, count=4),
            )
            assert r1["allocated_count"] + r2["allocated_count"] == 5
            assert {*r1["contact_ids"], *r2["contact_ids"]}.__len__() == 5
            with pytest.raises(InventoryCapError):
                await svc.allocate(current_user=rep, domain="agent", campaign_id=cid, count=1)

            override = await svc.allocate(
                current_user=admin, domain="agent", campaign_id=cid, count=2,
                target_operator_id=seed.ops["rep_a"], cap_override=7, override_reason="Initial bulk assignment",
            )
            assert override["allocated_count"] == 2 and override["cap_override_applied"] is True
            async with pool.acquire() as c:
                batch = await c.fetchrow("SELECT cap_override, cap_override_reason, cap_override_by_operator_id FROM allocation_batches WHERE id=$1", override["batch_id"])
                assert batch["cap_override"] == 7
                assert batch["cap_override_reason"] == "Initial bulk assignment"
                assert batch["cap_override_by_operator_id"] == seed.ops["admin_a"]

            # Untouched contacts can be returned by their rep; campaign refills.
            all_ids = [*r1["contact_ids"], *r2["contact_ids"], *override["contact_ids"]]
            returned = await svc.return_untouched(
                current_user=rep, domain="agent", entity_ids=all_ids[:2], reason="Too many for today",
            )
            assert returned["returned_count"] == 2
            async with pool.acquire() as c:
                owners = await c.fetch(
                    "SELECT owner_operator_id FROM agents WHERE id = ANY($1::TEXT[])", all_ids[:2]
                )
                assert all(row["owner_operator_id"] is None for row in owners)
                states = await c.fetch(
                    "SELECT state FROM work_allocations WHERE entity_type='agent' AND entity_id = ANY($1::TEXT[]) AND state='returned'",
                    all_ids[:2],
                )
                assert len(states) == 2

            # Worked contacts cannot be returned.
            worked_id = all_ids[2]
            now = datetime.now(timezone.utc).isoformat()
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO call_logs (id, call_sid, agent_id, direction, disposition, created_at)
                    VALUES ($1,$2,$3,'outbound','No Answer',$4)
                    """,
                    str(uuid.uuid4()), f"CA-p3b-{seed.tag}", worked_id, now,
                )
                await c.execute(
                    """
                    INSERT INTO contact_work_state (entity_type, entity_id, organization_id, first_outreach_completed_at,
                        last_completed_attempt_at, last_completed_outcome, no_contact_attempt_count, created_at, updated_at)
                    VALUES ('agent',$1,$2,$3,$3,'no_answer',1,$3,$3)
                    ON CONFLICT (entity_type, entity_id) DO UPDATE SET first_outreach_completed_at=$3
                    """,
                    worked_id, seed.org_a, now,
                )
            skipped = await svc.return_untouched(
                current_user=rep, domain="agent", entity_ids=[worked_id],
            )
            assert skipped["returned_count"] == 0
            assert skipped["skipped"][0]["reason"] == "already_worked_or_not_eligible"

            # Archiving must not orphan available inventory; it becomes
            # allowed once no contacts remain available to pull.
            with pytest.raises(InventoryConflictError):
                await svc.archive_campaign(current_user=admin, campaign_id=cid, domain="agent", reason="QA")
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE agents SET do_not_contact = 1 WHERE original_campaign_list_id=$1 AND owner_operator_id IS NULL",
                    cid,
                )
            archived = await svc.archive_campaign(current_user=admin, campaign_id=cid, domain="agent", reason="QA")
            assert archived["archived_at"] is not None
            with pytest.raises(InventoryConflictError):
                await svc.allocate(current_user=rep, domain="agent", campaign_id=cid, count=1)
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_duplicate_lead_import_attaches_membership_without_duplicate(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            now = datetime.now(timezone.utc).isoformat()
            rows1 = [{
                "address": f"101 {seed.tag} Main St",
                "owner_name": "Owner One",
                "owner_phone": "+13145550101",
                "city": "Nashville", "state": "TN",
            }]
            async with pool.acquire() as conn:
                async with conn.transaction():
                    list_id, created1 = await insert_leads_into_list(
                        conn, list_name=f"Nashville {seed.tag}", organization_id=seed.org_a,
                        is_buyer_list=False, list_type=None, leads_data=rows1,
                    )
            assert len(created1) == 1
            rows2 = [
                {**rows1[0], "owner_phone": "+13145550102"},
                {"address": f"202 {seed.tag} Oak St", "owner_name": "Owner Two",
                 "owner_phone": "+13145550103", "city": "Nashville", "state": "TN"},
            ]
            async with pool.acquire() as conn:
                async with conn.transaction():
                    stats: dict = {}
                    list_id2, created2 = await insert_leads_into_list(
                        conn, list_name="ignored", organization_id=seed.org_a,
                        is_buyer_list=False, list_type=None, leads_data=rows2,
                        target_campaign_list_id=list_id, stats=stats,
                    )
            assert list_id2 == list_id
            assert len(created2) == 1
            assert stats["matched_existing_count"] == 1
            assert stats["created_count"] == 1
            async with pool.acquire() as c:
                lead_count = await c.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE organization_id=$1 AND address LIKE $2", seed.org_a, f"%{seed.tag}%"
                )
                assert lead_count == 2
                first_id = created1[0]
                memberships = await c.fetch(
                    "SELECT campaign_list_id, membership_kind FROM campaign_memberships WHERE entity_type='lead' AND entity_id=$1",
                    first_id,
                )
                assert len(memberships) == 1
                assert memberships[0]["campaign_list_id"] == list_id
                original = await c.fetchval(
                    "SELECT original_campaign_list_id FROM leads WHERE id=$1", first_id
                )
                assert original == list_id
                batch = await c.fetchrow(
                    "SELECT rows_received, created_count, matched_existing_count FROM campaign_import_batches WHERE id=$1",
                    stats["batch_id"],
                )
                assert batch["rows_received"] == 2 and batch["created_count"] == 1 and batch["matched_existing_count"] == 1
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
