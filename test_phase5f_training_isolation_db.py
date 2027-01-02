"""
backend/test_phase5f_training_isolation_db.py

Targeted real-PostgreSQL regressions for Phase 5F.1B.5 training isolation:

- Training sandbox identities cannot list/read/modify shared public-pool
  buyers or other organizations' buyers.
- Legitimate real organizations still see the shared public pool, and public
  buyer signup still creates a confirmed shared-pool buyer.
- Training identities cannot claim or attach memberships to shared/live
  company campaign lists, but DBA Academy still receives sandbox equivalents
  for its required training lists.
"""

from __future__ import annotations

import asyncio

import pytest

from buyers.service import BuyerListInvalidError, BuyerService
from core.demo import DEMO_ORG_ID, shared_org_visible
from core.training import training_org_id
from db import training_seed
from lists.memberships import add_membership
from lists.service import ListClaimService, ListNotFoundError
from test_phase2_communication_db import Fixture, _connect


def _run(coro):
    return asyncio.run(coro)


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _ConnPool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)

    async def fetchrow(self, query, *params):
        return await self.conn.fetchrow(query, *params)

    async def fetch(self, query, *params):
        return await self.conn.fetch(query, *params)

    async def fetchval(self, query, *params):
        return await self.conn.fetchval(query, *params)

    async def execute(self, query, *params):
        return await self.conn.execute(query, *params)

    async def executemany(self, query, args):
        for params in args:
            await self.conn.execute(query, *params)


async def _add_org(conn, org_id: str, name: str) -> None:
    await conn.execute(
        "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
        "VALUES ($1,$2,'2026-01-01T00:00:00+00:00',1,0) ON CONFLICT (id) DO NOTHING",
        org_id,
        name,
    )


async def _add_operator(conn, op_id: str, username: str, org_id: str) -> None:
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls
        ) VALUES ($1,$2,'x','2026-01-01T00:00:00+00:00','Train','Tester',
                  'employee',$3,1,1,1,1,0)
        """,
        op_id,
        username,
        org_id,
    )


async def _add_buyer(
    conn,
    buyer_id: str,
    *,
    org_id: str | None,
    full_name: str,
    source: str = "manual",
    acquisition_method: str | None = None,
    acquired_by_operator_id: str | None = None,
    origin_lead_id: str | None = None,
    list_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, email, source, created_at,
            updated_at, list_id, relationship_status, do_not_contact,
            acquisition_method, acquired_by_operator_id, origin_lead_id
        ) VALUES ($1,$2,$3,$4,$5,$6,'2026-01-01T00:00:00+00:00',
                  '2026-01-01T00:00:00+00:00',$7,'Cold',0,$8,$9,$10)
        """,
        buyer_id,
        org_id,
        full_name,
        f"615555{abs(hash(buyer_id)) % 10000:04d}",
        f"{buyer_id}@example.test",
        source,
        list_id,
        acquisition_method,
        acquired_by_operator_id,
        origin_lead_id,
    )


def test_training_and_demo_shared_visibility_helpers():
    training_org = training_org_id("op-employee")
    assert shared_org_visible(training_org) is False
    assert shared_org_visible(DEMO_ORG_ID) is False
    assert shared_org_visible("org-driven-by-assets") is True
    assert shared_org_visible(None) is True


def test_training_cannot_read_or_modify_shared_pool_buyers_but_real_org_can():
    async def run():
        conn = await _connect()
        tx = conn.transaction()
        await tx.start()
        try:
            fx = await Fixture(conn).setup()
            training_org = training_org_id(f"op-{fx.tag}")
            await _add_org(conn, training_org, "Training Sandbox")
            await _add_operator(
                conn, f"op-train-{fx.tag}", f"train-{fx.tag}", training_org
            )

            shared_buyer = await fx.add_buyer("shared-public", org=None)
            await conn.execute(
                """
                UPDATE buyers
                SET source='public_form',
                    acquisition_method='website_registration',
                    acquisition_source='Driven By Assets'
                WHERE id=$1
                """,
                shared_buyer,
            )
            company_buyer = await fx.add_buyer("company", org=fx.org_id)
            sandbox_buyer = await fx.add_buyer("sandbox", org=training_org)

            service = BuyerService(_ConnPool(conn))

            # Training sandbox only sees its own buyer.
            rows, total = await service.list_buyers(organization_id=training_org)
            assert total == 1
            assert {row["id"] for row in rows} == {sandbox_buyer}

            # Shared pool and other-company buyers are invisible to training.
            assert (
                await service.get_buyer_by_id(shared_buyer, organization_id=training_org)
                is None
            )
            assert (
                await service.get_buyer_by_id(company_buyer, organization_id=training_org)
                is None
            )
            assert (
                await service.get_buyer_by_id(sandbox_buyer, organization_id=training_org)
                is not None
            )

            # Writes against the shared buyer are denied and leave it unchanged.
            assert (
                await service.update_buyer(
                    shared_buyer,
                    {"full_name": "Compromised"},
                    organization_id=training_org,
                )
                is None
            )
            assert (
                await service.soft_delete_buyer(shared_buyer, organization_id=training_org)
                is False
            )
            assert (
                await service.record_no_answer(shared_buyer, organization_id=training_org)
                is None
            )
            with pytest.raises(BuyerListInvalidError):
                await service.move_buyer(
                    shared_buyer,
                    fx.list_id,
                    organization_id=training_org,
                )
            sandbox_buyer_list = f"sandbox-buyer-list-{fx.tag}"
            await conn.execute(
                "INSERT INTO campaign_lists "
                "(id, name, created_at, organization_id, list_type, is_buyer_list) "
                "VALUES ($1,$2,'2026-01-01T00:00:00+00:00',$3,'BUYER',1)",
                sandbox_buyer_list,
                "Training Buyer List",
                training_org,
            )
            assert (
                await service.move_buyer(
                    shared_buyer,
                    sandbox_buyer_list,
                    organization_id=training_org,
                )
                is None
            )
            shared_row = await conn.fetchrow(
                "SELECT full_name, deleted_at, no_answer_count, list_id "
                "FROM buyers WHERE id=$1",
                shared_buyer,
            )
            assert shared_row["full_name"] == "Buyer shared-public"
            assert shared_row["deleted_at"] is None
            assert shared_row["no_answer_count"] == 0
            assert shared_row["list_id"] == fx.list_id

            # Legitimate company access to the shared public pool is preserved.
            real_rows, real_total = await service.list_buyers(
                organization_id=fx.org_id
            )
            assert shared_buyer in {row["id"] for row in real_rows}
            assert company_buyer in {row["id"] for row in real_rows}
            assert sandbox_buyer not in {row["id"] for row in real_rows}
            assert (
                await service.get_buyer_by_id(shared_buyer, organization_id=fx.org_id)
                is not None
            )

            # Public buyer signup still creates a NULL-org confirmed shared buyer.
            created = await service.create_buyer(
                full_name="Public Signup",
                phone="6155550199",
                email=f"public-signup-{fx.tag}@example.test",
                markets=[],
                source="public_form",
                organization_id=None,
                acquisition_method="website_registration",
                acquisition_source="Driven By Assets",
                acquisition_evidence_key=f"buyer-signup:{fx.tag}",
            )
            assert created["organization_id"] is None
            assert created["source"] == "public_form"
            # The new shared buyer is still invisible to training, visible to company.
            assert (
                await service.get_buyer_by_id(created["id"], organization_id=training_org)
                is None
            )
            assert (
                await service.get_buyer_by_id(created["id"], organization_id=fx.org_id)
                is not None
            )
        finally:
            await tx.rollback()
            await conn.close()

    _run(run())


def test_training_and_demo_cannot_claim_shared_or_foreign_campaign_lists():
    scheme = ListClaimService.__new__(ListClaimService)  # static-only helper use
    training_user = {"role": "employee", "organization_id": training_org_id("op-1")}
    demo_user = {"role": "employee", "organization_id": DEMO_ORG_ID}
    real_user = {"role": "employee", "organization_id": "org-real-1"}

    shared_system = {"id": "agent-no-answer-list", "organization_id": None}
    foreign_list = {"id": "list-foreign", "organization_id": "org-real-2"}
    own_list = {"id": "list-own", "organization_id": "org-real-1"}

    for user in (training_user, demo_user):
        with pytest.raises(ListNotFoundError):
            scheme._check_tenant_scope(shared_system, user)
        with pytest.raises(ListNotFoundError):
            scheme._check_tenant_scope(foreign_list, user)
    scheme._check_tenant_scope(shared_system, real_user)
    scheme._check_tenant_scope(own_list, real_user)


def test_training_cannot_attach_memberships_to_shared_or_live_company_lists():
    async def run():
        conn = await _connect()
        tx = conn.transaction()
        await tx.start()
        try:
            fx = await Fixture(conn).setup()
            training_org = training_org_id(f"op-{fx.tag}")
            await _add_org(conn, training_org, "Training Sandbox")
            await _add_operator(
                conn, f"op-train-{fx.tag}", f"train-{fx.tag}", training_org
            )
            sandbox_agent = await fx.add_agent("sandbox", org=training_org)
            company_agent = await fx.add_agent("company", org=fx.org_id)
            company_agent_list = f"company-agent-list-{fx.tag}"
            await conn.execute(
                "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
                "VALUES ($1,$2,'2026-01-01T00:00:00+00:00',$3,'AGENT')",
                company_agent_list,
                "Company Agent Campaign",
                fx.org_id,
            )

            shared_list = f"shared-list-{fx.tag}"
            await conn.execute(
                "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
                "VALUES ($1,$2,'2026-01-01T00:00:00+00:00',NULL,'AGENT')",
                shared_list,
                "Shared Legacy Campaign",
            )

            # Training cannot attach sandbox contacts to a shared list.
            assert (
                await add_membership(
                    conn,
                    entity_type="agent",
                    entity_id=sandbox_agent,
                    campaign_list_id=shared_list,
                    organization_id=training_org,
                    actor_operator_id=f"op-train-{fx.tag}",
                )
                is None
            )
            # Training cannot attach contacts to a live company campaign list.
            assert (
                await add_membership(
                    conn,
                    entity_type="agent",
                    entity_id=sandbox_agent,
                    campaign_list_id=company_agent_list,
                    organization_id=training_org,
                    actor_operator_id=f"op-train-{fx.tag}",
                )
                is None
            )
            # Training cannot insert membership rows for company contacts either.
            assert (
                await add_membership(
                    conn,
                    entity_type="agent",
                    entity_id=company_agent,
                    campaign_list_id=shared_list,
                    organization_id=training_org,
                    actor_operator_id=f"op-train-{fx.tag}",
                )
                is None
            )
            # Training can still work with its own sandbox list.
            sandbox_list = f"sandbox-list-{fx.tag}"
            await conn.execute(
                "INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type) "
                "VALUES ($1,$2,'2026-01-01T00:00:00+00:00',$3,'AGENT')",
                sandbox_list,
                "Training Sandbox List",
                training_org,
            )
            membership_id = await add_membership(
                conn,
                entity_type="agent",
                entity_id=sandbox_agent,
                campaign_list_id=sandbox_list,
                organization_id=training_org,
                actor_operator_id=f"op-train-{fx.tag}",
            )
            assert membership_id is not None
            # Live company list membership still works for the real company.
            company_membership = await add_membership(
                conn,
                entity_type="agent",
                entity_id=company_agent,
                campaign_list_id=company_agent_list,
                organization_id=fx.org_id,
                actor_operator_id=fx.operator_ids["admin"],
            )
            assert company_membership is not None
        finally:
            await tx.rollback()
            await conn.close()

    _run(run())


def test_academy_sandbox_retains_training_list_equivalents_without_shared_system_lists():
    async def run():
        conn = await _connect()
        tx = conn.transaction()
        await tx.start()
        try:
            fx = await Fixture(conn).setup()
            operator_id = f"academy-op-{fx.tag}"
            await _add_operator(
                conn, operator_id, f"academy-{fx.tag}", fx.org_id
            )
            env = await training_seed.ensure_training_environment(
                conn, operator_id, fx.org_id
            )
            sandbox_org = training_org_id(operator_id)
            assert env["sandbox_organization_id"] == sandbox_org

            snapshot = await training_seed.get_sandbox_snapshot(
                conn, operator_id, sandbox_org, env.get("state")
            )
            expected_keys = {key for key, _name, _type in training_seed.SANDBOX_LISTS}
            assert {item["key"] for item in snapshot["lists"]} == expected_keys
            # Sandbox equivalents are owned by the sandbox org, not shared NULL-org.
            list_ids = [item["id"] for item in snapshot["lists"]]
            shared_count = await conn.fetchval(
                "SELECT COUNT(*) FROM campaign_lists "
                "WHERE id = ANY($1::TEXT[]) AND organization_id IS NULL",
                list_ids,
            )
            assert shared_count == 0
            owned_count = await conn.fetchval(
                "SELECT COUNT(*) FROM campaign_lists "
                "WHERE id = ANY($1::TEXT[]) AND organization_id = $2",
                list_ids,
                sandbox_org,
            )
            assert owned_count == len(expected_keys)
            # Training sandbox buyers/agents/leads are also scoped to the sandbox.
            assert (
                await BuyerService(conn).list_buyers(organization_id=sandbox_org)
                == ([], 0)
            )
        finally:
            await tx.rollback()
            await conn.close()

    _run(run())
