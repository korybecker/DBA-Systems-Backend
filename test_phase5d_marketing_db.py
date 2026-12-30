"""
backend/test_phase5d_marketing_db.py

Focused PostgreSQL/ASGI coverage for Phase 5D.3 disposition ownership,
collaboration, marketing authorization, and dispatch integrity:
- Independent buyer relationship ownership vs disposition responsibility.
- Authorized collaborator participation and actual-actor attribution.
- Unauthorized/cross-org rejection and deal-scoped vs directory restrictions.
- Marketing preparation without approval authority; explicit self-approval.
- Scoped manager oversight and live permission revocation.
- Stale approval invalidation after material changes and blocked dispatch.
- Premature marketing prevention and queued blast preservation.
- Duplicate/idempotent dispatch protection with mocked provider.
- Feature-disabled legacy compatibility.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest

from buyers import tasks as buyer_tasks
from buyers.service import BuyerBlastStateError, BuyerService
from deals.service import DealForbiddenError, DealService
from deal_workflow.marketing_access import (
    MarketingAccessError,
    require_marketing_action,
)
from deal_workflow.schemas import (
    CollaboratorAddRequest,
    ManagerResponsibilityAssignRequest,
)
from deal_workflow.service import DealWorkflowService
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_release_db import _insert_blast, _make_deal, _set_caps
from test_phase5d_responsibilities_db import _add_operator, _rows


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _user(fx: Fixture, name: str, **caps) -> dict:
    user = fx.user(name)
    user.update(caps)
    return user


class _FakeResend:
    def __init__(self, fail: bool = False):
        self.sent: list[dict] = []
        self.fail = fail

    async def send_html(self, **kwargs):
        if self.fail:
            raise RuntimeError("provider timeout")
        self.sent.append(kwargs)
        return {"id": f"msg-{uuid.uuid4().hex[:6]}"}


async def _insert_foreign_org_op(conn, fx: Fixture, name: str) -> str:
    org_id = f"org-foreign-{fx.tag}"
    await conn.execute(
        "INSERT INTO organizations (id, name, created_at, is_approved) VALUES ($1,$2,$3,1)",
        org_id, f"Foreign {fx.tag}", _iso(),
    )
    op_id = f"op-{name}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls
        ) VALUES ($1,$2,'x',$3,$4,'Foreign','employee',$5,1,1,1,1,1)
        """,
        op_id, f"{name}-{fx.tag}", _iso(), name.title(), org_id,
    )
    await _set_caps(
        conn, op_id, can_manage_dispositions=1,
        can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
    )
    user = {
        "sub": f"{name}-{fx.tag}", "username": f"{name}-{fx.tag}",
        "operator_id": op_id, "role": "employee", "organization_id": org_id,
        "prospect_dialer_access": True, "agent_dialer_access": True,
        "buyer_dialer_access": True, "receives_inbound_calls": True,
    }
    return user


async def _marketing_ready_deal(
    conn, fx: Fixture, suffix: str, *, lead_owner: str, opp_owner: str,
    price_cents: int = 12000000, recipient_count: int = 1,
    status: str = "awaiting_approval",
):
    deal_id, lead_id = await _make_deal(
        conn, fx, suffix, lead_owner=lead_owner, opportunity_owner=opp_owner,
        released=True,
    )
    buyer_id = await fx.add_buyer(suffix, owner=lead_owner)
    email = f"buyer-{suffix}-{fx.tag}@example.test"
    await conn.execute(
        "UPDATE buyers SET email = $1 WHERE id = $2", email, buyer_id,
    )
    blast_id, dist_id = await _insert_blast(
        conn, fx, lead_id=lead_id, org=fx.org_id,
        price_cents=price_cents, status=status,
        recipient_count=recipient_count,
    )
    if recipient_count > 0:
        await conn.execute(
            """
            INSERT INTO blast_recipients (id, blast_id, buyer_id, email, status)
            VALUES ($1,$2,$3,$4,'queued')
            """,
            str(uuid.uuid4()), blast_id, buyer_id, email,
        )
    return deal_id, lead_id, buyer_id, blast_id, dist_id


def test_disposition_collaboration_buyer_independence_and_deal_scoped_access(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            rep_a = await _add_operator(conn, fx, "owner", manager_id=mgr)
            rep_b = await _add_operator(conn, fx, "buyerowner", manager_id=mgr)
            rep_c = await _add_operator(conn, fx, "collab", manager_id=mgr)
            rep_d = await _add_operator(conn, fx, "outsider", manager_id=mgr)
            for op in (rep_a, rep_b, rep_c, rep_d, mgr):
                await _set_caps(
                    conn, op, can_manage_dispositions=1,
                    can_prepare_buyer_marketing=1,
                )
            # Owner has no directory/dialer privileges; deal-scoped only.
            await _set_caps(
                conn, rep_a, prospect_dialer_access=0, buyer_dialer_access=0,
            )
            await _set_caps(
                conn, rep_c, prospect_dialer_access=0, buyer_dialer_access=0,
            )
            deal_id, lead_id = await _make_deal(
                conn, fx, "own1", lead_owner=rep_b, opportunity_owner=rep_b,
                released=True,
            )
            svc = DealWorkflowService(conn)
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="Dispo"),
                fx.user("mgr"),
            )
            added = await svc.add_collaborator(
                deal_id, CollaboratorAddRequest(operator_id=rep_c), fx.user("owner"),
            )
            assert added["collaborator"]["operator_id"] == rep_c

            # Ownership independence: buyer owner + acquisition owners unchanged.
            deal = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal["ready_for_dispositions_at"] is not None
            lead = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id))
            assert lead["assigned_representative_id"] == rep_b
            assert lead["opportunity_owner_operator_id"] == rep_b
            buyer_id = await fx.add_buyer("own1b", owner=rep_b)
            row = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer_id))
            assert row["assigned_representative_id"] == rep_b

            # Prepare authority for owner and collaborator; not buyer owner or outsider.
            for user in (fx.user("owner"), fx.user("collab")):
                access = await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=user, action="prepare",
                )
                assert access["can_prepare"] is True
                assert access["can_approve"] is False
            for name in ("buyerowner", "outsider"):
                with pytest.raises(MarketingAccessError) as exc:
                    await require_marketing_action(
                        conn, lead_id=lead_id, organization_id=fx.org_id,
                        current_user=fx.user(name), action="prepare",
                    )
                assert exc.value.status_code == 403
            with pytest.raises(MarketingAccessError):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=fx.user("owner"), action="approve",
                )
            foreign = await _insert_foreign_org_op(conn, fx, "foreign")
            with pytest.raises(MarketingAccessError) as exc:
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=foreign, action="prepare",
                )
            assert exc.value.status_code == 404

            # Deal-scoped access works without buyer directory privileges.
            deal_svc = DealService(conn)
            owner_view = await deal_svc.get_deal_by_lead(
                fx.org_id, lead_id,
                current_user=_user(
                    fx, "owner", can_manage_dispositions=True,
                    prospect_dialer_access=False, buyer_dialer_access=False,
                ),
            )
            assert owner_view["permissions"]["can_read"] is True
            assert owner_view["permissions"]["can_manage_engagements"] is True
            assert owner_view["permissions"]["can_view_buyer_details"] is True
            with pytest.raises(DealForbiddenError):
                await deal_svc.list_buyer_options(
                    fx.org_id,
                    current_user=_user(
                        fx, "owner", can_manage_dispositions=True,
                        prospect_dialer_access=False, buyer_dialer_access=False,
                    ),
                )
            with pytest.raises(DealForbiddenError):
                await deal_svc.get_deal_by_lead(
                    fx.org_id, lead_id, current_user=fx.user("outsider"),
                )

            # Collaborator negotiates and selects buyer; actual actor audited.
            from deals.schemas import BuyerEngagementCreateRequest
            created = await deal_svc.create_engagement(
                fx.org_id, lead_id,
                BuyerEngagementCreateRequest(buyer_id=buyer_id, status="selected"),
                rep_c,
                current_user=_user(fx, "collab", can_manage_dispositions=True),
            )
            assert created["deal"]["assignment_buyer_id"] == buyer_id
            buyer_row = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer_id))
            assert buyer_row["assigned_representative_id"] == rep_b
            events = await _rows(
                conn,
                "SELECT actor_operator_id, performed_by_operator_id, event_type "
                "FROM deal_events WHERE deal_id=$1 AND event_type='buyer_engagement_created'",
                deal_id,
            )
            assert events and events[0]["actor_operator_id"] == rep_c
            assert events[0]["performed_by_operator_id"] == rep_c
            eng = dict(await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE deal_id=$1", deal_id,
            ))
            assert eng["created_by_operator_id"] == rep_c
            # Outsider cannot manage engagements.
            from deals.schemas import BuyerEngagementUpdateRequest
            with pytest.raises(DealForbiddenError):
                await deal_svc.update_engagement(
                    fx.org_id, eng["id"],
                    BuyerEngagementUpdateRequest(status="not_selected"),
                    rep_d,
                    current_user=_user(fx, "outsider", can_manage_dispositions=True),
                )
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_prepare_selfapproval_stale_concurrency_and_live_revocation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            rep_a = await _add_operator(conn, fx, "prep", manager_id=mgr)
            await _set_caps(
                conn, rep_a, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1,
            )
            await _set_caps(conn, mgr, can_manage_dispositions=1)
            deal_id, lead_id, _buyer, blast_id, _dist = await _marketing_ready_deal(
                conn, fx, "mk1", lead_owner=rep_a, opp_owner=rep_a,
            )
            svc = DealWorkflowService(conn)
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="Dispo"),
                fx.user("mgr"),
            )
            buyer_svc = BuyerService(conn)

            # Preparation without approval authority: preview works, approve denied.
            preview = await buyer_svc.preview_blast(blast_id, organization_id=fx.org_id)
            assert preview["marketing_readiness"]["ready"] is True
            assert preview["can_approve"] is True
            with pytest.raises(MarketingAccessError):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=fx.user("prep"), action="approve",
                )
            # Scoped manager with preparation capability can prepare but not approve.
            await _set_caps(conn, mgr, can_prepare_buyer_marketing=1)
            mgr_access = await require_marketing_action(
                conn, lead_id=lead_id, organization_id=fx.org_id,
                current_user=fx.user("mgr"), action="prepare",
            )
            assert mgr_access["is_manager_in_scope"] is True
            with pytest.raises(MarketingAccessError):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=fx.user("mgr"), action="approve",
                )
            # Manager outside team scope cannot prepare.
            mgr2 = await _add_operator(conn, fx, "mgr2", role="manager")
            await _set_caps(
                conn, mgr2, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            with pytest.raises(MarketingAccessError):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=fx.user("mgr2"), action="prepare",
                )

            # Explicit self-approval: grant approval capability to preparer.
            await _set_caps(conn, rep_a, can_approve_buyer_marketing=1)
            await require_marketing_action(
                conn, lead_id=lead_id, organization_id=fx.org_id,
                current_user=fx.user("prep"), action="approve",
            )
            approved = await buyer_svc.approve_blast(
                blast_id, organization_id=fx.org_id, background_tasks=None,
                actor_id=rep_a, preview_hash=preview["preview_hash"],
            )
            assert approved["status"] == "pending"
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["approved_by"] == rep_a

            # Duplicate approval is rejected (CAS idempotency).
            with pytest.raises(BuyerBlastStateError):
                await buyer_svc.approve_blast(
                    blast_id, organization_id=fx.org_id, background_tasks=None,
                    actor_id=rep_a, preview_hash=preview["preview_hash"],
                )

            # Material change after approval blocks stale dispatch.
            await conn.execute(
                "UPDATE deals SET acquisition_purchase_price_cents = 10100000, updated_at=$1 WHERE id=$2",
                _iso(), deal_id,
            )
            fake = _FakeResend()
            monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake)
            await buyer_tasks._process(blast_id, conn=conn)
            assert fake.sent == []
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "awaiting_approval"
            assert "invalidated" in (row["error"] or "").lower()

            # Fresh preview + approval, then live approval permission revocation
            # blocks dispatch before sending.
            preview = await buyer_svc.preview_blast(blast_id, organization_id=fx.org_id)
            await buyer_svc.approve_blast(
                blast_id, organization_id=fx.org_id, background_tasks=None,
                actor_id=rep_a, preview_hash=preview["preview_hash"],
            )
            await _set_caps(conn, rep_a, can_approve_buyer_marketing=0)
            fake = _FakeResend()
            monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake)
            await buyer_tasks._process(blast_id, conn=conn)
            assert fake.sent == []
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "awaiting_approval"
            assert "revoked" in (row["error"] or "").lower()

            # Re-grant and dispatch exactly once with mocked provider; second
            # processing run is a no-op (no duplicate send).
            await _set_caps(conn, rep_a, can_approve_buyer_marketing=1)
            preview = await buyer_svc.preview_blast(blast_id, organization_id=fx.org_id)
            await buyer_svc.approve_blast(
                blast_id, organization_id=fx.org_id, background_tasks=None,
                actor_id=rep_a, preview_hash=preview["preview_hash"],
            )
            fake = _FakeResend()
            monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake)
            await buyer_tasks._process(blast_id, conn=conn)
            await buyer_tasks._process(blast_id, conn=conn)
            assert len(fake.sent) == 1
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "completed"
            assert row["sent_count"] == 1
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_premature_marketing_queued_preservation_and_feature_disabled_router(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = await _add_operator(conn, fx, "prem")
            rep_b = await _add_operator(conn, fx, "bystander")
            await _set_caps(
                conn, rep_a, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            deal_id, lead_id = await _make_deal(
                conn, fx, "prem1", lead_owner=rep_a, opportunity_owner=rep_a,
                released=False,
            )
            await conn.execute(
                """
                INSERT INTO deal_responsibilities (
                    id, organization_id, deal_id, lead_id, department, operator_id,
                    assignment_source, assigned_by_operator_id, assigned_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'dispositions',$5,'manager_assignment',$6,$7,$7,$7)
                """,
                str(uuid.uuid4()), fx.org_id, deal_id, lead_id, rep_a, rep_a, _iso(),
            )
            blast_id, _dist = await _insert_blast(
                conn, fx, lead_id=lead_id, org=fx.org_id, price_cents=12000000,
            )
            buyer_svc = BuyerService(conn)
            monkeypatch.setenv("PHASE5D_ENABLED", "true")
            with pytest.raises(BuyerBlastStateError):
                await buyer_svc.approve_blast(
                    blast_id, organization_id=fx.org_id, background_tasks=None,
                    actor_id=rep_a,
                )
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "awaiting_approval"
            assert row["sent_count"] == 0

            # ASGI route authorization: unauthorized 403, participant allowed.
            import httpx
            from fastapi import FastAPI
            from core.deps import get_current_user
            from buyers.router import router as buyers_router

            holder = {"user": fx.user("bystander")}
            app = FastAPI()
            app.state.db = conn
            app.include_router(buyers_router)
            app.dependency_overrides[get_current_user] = lambda: holder["user"]
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                r = await client.get(f"/api/buyers/distributions/{lead_id}")
                assert r.status_code == 403
                assert r.json()["detail"]["type"].endswith("/forbidden")
                r = await client.post(
                    f"/api/buyers/blasts/{blast_id}/approve", json={},
                )
                assert r.status_code == 403
                holder["user"] = fx.user("prem")
                r = await client.get(f"/api/buyers/distributions/{lead_id}")
                assert r.status_code == 200
                r = await client.get(f"/api/buyers/blasts/{blast_id}/preview")
                assert r.status_code == 200
                body = r.json()
                assert body["marketing_readiness"]["ready"] is False
                assert body["can_approve"] is False
                r = await client.get(f"/api/buyers/marketing/{lead_id}/overview")
                assert r.status_code == 200
                overview = r.json()
                assert overview["permissions"]["can_prepare"] is True
                assert overview["permissions"]["can_approve"] is True
                assert overview["blast"]["id"] == blast_id
                assert overview["preview"]["marketing_readiness"]["ready"] is False

            # Feature disabled: non-admin denied, admin legacy behavior retained.
            monkeypatch.setenv("PHASE5D_ENABLED", "false")
            with pytest.raises(MarketingAccessError) as exc:
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=fx.user("prem"), action="prepare",
                )
            assert exc.value.status_code == 403
            admin = await _add_operator(conn, fx, "adminx", role="admin")
            admin_user = fx.user("adminx")
            holder["user"] = admin_user
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                r = await client.get(f"/api/buyers/distributions/{lead_id}")
                assert r.status_code == 200
            # Queued blast preserved untouched through flag toggling.
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "awaiting_approval"
            assert row["sent_count"] == 0
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
