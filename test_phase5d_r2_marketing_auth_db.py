"""
backend/test_phase5d_r2_marketing_auth_db.py

Phase 5D.4-R2 canonical buyer-marketing authorization coverage:
- Manager supervising a valid Dispositions owner gains marketing authority
  without personal acquisition/engagement history.
- Complete deal-scoped live revalidation immediately before provider work:
  reporting-line change, collaborator removal, responsibility transfer,
  capability/organization/training changes invalidate stale approvals.
- Unauthorized attempts through legacy marketing routes (and stale cached
  capabilities on blast history) are rejected.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone

import httpx
import pytest
from fastapi import FastAPI

from buyers import tasks as buyer_tasks
from buyers.service import BuyerService
from core.deps import get_current_user
from deal_workflow.marketing_access import (
    MarketingAccessError,
    require_marketing_action,
    resolve_marketing_access,
)
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows
from test_phase5d_marketing_db import _FakeResend, _marketing_ready_deal
from test_phase5d_responsibilities_db import _add_operator, _rows, _set_caps

CAP_KEYS = (
    "can_manage_dispositions", "can_prepare_buyer_marketing",
    "can_approve_buyer_marketing", "can_dispatch_assignment_agreements",
    "can_execute_assignment", "can_coordinate_transactions",
    "can_close_transactions", "can_view_deal_financials",
    "can_manage_deal_financials", "can_manage_deal_corrections",
)


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _live_user(conn, operator_id: str) -> dict:
    row = dict(await conn.fetchrow("SELECT * FROM operators WHERE id=$1", operator_id))
    return {
        "sub": row["username"],
        "username": row["username"],
        "operator_id": row["id"],
        "role": row["role"],
        "organization_id": row["organization_id"],
        "prospect_dialer_access": bool(row.get("prospect_dialer_access")),
        "agent_dialer_access": bool(row.get("agent_dialer_access")),
        "buyer_dialer_access": bool(row.get("buyer_dialer_access")),
        "receives_inbound_calls": bool(row.get("receives_inbound_calls")),
        **{key: bool(row.get(key)) for key in CAP_KEYS},
    }


async def _assign_resp(conn, fx: Fixture, deal_id: str, lead_id: str, operator_id: str):
    await conn.execute(
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at,
            created_at, updated_at
        ) VALUES ($1,$2,$3,$4,'dispositions',$5,'manager_assignment',$6,$7,$7,$7)
        """,
        str(uuid.uuid4()), fx.org_id, deal_id, lead_id, operator_id,
        fx.operator_ids["admin"], _iso(),
    )


async def _add_collab(conn, fx: Fixture, deal_id: str, lead_id: str, operator_id: str) -> str:
    collab_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO deal_collaborators (
            id, organization_id, deal_id, lead_id, operator_id, role,
            added_by_operator_id, created_at
        ) VALUES ($1,$2,$3,$4,$5,'dispositions',$6,$7)
        """,
        collab_id, fx.org_id, deal_id, lead_id, operator_id,
        fx.operator_ids["admin"], _iso(),
    )
    return collab_id


async def _fresh_approve(buyer_svc: BuyerService, blast_id: str, org: str, actor_id: str):
    preview = await buyer_svc.preview_blast(blast_id, organization_id=org)
    approved = await buyer_svc.approve_blast(
        blast_id, organization_id=org, background_tasks=None,
        actor_id=actor_id, preview_hash=preview["preview_hash"],
    )
    assert approved["status"] == "pending"
    return preview


def test_manager_oversight_live_revalidation_and_stale_approval_invalidation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            await _set_caps(
                conn, mgr, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            # Acquirer is outside the manager's reporting line, so manager
            # oversight can only arise from the direct-report Dispositions owner.
            acq = await _add_operator(conn, fx, "acq-mk", manager_id=None)
            owner = await _add_operator(conn, fx, "owner-mk", manager_id=mgr)
            await _set_caps(
                conn, owner, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            collab = await _add_operator(conn, fx, "collab-mk", manager_id=None)
            await _set_caps(
                conn, collab, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            other_owner = await _add_operator(conn, fx, "owner2-mk", manager_id=None)
            await _set_caps(conn, other_owner, can_manage_dispositions=1)
            outsider = await _add_operator(conn, fx, "outsider-mk", manager_id=None)

            deal_id, lead_id, _buyer, blast_id, _dist = await _marketing_ready_deal(
                conn, fx, "mk-r2", lead_owner=acq, opp_owner=acq,
            )
            mgr_user = await _live_user(conn, mgr)
            owner_user = await _live_user(conn, owner)
            collab_user = await _live_user(conn, collab)
            buyer_svc = BuyerService(conn)

            # Before a valid dispositions owner exists, manager has no scope.
            with pytest.raises(MarketingAccessError):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=mgr_user, action="approve",
                )
            await _assign_resp(conn, fx, deal_id, lead_id, owner)
            collab_id = await _add_collab(conn, fx, deal_id, lead_id, collab)

            # Manager supervising the valid Dispositions owner has full
            # applicable authorization without personal acquisition/engagement history.
            access = await resolve_marketing_access(
                conn, lead_id=lead_id, organization_id=fx.org_id, current_user=mgr_user,
            )
            assert access["is_manager_in_scope"] is True
            assert access["can_view"] is True
            assert access["can_prepare"] is True
            assert access["can_approve"] is True
            for action in ("view", "prepare", "approve"):
                await require_marketing_action(
                    conn, lead_id=lead_id, organization_id=fx.org_id,
                    current_user=mgr_user, action=action,
                )

            fake = _FakeResend()
            monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake)

            # Manager approval dispatches successfully once; duplicate process
            # does not duplicate a successful send.
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, mgr)
            await buyer_tasks._process(blast_id, conn=conn)
            await buyer_tasks._process(blast_id, conn=conn)
            assert len(fake.sent) == 1
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "completed" and row["sent_count"] == 1

            # Helper to reset completed blast for fresh approval/revalidation.
            async def reset_blast():
                await conn.execute(
                    """
                    UPDATE blast_queue
                       SET status='awaiting_approval', subject=NULL, html_body=NULL,
                           snapshot_json=NULL, attachments_json=NULL,
                           buyer_asking_price_cents=NULL, preview_hash=NULL,
                           approved_by=NULL, approved_at=NULL, started_at=NULL,
                           completed_at=NULL, error=NULL
                     WHERE id=$1
                    """,
                    blast_id,
                )
                await conn.execute(
                    "UPDATE blast_recipients SET status='queued', sent_at=NULL, error=NULL WHERE blast_id=$1",
                    blast_id,
                )

            async def assert_blocked_for(actor_id: str, expected_text: str | None = None):
                fake_case = _FakeResend()
                monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake_case)
                await buyer_tasks._process(blast_id, conn=conn)
                assert fake_case.sent == []
                after = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
                assert after["status"] == "awaiting_approval"
                assert after["approved_by"] is None
                assert "invalidated" in (after["error"] or "").lower()
                if expected_text:
                    assert expected_text in (after["error"] or "").lower()
                return after

            # 1. Manager reporting-line change after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, mgr)
            mgr2 = await _add_operator(conn, fx, "mgr2-mk", role="manager")
            await conn.execute("UPDATE operators SET manager_id=$1 WHERE id=$2", mgr2, owner)
            await assert_blocked_for(mgr)
            await conn.execute("UPDATE operators SET manager_id=$1 WHERE id=$2", mgr, owner)

            # 2. Removal of collaborator access after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, collab)
            await conn.execute(
                "UPDATE deal_collaborators SET removed_at=$1, removed_by_operator_id=$2, removal_reason='Access removed' WHERE id=$3",
                _iso(), fx.operator_ids["admin"], collab_id,
            )
            await assert_blocked_for(collab)
            await conn.execute(
                "UPDATE deal_collaborators SET removed_at=NULL, removed_by_operator_id=NULL, removal_reason=NULL WHERE id=$1",
                collab_id,
            )

            # 3. Responsibility transfer after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, owner)
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 WHERE deal_id=$2 AND department='dispositions'",
                other_owner, deal_id,
            )
            await assert_blocked_for(owner)
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 WHERE deal_id=$2 AND department='dispositions'",
                owner, deal_id,
            )

            # 4. Capability change after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, owner)
            await _set_caps(conn, owner, can_approve_buyer_marketing=0)
            await assert_blocked_for(owner)
            await _set_caps(conn, owner, can_approve_buyer_marketing=1)

            # 5. Organization change after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, owner)
            await conn.execute("UPDATE operators SET organization_id=$1 WHERE id=$2", fx.org2_id, owner)
            await assert_blocked_for(owner)
            await conn.execute("UPDATE operators SET organization_id=$1 WHERE id=$2", fx.org_id, owner)

            # 6. Training restriction after approval.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, owner)
            await _set_caps(
                conn, owner, training_required=1, training_qualified_at=None,
                training_requalification_required=1,
            )
            await assert_blocked_for(owner, "training")
            await _set_caps(
                conn, owner, training_required=0, training_qualified_at=_iso(),
                training_requalification_required=0,
            )

            # Fresh approval dispatches again exactly once with factual outcomes.
            await reset_blast()
            await _fresh_approve(buyer_svc, blast_id, fx.org_id, owner)
            fake_final = _FakeResend()
            monkeypatch.setattr(buyer_tasks, "_resend", lambda: fake_final)
            await buyer_tasks._process(blast_id, conn=conn)
            assert len(fake_final.sent) == 1
            row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert row["status"] == "completed" and row["sent_count"] == 1
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_legacy_marketing_route_authorization_and_live_history_check(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        from buyers.router import router as buyers_router

        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            acq = await _add_operator(conn, fx, "acq-route", manager_id=None)
            owner = await _add_operator(conn, fx, "owner-route", manager_id=mgr)
            await _set_caps(conn, owner, can_manage_dispositions=1, can_prepare_buyer_marketing=1)
            outsider = await _add_operator(conn, fx, "outsider-route", manager_id=None)
            await _set_caps(conn, outsider, can_manage_dispositions=1, can_prepare_buyer_marketing=1)
            cap_only = await _add_operator(conn, fx, "caponly-route", manager_id=None)
            await _set_caps(conn, cap_only, can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1)

            deal_id, lead_id, _buyer, blast_id, _dist = await _marketing_ready_deal(
                conn, fx, "mk-route", lead_owner=acq, opp_owner=acq,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, owner)

            holder = {"user": await _live_user(conn, outsider)}
            app = FastAPI()
            app.state.db = conn
            app.include_router(buyers_router)
            app.dependency_overrides[get_current_user] = lambda: holder["user"]

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # Outsider employee with no deal responsibility: all marketing
                # legacy routes denied (even with strong capabilities).
                for method, path, body in (
                    ("GET", f"/api/buyers/distributions/{lead_id}", None),
                    ("GET", f"/api/buyers/marketing/{lead_id}/overview", None),
                    ("GET", f"/api/buyers/blasts/{blast_id}/preview", None),
                    ("POST", f"/api/buyers/blasts/{blast_id}/approve", {}),
                ):
                    res = await client.request(method, path, json=body)
                    assert res.status_code == 403, (method, path, res.status_code, res.text)

                # Actual dispositions owner authorized on deal-scoped routes.
                holder["user"] = await _live_user(conn, owner)
                res = await client.get(f"/api/buyers/distributions/{lead_id}")
                assert res.status_code == 200
                res = await client.get(f"/api/buyers/marketing/{lead_id}/overview")
                assert res.status_code == 200

                # Blast history uses live capability/org/training, not cached
                # session capability values.
                holder["user"] = await _live_user(conn, cap_only)
                res = await client.get("/api/buyers/blasts")
                assert res.status_code == 200
                cached_user = dict(holder["user"])
                cached_user["can_prepare_buyer_marketing"] = True
                await _set_caps(conn, cap_only, can_prepare_buyer_marketing=0, can_approve_buyer_marketing=0)
                holder["user"] = cached_user
                res = await client.get("/api/buyers/blasts")
                assert res.status_code == 403

                # Training-restricted live operator denied history despite cached flags.
                await _set_caps(
                    conn, cap_only, can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
                    training_required=1, training_qualified_at=None,
                    training_requalification_required=1,
                )
                holder["user"] = cached_user
                res = await client.get("/api/buyers/blasts")
                assert res.status_code == 403
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
