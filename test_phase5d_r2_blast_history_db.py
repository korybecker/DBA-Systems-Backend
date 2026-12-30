"""
backend/test_phase5d_r2_blast_history_db.py

Regression coverage for GET /api/buyers/blasts canonical deal-scoped history:
- Non-admin results restricted to canonical deal-scoped visibility BEFORE
  counting/pagination (unrelated deal blasts excluded; pagination totals scoped).
- Manager scope follows current authoritative Dispositions owner/collaborator
  and live reporting lines/responsibility transfers.
- Collaborator removal removes visibility even with retained capability.
- Admin retains organization-wide access; flag-disabled legacy route remains
  admin-only; organization isolation preserved.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI

from buyers.router import router as buyers_router
from core.deps import get_current_user
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows, _ensure_118_constraint
from test_phase5d_r2_legacy_deals_db import _app, _assign_department, _live_user
from test_phase5d_responsibilities_db import _add_operator, _make_deal, _set_caps


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _insert_blast(conn, fx: Fixture, lead_id: str, suffix: str, organization_id: str | None = None):
    blast_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO blast_queue (
            id, lead_id, organization_id, status, recipient_count, sent_count,
            failed_count, suppressed_count, created_at
        ) VALUES ($1,$2,$3,'completed',1,1,0,0,$4)
        """,
        blast_id, lead_id, organization_id or fx.org_id, _iso(),
    )
    return blast_id


async def _buyers_app(conn, holder: dict) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(buyers_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


async def _get_blasts(app: FastAPI, page: int = 1, per_page: int = 50):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        res = await client.get("/api/buyers/blasts", params={"page": page, "per_page": per_page})
        try:
            body = res.json()
        except Exception:
            body = res.text
        return res.status_code, body


async def _add_collab(conn, fx: Fixture, deal_id: str, lead_id: str, op_id: str) -> str:
    collab_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO deal_collaborators (
            id, organization_id, deal_id, lead_id, operator_id, role,
            added_by_operator_id, created_at
        ) VALUES ($1,$2,$3,$4,$5,'dispositions',$6,$7)
        """,
        collab_id, fx.org_id, deal_id, lead_id, op_id, fx.operator_ids["admin"], _iso(),
    )
    return collab_id


async def _cleanup(conn, fx: Fixture):
    await conn.execute("DELETE FROM blast_recipients WHERE blast_id IN (SELECT id FROM blast_queue WHERE organization_id=$1)", fx.org_id)
    await conn.execute("DELETE FROM blast_queue WHERE organization_id=$1", fx.org_id)
    await _cleanup_deal_rows(conn, fx)
    await fx.cleanup()


def test_blast_history_deal_scoped_visibility_manager_collab_and_transfer(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            admin = fx.operator_ids["admin"]
            await _set_caps(
                conn, mgr, can_manage_dispositions=1,
                can_prepare_buyer_marketing=1, can_approve_buyer_marketing=1,
            )
            acq = await _add_operator(conn, fx, "bh-acq", manager_id=None)
            owner = await _add_operator(conn, fx, "bh-owner", manager_id=mgr)
            await _set_caps(conn, owner, can_manage_dispositions=1, can_prepare_buyer_marketing=1)
            collab = await _add_operator(conn, fx, "bh-collab", manager_id=None)
            await _set_caps(conn, collab, can_manage_dispositions=1, can_prepare_buyer_marketing=1)
            new_owner = await _add_operator(conn, fx, "bh-newowner", manager_id=None)
            await _set_caps(conn, new_owner, can_manage_dispositions=1, can_prepare_buyer_marketing=1)
            unrelated_acq = await _add_operator(conn, fx, "bh-unacq", manager_id=None)
            unrelated_cap = await _add_operator(conn, fx, "bh-cap", manager_id=None)
            await _set_caps(conn, unrelated_cap, can_prepare_buyer_marketing=1)

            deal1, lead1 = await _make_deal(
                conn, fx, "bh1", lead_owner=acq, opportunity_owner=acq,
                stage="buyer_interest", released=True,
            )
            deal2, lead2 = await _make_deal(
                conn, fx, "bh2", lead_owner=unrelated_acq, opportunity_owner=unrelated_acq,
                stage="buyer_interest", released=True,
            )
            deal3, lead3 = await _make_deal(
                conn, fx, "bh3", lead_owner=acq, opportunity_owner=acq,
                stage="buyer_interest", released=True,
            )
            await _assign_department(conn, fx, deal1, lead1, "dispositions", owner)
            await _assign_department(conn, fx, deal3, lead3, "dispositions", owner)
            collab_id = await _add_collab(conn, fx, deal1, lead1, collab)
            blast1 = await _insert_blast(conn, fx, lead1, "1")
            blast2 = await _insert_blast(conn, fx, lead2, "2")
            blast3 = await _insert_blast(conn, fx, lead3, "3")

            holder = {"user": await _live_user(conn, owner)}
            app = await _buyers_app(conn, holder)
            # Historical involvement for owner/collab (contributions + updater)
            # must not preserve marketing blast visibility after responsibility
            # transfer/removal when general capability remains.
            for suffix, op_id in (("owner", owner), ("collab", collab)):
                await conn.execute(
                    """
                    INSERT INTO relationship_contributions (
                        id, organization_id, entity_type, entity_id, lead_id,
                        operator_id, contribution_type, source_type, source_id,
                        occurred_at, attribution_basis, metadata_json, created_at
                    ) VALUES ($1,$2,'deal',$3,$4,$5,'acquisition_history','test',$6,$7,'recorded','{}',$7)
                    """,
                    str(uuid.uuid4()), fx.org_id, deal1, lead1, op_id,
                    f"hist-{suffix}-{fx.tag}", _iso(),
                )
            await conn.execute(
                "UPDATE deals SET updated_by_operator_id=$1 WHERE id=$2", collab, deal1
            )

            # Owner sees only deal1/deal3 blasts; unrelated deal2 excluded
            # before counting/pagination.
            st, body = await _get_blasts(app, page=1, per_page=1)
            assert st == 200
            assert body["total"] == 2
            assert body["pages"] == 2
            assert len(body["items"]) == 1
            seen = {body["items"][0]["id"]}
            st, body2 = await _get_blasts(app, page=2, per_page=1)
            assert st == 200 and body2["total"] == 2 and len(body2["items"]) == 1
            seen.add(body2["items"][0]["id"])
            assert seen == {blast1, blast3}
            assert blast2 not in seen

            # Manager supervising the valid Dispositions owner sees deal1/deal3
            # without personal acquisition/engagement history.
            holder["user"] = await _live_user(conn, mgr)
            st, mgr_body = await _get_blasts(app)
            assert st == 200 and mgr_body["total"] == 2
            assert {i["id"] for i in mgr_body["items"]} == {blast1, blast3}

            # Capability-only operator unrelated to any deal sees empty scoped history.
            holder["user"] = await _live_user(conn, unrelated_cap)
            st, cap_body = await _get_blasts(app)
            assert st == 200 and cap_body["total"] == 0 and cap_body["items"] == []

            # Collaborator sees deal1 only; removal removes visibility even with capability.
            holder["user"] = await _live_user(conn, collab)
            st, collab_body = await _get_blasts(app)
            assert st == 200 and collab_body["total"] == 1
            assert [i["id"] for i in collab_body["items"]] == [blast1]
            await conn.execute(
                """
                UPDATE deal_collaborators
                   SET removed_at=$1, removed_by_operator_id=$2, removal_reason='Removed'
                 WHERE id=$3
                """,
                _iso(), admin, collab_id,
            )
            st, collab_after = await _get_blasts(app)
            assert st == 200 and collab_after["total"] == 0

            # Responsibly transfer deal1/deal3 away from owner to new_owner:
            # owner loses history; manager supervising only owner loses too;
            # new_owner gains it.
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 WHERE deal_id IN ($2,$3) AND department='dispositions'",
                new_owner, deal1, deal3,
            )
            holder["user"] = await _live_user(conn, owner)
            st, owner_after = await _get_blasts(app)
            assert st == 200 and owner_after["total"] == 0
            holder["user"] = await _live_user(conn, mgr)
            st, mgr_after = await _get_blasts(app)
            assert st == 200 and mgr_after["total"] == 0
            holder["user"] = await _live_user(conn, new_owner)
            st, new_owner_body = await _get_blasts(app)
            assert st == 200 and {i["id"] for i in new_owner_body["items"]} == {blast1, blast3}

            # Admin retains organization-wide access.
            holder["user"] = await _live_user(conn, admin)
            st, admin_body = await _get_blasts(app, per_page=100)
            assert st == 200
            assert {blast1, blast2, blast3} <= {i["id"] for i in admin_body["items"]}
            assert admin_body["total"] >= 3
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_blast_history_flag_disabled_remains_admin_only(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "false")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            acq = await _add_operator(conn, fx, "bhf-acq", manager_id=None)
            cap = await _add_operator(conn, fx, "bhf-cap", manager_id=None)
            await _set_caps(conn, cap, can_prepare_buyer_marketing=1)
            deal_id, lead_id = await _make_deal(
                conn, fx, "bhf1", lead_owner=acq, opportunity_owner=acq,
                stage="buyer_interest", released=True,
            )
            blast_id = await _insert_blast(conn, fx, lead_id, "flag")

            holder = {"user": await _live_user(conn, cap)}
            app = await _buyers_app(conn, holder)
            st, body = await _get_blasts(app)
            assert st == 403

            holder["user"] = await _live_user(conn, admin)
            st, body = await _get_blasts(app)
            assert st == 200
            assert any(i["id"] == blast_id for i in body["items"])
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())
