"""
backend/test_phase5d_r2_legacy_deals_db.py

Phase 5D.4-R2 coverage for legacy PATCH /api/deals/by-lead/{lead_id}:
- General deal-write cannot bypass Phase 5D disposition management,
  assignment execution evidence, closing, financial, selected-buyer, or
  departmental responsibility requirements.
- Direct ASGI/PostgreSQL requests across restricted employees,
  acquisitions-only employees, dispositions owners, collaborators, TC
  representatives, managers, and administrators.
- Authorized audited corrections and legitimate general edits remain usable;
  Phase 4 behavior is preserved when Phase 5D is disabled.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone

import httpx
import pytest
from fastapi import FastAPI

from core.deps import get_current_user
from deals.router import router as deals_router
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows, _ensure_118_constraint
from test_phase5d_responsibilities_db import _add_operator, _make_deal, _rows, _set_caps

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


def _app(conn, holder: dict) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(deals_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


async def _api(app: FastAPI, method: str, path: str, body: dict | None = None):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        res = await client.request(method, path, json=body)
        try:
            data = res.json()
        except Exception:
            data = res.text
        return res.status_code, data


async def _assign_department(conn, fx: Fixture, deal_id: str, lead_id: str, department: str, op_id: str):
    await conn.execute(
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at,
            created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,'manager_assignment',$7,$8,$8,$8)
        """,
        str(uuid.uuid4()), fx.org_id, deal_id, lead_id, department, op_id,
        fx.operator_ids["admin"], _iso(),
    )


async def _add_collaborator(conn, fx: Fixture, deal_id: str, lead_id: str, op_id: str):
    await conn.execute(
        """
        INSERT INTO deal_collaborators (
            id, organization_id, deal_id, lead_id, operator_id, role,
            added_by_operator_id, created_at
        ) VALUES ($1,$2,$3,$4,$5,'dispositions',$6,$7)
        """,
        str(uuid.uuid4()), fx.org_id, deal_id, lead_id, op_id,
        fx.operator_ids["admin"], _iso(),
    )


async def _add_buyer_engagement(conn, fx: Fixture, suffix: str, deal_id: str, lead_id: str, owner: str):
    buyer_id = await fx.add_buyer(f"r2-{suffix}", owner=owner)
    await conn.execute(
        "UPDATE buyers SET email=$1 WHERE id=$2",
        f"buyer-r2-{suffix}-{fx.tag}@example.test", buyer_id,
    )
    eng_id = f"eng-r2-{suffix}-{fx.tag}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_buyer_engagements (
            id, organization_id, deal_id, lead_id, buyer_id, status,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,'interested',$6,$6,$7,$7)
        """,
        eng_id, fx.org_id, deal_id, lead_id, buyer_id, owner, now,
    )
    return buyer_id, eng_id


async def _cleanup(conn, fx: Fixture):
    await _cleanup_deal_rows(conn, fx)
    await fx.cleanup()


def test_legacy_deal_patch_bypasses_blocked_across_roles(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            admin = fx.operator_ids["admin"]
            await _set_caps(
                conn, mgr, can_manage_dispositions=1, can_close_transactions=1,
                can_manage_deal_financials=1, can_execute_assignment=1,
                can_manage_deal_corrections=1, can_dispatch_assignment_agreements=1,
            )
            acq = await _add_operator(conn, fx, "acq", manager_id=mgr)
            await _set_caps(conn, acq)
            await conn.execute(
                "UPDATE operators SET buyer_dialer_access=0, agent_dialer_access=0 WHERE id=$1",
                acq,
            )
            restricted = await _add_operator(conn, fx, "restricted", manager_id=mgr)
            await _set_caps(conn, restricted)
            await conn.execute(
                """
                UPDATE operators
                   SET prospect_dialer_access=0, agent_dialer_access=0,
                       buyer_dialer_access=0, receives_inbound_calls=0
                 WHERE id=$1
                """,
                restricted,
            )
            dispo = await _add_operator(conn, fx, "dispo", manager_id=mgr)
            await _set_caps(conn, dispo, can_manage_dispositions=1)
            collab = await _add_operator(conn, fx, "collab", manager_id=mgr)
            await _set_caps(conn, collab, can_manage_dispositions=1)
            tc = await _add_operator(conn, fx, "tcrep", manager_id=mgr)
            await _set_caps(conn, tc, can_coordinate_transactions=1, can_close_transactions=1)

            deal_id, lead_id = await _make_deal(
                conn, fx, "legacy1", lead_owner=acq, opportunity_owner=acq,
                closing_coordinator=acq, stage="buyer_interest", released=True,
            )
            await _assign_department(conn, fx, deal_id, lead_id, "dispositions", dispo)
            await _add_collaborator(conn, fx, deal_id, lead_id, collab)
            await _assign_department(conn, fx, deal_id, lead_id, "transaction_coordination", tc)
            buyer_a, eng_a = await _add_buyer_engagement(conn, fx, "a", deal_id, lead_id, acq)
            buyer_b, _eng_b = await _add_buyer_engagement(conn, fx, "b", deal_id, lead_id, acq)

            holder = {"user": await _live_user(conn, acq)}
            app = _app(conn, holder)
            path = f"/api/deals/by-lead/{lead_id}"

            # Restricted employee (no domain access) denied entirely.
            holder["user"] = await _live_user(conn, restricted)
            assert (await _api(app, "GET", path))[0] == 403
            assert (await _api(app, "PATCH", path, {"notes": "blocked"}))[0] == 403

            # Acquisitions-only employee: legitimate note edit allowed, but not
            # disposition/closing/financial/buyer/responsibility bypasses.
            holder["user"] = await _live_user(conn, acq)
            st, body = await _api(app, "PATCH", path, {"notes": "Acq note"})
            assert st == 200 and body["deal"]["notes"] == "Acq note"
            assert (await _api(app, "PATCH", path, {"stage": "assignment_pending"}))[0] == 403
            assert (await _api(app, "PATCH", path, {"transaction_type": "double_close"}))[0] == 403
            assert (await _api(app, "PATCH", path, {"buyer_assignment_price": 150000}))[0] == 403
            assert (await _api(app, "PATCH", path, {"assignment_buyer_id": buyer_a}))[0] == 403
            assert (await _api(app, "PATCH", path, {"closing_coordinator_operator_id": tc}))[0] == 422
            assert (await _api(app, "PATCH", path, {"stage": "assignment_signed"}))[0] == 422
            assert (await _api(app, "PATCH", path, {"assignment_signed_at": _iso()}))[0] == 403
            assert (await _api(app, "POST", path + "/engagements", {"buyer_id": buyer_a}))[0] == 403
            assert (await _api(app, "POST", path + "/receipts", {"amount": 5000}))[0] == 403

            # Dispositions owner: can advance disposition stages and manage
            # selected buyer via current engagement, but not assignment
            # execution, closing, financial, or department reassignment.
            holder["user"] = await _live_user(conn, dispo)
            st, body = await _api(app, "PATCH", path, {"stage": "negotiating"})
            assert st == 200 and body["deal"]["stage"] == "negotiating"
            assert (await _api(app, "PATCH", path, {"stage": "assignment_signed"}))[0] == 422
            assert (await _api(app, "PATCH", path, {"assignment_signed_at": _iso()}))[0] == 403
            assert (await _api(app, "PATCH", path, {"buyer_assignment_price": 150000}))[0] == 403
            assert (await _api(app, "PATCH", path, {"stage": "pending_closing"}))[0] == 403
            assert (await _api(app, "PATCH", path, {"stage": "fell_through"}))[0] == 403
            assert (await _api(app, "PATCH", path, {"closing_coordinator_operator_id": tc}))[0] == 422
            st, body = await _api(app, "PATCH", path, {"assignment_buyer_id": buyer_a})
            assert st == 200 and body["deal"]["assignment_buyer_id"] == buyer_a
            # Buyer change without a current engagement is rejected.
            buyer_c = await fx.add_buyer("r2-c", owner=acq)
            assert (await _api(app, "PATCH", path, {"assignment_buyer_id": buyer_c}))[0] == 422

            # Collaborator can manage disposition stage/buyer but not financial/closing.
            holder["user"] = await _live_user(conn, collab)
            st, body = await _api(app, "PATCH", path, {"stage": "assignment_pending"})
            assert st == 200 and body["deal"]["stage"] == "assignment_pending"
            assert (await _api(app, "PATCH", path, {"buyer_assignment_price": 160000}))[0] == 403
            assert (await _api(app, "PATCH", path, {"stage": "pending_closing"}))[0] == 403

            # TC representative: non-assignment creative deal can progress to
            # closing with explicit closing capability; assignment deal cannot
            # progress without verified execution evidence; financial blocked.
            creative_id, creative_lead = await _make_deal(
                conn, fx, "creative1", lead_owner=acq, opportunity_owner=acq,
                closing_coordinator=tc, stage="buyer_interest", released=True,
            )
            await conn.execute(
                "UPDATE deals SET transaction_type='double_close' WHERE id=$1", creative_id
            )
            holder["user"] = await _live_user(conn, tc)
            st, body = await _api(app, "PATCH", f"/api/deals/by-lead/{creative_lead}", {"stage": "pending_closing"})
            assert st == 200 and body["deal"]["stage"] == "pending_closing"
            assert (await _api(app, "PATCH", f"/api/deals/by-lead/{creative_lead}", {"buyer_assignment_price": 1}))[0] == 403
            assert (await _api(app, "PATCH", path, {"stage": "pending_closing"}))[0] == 422

            # Manager (supervising acq and scoped) has explicit closing/financial/
            # correction authority but still cannot fabricate assignment signed
            # transition, reassign department via legacy patch, or bypass evidence.
            holder["user"] = await _live_user(conn, mgr)
            st, body = await _api(app, "PATCH", path, {"buyer_assignment_price": 170000})
            assert st == 200 and body["deal"]["buyer_assignment_price_cents"] == 17000000
            assert (await _api(app, "PATCH", path, {"stage": "assignment_signed"}))[0] == 422
            assert (await _api(app, "PATCH", path, {"stage": "pending_closing"}))[0] == 422
            assert (await _api(app, "PATCH", path, {"closing_coordinator_operator_id": dispo}))[0] == 422
            # Fell through requires closing/correction authority (allowed here).
            st, body = await _api(app, "PATCH", path, {"stage": "fell_through", "fell_through_reason": "Seller cancelled"})
            assert st == 200 and body["deal"]["stage"] == "fell_through"

            # Admin also cannot bypass assignment execution evidence or generic
            # buyer replacement after execution; authorized audited correction
            # of an execution timestamp with canonical evidence remains allowed.
            executed_id, executed_lead = await _make_deal(
                conn, fx, "executed1", lead_owner=acq, opportunity_owner=acq,
                stage="assignment_signed", released=True,
            )
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_buyer_id=$2,
                       assignment_signed_at=$3,
                       assignment_execution_evidence_type='external',
                       assignment_execution_evidence_reference='signed.pdf',
                       assignment_execution_evidence_recorded_at=$3,
                       assignment_execution_evidence_agreement_id=$4,
                       assignment_execution_evidence_buyer_id=$2
                 WHERE id=$1
                """,
                executed_id, buyer_a, _iso(), f"agr-exec-{fx.tag}",
            )
            executed_eng = f"eng-r2-exec-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    created_by_operator_id, updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6,$7,$7)
                """,
                executed_eng, fx.org_id, executed_id, executed_lead, buyer_a, acq, _iso(),
            )
            holder["user"] = await _live_user(conn, admin)
            exec_path = f"/api/deals/by-lead/{executed_lead}"
            st, body = await _api(app, "PATCH", exec_path, {"notes": "Executed note"})
            assert st == 200 and body["deal"]["notes"] == "Executed note", body
            assert (await _api(app, "PATCH", exec_path, {"assignment_buyer_id": buyer_b}))[0] == 422
            assert (await _api(app, "PATCH", exec_path, {"assignment_signed_at": _iso()}))[0] == 403
            corrected_at = _iso()
            st, body = await _api(
                app, "PATCH", exec_path,
                {"assignment_signed_at": corrected_at, "correction_reason": "Correct execution timestamp"},
            )
            assert st == 200 and body["deal"]["assignment_signed_at"] == corrected_at
            correction_events = await _rows(
                conn,
                "SELECT event_type, correction_reason FROM deal_events WHERE deal_id=$1 AND event_type='correction'",
                executed_id,
            )
            assert correction_events and correction_events[0]["correction_reason"] == "Correct execution timestamp"
            # No evidence -> fabricated execution timestamp rejected even admin.
            no_exec_id, no_exec_lead = await _make_deal(
                conn, fx, "noexec", lead_owner=acq, opportunity_owner=acq,
                stage="assignment_pending", released=True,
            )
            assert (await _api(
                app, "PATCH", f"/api/deals/by-lead/{no_exec_lead}",
                {"assignment_signed_at": _iso(), "correction_reason": "Fabricate"},
            ))[0] == 422
            assert (await _api(
                app, "PATCH", f"/api/deals/by-lead/{no_exec_lead}",
                {"stage": "assignment_signed"},
            ))[0] == 422
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_phase4_behavior_preserved_when_phase5d_disabled(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "false")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            rep = await _add_operator(conn, fx, "p4rep", manager_id=mgr)
            await _set_caps(conn, rep)
            deal_id, lead_id = await _make_deal(
                conn, fx, "p4compat", lead_owner=rep, opportunity_owner=rep,
                stage="assignment_pending", released=True,
            )
            buyer_id, _eng = await _add_buyer_engagement(conn, fx, "p4", deal_id, lead_id, rep)
            holder = {"user": await _live_user(conn, rep)}
            app = _app(conn, holder)
            # Phase 4 behavior: in-scope buyer-access employee can still use the
            # generic deal workflow without Phase 5D assignment evidence.
            st, body = await _api(
                app, "PATCH", f"/api/deals/by-lead/{lead_id}",
                {
                    "stage": "assignment_signed",
                    "assignment_buyer_id": buyer_id,
                    "assignment_signed_at": _iso(),
                    "buyer_assignment_price": 150000,
                },
            )
            assert st == 200, body
            assert body["deal"]["stage"] == "assignment_signed"
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())
