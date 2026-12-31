"""Phase 5E.4 review corrections: assignment commitment authorization and feature-flag reachability."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI

from commitments.router import router as commitments_router
from commitments.service import collect_operator_commitments
from core.deps import get_current_user, get_db
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows
from test_phase5d_responsibilities_db import _add_operator
from test_phase5d_transaction_tasks_db import _assign_resp
from test_phase5e_deal_access_db import (
    _insert_task,
    _iso,
    _live_user,
    _make_deal,
    _set_access,
    _set_flags,
)
from workspaces.router import router as workspaces_router


def _app(conn, user: dict[str, Any]) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(commitments_router)
    app.include_router(workspaces_router)
    app.dependency_overrides[get_current_user] = lambda: user
    app.dependency_overrides[get_db] = lambda: conn
    return app


async def _get(conn, user: dict[str, Any], path: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_app(conn, user)),
        base_url="http://test",
    ) as client:
        return await client.get(path)


async def _dispatched_agreement(
    conn, fx: Fixture, deal_id: str, lead_id: str, buyer_id: str,
    *, created_by: str,
) -> str:
    agreement_id = f"agr-c4-{uuid.uuid4().hex[:10]}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_assignment_agreements (
            id, organization_id, deal_id, lead_id, buyer_id, source_type,
            status, created_by_operator_id, created_at, updated_at,
            idempotency_key, provider_payload_hash, dispatched_at
        ) VALUES ($1,$2,$3,$4,$5,'generated','dispatched',$6,$7,$7,$8,'hash',$7)
        """,
        agreement_id, fx.org_id, deal_id, lead_id, buyer_id, created_by,
        now, f"c4-{uuid.uuid4().hex[:10]}",
    )
    return agreement_id


async def _cleanup(conn, fx: Fixture) -> None:
    await conn.execute("DELETE FROM deal_task_events WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM deal_tasks WHERE organization_id=$1", fx.org_id)
    await _cleanup_deal_rows(conn, fx)
    await fx.cleanup()


def test_assignment_execution_commitment_authorization_and_buyer_redaction(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            mgr = fx.operator_ids["mgr"]
            acq = fx.operator_ids["rep-a"]
            await _set_access(conn, acq, prospect=1)
            dispo = await _add_operator(conn, fx, "c4-dispo", manager_id=mgr)
            await _set_access(
                conn, dispo, can_manage_dispositions=1, can_execute_assignment=1,
            )
            tc = await _add_operator(conn, fx, "c4-tc", manager_id=mgr)
            await _set_access(conn, tc, can_coordinate_transactions=1)
            other_dispo = await _add_operator(conn, fx, "c4-other", manager_id=mgr)
            await _set_access(
                conn, other_dispo, can_manage_dispositions=1,
                can_execute_assignment=1,
            )
            task_only = await _add_operator(conn, fx, "c4-task", manager_id=mgr)
            await _set_access(conn, task_only)

            buyer_id = await fx.add_buyer("c4buyer", owner=acq, status="Active")
            deal_id, lead_id = await _make_deal(
                conn, fx, "c4auth",
                lead_owner=acq, opp_owner=acq, created_by=admin,
                buyer_id=buyer_id, released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", dispo)
            agreement_id = await _dispatched_agreement(
                conn, fx, deal_id, lead_id, buyer_id, created_by=admin,
            )
            commitment_id = f"assignment_agreement:{agreement_id}"

            async def _assignment_items(operator_id: str, query: str = ""):
                user = await _live_user(conn, operator_id)
                res = await _get(
                    conn, user, f"/api/commitments?status=all{query}",
                )
                assert res.status_code == 200, res.text
                body = res.json()
                item = next(
                    (it for it in body["items"] if it["commitment_id"] == commitment_id),
                    None,
                )
                return body, item

            # Capability-only disposition owner receives the obligation, can
            # view buyer details under canonical deal permissions (assigned
            # disposition owner with live capability), and never receives lead
            # directory contact details.
            body, item = await _assignment_items(dispo)
            assert item is not None
            assert item["type"] == "assignment_execution"
            assert item["contact_name"] is None
            assert item["contact_phone"] is None
            assert item["evidence"]["buyer_id"] == buyer_id
            assert item["metadata"]["buyer_id"] == buyer_id
            assert item["metadata"]["deal_id"] == deal_id

            dispo_user = await _live_user(conn, dispo)
            summary_res = await _get(conn, dispo_user, "/api/commitments/summary")
            assert summary_res.status_code == 200
            summary = summary_res.json()
            assert summary["includes_deal_commitments"] is True
            assert summary["by_domain"]["deal"]["due_today"] >= 1
            preview = next(
                (
                    it for it in summary["preview"]
                    if it["commitment_id"] == commitment_id
                ),
                None,
            )
            assert preview is not None
            assert preview["contact_name"] is None
            assert preview["evidence"]["buyer_id"] == buyer_id

            # Admin/buyer-authorized viewer still sees buyer details.
            admin_user = await _live_user(conn, admin)
            admin_list = await _get(
                conn, admin_user,
                f"/api/commitments?status=all&operator_id={dispo}",
            )
            assert admin_list.status_code == 200
            admin_item = next(
                it for it in admin_list.json()["items"]
                if it["commitment_id"] == commitment_id
            )
            assert admin_item["evidence"]["buyer_id"] == buyer_id
            assert admin_item["metadata"]["buyer_id"] == buyer_id

            # Manager oversight of a direct report's commitments follows the
            # manager's live deal permission for buyer details.
            await _set_access(conn, mgr, can_manage_dispositions=1)
            mgr_user = await _live_user(conn, mgr)
            team_res = await _get(
                conn, mgr_user,
                f"/api/commitments?status=all&operator_id={dispo}",
            )
            assert team_res.status_code == 200, team_res.text
            team_item = next(
                it for it in team_res.json()["items"]
                if it["commitment_id"] == commitment_id
            )
            assert team_item["evidence"]["buyer_id"] == buyer_id

            # A manager without disposition/buyer authority sees the team
            # member's obligation but not buyer details.
            restricted_mgr = await _add_operator(
                conn, fx, "c4-r-mgr", role="manager", manager_id=None,
            )
            await _set_access(conn, restricted_mgr)
            await conn.execute(
                "UPDATE operators SET manager_id=$1 WHERE id=$2", restricted_mgr, dispo,
            )
            restricted_user = await _live_user(conn, restricted_mgr)
            restricted_res = await _get(
                conn, restricted_user,
                f"/api/commitments?status=all&operator_id={dispo}",
            )
            assert restricted_res.status_code == 200, restricted_res.text
            assert "buyer_id" not in restricted_res.text
            restricted_item = next(
                it for it in restricted_res.json()["items"]
                if it["commitment_id"] == commitment_id
            )
            assert restricted_item["type"] == "assignment_execution"
            assert "buyer_id" not in restricted_item["evidence"]
            assert "buyer_id" not in restricted_item["metadata"]
            restricted_summary = await _get(
                conn, restricted_user,
                f"/api/commitments/summary?operator_id={dispo}",
            )
            assert restricted_summary.status_code == 200
            assert "buyer_id" not in restricted_summary.text

            # Capability revocation removes the commitment (no false
            # responsibility) until an eligible owner takes over.
            await _set_access(conn, dispo)
            body, item = await _assignment_items(dispo)
            assert item is None
            dispo_user = await _live_user(conn, dispo)
            summary_revoked = (
                await _get(conn, dispo_user, "/api/commitments/summary")
            ).json()
            assert summary_revoked["total_open"] == 0
            assert summary_revoked["by_domain"].get("deal", {}).get("due_today", 0) == 0

            # Eligible TC fallback receives the obligation while dispositions
            # has no live owner; revoking TC also removes it.
            await _assign_resp(
                conn, fx, deal_id, lead_id, "transaction_coordination", tc,
            )
            body, tc_item = await _assignment_items(tc)
            assert tc_item is not None
            # TC owner with live coordination capability also has canonical
            # buyer-detail visibility.
            assert tc_item["evidence"]["buyer_id"] == buyer_id
            await _set_access(conn, tc)
            _body, tc_item = await _assignment_items(tc)
            assert tc_item is None
            await _set_access(conn, tc, can_coordinate_transactions=1)

            # A live disposition owner takes precedence over TC fallback.
            await _set_access(conn, dispo, can_manage_dispositions=1)
            body, dispo_item = await _assignment_items(dispo)
            assert dispo_item is not None
            _body, tc_item = await _assignment_items(tc)
            assert tc_item is None

            # Inactive responsibility owner is not handed work; eligible TC
            # fallback remains legitimate.
            await conn.execute(
                "UPDATE operators SET is_active=0 WHERE id=$1", dispo,
            )
            inactive_entries = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id,
                operator_id=dispo,
            )
            assert not any(
                e["commitment_id"] == commitment_id for e in inactive_entries
            )
            _body, tc_item = await _assignment_items(tc)
            assert tc_item is not None
            await conn.execute(
                "UPDATE operators SET is_active=1 WHERE id=$1", dispo,
            )

            # Responsibility transfer moves the obligation to the new live
            # owner while preserving historical responsibility records.
            history_id = f"hist-c4-{uuid.uuid4().hex[:8]}"
            await conn.execute(
                """
                INSERT INTO deal_responsibility_history (
                    id, organization_id, deal_id, lead_id, department, action,
                    previous_operator_id, new_operator_id, assignment_source,
                    changed_by_operator_id, reason, metadata_json, created_at
                ) VALUES ($1,$2,$3,$4,'dispositions','reassigned',$5,$6,
                          'manager_assignment',$7,'Transfer','{}',$8)
                """,
                history_id, fx.org_id, deal_id, lead_id, dispo, other_dispo,
                admin, _iso(),
            )
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 "
                "WHERE deal_id=$2 AND department='dispositions'",
                other_dispo, deal_id,
            )
            _body, old_item = await _assignment_items(dispo)
            assert old_item is None
            _body, new_item = await _assignment_items(other_dispo)
            assert new_item is not None
            history_count = await conn.fetchval(
                "SELECT COUNT(*) FROM deal_responsibility_history WHERE id=$1",
                history_id,
            )
            assert int(history_count) == 1

            # Task-only participants receive their explicit task commitment
            # but never gain assignment responsibility from task involvement.
            task_id = await _insert_task(
                conn, fx,
                deal_id=deal_id, lead_id=lead_id,
                title="Task-only participant obligation",
                responsible_operator_id=task_only,
                due_at=_iso(),
            )
            task_body, task_assignment = await _assignment_items(task_only)
            assert task_assignment is None
            assert "buyer_id" not in str(task_body)
            task_commitment = next(
                (
                    it for it in task_body["items"]
                    if it["commitment_id"] == f"deal_task:{task_id}"
                ),
                None,
            )
            assert task_commitment is not None
            assert task_commitment["type"] == "transaction_task"
        finally:
            await _cleanup(conn, fx)

    asyncio.run(run())


def test_feature_flag_gates_phase5e_deal_commitment_reachability(monkeypatch):
    _set_flags(monkeypatch, PHASE5E_ENABLED="false")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            acq = fx.operator_ids["rep-a"]
            cap_only = await _add_operator(conn, fx, "c4flag-cap")
            await _set_access(conn, cap_only, can_manage_dispositions=1)
            domain_user = await _add_operator(conn, fx, "c4flag-dom")
            await _set_access(conn, domain_user, prospect=1, can_manage_dispositions=1)

            buyer_id = await fx.add_buyer("c4flagbuyer", owner=acq, status="Active")
            deal_id, lead_id = await _make_deal(
                conn, fx, "c4flag",
                lead_owner=acq, opp_owner=acq, created_by=admin,
                buyer_id=buyer_id, released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", cap_only)
            agreement_id = await _dispatched_agreement(
                conn, fx, deal_id, lead_id, buyer_id, created_by=admin,
            )
            commitment_id = f"assignment_agreement:{agreement_id}"

            # Flag off: capability-only users do not receive the Phase 5E
            # widened deal-only expansion in list or summary.
            cap_user = await _live_user(conn, cap_only)
            list_off = await _get(conn, cap_user, "/api/commitments?status=all")
            assert list_off.status_code == 200
            list_body = list_off.json()
            assert list_body["items"] == []
            assert list_body["total"] == 0
            assert list_body["includes_deal_commitments"] is False
            summary_off = await _get(conn, cap_user, "/api/commitments/summary")
            assert summary_off.status_code == 200
            summary_body = summary_off.json()
            assert summary_body["total_open"] == 0
            assert summary_body["by_domain"] == {}
            assert summary_body["includes_deal_commitments"] is False

            # Flag off: pre-existing domain-authorized Phase 5D commitments
            # remain available through the lead source.
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 "
                "WHERE deal_id=$2 AND department='dispositions'",
                domain_user, deal_id,
            )
            domain_live = await _live_user(conn, domain_user)
            list_domain = await _get(
                conn, domain_live, "/api/commitments?status=all",
            )
            assert list_domain.status_code == 200
            domain_body = list_domain.json()
            assert any(
                it["commitment_id"] == commitment_id
                for it in domain_body["items"]
            )
            assert domain_body["includes_deal_commitments"] is True
            summary_domain = await _get(
                conn, domain_live, "/api/commitments/summary",
            )
            assert summary_domain.status_code == 200
            assert summary_domain.json()["total_open"] >= 1

            # Flag on: the capability-only deal-only expansion becomes
            # available in both list and summary.
            monkeypatch.setenv("PHASE5E_ENABLED", "true")
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 "
                "WHERE deal_id=$2 AND department='dispositions'",
                cap_only, deal_id,
            )
            list_on = await _get(conn, cap_user, "/api/commitments?status=all")
            assert list_on.status_code == 200
            on_body = list_on.json()
            assert any(
                it["commitment_id"] == commitment_id for it in on_body["items"]
            )
            assert on_body["includes_deal_commitments"] is True
            summary_on = (
                await _get(conn, cap_user, "/api/commitments/summary")
            ).json()
            assert summary_on["total_open"] >= 1
            assert summary_on["by_domain"]["deal"]["due_today"] >= 1
            assert summary_on["includes_deal_commitments"] is True
        finally:
            await _cleanup(conn, fx)

    asyncio.run(run())
