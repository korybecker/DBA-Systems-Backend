"""Phase 5E.2 deal access, redaction, discovery, and task projection regressions."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, time, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

import httpx
import pytest
from fastapi import FastAPI

from core.deps import get_current_user
from commitments.service import _organization_timezone
from deal_workflow.router import router as workflow_router
from deal_workflow.task_service import TransactionTaskService
from deals.router import router as deals_router
from deals.service import DealService, _insert_deal_event
from handoffs.schemas import OpportunityManagerAssignRequest
from handoffs.service import HandoffService
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_responsibilities_db import _add_operator
from workspaces.router import router as workspaces_router

_CAPABILITY_KEYS = (
    "can_send_draft_offers",
    "can_send_official_offers",
    "can_manage_dispositions",
    "can_prepare_buyer_marketing",
    "can_approve_buyer_marketing",
    "can_dispatch_assignment_agreements",
    "can_execute_assignment",
    "can_coordinate_transactions",
    "can_close_transactions",
    "can_view_deal_financials",
    "can_manage_deal_financials",
    "can_manage_deal_corrections",
)


def _iso(dt: Optional[datetime] = None) -> str:
    return (dt or datetime.now(timezone.utc)).isoformat()


def _set_flags(monkeypatch, **overrides: str) -> None:
    values = {
        "PHASE4_ENABLED": "true",
        "PHASE5D_ENABLED": "true",
        "PHASE5E_ENABLED": "true",
    }
    values.update(overrides)
    for key, value in values.items():
        monkeypatch.setenv(key, value)


async def _set_access(conn, operator_id: str, **fields: int) -> None:
    values: dict[str, Any] = {
        "prospect_dialer_access": int(fields.get("prospect", 0)),
        "agent_dialer_access": int(fields.get("agent", 0)),
        "buyer_dialer_access": int(fields.get("buyer", 0)),
    }
    for key in _CAPABILITY_KEYS:
        values[key] = int(fields.get(key, 0))
    assignments = ", ".join(f"{key} = ${i + 2}" for i, key in enumerate(values))
    await conn.execute(
        f"UPDATE operators SET {assignments} WHERE id = $1",
        operator_id,
        *values.values(),
    )


async def _live_user(conn, operator_id: str) -> dict[str, Any]:
    row = dict(await conn.fetchrow("SELECT * FROM operators WHERE id = $1", operator_id))
    user: dict[str, Any] = {
        "sub": row["username"],
        "username": row["username"],
        "operator_id": row["id"],
        "role": row["role"],
        "organization_id": row["organization_id"],
        "prospect_dialer_access": bool(row.get("prospect_dialer_access")),
        "agent_dialer_access": bool(row.get("agent_dialer_access")),
        "buyer_dialer_access": bool(row.get("buyer_dialer_access")),
        "training_restricted": False,
        "is_training_context": False,
    }
    for key in _CAPABILITY_KEYS:
        user[key] = bool(row.get(key))
    return user


def _app(conn, user: dict[str, Any]) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(deals_router)
    app.include_router(workflow_router)
    app.include_router(workspaces_router)
    app.dependency_overrides[get_current_user] = lambda: user
    return app


async def _api(
    conn,
    user: dict[str, Any],
    method: str,
    path: str,
    **kwargs,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_app(conn, user)),
        base_url="http://test",
    ) as client:
        return await client.request(method, path, **kwargs)


async def _assign_responsibility(
    conn,
    fx: Fixture,
    *,
    deal_id: str,
    lead_id: str,
    department: str,
    operator_id: str,
    assigned_by: str,
) -> None:
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at,
            created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,'manager_assignment',$7,$8,$8,$8)
        """,
        str(uuid.uuid4()),
        fx.org_id,
        deal_id,
        lead_id,
        department,
        operator_id,
        assigned_by,
        now,
    )


async def _make_deal(
    conn,
    fx: Fixture,
    suffix: str,
    *,
    lead_owner: Optional[str] = None,
    opp_owner: Optional[str] = None,
    created_by: Optional[str] = None,
    agent_id: Optional[str] = None,
    org_id: Optional[str] = None,
    stage: str = "assignment_pending",
    contract_done: bool = True,
    released: bool = False,
    acquisition_price: int = 9500000,
    buyer_id: Optional[str] = None,
    assignment_price: int = 15000000,
    expected_fee: int = 1000000,
    disposal_owner: Optional[str] = None,
    tc_owner: Optional[str] = None,
) -> tuple[str, str]:
    org = org_id or fx.org_id
    lead_id = await fx.add_lead(
        suffix,
        owner=lead_owner,
        org=org,
        agent_id=agent_id,
    )
    now = _iso()
    creator = created_by or opp_owner or lead_owner or fx.operator_ids["admin"]
    await conn.execute(
        """
        UPDATE leads
           SET opportunity_owner_operator_id = $1,
               assigned_representative_id = $2,
               kanban_stage = 'Under Contract',
               contract_signed_at = $3,
               offer_price = $4,
               updated_at = $5
         WHERE id = $6
        """,
        opp_owner,
        lead_owner,
        now if contract_done else None,
        acquisition_price,
        now,
        lead_id,
    )
    deal_id = f"deal-{suffix}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, transaction_type,
            acquisition_purchase_price_cents, assignment_buyer_id,
            buyer_assignment_price_cents, expected_assignment_fee_cents,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at,
            contract_execution_evidence_type, contract_execution_evidence_reference,
            external_contract_executed_at, contract_evidence_recorded_at,
            ready_for_dispositions_at, ready_for_dispositions_by_operator_id
        ) VALUES ($1,$2,$3,$4,'assignment',$5,$6,$7,$8,$9,$9,$10,$10,
                  $11,$12,$13,$13,$14,$15)
        """,
        deal_id,
        org,
        lead_id,
        stage,
        acquisition_price,
        buyer_id,
        assignment_price,
        expected_fee,
        creator,
        now,
        "external" if contract_done else None,
        "test-contract" if contract_done else None,
        now if contract_done else None,
        now if released else None,
        creator if released else None,
    )
    if disposal_owner:
        await _assign_responsibility(
            conn,
            fx,
            deal_id=deal_id,
            lead_id=lead_id,
            department="dispositions",
            operator_id=disposal_owner,
            assigned_by=creator,
        )
    if tc_owner:
        await _assign_responsibility(
            conn,
            fx,
            deal_id=deal_id,
            lead_id=lead_id,
            department="transaction_coordination",
            operator_id=tc_owner,
            assigned_by=creator,
        )
    return deal_id, lead_id


async def _assign_opportunity_owner(
    conn, fx: Fixture, lead_id: str, to_operator_id: str,
    *, by_operator_id: Optional[str] = None,
) -> None:
    actor_id = by_operator_id or fx.operator_ids["admin"]
    actor = await _live_user(conn, actor_id)
    await HandoffService(conn).manager_assign_opportunity(
        lead_id,
        OpportunityManagerAssignRequest(
            to_operator_id=to_operator_id,
            reason="Canonical opportunity ownership assignment for regression",
        ),
        actor,
    )


async def _insert_receipt(
    conn, fx: Fixture, deal_id: str, lead_id: str, *, recorded_by: str
) -> str:
    receipt_id = f"rcpt-{uuid.uuid4().hex[:8]}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_receipts (
            id, organization_id, deal_id, lead_id, amount_cents, received_at,
            evidence_note, recorded_by_operator_id, status, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,500000,$5,'Deposit',$6,'active',$5,$5)
        """,
        receipt_id,
        fx.org_id,
        deal_id,
        lead_id,
        now,
        recorded_by,
    )
    return receipt_id


async def _insert_task(
    conn,
    fx: Fixture,
    *,
    deal_id: str,
    lead_id: str,
    title: str,
    department: str = "transaction_coordination",
    responsible_operator_id: Optional[str] = None,
    due_at: Optional[str] = None,
    status: str = "pending",
    task_type: str = "title_coordination",
    created_by: Optional[str] = None,
) -> str:
    task_id = f"task-{uuid.uuid4().hex[:10]}"
    now = _iso()
    creator = created_by or fx.operator_ids["admin"]
    completed_at = now if status == "completed" else None
    completed_by = (responsible_operator_id or creator) if status == "completed" else None
    await conn.execute(
        """
        INSERT INTO deal_tasks (
            id, organization_id, deal_id, lead_id, task_type, title,
            responsible_department, responsible_operator_id, due_at,
            status, completed_at, completed_by_operator_id,
            completion_evidence, created_by_operator_id, updated_by_operator_id,
            created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14,$15,$15)
        """,
        task_id,
        fx.org_id,
        deal_id,
        lead_id,
        task_type,
        title,
        department,
        responsible_operator_id,
        due_at,
        status,
        completed_at,
        completed_by,
        "completed evidence" if status == "completed" else None,
        creator,
        now,
    )
    return task_id


def _task_map(response_json: dict) -> list[str]:
    return [task["id"] for task in response_json["tasks"]]


def test_agent_only_acquisitions_access_release_and_redaction(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_only = fx.operator_ids["agentonly"]
            admin = fx.operator_ids["admin"]
            rep_b = fx.operator_ids["rep-b"]
            await _set_access(
                conn,
                agent_only,
                prospect=1,
                agent=1,
                can_send_draft_offers=1,
                can_send_official_offers=1,
            )
            await _set_access(conn, rep_b, agent=1)
            buyer_id = await fx.add_buyer("agbuyer", owner=admin, status="Active")
            agent_id = await fx.add_agent("agdirect", owner=agent_only, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "agdirect",
                created_by=admin,
                agent_id=agent_id,
                buyer_id=buyer_id,
                contract_done=False,
                released=False,
            )
            await _assign_opportunity_owner(conn, fx, lead_id, agent_only)
            await _set_access(
                conn,
                agent_only,
                agent=1,
                can_send_draft_offers=1,
                can_send_official_offers=1,
            )
            await _insert_receipt(conn, fx, deal_id, lead_id, recorded_by=rep_b)
            user = await _live_user(conn, agent_only)
            assert user["prospect_dialer_access"] is False

            listing = await _api(conn, user, "GET", "/api/deals")
            assert listing.status_code == 200, listing.text
            body = listing.json()
            assert body["total"] == 1
            assert body["scope"] == "mine"
            item = body["items"][0]
            assert item["deal_id"] == deal_id
            assert item["acquisition_purchase_price_cents"] == 9500000
            assert item["buyer_assignment_price_cents"] is None
            assert item["expected_assignment_fee_cents"] is None
            assert item["assignment_buyer_name"] is None
            assert item["buyer_details_restricted"] is True

            filtered = await _api(
                conn,
                user,
                "GET",
                "/api/deals?scope=mine&responsibility=acquisitions",
            )
            assert filtered.status_code == 200
            assert filtered.json()["total"] == 1
            no_dispo = await _api(
                conn,
                user,
                "GET",
                "/api/deals?scope=mine&responsibility=dispositions",
            )
            assert no_dispo.status_code == 200
            assert no_dispo.json()["total"] == 0

            detail = await _api(conn, user, "GET", f"/api/deals/by-lead/{lead_id}")
            assert detail.status_code == 200, detail.text
            detail_body = detail.json()
            assert detail_body["lead"]["offer_price"] == 9500000
            assert detail_body["lead"]["acquisition_price_restricted"] is False
            assert detail_body["deal"]["acquisition_purchase_price_cents"] == 9500000
            assert detail_body["deal"]["buyer_assignment_price_cents"] is None
            assert detail_body["deal"]["assignment_buyer_id"] is None
            assert detail_body["engagements"] == []
            assert detail_body["receipts"] == []
            assert detail_body["permissions"]["can_read"] is True
            assert detail_body["permissions"]["can_view_acquisition_price"] is True
            assert detail_body["permissions"]["can_view_disposition_financials"] is False
            assert detail_body["permissions"]["can_view_buyer_details"] is False

            readiness = await _api(
                conn, user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
            )
            assert readiness.status_code == 200, readiness.text
            ready_body = readiness.json()
            assert ready_body["acquisition_price_cents"] == 9500000
            assert ready_body["acquisition_price_restricted"] is False
            assert ready_body["permissions"]["can_release"] is False

            evidence = await _api(
                conn,
                user,
                "POST",
                f"/api/deal-workflow/deals/{deal_id}/contract-evidence",
                json={
                    "evidence_type": "external",
                    "reference": "ext-agent-contract",
                    "executed_at": _iso(),
                },
            )
            assert evidence.status_code == 200, evidence.text

            released = await _api(
                conn,
                user,
                "POST",
                f"/api/deal-workflow/deals/{deal_id}/release",
                json={"note": "Agent-owned opportunity", "release_to_queue": True},
            )
            assert released.status_code == 200, released.text
            assert released.json()["ready_for_dispositions"] is True
            handoff = dict(
                await conn.fetchrow(
                    "SELECT * FROM deal_handoffs WHERE deal_id = $1 AND department = 'dispositions'",
                    deal_id,
                )
            )
            assert handoff["status"] == "pending"
            assert handoff["from_operator_id"] == agent_only

            other_agent = await _live_user(conn, rep_b)
            denied_detail = await _api(
                conn, other_agent, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert denied_detail.status_code == 403
            denied_list = await _api(conn, other_agent, "GET", "/api/deals")
            assert denied_list.status_code == 200
            assert denied_list.json()["total"] == 0
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_tc_only_and_task_only_discovery_task_projection_and_completion(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            tc_id = await _add_operator(conn, fx, "tc-only")
            task_only_id = await _add_operator(conn, fx, "task-only")
            await _set_access(
                conn,
                tc_id,
                can_coordinate_transactions=1,
                can_close_transactions=1,
            )
            await _set_access(conn, task_only_id)
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "tcd",
                opp_owner=rep_a,
                created_by=admin,
                tc_owner=tc_id,
                released=True,
            )
            other_deal_id, other_lead_id = await _make_deal(
                conn,
                fx,
                "tco",
                opp_owner=rep_a,
                created_by=admin,
                released=True,
            )
            await _insert_receipt(conn, fx, deal_id, lead_id, recorded_by=rep_a)
            now = datetime.now(timezone.utc)
            tz_name = await _organization_timezone(conn, fx.org_id)
            local_now = now.astimezone(ZoneInfo(tz_name))
            noon_today = datetime.combine(
                local_now.date(), time(12, 0), tzinfo=ZoneInfo(tz_name)
            ).astimezone(timezone.utc)
            task_fallback = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Overdue fallback task",
                department="transaction_coordination",
                due_at=_iso(now - timedelta(hours=2)),
            )
            task_explicit = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Explicit TC task due today",
                department="transaction_coordination",
                responsible_operator_id=tc_id,
                due_at=_iso(noon_today),
            )
            task_upcoming = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Explicit TC upcoming task",
                department="transaction_coordination",
                responsible_operator_id=tc_id,
                due_at=_iso(now + timedelta(days=1)),
            )
            task_only = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Task-only completion",
                department="transaction_coordination",
                responsible_operator_id=task_only_id,
                due_at=_iso(now + timedelta(days=1)),
            )
            await _insert_task(
                conn,
                fx,
                deal_id=other_deal_id,
                lead_id=other_lead_id,
                title="Other deal task",
                department="transaction_coordination",
                responsible_operator_id=rep_b,
                due_at=_iso(now + timedelta(days=1)),
            )

            tc_user = await _live_user(conn, tc_id)
            tc_deals = await _api(conn, tc_user, "GET", "/api/deals?scope=mine")
            assert tc_deals.status_code == 200, tc_deals.text
            assert [i["deal_id"] for i in tc_deals.json()["items"]] == [deal_id]
            tc_detail = await _api(
                conn, tc_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert tc_detail.status_code == 200, tc_detail.text
            assert tc_detail.json()["permissions"]["can_read"] is True
            assert tc_detail.json()["deal"]["acquisition_purchase_price_cents"] == 9500000
            denied_other = await _api(
                conn, tc_user, "GET", f"/api/deals/by-lead/{other_lead_id}"
            )
            assert denied_other.status_code == 403

            tc_tasks = await _api(conn, tc_user, "GET", "/api/deal-workflow/tasks")
            assert tc_tasks.status_code == 200, tc_tasks.text
            tc_body = tc_tasks.json()
            assert set(_task_map(tc_body)) == {
                task_fallback,
                task_explicit,
                task_upcoming,
            }
            assert tc_body["total"] == 3
            assert tc_body["counts"]["pending"] == 3
            assert tc_body["counts"]["overdue"] >= 1
            assert tc_body["counts"]["due_today"] >= 1
            assert tc_body["counts"]["upcoming"] >= 1
            assert all("/leads/" in t["href"] and "task=" in t["href"] for t in tc_body["tasks"])
            for task in tc_body["tasks"]:
                assert task["effective_responsible_operator_id"] == tc_id
                assert task["is_responsible"] is True

            page_one = await _api(
                conn,
                tc_user,
                "GET",
                "/api/deal-workflow/tasks?status=all&per_page=2&page=1",
            )
            page_two = await _api(
                conn,
                tc_user,
                "GET",
                "/api/deal-workflow/tasks?status=all&per_page=2&page=2",
            )
            assert page_one.status_code == page_two.status_code == 200
            paged_ids = _task_map(page_one.json()) + _task_map(page_two.json())
            assert sorted(paged_ids) == sorted(
                [task_fallback, task_explicit, task_upcoming]
            )
            assert page_one.json()["total"] == page_two.json()["total"] == 3

            denied_team = await _api(
                conn, tc_user, "GET", "/api/deal-workflow/tasks?scope=team"
            )
            denied_company = await _api(
                conn, tc_user, "GET", "/api/deal-workflow/tasks?scope=company"
            )
            assert denied_team.status_code == 403
            assert denied_company.status_code == 403

            task_user = await _live_user(conn, task_only_id)
            task_deals = await _api(conn, task_user, "GET", "/api/deals?scope=mine")
            assert task_deals.status_code == 200, task_deals.text
            assert [i["deal_id"] for i in task_deals.json()["items"]] == [deal_id]
            task_detail = await _api(
                conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert task_detail.status_code == 200, task_detail.text
            task_detail_body = task_detail.json()
            assert task_detail_body["permissions"]["can_read"] is True
            assert task_detail_body["permissions"]["can_write"] is False
            assert task_detail_body["permissions"]["can_view_acquisition_price"] is False
            assert task_detail_body["permissions"]["can_view_disposition_financials"] is False
            assert task_detail_body["permissions"]["can_view_buyer_details"] is False
            assert task_detail_body["lead"]["offer_price"] is None
            assert task_detail_body["lead"]["acquisition_price_restricted"] is True
            assert task_detail_body["deal"]["acquisition_purchase_price_cents"] is None
            assert task_detail_body["receipts"] == []

            task_ready = await _api(
                conn, task_user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
            )
            assert task_ready.status_code == 200, task_ready.text
            assert task_ready.json()["acquisition_price_cents"] is None
            assert task_ready.json()["acquisition_price_restricted"] is True

            task_tasks = await _api(conn, task_user, "GET", "/api/deal-workflow/tasks")
            assert task_tasks.status_code == 200, task_tasks.text
            assert _task_map(task_tasks.json()) == [task_only]

            denied_patch = await _api(
                conn,
                task_user,
                "PATCH",
                f"/api/deals/by-lead/{lead_id}",
                json={"notes": "task-only must not edit deal"},
            )
            assert denied_patch.status_code == 403

            deal_before = dict(await conn.fetchrow("SELECT * FROM deals WHERE id = $1", deal_id))
            receipt_count_before = await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id = $1", deal_id
            )
            completed = await _api(
                conn,
                task_user,
                "PATCH",
                f"/api/deal-workflow/deals/{deal_id}/tasks/{task_only}",
                json={
                    "status": "completed",
                    "completion_evidence": "reviewed closing package",
                },
            )
            assert completed.status_code == 200, completed.text
            assert completed.json()["task"]["status"] == "completed"
            deal_after = dict(await conn.fetchrow("SELECT * FROM deals WHERE id = $1", deal_id))
            assert deal_after["stage"] == deal_before["stage"]
            assert deal_after["closed_at"] == deal_before["closed_at"]
            receipt_count_after = await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id = $1", deal_id
            )
            assert receipt_count_after == receipt_count_before
            completed_list = await _api(
                conn,
                task_user,
                "GET",
                "/api/deal-workflow/tasks?status=completed",
            )
            assert completed_list.status_code == 200
            assert _task_map(completed_list.json()) == [task_only]
            assert completed_list.json()["counts"]["pending"] == 0
            assert completed_list.json()["counts"]["completed"] == 1

            denied_other_detail = await _api(
                conn, task_user, "GET", f"/api/deals/by-lead/{other_lead_id}"
            )
            assert denied_other_detail.status_code == 403
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_financial_viewer_correction_manager_and_redaction_boundaries(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            task_only_id = await _add_operator(conn, fx, "redact-task")
            fin_view_id = await _add_operator(conn, fx, "fin-view")
            fin_other_id = await _add_operator(conn, fx, "fin-other")
            corr_emp_id = await _add_operator(conn, fx, "corr-emp")
            buyer_only_id = await _add_operator(conn, fx, "buyer-only")
            await _set_access(conn, task_only_id)
            await _set_access(conn, fin_view_id, can_view_deal_financials=1)
            await _set_access(conn, fin_other_id, can_view_deal_financials=1)
            await _set_access(conn, corr_emp_id, can_manage_deal_corrections=1)
            await _set_access(conn, buyer_only_id, buyer=1)
            await _set_access(conn, mgr, can_manage_deal_corrections=1)

            buyer_id = await fx.add_buyer("redbuyer", owner=buyer_only_id, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "redact",
                opp_owner=rep_a,
                lead_owner=rep_a,
                created_by=admin,
                buyer_id=buyer_id,
                disposal_owner=rep_b,
                released=True,
            )
            await _insert_receipt(conn, fx, deal_id, lead_id, recorded_by=rep_a)
            now = _iso()
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    offer_amount_cents, created_by_operator_id,
                    updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'selected',12000000,$6,$6,$7,$7)
                """,
                f"eng-{uuid.uuid4().hex[:8]}",
                fx.org_id,
                deal_id,
                lead_id,
                buyer_id,
                rep_b,
                now,
            )
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Task-only redaction context",
                responsible_operator_id=task_only_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Financial viewer context",
                responsible_operator_id=fin_view_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            now = _iso()
            await _insert_deal_event(
                conn,
                organization_id=fx.org_id,
                deal_id=deal_id,
                lead_id=lead_id,
                event_type="buyer_selected",
                from_stage="negotiating",
                to_stage="negotiating",
                actor_operator_id=admin,
                performed_by_operator_id=rep_b,
                buyer_id=buyer_id,
                occurred_at=now,
                metadata={
                    "buyer_id": buyer_id,
                    "buyer_name": "Restricted Buyer",
                    "offer_amount_cents": 12000000,
                    "assignment_price_cents": 15000000,
                    "acquisition_price_cents": 9500000,
                    "note": "safe",
                },
            )
            await conn.execute(
                """
                INSERT INTO deal_assignment_agreements (
                    id, organization_id, deal_id, lead_id, buyer_id,
                    source_type, status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'generated','draft',$6,$6)
                """,
                f"agr-{uuid.uuid4().hex[:8]}",
                fx.org_id,
                deal_id,
                lead_id,
                buyer_id,
                now,
            )

            task_user = await _live_user(conn, task_only_id)
            detail = await _api(conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}")
            assert detail.status_code == 200, detail.text
            body = detail.json()
            assert body["permissions"]["can_view_acquisition_price"] is False
            assert body["permissions"]["can_view_disposition_financials"] is False
            assert body["permissions"]["can_view_buyer_details"] is False
            assert body["permissions"]["can_view_marketing"] is False
            assert body["lead"]["offer_price"] is None
            assert body["deal"]["acquisition_purchase_price_cents"] is None
            assert body["deal"]["buyer_assignment_price_cents"] is None
            assert body["deal"]["expected_assignment_fee_cents"] is None
            assert body["deal"]["assignment_buyer_id"] is None
            assert body["engagements"] == []
            assert body["receipts"] == []
            event = body["events"][0]
            assert event["buyer_id"] is None
            event_meta = json.loads(event["metadata_json"])
            assert "buyer_id" not in event_meta
            assert "buyer_name" not in event_meta
            assert "offer_amount_cents" not in event_meta
            assert "assignment_price_cents" not in event_meta
            assert "acquisition_price_cents" not in event_meta
            assert event_meta["note"] == "safe"

            overview = await _api(
                conn,
                task_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
            )
            assert overview.status_code == 200, overview.text
            ov = overview.json()
            assert ov["selected_buyer"] == {"restricted": True}
            assert ov["selected_buyer_id"] is None
            assert ov["buyer_assignment_price_cents"] is None
            assert ov["acquisition_purchase_price_cents"] is None
            assert isinstance(ov["agreements"], list) and ov["agreements"]
            agreement = ov["agreements"][0]
            assert agreement["buyer_id"] is None
            assert agreement["buyer_name"] is None
            assert agreement["buyer_email"] is None
            assert agreement["provider_response"] is None
            assert agreement["execution_notes"] is None
            assert ov["engagements"][0]["buyer_id"] is None
            assert ov["engagements"][0]["offer_amount_cents"] is None
            history_event = ov["history"][0]
            assert history_event["buyer_id"] is None
            assert "buyer_id" not in history_event["metadata"]
            assert "offer_amount_cents" not in history_event["metadata"]

            fin_user = await _live_user(conn, fin_view_id)
            fin_detail = await _api(conn, fin_user, "GET", f"/api/deals/by-lead/{lead_id}")
            assert fin_detail.status_code == 200, fin_detail.text
            fin_body = fin_detail.json()
            assert fin_body["permissions"]["can_read"] is True
            assert fin_body["permissions"]["can_write"] is False
            assert fin_body["permissions"]["can_view_acquisition_price"] is True
            assert fin_body["permissions"]["can_view_disposition_financials"] is True
            assert fin_body["permissions"]["can_view_buyer_details"] is False
            assert fin_body["permissions"]["can_view_marketing"] is False
            assert fin_body["lead"]["offer_price"] == 9500000
            assert fin_body["deal"]["acquisition_purchase_price_cents"] == 9500000
            assert fin_body["deal"]["buyer_assignment_price_cents"] == 15000000
            assert fin_body["deal"]["expected_assignment_fee_cents"] == 1000000
            assert fin_body["deal"]["assignment_buyer_id"] is None
            assert len(fin_body["receipts"]) == 1
            assert fin_body["engagements"] == []
            fin_event = fin_body["events"][0]
            assert fin_event["buyer_id"] is None
            fin_meta = json.loads(fin_event["metadata_json"])
            assert "buyer_id" not in fin_meta
            assert "buyer_name" not in fin_meta
            assert fin_meta["offer_amount_cents"] == 12000000
            assert fin_meta["assignment_price_cents"] == 15000000
            assert fin_meta["acquisition_price_cents"] == 9500000

            fin_overview = await _api(
                conn,
                fin_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
            )
            assert fin_overview.status_code == 200, fin_overview.text
            fov = fin_overview.json()
            assert fov["selected_buyer"] == {"restricted": True}
            assert fov["buyer_assignment_price_cents"] == 15000000
            assert fov["acquisition_purchase_price_cents"] == 9500000
            assert fov["agreements"][0]["buyer_id"] is None
            assert fov["agreements"][0]["buyer_name"] is None
            assert fov["engagements"][0]["buyer_id"] is None
            assert fov["engagements"][0]["offer_amount_cents"] == 12000000
            assert fov["history"][0]["buyer_id"] is None
            assert fov["history"][0]["metadata"]["offer_amount_cents"] == 12000000

            fin_ready = await _api(
                conn, fin_user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
            )
            assert fin_ready.status_code == 200
            assert fin_ready.json()["acquisition_price_cents"] == 9500000
            assert fin_ready.json()["acquisition_price_restricted"] is False

            fin_other = await _live_user(conn, fin_other_id)
            other_detail = await _api(
                conn, fin_other, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert other_detail.status_code == 403
            other_list = await _api(conn, fin_other, "GET", "/api/deals?scope=mine")
            assert other_list.status_code == 200
            assert other_list.json()["total"] == 0

            corr_emp = await _live_user(conn, corr_emp_id)
            assert (
                await _api(conn, corr_emp, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 403
            assert (
                await _api(conn, corr_emp, "GET", "/api/deals?scope=team")
            ).status_code == 403

            buyer_only = await _live_user(conn, buyer_only_id)
            buyer_detail = await _api(
                conn, buyer_only, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert buyer_detail.status_code == 200, buyer_detail.text
            buyer_body = buyer_detail.json()
            assert buyer_body["permissions"]["can_read"] is True
            assert buyer_body["permissions"]["can_view_buyer_details"] is True
            assert buyer_body["permissions"]["can_view_acquisition_price"] is True
            assert buyer_body["permissions"]["can_view_disposition_financials"] is False
            assert buyer_body["permissions"]["can_view_marketing"] is False
            assert buyer_body["lead"]["offer_price"] == 9500000
            assert buyer_body["deal"]["acquisition_purchase_price_cents"] == 9500000
            assert buyer_body["deal"]["buyer_assignment_price_cents"] is None
            assert buyer_body["deal"]["expected_assignment_fee_cents"] is None
            assert len(buyer_body["engagements"]) == 1
            assert buyer_body["engagements"][0]["offer_amount_cents"] is None
            assert buyer_body["engagements"][0]["offer_amount"] is None
            assert buyer_body["engagements"][0]["buyer_name"] == "Buyer redbuyer"
            assert buyer_body["receipts"] == []

            mgr_user = await _live_user(conn, mgr)
            mgr_detail = await _api(conn, mgr_user, "GET", f"/api/deals/by-lead/{lead_id}")
            assert mgr_detail.status_code == 200, mgr_detail.text
            mgr_body = mgr_detail.json()
            assert mgr_body["permissions"]["can_read"] is True
            assert mgr_body["permissions"]["can_correct"] is True
            assert mgr_body["permissions"]["can_write"] is True
            assert mgr_body["permissions"]["can_view_acquisition_price"] is False
            assert mgr_body["permissions"]["can_view_disposition_financials"] is False
            assert mgr_body["permissions"]["can_view_buyer_details"] is False
            assert mgr_body["permissions"]["can_view_marketing"] is True
            assert mgr_body["permissions"]["can_prepare_marketing"] is False
            assert mgr_body["permissions"]["can_approve_marketing"] is False
            assert mgr_body["lead"]["offer_price"] is None
            assert mgr_body["deal"]["acquisition_purchase_price_cents"] is None
            assert mgr_body["deal"]["buyer_assignment_price_cents"] is None
            mgr_meta = json.loads(mgr_body["events"][0]["metadata_json"])
            assert "offer_amount_cents" not in mgr_meta
            assert "acquisition_price_cents" not in mgr_meta
            assert "buyer_id" not in mgr_meta
            mgr_ready = await _api(
                conn, mgr_user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
            )
            assert mgr_ready.status_code == 200
            assert mgr_ready.json()["acquisition_price_cents"] is None
            assert mgr_ready.json()["acquisition_price_restricted"] is True
            mgr_list = await _api(conn, mgr_user, "GET", "/api/deals?scope=team")
            assert mgr_list.status_code == 200
            assert any(i["deal_id"] == deal_id for i in mgr_list.json()["items"])
        finally:
            await fx.cleanup()

    asyncio.run(run())


class _CountingConn:
    def __init__(self, conn):
        self._conn = conn
        self.queries: list[str] = []

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetchrow(sql, *args, **kwargs)

    async def fetchval(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetchval(sql, *args, **kwargs)

    async def execute(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.execute(sql, *args, **kwargs)


def test_manager_admin_scope_parity_pagination_and_constant_query_counts(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            mgr = fx.operator_ids["mgr"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            other = fx.operator_ids["other"]

            mgr_deal, mgr_lead = await _make_deal(
                conn, fx, "mgr", opp_owner=mgr, lead_owner=mgr, created_by=mgr, released=True
            )
            rep_a_deal, rep_a_lead = await _make_deal(
                conn,
                fx,
                "repa",
                opp_owner=rep_a,
                lead_owner=rep_a,
                created_by=rep_a,
                tc_owner=rep_a,
                released=True,
            )
            rep_b_deal, rep_b_lead = await _make_deal(
                conn,
                fx,
                "repb",
                opp_owner=rep_b,
                lead_owner=rep_b,
                created_by=rep_b,
                disposal_owner=rep_b,
                released=True,
            )
            rep_a2_deal, _ = await _make_deal(
                conn, fx, "repa2", opp_owner=rep_a, lead_owner=rep_a, created_by=rep_a, released=True
            )
            rep_b2_deal, _ = await _make_deal(
                conn, fx, "repb2", opp_owner=rep_b, lead_owner=rep_b, created_by=rep_b, released=True
            )
            # Outside manager's team within the same organization.
            _outside_deal, _outside_lead = await _make_deal(
                conn, fx, "outside", opp_owner=admin, lead_owner=admin, created_by=admin, released=True
            )
            # Different organization.
            outsider_deal, outsider_lead = await _make_deal(
                conn,
                fx,
                "org2",
                opp_owner=other,
                lead_owner=other,
                created_by=other,
                org_id=fx.org2_id,
                released=True,
            )

            mgr_user = await _live_user(conn, mgr)
            mine = await _api(conn, mgr_user, "GET", "/api/deals?scope=mine")
            assert mine.status_code == 200, mine.text
            assert [i["deal_id"] for i in mine.json()["items"]] == [mgr_deal]
            team = await _api(
                conn, mgr_user, "GET", "/api/deals?scope=team&per_page=2&page=1"
            )
            assert team.status_code == 200, team.text
            team_body = team.json()
            assert team_body["total"] == 5
            assert team_body["pages"] == 3
            collected = []
            for page in (1, 2, 3):
                response = await _api(
                    conn,
                    mgr_user,
                    "GET",
                    f"/api/deals?scope=team&per_page=2&page={page}",
                )
                assert response.status_code == 200
                assert response.json()["total"] == 5
                collected.extend(i["deal_id"] for i in response.json()["items"])
            assert len(collected) == 5
            assert len(set(collected)) == 5
            assert set(collected) == {
                mgr_deal,
                rep_a_deal,
                rep_b_deal,
                rep_a2_deal,
                rep_b2_deal,
            }
            legacy_team = await _api(conn, mgr_user, "GET", "/api/deals")
            assert legacy_team.status_code == 200
            assert legacy_team.json()["total"] == 5

            dispo_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deals?scope=team&responsibility=dispositions",
            )
            assert dispo_filter.status_code == 200
            assert [i["deal_id"] for i in dispo_filter.json()["items"]] == [rep_b_deal]
            tc_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deals?scope=team&responsibility=transaction_coordination",
            )
            assert tc_filter.status_code == 200
            assert [i["deal_id"] for i in tc_filter.json()["items"]] == [rep_a_deal]
            acq_mine = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deals?scope=mine&responsibility=acquisitions",
            )
            assert acq_mine.status_code == 200
            assert [i["deal_id"] for i in acq_mine.json()["items"]] == [mgr_deal]
            acq_team = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deals?scope=team&responsibility=acquisitions",
            )
            assert acq_team.status_code == 200
            assert acq_team.json()["total"] == 5
            assert (
                await _api(conn, mgr_user, "GET", "/api/deals?scope=company")
            ).status_code == 403
            assert (
                await _api(
                    conn, mgr_user, "GET", f"/api/deals/by-lead/{outsider_lead}"
                )
            ).status_code in (403, 404)

            admin_user = await _live_user(conn, admin)
            admin_mine = await _api(conn, admin_user, "GET", "/api/deals?scope=mine")
            assert admin_mine.status_code == 200
            assert admin_mine.json()["total"] == 1
            assert [i["deal_id"] for i in admin_mine.json()["items"]] == [_outside_deal]
            admin_company = await _api(
                conn, admin_user, "GET", "/api/deals?scope=company&per_page=2&page=1"
            )
            assert admin_company.status_code == 200, admin_company.text
            assert admin_company.json()["total"] == 6
            admin_ids = []
            for page in (1, 2, 3):
                resp = await _api(
                    conn,
                    admin_user,
                    "GET",
                    f"/api/deals?scope=company&per_page=2&page={page}",
                )
                assert resp.status_code == 200
                assert resp.json()["total"] == 6
                admin_ids.extend(i["deal_id"] for i in resp.json()["items"])
            assert len(admin_ids) == len(set(admin_ids)) == 6
            assert _outside_deal in admin_ids
            assert outsider_deal not in admin_ids
            assert (
                await _api(conn, admin_user, "GET", "/api/deals?scope=team")
            ).status_code == 403
            assert (
                await _api(
                    conn, admin_user, "GET", f"/api/deals/by-lead/{outsider_lead}"
                )
            ).status_code in (403, 404)

            now = datetime.now(timezone.utc)
            tz_name = await _organization_timezone(conn, fx.org_id)
            local_tz = ZoneInfo(tz_name)
            local_today = now.astimezone(local_tz).date()

            def _local_noon(days_offset: int) -> str:
                return _iso(
                    datetime.combine(
                        local_today + timedelta(days=days_offset),
                        time(12, 0),
                        tzinfo=local_tz,
                    ).astimezone(timezone.utc)
                )

            mgr_task = await _insert_task(
                conn,
                fx,
                deal_id=mgr_deal,
                lead_id=mgr_lead,
                title="Manager personal task",
                responsible_operator_id=mgr,
                due_at=_local_noon(2),
            )
            rep_a_task = await _insert_task(
                conn,
                fx,
                deal_id=rep_a_deal,
                lead_id=rep_a_lead,
                title="Report overdue task",
                responsible_operator_id=rep_a,
                due_at=_local_noon(-1),
            )
            rep_a_task_2 = await _insert_task(
                conn,
                fx,
                deal_id=rep_a_deal,
                lead_id=rep_a_lead,
                title="Report future task",
                responsible_operator_id=rep_a,
                due_at=_local_noon(3),
            )
            rep_b_task = await _insert_task(
                conn,
                fx,
                deal_id=rep_b_deal,
                lead_id=rep_b_lead,
                title="Disposition pending task",
                department="dispositions",
                responsible_operator_id=rep_b,
                due_at=_local_noon(1),
            )
            rep_b_done = await _insert_task(
                conn,
                fx,
                deal_id=rep_b_deal,
                lead_id=rep_b_lead,
                title="Disposition completed task",
                department="dispositions",
                responsible_operator_id=rep_b,
                due_at=_local_noon(-1),
                status="completed",
            )
            outsider_task = await _insert_task(
                conn,
                fx,
                deal_id=outsider_deal,
                lead_id=outsider_lead,
                title="Org2 task",
                responsible_operator_id=other,
                due_at=_local_noon(1),
            )

            mgr_tasks_mine = await _api(conn, mgr_user, "GET", "/api/deal-workflow/tasks?status=all")
            assert mgr_tasks_mine.status_code == 200, mgr_tasks_mine.text
            assert _task_map(mgr_tasks_mine.json()) == [mgr_task]

            mgr_tasks_team = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deal-workflow/tasks?scope=team&status=all&per_page=2&page=1",
            )
            assert mgr_tasks_team.status_code == 200, mgr_tasks_team.text
            assert mgr_tasks_team.json()["total"] == 5
            assert mgr_tasks_team.json()["counts"] == {
                "all": 5,
                "pending": 4,
                "completed": 1,
                "waived": 0,
                "failed": 0,
                "canceled": 0,
                "overdue": 1,
                "due_today": 0,
                "upcoming": 3,
            }
            task_ids = []
            for page in (1, 2, 3):
                resp = await _api(
                    conn,
                    mgr_user,
                    "GET",
                    f"/api/deal-workflow/tasks?scope=team&status=all&per_page=2&page={page}",
                )
                assert resp.status_code == 200
                assert resp.json()["total"] == 5
                task_ids.extend(_task_map(resp.json()))
            assert len(task_ids) == len(set(task_ids)) == 5
            assert set(task_ids) == {
                mgr_task,
                rep_a_task,
                rep_a_task_2,
                rep_b_task,
                rep_b_done,
            }
            assert outsider_task not in task_ids
            completed_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deal-workflow/tasks?scope=team&status=completed",
            )
            assert completed_filter.status_code == 200
            assert _task_map(completed_filter.json()) == [rep_b_done]
            assert completed_filter.json()["total"] == 1
            open_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deal-workflow/tasks?scope=team&status=open",
            )
            assert open_filter.status_code == 200
            assert open_filter.json()["total"] == 4
            dept_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deal-workflow/tasks?scope=team&status=all&department=dispositions",
            )
            assert dept_filter.status_code == 200
            assert dept_filter.json()["total"] == 2
            assert set(_task_map(dept_filter.json())) == {rep_b_task, rep_b_done}
            overdue_filter = await _api(
                conn,
                mgr_user,
                "GET",
                "/api/deal-workflow/tasks?scope=team&status=overdue",
            )
            assert overdue_filter.status_code == 200
            assert _task_map(overdue_filter.json()) == [rep_a_task]
            assert (
                await _api(
                    conn, mgr_user, "GET", "/api/deal-workflow/tasks?scope=company"
                )
            ).status_code == 403

            admin_tasks_mine = await _api(
                conn, admin_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert admin_tasks_mine.status_code == 200
            assert admin_tasks_mine.json()["total"] == 0
            admin_tasks_company = await _api(
                conn,
                admin_user,
                "GET",
                "/api/deal-workflow/tasks?scope=company&status=all",
            )
            assert admin_tasks_company.status_code == 200
            assert admin_tasks_company.json()["total"] == 5
            company_ids = set(_task_map(admin_tasks_company.json()))
            assert company_ids == {
                mgr_task,
                rep_a_task,
                rep_a_task_2,
                rep_b_task,
                rep_b_done,
            }
            assert outsider_task not in company_ids
            assert (
                await _api(
                    conn, admin_user, "GET", "/api/deal-workflow/tasks?scope=team"
                )
            ).status_code == 403

            employee_user = await _live_user(conn, rep_a)
            assert (
                await _api(
                    conn, employee_user, "GET", "/api/deal-workflow/tasks?scope=team"
                )
            ).status_code == 403
            assert (
                await _api(conn, employee_user, "GET", "/api/deals?scope=team")
            ).status_code == 403

            counting = _CountingConn(conn)
            deal_service = DealService(counting)
            task_service = TransactionTaskService(counting)
            await deal_service.list_deals(
                fx.org_id, current_user=mgr_user, scope_mode="team", per_page=100
            )
            deal_queries_small = len(counting.queries)
            counting.queries.clear()
            await task_service.list_tasks(
                mgr_user, scope_mode="team", status_filter="all", per_page=100
            )
            task_queries_small = len(counting.queries)
            assert deal_queries_small <= 8
            assert task_queries_small <= 8

            for idx in range(5):
                await _make_deal(
                    conn,
                    fx,
                    f"extra{idx}",
                    opp_owner=rep_a,
                    lead_owner=rep_a,
                    created_by=rep_a,
                    released=True,
                )
                await _insert_task(
                    conn,
                    fx,
                    deal_id=rep_a_deal,
                    lead_id=rep_a_lead,
                    title=f"Extra task {idx}",
                    responsible_operator_id=rep_a,
                    due_at=_local_noon(4 + idx),
                )
            counting.queries.clear()
            await deal_service.list_deals(
                fx.org_id, current_user=mgr_user, scope_mode="team", per_page=100
            )
            deal_queries_large = len(counting.queries)
            counting.queries.clear()
            await task_service.list_tasks(
                mgr_user, scope_mode="team", status_filter="all", per_page=100
            )
            task_queries_large = len(counting.queries)
            assert deal_queries_large == deal_queries_small
            assert task_queries_large == task_queries_small
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_live_revocation_and_phase5e_disabled_compatibility(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            tc_id = await _add_operator(conn, fx, "revoke-tc")
            task_only_id = await _add_operator(conn, fx, "revoke-task")
            await _set_access(
                conn,
                tc_id,
                can_coordinate_transactions=1,
                can_close_transactions=1,
            )
            await _set_access(conn, task_only_id)
            deal_tc, lead_tc = await _make_deal(
                conn,
                fx,
                "revtc",
                opp_owner=rep_a,
                created_by=admin,
                tc_owner=tc_id,
                released=True,
            )
            task_id = await _insert_task(
                conn,
                fx,
                deal_id=deal_tc,
                lead_id=lead_tc,
                title="Revocable task",
                responsible_operator_id=task_only_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )

            stale_tc_user = await _live_user(conn, tc_id)
            assert (
                await _api(conn, stale_tc_user, "GET", "/api/deals?scope=mine")
            ).status_code == 200
            await _set_access(conn, tc_id)
            revoked = await _api(conn, stale_tc_user, "GET", "/api/deals?scope=mine")
            assert revoked.status_code == 403
            revoked_detail = await _api(
                conn, stale_tc_user, "GET", f"/api/deals/by-lead/{lead_tc}"
            )
            assert revoked_detail.status_code == 403

            stale_task_user = await _live_user(conn, task_only_id)
            online = await _api(
                conn, stale_task_user, "GET", "/api/deal-workflow/tasks"
            )
            assert online.status_code == 200
            assert _task_map(online.json()) == [task_id]
            await conn.execute(
                "UPDATE deal_tasks SET responsible_operator_id = $1 WHERE id = $2",
                admin,
                task_id,
            )
            task_after = await _api(
                conn, stale_task_user, "GET", "/api/deal-workflow/tasks"
            )
            assert task_after.status_code == 200
            assert task_after.json()["total"] == 0
            assert (
                await _api(conn, stale_task_user, "GET", "/api/deals?scope=mine")
            ).status_code == 403
            assert (
                await _api(
                    conn, stale_task_user, "GET", f"/api/deals/by-lead/{lead_tc}"
                )
            ).status_code == 403

            # Phase 5E-disabled compatibility: old gates remain and the new
            # cross-deal task surface is unavailable.
            monkeypatch.setenv("PHASE5E_ENABLED", "false")
            tc_off = await _live_user(conn, tc_id)
            # Restore tc capability so the old Phase 5D service path would allow.
            await _set_access(
                conn,
                tc_id,
                can_coordinate_transactions=1,
                can_close_transactions=1,
            )
            tc_off = await _live_user(conn, tc_id)
            assert (
                await _api(conn, tc_off, "GET", "/api/deals")
            ).status_code == 403
            assert (
                await _api(conn, tc_off, "GET", f"/api/deals/by-lead/{lead_tc}")
            ).status_code == 403
            assert (
                await _api(
                    conn,
                    tc_off,
                    "GET",
                    "/api/deal-workflow/tasks",
                )
            ).status_code == 404

            agent_only = fx.operator_ids["agentonly"]
            await _set_access(
                conn,
                agent_only,
                agent=1,
                can_send_draft_offers=1,
                can_send_official_offers=1,
            )
            agent_id = await fx.add_agent("offagent", owner=agent_only, status="Active")
            deal_agent, lead_agent = await _make_deal(
                conn,
                fx,
                "offagent",
                created_by=admin,
                agent_id=agent_id,
                contract_done=False,
                released=False,
            )
            agent_off = await _live_user(conn, agent_only)
            assert (
                await _api(conn, agent_off, "GET", "/api/deals")
            ).status_code == 403
            assert (
                await _api(conn, agent_off, "GET", f"/api/deals/by-lead/{lead_agent}")
            ).status_code == 403
            assert (
                await _api(
                    conn,
                    agent_off,
                    "POST",
                    f"/api/deal-workflow/deals/{deal_agent}/release",
                    json={"note": "off"},
                )
            ).status_code == 403
            context_off = await _api(conn, agent_off, "GET", "/api/workspaces/context")
            assert context_off.status_code == 200
            assert context_off.json()["enabled"] is False
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_canonical_ownership_transfer_reassignment_and_release_authorization(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            agent_only = fx.operator_ids["agentonly"]
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(conn, rep_b, prospect=1)
            await _set_access(conn, agent_only, agent=1)

            agent_id = await fx.add_agent("relown", owner=agent_only, status="Active")
            # Relationship ownership (assigned representative) is visible to
            # Phase 5E deal involvement but is never opportunity ownership.
            rel_deal, rel_lead = await _make_deal(
                conn,
                fx,
                "relown",
                lead_owner=agent_only,
                created_by=admin,
                agent_id=agent_id,
                contract_done=False,
                released=False,
            )
            # Agent relationship owner without any representative assignment is
            # not even a deal participant.
            no_rel_deal, no_rel_lead = await _make_deal(
                conn,
                fx,
                "relzero",
                created_by=admin,
                agent_id=agent_id,
                contract_done=False,
                released=False,
            )
            agent_user = await _live_user(conn, agent_only)
            rel_detail = await _api(
                conn, agent_user, "GET", f"/api/deals/by-lead/{rel_lead}"
            )
            assert rel_detail.status_code == 200, rel_detail.text
            assert rel_detail.json()["permissions"]["can_read"] is True
            assert (
                await _api(
                    conn, agent_user, "GET", f"/api/deals/by-lead/{no_rel_lead}"
                )
            ).status_code == 403
            rel_ready = await _api(
                conn, agent_user, "GET", f"/api/deal-workflow/deals/{rel_deal}/readiness"
            )
            assert rel_ready.status_code == 200
            assert rel_ready.json()["permissions"]["can_release"] is False
            assert (
                await _api(
                    conn,
                    agent_user,
                    "POST",
                    f"/api/deal-workflow/deals/{rel_deal}/contract-evidence",
                    json={
                        "evidence_type": "external",
                        "reference": "relationship-owner-evidence",
                        "executed_at": _iso(),
                    },
                )
            ).status_code == 403

            # Management-reassignment state blocks relationship fallback.
            await conn.execute(
                "UPDATE leads SET opportunity_reassignment_required = 1 WHERE id = $1",
                no_rel_lead,
            )
            rep_b_user = await _live_user(conn, rep_b)
            assert (
                await _api(conn, rep_b_user, "GET", f"/api/deals/by-lead/{no_rel_lead}")
            ).status_code == 403

            # Canonical manager assignment creates opportunity ownership for a
            # representative who is not the agent relationship owner.
            await _assign_opportunity_owner(conn, fx, no_rel_lead, rep_a)
            await conn.execute(
                "UPDATE leads SET opportunity_reassignment_required = 0 WHERE id = $1",
                no_rel_lead,
            )
            rep_a_user = await _live_user(conn, rep_a)
            rep_a_list = await _api(conn, rep_a_user, "GET", "/api/deals?scope=mine")
            assert rep_a_list.status_code == 200, rep_a_list.text
            assert rep_a_list.json()["total"] == 1
            assert rep_a_list.json()["items"][0]["deal_id"] == no_rel_deal
            rep_a_detail = await _api(
                conn, rep_a_user, "GET", f"/api/deals/by-lead/{no_rel_lead}"
            )
            assert rep_a_detail.status_code == 200, rep_a_detail.text
            rep_a_ready = await _api(
                conn, rep_a_user, "GET", f"/api/deal-workflow/deals/{no_rel_deal}/readiness"
            )
            assert rep_a_ready.status_code == 200
            assert rep_a_ready.json()["permissions"]["can_record_evidence"] is True
            assert rep_a_ready.json()["permissions"]["can_release"] is False
            evidence = await _api(
                conn,
                rep_a_user,
                "POST",
                f"/api/deal-workflow/deals/{no_rel_deal}/contract-evidence",
                json={
                    "evidence_type": "external",
                    "reference": "canonical-owner-evidence",
                    "executed_at": _iso(),
                },
            )
            assert evidence.status_code == 200, evidence.text
            rep_a_ready = await _api(
                conn, rep_a_user, "GET", f"/api/deal-workflow/deals/{no_rel_deal}/readiness"
            )
            assert rep_a_ready.status_code == 200
            assert rep_a_ready.json()["permissions"]["can_release"] is True

            # Canonical transfer moves opportunity authority to the recipient.
            await _assign_opportunity_owner(conn, fx, no_rel_lead, rep_b)
            rep_a_ready = await _api(
                conn, rep_a_user, "GET", f"/api/deal-workflow/deals/{no_rel_deal}/readiness"
            )
            assert rep_a_ready.status_code == 200
            assert rep_a_ready.json()["permissions"]["can_release"] is False
            assert (
                await _api(
                    conn,
                    rep_a_user,
                    "POST",
                    f"/api/deal-workflow/deals/{no_rel_deal}/contract-evidence",
                    json={
                        "evidence_type": "external",
                        "reference": "former-owner-evidence",
                        "executed_at": _iso(),
                    },
                )
            ).status_code == 403
            rep_b_detail = await _api(
                conn, rep_b_user, "GET", f"/api/deals/by-lead/{no_rel_lead}"
            )
            assert rep_b_detail.status_code == 200, rep_b_detail.text
            rep_b_ready = await _api(
                conn, rep_b_user, "GET", f"/api/deal-workflow/deals/{no_rel_deal}/readiness"
            )
            assert rep_b_ready.status_code == 200
            assert rep_b_ready.json()["permissions"]["can_release"] is True

            # Domain revocation removes current release/readiness/evidence
            # authorization even for the canonical owner.
            await _set_access(conn, rep_b)
            rep_b_revoked = await _live_user(conn, rep_b)
            assert (
                await _api(
                    conn, rep_b_revoked, "GET", f"/api/deals/by-lead/{no_rel_lead}"
                )
            ).status_code == 403
            assert (
                await _api(
                    conn,
                    rep_b_revoked,
                    "GET",
                    f"/api/deal-workflow/deals/{no_rel_deal}/readiness",
                )
            ).status_code == 403
            assert (
                await _api(
                    conn,
                    rep_b_revoked,
                    "POST",
                    f"/api/deal-workflow/deals/{no_rel_deal}/contract-evidence",
                    json={
                        "evidence_type": "external",
                        "reference": "revoked-owner-evidence",
                        "executed_at": _iso(),
                    },
                )
            ).status_code == 403
            assert (
                await _api(
                    conn,
                    rep_b_revoked,
                    "POST",
                    f"/api/deal-workflow/deals/{no_rel_deal}/release",
                    json={"note": "revoked", "release_to_queue": True},
                )
            ).status_code == 403
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_phase5e_disabled_phase5d_record_compatibility_and_flag_combos(monkeypatch):
    _set_flags(monkeypatch, PHASE5E_ENABLED="false")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            mgr = fx.operator_ids["mgr"]
            rep_a = fx.operator_ids["rep-a"]
            agent_only = fx.operator_ids["agentonly"]
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(conn, agent_only, prospect=1, agent=1)
            task_only_id = await _add_operator(conn, fx, "off-task")
            await _set_access(conn, task_only_id)
            cap_only_id = await _add_operator(conn, fx, "off-cap")
            await _set_access(conn, cap_only_id, can_coordinate_transactions=1)

            buyer_id = await fx.add_buyer("offbuyer", owner=rep_a, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "offmain",
                lead_owner=rep_a,
                opp_owner=rep_a,
                created_by=admin,
                buyer_id=buyer_id,
                released=False,
            )
            buyer_only_id = await _add_operator(conn, fx, "off-buyer")
            await _set_access(conn, buyer_only_id, buyer=1)
            await conn.execute(
                "UPDATE buyers SET assigned_representative_id = $1 WHERE id = $2",
                buyer_only_id,
                buyer_id,
            )
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Explicit 5D task involvement",
                responsible_operator_id=rep_a,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Task-only non-domain task",
                responsible_operator_id=task_only_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )

            rep_a_user = await _live_user(conn, rep_a)
            rep_a_list = await _api(conn, rep_a_user, "GET", "/api/deals")
            assert rep_a_list.status_code == 200
            assert rep_a_list.json()["total"] == 1
            assert (
                await _api(conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 200

            buyer_user = await _live_user(conn, buyer_only_id)
            assert (
                await _api(conn, buyer_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 200

            # Relationship-only ownership keeps 5D involvement (prospect access)
            # but gains no opportunity release authority.
            agent_id = await fx.add_agent("offrel", owner=agent_only, status="Active")
            rel_deal, rel_lead = await _make_deal(
                conn,
                fx,
                "offrel",
                lead_owner=agent_only,
                created_by=admin,
                agent_id=agent_id,
                contract_done=False,
                released=False,
            )
            agent_user = await _live_user(conn, agent_only)
            assert (
                await _api(conn, agent_user, "GET", f"/api/deals/by-lead/{rel_lead}")
            ).status_code == 200
            rel_ready = await _api(
                conn, agent_user, "GET", f"/api/deal-workflow/deals/{rel_deal}/readiness"
            )
            assert rel_ready.status_code == 200
            assert rel_ready.json()["permissions"]["can_release"] is False

            # Task-only records have no Phase 5D domain authorization.
            task_user = await _live_user(conn, task_only_id)
            assert (await _api(conn, task_user, "GET", "/api/deals")).status_code == 403
            assert (
                await _api(conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 403
            assert (
                await _api(conn, task_user, "GET", "/api/deal-workflow/tasks")
            ).status_code == 404

            # Scoped manager keeps 5D team management/release authority.
            mgr_user = await _live_user(conn, mgr)
            mgr_list = await _api(conn, mgr_user, "GET", "/api/deals?scope=team")
            assert mgr_list.status_code == 200
            assert any(item["deal_id"] == deal_id for item in mgr_list.json()["items"])
            mgr_ready = await _api(
                conn, mgr_user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
            )
            assert mgr_ready.status_code == 200
            assert mgr_ready.json()["permissions"]["can_release"] is True

            # Phase 5E enabled + Phase 5D disabled behaves like Phase 4 for
            # record access: prospect domain remains, capability-only denied.
            monkeypatch.setenv("PHASE5E_ENABLED", "true")
            monkeypatch.setenv("PHASE5D_ENABLED", "false")
            task_only_user = await _live_user(conn, task_only_id)
            assert (
                await _api(conn, task_only_user, "GET", "/api/deals")
            ).status_code == 403
            assert (
                await _api(
                    conn, task_only_user, "GET", f"/api/deals/by-lead/{lead_id}"
                )
            ).status_code == 403
            cap_only = await _live_user(conn, cap_only_id)
            assert (await _api(conn, cap_only, "GET", "/api/deals")).status_code == 403
            rep_a_user = await _live_user(conn, rep_a)
            assert (
                await _api(conn, rep_a_user, "GET", "/api/deals?scope=mine")
            ).status_code == 200
            assert (
                await _api(conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 200
            monkeypatch.setenv("PHASE5D_ENABLED", "true")

            # With Phase 5E restored, task-only record access returns.
            task_only_user = await _live_user(conn, task_only_id)
            task_detail = await _api(
                conn, task_only_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert task_detail.status_code == 200, task_detail.text
            task_list = await _api(conn, task_only_user, "GET", "/api/deals")
            assert task_list.status_code == 200
            assert task_list.json()["total"] == 1
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_task_only_list_authorization_precedes_count_and_pagination(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            task_user_id = await _add_operator(conn, fx, "page-task")
            await _set_access(conn, task_user_id)
            task_deals: list[str] = []
            task_leads: list[str] = []
            for index in range(3):
                deal_id, lead_id = await _make_deal(
                    conn,
                    fx,
                    f"pagetask{index}",
                    opp_owner=admin,
                    lead_owner=admin,
                    created_by=admin,
                    released=True,
                )
                task_deals.append(deal_id)
                task_leads.append(lead_id)
                await _insert_task(
                    conn,
                    fx,
                    deal_id=deal_id,
                    lead_id=lead_id,
                    title=f"Paged task {index}",
                    responsible_operator_id=task_user_id,
                    due_at=_iso(datetime.now(timezone.utc) + timedelta(days=index + 1)),
                )
            history_deals: list[str] = []
            history_leads: list[str] = []
            now = _iso()
            for index in range(2):
                deal_id, lead_id = await _make_deal(
                    conn,
                    fx,
                    f"pagehist{index}",
                    opp_owner=admin,
                    lead_owner=admin,
                    created_by=admin,
                    released=True,
                )
                history_deals.append(deal_id)
                history_leads.append(lead_id)
                await conn.execute(
                    """
                    INSERT INTO relationship_contributions (
                        id, organization_id, entity_type, entity_id, lead_id,
                        operator_id, contribution_type, source_type, source_id,
                        occurred_at, attribution_basis, metadata_json, created_at
                    ) VALUES ($1,$2,'deal',$3,$4,$5,'assignment_secured','test',
                              $3,$6,'recorded','{}',$6)
                    """,
                    str(uuid.uuid4()),
                    fx.org_id,
                    deal_id,
                    lead_id,
                    task_user_id,
                    now,
                )

            task_user = await _live_user(conn, task_user_id)
            seen: list[str] = []
            for page in (1, 2):
                response = await _api(
                    conn,
                    task_user,
                    "GET",
                    f"/api/deals?scope=mine&per_page=2&page={page}",
                )
                assert response.status_code == 200, response.text
                body = response.json()
                assert body["total"] == 3
                assert body["pages"] == 2
                seen.extend(item["deal_id"] for item in body["items"])
            assert sorted(seen) == sorted(task_deals)
            assert not set(seen) & set(history_deals)
            for lead_id in history_leads:
                assert (
                    await _api(conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}")
                ).status_code == 403
            for lead_id in task_leads:
                assert (
                    await _api(conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}")
                ).status_code == 200

            # Company scope for admin still sees all legitimate deals.
            admin_user = await _live_user(conn, admin)
            admin_list = await _api(conn, admin_user, "GET", "/api/deals?per_page=100")
            assert admin_list.status_code == 200
            assert admin_list.json()["total"] == 5
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_task_and_assignment_evidence_redaction_for_restricted_participants(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            task_only_id = await _add_operator(conn, fx, "evid-task")
            buyer_only_id = await _add_operator(conn, fx, "evid-buyer")
            fin_only_id = await _add_operator(conn, fx, "evid-fin")
            await _set_access(conn, task_only_id)
            await _set_access(conn, buyer_only_id, buyer=1)
            await _set_access(conn, fin_only_id, can_view_deal_financials=1)
            await _set_access(conn, rep_a, prospect=1)

            buyer_id = await fx.add_buyer("evidbuyer", owner=buyer_only_id, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "evidence",
                opp_owner=rep_a,
                lead_owner=rep_a,
                created_by=admin,
                buyer_id=buyer_id,
                disposal_owner=rep_b,
                released=True,
            )
            now = _iso()
            await conn.execute(
                """
                INSERT INTO relationship_contributions (
                    id, organization_id, entity_type, entity_id, lead_id,
                    operator_id, contribution_type, source_type, source_id,
                    occurred_at, attribution_basis, metadata_json, created_at
                ) VALUES ($1,$2,'deal',$3,$4,$5,'deal_financial_review','test',
                          $3,$6,'recorded','{}',$6)
                """,
                f"rc-{uuid.uuid4().hex[:8]}",
                fx.org_id,
                deal_id,
                lead_id,
                fin_only_id,
                now,
            )
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    offer_amount_cents, notes, created_by_operator_id,
                    updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'selected',12000000,'buyer note',
                          $6,$6,$7,$7)
                """,
                f"eng-{uuid.uuid4().hex[:8]}",
                fx.org_id,
                deal_id,
                lead_id,
                buyer_id,
                rep_b,
                now,
            )
            task_id = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Evidence redaction task",
                responsible_operator_id=task_only_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
                status="completed",
            )
            await conn.execute(
                """
                UPDATE deal_tasks
                   SET completion_evidence = 'secret-completion-evidence',
                       completion_notes = 'secret-completion-notes'
                 WHERE id = $1
                """,
                task_id,
            )
            await conn.execute(
                """
                INSERT INTO deal_task_events (
                    id, organization_id, task_id, deal_id, event_type,
                    actor_operator_id, from_status, to_status, reason,
                    metadata_json, created_at
                ) VALUES ($1,$2,$3,$4,'completed',$5,'pending','completed',
                          'secret completion reason',
                          $6,$7)
                """,
                f"te-{uuid.uuid4().hex[:8]}",
                fx.org_id,
                task_id,
                deal_id,
                admin,
                json.dumps(
                    {
                        "completion_evidence": "secret-evidence",
                        "reopened_from": {
                            "status": "completed",
                            "completion_evidence": "nested-secret",
                        },
                    }
                ),
                now,
            )
            await _insert_deal_event(
                conn,
                organization_id=fx.org_id,
                deal_id=deal_id,
                lead_id=lead_id,
                event_type="task_completed",
                from_stage="assignment_pending",
                to_stage="assignment_pending",
                actor_operator_id=admin,
                performed_by_operator_id=None,
                buyer_id=None,
                notes="secret completion evidence in event notes",
                evidence_reference="secret-evidence-reference",
                occurred_at=now,
                metadata={
                    "completion_evidence": "secret-event-evidence",
                    "reopened_from": {"completion_evidence": "nested-event-secret"},
                    "safe": True,
                },
            )
            agreement_id = f"agr-{uuid.uuid4().hex[:8]}"
            await conn.execute(
                """
                INSERT INTO deal_assignment_agreements (
                    id, organization_id, deal_id, lead_id, buyer_id,
                    source_type, status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'generated','executed',$6,$6)
                """,
                agreement_id,
                fx.org_id,
                deal_id,
                lead_id,
                buyer_id,
                now,
            )
            await conn.execute(
                """
                UPDATE deal_assignment_agreements
                   SET execution_evidence = 'signed-agreement-doc',
                       execution_notes = 'secret-buyer-execution-note',
                       provider_error = 'buyer-restricted@example.com',
                       provider_response_json = $2
                 WHERE id = $1
                """,
                agreement_id,
                json.dumps(
                    {
                        "buyer_id": buyer_id,
                        "buyer_name": "Restricted Buyer",
                        "offer_amount_cents": 12000000,
                        "safe": True,
                    }
                ),
            )
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_execution_evidence_type = 'external',
                       assignment_execution_evidence_document_id = 'secret-doc-id',
                       assignment_execution_evidence_reference = 'secret-evidence-ref',
                       assignment_execution_evidence_recorded_by_operator_id = $2,
                       assignment_execution_evidence_recorded_at = $3
                 WHERE id = $1
                """,
                deal_id,
                rep_b,
                now,
            )

            def _assert_no_evidence_key(value: Any) -> None:
                if isinstance(value, dict):
                    for key, nested in value.items():
                        assert "completion_evidence" not in str(key)
                        assert "completion_notes" not in str(key)
                        _assert_no_evidence_key(nested)
                elif isinstance(value, list):
                    for entry in value:
                        _assert_no_evidence_key(entry)

            task_user = await _live_user(conn, task_only_id)
            task_detail = await _api(
                conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert task_detail.status_code == 200, task_detail.text
            task_body = task_detail.json()
            task_event = next(
                ev for ev in task_body["events"] if ev["event_type"] == "task_completed"
            )
            assert task_event["notes"] is None
            assert task_event["evidence_reference"] is None
            task_meta = json.loads(task_event["metadata_json"])
            _assert_no_evidence_key(task_meta)
            assert task_meta["safe"] is True

            deal_tasks = await _api(
                conn,
                task_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/tasks?status=all",
            )
            assert deal_tasks.status_code == 200, deal_tasks.text
            deal_task = next(
                t for t in deal_tasks.json()["tasks"] if t["id"] == task_id
            )
            assert deal_task["completion_evidence"] is None
            assert deal_task["completion_notes"] is None

            cross_deal = await _api(
                conn, task_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert cross_deal.status_code == 200
            cross_task = next(
                t for t in cross_deal.json()["tasks"] if t["id"] == task_id
            )
            assert cross_task["completion_evidence"] is None
            assert cross_task["completion_notes"] is None

            task_single = await _api(
                conn,
                task_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/tasks/{task_id}",
            )
            assert task_single.status_code == 200, task_single.text
            single_body = task_single.json()
            assert single_body["task"]["completion_evidence"] is None
            assert single_body["task"]["completion_notes"] is None
            single_event = next(
                ev for ev in single_body["events"] if ev["event_type"] == "completed"
            )
            assert single_event["reason"] is None
            _assert_no_evidence_key(single_event["metadata"])

            overview = await _api(
                conn,
                task_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
            )
            assert overview.status_code == 200, overview.text
            ov = overview.json()
            assert ov["assignment_execution_evidence"]["document_id"] is None
            assert ov["assignment_execution_evidence"]["reference"] is None
            agreement = next(
                a for a in ov["agreements"] if a["id"] == agreement_id
            )
            assert agreement["execution_evidence"] is None
            assert agreement["execution_notes"] is None
            assert agreement["provider_error"] is None
            assert agreement["provider_response"] is None

            buyer_user = await _live_user(conn, buyer_only_id)
            buyer_detail = await _api(
                conn, buyer_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert buyer_detail.status_code == 200, buyer_detail.text
            buyer_body = buyer_detail.json()
            assert buyer_body["engagements"][0]["offer_amount_cents"] is None
            assert buyer_body["engagements"][0]["offer_amount"] is None
            assert buyer_body["engagements"][0]["buyer_name"] == "Buyer evidbuyer"
            buyer_event = next(
                ev
                for ev in buyer_body["events"]
                if ev["event_type"] == "task_completed"
            )
            assert buyer_event["notes"] is None
            assert buyer_event["evidence_reference"] is None
            _assert_no_evidence_key(json.loads(buyer_event["metadata_json"]))
            buyer_overview = await _api(
                conn,
                buyer_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
            )
            assert buyer_overview.status_code == 200, buyer_overview.text
            bov = buyer_overview.json()
            assert bov["assignment_execution_evidence"]["document_id"] is None
            assert bov["assignment_execution_evidence"]["reference"] is None
            buyer_agreement = next(
                a for a in bov["agreements"] if a["id"] == agreement_id
            )
            assert buyer_agreement["execution_evidence"] is None
            assert buyer_agreement["execution_notes"] is None
            assert buyer_agreement["provider_error"] == "buyer-restricted@example.com"
            assert buyer_agreement["provider_response"] is not None
            assert "offer_amount_cents" not in buyer_agreement["provider_response"]
            assert buyer_agreement["provider_response"]["buyer_id"] == buyer_id

            fin_user = await _live_user(conn, fin_only_id)
            fin_detail = await _api(
                conn, fin_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert fin_detail.status_code == 200, fin_detail.text
            fin_body = fin_detail.json()
            fin_event = next(
                ev
                for ev in fin_body["events"]
                if ev["event_type"] == "task_completed"
            )
            assert fin_event["notes"] == "secret completion evidence in event notes"
            assert fin_event["evidence_reference"] == "secret-evidence-reference"
            fin_meta = json.loads(fin_event["metadata_json"])
            assert fin_meta["completion_evidence"] == "secret-event-evidence"
            assert fin_body["engagements"] == []
            fin_overview = await _api(
                conn,
                fin_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
            )
            assert fin_overview.status_code == 200, fin_overview.text
            fov = fin_overview.json()
            assert fov["assignment_execution_evidence"]["document_id"] == "secret-doc-id"
            assert fov["assignment_execution_evidence"]["reference"] == "secret-evidence-ref"
            fin_agreement = next(
                a for a in fov["agreements"] if a["id"] == agreement_id
            )
            assert fin_agreement["execution_evidence"] == "signed-agreement-doc"
            assert fin_agreement["execution_notes"] is None
            assert fin_agreement["provider_error"] is None
            assert fin_agreement["provider_response"] is None
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_closing_only_capability_deal_readiness_and_task_restrictions(monkeypatch):
    """Phase 5E.7: independent closing capability works without coordination
    capability, remains field-redacted, and cannot operate coordination tasks;
    mismatched task deep links do not cross deals."""
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            closing_id = await _add_operator(conn, fx, "tc-closing-only")
            await _set_access(conn, closing_id, can_close_transactions=1)
            tc_id = await _add_operator(conn, fx, "tc-coord-only")
            await _set_access(conn, tc_id, can_coordinate_transactions=1)
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "closing-only",
                lead_owner=rep_a,
                opp_owner=rep_a,
                created_by=admin,
                released=True,
                tc_owner=None,
            )
            await _assign_responsibility(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                department="transaction_coordination",
                operator_id=closing_id,
                assigned_by=admin,
            )
            task_id = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Coordinate closing package",
                department="transaction_coordination",
                responsible_operator_id=tc_id,
                task_type="closing_completion",
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            other_deal_id, other_lead_id = await _make_deal(
                conn,
                fx,
                "closing-only-other",
                lead_owner=rep_b,
                opp_owner=rep_b,
                created_by=admin,
                released=True,
                tc_owner=closing_id,
            )
            other_task_id = await _insert_task(
                conn,
                fx,
                deal_id=other_deal_id,
                lead_id=other_lead_id,
                title="Other deal closing task",
                department="transaction_coordination",
                responsible_operator_id=rep_b,
            )
            await _insert_receipt(
                conn, fx, deal_id, lead_id, recorded_by=admin
            )

            closing_user = await _live_user(conn, closing_id)
            context = await _api(conn, closing_user, "GET", "/api/workspaces/context")
            assert context.status_code == 200, context.text
            body = context.json()
            workspaces = {w["key"]: w for w in body["workspaces"]}
            assert set(workspaces) == {"transaction_coordination"}
            assert [m["key"] for m in workspaces["transaction_coordination"]["modules"]] == [
                "transaction_coordination.deals",
                "transaction_coordination.closing_readiness",
            ]
            assert [m["key"] for m in body["personal_modules"]] == ["personal.calendar"]

            closing_deals = await _api(
                conn,
                closing_user,
                "GET",
                "/api/deals?scope=mine&responsibility=transaction_coordination",
            )
            assert closing_deals.status_code == 200, closing_deals.text
            assert {item["deal_id"] for item in closing_deals.json()["items"]} == {
                deal_id,
                other_deal_id,
            }

            closing_detail = await _api(
                conn, closing_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert closing_detail.status_code == 200, closing_detail.text
            detail = closing_detail.json()
            perms = detail["permissions"]
            assert perms["can_read"] is True
            assert perms["can_close"] is True
            assert perms["can_close_transactions"] is True
            assert perms["can_coordinate_transactions"] is False
            assert perms["can_manage_responsibilities"] is False
            assert perms["can_view_disposition_financials"] is False
            assert perms["can_view_buyer_details"] is False
            assert detail["receipts"] == []
            assert detail["deal"]["buyer_assignment_price_cents"] is None
            assert detail["deal"]["expected_assignment_fee_cents"] is None

            readiness = await _api(
                conn,
                closing_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/closing-readiness",
            )
            assert readiness.status_code == 200, readiness.text
            ready_body = readiness.json()
            assert ready_body["permissions"]["can_close"] is True
            assert ready_body["permissions"]["can_manage_tasks"] is False
            assert ready_body["permissions"]["can_record_exception"] is False
            assert ready_body["tasks"][0]["id"] == task_id

            denied_complete = await _api(
                conn,
                closing_user,
                "PATCH",
                f"/api/deal-workflow/deals/{deal_id}/tasks/{task_id}",
                json={
                    "status": "completed",
                    "completion_evidence": "closing-only must not complete coordination task",
                },
            )
            assert denied_complete.status_code == 403

            mismatched_task = await _api(
                conn,
                closing_user,
                "GET",
                f"/api/deal-workflow/deals/{deal_id}/tasks/{other_task_id}",
            )
            assert mismatched_task.status_code == 404

            denied_handoff = await _api(
                conn,
                closing_user,
                "POST",
                f"/api/deal-workflow/deals/{deal_id}/handoffs",
                json={
                    "department": "transaction_coordination",
                    "to_operator_id": None,
                    "queue_offer": True,
                    "request_note": "closing-only must not create coordination handoff",
                },
            )
            assert denied_handoff.status_code == 403

            task_before = await conn.fetchrow(
                "SELECT status FROM deal_tasks WHERE id = $1", task_id
            )
            assert task_before["status"] == "pending"
            deal_before = await conn.fetchrow(
                "SELECT stage, closed_at FROM deals WHERE id = $1", deal_id
            )
            assert deal_before["closed_at"] is None
        finally:
            await fx.cleanup()

    asyncio.run(run())
