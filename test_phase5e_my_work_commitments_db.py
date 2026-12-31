"""Phase 5E.4 canonical personal commitment coverage and My Work backend regressions."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

import commitments.service as commitments_service
from commitments.router import router as commitments_router
from commitments.service import _local_day_bounds
from core.deps import get_current_user, get_db
from test_phase2_communication_db import Fixture, _connect
from test_phase5b_commitments_db import _insert_callback_obligation, _insert_event
from test_phase5d_responsibilities_db import _add_operator
from test_phase5e_deal_access_db import (
    _insert_task,
    _make_deal,
    _set_access,
    _set_flags,
)
from test_phase5e_workspaces_db import _live_user as _live_workspace_user
from test_phase5e_workspaces_db import _set_affiliations
from workspaces.router import router as workspaces_router

UTC = timezone.utc


def _iso(dt: datetime | None = None) -> str:
    return (dt or datetime.now(UTC)).isoformat()


async def _cleanup(conn, fx: Fixture) -> None:
    orgs = [fx.org_id, fx.org2_id]
    for stmt in (
        "DELETE FROM deal_task_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_tasks WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_handoff_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_handoffs WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_responsibilities WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deals WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM communication_obligation_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM communication_obligation_sources WHERE obligation_id IN (SELECT id FROM communication_obligations WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM event_reschedule_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM event_assignment_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM organization_analytics_settings WHERE organization_id = ANY($1::TEXT[])",
    ):
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass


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


async def _insert_queue_handoff(
    conn,
    fx: Fixture,
    *,
    deal_id: str,
    lead_id: str,
    department: str = "dispositions",
    from_operator_id: str,
    status: str = "pending",
) -> str:
    handoff_id = f"handoff-{uuid.uuid4().hex[:10]}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_handoffs (
            id, organization_id, deal_id, lead_id, department, status,
            from_operator_id, to_operator_id, initiated_by_operator_id,
            queue_offer, expected_operator_id, request_note,
            management_assignment, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,NULL,$7,1,NULL,$8,0,$9,$9)
        """,
        handoff_id,
        fx.org_id,
        deal_id,
        lead_id,
        department,
        status,
        from_operator_id,
        "Queue offer for commitment test",
        now,
    )
    return handoff_id


def test_capability_only_deal_and_task_commitments_and_dedupe(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            disposition = await _add_operator(conn, fx, "commit-dispo")
            await _set_access(conn, disposition, can_manage_dispositions=1)
            await _set_affiliations(
                conn,
                disposition,
                primary_department="dispositions",
                departments=("dispositions",),
                responsibilities=("deal_marketing", "assignment_coordination"),
            )
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "commitdispo",
                lead_owner=disposition,
                opp_owner=admin,
                created_by=admin,
                released=True,
            )
            handoff_id = await _insert_queue_handoff(
                conn, fx, deal_id=deal_id, lead_id=lead_id,
                from_operator_id=disposition,
            )
            # An ordinary lead follow-up and immediate callback must not leak
            # into a capability-only participant's personal commitments.
            now = datetime.now(UTC)
            await _insert_event(
                conn, fx, contact_type="lead", contact_id=lead_id,
                event_time=_iso(now + timedelta(hours=2)),
                purpose="follow_up", assigned=disposition,
            )
            await _insert_callback_obligation(
                conn, fx, contact_type="lead", contact_id=lead_id,
                assigned=disposition, state="needs_callback",
            )
            user = await _live_workspace_user(conn, disposition)
            summary_res = await _get(conn, user, "/api/commitments/summary")
            assert summary_res.status_code == 200
            summary = summary_res.json()
            assert summary["domains"] == []
            assert summary["includes_deal_commitments"] is True
            assert summary["due_today"] >= 1
            assert "deal" in summary["by_domain"]
            preview_types = {item["type"] for item in summary["preview"]}
            assert "deal_handoff" in preview_types
            assert "callback" not in preview_types
            assert "follow_up" not in preview_types

            list_res = await _get(conn, user, "/api/commitments?status=all")
            assert list_res.status_code == 200
            body = list_res.json()
            items = body["items"]
            by_id = {item["commitment_id"]: item for item in items}
            assert f"deal_handoff:{handoff_id}" in by_id
            assert all(
                item["type"] in {"deal_handoff", "transaction_task", "assignment_execution"}
                for item in items
            )
            assert len({item["commitment_id"] for item in items}) == len(items)
            hold = by_id[f"deal_handoff:{handoff_id}"]
            assert hold["immediate"] is True
            assert hold["metadata"]["address"]
            assert hold["contact_name"] is None
            assert hold["contact_phone"] is None
            assert body["errors"] == []

            forbidden = await _get(conn, user, "/api/commitments?domain=lead")
            assert forbidden.status_code == 403
            assert forbidden.json()["detail"]["type"].endswith("/forbidden")
            other_scope = await _get(
                conn, user, f"/api/commitments/summary?operator_id={admin}",
            )
            assert other_scope.status_code == 403

            context_res = await _get(conn, user, "/api/workspaces/context")
            assert context_res.status_code == 200
            context = context_res.json()
            personal = [m["key"] for m in context["personal_modules"]]
            assert "personal.commitments" in personal
            assert "personal.deal_handoffs" in personal
            assert "personal.agent_work" not in personal
            assert "personal.buyer_work" not in personal
            assert "personal.seller_work" not in personal
            assert "acquisitions.direct_to_seller" not in personal

            # Task-only participant: explicit task ownership yields canonical
            # transaction task commitments including immediate and overdue.
            task_only = await _add_operator(conn, fx, "commit-task")
            await _set_access(conn, task_only)
            prior_month = now - timedelta(days=45)
            task_overdue = await _insert_task(
                conn, fx, deal_id=deal_id, lead_id=lead_id,
                title="Prior month closing task",
                responsible_operator_id=task_only,
                due_at=_iso(prior_month),
            )
            task_immediate = await _insert_task(
                conn, fx, deal_id=deal_id, lead_id=lead_id,
                title="Immediate no-deadline task",
                responsible_operator_id=task_only,
                due_at=None,
            )
            task_user = await _live_workspace_user(conn, task_only)
            task_summary_res = await _get(conn, task_user, "/api/commitments/summary")
            assert task_summary_res.status_code == 200
            task_summary = task_summary_res.json()
            assert task_summary["overdue"] >= 1
            assert task_summary["due_today"] >= 1
            task_preview_ids = {
                item["commitment_id"] for item in task_summary["preview"]
            }
            assert f"deal_task:{task_overdue}" in task_preview_ids
            assert f"deal_task:{task_immediate}" in task_preview_ids
            task_list_res = await _get(conn, task_user, "/api/commitments?status=all")
            task_items = task_list_res.json()["items"]
            task_ids = {item["commitment_id"] for item in task_items}
            assert f"deal_task:{task_overdue}" in task_ids
            assert f"deal_task:{task_immediate}" in task_ids
            assert all(item["type"] == "transaction_task" for item in task_items)
            assert all(item["contact_name"] is None for item in task_items)
            assert (await _get(conn, task_user, "/api/commitments?domain=buyer")).status_code == 403

            # Buyer-domain participant with deal capability receives buyer AND
            # deal commitments without duplicate canonical ids.
            dual = await _add_operator(conn, fx, "commit-dual")
            await _set_access(conn, dual, buyer=1, can_manage_dispositions=1)
            await _set_affiliations(
                conn, dual, primary_department="dispositions",
                departments=("dispositions",),
            )
            buyer_id = await fx.add_buyer("commitdual", phone="6155559901", owner=dual)
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time=_iso(now + timedelta(minutes=5)),
                purpose="follow_up", assigned=dual,
            )
            dual_user = await _live_workspace_user(conn, dual)
            dual_list_res = await _get(conn, dual_user, "/api/commitments?status=all")
            assert dual_list_res.status_code == 200
            dual_items = dual_list_res.json()["items"]
            dual_ids = [item["commitment_id"] for item in dual_items]
            assert len(dual_ids) == len(set(dual_ids))
            dual_types = {item["type"] for item in dual_items}
            assert "follow_up" in dual_types
            assert "deal_handoff" in dual_types
            buyer_item = next(item for item in dual_items if item["type"] == "follow_up")
            assert buyer_item["contact_name"]
            dual_summary = (await _get(conn, dual_user, "/api/commitments/summary")).json()
            assert dual_summary["total_open"] == len(dual_items)
            assert dual_summary["by_domain"]["buyer"]["due_today"] >= 1
            assert "deal" in dual_summary["by_domain"]
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    asyncio.run(run())


def test_partial_commitment_failure_reporting(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            dual = await _add_operator(conn, fx, "commit-partial")
            await _set_access(conn, dual, buyer=1, can_manage_dispositions=1)
            await _set_affiliations(
                conn, dual, primary_department="dispositions",
                departments=("dispositions",),
            )
            deal_id, lead_id = await _make_deal(
                conn, fx, "commitpartial",
                lead_owner=admin, opp_owner=admin, created_by=admin, released=True,
            )
            handoff_id = await _insert_queue_handoff(
                conn, fx, deal_id=deal_id, lead_id=lead_id,
                from_operator_id=admin,
            )
            buyer_id = await fx.add_buyer("commitpartial", phone="6155559911", owner=dual)
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time=_iso(datetime.now(UTC) + timedelta(hours=1)),
                purpose="follow_up", assigned=dual,
            )
            original = commitments_service.collect_operator_commitments

            async def flaky(db, *, entity, organization_id, operator_id, now=None, include_beyond_horizon=False):
                if entity == "buyer":
                    raise RuntimeError("buyer source unavailable")
                return await original(
                    db, entity=entity, organization_id=organization_id,
                    operator_id=operator_id, now=now,
                    include_beyond_horizon=include_beyond_horizon,
                )

            monkeypatch.setattr(
                commitments_service, "collect_operator_commitments", flaky,
            )
            user = await _live_workspace_user(conn, dual)
            summary_res = await _get(conn, user, "/api/commitments/summary")
            assert summary_res.status_code == 200
            summary = summary_res.json()
            assert [e["source"] for e in summary["errors"]] == ["buyer"]
            assert "buyer commitments could not be loaded" in summary["errors"][0]["message"]
            assert any(
                item["commitment_id"] == f"deal_handoff:{handoff_id}"
                for item in summary["preview"]
            )
            list_res = await _get(conn, user, "/api/commitments?status=all")
            assert list_res.status_code == 200
            body = list_res.json()
            assert [e["source"] for e in body["errors"]] == ["buyer"]
            assert f"deal_handoff:{handoff_id}" in {
                item["commitment_id"] for item in body["items"]
            }
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    asyncio.run(run())


def test_organization_timezone_dst_and_commitment_classification(monkeypatch):
    _set_flags(monkeypatch)
    fixed_now = datetime(2026, 3, 8, 7, 30, tzinfo=UTC)  # 03:30 EDT on DST spring-forward day
    monkeypatch.setattr(commitments_service, "_now", lambda: fixed_now)

    # Spring-forward day is 23 hours; fall-back day is 25 hours.
    spring_start, spring_end = _local_day_bounds(fixed_now, "America/New_York")
    assert (spring_end - spring_start).total_seconds() == 23 * 3600
    fall_now = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    fall_start, fall_end = _local_day_bounds(fall_now, "America/New_York")
    assert (fall_end - fall_start).total_seconds() == 25 * 3600

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep = fx.operator_ids["rep-a"]
            await conn.execute(
                """
                INSERT INTO organization_analytics_settings (
                    organization_id, timezone, ranking_thresholds_json,
                    workload_thresholds_json, cohort_windows_json, updated_at
                ) VALUES ($1,'America/New_York','{}','{}','[]',$2)
                ON CONFLICT (organization_id) DO UPDATE SET timezone = 'America/New_York'
                """,
                fx.org_id,
                _iso(),
            )
            buyer_id = await fx.add_buyer("dst", phone="6155559921", owner=rep)
            # Local 2026-03-08 23:00 EDT -> due today.
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-03-09T03:00:00+00:00",
                purpose="follow_up", assigned=rep,
            )
            # Local 2026-03-09 00:30 EDT -> tomorrow, not due today.
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-03-09T04:30:00+00:00",
                purpose="follow_up", assigned=rep,
            )
            # Prior-month overdue obligation.
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-01-15T15:00:00+00:00",
                purpose="follow_up", assigned=rep,
            )
            # Immediate unscheduled callback.
            await _insert_callback_obligation(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                assigned=rep, state="needs_callback",
            )
            user = fx.user("rep-a")
            summary_res = await _get(conn, user, "/api/commitments/summary")
            assert summary_res.status_code == 200
            summary = summary_res.json()
            assert summary["timezone"] == "America/New_York"
            assert summary["overdue"] >= 1
            assert summary["due_today"] >= 2
            preview_ids = {item["commitment_id"] for item in summary["preview"]}
            assert any("callback" in cid for cid in preview_ids)
            assert any(
                item["type"] == "follow_up"
                and item["due_today"]
                and item["deadline"].startswith("2026-03-09T03:00:00")
                for item in summary["preview"]
            )
            due_today_res = await _get(conn, user, "/api/commitments?status=due_today")
            assert due_today_res.status_code == 200
            due_items = due_today_res.json()["items"]
            assert all(item["due_today"] for item in due_items)
            assert not any(
                item["deadline"] and item["deadline"].startswith("2026-03-09T04:30:00")
                for item in due_items
            )
            overdue_res = await _get(conn, user, "/api/commitments?status=overdue")
            assert overdue_res.status_code == 200
            overdue_items = overdue_res.json()["items"]
            assert any(
                item["deadline"] and item["deadline"].startswith("2026-01-15T15:00:00")
                for item in overdue_items
            )
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    asyncio.run(run())
