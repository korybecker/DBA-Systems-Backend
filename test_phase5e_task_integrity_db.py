"""Phase 5E.2 canonical task responsibility and DST boundary regressions."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from analytics.performance import PerformanceAnalyticsService
from commitments.service import collect_operator_commitments
from deal_workflow.task_service import _task_day_bounds
from test_phase2_communication_db import Fixture, _connect
from test_phase5e_deal_access_db import (
    _api,
    _assign_opportunity_owner,
    _insert_task,
    _live_user,
    _make_deal,
    _set_access,
    _set_flags,
)


def _period_args() -> dict:
    end_day = datetime.now(timezone.utc).date() + timedelta(days=1)
    start_day = datetime.now(timezone.utc).date() - timedelta(days=14)
    return {
        "period": "custom",
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
    }


async def _task_commitment_ids(conn, fx: Fixture, operator_id: str) -> set[str]:
    items = await collect_operator_commitments(
        conn, entity="lead", organization_id=fx.org_id, operator_id=operator_id
    )
    return {item["commitment_id"] for item in items}


def test_canonical_task_responsibility_is_consistent_across_systems(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(
                conn,
                rep_b,
                prospect=1,
                can_coordinate_transactions=1,
            )
            agent_id = await fx.add_agent("taskagent", owner=rep_b, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "taskowner",
                lead_owner=rep_b,
                created_by=admin,
                agent_id=agent_id,
                released=True,
            )
            task_acq = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Acquisition department task",
                department="acquisitions",
                responsible_operator_id=None,
                due_at=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
            )
            task_tc = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="TC department task",
                department="transaction_coordination",
                responsible_operator_id=None,
                due_at=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
            )
            now = datetime.now(timezone.utc).isoformat()
            await conn.execute(
                """
                INSERT INTO deal_responsibilities (
                    id, organization_id, deal_id, lead_id, department, operator_id,
                    assignment_source, assigned_by_operator_id, assigned_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'transaction_coordination',$5,
                          'manager_assignment',$6,$7,$7,$7)
                """,
                f"dr-{fx.tag}-tc",
                fx.org_id,
                deal_id,
                lead_id,
                rep_b,
                admin,
                now,
            )

            # Relationship owner rep_b is not opportunity owner: the
            # acquisitions task has no effective responsible operator yet.
            rep_b_commitments = await _task_commitment_ids(conn, fx, rep_b)
            assert f"deal_task:{task_acq}" not in rep_b_commitments
            assert f"deal_task:{task_tc}" in rep_b_commitments

            rep_a_user = await _live_user(conn, rep_a)
            rep_b_user = await _live_user(conn, rep_b)
            rep_b_tasks = await _api(
                conn, rep_b_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert rep_b_tasks.status_code == 200
            rep_b_task_ids = {t["id"] for t in rep_b_tasks.json()["tasks"]}
            assert task_acq not in rep_b_task_ids
            assert task_tc in rep_b_task_ids

            admin_user = await _live_user(conn, admin)
            admin_tasks = await _api(
                conn,
                admin_user,
                "GET",
                "/api/deal-workflow/tasks?status=all&scope=company",
            )
            assert admin_tasks.status_code == 200
            admin_acq = next(
                t for t in admin_tasks.json()["tasks"] if t["id"] == task_acq
            )
            assert admin_acq["effective_responsible_operator_id"] is None

            # Analytics acquisition task responsibility must not credit the
            # agent relationship owner either.
            perf_before = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a, rep_b],
                is_admin=False,
                is_manager=True,
                **_period_args(),
            )
            rows_before = {r["operator_id"]: r for r in perf_before["people"]}
            assert rows_before[rep_b]["raw_counts"]["pending_transaction_tasks"] == 1
            assert rows_before[rep_a]["raw_counts"]["pending_transaction_tasks"] == 0

            # Canonical opportunity ownership creation (manager assignment)
            # grants acquisitions responsibility everywhere consistently.
            await _assign_opportunity_owner(conn, fx, lead_id, rep_a)
            rep_a_commitments = await _task_commitment_ids(conn, fx, rep_a)
            assert f"deal_task:{task_acq}" in rep_a_commitments
            assert f"deal_task:{task_tc}" not in rep_a_commitments
            rep_a_tasks = await _api(
                conn, rep_a_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert rep_a_tasks.status_code == 200
            assert {t["id"] for t in rep_a_tasks.json()["tasks"]} == {task_acq}
            admin_tasks = await _api(
                conn,
                admin_user,
                "GET",
                "/api/deal-workflow/tasks?status=all&scope=company",
            )
            admin_acq = next(
                t for t in admin_tasks.json()["tasks"] if t["id"] == task_acq
            )
            assert admin_acq["effective_responsible_operator_id"] == rep_a
            perf_after = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a, rep_b],
                is_admin=False,
                is_manager=True,
                **_period_args(),
            )
            rows_after = {r["operator_id"]: r for r in perf_after["people"]}
            assert rows_after[rep_a]["raw_counts"]["pending_transaction_tasks"] == 1
            assert rows_after[rep_b]["raw_counts"]["pending_transaction_tasks"] == 1

            # Explicit assignment overrides department responsibility.
            task_explicit = await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Explicit override task",
                department="acquisitions",
                responsible_operator_id=rep_b,
                due_at=(datetime.now(timezone.utc) + timedelta(days=2)).isoformat(),
            )
            assert f"deal_task:{task_explicit}" in await _task_commitment_ids(
                conn, fx, rep_b
            )
            assert f"deal_task:{task_explicit}" not in await _task_commitment_ids(
                conn, fx, rep_a
            )

            # Department-derived responsibility requires a live capability;
            # explicit assignment survives capability revocation.
            await _set_access(conn, rep_b, prospect=1)
            rep_b_user = await _live_user(conn, rep_b)
            assert f"deal_task:{task_tc}" not in await _task_commitment_ids(
                conn, fx, rep_b
            )
            assert f"deal_task:{task_explicit}" in await _task_commitment_ids(
                conn, fx, rep_b
            )
            rep_b_tasks = await _api(
                conn, rep_b_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert rep_b_tasks.status_code == 200
            rep_b_task_ids = {t["id"] for t in rep_b_tasks.json()["tasks"]}
            assert task_tc not in rep_b_task_ids
            assert task_explicit in rep_b_task_ids

            # Deleted opportunities are excluded from cross-deal task results
            # and commitment collectors while deal context stays reachable for
            # legitimate task responsibility before deletion.
            task_detail = await _api(
                conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert task_detail.status_code == 200, task_detail.text
            await conn.execute(
                "UPDATE leads SET deleted_at = $2 WHERE id = $1",
                lead_id,
                now,
            )
            rep_a_tasks = await _api(
                conn, rep_a_user, "GET", "/api/deal-workflow/tasks?status=all"
            )
            assert rep_a_tasks.status_code == 200
            assert rep_a_tasks.json()["total"] == 0
            admin_tasks = await _api(
                conn,
                admin_user,
                "GET",
                "/api/deal-workflow/tasks?status=all&scope=company",
            )
            assert admin_tasks.status_code == 200
            assert admin_tasks.json()["total"] == 0
            assert not any(
                item.startswith("deal_task:")
                for item in await _task_commitment_ids(conn, fx, rep_a)
            )
            assert not any(
                item.startswith("deal_task:")
                for item in await _task_commitment_ids(conn, fx, rep_b)
            )
        finally:
            await conn.execute(
                "DELETE FROM deal_task_events WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_tasks WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_responsibilities WHERE organization_id = $1",
                fx.org_id,
            )
            await fx.cleanup()

    asyncio.run(run())


def test_due_today_uses_canonical_dst_aware_organization_day_bounds():
    spring_now = datetime(2026, 3, 8, 12, 0, tzinfo=timezone.utc)
    spring_start, spring_end = _task_day_bounds(spring_now, "America/New_York")
    assert spring_start == datetime(2026, 3, 8, 5, 0, tzinfo=timezone.utc)
    assert spring_end == datetime(2026, 3, 9, 4, 0, tzinfo=timezone.utc)
    assert spring_end - spring_start == timedelta(hours=23)

    fall_now = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    fall_start, fall_end = _task_day_bounds(fall_now, "America/New_York")
    assert fall_start == datetime(2026, 11, 1, 4, 0, tzinfo=timezone.utc)
    assert fall_end == datetime(2026, 11, 2, 5, 0, tzinfo=timezone.utc)
    assert fall_end - fall_start == timedelta(hours=25)
