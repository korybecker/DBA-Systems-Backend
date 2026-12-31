"""
backend/test_phase5d_final_integrity_db.py

Checkpoint 5D.7 independent-review regressions:
- Timeline task completion evidence redaction consistent across metadata and
  evidence fields, visible only with appropriate deal financial permission.
- PHASE5D_ENABLED=false compatibility for commitments, calendar and analytics
  accountability metrics after populated Phase 5D records (history preserved).
- Calendar shared queue handoffs deduplicated in manager/admin aggregated
  views, marked as shared opportunities, with explicit retrieval error surface.
- Analytics accountability metrics reconciled with live eligibility (deleted
  leads, revoked capabilities, inactive assignments, management-authorized
  states) and drilldown evidence referencing actual deals/tasks/history rows.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
import httpx

from analytics.performance import PerformanceAnalyticsService
from app_calendar.router import router as calendar_router
from commitments.service import collect_operator_commitments, collect_operator_commitments_set
from core.deps import get_current_user
from deal_workflow.schemas import (
    DealHandoffCreateRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from deal_workflow.service import DealWorkflowService
from deal_workflow.task_service import TransactionTaskService
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows, _ensure_118_constraint
from test_phase5d_r2_legacy_deals_db import _live_user
from test_phase5d_responsibilities_db import _add_operator, _make_deal, _rows, _set_caps
from test_phase5d_transaction_tasks_db import (
    _assign_resp,
    _prepare_people,
    _set_org_timezone,
)
from timeline.service import ContactTimelineService


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _period_args():
    end_day = datetime.now(timezone.utc).date() + timedelta(days=1)
    start_day = datetime.now(timezone.utc).date() - timedelta(days=14)
    return {
        "period": "custom",
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
    }


async def _cleanup(conn, fx: Fixture):
    await conn.execute("DELETE FROM deal_task_events WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM deal_handoff_events WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM deal_tasks WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM deal_handoffs WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM notifications WHERE organization_id=$1", fx.org_id)
    await _cleanup_deal_rows(conn, fx)
    await fx.cleanup()


async def _calendar_app(conn, holder: dict) -> FastAPI:
    app = FastAPI()
    app.state.db = conn
    app.include_router(calendar_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


def test_timeline_task_completion_evidence_redaction_consistency(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            acq_user = await _live_user(conn, p["acq"])
            tc_user = await _live_user(conn, p["tc"])
            deal_id, lead_id = await _make_deal(
                conn, fx, "redact", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            tasks = TransactionTaskService(conn)
            created = await tasks.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="funds_reconciliation", title="Reconcile wire",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                ),
                admin_user,
            )
            await tasks.update_task(
                deal_id, created["task"]["id"],
                TaskUpdateRequest(
                    status="completed",
                    completion_evidence="CONFIDENTIAL_WIRE_REFERENCE_998877",
                ),
                tc_user,
            )
            timeline = ContactTimelineService(conn)
            # Lead owner without disposition financial permission: both metadata
            # and evidence must redact completion evidence consistently.
            tl_low = await timeline.get_timeline(
                "lead", lead_id, acq_user, category="deal", limit=100,
            )
            completed_low = [
                item for item in tl_low["items"]
                if item["event_id"].startswith("deal_task_event:")
                and item["metadata"].get("to_status") == "completed"
            ]
            assert completed_low
            raw_low = json.dumps(completed_low[0])
            assert "CONFIDENTIAL_WIRE_REFERENCE_998877" not in raw_low
            assert "completion_evidence" not in completed_low[0]["metadata"]
            assert "completion_evidence" not in (completed_low[0].get("evidence") or {})

            # Admin has financial visibility: evidence visible consistently.
            tl_admin = await timeline.get_timeline(
                "lead", lead_id, admin_user, category="deal", limit=100,
            )
            completed_admin = [
                item for item in tl_admin["items"]
                if item["event_id"].startswith("deal_task_event:")
                and item["metadata"].get("to_status") == "completed"
            ]
            assert completed_admin
            assert completed_admin[0]["metadata"]["completion_evidence"] == "CONFIDENTIAL_WIRE_REFERENCE_998877"
            assert completed_admin[0]["evidence"]["completion_evidence"] == "CONFIDENTIAL_WIRE_REFERENCE_998877"
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_phase5d_disabled_hides_phase5d_commitments_and_accountability(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            dispo_user = await _live_user(conn, p["dispo"])
            tc_user = await _live_user(conn, p["tc"])
            deal_id, lead_id = await _make_deal(
                conn, fx, "flagoff", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            wf = DealWorkflowService(conn)
            handoff = await wf.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions", to_operator_id=p["dispo"],
                    request_note="Coverage",
                ),
                admin_user,
            )
            handoff_id = handoff["handoff"]["id"]
            tasks = TransactionTaskService(conn)
            task = await tasks.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="earnest_money", title="Confirm deposit",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                ),
                admin_user,
            )
            task_id = task["task"]["id"]
            # Existing canonical outcome history must remain preserved.
            await conn.execute(
                """
                INSERT INTO relationship_contributions (
                    id, organization_id, entity_type, entity_id, lead_id,
                    operator_id, contribution_type, source_type, source_id,
                    occurred_at, attribution_basis, metadata_json, created_at
                ) VALUES ($1,$2,'deal',$3,$4,$5,'assignment_secured','test',$6,$7,'recorded','{}',$7)
                """,
                str(uuid.uuid4()), fx.org_id, deal_id, lead_id, p["tc"],
                f"hist-{fx.tag}", _iso(),
            )

            enabled_commitments = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            assert any(c["commitment_id"] == f"deal_handoff:{handoff_id}" for c in enabled_commitments)
            enabled_tc = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["tc"],
            )
            assert any(c["commitment_id"] == f"deal_task:{task_id}" for c in enabled_tc)

            perf_enabled = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["dispo"], p["tc"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            rows_enabled = {r["operator_id"]: r for r in perf_enabled["people"]}
            assert rows_enabled[p["tc"]]["raw_counts"]["pending_transaction_tasks"] >= 1
            assert rows_enabled[p["tc"]]["raw_counts"]["tc_coordinated_active_deals"] >= 1

            # Disable Phase 5D after data exists.
            monkeypatch.setenv("PHASE5D_ENABLED", "false")
            dispo_off = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            tc_off = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["tc"],
            )
            assert not any(c["commitment_id"] == f"deal_handoff:{handoff_id}" for c in dispo_off)
            assert not any(c["commitment_id"] == f"deal_task:{task_id}" for c in tc_off)

            holder = {"user": dispo_user}
            app = await _calendar_app(conn, holder)
            due = datetime.now(timezone.utc)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                res = await client.get(
                    "/api/calendar",
                    params={"year": due.year, "month": due.month},
                )
                assert res.status_code == 200
                assert res.json()["commitments"] == []
                assert res.json()["commitments_error"] is None

            perf_disabled = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["dispo"], p["tc"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            rows_disabled = {r["operator_id"]: r for r in perf_disabled["people"]}
            assert rows_disabled[p["tc"]]["raw_counts"]["pending_transaction_tasks"] == 0
            assert rows_disabled[p["tc"]]["raw_counts"]["tc_coordinated_active_deals"] == 0
            assert rows_disabled[p["dispo"]]["raw_counts"]["active_disposition_responsibilities"] == 0
            # Historical outcome contribution remains preserved in the ledger.
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE organization_id=$1 AND entity_id=$2 AND contribution_type='assignment_secured'
                """,
                fx.org_id, deal_id,
            )) == 1
            # Database history is preserved, not deleted.
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_tasks WHERE id=$1", task_id
            )) == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_handoffs WHERE id=$1", handoff_id
            )) == 1
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_calendar_shared_queue_dedup_and_error_surfacing(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            mgr = fx.operator_ids["mgr"]
            await _set_caps(conn, mgr, can_manage_dispositions=1)
            admin = fx.operator_ids["admin"]
            acq = await _add_operator(conn, fx, "cal-acq", manager_id=None)
            rep1 = await _add_operator(conn, fx, "cal-rep1", manager_id=mgr)
            rep2 = await _add_operator(conn, fx, "cal-rep2", manager_id=mgr)
            await _set_caps(conn, rep1, can_manage_dispositions=1)
            await _set_caps(conn, rep2, can_manage_dispositions=1)
            await _set_org_timezone(conn, fx.org_id, "UTC")
            deal_id, lead_id = await _make_deal(
                conn, fx, "caldedup", lead_owner=acq, opportunity_owner=acq,
                stage="buyer_interest", released=True,
            )
            admin_user = await _live_user(conn, admin)
            mgr_user = await _live_user(conn, mgr)
            wf = DealWorkflowService(conn)
            queue = await wf.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions", to_operator_id=None,
                    request_note="Shared queue coverage",
                ),
                admin_user,
            )
            handoff_id = queue["handoff"]["id"]
            now = datetime.now(timezone.utc)
            app_mgr = await _calendar_app(conn, {"user": mgr_user})
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_mgr), base_url="http://test"
            ) as client:
                res = await client.get(
                    "/api/calendar",
                    params={"year": now.year, "month": now.month, "scope": "all"},
                )
                assert res.status_code == 200, res.text
                data = res.json()
                matches = [
                    c for c in data["commitments"]
                    if c["canonical_id"] == f"deal_handoff:{handoff_id}"
                ]
                assert len(matches) == 1
                assert matches[0]["is_shared_opportunity"] is True
                assert matches[0]["assigned_operator_id"] is None

            app_admin = await _calendar_app(conn, {"user": admin_user})
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_admin), base_url="http://test"
            ) as client:
                res = await client.get(
                    "/api/calendar",
                    params={"year": now.year, "month": now.month, "scope": "all"},
                )
                assert res.status_code == 200, res.text
                data = res.json()
                matches = [
                    c for c in data["commitments"]
                    if c["canonical_id"] == f"deal_handoff:{handoff_id}"
                ]
                assert len(matches) == 1
                assert matches[0]["is_shared_opportunity"] is True

            # Retrieval failure is surfaced explicitly, not silently zero.
            import commitments.service as commitments_service
            async def fail(*args, **kwargs):
                raise RuntimeError("commitment projection unavailable")
            monkeypatch.setattr(commitments_service, "collect_operator_commitments_set", fail)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_admin), base_url="http://test"
            ) as client:
                res = await client.get(
                    "/api/calendar",
                    params={"year": now.year, "month": now.month},
                )
                assert res.status_code == 200
                payload = res.json()
                assert payload["commitments"] == []
                assert payload["commitments_count"] == 0
                # Raw internal exception details are never disclosed to employees;
                # a safe actionable message is returned instead.
                assert payload["commitments_error"] == (
                    "Transaction commitments are temporarily unavailable. Please try again."
                )
                assert "commitment projection unavailable" not in payload["commitments_error"]
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_analytics_accountability_eligibility_and_real_evidence(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            await _set_caps(conn, p["tc"], can_coordinate_transactions=1)
            admin_user = await _live_user(conn, p["admin"])
            tc_user = await _live_user(conn, p["tc"])
            # Active capable management-assigned TC responsibility counts.
            deal_id, lead_id = await _make_deal(
                conn, fx, "anal1", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await _assign_resp(
                conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", p["dispo"])
            tasks = TransactionTaskService(conn)
            task = await tasks.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="earnest_money", title="Active task",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at="2020-01-01T00:00:00+00:00",
                ),
                admin_user,
            )
            task_id = task["task"]["id"]
            # History row for dispo (current is dispo, so insert a deal where dispo is historical only).
            hist_deal, hist_lead = await _make_deal(
                conn, fx, "analhist", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await conn.execute(
                """
                INSERT INTO deal_responsibilities (
                    id, organization_id, deal_id, lead_id, department, operator_id,
                    assignment_source, assigned_by_operator_id, assigned_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'dispositions',$5,'manager_assignment',$6,$7,$7,$7)
                """,
                str(uuid.uuid4()), fx.org_id, hist_deal, hist_lead, p["other"],
                admin_user["operator_id"], _iso(),
            )
            await conn.execute(
                """
                INSERT INTO deal_responsibility_history (
                    id, organization_id, deal_id, lead_id, department, action,
                    previous_operator_id, new_operator_id, assignment_source,
                    changed_by_operator_id, reason, metadata_json, created_at
                ) VALUES ($1,$2,$3,$4,'dispositions','reassigned',$5,$5,'manager_assignment',$6,'history test','{}',$7)
                """,
                f"histrow-{fx.tag}", fx.org_id, hist_deal, hist_lead, p["dispo"],
                admin_user["operator_id"], _iso(),
            )

            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            rows = {r["operator_id"]: r for r in perf["people"]}
            assert rows[p["tc"]]["raw_counts"]["pending_transaction_tasks"] == 1
            assert rows[p["tc"]]["raw_counts"]["overdue_transaction_tasks"] == 1
            assert rows[p["tc"]]["raw_counts"]["tc_coordinated_active_deals"] == 1
            assert rows[p["dispo"]]["raw_counts"]["active_disposition_responsibilities"] == 1
            assert rows[p["dispo"]]["raw_counts"]["historical_disposition_responsibilities"] == 1

            # Drilldown evidence must reference actual supporting deals/tasks/
            # history rows, never operator IDs masquerading as entity IDs.
            analytics_service = PerformanceAnalyticsService(conn)
            for metric_key, entity_type in (
                ("pending_transaction_tasks", "deal"),
                ("tc_coordinated_active_deals", "deal"),
                ("active_disposition_responsibilities", "deal"),
                ("historical_disposition_responsibilities", "deal"),
            ):
                drill = await analytics_service.drilldown(
                    organization_id=fx.org_id,
                    visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                    selected_operator_id=None,
                    metric=metric_key,
                    **_period_args(),
                )
                items = drill["items"]
                assert items, metric_key
                for ev in items:
                    assert ev["entity_type"] == entity_type
                    assert ev["entity_id"] != ev["operator_id"]
                    assert ev["source_id"]
            task_drill = await analytics_service.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                selected_operator_id=None,
                metric="pending_transaction_tasks",
                **_period_args(),
            )
            task_ev = [e for e in task_drill["items"] if e["source_id"] == task_id]
            assert len(task_ev) == 1
            assert task_ev[0]["entity_id"] == deal_id
            hist_drill = await analytics_service.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                selected_operator_id=None,
                metric="historical_disposition_responsibilities",
                **_period_args(),
            )
            assert any(e["entity_id"] == hist_deal for e in hist_drill["items"])

            # Revoke TC capability -> active TC / pending queue derived metrics
            # adjust; assigned task still assigned to active operator though
            # (task completion remains self-authorized). TC responsibility no longer counts.
            await _set_caps(conn, p["tc"], can_coordinate_transactions=0)
            perf_revoked = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            revoked_rows = {r["operator_id"]: r for r in perf_revoked["people"]}
            assert revoked_rows[p["tc"]]["raw_counts"]["tc_coordinated_active_deals"] == 0

            # Deleted lead/task is excluded from actionable accountability.
            await conn.execute(
                "UPDATE leads SET deleted_at=$1 WHERE id=$2", _iso(), lead_id
            )
            # Dispo capability revoked -> active disposition metric drops to 0.
            await _set_caps(conn, p["dispo"], can_manage_dispositions=0)
            perf_deleted = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            deleted_rows = {r["operator_id"]: r for r in perf_deleted["people"]}
            assert deleted_rows[p["tc"]]["raw_counts"]["pending_transaction_tasks"] == 0
            assert deleted_rows[p["dispo"]]["raw_counts"]["active_disposition_responsibilities"] == 0
            # Historical attribution remains preserved even after capability revocation.
            assert deleted_rows[p["dispo"]]["raw_counts"]["historical_disposition_responsibilities"] == 1
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())



def test_calendar_commitment_domain_authorization_self_assignee_team_org(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            # Remove prospect domain access from TC owner, manager and dispo
            # while preserving capabilities and deal responsibilities.
            await conn.execute(
                "UPDATE operators SET prospect_dialer_access=0, agent_dialer_access=0 WHERE id=ANY($1::TEXT[])",
                [p["tc"], p["mgr"], p["dispo"]],
            )
            await _set_org_timezone(conn, fx.org_id, "UTC")
            deal_id, lead_id = await _make_deal(
                conn, fx, "calauth", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", p["dispo"])
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            now = datetime.now(timezone.utc)
            # Keep due time and calendar query month aligned even when the
            # test runs near a month boundary (e.g. Dec 31 UTC).
            due_at = now + timedelta(hours=2)
            # Ordinary prospect-calendar event assigned to restricted TC owner.
            event_id = f"calauth-event-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO events (
                    id, lead_id, event_time, status, created_at, updated_at, operator_id,
                    organization_id, assigned_operator_id, event_purpose,
                    booked_by_operator_id, booked_at, assigned_by_operator_id
                ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,'follow_up',$8,$4,$8)
                """,
                event_id, lead_id, due_at.isoformat(),
                now.isoformat(), p["tc"], fx.org_id, p["tc"], p["acq"],
            )
            task_id = f"calauth-task-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_tasks (
                    id, organization_id, deal_id, lead_id, task_type, title,
                    responsible_department, responsible_operator_id, due_at,
                    status, created_by_operator_id, updated_by_operator_id,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'earnest_money','Deal-specific task',
                          'transaction_coordination',$5,$6,'pending',$7,$7,$8,$8)
                """,
                task_id, fx.org_id, deal_id, lead_id, p["tc"],
                due_at.isoformat(), p["admin"], now.isoformat(),
            )
            # Department-queue task for the no-prospect Dispositions owner.
            dispo_task_id = f"calauth-dispotask-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_tasks (
                    id, organization_id, deal_id, lead_id, task_type, title,
                    responsible_department, responsible_operator_id, due_at,
                    status, created_by_operator_id, updated_by_operator_id,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'buyer_follow_up','Disposition queue task',
                          'dispositions',NULL,$5,'pending',$6,$6,$7,$7)
                """,
                dispo_task_id, fx.org_id, deal_id, lead_id,
                due_at.isoformat(), p["admin"], now.isoformat(),
            )

            tc_user = await _live_user(conn, p["tc"])
            mgr_user = await _live_user(conn, p["mgr"])
            dispo_user = await _live_user(conn, p["dispo"])
            assert tc_user["prospect_dialer_access"] is False
            assert mgr_user["prospect_dialer_access"] is False
            assert dispo_user["prospect_dialer_access"] is False

            # Raw canonical commitments for TC include both ordinary prospect
            # event commitment and deal-specific task.
            all_tc_entries = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["tc"],
            )
            ordinary_ids = {
                c["commitment_id"] for c in all_tc_entries
                if c["type"] not in {"deal_handoff", "transaction_task", "assignment_execution"}
            }
            assert ordinary_ids, all_tc_entries
            assert any(c["commitment_id"] == f"deal_task:{task_id}" for c in all_tc_entries)

            async def commitments_for(user: dict, **params):
                app = await _calendar_app(conn, {"user": user})
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    res = await client.get(
                        "/api/calendar",
                        params={"year": due_at.year, "month": due_at.month, **params},
                    )
                    assert res.status_code == 200, res.text
                    data = res.json()
                    assert data["commitments_error"] is None
                    return data["commitments"]

            # Self view (TC, no prospect access): deal task visible, ordinary
            # prospect commitment suppressed.
            tc_items = await commitments_for(tc_user)
            tc_ids = {c["canonical_id"] for c in tc_items}
            assert f"deal_task:{task_id}" in tc_ids
            assert not (tc_ids & ordinary_ids)
            assert all(c["canonical_type"] in {"deal_handoff", "transaction_task", "assignment_execution"} for c in tc_items)

            # Dispositions owner (no prospect access) sees their deal queue task.
            dispo_items = await commitments_for(dispo_user)
            assert any(c["canonical_id"] == f"deal_task:{dispo_task_id}" for c in dispo_items)
            assert all(c["canonical_type"] in {"deal_handoff", "transaction_task", "assignment_execution"} for c in dispo_items)

            # Assignee view (manager selecting direct report) matches self restriction.
            mgr_assignee_items = await commitments_for(mgr_user, assignee_id=p["tc"])
            mgr_assignee_ids = {c["canonical_id"] for c in mgr_assignee_items}
            assert f"deal_task:{task_id}" in mgr_assignee_ids
            assert not (mgr_assignee_ids & ordinary_ids)

            # Team view (manager scope=all, no prospect access): deal-specific
            # obligations preserved, ordinary prospect commitments hidden.
            mgr_team_items = await commitments_for(mgr_user, scope="all")
            mgr_team_ids = {c["canonical_id"] for c in mgr_team_items}
            assert f"deal_task:{task_id}" in mgr_team_ids
            assert not (mgr_team_ids & ordinary_ids)
            assert all(c["canonical_type"] in {"deal_handoff", "transaction_task", "assignment_execution"} for c in mgr_team_items)

            # Organization view (admin, bypasses domain restrictions): ordinary
            # prospect commitments remain visible alongside deal-specific ones.
            admin_items = await commitments_for(admin_user, scope="all")
            admin_ids = {c["canonical_id"] for c in admin_items}
            assert f"deal_task:{task_id}" in admin_ids
            assert admin_ids & ordinary_ids
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_historical_disposition_metric_distinct_deals_and_inactive_attribution(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            departed = await _add_operator(conn, fx, "cal-hist-departed", manager_id=p["mgr"])
            await _set_caps(conn, departed, can_manage_dispositions=1)
            await conn.execute("UPDATE operators SET is_active=0 WHERE id=$1", departed)
            deal_id, lead_id = await _make_deal(
                conn, fx, "histdistinct", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", p["other"])
            # Multiple historical transfer rows for the same employee/deal must
            # count as one deal for dispo, and inactive/departed employee history
            # remains attributable for departed.
            for idx, (op_id, created_at) in enumerate((
                (p["dispo"], (datetime.now(timezone.utc) - timedelta(days=4)).isoformat()),
                (p["dispo"], (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()),
                (departed, (datetime.now(timezone.utc) - timedelta(days=3)).isoformat()),
            )):
                await conn.execute(
                    """
                    INSERT INTO deal_responsibility_history (
                        id, organization_id, deal_id, lead_id, department, action,
                        previous_operator_id, new_operator_id, assignment_source,
                        changed_by_operator_id, reason, metadata_json, created_at
                    ) VALUES ($1,$2,$3,$4,'dispositions','reassigned',$5,$6,
                              'manager_assignment',$7,'repeat history','{}',$8)
                    """,
                    f"hist-row-{idx}-{fx.tag}", fx.org_id, deal_id, lead_id,
                    p["other"], op_id, p["admin"], created_at,
                )

            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["dispo"], departed, p["other"]],
                is_admin=False, is_manager=True,
                **_period_args(),
            )
            rows = {r["operator_id"]: r for r in perf["people"]}
            assert rows[p["dispo"]]["raw_counts"]["historical_disposition_responsibilities"] == 1
            assert rows[departed]["raw_counts"]["historical_disposition_responsibilities"] == 1
            assert rows[p["dispo"]]["is_active"] is True
            assert rows[departed]["is_active"] is False

            analytics_service = PerformanceAnalyticsService(conn)
            dispo_drill = await analytics_service.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["dispo"], departed, p["other"]],
                selected_operator_id=None,
                metric="historical_disposition_responsibilities",
                **_period_args(),
            )
            dispo_items = [
                item for item in dispo_drill["items"]
                if item["operator_id"] == p["dispo"] and item["entity_id"] == deal_id
            ]
            assert len(dispo_items) == 1
            assert dispo_items[0]["source_id"] == f"hist-row-1-{fx.tag}"
            departed_items = [
                item for item in dispo_drill["items"]
                if item["operator_id"] == departed and item["entity_id"] == deal_id
            ]
            assert len(departed_items) == 1
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())
