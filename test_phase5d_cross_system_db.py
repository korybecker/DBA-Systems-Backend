"""
backend/test_phase5d_cross_system_db.py

Phase 5D.6 cross-system integration coverage:
- Canonical Phase 5D commitments (deal handoffs, transaction tasks, assignment
  execution) flow into My Work/Dashboard/Calendar/Analytics projections with
  stable ids, no duplicate linked obligations, and current authorization scope.
- Notification projection for deal handoffs, task assignment/completion, and
  verified assignment execution with idempotent dedupe.
- Contact Timeline canonical task/handoff event projection without duplicate
  task lifecycle entries and with performer vs recording actor metadata.
- Analytics accountability metrics (pending/overdue tasks, active disposition
  / TC responsibility, historical responsibility) and closing coordination
  attribution from Phase 5D TC responsibility without fabricating outcomes.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
import httpx

from analytics.performance import PerformanceAnalyticsService
from app_calendar.router import router as calendar_router
from commitments.service import collect_operator_commitments, collect_operator_commitments_set
from core.deps import get_current_user
from deal_workflow.assignment_service import AssignmentDispositionService
from deal_workflow.schemas import (
    AssignmentExternalEvidenceRequest,
    DealHandoffCreateRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from deal_workflow.service import DealWorkflowService
from deal_workflow.task_service import TransactionTaskService
from deals.schemas import DealUpdateRequest
from deals.service import DealService
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import (
    _cleanup_deal_rows,
    _ensure_118_constraint,
    _selected_buyer_deal,
)
from test_phase5d_r2_legacy_deals_db import _live_user
from test_phase5d_responsibilities_db import _add_operator, _make_deal, _rows, _set_caps
from test_phase5d_transaction_tasks_db import (
    _assign_resp,
    _set_org_timezone,
    _prepare_people,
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


def test_phase5d_commitments_notifications_timeline_calendar_analytics(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            await _set_caps(conn, p["tc"], can_coordinate_transactions=1, can_execute_assignment=1)
            await _set_org_timezone(conn, fx.org_id, "UTC")
            admin_user = await _live_user(conn, p["admin"])
            mgr_user = await _live_user(conn, p["mgr"])
            acq_user = await _live_user(conn, p["acq"])
            dispo_user = await _live_user(conn, p["dispo"])
            tc_user = await _live_user(conn, p["tc"])
            other_user = await _live_user(conn, p["other"])

            deal_id, lead_id = await _make_deal(
                conn, fx, "cross1", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )

            # 1. Directed handoff -> notification + canonical commitment.
            wf = DealWorkflowService(conn)
            handoff_res = await wf.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions",
                    to_operator_id=p["dispo"],
                    request_note="Please take disposition responsibility",
                ),
                admin_user,
            )
            handoff_id = handoff_res["handoff"]["id"]
            dispo_commitments = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            by_id = {c["commitment_id"]: c for c in dispo_commitments}
            assert f"deal_handoff:{handoff_id}" in by_id
            assert by_id[f"deal_handoff:{handoff_id}"]["type"] == "deal_handoff"
            assert len(dispo_commitments) == len(by_id)
            # Duplicate collection is stable (no duplicate obligation ids).
            again = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            assert sorted(c["commitment_id"] for c in again) == sorted(c["commitment_id"] for c in dispo_commitments)

            offered = await _rows(
                conn,
                "SELECT * FROM notifications WHERE organization_id=$1 AND recipient_operator_id=$2 AND event_type='deal_handoff.offered'",
                fx.org_id, p["dispo"],
            )
            assert len(offered) == 1

            # Accepting removes the handoff commitment, establishes current
            # responsibility, and notifies the sender/initiator (admin).
            await wf.accept_handoff(handoff_id, dispo_user)
            after_accept = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            assert not any(c["commitment_id"] == f"deal_handoff:{handoff_id}" for c in after_accept)
            accepted_notifs = await _rows(
                conn,
                "SELECT * FROM notifications WHERE organization_id=$1 AND recipient_operator_id=$2 AND event_type='deal_handoff.accepted'",
                fx.org_id, p["admin"],
            )
            assert len(accepted_notifs) >= 1

            # 2. Structured task assigned to TC -> notification + commitment +
            # timeline event + calendar commitment; completion removes open
            # commitment and does not create closing/receipts.
            tasks = TransactionTaskService(conn)
            due_dt = datetime.now(timezone.utc) + timedelta(hours=2)
            created_task = await tasks.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="earnest_money",
                    title="Confirm earnest money wire",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at=due_dt.isoformat(),
                ),
                admin_user,
            )
            task_id = created_task["task"]["id"]
            tc_commitments = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["tc"],
            )
            task_commitments = [c for c in tc_commitments if c["commitment_id"] == f"deal_task:{task_id}"]
            assert len(task_commitments) == 1
            assert task_commitments[0]["type"] == "transaction_task"
            assert task_commitments[0]["source_record_id"] == task_id
            assert len(tc_commitments) == len({c["commitment_id"] for c in tc_commitments})

            task_assigned_notifs = await _rows(
                conn,
                "SELECT * FROM notifications WHERE organization_id=$1 AND recipient_operator_id=$2 AND event_type='transaction_task.assigned' AND entity_id=$3",
                fx.org_id, p["tc"], task_id,
            )
            assert len(task_assigned_notifs) == 1

            # Calendar month API exposes the canonical task commitment due in month.
            cal_app = FastAPI()
            cal_app.state.db = conn
            cal_app.include_router(calendar_router)
            holder = {"user": tc_user}
            cal_app.dependency_overrides[get_current_user] = lambda: holder["user"]
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=cal_app), base_url="http://test"
            ) as client:
                res = await client.get(
                    "/api/calendar",
                    params={"year": due_dt.year, "month": due_dt.month},
                )
                assert res.status_code == 200, res.text
                cal_data = res.json()
                assert any(c["canonical_id"] == f"deal_task:{task_id}" for c in cal_data["commitments"])

            # Assignee completes task with evidence: commitment removed, creator
            # notified once, no receipts / no closing fabricated.
            completed = await tasks.update_task(
                deal_id, task_id,
                TaskUpdateRequest(status="completed", completion_evidence="Wire confirmed by title"),
                tc_user,
            )
            assert completed["task"]["status"] == "completed"
            after_task = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["tc"],
            )
            assert not any(c["commitment_id"] == f"deal_task:{task_id}" for c in after_task)
            task_completed_notifs = await _rows(
                conn,
                "SELECT * FROM notifications WHERE organization_id=$1 AND recipient_operator_id=$2 AND event_type='transaction_task.completed' AND entity_id=$3",
                fx.org_id, p["admin"], task_id,
            )
            assert len(task_completed_notifs) == 1
            assert int(await conn.fetchval("SELECT COUNT(*) FROM deal_receipts WHERE deal_id=$1", deal_id)) == 0
            deal_after_task = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_after_task["stage"] == "buyer_interest"
            assert deal_after_task["closed_at"] is None

            # Pending overdue task for analytics workload.
            overdue_task = await tasks.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="title_coordination",
                    title="Overdue title follow-up",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at="2020-01-01T00:00:00+00:00",
                ),
                admin_user,
            )
            assert overdue_task["task"]["is_overdue"] is True

            # 3. Contact timeline includes canonical task and handoff events,
            # without duplicate task_* deal_events. Lead owner (acq) has domain
            # access and deal read access.
            timeline = ContactTimelineService(conn)
            tl = await timeline.get_timeline(
                "lead", lead_id, acq_user, category="deal", limit=100,
            )
            event_ids = [item["event_id"] for item in tl["items"]]
            assert any(eid.startswith("deal_handoff_event:") for eid in event_ids)
            assert any(eid.startswith("deal_task_event:") for eid in event_ids)
            assert not any(eid.startswith("deal_event:") and "task_" in item.get("event_type", "")
                           for eid, item in zip(event_ids, tl["items"]))
            task_tl_items = [item for item in tl["items"] if item["event_id"].startswith("deal_task_event:")]
            assert any(item["metadata"].get("task_id") == task_id for item in task_tl_items)
            assert any(item["metadata"].get("from_status") == "pending"
                       and item["metadata"].get("to_status") == "completed" for item in task_tl_items)

            # 4. Assignment agreement verified execution: notification +
            # commitment removed; dispatch-only agreement remains an open commitment.
            deal_a, lead_a, buyer_a, eng_a = await _selected_buyer_deal(
                conn, fx, "crossA", lead_owner=p["acq"], opp_owner=p["acq"],
            )
            await _assign_resp(conn, fx, deal_a, lead_a, "dispositions", p["dispo"])
            # Direct dispatched agreement row for commitment projection.
            dispatched_id = f"agr-dispatch-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_assignment_agreements (
                    id, organization_id, deal_id, lead_id, buyer_id, source_type,
                    status, created_by_operator_id, created_at, updated_at,
                    idempotency_key, provider_payload_hash, dispatched_at
                ) VALUES ($1,$2,$3,$4,$5,'generated','dispatched',$6,$7,$7,$8,'hash',$7)
                """,
                dispatched_id, fx.org_id, deal_a, lead_a, buyer_a, p["dispo"],
                _iso(), f"dispatch-{fx.tag}",
            )
            dispo_agr_commitments = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            assert any(c["commitment_id"] == f"assignment_agreement:{dispatched_id}" for c in dispo_agr_commitments)

            assignment_svc = AssignmentDispositionService(conn)
            await assignment_svc.record_external_assignment(
                deal_a,
                AssignmentExternalEvidenceRequest(
                    executed_at=_iso(), reference="external-signed.pdf", buyer_id=buyer_a
                ),
                admin_user,
            )
            executed_notifs = await _rows(
                conn,
                "SELECT * FROM notifications WHERE organization_id=$1 AND recipient_operator_id=$2 AND event_type='assignment_agreement.executed'",
                fx.org_id, p["dispo"],
            )
            assert executed_notifs
            dispo_after_exec = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=p["dispo"],
            )
            assert not any(c["commitment_id"] == f"assignment_agreement:{dispatched_id}" for c in dispo_after_exec)

            # 5. Analytics accountability + closing coordination attribution.
            # Accepted disposition responsibility -> active accountability.
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            await _assign_resp(
                conn, fx, deal_a, lead_a, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            # Historical disposition responsibility record for dispo after transfer.
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id=$1 WHERE deal_id=$2 AND department='dispositions'",
                p["other"], deal_id,
            )
            await _set_caps(conn, p["other"], can_manage_dispositions=1)
            await conn.execute(
                """
                INSERT INTO deal_responsibility_history (
                    id, organization_id, deal_id, lead_id, department,
                    action, previous_operator_id, new_operator_id,
                    assignment_source, changed_by_operator_id, reason,
                    metadata_json, created_at
                ) VALUES ($1,$2,$3,$4,'dispositions','reassigned',$5,$6,
                          'manager_assignment',$7,'Test history','{}',$8)
                """,
                f"hist-{fx.tag}", fx.org_id, deal_id, lead_id, p["dispo"], p["other"],
                p["admin"], _iso(),
            )

            # Close a creative deal with accepted TC responsibility; closing
            # contribution is attributed to TC even without legacy field.
            close_deal, close_lead = await _make_deal(
                conn, fx, "crossClose", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await conn.execute("UPDATE deals SET transaction_type='double_close' WHERE id=$1", close_deal)
            await _assign_resp(
                conn, fx, close_deal, close_lead, "transaction_coordination", p["tc"],
                source="accepted_handoff", accepted_at=_iso(),
            )
            await DealService(conn).upsert_deal(
                fx.org_id, close_lead, DealUpdateRequest(stage="closed"), p["admin"],
                current_user=admin_user,
            )
            close_contrib = await _rows(
                conn,
                """
                SELECT * FROM relationship_contributions
                WHERE organization_id=$1 AND entity_type='deal' AND entity_id=$2
                  AND contribution_type='closing_coordinated'
                """,
                fx.org_id, close_deal,
            )
            assert close_contrib and close_contrib[0]["operator_id"] == p["tc"]
            assert close_contrib[0]["metadata_json"]
            close_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", close_deal))
            assert close_row["closing_coordinator_operator_id"] is None

            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[p["mgr"], p["tc"], p["dispo"], p["other"]],
                is_admin=False,
                is_manager=True,
                **_period_args(),
            )
            rows_by_op = {r["operator_id"]: r for r in perf["people"]}
            tc_row = rows_by_op[p["tc"]]
            assert tc_row["raw_counts"]["pending_transaction_tasks"] >= 1
            assert tc_row["raw_counts"]["overdue_transaction_tasks"] >= 1
            assert tc_row["raw_counts"]["tc_coordinated_active_deals"] >= 1
            assert tc_row["raw_counts"]["closings_coordinated"] >= 1
            assert tc_row["metrics"]["workload"]["pending_transaction_tasks"]["value"] >= 1

            dispo_row = rows_by_op[p["dispo"]]
            assert dispo_row["raw_counts"]["active_disposition_responsibilities"] >= 1
            assert dispo_row["raw_counts"]["historical_disposition_responsibilities"] >= 1
            other_row = rows_by_op[p["other"]]
            assert other_row["raw_counts"]["active_disposition_responsibilities"] >= 1
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())



