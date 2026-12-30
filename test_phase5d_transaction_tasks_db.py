"""
backend/test_phase5d_transaction_tasks_db.py

Phase 5D.5 Transaction Coordinator structured tasks and closing readiness:
- Task responsibility, actual performer and recording actor separation.
- Authorized creation/update/completion/waiver/failure/cancel/reassign/
  reschedule/correction/reopen, audited and concurrency-safe.
- Closing responsibility accounted-for requirement (accepted/authorized TC
  responsibility or audited authorized exception), legacy closing coordinator
  preservation, and normal closing completion enforcement.
- Closing readiness distinguishes hard blockers from warnings; non-assignment
  structures do not acquire fictional assignment requirements.
- Completing tasks never marks the deal closed or creates receipts/funds.
- Deal-scoped TC access works without buyer/prospect directory access.
- Organization timezone/DST due-date handling and overdue behavior.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx
import pytest
from fastapi import FastAPI

from buyers.router import router as buyers_router
from core.deps import get_current_user
from deal_workflow.schemas import (
    ClosingExceptionRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowForbidden,
    DealWorkflowValidation,
)
from deal_workflow.task_service import TransactionTaskService
from deals.schemas import DealUpdateRequest
from deals.service import DealService, DealValidationError
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import _cleanup_deal_rows, _ensure_118_constraint
from test_phase5d_r2_legacy_deals_db import _live_user
from test_phase5d_responsibilities_db import _add_operator, _make_deal, _rows, _set_caps


async def _insert_executed_agreement(conn, fx: Fixture, deal_id: str, lead_id: str,
                                     buyer_id: str, agreement_id: str):
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_assignment_agreements (
            id, organization_id, deal_id, lead_id, buyer_id, source_type,
            status, executed_at, execution_evidence, created_by_operator_id,
            created_at, updated_at, idempotency_key, execution_source,
            execution_recorded_at, execution_applied, execution_applied_at,
            provider_payload_hash
        ) VALUES ($1,$2,$3,$4,$5,'external','executed',$6,'signed.pdf',$7,$6,$6,$8,
                  'external_recorded',$6,1,$6,'hash')
        """,
        agreement_id, fx.org_id, deal_id, lead_id, buyer_id, now,
        fx.operator_ids["admin"], f"tc-test-{agreement_id}",
    )


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _assign_resp(conn, fx: Fixture, deal_id: str, lead_id: str, department: str, op_id: str,
                       *, source: str = "manager_assignment", accepted_at: Optional[str] = None):
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at, accepted_at,
            created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$9,$9)
        """,
        str(uuid.uuid4()), fx.org_id, deal_id, lead_id, department, op_id,
        source, fx.operator_ids["admin"], now, accepted_at,
    )


async def _prepare_people(conn, fx: Fixture):
    mgr = fx.operator_ids["mgr"]
    admin = fx.operator_ids["admin"]
    await _set_caps(
        conn, mgr, can_manage_dispositions=1, can_coordinate_transactions=1,
        can_close_transactions=1, can_manage_deal_corrections=1,
    )
    acq = await _add_operator(conn, fx, "tc-acq", manager_id=mgr)
    await _set_caps(conn, acq)
    dispo = await _add_operator(conn, fx, "tc-dispo", manager_id=mgr)
    await _set_caps(conn, dispo, can_manage_dispositions=1)
    collab = await _add_operator(conn, fx, "tc-collab", manager_id=mgr)
    await _set_caps(conn, collab, can_manage_dispositions=1)
    tc = await _add_operator(conn, fx, "tc-owner", manager_id=mgr)
    await _set_caps(conn, tc, can_coordinate_transactions=1, can_close_transactions=1)
    # TC operates on assigned deals without buyer/prospect directory access.
    await conn.execute(
        """
        UPDATE operators
           SET prospect_dialer_access=0, agent_dialer_access=0,
               buyer_dialer_access=0, receives_inbound_calls=0
         WHERE id=$1
        """,
        tc,
    )
    other_emp = await _add_operator(conn, fx, "tc-other", manager_id=mgr)
    await _set_caps(conn, other_emp)
    outsider = await _add_operator(conn, fx, "tc-outsider", manager_id=None)
    return {"mgr": mgr, "admin": admin, "acq": acq, "dispo": dispo, "collab": collab,
            "tc": tc, "other": other_emp, "outsider": outsider}


async def _set_org_timezone(conn, organization_id: str, tz: str):
    await conn.execute(
        """
        INSERT INTO organization_analytics_settings (organization_id, timezone, updated_at)
        VALUES ($1, $2, $3)
        ON CONFLICT (organization_id) DO UPDATE SET timezone = EXCLUDED.timezone,
            updated_at = EXCLUDED.updated_at
        """,
        organization_id, tz, _iso(),
    )


async def _cleanup(conn, fx: Fixture):
    await conn.execute("DELETE FROM deal_task_events WHERE organization_id=$1", fx.org_id)
    await conn.execute("DELETE FROM deal_tasks WHERE organization_id=$1", fx.org_id)
    await _cleanup_deal_rows(conn, fx)
    await fx.cleanup()


async def _add_engagement(conn, fx: Fixture, suffix: str, deal_id: str, lead_id: str, owner: str):
    buyer_id = await fx.add_buyer(f"tc-{suffix}", owner=owner)
    await conn.execute(
        "UPDATE buyers SET email=$1 WHERE id=$2",
        f"buyer-tc-{suffix}-{fx.tag}@example.test", buyer_id,
    )
    await conn.execute(
        """
        INSERT INTO deal_buyer_engagements (
            id, organization_id, deal_id, lead_id, buyer_id, status,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6,$7,$7)
        """,
        f"eng-tc-{suffix}-{fx.tag}", fx.org_id, deal_id, lead_id, buyer_id, owner, _iso(),
    )
    return buyer_id


def test_task_lifecycle_performer_actor_authorization_and_audit(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            deal_id, lead_id = await _make_deal(
                conn, fx, "tasks1", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_pending", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "dispositions", p["dispo"])
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            await _set_org_timezone(conn, fx.org_id, "America/New_York")
            svc = TransactionTaskService(conn)
            acq_user = await _live_user(conn, p["acq"])
            tc_user = await _live_user(conn, p["tc"])
            dispo_user = await _live_user(conn, p["dispo"])
            mgr_user = await _live_user(conn, p["mgr"])
            other_user = await _live_user(conn, p["other"])
            outsider_user = await _live_user(conn, p["outsider"])

            # Deal-scoped TC access works without buyer/prospect directory access.
            app = FastAPI()
            app.state.db = conn
            app.include_router(buyers_router)
            holder = {"user": tc_user}
            app.dependency_overrides[get_current_user] = lambda: holder["user"]
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                res = await client.get("/api/buyers/markets")
                assert res.status_code == 403
            deal_read = await DealService(conn).get_deal_by_lead(
                fx.org_id, lead_id, current_user=tc_user
            )
            assert (deal_read.get("deal_id") or deal_read["deal"].get("deal_id") or deal_read["deal"].get("id")) == deal_id

            # Outsider cannot read task surface.
            with pytest.raises(DealWorkflowForbidden):
                await svc.get_tasks(deal_id, outsider_user)

            # Acquisition owner creates acquisitions task; TC creates tasks for
            # other departments (TC coordinates without assuming ownership).
            created = await svc.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="seller_follow_up",
                    title="Confirm seller signature packet",
                    responsible_department="acquisitions",
                    responsible_operator_id=p["acq"],
                    due_at="2027-03-14",  # date-only -> end of day America/New_York (DST starts)
                ),
                acq_user,
            )
            task_acq = created["task"]
            assert task_acq["status"] == "pending"
            assert task_acq["due_at"] == "2027-03-15T03:59:59+00:00"
            assert task_acq["organization_timezone"] == "America/New_York"
            assert task_acq["created_by_operator_id"] == p["acq"]

            tc_task = await svc.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="title_coordination",
                    title="Order title update",
                    responsible_department="dispositions",
                    responsible_operator_id=p["dispo"],
                    due_at="2027-01-15",  # winter EST offset
                ),
                tc_user,
            )
            assert tc_task["task"]["due_at"] == "2027-01-16T04:59:59+00:00"
            assert tc_task["task"]["responsible_department"] == "dispositions"
            assert tc_task["task"]["created_by_operator_id"] == p["tc"]

            overdue_task = await svc.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="funds_reconciliation",
                    title="Reconcile earnest money",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at="2020-01-01T00:00:00+00:00",
                ),
                tc_user,
            )
            assert overdue_task["task"]["is_overdue"] is True

            # Dispositions owner cannot create TC-owned task for others.
            with pytest.raises(DealWorkflowForbidden):
                await svc.create_task(
                    deal_id,
                    TaskCreateRequest(
                        task_type="other", title="TC-only task",
                        responsible_department="transaction_coordination",
                        responsible_operator_id=p["tc"],
                    ),
                    dispo_user,
                )
            with pytest.raises(DealWorkflowValidation):
                await svc.create_task(
                    deal_id,
                    TaskCreateRequest(task_type="other", title="No accountable party"),
                    acq_user,
                )
            with pytest.raises(DealWorkflowValidation):
                await svc.create_task(
                    deal_id,
                    TaskCreateRequest(
                        task_type="other", title="Bad due",
                        responsible_department="acquisitions", due_at="not-a-date",
                    ),
                    acq_user,
                )

            listed = await svc.get_tasks(deal_id, acq_user)
            assert listed["counts"]["total"] == 3
            assert listed["counts"]["overdue"] == 1
            assert listed["organization_timezone"] == "America/New_York"

            # Completion requires evidence; waiver/failure/cancel require reason.
            with pytest.raises(DealWorkflowValidation):
                await svc.update_task(
                    deal_id, task_acq["id"],
                    TaskUpdateRequest(status="completed", completion_notes="done"),
                    acq_user,
                )
            for status in ("waived", "failed", "canceled"):
                with pytest.raises(DealWorkflowValidation):
                    await svc.update_task(
                        deal_id, task_acq["id"],
                        TaskUpdateRequest(status=status, completion_evidence="x"),
                        acq_user,
                    )

            # TC records completion on behalf of actual performer (acq); performer
            # and recording actor remain distinct in task, events, and deal events.
            receipts_before = int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id=$1", deal_id
            ))
            deal_before = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            completed = await svc.update_task(
                deal_id, task_acq["id"],
                TaskUpdateRequest(
                    status="completed",
                    completion_evidence="Signed packet uploaded",
                    completion_notes="Seller signed",
                    performed_by_operator_id=p["acq"],
                ),
                tc_user,
            )
            assert completed["task"]["status"] == "completed"
            assert completed["task"]["completed_by_operator_id"] == p["acq"]
            assert completed["task"]["completed_at"] is not None
            ev = completed["events"][-1]
            assert ev["event_type"] == "completed"
            assert ev["actor_operator_id"] == p["tc"]
            deal_ev = await _rows(
                conn,
                "SELECT * FROM deal_events WHERE deal_id=$1 AND event_type='task_completed' AND metadata_json LIKE $2",
                deal_id, f'%"task_id": "{task_acq["id"]}"%',
            )
            assert deal_ev
            assert deal_ev[0]["actor_operator_id"] == p["tc"]
            assert deal_ev[0]["performed_by_operator_id"] == p["acq"]
            # Task completion does not close the deal or create receipts/funds.
            deal_after = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_after["stage"] == deal_before["stage"]
            assert deal_after["closed_at"] is None
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id=$1", deal_id
            )) == receipts_before == 0

            # Assigned non-coordinator can complete own task but cannot credit
            # a different actual performer.
            other_task = await svc.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="buyer_follow_up", title="Call buyer",
                    responsible_department="dispositions",
                    responsible_operator_id=p["other"],
                    due_at="2099-01-01T00:00:00+00:00",
                ),
                tc_user,
            )
            with pytest.raises(DealWorkflowForbidden):
                await svc.update_task(
                    deal_id, other_task["task"]["id"],
                    TaskUpdateRequest(
                        status="completed", completion_evidence="done",
                        performed_by_operator_id=p["dispo"],
                    ),
                    other_user,
                )
            completed_other = await svc.update_task(
                deal_id, other_task["task"]["id"],
                TaskUpdateRequest(status="completed", completion_evidence="Buyer confirmed"),
                other_user,
            )
            assert completed_other["task"]["completed_by_operator_id"] == p["other"]
            assert completed_other["events"][-1]["actor_operator_id"] == p["other"]

            # Waive/fail/cancel + reopen correction workflow.
            waived = await svc.update_task(
                deal_id, tc_task["task"]["id"],
                TaskUpdateRequest(status="waived", reason="Title company handled directly"),
                tc_user,
            )
            assert waived["task"]["status"] == "waived"
            # Terminal edit/reopen without correction authority denied.
            with pytest.raises(DealWorkflowForbidden):
                await svc.update_task(
                    deal_id, tc_task["task"]["id"],
                    TaskUpdateRequest(status="pending", reason="Reopen"),
                    tc_user,
                )
            with pytest.raises(DealWorkflowValidation):
                await svc.update_task(
                    deal_id, tc_task["task"]["id"],
                    TaskUpdateRequest(status="pending"),
                    mgr_user,
                )
            reopened = await svc.update_task(
                deal_id, tc_task["task"]["id"],
                TaskUpdateRequest(status="pending", reason="Title update still required"),
                mgr_user,
            )
            assert reopened["task"]["status"] == "pending"
            assert reopened["task"]["completed_at"] is None
            assert reopened["events"][-1]["event_type"] == "reopened"
            assert reopened["events"][-1]["metadata"]["reopened_from"]["status"] == "waived"

            # Reassignment across departments requires TC/management authority + reason.
            with pytest.raises(DealWorkflowValidation):
                await svc.update_task(
                    deal_id, tc_task["task"]["id"],
                    TaskUpdateRequest(responsible_department="transaction_coordination"),
                    tc_user,
                )
            reassigned = await svc.update_task(
                deal_id, tc_task["task"]["id"],
                TaskUpdateRequest(
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    reason="Move title tracking to TC",
                ),
                tc_user,
            )
            assert reassigned["task"]["responsible_department"] == "transaction_coordination"
            assert reassigned["events"][-1]["event_type"] == "assigned"
            # Disposition owner cannot reassign TC task.
            with pytest.raises(DealWorkflowForbidden):
                await svc.update_task(
                    deal_id, tc_task["task"]["id"],
                    TaskUpdateRequest(
                        responsible_department="dispositions", reason="Take over"
                    ),
                    dispo_user,
                )

            # Reschedule audited + terminal reschedule requires correction authority.
            rescheduled = await svc.update_task(
                deal_id, tc_task["task"]["id"],
                TaskUpdateRequest(due_at="2026-04-01T15:00:00+00:00"),
                tc_user,
            )
            assert rescheduled["task"]["due_at"] == "2026-04-01T15:00:00+00:00"
            assert rescheduled["events"][-1]["event_type"] == "rescheduled"

            # Manager with corrections can edit terminal task with audited reason.
            failed = await svc.update_task(
                deal_id, overdue_task["task"]["id"],
                TaskUpdateRequest(status="failed", reason="Bank did not receive funds"),
                tc_user,
            )
            assert failed["task"]["status"] == "failed"
            corrected = await svc.update_task(
                deal_id, overdue_task["task"]["id"],
                TaskUpdateRequest(completion_notes="Corrected note", reason="Clarify failure note"),
                mgr_user,
            )
            assert corrected["task"]["completion_notes"] == "Corrected note"
            assert corrected["events"][-1]["reason"] == "Clarify failure note"

            # Audit trail preserves all events with stable task id.
            detail = await svc.get_task(deal_id, task_acq["id"], acq_user)
            assert [e["event_type"] for e in detail["events"]] == ["created", "completed"]
            all_task_rows = await _rows(
                conn,
                "SELECT id FROM deal_tasks WHERE deal_id=$1",
                deal_id,
            )
            assert len({r["id"] for r in all_task_rows}) == len(all_task_rows) >= 4
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_task_concurrent_completion_and_cancellation(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        conn2 = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            deal_id, lead_id = await _make_deal(
                conn, fx, "tasksrace", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_pending", released=True,
            )
            await _assign_resp(conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"])
            tc_user = await _live_user(conn, p["tc"])
            svc_a = TransactionTaskService(conn)
            svc_b = TransactionTaskService(conn2)
            created = await svc_a.create_task(
                deal_id,
                TaskCreateRequest(
                    task_type="earnest_money", title="Confirm earnest money",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at="2099-01-01T00:00:00+00:00",
                ),
                tc_user,
            )
            task_id = created["task"]["id"]

            async def complete():
                return await svc_a.update_task(
                    deal_id, task_id,
                    TaskUpdateRequest(status="completed", completion_evidence="Wire receipt confirmed"),
                    tc_user,
                )

            async def cancel():
                return await svc_b.update_task(
                    deal_id, task_id,
                    TaskUpdateRequest(status="canceled", reason="Duplicate task"),
                    tc_user,
                )

            results = await asyncio.wait_for(
                asyncio.gather(complete(), cancel(), return_exceptions=True), timeout=15
            )
            ok = [r for r in results if isinstance(r, dict)]
            errors = [r for r in results if isinstance(r, Exception)]
            assert len(ok) + len(errors) == 2
            assert all(isinstance(e, DealWorkflowConflict) for e in errors), errors
            final = dict(await conn.fetchrow("SELECT * FROM deal_tasks WHERE id=$1", task_id))
            terminal_events = await _rows(
                conn,
                "SELECT event_type FROM deal_task_events WHERE task_id=$1 AND event_type IN ('completed','canceled')",
                task_id,
            )
            assert len(terminal_events) == 1
            assert final["status"] in ("completed", "canceled")
            deal_events = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1 AND event_type IN ('task_completed','task_canceled')",
                deal_id,
            )
            assert len(deal_events) == 1
        finally:
            await _cleanup(conn, fx)
            await conn.close()
            await conn2.close()

    _run(run())


def test_closing_responsibility_readiness_non_assignment_and_task_no_false_close(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            mgr_user = await _live_user(conn, p["mgr"])
            tc_user = await _live_user(conn, p["tc"])
            dispo_user = await _live_user(conn, p["dispo"])
            svc = TransactionTaskService(conn)
            deal_svc = DealService(conn)

            # Assignment deal with verified assignment evidence but no TC responsibility.
            deal_a, lead_a = await _make_deal(
                conn, fx, "closeA", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_signed", released=True,
            )
            buyer_a = await _add_engagement(conn, fx, "closeA", deal_a, lead_a, p["acq"])
            ev_iso = _iso()
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_buyer_id=$2,
                       assignment_signed_at=$3,
                       assignment_execution_evidence_type='external',
                       assignment_execution_evidence_reference='signed.pdf',
                       assignment_execution_evidence_recorded_at=$3,
                       assignment_execution_evidence_agreement_id=$4,
                       assignment_execution_evidence_buyer_id=$2,
                       closing_target_date='2026-06-30'
                 WHERE id=$1
                """,
                deal_a, buyer_a, ev_iso, f"agr-close-{fx.tag}",
            )
            await _insert_executed_agreement(
                conn, fx, deal_a, lead_a, buyer_a, f"agr-close-{fx.tag}"
            )
            readiness = await svc.get_closing_readiness(deal_a, admin_user)
            blocker_codes = {b["code"] for b in readiness["blockers"]}
            assert "missing_closing_responsibility" in blocker_codes
            assert "missing_assignment_execution_evidence" not in blocker_codes
            assert readiness["closing_responsibility"]["accounted"] is False
            assert readiness["ready_to_close"] is False

            # Adding pending/overdue tasks creates warnings, never blockers or close.
            overdue = await svc.create_task(
                deal_a,
                TaskCreateRequest(
                    task_type="closing_completion", title="Coordinate closing signing",
                    responsible_department="transaction_coordination",
                    responsible_operator_id=p["tc"],
                    due_at="2020-01-02T00:00:00+00:00",
                ),
                admin_user,
            )
            await svc.create_task(
                deal_a,
                TaskCreateRequest(
                    task_type="funds_reconciliation", title="Reconcile closing funds",
                    responsible_department="transaction_coordination",
                    due_at="2099-01-01T00:00:00+00:00",
                ),
                admin_user,
            )
            readiness = await svc.get_closing_readiness(deal_a, admin_user)
            warning_codes = {w["code"] for w in readiness["warnings"]}
            assert "overdue_tasks" in warning_codes
            assert "pending_transaction_tasks" in warning_codes
            assert "closing_completion_task_pending" in warning_codes
            assert "funds_reconciliation_pending" in warning_codes
            assert {b["code"] for b in readiness["blockers"]} == {"missing_closing_responsibility"}

            # Completing closing_completion task without accounted closing
            # responsibility is blocked; completing tasks never closes the deal
            # or creates receipts/funds.
            with pytest.raises(DealWorkflowConflict):
                await svc.update_task(
                    deal_a, overdue["task"]["id"],
                    TaskUpdateRequest(status="completed", completion_evidence="Closing confirmed"),
                    tc_user,
                )
            # Exception authorization: disposition owner/TC/training-limited manager denied.
            with pytest.raises(DealWorkflowForbidden):
                await svc.record_closing_exception(
                    deal_a, ClosingExceptionRequest(reason="Unusual legacy closing"), dispo_user,
                )
            with pytest.raises(DealWorkflowForbidden):
                await svc.record_closing_exception(
                    deal_a, ClosingExceptionRequest(reason="Unusual legacy closing"), tc_user,
                )
            mgr_no_corr = await _add_operator(conn, fx, "mgr-nocorr", role="manager")
            await _set_caps(conn, mgr_no_corr, can_manage_dispositions=1)
            with pytest.raises(DealWorkflowForbidden):
                await svc.record_closing_exception(
                    deal_a, ClosingExceptionRequest(reason="Unusual legacy closing"),
                    await _live_user(conn, mgr_no_corr),
                )

            # Accepted/authorized TC responsibility satisfies closing accounting.
            # Accepted/authorized TC responsibility satisfies closing accounting,
            # but revoking live can_coordinate_transactions capability revokes
            # closing-responsibility accounting (historical attribution remains).
            await _assign_resp(
                conn, fx, deal_a, lead_a, "transaction_coordination", p["tc"],
                source="accepted_handoff", accepted_at=_iso(),
            )
            readiness = await svc.get_closing_readiness(deal_a, admin_user)
            assert readiness["closing_responsibility"]["accounted"] is True
            assert readiness["closing_responsibility"]["basis"] == "accepted_handoff"
            assert "missing_closing_responsibility" not in {b["code"] for b in readiness["blockers"]}
            assert readiness["ready_to_close"] is True  # warnings do not block

            await _set_caps(conn, p["tc"], can_coordinate_transactions=0)
            readiness_revoked = await svc.get_closing_readiness(deal_a, admin_user)
            assert readiness_revoked["closing_responsibility"]["accounted"] is False
            assert readiness_revoked["closing_responsibility"]["responsibility"]["operator_coordination_capable"] is False
            assert "missing_closing_responsibility" in {b["code"] for b in readiness_revoked["blockers"]}
            assert readiness_revoked["closing_responsibility"]["responsibility"]["accepted"] is True
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, lead_a, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            await _set_caps(conn, p["tc"], can_coordinate_transactions=1)

            completed = await svc.update_task(
                deal_a, overdue["task"]["id"],
                TaskUpdateRequest(status="completed", completion_evidence="Closing confirmed"),
                tc_user,
            )
            assert completed["task"]["status"] == "completed"
            deal_after_task = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_a))
            assert deal_after_task["stage"] == "assignment_signed"
            assert deal_after_task["closed_at"] is None
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id=$1", deal_a
            )) == 0

            # Normal closing completion via canonical deal update succeeds with
            # accounted responsibility.
            await deal_svc.upsert_deal(
                fx.org_id, lead_a, DealUpdateRequest(stage="closed"), p["admin"],
                current_user=admin_user,
            )
            closed_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_a))
            assert closed_row["stage"] == "closed"
            assert closed_row["closed_at"] is not None

            # Legacy closing coordinator alone is history, not employee acceptance;
            # audited manager exception allows closing.
            deal_b, lead_b = await _make_deal(
                conn, fx, "closeB", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_signed", released=True,
            )
            buyer_b = await _add_engagement(conn, fx, "closeB", deal_b, lead_b, p["acq"])
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_buyer_id=$2, assignment_signed_at=$3,
                       assignment_execution_evidence_recorded_at=$3,
                       assignment_execution_evidence_agreement_id=$4,
                       assignment_execution_evidence_buyer_id=$2
                 WHERE id=$1
                """,
                deal_b, buyer_b, _iso(), f"agr-closeB-{fx.tag}",
            )
            await _insert_executed_agreement(
                conn, fx, deal_b, lead_b, buyer_b, f"agr-closeB-{fx.tag}"
            )
            await _assign_resp(
                conn, fx, deal_b, lead_b, "transaction_coordination", p["acq"],
                source="legacy_closing_coordinator", accepted_at=None,
            )
            readiness_b = await svc.get_closing_readiness(deal_b, admin_user)
            assert readiness_b["closing_responsibility"]["accounted"] is False
            assert readiness_b["closing_responsibility"]["responsibility"]["legacy_closing_coordinator"] is True
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, lead_b, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            with pytest.raises(DealWorkflowValidation):
                await svc.record_closing_exception(
                    deal_b, ClosingExceptionRequest(reason=" "), mgr_user,
                )
            exception_state = await svc.record_closing_exception(
                deal_b, ClosingExceptionRequest(reason="Legacy coordinator transition closing"),
                mgr_user,
            )
            assert exception_state["closing_responsibility"]["accounted"] is True
            assert exception_state["closing_responsibility"]["basis"] == "audited_exception"
            assert exception_state["ready_to_close"] is True
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='closing_exception_recorded'",
                deal_b,
            )
            await deal_svc.upsert_deal(
                fx.org_id, lead_b, DealUpdateRequest(stage="closed"), p["admin"],
                current_user=admin_user,
            )
            assert (await conn.fetchval("SELECT stage FROM deals WHERE id=$1", deal_b)) == "closed"

            # Authorized manager_assignment (accepted_at NULL) also accounts for responsibility.
            deal_c, lead_c = await _make_deal(
                conn, fx, "closeC", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_pending", released=True,
            )
            await _assign_resp(
                conn, fx, deal_c, lead_c, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            readiness_c = await svc.get_closing_readiness(deal_c, admin_user)
            assert readiness_c["closing_responsibility"]["accounted"] is True
            assert readiness_c["closing_responsibility"]["basis"] == "authorized_assignment"
            blocker_codes_c = {b["code"] for b in readiness_c["blockers"]}
            assert "missing_assignment_execution_evidence" in blocker_codes_c
            assert "missing_selected_buyer" in blocker_codes_c
            assert readiness_c["ready_to_close"] is False

            # Non-assignment creative structure never acquires assignment blockers.
            creative_id, creative_lead = await _make_deal(
                conn, fx, "creativeTC", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await conn.execute(
                "UPDATE deals SET transaction_type='double_close', buyer_assignment_price_cents=NULL, expected_assignment_fee_cents=NULL WHERE id=$1",
                creative_id,
            )
            await _assign_resp(
                conn, fx, creative_id, creative_lead, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            creative_readiness = await svc.get_closing_readiness(creative_id, admin_user)
            creative_blockers = {b["code"] for b in creative_readiness["blockers"]}
            assert not (creative_blockers & {
                "missing_assignment_execution_evidence", "assignment_failed", "missing_selected_buyer",
            })
            assert creative_readiness["blockers"] == []
            assert creative_readiness["ready_to_close"] is True
            # No fabricated assignment prices/fees.
            creative_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", creative_id))
            assert creative_row["buyer_assignment_price_cents"] is None
            assert creative_row["expected_assignment_fee_cents"] is None
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())


def test_closing_readiness_and_closure_share_authoritative_prerequisites(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            p = await _prepare_people(conn, fx)
            admin_user = await _live_user(conn, p["admin"])
            svc = TransactionTaskService(conn)
            deal_svc = DealService(conn)

            # Non-assignment creative deal: missing verified contract evidence is
            # a blocker in readiness AND rejected by actual closing.
            creative_id, creative_lead = await _make_deal(
                conn, fx, "closePrereq", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="buyer_interest", released=True,
            )
            await conn.execute(
                """
                UPDATE deals
                   SET transaction_type='double_close',
                       buyer_assignment_price_cents=NULL,
                       expected_assignment_fee_cents=NULL,
                       contract_execution_evidence_type=NULL,
                       contract_execution_evidence_document_id=NULL,
                       contract_execution_evidence_reference=NULL,
                       external_contract_executed_at=NULL
                 WHERE id=$1
                """,
                creative_id,
            )
            await _assign_resp(
                conn, fx, creative_id, creative_lead, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            readiness = await svc.get_closing_readiness(creative_id, admin_user)
            assert "missing_contract_evidence" in {b["code"] for b in readiness["blockers"]}
            assert readiness["ready_to_close"] is False
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, creative_lead, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            assert (await conn.fetchval("SELECT stage FROM deals WHERE id=$1", creative_id)) != "closed"
            # Restoring verified contract evidence unblocks both projection and close.
            has_col = bool(await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='deals' AND column_name='external_contract_executed_at')"
            ))
            assert has_col
            await conn.execute(
                """
                UPDATE deals
                   SET contract_execution_evidence_type='external',
                       external_contract_executed_at=$2,
                       contract_execution_evidence_reference='executed-contract.pdf'
                 WHERE id=$1
                """,
                creative_id, _iso(),
            )
            readiness_ok = await svc.get_closing_readiness(creative_id, admin_user)
            assert readiness_ok["blockers"] == []
            assert readiness_ok["ready_to_close"] is True
            await deal_svc.upsert_deal(
                fx.org_id, creative_lead, DealUpdateRequest(stage="closed"), p["admin"],
                current_user=admin_user,
            )
            assert (await conn.fetchval("SELECT stage FROM deals WHERE id=$1", creative_id)) == "closed"

            # Assignment structure: failed assignment, missing current execution
            # evidence, and selected-buyer mismatch all block both readiness and close.
            deal_id, lead_id = await _make_deal(
                conn, fx, "closePrereqA", lead_owner=p["acq"], opportunity_owner=p["acq"],
                stage="assignment_signed", released=True,
            )
            buyer_id = await _add_engagement(conn, fx, "closePrereqA", deal_id, lead_id, p["acq"])
            other_buyer = await _add_engagement(conn, fx, "closePrereqA2", deal_id, lead_id, p["acq"])
            agr_id = f"agr-prereq-{fx.tag}"
            await _insert_executed_agreement(conn, fx, deal_id, lead_id, buyer_id, agr_id)
            await conn.execute(
                """
                UPDATE deals
                   SET assignment_buyer_id=$2,
                       assignment_signed_at=$3,
                       assignment_execution_evidence_type='external',
                       assignment_execution_evidence_reference='signed.pdf',
                       assignment_execution_evidence_recorded_at=$3,
                       assignment_execution_evidence_agreement_id=$4,
                       assignment_execution_evidence_buyer_id=$2,
                       assignment_failed_at=$3,
                       assignment_failure_reason='Buyer failed'
                 WHERE id=$1
                """,
                deal_id, buyer_id, _iso(), agr_id,
            )
            await _assign_resp(
                conn, fx, deal_id, lead_id, "transaction_coordination", p["tc"],
                source="manager_assignment", accepted_at=None,
            )
            ready_failed = await svc.get_closing_readiness(deal_id, admin_user)
            assert "assignment_failed" in {b["code"] for b in ready_failed["blockers"]}
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, lead_id, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            await conn.execute("UPDATE deals SET assignment_failed_at=NULL, assignment_failure_reason=NULL WHERE id=$1", deal_id)

            # Missing current execution evidence.
            await conn.execute(
                "UPDATE deals SET assignment_execution_evidence_recorded_at=NULL WHERE id=$1", deal_id
            )
            ready_missing = await svc.get_closing_readiness(deal_id, admin_user)
            assert "missing_assignment_execution_evidence" in {b["code"] for b in ready_missing["blockers"]}
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, lead_id, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            await conn.execute(
                "UPDATE deals SET assignment_execution_evidence_recorded_at=$2 WHERE id=$1",
                deal_id, _iso(),
            )

            # Selected buyer mismatch against executed agreement/evidence.
            await conn.execute(
                "UPDATE deals SET assignment_buyer_id=$2 WHERE id=$1", deal_id, other_buyer
            )
            ready_mismatch = await svc.get_closing_readiness(deal_id, admin_user)
            assert "assignment_evidence_buyer_mismatch" in {b["code"] for b in ready_mismatch["blockers"]}
            with pytest.raises(DealValidationError):
                await deal_svc.upsert_deal(
                    fx.org_id, lead_id, DealUpdateRequest(stage="closed"), p["admin"],
                    current_user=admin_user,
                )
            await conn.execute("UPDATE deals SET assignment_buyer_id=$2 WHERE id=$1", deal_id, buyer_id)
            ready_final = await svc.get_closing_readiness(deal_id, admin_user)
            assert ready_final["blockers"] == []
            assert ready_final["ready_to_close"] is True
        finally:
            await _cleanup(conn, fx)
            await conn.close()

    _run(run())
