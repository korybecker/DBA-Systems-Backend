"""
backend/test_phase5d_release_db.py

Focused PostgreSQL coverage for Phase 5D.2 acquisition release/readiness:
- Verified contract evidence (external + Documenso) with org/opportunity checks.
- Explicit release gating, checklist, no buyer price requirement.
- Disposition release gates vs TC availability independent of release.
- Buyer-marketing baseline readiness gate (approval protected, queued blast kept).
- Ownership/origination preservation and concurrent/idempotent release.
- Disabled-feature compatibility.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest

from buyers.service import BuyerBlastStateError, BuyerService
from deal_workflow.schemas import (
    ContractEvidenceRequest,
    DealHandoffCreateRequest,
    ManagerResponsibilityAssignRequest,
    ReadinessItemUpdate,
    ReadinessUpdateRequest,
    ReleaseRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowForbidden,
    DealWorkflowService,
    DealWorkflowValidation,
)
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_responsibilities_db import _make_deal, _rows, _set_caps


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _uncontracted_deal(conn, fx: Fixture, suffix: str, *, lead_owner: str, opp_owner: str,
                              stage: str = "assignment_pending") -> tuple[str, str]:
    lead_id = await fx.add_lead(suffix, owner=lead_owner)
    await conn.execute(
        """
        UPDATE leads
           SET opportunity_owner_operator_id = $1,
               assigned_representative_id = $2,
               kanban_stage = 'Under Contract',
               offer_price = 9500000,
               contract_signed_at = NULL,
               updated_at = $3
         WHERE id = $4
        """,
        opp_owner, lead_owner, _iso(), lead_id,
    )
    deal_id = f"deal-{suffix}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, transaction_type,
            acquisition_purchase_price_cents, created_by_operator_id,
            updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,'assignment',9500000,$5,$5,$6,$6)
        """,
        deal_id, fx.org_id, lead_id, stage, opp_owner, _iso(),
    )
    return deal_id, lead_id


async def _insert_doc(conn, fx: Fixture, *, lead_id: str, org: str | None = None,
                      doc_id: str | None = None, documenso_id: str | None = None,
                      status: str = "completed") -> str:
    did = doc_id or f"doc-{uuid.uuid4().hex[:8]}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO documents (
            id, organization_id, lead_id, kind, template_key, title, status,
            documenso_document_id, completed_at, created_at, updated_at
        ) VALUES ($1,$2,$3,'envelope','acquisition_contract','Acquisition contract',$4,$5,$6,$6,$6)
        """,
        did, org or fx.org_id, lead_id, status, documenso_id, now,
    )
    return did


async def _insert_blast(conn, fx: Fixture, *, lead_id: str, org: str,
                        price_cents: int | None = 15000000,
                        status: str = "awaiting_approval",
                        recipient_count: int = 1) -> tuple[str, str]:
    now = _iso()
    dist_id = f"dist-{uuid.uuid4().hex[:8]}"
    await conn.execute(
        """
        INSERT INTO buyer_distributions (
            id, organization_id, lead_id, contract_key, buyer_asking_price_cents,
            version, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,1,$6,$6)
        """,
        dist_id, org, lead_id, lead_id, price_cents, now,
    )
    await conn.execute(
        "INSERT INTO buyer_distribution_leads (distribution_id, lead_id, position) VALUES ($1,$2,0)",
        dist_id, lead_id,
    )
    blast_id = f"blast-{uuid.uuid4().hex[:8]}"
    await conn.execute(
        """
        INSERT INTO blast_queue (
            id, lead_id, organization_id, status, recipient_count, sent_count,
            created_at, distribution_id, buyer_asking_price_cents
        ) VALUES ($1,$2,$3,$4,$5,0,$6,$7,$8)
        """,
        blast_id, lead_id, org, status, recipient_count, now, dist_id, price_cents,
    )
    return blast_id, dist_id


def test_valid_release_documenso_external_and_evidence_authorization(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            app_rep = await _add_operator_simple(conn, fx, "relrep")
            for op in (rep_a, rep_b, mgr, app_rep):
                await _set_caps(conn, op, can_manage_dispositions=1,
                                can_coordinate_transactions=1)
            deal_id, lead_id = await _uncontracted_deal(
                conn, fx, "r1", lead_owner=rep_b, opp_owner=rep_a
            )
            svc = DealWorkflowService(conn)

            # Initial state: not executed, not released, TC unavailable.
            readiness = await svc.get_release_readiness(deal_id, fx.user("rep-a"))
            assert readiness["contract_executed"] is False
            assert readiness["tc_available"] is False
            assert readiness["ready_for_dispositions"] is False
            codes = {b["code"] for b in readiness["blockers"]}
            assert "missing_contract_evidence" in codes
            assert readiness["permissions"]["can_release"] is False

            # Missing evidence is a hard release block.
            with pytest.raises(DealWorkflowConflict):
                await svc.release_to_dispositions(deal_id, ReleaseRequest(), fx.user("rep-a"))
            # Unauthorized actor cannot release or record evidence.
            with pytest.raises(DealWorkflowForbidden):
                await svc.release_to_dispositions(deal_id, ReleaseRequest(), fx.user("rep-b"))
            with pytest.raises(DealWorkflowForbidden):
                await svc.record_contract_evidence(
                    deal_id,
                    ContractEvidenceRequest(executed_at=_iso(), reference="fake"),
                    fx.user("rep-b"),
                )

            # Document association must match exact organization and opportunity.
            other_lead = await fx.add_lead("r1-other", owner=rep_b)
            wrong_lead_doc = await _insert_doc(conn, fx, lead_id=other_lead)
            with pytest.raises(DealWorkflowValidation):
                await svc.record_contract_evidence(
                    deal_id,
                    ContractEvidenceRequest(executed_at=_iso(), document_id=wrong_lead_doc),
                    fx.user("rep-a"),
                )
            wrong_org_doc = await _insert_doc(
                conn, fx, lead_id=lead_id, org=fx.org2_id,
                documenso_id="d-other-org",
            )
            with pytest.raises(DealWorkflowValidation):
                await svc.record_contract_evidence(
                    deal_id,
                    ContractEvidenceRequest(executed_at=_iso(), document_id=wrong_org_doc),
                    fx.user("rep-a"),
                )
            # Documenso evidence requires a completed document.
            pending_doc = await _insert_doc(
                conn, fx, lead_id=lead_id, documenso_id="docus-pending", status="sent"
            )
            with pytest.raises(DealWorkflowValidation):
                await svc.record_contract_evidence(
                    deal_id,
                    ContractEvidenceRequest(
                        executed_at=_iso(), document_id=pending_doc, evidence_type="documenso"
                    ),
                    fx.user("rep-a"),
                )
            # External evidence invalid timestamp rejected.
            with pytest.raises(DealWorkflowValidation):
                await svc.record_contract_evidence(
                    deal_id,
                    ContractEvidenceRequest(executed_at="not-a-date", reference="ext-1"),
                    fx.user("rep-a"),
                )

            # External executed contract evidence by current acquisition owner.
            readiness = await svc.record_contract_evidence(
                deal_id,
                ContractEvidenceRequest(
                    executed_at=_iso(), reference="external-scan-123", notes="Signed in person"
                ),
                fx.user("rep-a"),
            )
            assert readiness["evidence"]["recorded"] is True
            assert readiness["evidence"]["evidence_type"] == "external"
            assert readiness["contract_executed"] is True
            assert readiness["tc_available"] is True
            assert readiness["blockers"] == []
            assert readiness["permissions"]["can_release"] is True

            # Checklist update is lightweight and does not hard-block release.
            readiness = await svc.update_readiness(
                deal_id,
                ReadinessUpdateRequest(items=[
                    ReadinessItemUpdate(item_key="photographs", status="complete", notes="Uploaded"),
                    ReadinessItemUpdate(item_key="access_information", status="not_applicable"),
                    ReadinessItemUpdate(item_key="custom_note", label="Custom", status="incomplete"),
                ]),
                fx.user("rep-a"),
            )
            checklist = {i["item_key"]: i for i in readiness["checklist"]}
            assert checklist["photographs"]["status"] == "complete"
            assert checklist["access_information"]["status"] == "not_applicable"
            assert checklist["title_information"]["status"] == "incomplete"
            assert any(w["code"] == "checklist_title_information" for w in readiness["warnings"])
            assert readiness["blockers"] == []

            # No buyer-facing asking price/distribution required for release.
            released = await svc.release_to_dispositions(
                deal_id,
                ReleaseRequest(note="Ready for dispositions", release_to_queue=True),
                fx.user("rep-a"),
            )
            assert released["ready_for_dispositions"] is True
            assert released["ready_for_dispositions_note"] == "Ready for dispositions"
            assert released["already_released"] is False
            events = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1 ORDER BY created_at",
                deal_id,
            )
            assert "contract_evidence_recorded" in [e["event_type"] for e in events]
            assert "released_to_dispositions" in [e["event_type"] for e in events]
            # Ownership preserved.
            lead = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id))
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_b
            deal = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal["created_by_operator_id"] == rep_a

            # Release created a shared Dispositions queue offer that can be claimed.
            queue = await svc.list_handoffs(
                fx.user("rep-b"), box="queue", department="dispositions"
            )
            queue_item = next(h for h in queue["items"] if h["deal_id"] == deal_id)
            claimed = await svc.claim_handoff(queue_item["id"], fx.user("rep-b"))
            assert claimed["handoff"]["status"] == "accepted"

            # Second release is idempotent and does not duplicate the event.
            again = await svc.release_to_dispositions(deal_id, ReleaseRequest(), fx.user("rep-a"))
            assert again["already_released"] is True
            events2 = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1",
                deal_id,
            )
            assert sum(1 for e in events2 if e["event_type"] == "released_to_dispositions") == 1

            # Documenso-executed contract evidence path.
            deal2, lead2 = await _uncontracted_deal(
                conn, fx, "r2", lead_owner=rep_a, opp_owner=rep_a
            )
            doc_id = await _insert_doc(
                conn, fx, lead_id=lead2, documenso_id="docus-completed-1", status="completed"
            )
            ready2 = await svc.record_contract_evidence(
                deal2,
                ContractEvidenceRequest(executed_at=_iso(), document_id=doc_id),
                fx.user("rep-a"),
            )
            assert ready2["evidence"]["evidence_type"] == "documenso"
            assert ready2["evidence"]["document_id"] == doc_id
            assert ready2["blockers"] == []
            released2 = await svc.release_to_dispositions(
                deal2, ReleaseRequest(note="Documenso completed"), fx.user("rep-a")
            )
            assert released2["ready_for_dispositions"] is True
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


async def _add_operator_simple(conn, fx: Fixture, name: str) -> str:
    op_id = f"op-{name}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            manager_id
        ) VALUES ($1,$2,'x',$3,$4,'Tester','employee',$5,1,1,1,1,1,$6)
        """,
        op_id, f"{name}-{fx.tag}", _iso(), name.title(), fx.org_id, fx.operator_ids["mgr"],
    )
    fx.operator_ids[name] = op_id
    fx.operator_meta[name] = {
        "role": "employee", "org": fx.org_id,
        "prospect": 1, "agent": 1, "buyer": 1, "inbound": 1,
    }
    return op_id


def test_premature_disposition_gate_tc_independence_and_marketing_gate(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            for op in (rep_a, rep_b, mgr):
                await _set_caps(conn, op, can_manage_dispositions=1,
                                can_coordinate_transactions=1)
            deal_id, lead_id = await _make_deal(
                conn, fx, "g1", lead_owner=rep_b, opportunity_owner=rep_a, released=False
            )
            deal = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal["ready_for_dispositions_at"] is None
            svc = DealWorkflowService(conn)

            # Unreleased: dispositions creation, assignment, and legacy bypass claim blocked.
            with pytest.raises(DealWorkflowConflict):
                await svc.create_handoff(
                    deal_id,
                    DealHandoffCreateRequest(department="dispositions"),
                    fx.user("rep-a"),
                )
            with pytest.raises(DealWorkflowConflict):
                await svc.assign_responsibility(
                    deal_id, "dispositions",
                    ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="premature"),
                    fx.user("mgr"),
                )
            # Simulate a legacy/alternate pending dispositions handoff inserted before release.
            legacy_hid = f"legacy-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_handoffs (
                    id, organization_id, deal_id, lead_id, department, status,
                    from_operator_id, to_operator_id, initiated_by_operator_id,
                    queue_offer, expected_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,'dispositions','pending',$5,$6,$5,0,NULL,$7,$7)
                """,
                legacy_hid, fx.org_id, deal_id, lead_id, rep_a, rep_b, _iso(),
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.accept_handoff(legacy_hid, fx.user("rep-b"))
            await conn.execute("UPDATE deal_handoffs SET status='withdrawn' WHERE id=$1", legacy_hid)

            # TC responsibility is independent of disposition release (contract executed).
            tc = await svc.assign_responsibility(
                deal_id, "transaction_coordination",
                ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="TC early"),
                fx.user("mgr"),
            )
            assert tc["responsibility"]["operator_id"] == rep_b
            tc_handoff = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="transaction_coordination", to_operator_id=rep_a
                ),
                fx.user("rep-b"),
            )
            tc_accepted = await svc.accept_handoff(tc_handoff["handoff"]["id"], fx.user("rep-a"))
            assert tc_accepted["handoff"]["status"] == "accepted"
            assert (await conn.fetchval(
                "SELECT operator_id FROM deal_responsibilities WHERE deal_id=$1 AND department='dispositions'",
                deal_id,
            )) is None

            # TC blocked until acquisition contract execution evidence exists.
            deal_unsigned, _ = await _uncontracted_deal(
                conn, fx, "g2", lead_owner=rep_a, opp_owner=rep_a
            )
            await conn.execute(
                "UPDATE deals SET contract_execution_evidence_type=NULL, "
                "contract_execution_evidence_reference=NULL, external_contract_executed_at=NULL "
                "WHERE id=$1",
                deal_unsigned,
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.assign_responsibility(
                    deal_unsigned, "transaction_coordination",
                    ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="too early"),
                    fx.user("mgr"),
                )

            # Marketing approval gate: existing queued blast preserved and not approvable early.
            blast_id, _ = await _insert_blast(conn, fx, lead_id=lead_id, org=fx.org_id)
            buyer_svc = BuyerService(conn)
            with pytest.raises(BuyerBlastStateError) as exc:
                await buyer_svc.approve_blast(
                    blast_id, organization_id=fx.org_id, background_tasks=None,
                    actor_id=rep_a, preview_hash=None,
                )
            assert "released" in str(exc.value).lower() or "readiness" in str(exc.value).lower()
            blast_row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert blast_row["status"] == "awaiting_approval"
            assert blast_row["sent_count"] == 0

            # Release (no buyer price needed) but still no disposition responsibility => blocked.
            await svc.release_to_dispositions(
                deal_id, ReleaseRequest(note="Release"), fx.user("rep-a")
            )
            with pytest.raises(BuyerBlastStateError):
                await buyer_svc.approve_blast(
                    blast_id, organization_id=fx.org_id, background_tasks=None,
                    actor_id=rep_a, preview_hash=None,
                )
            blast_row = dict(await conn.fetchrow("SELECT * FROM blast_queue WHERE id=$1", blast_id))
            assert blast_row["status"] == "awaiting_approval"

            # Assign disposition responsibility; now blast approval proceeds.
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="Dispositions owner"),
                fx.user("mgr"),
            )
            approved = await buyer_svc.approve_blast(
                blast_id, organization_id=fx.org_id, background_tasks=None,
                actor_id=rep_a, preview_hash=None,
            )
            assert approved is not None
            assert approved["status"] == "pending"
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_release_stale_handoff_and_disabled_feature(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            for op in (rep_a, rep_b, mgr):
                await _set_caps(conn, op, can_manage_dispositions=1,
                                can_coordinate_transactions=1)
            deal_id, lead_id = await _make_deal(
                conn, fx, "c1", lead_owner=rep_b, opportunity_owner=rep_a, released=False
            )
            monkeypatch.setenv("PHASE5D_ENABLED", "true")
            conn_a = await _connect()
            conn_b = await _connect()
            try:
                svc_a = DealWorkflowService(conn_a)
                svc_b = DealWorkflowService(conn_b)
                results = await asyncio.gather(
                    svc_a.release_to_dispositions(deal_id, ReleaseRequest(note="A"), fx.user("rep-a")),
                    svc_b.release_to_dispositions(deal_id, ReleaseRequest(note="B"), fx.user("rep-a")),
                    return_exceptions=True,
                )
            finally:
                await conn_a.close()
                await conn_b.close()
            successes = [r for r in results if isinstance(r, dict)]
            assert len(successes) == 2, results
            assert sum(1 for s in successes if s["already_released"] is False) == 1
            assert sum(1 for s in successes if s["already_released"] is True) == 1
            events = await _rows(
                conn,
                "SELECT * FROM deal_events WHERE deal_id=$1 AND event_type='released_to_dispositions'",
                deal_id,
            )
            assert len(events) == 1

            # Stale directed disposition handoff after a queue claim resolves concurrently.
            svc = DealWorkflowService(conn)
            first = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            # Manager resolves responsibility meanwhile, cancelling the pending offer.
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=mgr, reason="Interim"),
                fx.user("mgr"),
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.accept_handoff(first["handoff"]["id"], fx.user("rep-b"))

            # Disabled feature compatibility: new Phase 5D endpoints are 404 and
            # the legacy blast approval path does not require Phase 5D readiness.
            monkeypatch.setenv("PHASE5D_ENABLED", "false")
            deal_off, lead_off = await _make_deal(
                conn, fx, "off", lead_owner=rep_a, opportunity_owner=rep_a, released=False
            )
            # Clear evidence/release to prove old behavior is independent of 5D gates.
            await conn.execute(
                "UPDATE deals SET ready_for_dispositions_at=NULL, "
                "contract_execution_evidence_type=NULL, contract_execution_evidence_reference=NULL, "
                "external_contract_executed_at=NULL WHERE id=$1",
                deal_off,
            )
            blast_off, _ = await _insert_blast(conn, fx, lead_id=lead_off, org=fx.org_id)
            approved_off = await BuyerService(conn).approve_blast(
                blast_off, organization_id=fx.org_id, background_tasks=None,
                actor_id=rep_a, preview_hash=None,
            )
            assert approved_off is not None and approved_off["status"] == "pending"

            import httpx
            from fastapi import FastAPI
            from core.deps import get_current_user
            from deal_workflow.router import router as deal_workflow_router

            app = FastAPI()
            app.state.db = conn
            app.include_router(deal_workflow_router)
            app.dependency_overrides[get_current_user] = lambda: fx.user("rep-a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                r = await client.post(f"/api/deal-workflow/deals/{deal_off}/release", json={})
                assert r.status_code == 404
                r = await client.get(f"/api/deal-workflow/deals/{deal_off}/readiness")
                assert r.status_code == 404
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
