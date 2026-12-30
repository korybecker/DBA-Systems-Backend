"""
backend/test_phase5d_responsibilities_db.py

Focused PostgreSQL regression coverage for Phase 5D.1 departmental
responsibility and handoff backend:
- Migration 117 schema, constraints, idempotent re-run.
- Directed handoff lifecycle: decline, withdraw, accept, return, reassign.
- Shared departmental queue offers and atomic concurrent claims.
- Management assignment, inactive-owner resolution, scoped management.
- Department eligibility, explicit capabilities, active-account, training,
  organization isolation, and stale-action rejection.
- Audited responsibility history and handoff events.
- Preservation of acquisition opportunity and relationship ownership.
- Same operator holding multiple departmental responsibilities.
- Named disposition collaborator primitive.
- Feature-flag-disabled compatibility and API surface.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

from deal_workflow.router import router as deal_workflow_router
from deal_workflow.schemas import (
    CollaboratorAddRequest,
    DealHandoffCreateRequest,
    ManagerResponsibilityAssignRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowForbidden,
    DealWorkflowNotFound,
    DealWorkflowService,
    DealWorkflowValidation,
)
from deals.service import DealService
from test_phase2_communication_db import Fixture, _connect

ROOT = Path(__file__).resolve().parent


def _run(coro):
    return asyncio.run(coro)


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _set_caps(conn, operator_id: str, **caps) -> None:
    allowed = {
        "can_manage_dispositions", "can_prepare_buyer_marketing",
        "can_approve_buyer_marketing", "can_dispatch_assignment_agreements",
        "can_execute_assignment", "can_coordinate_transactions",
        "can_close_transactions", "can_view_deal_financials",
        "can_manage_deal_financials", "can_manage_deal_corrections",
        "is_active", "manager_id", "training_required",
        "training_qualified_at", "training_requalification_required",
    }
    fields = {k: v for k, v in caps.items() if k in allowed}
    if not fields:
        return
    sets = ", ".join(f"{k} = ${i + 2}" for i, k in enumerate(fields))
    await conn.execute(
        f"UPDATE operators SET {sets} WHERE id = $1",
        operator_id,
        *fields.values(),
    )


async def _add_operator(
    conn, fx: Fixture, username: str, *, role: str = "employee",
    org: str | None = None, manager_id: str | None = None,
) -> str:
    op_id = f"op-{username}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            manager_id
        ) VALUES ($1,$2,'x',$3,$4,'Tester',$5,$6,1,1,1,1,1,$7)
        """,
        op_id,
        f"{username}-{fx.tag}",
        _iso(),
        username.title(),
        role,
        org or fx.org_id,
        manager_id,
    )
    fx.operator_ids[username] = op_id
    fx.operator_meta[username] = {
        "role": role, "org": org or fx.org_id,
        "prospect": 1, "agent": 1, "buyer": 1, "inbound": 1,
    }
    return op_id


async def _make_deal(
    conn, fx: Fixture, suffix: str, *, lead_owner: str | None = None,
    opportunity_owner: str | None = None,
    closing_coordinator: str | None = None,
    stage: str = "assignment_pending",
    released: bool = True,
) -> tuple[str, str]:
    lead_id = await fx.add_lead(suffix, owner=lead_owner)
    now = _iso()
    await conn.execute(
        """
        UPDATE leads
           SET opportunity_owner_operator_id = $1,
               assigned_representative_id = COALESCE($2, assigned_representative_id),
               kanban_stage = 'Under Contract',
               contract_signed_at = $3,
               offer_price = 10000000,
               updated_at = $3
         WHERE id = $4
        """,
        opportunity_owner, lead_owner, now, lead_id,
    )
    deal_id = f"deal-{suffix}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, transaction_type,
            acquisition_purchase_price_cents, closing_coordinator_operator_id,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at,
            contract_execution_evidence_type, contract_execution_evidence_reference,
            external_contract_executed_at, contract_evidence_recorded_at,
            ready_for_dispositions_at, ready_for_dispositions_by_operator_id
        ) VALUES ($1,$2,$3,$4,'assignment',10000000,$5,$6,$6,$7,$7,
                  'external','test-contract', $7, $7, $8, $6)
        """,
        deal_id, fx.org_id, lead_id, stage, closing_coordinator,
        opportunity_owner, now, now if released else None,
    )
    return deal_id, lead_id


async def _rows(conn, sql: str, *args):
    return [dict(r) for r in await conn.fetch(sql, *args)]


def test_directed_handoff_lifecycle_history_and_ownership_preservation():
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
                conn, fx, "d1", lead_owner=rep_a, opportunity_owner=rep_a
            )
            svc = DealWorkflowService(conn)

            # Directed offer does not create responsibility or ownership until accepted.
            first = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions", to_operator_id=rep_b,
                    request_note="Please market",
                ),
                fx.user("rep-a"),
                idempotency_key="idem-1",
            )
            hid = first["handoff"]["id"]
            assert first["handoff"]["status"] == "pending"
            assert first["handoff"]["queue_offer"] is False
            assert first["handoff"]["expected_operator_id"] is None
            assert await _rows(conn, "SELECT * FROM deal_responsibilities WHERE deal_id=$1", deal_id) == []

            # Idempotent replay returns the same handoff; different payload conflicts.
            replay = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions", to_operator_id=rep_b,
                    request_note="Please market",
                ),
                fx.user("rep-a"),
                idempotency_key="idem-1",
            )
            assert replay["idempotent_replay"] is True
            assert replay["handoff"]["id"] == hid
            with pytest.raises(DealWorkflowConflict):
                await svc.create_handoff(
                    deal_id,
                    DealHandoffCreateRequest(
                        department="dispositions", to_operator_id=mgr,
                        request_note="Different",
                    ),
                    fx.user("rep-a"),
                    idempotency_key="idem-1",
                )

            # Only intended recipient may decline/accept.
            with pytest.raises(DealWorkflowForbidden):
                await svc.accept_handoff(hid, fx.user("rep-a"))
            declined = await svc.decline_handoff(hid, "Busy", fx.user("rep-b"))
            assert declined["handoff"]["status"] == "declined"
            assert await _rows(conn, "SELECT * FROM deal_responsibilities WHERE deal_id=$1", deal_id) == []

            # Withdraw pending offer by sender.
            created = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            withdrawn = await svc.withdraw_handoff(
                created["handoff"]["id"], "Not needed yet", fx.user("rep-a")
            )
            assert withdrawn["handoff"]["status"] == "withdrawn"

            # Accept assigns responsibility; acquisition/relationship ownership unchanged.
            created = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            accepted = await svc.accept_handoff(created["handoff"]["id"], fx.user("rep-b"))
            assert accepted["handoff"]["status"] == "accepted"
            resp = (await _rows(
                conn, "SELECT * FROM deal_responsibilities WHERE deal_id=$1 AND department='dispositions'",
                deal_id,
            ))[0]
            assert resp["operator_id"] == rep_b
            assert resp["assignment_source"] == "accepted_handoff"
            assert resp["accepted_at"] is not None
            lead = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id))
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_a
            deal = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal["closing_coordinator_operator_id"] is None
            assert deal["ready_for_dispositions_at"] is not None

            # Reassign accepted responsibility by scoped manager.
            reassigned = await svc.reassign_handoff(
                created["handoff"]["id"], rep_a, "Manager balancing", fx.user("mgr")
            )
            assert reassigned["handoff"]["status"] == "reassigned"
            resp = dict(await conn.fetchrow(
                "SELECT * FROM deal_responsibilities WHERE deal_id=$1 AND department='dispositions'",
                deal_id,
            ))
            assert resp["operator_id"] == rep_a
            assert resp["assignment_source"] == "manager_assignment"
            assert resp["accepted_at"] is None

            # Return clears responsibility and creates a shared queue offer only.
            created2 = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            await svc.accept_handoff(created2["handoff"]["id"], fx.user("rep-b"))
            returned = await svc.return_handoff(
                created2["handoff"]["id"], "Returning to queue", fx.user("rep-b")
            )
            assert returned["handoff"]["status"] == "returned"
            assert returned["queue_handoff"]["status"] == "pending"
            assert returned["queue_handoff"]["queue_offer"] is True
            assert await _rows(
                conn, "SELECT * FROM deal_responsibilities WHERE deal_id=$1 AND department='dispositions'",
                deal_id,
            ) == []

            # Audited history/event integrity.
            hist = await _rows(
                conn,
                "SELECT action, assignment_source, previous_operator_id, new_operator_id "
                "FROM deal_responsibility_history WHERE deal_id=$1 ORDER BY created_at, id",
                deal_id,
            )
            actions = [h["action"] for h in hist]
            assert "assigned" in actions and "reassigned" in actions and "returned" in actions
            events = await _rows(
                conn, "SELECT event_type FROM deal_handoff_events WHERE deal_id=$1", deal_id
            )
            event_types = {e["event_type"] for e in events}
            assert {"created", "declined", "withdrawn", "accepted", "reassigned", "returned"} <= event_types
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_queue_offer_concurrent_claims_and_stale_action_rejection():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            for op in (rep_a, rep_b, mgr):
                await _set_caps(conn, op, can_manage_dispositions=1)
            deal_id, _ = await _make_deal(
                conn, fx, "q1", lead_owner=rep_a, opportunity_owner=rep_a
            )
            svc = DealWorkflowService(conn)
            created = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions"),
                fx.user("rep-a"),
            )
            hid = created["handoff"]["id"]
            assert created["handoff"]["queue_offer"] is True
            assert created["handoff"]["to_operator_id"] is None
            assert await _rows(conn, "SELECT * FROM deal_responsibilities WHERE deal_id=$1", deal_id) == []

            # Concurrent claims on independent PostgreSQL connections.
            conn_a = await _connect()
            conn_b = await _connect()
            try:
                svc_a = DealWorkflowService(conn_a)
                svc_b = DealWorkflowService(conn_b)
                results = await asyncio.gather(
                    svc_a.claim_handoff(hid, fx.user("rep-a")),
                    svc_b.claim_handoff(hid, fx.user("rep-b")),
                    return_exceptions=True,
                )
            finally:
                await conn_a.close()
                await conn_b.close()
            successes = [r for r in results if isinstance(r, dict)]
            failures = [r for r in results if isinstance(r, Exception)]
            assert len(successes) == 1, results
            assert len(failures) == 1 and isinstance(failures[0], DealWorkflowConflict)
            winner_handoff = successes[0]["handoff"]
            assert winner_handoff["status"] == "accepted"
            assert winner_handoff["claimed_by_operator_id"] in (rep_a, rep_b)
            rows = await _rows(
                conn,
                "SELECT * FROM deal_responsibilities WHERE deal_id=$1 AND department='dispositions'",
                deal_id,
            )
            assert len(rows) == 1
            assert rows[0]["operator_id"] == winner_handoff["claimed_by_operator_id"]
            assert rows[0]["assignment_source"] == "queue_claim"
            assert rows[0]["accepted_at"] is not None
            hist = await _rows(
                conn,
                "SELECT action, assignment_source FROM deal_responsibility_history WHERE deal_id=$1",
                deal_id,
            )
            assert len(hist) == 1 and hist[0]["assignment_source"] == "queue_claim"

            # Stale directed handoff rejection: responsibility changes after creation.
            current_winner = rows[0]["operator_id"]
            current_name = "rep-a" if current_winner == rep_a else "rep-b"
            other_id = rep_b if current_winner == rep_a else rep_a
            other_name = "rep-b" if current_winner == rep_a else "rep-a"
            created2 = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(
                    department="dispositions", to_operator_id=other_id
                ),
                fx.user(current_name),
            )
            target = created2["handoff"]["to_operator_id"]
            await conn.execute(
                "UPDATE deal_responsibilities SET operator_id = $1 "
                "WHERE deal_id = $2 AND department = 'dispositions'",
                mgr, deal_id,
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.accept_handoff(
                    created2["handoff"]["id"],
                    fx.user(other_name),
                )
            # Accepting a queue offer through the directed accept path is rejected.
            with pytest.raises(DealWorkflowConflict):
                await svc.accept_handoff(hid, fx.user("mgr"))
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_management_assignment_inactive_resolution_scope_and_eligibility():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            other_org = fx.operator_ids["other"]
            for op in (rep_a, rep_b, mgr):
                await _set_caps(conn, op, can_manage_dispositions=1,
                                can_coordinate_transactions=1)
            outsider = await _add_operator(conn, fx, "outsider")
            await _set_caps(conn, outsider, can_manage_dispositions=1)
            training_user = await _add_operator(conn, fx, "training", manager_id=mgr)
            await _set_caps(
                conn, training_user, can_manage_dispositions=1,
                training_required=1,
            )
            inactive_user = await _add_operator(conn, fx, "inactive", manager_id=mgr)
            await _set_caps(conn, inactive_user, can_manage_dispositions=1, is_active=0)
            deal_id, lead_id = await _make_deal(
                conn, fx, "m1", lead_owner=rep_a, opportunity_owner=rep_a
            )
            svc = DealWorkflowService(conn)

            # Only admin/manager may direct-assign; employee denied.
            with pytest.raises(DealWorkflowForbidden):
                await svc.assign_responsibility(
                    deal_id, "dispositions",
                    ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="x"),
                    fx.user("rep-a"),
                )
            # Manager cannot assign outside their team scope.
            with pytest.raises(DealWorkflowForbidden):
                await svc.assign_responsibility(
                    deal_id, "dispositions",
                    ManagerResponsibilityAssignRequest(operator_id=outsider, reason="x"),
                    fx.user("mgr"),
                )
            # Cross-org, inactive, training-restricted recipients are rejected.
            for bad in (other_org, inactive_user, training_user):
                with pytest.raises((DealWorkflowValidation, DealWorkflowForbidden)):
                    await svc.assign_responsibility(
                        deal_id, "dispositions",
                        ManagerResponsibilityAssignRequest(operator_id=bad, reason="x"),
                        fx.user("mgr"),
                    )
            # Manager assignment recorded as management, not employee acceptance.
            res = await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="Coverage"),
                fx.user("mgr"),
            )
            assert res["responsibility"]["operator_id"] == rep_a
            assert res["responsibility"]["assignment_source"] == "manager_assignment"
            assert res["responsibility"]["accepted_at"] is None
            assert res["handoff"]["management_assignment"] is True
            assert res["handoff"]["request_note"] == "Coverage"

            # Pending offer is cancelled by direct management assignment.
            pending = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="Reassign"),
                fx.user("mgr"),
            )
            cancelled = (await _rows(
                conn, "SELECT * FROM deal_handoffs WHERE id=$1", pending["handoff"]["id"]
            ))[0]
            assert cancelled["status"] == "cancelled"

            # Inactive owner resolution surfaced and resolvable by manager.
            await conn.execute(
                "UPDATE operators SET is_active = 0 WHERE id = $1", rep_b
            )
            inactive = await svc.list_inactive_responsibilities(fx.user("mgr"))
            assert any(i["deal_id"] == deal_id for i in inactive["items"])
            resolved = await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="Inactive owner"),
                fx.user("mgr"),
            )
            assert resolved["responsibility"]["operator_id"] == rep_a
            hist = (await _rows(
                conn,
                "SELECT * FROM deal_responsibility_history "
                "WHERE deal_id=$1 AND action='reassigned' ORDER BY created_at DESC, id DESC",
                deal_id,
            ))[0]
            meta = json.loads(hist["metadata_json"] or "{}")
            assert meta.get("previous_operator_inactive") is True

            # Training-restricted operator cannot act on workflow even if flagged.
            await conn.execute(
                "UPDATE operators SET training_required = 1 WHERE id = $1", rep_a
            )
            with pytest.raises(DealWorkflowForbidden):
                await svc.get_workflow(deal_id, fx.user("rep-a"))
            with pytest.raises(DealWorkflowForbidden):
                await svc.list_inactive_responsibilities(fx.user("rep-a"))

            # Cross-org operator cannot read or mutate the deal.
            await _set_caps(conn, other_org, can_manage_dispositions=1)
            with pytest.raises(DealWorkflowNotFound):
                await svc.get_workflow(deal_id, fx.user("other"))
            with pytest.raises(DealWorkflowNotFound):
                await svc.assign_responsibility(
                    deal_id, "dispositions",
                    ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="x"),
                    fx.user("other"),
                )
            # Acquisition ownership remains untouched throughout.
            lead = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id))
            assert lead["opportunity_owner_operator_id"] == rep_a
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_multi_responsibility_collaborators_and_capability_denials(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            rep_c = fx.operator_ids["inbound"]
            mgr = fx.operator_ids["mgr"]
            for op in (rep_a, rep_b, rep_c, mgr):
                await _set_caps(conn, op, can_manage_dispositions=1,
                                can_coordinate_transactions=1)
            deal_id, lead_id = await _make_deal(
                conn, fx, "mr1", lead_owner=rep_a, opportunity_owner=rep_a,
                closing_coordinator=rep_c,
            )
            svc = DealWorkflowService(conn)

            # Same operator holds dispositions and TC responsibilities while
            # remaining acquisition opportunity owner.
            await svc.assign_responsibility(
                deal_id, "dispositions",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="Dispo"),
                fx.user("mgr"),
            )
            await svc.assign_responsibility(
                deal_id, "transaction_coordination",
                ManagerResponsibilityAssignRequest(operator_id=rep_a, reason="TC"),
                fx.user("mgr"),
            )
            resps = await _rows(
                conn,
                "SELECT department, operator_id, assignment_source "
                "FROM deal_responsibilities WHERE deal_id=$1 ORDER BY department",
                deal_id,
            )
            assert len(resps) == 2
            assert all(r["operator_id"] == rep_a for r in resps)
            lead = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id))
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_a
            deal = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal["closing_coordinator_operator_id"] == rep_c

            # Reassign TC only; dispositions stays with rep_a.
            await svc.assign_responsibility(
                deal_id, "transaction_coordination",
                ManagerResponsibilityAssignRequest(operator_id=rep_b, reason="TC swap"),
                fx.user("mgr"),
            )
            resps = {
                r["department"]: r["operator_id"] for r in await _rows(
                    conn,
                    "SELECT department, operator_id FROM deal_responsibilities WHERE deal_id=$1",
                    deal_id,
                )
            }
            assert resps == {
                "dispositions": rep_a,
                "transaction_coordination": rep_b,
            }

            # Collaborator primitive: owner adds/removes; duplicate idempotent.
            added = await svc.add_collaborator(
                deal_id, CollaboratorAddRequest(operator_id=rep_b), fx.user("rep-a")
            )
            assert added["collaborator"]["operator_id"] == rep_b
            dup = await svc.add_collaborator(
                deal_id, CollaboratorAddRequest(operator_id=rep_b), fx.user("rep-a")
            )
            assert dup["idempotent_replay"] is True
            # Unauthorized non-owner without capability denied.
            await _set_caps(conn, rep_b, can_manage_dispositions=0)
            with pytest.raises(DealWorkflowForbidden):
                await svc.add_collaborator(
                    deal_id, CollaboratorAddRequest(operator_id=rep_c), fx.user("rep-b")
                )
            removed = await svc.remove_collaborator(
                deal_id, rep_b, "Done helping", fx.user("rep-a")
            )
            assert removed["collaborator"]["removed_at"] is not None
            active = await _rows(
                conn,
                "SELECT * FROM deal_collaborators WHERE deal_id=$1 AND removed_at IS NULL",
                deal_id,
            )
            assert active == []
            # Primary owner cannot also be added as collaborator.
            await _set_caps(conn, rep_a, can_manage_dispositions=1)
            with pytest.raises(DealWorkflowValidation):
                await svc.add_collaborator(
                    deal_id, CollaboratorAddRequest(operator_id=rep_a), fx.user("rep-a")
                )

            # Missing department capability denies operational accept/claim.
            await _set_caps(conn, rep_b, can_manage_dispositions=1)
            created = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            await _set_caps(conn, rep_b, can_manage_dispositions=0)
            with pytest.raises(DealWorkflowForbidden):
                await svc.accept_handoff(created["handoff"]["id"], fx.user("rep-b"))
            # Employee with capability unrelated to the deal cannot create/operate.
            unrelated = fx.operator_ids["agentonly"]
            await _set_caps(conn, unrelated, can_manage_dispositions=1)
            with pytest.raises(DealWorkflowForbidden):
                await svc.create_handoff(
                    deal_id,
                    DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                    fx.user("agentonly"),
                )
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_migration_schema_constraints_and_feature_flag_compatibility():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            # Migration 117 schema and constraints exist and are idempotent.
            spec = importlib.util.spec_from_file_location(
                "mig117", ROOT / "db" / "migrations" / "117_phase5d_deal_coordination.py"
            )
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            assert mod.MIGRATION_VERSION == 117
            assert max(
                int(r["version"])
                for r in await conn.fetch("SELECT version FROM _migrations")
            ) >= 117
            for sql in mod.get_migration_sql():
                await conn.execute(sql)
            # Explicit capability defaults are denied.
            flags = dict(await conn.fetchrow(
                "SELECT can_manage_dispositions, can_coordinate_transactions "
                "FROM operators WHERE id = $1",
                fx.operator_ids["rep-a"],
            ))
            assert flags == {"can_manage_dispositions": 0, "can_coordinate_transactions": 0}

            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            await _set_caps(conn, rep_a, can_manage_dispositions=1, can_coordinate_transactions=1)
            await _set_caps(conn, rep_b, can_manage_dispositions=1, can_coordinate_transactions=1)
            deal_id, _ = await _make_deal(
                conn, fx, "mig", lead_owner=rep_a, opportunity_owner=rep_a
            )
            # At most one responsibility row per department per deal.
            await conn.execute(
                """
                INSERT INTO deal_responsibilities (
                    id, organization_id, deal_id, lead_id, department, operator_id,
                    assignment_source, assigned_by_operator_id, assigned_at,
                    created_at, updated_at
                ) VALUES ('r1',$1,$2,$3,'dispositions',$4,'manager_assignment',$4,$5,$5,$5)
                """,
                fx.org_id, deal_id, f"lead-mig-{fx.tag}", rep_a, _iso(),
            )
            with pytest.raises(Exception):
                await conn.execute(
                    """
                    INSERT INTO deal_responsibilities (
                        id, organization_id, deal_id, lead_id, department, operator_id,
                        assignment_source, assigned_by_operator_id, assigned_at,
                        created_at, updated_at
                    ) VALUES ('r2',$1,$2,$3,'dispositions',$4,'manager_assignment',$4,$5,$5,$5)
                    """,
                    fx.org_id, deal_id, f"lead-mig-{fx.tag}", rep_b, _iso(),
                )
            # At most one pending handoff per department per deal.
            svc = DealWorkflowService(conn)
            created = await svc.create_handoff(
                deal_id,
                DealHandoffCreateRequest(department="dispositions", to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            import asyncpg as _asyncpg
            with pytest.raises(_asyncpg.UniqueViolationError):
                await conn.execute(
                    """
                    INSERT INTO deal_handoffs (
                        id, organization_id, deal_id, lead_id, department, status,
                        queue_offer, created_at, updated_at
                    ) VALUES ('dup',$1,$2,$3,'dispositions','pending',0,$4,$4)
                    """,
                    fx.org_id, deal_id, f"lead-mig-{fx.tag}", _iso(),
                )
            await conn.execute(
                "UPDATE deal_handoffs SET status='withdrawn' WHERE id=$1",
                created["handoff"]["id"],
            )

            # Feature flag disabled: new API surface returns 404, legacy deal
            # endpoint keeps working with Phase 5C-era permissions.
            import httpx
            from fastapi import FastAPI
            from core.deps import get_current_user

            holder = {"user": fx.user("rep-a")}
            app = FastAPI()
            app.state.db = conn
            app.include_router(deal_workflow_router)
            app.dependency_overrides[get_current_user] = lambda: holder["user"]
            previous = os.environ.get("PHASE5D_ENABLED")
            try:
                os.environ["PHASE5D_ENABLED"] = "false"
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    r = await client.get(f"/api/deal-workflow/deals/{deal_id}/workflow")
                    assert r.status_code == 404
                    assert r.json()["detail"]["type"].endswith("/not-found")
                legacy = await DealService(conn).get_deal_by_lead(
                    fx.org_id, f"lead-mig-{fx.tag}", current_user=fx.user("rep-a")
                )
                assert legacy["deal"]["lead_id"] == f"lead-mig-{fx.tag}"

                # Feature flag enabled: API surface works with RFC 7807 errors.
                os.environ["PHASE5D_ENABLED"] = "true"
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    r = await client.get(f"/api/deal-workflow/deals/{deal_id}/workflow")
                    assert r.status_code == 200
                    body = r.json()
                    assert body["deal_id"] == deal_id
                    assert body["acquisition_owner_operator_id"] == rep_a
                    r = await client.post(
                        f"/api/deal-workflow/deals/{deal_id}/handoffs",
                        json={"department": "transaction_coordination", "to_operator_id": rep_b},
                        headers={"Idempotency-Key": "api-1"},
                    )
                    assert r.status_code == 201
                    hid = r.json()["handoff"]["id"]
                    r = await client.get("/api/deal-workflow/handoffs/does-not-exist")
                    assert r.status_code == 404
                    assert r.json()["detail"]["type"].endswith("/not-found")
                    r = await client.post(f"/api/deal-workflow/handoffs/{hid}/claim")
                    assert r.status_code == 409
                    assert r.json()["detail"]["type"].endswith("/deal-workflow-conflict")
                    r = await client.get(
                        "/api/deal-workflow/handoffs?box=queue&department=dispositions"
                    )
                    assert r.status_code == 200
                    assert r.json()["items"] == []
            finally:
                if previous is None:
                    os.environ.pop("PHASE5D_ENABLED", None)
                else:
                    os.environ["PHASE5D_ENABLED"] = previous
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
