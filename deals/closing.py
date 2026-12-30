"""
backend/deals/closing.py

Authoritative Phase 5D closing prerequisites shared by closing readiness and
actual closing execution.

Canonical blockers:
- Deal fell through (terminated acquisition contract).
- Missing verified acquisition contract evidence (recorded evidence; Documenso
  bound document must still be completed for the exact organization/lead).
- Closing responsibility not accounted for by current eligible Transaction
  Coordination responsibility (active, same org, training eligible, live
  can_coordinate_transactions capability; accepted or authorized assignment) or
  an audited authorized management exception.
- Assignment transaction structure only: failed assignment state, missing
  current verified assignment execution evidence/executed agreement, missing or
  mismatched authoritative selected buyer.

Non-assignment structures never receive fictional assignment blockers.
"""

from __future__ import annotations

from typing import Any

from core.training import is_training_restricted
from deal_workflow.readiness import contract_evidence, valid_iso_timestamp


async def closing_responsibility_state(conn, deal: dict) -> dict[str, Any]:
    """Authoritative Phase 5D closing responsibility accounting.

    Accounted for when:
    - an audited authorized closing-responsibility exception is recorded; or
    - the current Transaction Coordination responsibility belongs to an active,
      organization-matched, training-eligible operator who still possesses
      live can_coordinate_transactions capability (or admin role), and the
      responsibility was explicitly accepted (handoff/queue) or authorized by
      management assignment.

    Legacy closing-coordinator values preserved by migration 117 are history,
    not employee acceptance, and still require an audited exception/assignment.
    """
    exception = {
        "recorded": bool(
            deal.get("closing_responsibility_exception_at")
            and str(deal.get("closing_responsibility_exception_reason") or "").strip()
        ),
        "reason": deal.get("closing_responsibility_exception_reason"),
        "by_operator_id": deal.get("closing_responsibility_exception_by_operator_id"),
        "at": deal.get("closing_responsibility_exception_at"),
    }
    row = await conn.fetchrow(
        """
        SELECT r.operator_id, r.assignment_source, r.accepted_at, r.assigned_at,
               op.is_active AS operator_active, op.deleted_at AS operator_deleted_at,
               op.organization_id AS operator_organization_id,
               op.role AS operator_role,
               op.can_coordinate_transactions AS operator_can_coordinate,
               op.training_required, op.training_qualified_at,
               op.training_requalification_required,
               COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS operator_name
        FROM deal_responsibilities r
        LEFT JOIN operators op ON op.id = r.operator_id
        WHERE r.deal_id = $1 AND r.department = 'transaction_coordination'
        """,
        deal["id"],
    )
    responsibility = dict(row) if row else None
    operator_capability_ok = bool(
        responsibility
        and responsibility.get("operator_id")
        and (
            responsibility.get("operator_role") == "admin"
            or bool(responsibility.get("operator_can_coordinate"))
        )
    )
    operator_eligible = False
    if responsibility and responsibility.get("operator_id"):
        operator_eligible = bool(
            responsibility.get("operator_active")
            and responsibility.get("operator_deleted_at") is None
            and responsibility.get("operator_organization_id") == deal.get("organization_id")
            and not is_training_restricted(
                responsibility.get("operator_role"),
                bool(responsibility.get("training_required", 0)),
                responsibility.get("training_qualified_at"),
                bool(responsibility.get("training_requalification_required", 0)),
            )
            and operator_capability_ok
        )
    source = responsibility.get("assignment_source") if responsibility else None
    accepted = bool(responsibility and responsibility.get("accepted_at"))
    authorized_assignment = source in ("manager_assignment",)
    responsibility_accounted = bool(
        responsibility
        and responsibility.get("operator_id")
        and operator_eligible
        and (accepted or authorized_assignment)
    )
    accounted = bool(exception["recorded"] or responsibility_accounted)
    if exception["recorded"]:
        basis = "audited_exception"
    elif responsibility_accounted:
        basis = "accepted_handoff" if accepted else "authorized_assignment"
    else:
        basis = None
    return {
        "accounted": accounted,
        "basis": basis,
        "exception": exception,
        "responsibility": {
            "present": responsibility is not None,
            "operator_id": responsibility.get("operator_id") if responsibility else None,
            "operator_name": responsibility.get("operator_name") if responsibility else None,
            "operator_active": bool(responsibility and responsibility.get("operator_active")),
            "operator_coordination_capable": operator_capability_ok,
            "operator_eligible": operator_eligible,
            "assignment_source": source,
            "accepted_at": responsibility.get("accepted_at") if responsibility else None,
            "accepted": accepted,
            "authorized_assignment": authorized_assignment,
            "legacy_closing_coordinator": source == "legacy_closing_coordinator",
        },
    }


async def closing_prerequisites(conn, deal: dict) -> dict[str, Any]:
    """Canonical closing blockers shared by readiness projection and closure."""
    blockers: list[dict[str, Any]] = []
    stage = deal.get("stage")
    already_closed = stage == "closed"
    closing_state = await closing_responsibility_state(conn, deal)
    evidence = contract_evidence(deal)
    evidence_valid = bool(evidence.get("recorded"))
    if evidence_valid and evidence.get("evidence_type") == "documenso" and evidence.get("document_id"):
        doc = await conn.fetchrow(
            """
            SELECT id, organization_id, lead_id, status
            FROM documents
            WHERE id = $1 AND deleted_at IS NULL
            """,
            evidence["document_id"],
        )
        if (
            not doc
            or doc.get("organization_id") != deal.get("organization_id")
            or doc.get("lead_id") != deal.get("lead_id")
            or doc.get("status") != "completed"
        ):
            evidence_valid = False

    if stage == "fell_through":
        blockers.append({
            "code": "deal_fell_through",
            "message": "The underlying acquisition contract fell through; the deal cannot be closed without authorized reopening.",
        })
    elif not already_closed:
        if not evidence_valid:
            blockers.append({
                "code": "missing_contract_evidence",
                "message": "Verified executed acquisition contract evidence is required before closing completion.",
            })
        if not closing_state["accounted"]:
            blockers.append({
                "code": "missing_closing_responsibility",
                "message": "Closing responsibility must be accepted/authorized for Transaction Coordination or an audited authorized exception recorded.",
                "responsibility": closing_state["responsibility"],
            })
        if deal.get("transaction_type") == "assignment":
            if deal.get("assignment_failed_at"):
                blockers.append({
                    "code": "assignment_failed",
                    "message": "The current assignment is marked failed; authorized renewed marketing/replacement execution is required before closing.",
                })
            evidence_recorded = bool(
                deal.get("assignment_execution_evidence_recorded_at")
                and deal.get("assignment_execution_evidence_agreement_id")
                and valid_iso_timestamp(deal.get("assignment_execution_evidence_recorded_at"))
            )
            agreement_row = None
            if evidence_recorded:
                agreement_row = await conn.fetchrow(
                    """
                    SELECT id, status, buyer_id, execution_applied
                    FROM deal_assignment_agreements
                    WHERE id = $1 AND deal_id = $2 AND organization_id = $3
                    """,
                    deal.get("assignment_execution_evidence_agreement_id"),
                    deal.get("id"),
                    deal.get("organization_id"),
                )
                if (
                    not agreement_row
                    or agreement_row.get("status") != "executed"
                    or not agreement_row.get("execution_applied")
                ):
                    evidence_recorded = False
            if not evidence_recorded:
                blockers.append({
                    "code": "missing_assignment_execution_evidence",
                    "message": "Verified assignment execution evidence recorded through the canonical assignment workflow is required before closing an assignment transaction.",
                })
            selected_buyer_id = deal.get("assignment_buyer_id")
            if not selected_buyer_id:
                blockers.append({
                    "code": "missing_selected_buyer",
                    "message": "The authoritative selected buyer is required for assignment closing.",
                })
            elif agreement_row and agreement_row.get("buyer_id") != selected_buyer_id:
                blockers.append({
                    "code": "assignment_evidence_buyer_mismatch",
                    "message": "The authoritative selected buyer does not match the executed assignment evidence.",
                })
            evidence_buyer_id = deal.get("assignment_execution_evidence_buyer_id")
            if selected_buyer_id and evidence_buyer_id and evidence_buyer_id != selected_buyer_id:
                if not any(b["code"] == "assignment_evidence_buyer_mismatch" for b in blockers):
                    blockers.append({
                        "code": "assignment_evidence_buyer_mismatch",
                        "message": "The authoritative selected buyer does not match the recorded assignment execution evidence.",
                    })
    return {
        "blockers": blockers,
        "already_closed": already_closed,
        "closing_responsibility": closing_state,
        "contract_evidence": evidence,
        "contract_evidence_valid": evidence_valid,
        "ready_to_close": bool(not blockers and not already_closed and stage != "fell_through"),
    }
