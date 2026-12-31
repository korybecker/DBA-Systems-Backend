"""
backend/deal_workflow/service.py

Phase 5D.1 departmental responsibility and handoff backend.

Independent Dispositions and Transaction Coordination responsibilities live on
the existing canonical deal. Each department has at most one primary
accountable representative per deal (enforced by UNIQUE(deal_id, department)).
Acquisition opportunity responsibility, agent/seller relationship ownership,
and buyer relationship ownership are never modified here.

Lifecycle:
- Directed handoff offers and shared departmental queue offers.
- Atomic queue claiming (deal row lock + conditional status update).
- Accept / decline / withdraw / return / reassign.
- Authorized scoped management assignment and inactive-owner resolution,
  recorded as management assignment (never as employee acceptance).
- Append-only audited responsibility history and handoff events.
- Idempotent handoff creation.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from core.db import transaction
from core.deps import get_scoped_operator_ids
from core.feature_flags import phase5d_enabled, phase5e_enabled
from core.training import is_training_restricted
from deal_workflow.constants import (
    RESPONSIBILITY_DEPARTMENTS,
)
from deal_workflow.schemas import (
    CollaboratorAddRequest,
    ContractEvidenceRequest,
    DealHandoffCreateRequest,
    ManagerResponsibilityAssignRequest,
    ReadinessUpdateRequest,
    ReleaseRequest,
)
from deal_workflow.readiness import (
    build_checklist,
    contract_evidence,
    contract_executed,
    effective_acquisition_price_cents,
    release_blockers,
    valid_iso_timestamp,
)
from deals.ownership import acquisition_owner_sql
from deals.permissions import (
    DealPermission,
    deal_involvement,
    permissions_for_scope,
    resolve_deal_scope,
)
from deals.service import _deal_context, _insert_deal_event

DEPARTMENT_CAPABILITY = {
    "dispositions": "can_manage_dispositions",
    "transaction_coordination": "can_coordinate_transactions",
}

HANDOFF_STATUSES = (
    "pending", "accepted", "declined", "withdrawn", "returned", "reassigned", "cancelled",
)

_NAME_SQL = (
    "COALESCE(NULLIF(TRIM(COALESCE({a}.first_name, '') || ' ' || "
    "COALESCE({a}.last_name, '')), ''), {a}.username)"
)

HANDOFF_SELECT = f"""
    SELECT h.*,
           l.address AS lead_address,
           l.owner_name AS lead_owner_name,
           l.city AS lead_city,
           l.state AS lead_state,
           l.opportunity_owner_operator_id,
           l.assigned_representative_id,
           {_NAME_SQL.format(a='fop')} AS from_operator_name,
           {_NAME_SQL.format(a='top')} AS to_operator_name,
           {_NAME_SQL.format(a='iop')} AS initiated_by_operator_name,
           {_NAME_SQL.format(a='cop')} AS claimed_by_operator_name,
           {_NAME_SQL.format(a='eop')} AS expected_operator_name
      FROM deal_handoffs h
      JOIN deals d ON d.id = h.deal_id
      JOIN leads l ON l.id = h.lead_id
      LEFT JOIN operators fop ON fop.id = h.from_operator_id
      LEFT JOIN operators top ON top.id = h.to_operator_id
      LEFT JOIN operators iop ON iop.id = h.initiated_by_operator_id
      LEFT JOIN operators cop ON cop.id = h.claimed_by_operator_id
      LEFT JOIN operators eop ON eop.id = h.expected_operator_id
"""


class DealWorkflowError(Exception):
    status_code = 400
    slug = "deal-workflow-error"
    title = "Deal Workflow Error"

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class DealWorkflowForbidden(DealWorkflowError):
    status_code = 403
    slug = "forbidden"
    title = "Forbidden"


class DealWorkflowNotFound(DealWorkflowError):
    status_code = 404
    slug = "not-found"
    title = "Not Found"


class DealWorkflowConflict(DealWorkflowError):
    status_code = 409
    slug = "deal-workflow-conflict"
    title = "Deal Workflow Conflict"


class DealWorkflowValidation(DealWorkflowError):
    status_code = 422
    slug = "validation-error"
    title = "Validation Error"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _status_rowcount(result: Any) -> int:
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0


def _request_hash(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _operator_ref(operator_id: Optional[str], name: Optional[str]) -> Optional[dict]:
    if not operator_id and not name:
        return None
    return {"operator_id": operator_id, "name": name or "Unknown"}


def _display_name(op: dict) -> str:
    full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
    return full or op.get("username") or "Unknown"


async def _emit_deal_handoff_notification(
    executor,
    *,
    handoff: dict,
    event_type: str,
    to_status: Optional[str],
    actor_operator_id: Optional[str],
    from_operator_id: Optional[str],
    to_operator_id: Optional[str],
    reason: Optional[str],
    metadata: Optional[dict],
    now: str,
) -> None:
    """Best-effort Phase 5D deal handoff notification projection."""
    try:
        from notifications.service import NotificationService

        notification_event = None
        title = None
        body = None
        recipients: list[str] = []
        exclude = [actor_operator_id] if actor_operator_id else []
        if event_type == "created" and metadata and metadata.get("reassigned_from_handoff_id"):
            notification_event = "deal_handoff.reassigned"
            title = "Departmental responsibility reassigned to you"
            body = f"A departmental responsibility handoff on this deal was reassigned to you{f': {reason}' if reason else ''}."
            recipients = [to_operator_id] if to_operator_id else []
        elif event_type == "created" and handoff.get("queue_offer"):
            notification_event = "deal_handoff.queue_offer"
            title = "Departmental handoff available in shared queue"
            body = f"A {handoff.get('department')} responsibility handoff is available to claim."
            cap_expr = (
                "op.can_manage_dispositions = 1"
                if handoff.get("department") == "dispositions"
                else "op.can_coordinate_transactions = 1"
                if handoff.get("department") == "transaction_coordination"
                else "1 = 0"
            )
            rows = await executor.fetch(
                f"""
                SELECT op.id FROM operators op
                WHERE op.organization_id = $1 AND op.deleted_at IS NULL
                  AND op.is_active = 1
                  AND (op.role = 'admin' OR op.training_required = 0
                       OR (op.training_qualified_at IS NOT NULL
                           AND COALESCE(op.training_requalification_required, 0) = 0))
                  AND (op.role = 'admin' OR {cap_expr})
                """,
                handoff.get("organization_id"),
            )
            recipients = [r["id"] for r in rows]
        elif event_type == "created":
            notification_event = "deal_handoff.offered"
            title = "Incoming departmental responsibility handoff"
            body = f"A {handoff.get('department')} responsibility handoff on this deal is awaiting your acceptance."
            recipients = [to_operator_id] if to_operator_id else []
        elif event_type in ("accepted", "manager_assigned"):
            notification_event = "deal_handoff.reassigned" if event_type == "manager_assigned" else "deal_handoff.accepted"
            title = (
                "Departmental responsibility assigned to you"
                if event_type == "manager_assigned"
                else "Departmental handoff accepted"
            )
            body = (
                f"Departmental responsibility on this deal was assigned to you{f': {reason}' if reason else ''}."
                if event_type == "manager_assigned"
                else "The receiving representative accepted the departmental responsibility handoff."
            )
            recipients = (
                [to_operator_id]
                if event_type == "manager_assigned"
                else [x for x in [from_operator_id, handoff.get("initiated_by_operator_id")] if x]
            )
        elif event_type == "declined":
            notification_event = "deal_handoff.declined"
            title = "Departmental handoff declined"
            body = f"A departmental responsibility handoff was declined{f': {reason}' if reason else ''}."
            recipients = [x for x in [from_operator_id, handoff.get("initiated_by_operator_id")] if x]
        elif event_type == "withdrawn":
            notification_event = "deal_handoff.withdrawn"
            title = "Departmental handoff withdrawn"
            body = f"A pending departmental responsibility handoff was withdrawn{f': {reason}' if reason else ''}."
            recipients = [x for x in [to_operator_id] if x]
        elif event_type == "returned":
            notification_event = "deal_handoff.returned"
            title = "Departmental handoff returned to shared queue"
            body = f"An accepted departmental responsibility was returned to the shared queue{f': {reason}' if reason else ''}."
            recipients = [x for x in [from_operator_id, handoff.get("initiated_by_operator_id")] if x]
        if not notification_event:
            return
        recipients = [r for r in recipients if r and r not in exclude]
        if not recipients:
            return
        await NotificationService(executor).emit(
            event_type=notification_event,
            organization_id=handoff.get("organization_id"),
            title=title or "Departmental handoff update",
            body=body or "Departmental handoff status changed.",
            entity_type="deal_handoff",
            entity_id=handoff.get("id"),
            link=f"/leads/{handoff.get('lead_id')}?dealHandoff={handoff.get('id')}",
            recipient_operator_ids=recipients,
            exclude_operator_ids=exclude,
            dedupe_suffix=f"handoff:{handoff.get('id')}:{event_type}:{to_status or ''}",
        )
    except Exception:
        logger.exception(
            "Phase 5D deal handoff notification failed for %s (%s)",
            handoff.get("id"), event_type,
        )


class DealWorkflowService:
    def __init__(self, db: Any):
        self.db = db

    # ── Operator / eligibility helpers ────────────────────────────────────
    async def _fetch_operator(self, executor, operator_id: Optional[str]) -> Optional[dict]:
        if not operator_id:
            return None
        row = await executor.fetchrow(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, prospect_dialer_access,
                   agent_dialer_access, buyer_dialer_access,
                   training_required, training_qualified_at,
                   training_requalification_required,
                   can_manage_dispositions, can_prepare_buyer_marketing,
                   can_approve_buyer_marketing, can_dispatch_assignment_agreements,
                   can_execute_assignment, can_coordinate_transactions,
                   can_close_transactions, can_view_deal_financials,
                   can_manage_deal_financials, can_manage_deal_corrections,
                   primary_department
            FROM operators WHERE id = $1
            """,
            operator_id,
        )
        return dict(row) if row else None

    @staticmethod
    def _is_active_operator(op: Optional[dict], organization_id: Optional[str]) -> bool:
        if not op or op.get("deleted_at") is not None:
            return False
        if not int(op.get("is_active") or 0):
            return False
        if organization_id and op.get("organization_id") != organization_id:
            return False
        if is_training_restricted(
            op.get("role"),
            bool(op.get("training_required", 0)),
            op.get("training_qualified_at"),
            bool(op.get("training_requalification_required", 0)),
        ):
            return False
        return True

    @staticmethod
    def _has_department_capability(op: dict, department: str) -> bool:
        if op.get("role") == "admin":
            return True
        key = DEPARTMENT_CAPABILITY.get(department)
        return bool(key and op.get(key))

    @classmethod
    def _is_eligible_for_department(cls, op: Optional[dict], organization_id: str, department: str) -> bool:
        if department not in RESPONSIBILITY_DEPARTMENTS:
            return False
        if not cls._is_active_operator(op, organization_id):
            return False
        return cls._has_department_capability(op, department)

    def _scope_user(self, actor: dict, current_user: dict) -> dict:
        """Build a live authorization dict from the authoritative operator row."""
        return {
            "sub": current_user.get("sub") or actor.get("username"),
            "username": actor.get("username"),
            "operator_id": actor.get("id"),
            "role": actor.get("role"),
            "organization_id": actor.get("organization_id"),
            "prospect_dialer_access": bool(actor.get("prospect_dialer_access")),
            "agent_dialer_access": bool(actor.get("agent_dialer_access")),
            "buyer_dialer_access": bool(actor.get("buyer_dialer_access")),
            "can_manage_dispositions": bool(actor.get("can_manage_dispositions")),
            "can_prepare_buyer_marketing": bool(actor.get("can_prepare_buyer_marketing")),
            "can_approve_buyer_marketing": bool(actor.get("can_approve_buyer_marketing")),
            "can_dispatch_assignment_agreements": bool(actor.get("can_dispatch_assignment_agreements")),
            "can_execute_assignment": bool(actor.get("can_execute_assignment")),
            "can_coordinate_transactions": bool(actor.get("can_coordinate_transactions")),
            "can_close_transactions": bool(actor.get("can_close_transactions")),
            "can_view_deal_financials": bool(actor.get("can_view_deal_financials")),
            "can_manage_deal_financials": bool(actor.get("can_manage_deal_financials")),
            "can_manage_deal_corrections": bool(actor.get("can_manage_deal_corrections")),
        }

    async def _require_actor(self, executor, current_user: dict, *, allow_training_admin: bool = True) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        if not org or not actor_id:
            raise DealWorkflowForbidden("Authentication context is missing an organization/operator.")
        actor = await self._fetch_operator(executor, actor_id)
        if not self._is_active_operator(actor, org):
            raise DealWorkflowForbidden("Your account is not an active eligible operator in this organization.")
        return actor

    async def _team_scope_ids(self, actor: dict, current_user: dict, executor) -> Optional[list[str]]:
        if actor.get("role") == "admin":
            return None
        scoped = await get_scoped_operator_ids(self._scope_user(actor, current_user), executor) or []
        if actor.get("id") and actor.get("id") not in scoped:
            scoped = [actor.get("id")] + list(scoped)
        return scoped

    async def _is_manager_in_deal_scope(
        self, executor, actor: dict, current_user: dict, context: dict, deal: dict
    ) -> bool:
        if actor.get("role") == "admin":
            return True
        if actor.get("role") != "manager":
            return False
        scoped = set(await self._team_scope_ids(actor, current_user, executor) or [])
        involved = deal_involvement(
            context,
            include_tasks=phase5e_enabled() and phase5d_enabled(),
        )
        if deal.get("closing_coordinator_operator_id"):
            involved.add(str(deal["closing_coordinator_operator_id"]))
        return bool(involved & scoped)

    # ── Deal / context / permission helpers ───────────────────────────────
    async def _fetch_deal(
        self, executor, organization_id: str, deal_id: str, *, for_update: bool = False
    ) -> dict:
        lock = " FOR UPDATE OF d" if for_update else ""
        row = await executor.fetchrow(
            f"""
            SELECT d.*, d.id AS deal_id,
                   l.address AS lead_address, l.owner_name AS lead_owner_name,
                   l.city AS lead_city, l.state AS lead_state,
                   l.kanban_stage AS lead_kanban_stage,
                   l.contract_signed_at AS contract_signed_at,
                   l.offer_price AS lead_offer_price_cents,
                   l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner_sql('l', 'a')} AS effective_acquisition_owner_id,
                   b.full_name AS assignment_buyer_name,
                   b.assigned_representative_id AS assignment_buyer_owner_id,
                   TRIM(COALESCE(oc.first_name, '') || ' ' || COALESCE(oc.last_name, '')) AS closing_coordinator_name
            FROM deals d
            JOIN leads l ON l.id = d.lead_id AND l.deleted_at IS NULL
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
            LEFT JOIN operators oc ON oc.id = d.closing_coordinator_operator_id
            WHERE d.id = $1 AND d.organization_id = $2
            """ + lock,
            deal_id,
            organization_id,
        )
        if not row:
            raise DealWorkflowNotFound("Deal not found")
        return dict(row)

    async def _load_permissions(
        self, executor, actor: dict, current_user: dict, deal: dict
    ) -> tuple[DealPermission, dict]:
        scope = await resolve_deal_scope(executor, self._scope_user(actor, current_user))
        context = await _deal_context(executor, deal["organization_id"], deal["lead_id"], deal)
        perms = permissions_for_scope(scope, context)
        return perms, context

    async def _require_deal_read(self, executor, actor, current_user, deal) -> tuple[DealPermission, dict]:
        perms, context = await self._load_permissions(executor, actor, current_user, deal)
        if not perms.can_read:
            raise DealWorkflowForbidden("You do not have access to this deal.")
        return perms, context

    async def _require_management_authority(
        self, executor, actor: dict, current_user: dict, deal: dict
    ) -> tuple[DealPermission, dict]:
        perms, context = await self._load_permissions(executor, actor, current_user, deal)
        if actor.get("role") == "admin":
            return perms, context
        if not perms.can_read:
            raise DealWorkflowForbidden("You do not have access to this deal.")
        if not await self._is_manager_in_deal_scope(executor, actor, current_user, context, deal):
            raise DealWorkflowForbidden(
                "Only an administrator or a manager with this deal in their authorized team scope may manage responsibilities."
            )
        return perms, context

    async def _current_responsibility(
        self, executor, deal_id: str, department: str, *, for_update: bool = False
    ) -> Optional[dict]:
        suffix = " FOR UPDATE" if for_update else ""
        row = await executor.fetchrow(
            f"""
            SELECT * FROM deal_responsibilities
            WHERE deal_id = $1 AND department = $2{suffix}
            """,
            deal_id,
            department,
        )
        return dict(row) if row else None

    # ── Audit helpers ─────────────────────────────────────────────────────
    async def _record_history(
        self,
        executor,
        *,
        deal: dict,
        department: str,
        action: str,
        previous_operator_id: Optional[str],
        new_operator_id: Optional[str],
        assignment_source: str,
        changed_by_operator_id: Optional[str],
        handoff_id: Optional[str],
        reason: Optional[str],
        metadata: Optional[dict],
        now: str,
    ) -> None:
        await executor.execute(
            """
            INSERT INTO deal_responsibility_history (
                id, organization_id, deal_id, lead_id, department, action,
                previous_operator_id, new_operator_id, assignment_source,
                changed_by_operator_id, handoff_id, reason, metadata_json, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            """,
            str(uuid.uuid4()),
            deal["organization_id"],
            deal["id"],
            deal["lead_id"],
            department,
            action,
            previous_operator_id,
            new_operator_id,
            assignment_source,
            changed_by_operator_id,
            handoff_id,
            reason,
            json.dumps(metadata) if metadata else None,
            now,
        )

    async def _record_event(
        self,
        executor,
        *,
        handoff: dict,
        event_type: str,
        from_status: Optional[str],
        to_status: Optional[str],
        actor_operator_id: Optional[str],
        from_operator_id: Optional[str],
        to_operator_id: Optional[str],
        reason: Optional[str],
        metadata: Optional[dict],
        now: str,
    ) -> None:
        await executor.execute(
            """
            INSERT INTO deal_handoff_events (
                id, organization_id, handoff_id, deal_id, lead_id, event_type,
                from_status, to_status, actor_operator_id, from_operator_id,
                to_operator_id, reason, metadata_json, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            """,
            str(uuid.uuid4()),
            handoff["organization_id"],
            handoff["id"],
            handoff["deal_id"],
            handoff["lead_id"],
            event_type,
            from_status,
            to_status,
            actor_operator_id,
            from_operator_id,
            to_operator_id,
            reason,
            json.dumps(metadata) if metadata else None,
            now,
        )
        await _emit_deal_handoff_notification(
            executor,
            handoff=handoff,
            event_type=event_type,
            to_status=to_status,
            actor_operator_id=actor_operator_id,
            from_operator_id=from_operator_id,
            to_operator_id=to_operator_id,
            reason=reason,
            metadata=metadata,
            now=now,
        )

    async def _set_responsibility(
        self,
        executor,
        *,
        deal: dict,
        department: str,
        new_operator_id: Optional[str],
        assignment_source: str,
        actor_id: str,
        accepted: bool,
        action: Optional[str],
        handoff_id: Optional[str],
        reason: Optional[str],
        metadata: Optional[dict],
        now: str,
    ) -> Optional[str]:
        """Write the one primary responsibility row and its audit history.

        Returns the previous responsible operator id. Caller must hold the deal
        row lock.
        """
        existing = await self._current_responsibility(executor, deal["id"], department, for_update=True)
        previous_id = existing.get("operator_id") if existing else None

        if new_operator_id is None:
            if existing:
                await executor.execute(
                    "DELETE FROM deal_responsibilities WHERE deal_id = $1 AND department = $2",
                    deal["id"],
                    department,
                )
            await self._record_history(
                executor,
                deal=deal,
                department=department,
                action=action or "unassigned",
                previous_operator_id=previous_id,
                new_operator_id=None,
                assignment_source=assignment_source,
                changed_by_operator_id=actor_id,
                handoff_id=handoff_id,
                reason=reason,
                metadata=metadata,
                now=now,
            )
            return previous_id

        accepted_at = now if accepted else None
        if existing:
            if previous_id == new_operator_id:
                raise DealWorkflowConflict(
                    "The selected operator is already the accountable representative for this department."
                )
            await executor.execute(
                """
                UPDATE deal_responsibilities
                   SET operator_id = $1,
                       assignment_source = $2,
                       assigned_by_operator_id = $3,
                       assigned_at = $4,
                       accepted_at = $5,
                       updated_at = $6
                 WHERE deal_id = $7 AND department = $8
                """,
                new_operator_id,
                assignment_source,
                actor_id,
                now,
                accepted_at,
                now,
                deal["id"],
                department,
            )
        else:
            await executor.execute(
                """
                INSERT INTO deal_responsibilities (
                    id, organization_id, deal_id, lead_id, department, operator_id,
                    assignment_source, assigned_by_operator_id, assigned_at,
                    accepted_at, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11)
                """,
                str(uuid.uuid4()),
                deal["organization_id"],
                deal["id"],
                deal["lead_id"],
                department,
                new_operator_id,
                assignment_source,
                actor_id,
                now,
                accepted_at,
                now,
            )
        resolved_action = action or ("reassigned" if previous_id else "assigned")
        await self._record_history(
            executor,
            deal=deal,
            department=department,
            action=resolved_action,
            previous_operator_id=previous_id,
            new_operator_id=new_operator_id,
            assignment_source=assignment_source,
            changed_by_operator_id=actor_id,
            handoff_id=handoff_id,
            reason=reason,
            metadata=metadata,
            now=now,
        )
        return previous_id

    async def _fetch_handoff(
        self, executor, organization_id: str, handoff_id: str, *, for_update: bool = False
    ) -> dict:
        suffix = " FOR UPDATE OF h" if for_update else ""
        row = await executor.fetchrow(
            f"{HANDOFF_SELECT} WHERE h.id = $1 AND h.organization_id = $2{suffix}",
            handoff_id,
            organization_id,
        )
        if not row:
            raise DealWorkflowNotFound("Handoff not found")
        return self._enrich_handoff(dict(row))

    @staticmethod
    def _enrich_handoff(row: dict) -> dict:
        item = dict(row)
        item["queue_offer"] = bool(item.get("queue_offer"))
        item["management_assignment"] = bool(item.get("management_assignment"))
        item["from_operator"] = _operator_ref(item.get("from_operator_id"), item.get("from_operator_name"))
        item["to_operator"] = _operator_ref(item.get("to_operator_id"), item.get("to_operator_name"))
        item["initiated_by"] = _operator_ref(
            item.get("initiated_by_operator_id"), item.get("initiated_by_operator_name")
        )
        item["claimed_by"] = _operator_ref(
            item.get("claimed_by_operator_id"), item.get("claimed_by_operator_name")
        )
        item["expected_operator"] = _operator_ref(
            item.get("expected_operator_id"), item.get("expected_operator_name")
        )
        return item

    async def _fetch_responsibility_public(self, executor, row: dict) -> dict:
        item = dict(row)
        op = await self._fetch_operator(executor, item.get("operator_id"))
        item["operator_name"] = _display_name(op) if op else None
        item["operator_active"] = bool(op and self._is_active_operator(op, item.get("organization_id")))
        item["operator_ref"] = _operator_ref(
            item.get("operator_id"), item.get("operator_name")
        )
        return item

    # ── Phase 5D.2 release / readiness ────────────────────────────────────
    def _assert_department_available(self, deal: dict, department: str, action: str) -> None:
        """Gate disposition vs TC responsibility actions on readiness state.

        Dispositions requires explicit release to Dispositions. Transaction
        Coordination only requires acquisition contract execution and never
        depends on disposition release.
        """
        if department == "dispositions":
            if not deal.get("ready_for_dispositions_at"):
                raise DealWorkflowConflict(
                    f"Deal must be released to Dispositions before {action}."
                )
        elif department == "transaction_coordination":
            if not contract_executed(deal):
                raise DealWorkflowConflict(
                    f"Acquisition contract must be executed before {action} for Transaction Coordination."
                )

    async def _can_manage_release(
        self,
        executor,
        actor: dict,
        current_user: dict,
        deal: dict,
        context: dict,
        *,
        perms: Optional[DealPermission] = None,
    ) -> bool:
        if perms is not None and not perms.can_read:
            return False
        if actor.get("role") == "admin":
            return True
        if perms is not None and perms.is_manager:
            if not perms.can_write:
                return False
            return await self._is_manager_in_deal_scope(
                executor, actor, current_user, context, deal
            )
        if phase5e_enabled():
            is_opportunity_owner = (
                context.get("effective_acquisition_owner_id") == actor.get("id")
            )
        else:
            is_opportunity_owner = (
                context.get("lead_opportunity_owner_id") == actor.get("id")
            )
        if not is_opportunity_owner:
            return False
        if perms is None:
            return True
        if not perms.can_write:
            return False
        return bool(perms.has_acquisition_authority)

    async def _release_readiness_payload(self, conn, deal: dict, actor: dict, current_user: dict) -> dict:
        deal_row = await self._fetch_deal(conn, deal["organization_id"], deal["id"])
        perms, context = await self._load_permissions(conn, actor, current_user, deal_row)
        items_rows = await conn.fetch(
            "SELECT * FROM deal_readiness_items WHERE deal_id = $1 ORDER BY item_key",
            deal_row["id"],
        )
        checklist = build_checklist([dict(r) for r in items_rows])
        blockers = release_blockers(deal_row)
        # Documenso evidence must still reference a completed document for the
        # exact organization and opportunity at release time.
        evidence = contract_evidence(deal_row)
        if evidence["evidence_type"] == "documenso" and evidence["document_id"]:
            doc = await conn.fetchrow(
                """
                SELECT id, organization_id, lead_id, status, completed_at
                FROM documents
                WHERE id = $1 AND deleted_at IS NULL
                """,
                evidence["document_id"],
            )
            if not doc or doc["organization_id"] != deal_row["organization_id"] \
                    or doc["lead_id"] != deal_row["lead_id"] or doc["status"] != "completed":
                blockers = [
                    b for b in blockers if b["code"] != "missing_contract_evidence"
                ] + [{
                    "code": "missing_contract_evidence",
                    "message": "Associated Documenso contract evidence is no longer a completed document for this opportunity.",
                }]
        warnings: list[dict[str, str]] = []
        for item in checklist:
            if item["status"] == "incomplete":
                warnings.append({
                    "code": f"checklist_{item['item_key']}",
                    "message": f"{item['label'] or item['item_key']} is not marked complete.",
                    "item_key": item["item_key"],
                })
        if not blockers:
            warnings.append({
                "code": "buyer_price_optional",
                "message": "Buyer-facing asking price and marketing materials are not required for release to Dispositions.",
            })
        can_release = await self._can_manage_release(
            conn, actor, current_user, deal_row, context, perms=perms
        )
        can_record_evidence = can_release
        is_disposition_actor = bool(
            (context.get("disposition_owner_id") == actor.get("id"))
            or actor.get("role") == "admin"
            or (self._has_department_capability(actor, "dispositions") and (
                actor.get("id") in set(context.get("collaborator_ids") or [])
                or await self._is_manager_in_deal_scope(conn, actor, current_user, context, deal_row)
            ))
        )
        return {
            "deal_id": deal_row["id"],
            "lead_id": deal_row["lead_id"],
            "organization_id": deal_row["organization_id"],
            "address": deal_row.get("lead_address"),
            "stage": deal_row.get("stage"),
            "transaction_type": deal_row.get("transaction_type"),
            "acquisition_price_cents": (
                effective_acquisition_price_cents(deal_row)
                if perms.can_view_acquisition_price
                else None
            ),
            "acquisition_price_restricted": not perms.can_view_acquisition_price,
            "contract_executed": contract_executed(deal_row),
            "contract_signed_at": deal_row.get("contract_signed_at"),
            "evidence": evidence,
            "ready_for_dispositions": bool(deal_row.get("ready_for_dispositions_at")),
            "ready_for_dispositions_at": deal_row.get("ready_for_dispositions_at"),
            "ready_for_dispositions_by_operator_id": deal_row.get("ready_for_dispositions_by_operator_id"),
            "ready_for_dispositions_note": deal_row.get("ready_for_dispositions_note"),
            "ready_for_marketing": bool(deal_row.get("ready_for_marketing_at")),
            "ready_for_marketing_at": deal_row.get("ready_for_marketing_at"),
            "tc_available": contract_executed(deal_row),
            "blockers": blockers,
            "warnings": warnings,
            "checklist": checklist,
            "permissions": {
                "can_record_evidence": can_record_evidence,
                "can_release": can_release and not blockers and not deal_row.get("ready_for_dispositions_at"),
                "can_update_readiness": bool(can_release or is_disposition_actor),
            },
        }

    async def get_release_readiness(self, deal_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id)
            await self._require_deal_read(conn, actor, current_user, deal)
            return await self._release_readiness_payload(conn, deal, actor, current_user)

    async def _validate_document_association(
        self, conn, *, deal: dict, document_id: Optional[str], documenso_document_id: Optional[str]
    ) -> Optional[dict]:
        if document_id:
            row = await conn.fetchrow(
                "SELECT * FROM documents WHERE id = $1 AND deleted_at IS NULL",
                document_id,
            )
        elif documenso_document_id:
            row = await conn.fetchrow(
                """
                SELECT * FROM documents
                WHERE documenso_document_id = $1 AND deleted_at IS NULL
                ORDER BY created_at DESC LIMIT 1
                """,
                documenso_document_id,
            )
        else:
            return None
        if not row:
            raise DealWorkflowValidation("Associated contract document was not found.")
        doc = dict(row)
        if doc.get("organization_id") != deal["organization_id"]:
            raise DealWorkflowValidation(
                "Contract document must belong to the exact organization of this deal."
            )
        if doc.get("lead_id") != deal["lead_id"]:
            raise DealWorkflowValidation(
                "Contract document must be associated with the exact opportunity/deal."
            )
        return doc

    async def record_contract_evidence(
        self, deal_id: str, data: ContractEvidenceRequest, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        if not valid_iso_timestamp(data.executed_at):
            raise DealWorkflowValidation("executed_at must be a valid ISO-8601 timestamp.")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            if not await self._can_manage_release(
                conn, actor, current_user, deal, context, perms=perms
            ):
                raise DealWorkflowForbidden(
                    "Only the current acquisition opportunity owner, a scoped manager, or an administrator may record contract evidence."
                )
            doc = await self._validate_document_association(
                conn,
                deal=deal,
                document_id=data.document_id,
                documenso_document_id=None,
            )
            evidence_type = data.evidence_type
            if evidence_type is None:
                evidence_type = (
                    "documenso"
                    if doc and doc.get("documenso_document_id") and doc.get("status") == "completed"
                    else "external"
                )
            reference = (data.reference or "").strip() or None
            executed_at = data.executed_at.strip()
            if evidence_type == "documenso":
                if doc is None:
                    raise DealWorkflowValidation(
                        "Documenso evidence requires an associated document for this exact organization and opportunity."
                    )
                if doc.get("status") != "completed":
                    raise DealWorkflowValidation(
                        "Associated Documenso document is not completed/signed."
                    )
                if not (doc.get("documenso_document_id") or doc.get("id")):
                    raise DealWorkflowValidation("Documenso document identifier is missing.")
                if not executed_at and doc.get("completed_at"):
                    executed_at = doc["completed_at"]
                if not valid_iso_timestamp(executed_at):
                    raise DealWorkflowValidation("Contract execution timestamp is required.")
                reference = reference or doc.get("documenso_document_id") or doc.get("id")
            else:
                if not reference and not doc:
                    raise DealWorkflowValidation(
                        "External contract evidence requires a reference or an associated document."
                    )
                if not reference and doc:
                    reference = doc.get("title") or doc.get("id")
            now = _now_iso()
            new_tx = data.transaction_type or deal.get("transaction_type")
            await conn.execute(
                """
                UPDATE deals
                   SET contract_execution_evidence_type = $1,
                       contract_execution_evidence_document_id = $2,
                       contract_execution_evidence_reference = $3,
                       external_contract_executed_at = $4,
                       contract_evidence_recorded_by_operator_id = $5,
                       contract_evidence_recorded_at = $6,
                       transaction_type = COALESCE($7, transaction_type),
                       updated_by_operator_id = $5,
                       updated_at = $6
                 WHERE id = $8 AND organization_id = $9
                """,
                evidence_type,
                doc["id"] if doc else None,
                reference,
                executed_at,
                actor["id"],
                now,
                data.transaction_type,
                deal_id,
                org,
            )
            await conn.execute(
                """
                UPDATE leads
                   SET contract_signed_at = COALESCE(contract_signed_at, $1),
                       updated_at = $2
                 WHERE id = $3 AND organization_id = $4
                """,
                executed_at, now, deal["lead_id"], org,
            )
            await _insert_deal_event(
                conn,
                organization_id=org,
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="contract_evidence_recorded",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=None,
                occurred_at=now,
                notes=data.notes,
                metadata={
                    "evidence_type": evidence_type,
                    "document_id": doc["id"] if doc else None,
                    "reference": reference,
                    "executed_at": executed_at,
                    "transaction_type": new_tx,
                },
                evidence_reference=reference,
            )
            refreshed = await self._fetch_deal(conn, org, deal_id)
            return await self._release_readiness_payload(conn, refreshed, actor, current_user)

    async def update_readiness(
        self, deal_id: str, data: ReadinessUpdateRequest, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            can_manage = await self._can_manage_release(
                conn, actor, current_user, deal, context, perms=perms
            )
            is_disposition = (
                context.get("disposition_owner_id") == actor.get("id")
                and self._has_department_capability(actor, "dispositions")
            )
            if not (can_manage or is_disposition):
                raise DealWorkflowForbidden(
                    "Only the acquisition owner, scoped manager, administrator, or accountable disposition owner may update readiness."
                )
            now = _now_iso()
            for item in data.items:
                key = (item.item_key or "").strip()
                if not key:
                    raise DealWorkflowValidation("Readiness item_key is required.")
                default_label = dict(
                    (k, lbl) for k, lbl in (
                        ("photographs", "Photographs / property media"),
                        ("access_information", "Access information"),
                        ("inspection_information", "Inspection information"),
                        ("title_information", "Title / ownership information"),
                        ("other_materials", "Other applicable property materials"),
                    )
                ).get(key, key.replace("_", " ").title())
                await conn.execute(
                    """
                    INSERT INTO deal_readiness_items (
                        id, organization_id, deal_id, lead_id, item_key, label,
                        status, notes, updated_by_operator_id, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
                    ON CONFLICT (deal_id, item_key) DO UPDATE
                       SET label = COALESCE($6, deal_readiness_items.label),
                           status = EXCLUDED.status,
                           notes = EXCLUDED.notes,
                           updated_by_operator_id = EXCLUDED.updated_by_operator_id,
                           updated_at = EXCLUDED.updated_at
                    """,
                    str(uuid.uuid4()),
                    org,
                    deal_id,
                    deal["lead_id"],
                    key,
                    item.label or default_label,
                    item.status,
                    item.notes,
                    actor["id"],
                    now,
                )
            await conn.execute(
                "UPDATE deals SET updated_by_operator_id = $1, updated_at = $2 WHERE id = $3",
                actor["id"], now, deal_id,
            )
            refreshed = await self._fetch_deal(conn, org, deal_id)
            return await self._release_readiness_payload(conn, refreshed, actor, current_user)

    async def release_to_dispositions(
        self, deal_id: str, data: ReleaseRequest, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            if not await self._can_manage_release(
                conn, actor, current_user, deal, context, perms=perms
            ):
                raise DealWorkflowForbidden(
                    "Only the current acquisition opportunity owner, a scoped manager, or an administrator may release to Dispositions."
                )
            blockers = release_blockers(deal)
            evidence = contract_evidence(deal)
            if evidence["evidence_type"] == "documenso" and evidence["document_id"]:
                doc = await conn.fetchrow(
                    "SELECT id, organization_id, lead_id, status FROM documents WHERE id = $1 AND deleted_at IS NULL",
                    evidence["document_id"],
                )
                if not doc or doc["organization_id"] != org or doc["lead_id"] != deal["lead_id"] or doc["status"] != "completed":
                    blockers.append({
                        "code": "missing_contract_evidence",
                        "message": "Associated Documenso contract evidence is not a completed document for this opportunity.",
                    })
            if blockers:
                detail = "; ".join(b["message"] for b in blockers)
                raise DealWorkflowConflict(f"Release to Dispositions blocked: {detail}")
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deals
                   SET ready_for_dispositions_at = $1,
                       ready_for_dispositions_by_operator_id = $2,
                       ready_for_dispositions_note = $3,
                       updated_by_operator_id = $2,
                       updated_at = $1
                 WHERE id = $4 AND organization_id = $5
                   AND ready_for_dispositions_at IS NULL
                """,
                now,
                actor["id"],
                data.note,
                deal_id,
                org,
            )
            already_released = _status_rowcount(updated) <= 0
            if not already_released:
                await _insert_deal_event(
                    conn,
                    organization_id=org,
                    deal_id=deal_id,
                    lead_id=deal["lead_id"],
                    event_type="released_to_dispositions",
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=actor["id"],
                    performed_by_operator_id=actor["id"],
                    buyer_id=None,
                    occurred_at=now,
                    notes=data.note,
                    metadata={
                        "evidence_type": evidence.get("evidence_type"),
                        "evidence_document_id": evidence.get("document_id"),
                        "evidence_reference": evidence.get("reference"),
                        "contract_executed_at": evidence.get("executed_at"),
                        "acquisition_preserved": True,
                    },
                    evidence_reference=evidence.get("reference"),
                )
                if data.release_to_queue:
                    existing_resp = await self._current_responsibility(
                        conn, deal_id, "dispositions", for_update=True
                    )
                    existing_pending = await conn.fetchrow(
                        """
                        SELECT id FROM deal_handoffs
                        WHERE deal_id = $1 AND department = 'dispositions' AND status = 'pending'
                        """,
                        deal_id,
                    )
                    if not existing_resp and not existing_pending:
                        queue_id = str(uuid.uuid4())
                        from_id = (
                            context.get("effective_acquisition_owner_id")
                            if phase5e_enabled()
                            else None
                        ) or context.get("lead_opportunity_owner_id") or actor["id"]
                        await conn.execute(
                            """
                            INSERT INTO deal_handoffs (
                                id, organization_id, deal_id, lead_id, department, status,
                                from_operator_id, to_operator_id, initiated_by_operator_id,
                                queue_offer, expected_operator_id, request_note,
                                management_assignment, created_at, updated_at
                            ) VALUES ($1,$2,$3,$4,'dispositions','pending',$5,NULL,$6,1,NULL,$7,0,$8,$8)
                            """,
                            queue_id,
                            org,
                            deal_id,
                            deal["lead_id"],
                            from_id,
                            actor["id"],
                            data.note,
                            now,
                        )
                        handoff_row = dict(await conn.fetchrow(
                            "SELECT * FROM deal_handoffs WHERE id = $1", queue_id
                        ))
                        await self._record_event(
                            conn,
                            handoff=handoff_row,
                            event_type="created",
                            from_status=None,
                            to_status="pending",
                            actor_operator_id=actor["id"],
                            from_operator_id=from_id,
                            to_operator_id=None,
                            reason=data.note,
                            metadata={"queue_offer": True, "created_by_release": True},
                            now=now,
                        )
            refreshed = await self._fetch_deal(conn, org, deal_id)
            payload = await self._release_readiness_payload(conn, refreshed, actor, current_user)
            payload["already_released"] = already_released
            return payload

    # ── Workflow read surface ─────────────────────────────────────────────
    async def get_workflow(self, deal_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id)
            perms, context = await self._require_deal_read(conn, actor, current_user, deal)
            resp_rows = await conn.fetch(
                """
                SELECT r.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name
                FROM deal_responsibilities r
                LEFT JOIN operators op ON op.id = r.operator_id
                WHERE r.deal_id = $1
                ORDER BY r.department
                """,
                deal_id,
            )
            responsibilities = [await self._fetch_responsibility_public(conn, dict(r)) for r in resp_rows]
            handoff_rows = await conn.fetch(
                f"{HANDOFF_SELECT} WHERE h.deal_id = $1 AND h.organization_id = $2 "
                "ORDER BY h.created_at DESC LIMIT 50",
                deal_id,
                org,
            )
            handoffs = [self._enrich_handoff(dict(r)) for r in handoff_rows]
            history_rows = await conn.fetch(
                """
                SELECT h.*,
                       TRIM(COALESCE(p.first_name, '') || ' ' || COALESCE(p.last_name, '')) AS previous_operator_name,
                       TRIM(COALESCE(n.first_name, '') || ' ' || COALESCE(n.last_name, '')) AS new_operator_name,
                       TRIM(COALESCE(c.first_name, '') || ' ' || COALESCE(c.last_name, '')) AS changed_by_name
                FROM deal_responsibility_history h
                LEFT JOIN operators p ON p.id = h.previous_operator_id
                LEFT JOIN operators n ON n.id = h.new_operator_id
                LEFT JOIN operators c ON c.id = h.changed_by_operator_id
                WHERE h.deal_id = $1
                ORDER BY h.created_at DESC, h.id DESC
                LIMIT 100
                """,
                deal_id,
            )
            collab_rows = await conn.fetch(
                """
                SELECT c.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name
                FROM deal_collaborators c
                JOIN operators op ON op.id = c.operator_id
                WHERE c.deal_id = $1 AND c.removed_at IS NULL
                ORDER BY c.created_at ASC
                """,
                deal_id,
            )
            return {
                "deal_id": deal["id"],
                "lead_id": deal["lead_id"],
                "organization_id": deal["organization_id"],
                "stage": deal.get("stage"),
                "transaction_type": deal.get("transaction_type"),
                "ready_for_dispositions_at": deal.get("ready_for_dispositions_at"),
                "ready_for_marketing_at": deal.get("ready_for_marketing_at"),
                "closing_coordinator_operator_id": deal.get("closing_coordinator_operator_id"),
                "acquisition_owner_operator_id": (
                    deal.get("effective_acquisition_owner_id")
                    if phase5e_enabled()
                    else deal.get("lead_opportunity_owner_id")
                ) or deal.get("lead_opportunity_owner_id"),
                "relationship_owner_operator_id": deal.get("lead_owner_id"),
                "responsibilities": responsibilities,
                "handoffs": handoffs,
                "pending_handoff": next(
                    (h for h in handoffs if h.get("status") == "pending"), None
                ),
                "history": [dict(r) for r in history_rows],
                "collaborators": [dict(r) for r in collab_rows],
                "permissions": perms.as_dict(),
            }

    async def list_responsibilities(self, deal_id: str, current_user: dict) -> dict:
        state = await self.get_workflow(deal_id, current_user)
        return {
            "deal_id": state["deal_id"],
            "lead_id": state["lead_id"],
            "responsibilities": state["responsibilities"],
            "history": state["history"],
        }

    async def list_handoffs(
        self,
        current_user: dict,
        *,
        box: str = "incoming",
        department: Optional[str] = None,
        deal_id: Optional[str] = None,
        lead_id: Optional[str] = None,
        status: Optional[str] = None,
        page: int = 1,
        per_page: int = 20,
    ) -> dict:
        org = current_user.get("organization_id")
        if department is not None and department not in RESPONSIBILITY_DEPARTMENTS:
            raise DealWorkflowValidation("Unknown department.")
        if status is not None and status not in HANDOFF_STATUSES:
            raise DealWorkflowValidation("Unknown handoff status.")
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 20)))
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            actor_id = actor["id"]
            params: list[Any] = [org]
            where = ["h.organization_id = $1"]
            if department:
                params.append(department)
                where.append(f"h.department = ${len(params)}")
            if deal_id:
                params.append(deal_id)
                where.append(f"h.deal_id = ${len(params)}")
            if lead_id:
                params.append(lead_id)
                where.append(f"h.lead_id = ${len(params)}")
            if status:
                params.append(status)
                where.append(f"h.status = ${len(params)}")

            if box == "incoming":
                params.append(actor_id)
                where.append(f"h.to_operator_id = ${len(params)}")
                where.append("h.status = 'pending'")
            elif box == "outgoing":
                params.append(actor_id)
                where.append(
                    f"(h.from_operator_id = ${len(params)} OR h.initiated_by_operator_id = ${len(params)})"
                )
            elif box == "queue":
                where.append("h.queue_offer = 1")
                where.append("h.to_operator_id IS NULL")
                where.append("h.status = 'pending'")
                if actor.get("role") != "admin":
                    eligible_departments = [
                        dept for dept in RESPONSIBILITY_DEPARTMENTS
                        if (not department or dept == department)
                        and self._has_department_capability(actor, dept)
                    ]
                    if not eligible_departments:
                        raise DealWorkflowForbidden(
                            "You do not have departmental capability to view this queue."
                        )
                    params.append(eligible_departments)
                    where.append(f"h.department = ANY(${len(params)}::TEXT[])")
            elif box in ("all", "oversight"):
                if actor.get("role") not in ("admin", "manager"):
                    raise DealWorkflowForbidden("Only a manager or administrator may view all handoffs.")
                if actor.get("role") == "manager":
                    scoped = await self._team_scope_ids(actor, current_user, conn) or []
                    params.append(scoped)
                    idx = len(params)
                    where.append(
                        f"(h.from_operator_id = ANY(${idx}::TEXT[]) "
                        f"OR h.to_operator_id = ANY(${idx}::TEXT[]) "
                        f"OR h.expected_operator_id = ANY(${idx}::TEXT[]) "
                        f"OR h.to_operator_id IS NULL)"
                    )
            elif box != "all":
                raise DealWorkflowValidation("Unknown handoff box.")

            where_sql = " AND ".join(where)
            total_row = await conn.fetchrow(
                f"SELECT COUNT(*) AS count FROM deal_handoffs h WHERE {where_sql}",
                *params,
            )
            total = int(total_row["count"] or 0) if total_row else 0
            offset_idx = len(params) + 1
            limit_idx = len(params) + 2
            rows = await conn.fetch(
                f"{HANDOFF_SELECT} WHERE {where_sql} "
                f"ORDER BY h.created_at DESC, h.id DESC LIMIT ${limit_idx} OFFSET ${offset_idx}",
                *params,
                (page - 1) * per_page,
                per_page,
            )
            return {
                "items": [self._enrich_handoff(dict(r)) for r in rows],
                "total": total,
                "page": page,
                "per_page": per_page,
                "pages": max(1, -(-total // per_page)),
            }

    async def get_handoff(self, handoff_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            handoff = await self._fetch_handoff(conn, org, handoff_id)
            deal = await self._fetch_deal(conn, org, handoff["deal_id"])
            perms, _ = await self._load_permissions(conn, actor, current_user, deal)
            if not perms.can_read and actor["id"] not in (
                handoff.get("to_operator_id"), handoff.get("from_operator_id"),
                handoff.get("initiated_by_operator_id"),
            ):
                raise DealWorkflowForbidden("You do not have access to this handoff.")
            events = await conn.fetch(
                """
                SELECT e.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS actor_name
                FROM deal_handoff_events e
                LEFT JOIN operators op ON op.id = e.actor_operator_id
                WHERE e.handoff_id = $1
                ORDER BY e.created_at ASC, e.id ASC
                """,
                handoff_id,
            )
            return {"handoff": handoff, "history": [dict(r) for r in events]}

    async def eligible_operators(
        self, current_user: dict, *, department: str, q: Optional[str] = None
    ) -> list[dict]:
        if department not in RESPONSIBILITY_DEPARTMENTS:
            raise DealWorkflowValidation("Unknown department.")
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            rows = await conn.fetch(
                """
                SELECT id, username, first_name, last_name, role, organization_id,
                       is_active, deleted_at, training_required, training_qualified_at,
                       training_requalification_required,
                       can_manage_dispositions, can_coordinate_transactions
                FROM operators
                WHERE organization_id = $1 AND deleted_at IS NULL AND is_active = 1
                ORDER BY first_name NULLS LAST, last_name NULLS LAST, username
                """,
                org,
            )
            needle = (q or "").strip().lower()
            result: list[dict] = []
            for raw in rows:
                op = dict(raw)
                if not self._is_eligible_for_department(op, org, department):
                    continue
                name = _display_name(op)
                if needle and needle not in name.lower() and needle not in (op.get("username") or "").lower():
                    continue
                result.append({
                    "operator_id": op["id"],
                    "name": name,
                    "username": op.get("username"),
                    "role": op.get("role"),
                    "department": department,
                })
            return result

    async def list_inactive_responsibilities(self, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            if actor.get("role") not in ("admin", "manager"):
                raise DealWorkflowForbidden(
                    "Only a manager or administrator may review inactive responsibility owners."
                )
            rows = await conn.fetch(
                """
                SELECT r.*, l.address AS lead_address,
                       TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name,
                       COALESCE(op.is_active, 0) AS operator_is_active,
                       op.deleted_at AS operator_deleted_at
                FROM deal_responsibilities r
                JOIN deals d ON d.id = r.deal_id
                JOIN leads l ON l.id = r.lead_id
                LEFT JOIN operators op ON op.id = r.operator_id
                WHERE r.organization_id = $1
                  AND r.operator_id IS NOT NULL
                  AND (op.id IS NULL OR COALESCE(op.is_active, 0) = 0 OR op.deleted_at IS NOT NULL)
                ORDER BY r.updated_at DESC
                """,
                org,
            )
            items = [dict(r) for r in rows]
            if actor.get("role") == "manager":
                scoped = set(await self._team_scope_ids(actor, current_user, conn) or [])
                filtered = []
                for item in items:
                    deal_rows = await conn.fetchrow(
                        """
                        SELECT l.assigned_representative_id, l.opportunity_owner_operator_id,
                               d.closing_coordinator_operator_id
                        FROM deals d JOIN leads l ON l.id = d.lead_id
                        WHERE d.id = $1
                        """,
                        item["deal_id"],
                    )
                    involved = set()
                    if deal_rows:
                        involved = {v for v in deal_rows.values() if v}
                    if item.get("operator_id"):
                        involved.add(item["operator_id"])
                    if involved & scoped:
                        filtered.append(item)
                items = filtered
            return {"items": items}

    # ── Handoff creation ──────────────────────────────────────────────────
    async def create_handoff(
        self,
        deal_id: str,
        data: DealHandoffCreateRequest,
        current_user: dict,
        *,
        idempotency_key: Optional[str] = None,
    ) -> dict:
        org = current_user.get("organization_id")
        key = (idempotency_key or data.idempotency_key or "").strip() or None
        payload = {
            "deal_id": deal_id,
            "department": data.department,
            "to_operator_id": data.to_operator_id,
            "request_note": data.request_note,
        }
        req_hash = _request_hash(payload)

        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            if key:
                existing = await conn.fetchrow(
                    """
                    SELECT id, request_hash FROM deal_handoffs
                    WHERE organization_id = $1 AND idempotency_key = $2
                    """,
                    org,
                    key,
                )
                if existing:
                    if existing["request_hash"] != req_hash:
                        raise DealWorkflowConflict(
                            "Idempotency key was already used with a different handoff request."
                        )
                    row = await self._fetch_handoff(conn, org, existing["id"])
                    return {"handoff": row, "idempotent_replay": True}

            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            department = data.department
            if not perms.can_read:
                raise DealWorkflowForbidden("You do not have access to this deal.")
            self._assert_department_available(deal, department, "creating a handoff")

            current = await self._current_responsibility(conn, deal_id, department, for_update=True)
            current_operator_id = current.get("operator_id") if current else None

            is_admin = actor.get("role") == "admin"
            in_manager_scope = await self._is_manager_in_deal_scope(
                conn, actor, current_user, context, deal
            )
            holds_department = bool(current_operator_id and current_operator_id == actor["id"])
            can_operate = self._has_department_capability(actor, department)
            involved = set()
            for val in (
                context.get("lead_owner_id"), context.get("lead_opportunity_owner_id"),
                context.get("created_by_operator_id"), context.get("updated_by_operator_id"),
            ):
                if val:
                    involved.add(val)
            collaborators = set(context.get("collaborator_ids") or [])
            allowed = (
                is_admin
                or (in_manager_scope and actor.get("role") == "manager")
                or (holds_department and can_operate)
                or (can_operate and actor["id"] in involved)
                or (department == "dispositions" and can_operate and actor["id"] in collaborators)
            )
            if not allowed:
                raise DealWorkflowForbidden(
                    "You are not authorized to initiate a departmental handoff for this deal."
                )

            pending = await conn.fetchrow(
                """
                SELECT id FROM deal_handoffs
                WHERE deal_id = $1 AND department = $2 AND status = 'pending'
                FOR UPDATE
                """,
                deal_id,
                department,
            )
            if pending:
                raise DealWorkflowConflict(
                    "This deal already has a pending handoff for this department."
                )

            to_operator_id = data.to_operator_id
            queue_offer = to_operator_id is None
            if not queue_offer:
                recipient = await self._fetch_operator(conn, to_operator_id)
                if not self._is_eligible_for_department(recipient, org, department):
                    raise DealWorkflowValidation(
                        "The selected recipient is not an active eligible operator for this department."
                    )
                if recipient["id"] == actor["id"]:
                    raise DealWorkflowValidation("You cannot hand off a deal responsibility to yourself.")
                if recipient["id"] == current_operator_id:
                    raise DealWorkflowValidation(
                        "The selected recipient is already accountable for this department."
                    )

            now = _now_iso()
            handoff_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_handoffs (
                    id, organization_id, deal_id, lead_id, department, status,
                    from_operator_id, to_operator_id, initiated_by_operator_id,
                    queue_offer, expected_operator_id, request_note,
                    management_assignment, idempotency_key, request_hash,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'pending',$6,$7,$8,$9,$10,$11,0,$12,$13,$14,$14)
                """,
                handoff_id,
                org,
                deal_id,
                deal["lead_id"],
                department,
                current_operator_id if current_operator_id else actor["id"],
                to_operator_id,
                actor["id"],
                1 if queue_offer else 0,
                current_operator_id,
                data.request_note,
                key,
                req_hash,
                now,
            )
            handoff = await conn.fetchrow(
                "SELECT * FROM deal_handoffs WHERE id = $1", handoff_id
            )
            await self._record_event(
                conn,
                handoff=dict(handoff),
                event_type="created",
                from_status=None,
                to_status="pending",
                actor_operator_id=actor["id"],
                from_operator_id=current_operator_id,
                to_operator_id=to_operator_id,
                reason=data.request_note,
                metadata={"queue_offer": queue_offer, "expected_operator_id": current_operator_id},
                now=now,
            )
            row = await self._fetch_handoff(conn, org, handoff_id)
            return {"handoff": row, "idempotent_replay": False}

    # ── Transition helpers ───────────────────────────────────────────────
    async def _load_transition_context(
        self, conn, org: str, handoff_id: str, actor: dict
    ) -> tuple[dict, dict, DealPermission, dict]:
        pre = await conn.fetchrow(
            "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
            handoff_id,
            org,
        )
        if not pre:
            raise DealWorkflowNotFound("Handoff not found")
        deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
        handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
        perms, context = await self._load_permissions(conn, actor, {"organization_id": org, "operator_id": actor["id"]}, deal)
        return deal, handoff, perms, context

    @staticmethod
    def _assert_pending(handoff: dict) -> None:
        if handoff.get("status") != "pending":
            raise DealWorkflowConflict(
                "Only a pending handoff can be acted on (it may already be resolved)."
            )

    async def _assert_not_stale(
        self, conn, deal: dict, handoff: dict, department: str
    ) -> Optional[dict]:
        current = await self._current_responsibility(conn, deal["id"], department, for_update=True)
        current_operator_id = current.get("operator_id") if current else None
        expected = handoff.get("expected_operator_id")
        if expected != current_operator_id:
            raise DealWorkflowConflict(
                "Department responsibility changed after this handoff was created. Refresh and coordinate with a manager."
            )
        return current

    # ── Accept ────────────────────────────────────────────────────────────
    async def accept_handoff(self, handoff_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            self._assert_pending(handoff)
            if handoff.get("queue_offer"):
                raise DealWorkflowConflict("Queue handoff offers must be claimed through the departmental queue.")
            if handoff.get("to_operator_id") != actor["id"]:
                raise DealWorkflowForbidden("Only the intended recipient may accept this handoff.")
            department = handoff["department"]
            self._assert_department_available(deal, department, "accepting a responsibility handoff")
            if not self._is_eligible_for_department(actor, org, department):
                raise DealWorkflowForbidden(
                    "You are not eligible to accept this departmental responsibility."
                )
            await self._assert_not_stale(conn, deal, handoff, department)

            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'accepted', claimed_by_operator_id = $1,
                       resolved_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'pending'
                """,
                actor["id"],
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This handoff was already resolved concurrently.")
            previous_id = await self._set_responsibility(
                conn,
                deal=deal,
                department=department,
                new_operator_id=actor["id"],
                assignment_source="accepted_handoff",
                actor_id=actor["id"],
                accepted=True,
                action=None,
                handoff_id=handoff_id,
                reason="Accepted departmental handoff",
                metadata={"handoff_id": handoff_id},
                now=now,
            )
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="accepted",
                from_status="pending",
                to_status="accepted",
                actor_operator_id=actor["id"],
                from_operator_id=handoff.get("from_operator_id"),
                to_operator_id=handoff.get("to_operator_id"),
                reason=None,
                metadata={"previous_operator_id": previous_id},
                now=now,
            )
            return {"handoff": await self._fetch_handoff(conn, org, handoff_id)}

    # ── Queue claim ───────────────────────────────────────────────────────
    async def claim_handoff(self, handoff_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            self._assert_pending(handoff)
            if not handoff.get("queue_offer") or handoff.get("to_operator_id") is not None:
                raise DealWorkflowConflict("Only shared queue offers can be claimed.")
            department = handoff["department"]
            self._assert_department_available(deal, department, "claiming a departmental responsibility")
            if not self._is_eligible_for_department(actor, org, department):
                raise DealWorkflowForbidden(
                    "You are not eligible to claim this departmental responsibility."
                )
            await self._assert_not_stale(conn, deal, handoff, department)

            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'accepted', to_operator_id = $1,
                       claimed_by_operator_id = $1, resolved_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'pending'
                   AND queue_offer = 1 AND to_operator_id IS NULL
                """,
                actor["id"],
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict(
                    "This queue offer was already claimed or resolved concurrently."
                )
            existing = await self._current_responsibility(conn, deal["id"], department, for_update=True)
            previous_id = existing.get("operator_id") if existing else None
            previous_id = await self._set_responsibility(
                conn,
                deal=deal,
                department=department,
                new_operator_id=actor["id"],
                assignment_source="queue_claim",
                actor_id=actor["id"],
                accepted=True,
                action=("queue_claim" if previous_id is None else "reassigned"),
                handoff_id=handoff_id,
                reason="Claimed from departmental queue",
                metadata={"handoff_id": handoff_id, "queue_claim": True},
                now=now,
            )
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="claimed",
                from_status="pending",
                to_status="accepted",
                actor_operator_id=actor["id"],
                from_operator_id=handoff.get("from_operator_id"),
                to_operator_id=actor["id"],
                reason=None,
                metadata={"previous_operator_id": previous_id},
                now=now,
            )
            return {"handoff": await self._fetch_handoff(conn, org, handoff_id)}

    # ── Decline / withdraw ────────────────────────────────────────────────
    async def decline_handoff(self, handoff_id: str, reason: Optional[str], current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            self._assert_pending(handoff)
            if handoff.get("to_operator_id") != actor["id"]:
                raise DealWorkflowForbidden("Only the intended recipient may decline this handoff.")
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'declined', response_reason = $1,
                       resolved_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'pending'
                """,
                reason,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This handoff was already resolved concurrently.")
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="declined",
                from_status="pending",
                to_status="declined",
                actor_operator_id=actor["id"],
                from_operator_id=handoff.get("from_operator_id"),
                to_operator_id=handoff.get("to_operator_id"),
                reason=reason,
                metadata=None,
                now=now,
            )
            return {"handoff": await self._fetch_handoff(conn, org, handoff_id)}

    async def withdraw_handoff(self, handoff_id: str, reason: Optional[str], current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            self._assert_pending(handoff)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            is_sender = actor["id"] in (
                handoff.get("from_operator_id"), handoff.get("initiated_by_operator_id")
            )
            is_manager = actor.get("role") == "admin" or (
                actor.get("role") == "manager"
                and await self._is_manager_in_deal_scope(conn, actor, current_user, context, deal)
            )
            if not is_sender and not is_manager:
                raise DealWorkflowForbidden(
                    "Only the sender/initiator or an authorized manager may withdraw this handoff."
                )
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'withdrawn', response_reason = $1,
                       management_assignment = CASE WHEN $2 THEN 1 ELSE management_assignment END,
                       resolved_at = $3, updated_at = $3
                 WHERE id = $4 AND status = 'pending'
                """,
                reason,
                bool(is_manager and not is_sender),
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This handoff was already resolved concurrently.")
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="withdrawn",
                from_status="pending",
                to_status="withdrawn",
                actor_operator_id=actor["id"],
                from_operator_id=handoff.get("from_operator_id"),
                to_operator_id=handoff.get("to_operator_id"),
                reason=reason,
                metadata={"by_manager": bool(is_manager and not is_sender)},
                now=now,
            )
            return {"handoff": await self._fetch_handoff(conn, org, handoff_id)}

    # ── Return ────────────────────────────────────────────────────────────
    async def return_handoff(self, handoff_id: str, reason: Optional[str], current_user: dict) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            if handoff.get("status") != "accepted":
                raise DealWorkflowConflict("Only an accepted handoff can be returned.")
            if handoff.get("to_operator_id") != actor["id"]:
                raise DealWorkflowForbidden("Only the receiving representative may return this handoff.")
            department = handoff["department"]
            current = await self._current_responsibility(conn, deal["id"], department, for_update=True)
            if not current or current.get("operator_id") != actor["id"]:
                raise DealWorkflowConflict(
                    "You are no longer the accountable representative for this department."
                )
            pending_other = await conn.fetchrow(
                """
                SELECT id FROM deal_handoffs
                WHERE deal_id = $1 AND department = $2 AND status = 'pending'
                FOR UPDATE
                """,
                deal["id"],
                department,
            )
            if pending_other:
                raise DealWorkflowConflict(
                    "This department already has a pending handoff; resolve it before returning responsibility."
                )
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'returned', response_reason = $1,
                       resolved_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'accepted'
                """,
                reason,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This handoff was already resolved concurrently.")
            await self._set_responsibility(
                conn,
                deal=deal,
                department=department,
                new_operator_id=None,
                assignment_source=current.get("assignment_source") or "accepted_handoff",
                actor_id=actor["id"],
                accepted=False,
                action="returned",
                handoff_id=handoff_id,
                reason=reason,
                metadata={"handoff_id": handoff_id},
                now=now,
            )
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="returned",
                from_status="accepted",
                to_status="returned",
                actor_operator_id=actor["id"],
                from_operator_id=actor["id"],
                to_operator_id=None,
                reason=reason,
                metadata=None,
                now=now,
            )
            # Returning to the shared department queue never fabricates an
            # accepting owner. Create a queue offer for eligible operators.
            queue_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_handoffs (
                    id, organization_id, deal_id, lead_id, department, status,
                    from_operator_id, to_operator_id, initiated_by_operator_id,
                    queue_offer, previous_handoff_id, expected_operator_id,
                    request_note, management_assignment, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'pending',$6,NULL,$7,1,$8,NULL,$9,0,$10,$10)
                """,
                queue_id,
                org,
                deal["id"],
                deal["lead_id"],
                department,
                actor["id"],
                actor["id"],
                handoff_id,
                reason,
                now,
            )
            queue_row = dict(await conn.fetchrow(
                "SELECT * FROM deal_handoffs WHERE id = $1", queue_id
            ))
            await self._record_event(
                conn,
                handoff=queue_row,
                event_type="created",
                from_status=None,
                to_status="pending",
                actor_operator_id=actor["id"],
                from_operator_id=actor["id"],
                to_operator_id=None,
                reason=reason,
                metadata={"queue_offer": True, "returned_from_handoff_id": handoff_id},
                now=now,
            )
            return {
                "handoff": await self._fetch_handoff(conn, org, handoff_id),
                "queue_handoff": await self._fetch_handoff(conn, org, queue_id),
            }

    # ── Reassign ──────────────────────────────────────────────────────────
    async def reassign_handoff(
        self, handoff_id: str, to_operator_id: str, reason: str, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        if not (reason or "").strip():
            raise DealWorkflowValidation("A reason is required to reassign a handoff.")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            pre = await conn.fetchrow(
                "SELECT deal_id FROM deal_handoffs WHERE id = $1 AND organization_id = $2",
                handoff_id,
                org,
            )
            if not pre:
                raise DealWorkflowNotFound("Handoff not found")
            deal = await self._fetch_deal(conn, org, pre["deal_id"], for_update=True)
            handoff = await self._fetch_handoff(conn, org, handoff_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            department = handoff["department"]
            self._assert_department_available(deal, department, "reassigning a departmental responsibility")
            recipient = await self._fetch_operator(conn, to_operator_id)
            if not self._is_eligible_for_department(recipient, org, department):
                raise DealWorkflowValidation(
                    "The selected recipient is not an active eligible operator for this department."
                )
            if recipient["id"] == handoff.get("to_operator_id"):
                raise DealWorkflowValidation("The selected recipient is already the handoff recipient.")

            is_admin = actor.get("role") == "admin"
            is_manager = actor.get("role") == "manager" and await self._is_manager_in_deal_scope(
                conn, actor, current_user, context, deal
            )
            if actor.get("role") == "manager" and not is_manager:
                raise DealWorkflowForbidden("This deal is outside your authorized team scope.")
            if is_manager and not is_admin:
                scoped = set(await self._team_scope_ids(actor, current_user, conn) or [])
                if recipient["id"] not in scoped:
                    raise DealWorkflowForbidden(
                        "Managers may only reassign responsibilities within their team scope."
                    )

            now = _now_iso()
            if handoff.get("status") == "pending":
                is_sender = actor["id"] in (
                    handoff.get("from_operator_id"), handoff.get("initiated_by_operator_id")
                )
                if not is_sender and not is_admin and not is_manager:
                    raise DealWorkflowForbidden(
                        "Only the sender/initiator or an authorized manager may reassign a pending handoff."
                    )
                # Preserve original expected snapshot so stale-state guards hold.
                current = await self._current_responsibility(conn, deal["id"], department, for_update=True)
                if (current.get("operator_id") if current else None) != handoff.get("expected_operator_id"):
                    raise DealWorkflowConflict(
                        "Department responsibility changed since this handoff was created; resolve the stale handoff instead of reassigning it."
                    )
                updated = await conn.execute(
                    """
                    UPDATE deal_handoffs
                       SET status = 'reassigned', response_reason = $1,
                           management_assignment = CASE WHEN $2 THEN 1 ELSE management_assignment END,
                           resolved_at = $3, updated_at = $3
                     WHERE id = $4 AND status = 'pending'
                    """,
                    reason,
                    bool(is_manager and actor["id"] not in (
                        handoff.get("from_operator_id"), handoff.get("initiated_by_operator_id")
                    )),
                    now,
                    handoff_id,
                )
                if _status_rowcount(updated) <= 0:
                    raise DealWorkflowConflict("This handoff was already resolved concurrently.")
                await self._record_event(
                    conn,
                    handoff=handoff,
                    event_type="reassigned",
                    from_status="pending",
                    to_status="reassigned",
                    actor_operator_id=actor["id"],
                    from_operator_id=handoff.get("from_operator_id"),
                    to_operator_id=handoff.get("to_operator_id"),
                    reason=reason,
                    metadata={"new_recipient_operator_id": recipient["id"]},
                    now=now,
                )
                new_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO deal_handoffs (
                        id, organization_id, deal_id, lead_id, department, status,
                        from_operator_id, to_operator_id, initiated_by_operator_id,
                        queue_offer, previous_handoff_id, expected_operator_id,
                        request_note, management_assignment, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,'pending',$6,$7,$8,$9,$10,$11,$12,0,$13,$13)
                    """,
                    new_id,
                    org,
                    deal["id"],
                    deal["lead_id"],
                    department,
                    handoff.get("from_operator_id"),
                    recipient["id"],
                    actor["id"],
                    0,
                    handoff_id,
                    handoff.get("expected_operator_id"),
                    handoff.get("request_note"),
                    now,
                )
                new_row = dict(await conn.fetchrow("SELECT * FROM deal_handoffs WHERE id = $1", new_id))
                await self._record_event(
                    conn,
                    handoff=new_row,
                    event_type="created",
                    from_status=None,
                    to_status="pending",
                    actor_operator_id=actor["id"],
                    from_operator_id=handoff.get("from_operator_id"),
                    to_operator_id=recipient["id"],
                    reason=reason,
                    metadata={"reassigned_from_handoff_id": handoff_id},
                    now=now,
                )
                return {"handoff": await self._fetch_handoff(conn, org, new_id)}

            if handoff.get("status") != "accepted":
                raise DealWorkflowConflict("Only pending or accepted handoffs can be reassigned.")
            if not is_admin and not is_manager:
                raise DealWorkflowForbidden(
                    "Only a manager or administrator may reassign an accepted responsibility."
                )
            current = await self._current_responsibility(conn, deal["id"], department, for_update=True)
            if not current or current.get("operator_id") != handoff.get("to_operator_id"):
                raise DealWorkflowConflict(
                    "Department responsibility changed after acceptance; refresh and use the current responsible representative."
                )
            updated = await conn.execute(
                """
                UPDATE deal_handoffs
                   SET status = 'reassigned', response_reason = $1,
                       management_assignment = 1, resolved_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'accepted'
                """,
                reason,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This handoff was already resolved concurrently.")
            await self._set_responsibility(
                conn,
                deal=deal,
                department=department,
                new_operator_id=recipient["id"],
                assignment_source="manager_assignment",
                actor_id=actor["id"],
                accepted=False,
                action="reassigned",
                handoff_id=handoff_id,
                reason=reason,
                metadata={"manager_assignment": True, "replaces_handoff_id": handoff_id},
                now=now,
            )
            await self._record_event(
                conn,
                handoff=handoff,
                event_type="reassigned",
                from_status="accepted",
                to_status="reassigned",
                actor_operator_id=actor["id"],
                from_operator_id=handoff.get("to_operator_id"),
                to_operator_id=recipient["id"],
                reason=reason,
                metadata={"manager_assignment": True},
                now=now,
            )
            return {"handoff": await self._fetch_handoff(conn, org, handoff_id)}

    # ── Management assignment / inactive-owner resolution ─────────────────
    async def assign_responsibility(
        self,
        deal_id: str,
        department: str,
        data: ManagerResponsibilityAssignRequest,
        current_user: dict,
    ) -> dict:
        if department not in RESPONSIBILITY_DEPARTMENTS:
            raise DealWorkflowValidation("Unknown department.")
        org = current_user.get("organization_id")
        if not (data.reason or "").strip():
            raise DealWorkflowValidation("A reason is required for management assignment.")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            await self._require_management_authority(conn, actor, current_user, deal)
            if data.operator_id is not None or department == "dispositions":
                self._assert_department_available(deal, department, "assigning responsibility")
            if actor.get("role") == "manager" and data.operator_id:
                scoped = set(await self._team_scope_ids(actor, current_user, conn) or [])
                if data.operator_id not in scoped:
                    raise DealWorkflowForbidden(
                        "Managers may only assign departmental responsibility within their team scope."
                    )
            recipient = None
            if data.operator_id is not None:
                recipient = await self._fetch_operator(conn, data.operator_id)
                if not self._is_eligible_for_department(recipient, org, department):
                    raise DealWorkflowValidation(
                        "The selected operator is not an active eligible operator for this department."
                    )
                if actor.get("role") == "manager":
                    scoped = set(await self._team_scope_ids(actor, current_user, conn) or [])
                    if recipient["id"] not in scoped:
                        raise DealWorkflowForbidden(
                            "Managers may only assign departmental responsibility within their team scope."
                        )
            current = await self._current_responsibility(conn, deal_id, department, for_update=True)
            current_operator_id = current.get("operator_id") if current else None
            if recipient and recipient["id"] == current_operator_id:
                raise DealWorkflowValidation(
                    "The selected operator is already accountable for this department."
                )

            now = _now_iso()
            # Cancel any pending offer for this department; direct management
            # assignment supersedes it and avoids a stale parallel path.
            pending_rows = await conn.fetch(
                """
                SELECT * FROM deal_handoffs
                WHERE deal_id = $1 AND department = $2 AND status = 'pending'
                FOR UPDATE
                """,
                deal_id,
                department,
            )
            for pending_row in pending_rows:
                updated = await conn.execute(
                    """
                    UPDATE deal_handoffs
                       SET status = 'cancelled', response_reason = $1,
                           management_assignment = 1, resolved_at = $2, updated_at = $2
                     WHERE id = $3 AND status = 'pending'
                    """,
                    data.reason,
                    now,
                    pending_row["id"],
                )
                if _status_rowcount(updated) > 0:
                    await self._record_event(
                        conn,
                        handoff=dict(pending_row),
                        event_type="cancelled",
                        from_status="pending",
                        to_status="cancelled",
                        actor_operator_id=actor["id"],
                        from_operator_id=pending_row.get("from_operator_id"),
                        to_operator_id=pending_row.get("to_operator_id"),
                        reason=data.reason,
                        metadata={"superseded_by_management_assignment": True},
                        now=now,
                    )

            handoff_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_handoffs (
                    id, organization_id, deal_id, lead_id, department, status,
                    from_operator_id, to_operator_id, initiated_by_operator_id,
                    queue_offer, expected_operator_id, request_note,
                    management_assignment, created_at, updated_at, resolved_at
                ) VALUES ($1,$2,$3,$4,$5,'accepted',$6,$7,$8,0,$6,$9,1,$10,$10,$10)
                """,
                handoff_id,
                org,
                deal_id,
                deal["lead_id"],
                department,
                current_operator_id,
                data.operator_id,
                actor["id"],
                data.reason,
                now,
            )
            management_handoff = dict(await conn.fetchrow(
                "SELECT * FROM deal_handoffs WHERE id = $1", handoff_id
            ))
            previous_id = await self._set_responsibility(
                conn,
                deal=deal,
                department=department,
                new_operator_id=data.operator_id,
                assignment_source="manager_assignment",
                actor_id=actor["id"],
                accepted=False,
                action=("unassigned" if data.operator_id is None else None),
                handoff_id=handoff_id,
                reason=data.reason,
                metadata={
                    "manager_assignment": True,
                    "previous_operator_inactive": bool(
                        current_operator_id and not await self._operator_is_active_for_org(
                            conn, current_operator_id, org
                        )
                    ),
                },
                now=now,
            )
            await self._record_event(
                conn,
                handoff=management_handoff,
                event_type="manager_assigned",
                from_status=None,
                to_status="accepted",
                actor_operator_id=actor["id"],
                from_operator_id=current_operator_id,
                to_operator_id=data.operator_id,
                reason=data.reason,
                metadata={
                    "manager_assignment": True,
                    "cleared": data.operator_id is None,
                    "previous_operator_id": previous_id,
                },
                now=now,
            )
            row = await self._fetch_handoff(conn, org, handoff_id)
            return {"handoff": row, "responsibility": await self._responsibility_for_deal(conn, deal_id, department)}

    async def _operator_is_active_for_org(self, conn, operator_id: str, org: str) -> bool:
        op = await self._fetch_operator(conn, operator_id)
        return self._is_active_operator(op, org)

    async def _responsibility_for_deal(self, conn, deal_id: str, department: str) -> Optional[dict]:
        row = await self._current_responsibility(conn, deal_id, department)
        if not row:
            return None
        return await self._fetch_responsibility_public(conn, row)

    # ── Collaborators (named disposition collaborators) ───────────────────
    async def add_collaborator(
        self, deal_id: str, data: CollaboratorAddRequest, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            is_admin = actor.get("role") == "admin"
            is_manager = actor.get("role") == "manager" and await self._is_manager_in_deal_scope(
                conn, actor, current_user, context, deal
            )
            is_owner = perms.is_disposition_owner
            capability = actor.get("can_manage_dispositions")
            if not is_admin and not (capability and (is_manager or is_owner)):
                raise DealWorkflowForbidden(
                    "Only an authorized disposition owner with capability, or a scoped manager/administrator, may manage collaborators."
                )
            self._assert_department_available(deal, "dispositions", "adding a collaborator")
            target = await self._fetch_operator(conn, data.operator_id)
            if not self._is_eligible_for_department(target, org, "dispositions"):
                raise DealWorkflowValidation(
                    "The selected collaborator is not an active eligible operator for dispositions."
                )
            if actor.get("role") == "manager" and not is_admin:
                scoped = set(await self._team_scope_ids(actor, current_user, conn) or [])
                if target["id"] not in scoped:
                    raise DealWorkflowForbidden(
                        "Managers may only add collaborators within their team scope."
                    )
            current_resp = await self._current_responsibility(conn, deal_id, "dispositions", for_update=True)
            if current_resp and current_resp.get("operator_id") == target["id"]:
                raise DealWorkflowValidation(
                    "The primary disposition owner is already accountable; collaborators are additional named helpers."
                )
            existing = await conn.fetchrow(
                """
                SELECT * FROM deal_collaborators
                WHERE deal_id = $1 AND operator_id = $2 AND role = 'dispositions'
                  AND removed_at IS NULL
                """,
                deal_id,
                target["id"],
            )
            if existing:
                return {"collaborator": dict(existing), "idempotent_replay": True}
            now = _now_iso()
            collab_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_collaborators (
                    id, organization_id, deal_id, lead_id, operator_id, role,
                    added_by_operator_id, created_at
                ) VALUES ($1,$2,$3,$4,$5,'dispositions',$6,$7)
                """,
                collab_id,
                org,
                deal_id,
                deal["lead_id"],
                target["id"],
                actor["id"],
                now,
            )
            row = await conn.fetchrow(
                """
                SELECT c.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name
                FROM deal_collaborators c JOIN operators op ON op.id = c.operator_id
                WHERE c.id = $1
                """,
                collab_id,
            )
            return {"collaborator": dict(row), "idempotent_replay": False}

    async def remove_collaborator(
        self, deal_id: str, operator_id: str, reason: Optional[str], current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            actor = await self._require_actor(conn, current_user)
            deal = await self._fetch_deal(conn, org, deal_id, for_update=True)
            perms, context = await self._load_permissions(conn, actor, current_user, deal)
            is_admin = actor.get("role") == "admin"
            is_manager = actor.get("role") == "manager" and await self._is_manager_in_deal_scope(
                conn, actor, current_user, context, deal
            )
            is_owner = perms.is_disposition_owner
            capability = actor.get("can_manage_dispositions")
            if not is_admin and not (capability and (is_manager or is_owner)):
                raise DealWorkflowForbidden(
                    "Only an authorized disposition owner with capability, or a scoped manager/administrator, may manage collaborators."
                )
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_collaborators
                   SET removed_at = $1, removed_by_operator_id = $2, removal_reason = $3
                 WHERE deal_id = $4 AND operator_id = $5
                   AND role = 'dispositions' AND removed_at IS NULL
                """,
                now,
                actor["id"],
                reason,
                deal_id,
                operator_id,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowNotFound("Active collaborator not found")
            row = await conn.fetchrow(
                """
                SELECT c.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name
                FROM deal_collaborators c JOIN operators op ON op.id = c.operator_id
                WHERE c.deal_id = $1 AND c.operator_id = $2 AND c.role = 'dispositions'
                ORDER BY c.created_at DESC LIMIT 1
                """,
                deal_id,
                operator_id,
            )
            return {"collaborator": dict(row) if row else None}
