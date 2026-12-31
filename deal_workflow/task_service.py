"""
backend/deal_workflow/task_service.py

Phase 5D.5 structured Transaction Coordination tasks and closing readiness.

- Per-deal structured transaction tasks with stable UUID identities (ready for
  5D.6 commitments/calendar integration), type/title/description, accountable
  department and/or representative, due deadline, and pending/completed/
  waived/failed/canceled state.
- Creation, completion, waiver, failure, cancellation, rescheduling,
  reassignment, terminal correction/reopen are authorized, audited in
  append-only deal_task_events (+ canonical deal_events for milestones), and
  concurrency-safe via consistent deal -> task locking + conditional updates.
- Task responsibility, actual performer (completed_by / performed_by) and
  recording actor (task event actor / updated_by) remain distinguishable.
- Closing readiness separates hard blockers (authoritative lifecycle
  prerequisites) from warnings (pending/overdue coordination tasks).
- Completing tasks never establishes closing completion, changes deal stage,
  or creates receipt/revenue records.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import date as date_type, datetime, time, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

from core.db import transaction
from core.feature_flags import phase5d_enabled, phase5e_enabled
from deal_workflow.constants import (
    TASK_OPEN_STATUSES,
    TASK_RESPONSIBLE_DEPARTMENTS,
    TASK_STATUSES,
    TASK_TERMINAL_STATUSES,
    TASK_TYPE_DEFAULT_DEPARTMENT,
    TASK_TYPES,
)
from deal_workflow.readiness import contract_evidence, contract_executed, valid_iso_timestamp
from deal_workflow.schemas import (
    ClosingExceptionRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowForbidden,
    DealWorkflowNotFound,
    DealWorkflowService,
    DealWorkflowValidation,
)
from deals.closing import closing_prerequisites
from deals.ownership import acquisition_owner_sql, effective_task_owner_sql
from deals.permissions import (
    DealPermission,
    can_view_task_evidence,
    has_deal_domain_access,
    permissions_for_scope,
    redact_deal_metadata,
    resolve_deal_scope,
)
from deals.service import (
    _deal_context,
    _insert_deal_event,
    closing_responsibility_state,
)

_OPERATOR_NAME_SQL = (
    "COALESCE(NULLIF(TRIM(COALESCE({a}.first_name, '') || ' ' || "
    "COALESCE({a}.last_name, '')), ''), {a}.username)"
)

TASK_SELECT = f"""
    SELECT t.*,
           {_OPERATOR_NAME_SQL.format(a='rop')} AS responsible_operator_name,
           {_OPERATOR_NAME_SQL.format(a='cop')} AS completed_by_operator_name,
           {_OPERATOR_NAME_SQL.format(a='cbop')} AS created_by_operator_name,
           {_OPERATOR_NAME_SQL.format(a='uop')} AS updated_by_operator_name
      FROM deal_tasks t
      LEFT JOIN operators rop ON rop.id = t.responsible_operator_id
      LEFT JOIN operators cop ON cop.id = t.completed_by_operator_id
      LEFT JOIN operators cbop ON cbop.id = t.created_by_operator_id
      LEFT JOIN operators uop ON uop.id = t.updated_by_operator_id
"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _task_day_bounds(now_dt: datetime, tz_name: str) -> tuple[datetime, datetime]:
    from commitments.service import _local_day_bounds

    return _local_day_bounds(now_dt, tz_name)


def _parse_iso(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _status_rowcount(result: Any) -> int:
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0


async def _effective_task_operator(conn, task: dict) -> Optional[str]:
    if task.get("responsible_operator_id"):
        return task.get("responsible_operator_id")
    task_owner = effective_task_owner_sql("t", "l", "a", "ddr", "tdr")
    row = await conn.fetchrow(
        f"""
        SELECT ({task_owner}) AS operator_id
        FROM deal_tasks t
        JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                       AND l.deleted_at IS NULL
        WHERE t.id = $1
        """,
        task.get("id"),
    )
    return row.get("operator_id") if row else None


async def _emit_task_notification(
    conn,
    *,
    task: dict,
    event_type: str,
    event_id: str,
    actor_operator_id: Optional[str],
    previous_effective_operator_id: Optional[str] = None,
) -> None:
    try:
        from notifications.service import NotificationService

        current_effective = await _effective_task_operator(conn, task)
        exclude = [actor_operator_id] if actor_operator_id else []
        if event_type in ("created", "assigned"):
            notification_event = "transaction_task.assigned"
            title = "Transaction task assigned to you"
            body = f"Task '{task.get('title')}' is assigned to you."
            recipients = [current_effective] if current_effective else []
        elif event_type == "completed":
            notification_event = "transaction_task.completed"
            title = "Transaction task completed"
            body = f"Task '{task.get('title')}' was completed with recorded evidence."
            recipients = [
                x for x in [
                    task.get("created_by_operator_id"),
                    task.get("responsible_operator_id"),
                    previous_effective_operator_id,
                ] if x
            ]
        else:
            notification_event = "transaction_task.updated"
            title = "Transaction task updated"
            body = f"Task '{task.get('title')}' was updated ({event_type})."
            recipients = [
                x for x in [
                    task.get("created_by_operator_id"),
                    task.get("responsible_operator_id"),
                    current_effective,
                    previous_effective_operator_id,
                ] if x
            ]
        recipients = [r for r in recipients if r and r not in exclude]
        if not recipients:
            return
        await NotificationService(conn).emit(
            event_type=notification_event,
            organization_id=task.get("organization_id"),
            title=title,
            body=body,
            entity_type="deal_task",
            entity_id=task.get("id"),
            link=f"/leads/{task.get('lead_id')}?deal={task.get('deal_id')}&task={task.get('id')}",
            recipient_operator_ids=recipients,
            exclude_operator_ids=exclude,
            dedupe_suffix=f"task:{task.get('id')}:{event_id}",
        )
    except Exception:
        import logging
        logging.getLogger("deal_workflow").exception(
            "Phase 5D task notification failed for %s (%s)", task.get("id"), event_type
        )


class TransactionTaskService:
    def __init__(self, db: Any):
        self.db = db
        self.wf = DealWorkflowService(db)

    # ── Load / authorization helpers ─────────────────────────────────────
    async def _load(
        self, conn: Any, current_user: dict, deal_id: str, *, lock: bool = False
    ) -> tuple[dict, dict, Any, dict]:
        actor = await self.wf._require_actor(conn, current_user)
        if (
            current_user.get("organization_id")
            and actor.get("organization_id") != current_user.get("organization_id")
        ):
            raise DealWorkflowForbidden("Your organization context does not match your account.")
        deal = await self.wf._fetch_deal(conn, actor["organization_id"], deal_id, for_update=lock)
        perms, context = await self.wf._load_permissions(conn, actor, current_user, deal)
        if not perms.can_read:
            raise DealWorkflowForbidden("You do not have access to this deal.")
        return actor, deal, perms, context

    async def _timezone_name(self, conn: Any, organization_id: str) -> str:
        from commitments.service import _organization_timezone
        return await _organization_timezone(conn, organization_id)

    def _parse_due_at(self, value: Optional[str], tz_name: str) -> Optional[str]:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        if re.match(r"^\d{4}-\d{2}-\d{2}$", text):
            try:
                d = date_type.fromisoformat(text)
            except ValueError as exc:
                raise DealWorkflowValidation("due_at is not a valid ISO-8601 date/time.") from exc
            local = datetime.combine(d, time(23, 59, 59), tzinfo=ZoneInfo(tz_name))
            return local.astimezone(timezone.utc).isoformat()
        if not valid_iso_timestamp(text):
            raise DealWorkflowValidation("due_at is not a valid ISO-8601 date/time.")
        dt = _parse_iso(text)
        if dt is None:
            raise DealWorkflowValidation("due_at is not a valid ISO-8601 date/time.")
        return dt.isoformat()

    async def _operator_authority(
        self, conn: Any, actor: dict, current_user: dict, deal: dict, context: dict
    ) -> dict[str, Any]:
        is_admin = actor.get("role") == "admin"
        is_scoped_manager = False
        if actor.get("role") == "manager":
            is_scoped_manager = await self.wf._is_manager_in_deal_scope(
                conn, actor, current_user, context, deal
            )
        is_tc_owner = bool(
            context.get("tc_owner_id") == actor.get("id")
            and actor.get("can_coordinate_transactions")
        )
        is_disp_owner = bool(context.get("disposition_owner_id") == actor.get("id"))
        is_disp_collab = bool(actor.get("id") in set(context.get("collaborator_ids") or []))
        is_acq_owner = bool(
            context.get("effective_acquisition_owner_id") == actor.get("id")
        )
        can_manage = bool(is_admin or is_scoped_manager or is_tc_owner)
        can_correct = bool(
            is_admin
            or (
                is_scoped_manager
                and actor.get("can_manage_deal_corrections")
            )
        )
        dept_authority = set()
        if is_acq_owner or is_admin:
            dept_authority.add("acquisitions")
        if (is_disp_owner or is_disp_collab) and actor.get("can_manage_dispositions"):
            dept_authority.add("dispositions")
        if is_tc_owner or is_admin:
            dept_authority.add("transaction_coordination")
        return {
            "is_admin": is_admin,
            "is_scoped_manager": is_scoped_manager,
            "is_tc_owner": is_tc_owner,
            "is_disp_owner": is_disp_owner,
            "is_disp_collab": is_disp_collab,
            "is_acq_owner": is_acq_owner,
            "can_manage": can_manage,
            "can_correct": can_correct,
            "department_authority": dept_authority,
        }

    async def _validate_operator(
        self, conn: Any, organization_id: str, operator_id: str, field: str = "operator"
    ) -> dict:
        op = await self.wf._fetch_operator(conn, operator_id)
        if (
            not op
            or op.get("organization_id") != organization_id
            or not self.wf._is_active_operator(op, organization_id)
        ):
            raise DealWorkflowValidation(
                f"{field} must be an active eligible operator in this organization."
            )
        return op

    async def _fetch_task(
        self, conn: Any, organization_id: str, deal_id: str, task_id: str, *, for_update: bool = False
    ) -> dict:
        lock = " FOR UPDATE OF t" if for_update else ""
        row = await conn.fetchrow(
            TASK_SELECT + f" WHERE t.id = $1 AND t.deal_id = $2 AND t.organization_id = $3{lock}",
            task_id, deal_id, organization_id,
        )
        if not row:
            raise DealWorkflowNotFound("Transaction task not found.")
        return dict(row)

    def _task_permission_flags(
        self, authority: Optional[dict], task: dict, actor_id: Optional[str]
    ) -> Optional[dict]:
        if not authority:
            return None
        can_manage = bool(authority.get("can_manage"))
        dept_auth = set(authority.get("department_authority") or [])
        dept = task.get("responsible_department")
        assigned_self = bool(actor_id and task.get("responsible_operator_id") == actor_id)
        dept_authorized = bool(dept and dept in dept_auth)
        can_operate = bool(can_manage or dept_authorized or assigned_self)
        return {
            "can_update": can_operate,
            "can_complete": can_operate,
            "can_reassign": bool(can_manage or (dept and dept in dept_auth)),
            "can_correct": bool(authority.get("can_correct")),
        }

    def _task_public(
        self, row: dict, *, now_dt: Optional[datetime] = None, tz_name: Optional[str] = None,
        authority: Optional[dict] = None, actor_id: Optional[str] = None,
        perms: Optional[DealPermission] = None,
    ) -> dict:
        now_dt = now_dt or datetime.now(timezone.utc)
        due_dt = _parse_iso(row.get("due_at"))
        overdue = bool(
            row.get("status") in TASK_OPEN_STATUSES and due_dt is not None and due_dt < now_dt
        )
        metadata = None
        if row.get("metadata_json"):
            try:
                metadata = json.loads(row["metadata_json"])
            except Exception:
                metadata = None
        if perms is not None:
            metadata = redact_deal_metadata(metadata, perms)
        can_financial = can_view_task_evidence(perms)
        completion_evidence = (
            row.get("completion_evidence") if can_financial else None
        )
        completion_notes = row.get("completion_notes") if can_financial else None
        return {
            "id": row.get("id"),
            "deal_id": row.get("deal_id"),
            "lead_id": row.get("lead_id"),
            "task_type": row.get("task_type"),
            "title": row.get("title"),
            "description": row.get("description"),
            "responsible_department": row.get("responsible_department"),
            "responsible_operator_id": row.get("responsible_operator_id"),
            "responsible_operator_name": row.get("responsible_operator_name"),
            "due_at": row.get("due_at"),
            "status": row.get("status"),
            "completion_evidence": completion_evidence,
            "completion_notes": completion_notes,
            "completed_at": row.get("completed_at"),
            "completed_by_operator_id": row.get("completed_by_operator_id"),
            "completed_by_operator_name": row.get("completed_by_operator_name"),
            "created_by_operator_id": row.get("created_by_operator_id"),
            "created_by_operator_name": row.get("created_by_operator_name"),
            "updated_by_operator_id": row.get("updated_by_operator_id"),
            "updated_by_operator_name": row.get("updated_by_operator_name"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "is_overdue": overdue,
            "organization_timezone": tz_name,
            "metadata": metadata,
            "permissions": self._task_permission_flags(authority, row, actor_id),
        }

    async def _event_public(
        self,
        conn: Any,
        organization_id: str,
        task_id: str,
        perms: Optional[DealPermission] = None,
    ) -> list[dict]:
        rows = await conn.fetch(
            """
            SELECT e.*, {name} AS actor_operator_name
            FROM deal_task_events e
            LEFT JOIN operators op ON op.id = e.actor_operator_id
            WHERE e.task_id = $1 AND e.organization_id = $2
            ORDER BY e.created_at ASC, e.id ASC
            """.format(name=_OPERATOR_NAME_SQL.format(a="op")),
            task_id, organization_id,
        )
        events = []
        for row in rows:
            item = dict(row)
            try:
                metadata = json.loads(item.pop("metadata_json") or "{}")
            except Exception:
                metadata = {}
            if perms is not None:
                metadata = redact_deal_metadata(metadata, perms)
                if not can_view_task_evidence(perms):
                    item["reason"] = None
            item["metadata"] = metadata
            events.append(item)
        return events

    async def _insert_task_event(
        self, conn: Any, *, task: dict, event_type: str, actor_id: Optional[str],
        from_status: Optional[str], to_status: Optional[str], reason: Optional[str],
        metadata: Optional[dict], now: str,
    ) -> str:
        event_id = str(uuid.uuid4())
        await conn.execute(
            """
            INSERT INTO deal_task_events (
                id, organization_id, task_id, deal_id, event_type,
                actor_operator_id, from_status, to_status, reason,
                metadata_json, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
            """,
            event_id, task["organization_id"], task["id"], task["deal_id"],
            event_type, actor_id, from_status, to_status, reason,
            json.dumps(metadata or {}, sort_keys=True, default=str), now,
        )
        return event_id

    async def _list_tasks_rows(self, conn: Any, organization_id: str, deal_id: str) -> list[dict]:
        rows = await conn.fetch(
            TASK_SELECT + """
            WHERE t.deal_id = $1 AND t.organization_id = $2
            ORDER BY CASE WHEN t.status = 'pending' THEN 0 ELSE 1 END,
                     t.due_at NULLS LAST, t.created_at ASC
            """,
            deal_id, organization_id,
        )
        return [dict(r) for r in rows]

    def _permission_flags(self, authority: dict[str, Any]) -> dict[str, Any]:
        return {
            "can_manage_tasks": authority["can_manage"],
            "can_correct_tasks": authority["can_correct"],
            "can_create_task": True,
            "department_authority": sorted(authority["department_authority"]),
            "is_tc_owner": authority["is_tc_owner"],
            "is_dispositions_owner": authority["is_disp_owner"],
            "is_acquisitions_owner": authority["is_acq_owner"],
        }

    async def _eligible_operators(self, conn: Any, organization_id: str) -> list[dict]:
        rows = await conn.fetch(
            f"""
            SELECT op.id, {_OPERATOR_NAME_SQL.format(a='op')} AS display_name,
                   op.role, op.is_active, op.deleted_at,
                   op.training_required, op.training_qualified_at,
                   op.training_requalification_required
            FROM operators op
            WHERE op.organization_id = $1
              AND op.deleted_at IS NULL AND op.is_active = 1
            ORDER BY display_name
            """,
            organization_id,
        )
        result = []
        for row in rows:
            if self.wf._is_active_operator(dict(row), organization_id):
                result.append({
                    "id": row["id"], "display_name": row["display_name"], "role": row["role"],
                })
        return result

    # ── Task list / detail ───────────────────────────────────────────────
    async def get_tasks(self, deal_id: str, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            authority = await self._operator_authority(conn, actor, current_user, deal, context)
            tz_name = await self._timezone_name(conn, deal["organization_id"])
            now_dt = datetime.now(timezone.utc)
            rows = await self._list_tasks_rows(conn, deal["organization_id"], deal_id)
            tasks = [self._task_public(r, now_dt=now_dt, tz_name=tz_name, authority=authority, actor_id=actor['id'], perms=perms) for r in rows]
            counts = {status: 0 for status in TASK_STATUSES}
            for task in tasks:
                if task["status"] in counts:
                    counts[task["status"]] += 1
            counts["total"] = len(tasks)
            counts["overdue"] = sum(1 for t in tasks if t["is_overdue"])
            closing_state = await closing_responsibility_state(conn, deal)
            return {
                "deal_id": deal["id"],
                "lead_id": deal["lead_id"],
                "organization_id": deal["organization_id"],
                "organization_timezone": tz_name,
                "server_time": now_dt.isoformat(),
                "tasks": tasks,
                "items": tasks,
                "counts": counts,
                "closing_responsibility": closing_state,
                "permissions": self._permission_flags(authority),
                "eligible_operators": (
                    await self._eligible_operators(conn, deal["organization_id"])
                    if authority["can_manage"] else []
                ),
                "task_types": list(TASK_TYPES),
                "responsible_departments": list(TASK_RESPONSIBLE_DEPARTMENTS),
            }

    async def _task_permissions_by_deal(
        self,
        conn: Any,
        actor: dict,
        current_user: dict,
        deal_ids: list[str],
        *,
        scope: Optional[dict] = None,
    ) -> dict[str, DealPermission]:
        if not deal_ids:
            return {}
        if scope is None:
            scope = await resolve_deal_scope(
                conn, self.wf._scope_user(actor, current_user)
            )
        use_canonical = phase5e_enabled() and phase5d_enabled()
        if use_canonical:
            task_resp_sql = effective_task_owner_sql(
                "t", "l3", "a3", "ddr", "tdr"
            )
        else:
            task_resp_sql = "t.responsible_operator_id"
        acquisition_owner = acquisition_owner_sql("l", "a")
        rows = await conn.fetch(
            f"""
            SELECT d.id AS deal_id,
                   l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner} AS effective_acquisition_owner_id,
                   d.created_by_operator_id,
                   d.updated_by_operator_id,
                   d.closing_coordinator_operator_id,
                   b.assigned_representative_id AS assignment_buyer_owner_id,
                   ARRAY(
                       SELECT DISTINCT rc.operator_id
                       FROM relationship_contributions rc
                       WHERE rc.organization_id = l.organization_id
                         AND (
                             rc.lead_id = l.id
                             OR (rc.entity_type = 'deal' AND rc.entity_id = d.id)
                         )
                   ) AS contributor_ids,
                   ARRAY(
                       SELECT DISTINCT e.created_by_operator_id
                       FROM deal_buyer_engagements e
                       WHERE e.deal_id = d.id AND e.created_by_operator_id IS NOT NULL
                       UNION
                       SELECT DISTINCT e.updated_by_operator_id
                       FROM deal_buyer_engagements e
                       WHERE e.deal_id = d.id AND e.updated_by_operator_id IS NOT NULL
                   ) AS engagement_creator_ids,
                   ARRAY(
                       SELECT DISTINCT COALESCE(de.performed_by_operator_id, de.actor_operator_id)
                       FROM deal_events de
                       WHERE de.deal_id = d.id
                         AND de.event_type IN ('assignment_signed', 'closed')
                         AND COALESCE(de.performed_by_operator_id, de.actor_operator_id) IS NOT NULL
                   ) AS assignment_performer_ids,
                   ARRAY(
                       SELECT DISTINCT {task_resp_sql}
                       FROM deal_tasks t
                       JOIN leads l3
                         ON l3.id = t.lead_id
                        AND l3.organization_id = t.organization_id
                        AND l3.deleted_at IS NULL
                       WHERE t.deal_id = d.id
                         AND ({task_resp_sql}) IS NOT NULL
                   ) AS task_responsible_ids,
                   (SELECT operator_id FROM deal_responsibilities dr
                     WHERE dr.deal_id = d.id AND dr.department = 'dispositions' LIMIT 1) AS disposition_owner_id,
                   (SELECT operator_id FROM deal_responsibilities dr
                     WHERE dr.deal_id = d.id AND dr.department = 'transaction_coordination' LIMIT 1) AS tc_owner_id,
                   COALESCE(
                       (SELECT ARRAY_AGG(dc.operator_id) FROM deal_collaborators dc
                         WHERE dc.deal_id = d.id AND dc.removed_at IS NULL),
                       ARRAY[]::TEXT[]
                   ) AS collaborator_ids
            FROM deals d
            JOIN leads l ON l.id = d.lead_id AND l.organization_id = d.organization_id
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
            WHERE d.organization_id = $1 AND d.id = ANY($2::TEXT[])
            """,
            actor["organization_id"],
            deal_ids,
        )
        result: dict[str, DealPermission] = {}
        for raw in rows:
            r = dict(raw)
            context = {
                "lead_owner_id": r.get("lead_owner_id"),
                "lead_opportunity_owner_id": r.get("lead_opportunity_owner_id"),
                "effective_acquisition_owner_id": r.get("effective_acquisition_owner_id"),
                "created_by_operator_id": r.get("created_by_operator_id"),
                "updated_by_operator_id": r.get("updated_by_operator_id"),
                "closing_coordinator_operator_id": r.get("closing_coordinator_operator_id"),
                "assignment_buyer_owner_id": r.get("assignment_buyer_owner_id"),
                "contributor_ids": r.get("contributor_ids") or [],
                "engagement_creator_ids": r.get("engagement_creator_ids") or [],
                "assignment_performer_ids": r.get("assignment_performer_ids") or [],
                "disposition_owner_id": r.get("disposition_owner_id"),
                "tc_owner_id": r.get("tc_owner_id"),
                "collaborator_ids": r.get("collaborator_ids") or [],
                "task_responsible_ids": r.get("task_responsible_ids") or [],
            }
            result[r["deal_id"]] = permissions_for_scope(scope, context)
        return result

    async def list_tasks(
        self,
        current_user: dict,
        *,
        status_filter: Optional[str] = "open",
        department: Optional[str] = None,
        scope_mode: str = "mine",
        page: int = 1,
        per_page: int = 25,
    ) -> dict:
        status_filter = (status_filter or "open").strip().lower()
        allowed_statuses = set(TASK_STATUSES) | {
            "open",
            "overdue",
            "due_today",
            "upcoming",
            "all",
        }
        if status_filter not in allowed_statuses:
            raise DealWorkflowValidation("Unknown task status filter.")
        if department is not None:
            department = str(department).strip().lower()
            if department not in TASK_RESPONSIBLE_DEPARTMENTS:
                raise DealWorkflowValidation("Unknown responsible department filter.")
        if scope_mode not in ("mine", "team", "company"):
            raise DealWorkflowValidation("Unknown task scope filter.")
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))

        async with transaction(self.db) as conn:
            actor = await self.wf._require_actor(conn, current_user)
            actor_id = actor["id"]
            organization_id = actor["organization_id"]
            role = actor.get("role")

            owner_ids: Optional[list[str]] = None
            scope: Optional[dict] = None
            if scope_mode == "team":
                if role != "manager":
                    raise DealWorkflowForbidden(
                        "Team task scope is available to managers."
                    )
                scope = await resolve_deal_scope(
                    conn, self.wf._scope_user(actor, current_user)
                )
                if not has_deal_domain_access(scope):
                    raise DealWorkflowForbidden(
                        "Team task scope requires deal-domain access."
                    )
                owner_ids = list(scope.get("scope_ids") or [])
            elif scope_mode == "company" and role != "admin":
                raise DealWorkflowForbidden(
                    "Company task scope is available to administrators."
                )

            tz_name = await self._timezone_name(conn, organization_id)
            now_dt = datetime.now(timezone.utc)
            day_start, day_end = _task_day_bounds(now_dt, tz_name)
            now_iso = now_dt.isoformat()
            day_start_iso = day_start.isoformat()
            day_end_iso = day_end.isoformat()

            task_owner = effective_task_owner_sql("t", "l", "a", "ddr", "tdr")
            base_params: list[Any] = [organization_id]
            where = ["t.organization_id = $1"]
            if scope_mode == "mine":
                base_params.append(actor_id)
                where.append(f"({task_owner}) = ${len(base_params)}")
            elif scope_mode == "team":
                base_params.append(owner_ids or [])
                where.append(
                    f"({task_owner}) = ANY(${len(base_params)}::TEXT[])"
                )
            if department:
                base_params.append(department)
                where.append(f"t.responsible_department = ${len(base_params)}")

            cte = f"""
                WITH scoped_tasks AS (
                    SELECT t.*,
                           d.stage AS deal_stage,
                           d.transaction_type,
                           l.address AS lead_address,
                           l.city AS lead_city,
                           l.state AS lead_state,
                           ({task_owner}) AS effective_responsible_operator_id,
                           {_OPERATOR_NAME_SQL.format(a='eop')}
                               AS effective_responsible_operator_name,
                           {_OPERATOR_NAME_SQL.format(a='rop')}
                               AS responsible_operator_name
                    FROM deal_tasks t
                    JOIN deals d
                      ON d.id = t.deal_id AND d.organization_id = t.organization_id
                    JOIN leads l
                      ON l.id = t.lead_id AND l.organization_id = t.organization_id
                     AND l.deleted_at IS NULL
                    LEFT JOIN agents a
                      ON a.id = l.agent_id AND a.deleted_at IS NULL
                    LEFT JOIN deal_responsibilities ddr
                      ON ddr.deal_id = t.deal_id AND ddr.department = 'dispositions'
                    LEFT JOIN deal_responsibilities tdr
                      ON tdr.deal_id = t.deal_id
                     AND tdr.department = 'transaction_coordination'
                    LEFT JOIN operators eop ON eop.id = ({task_owner})
                    LEFT JOIN operators rop ON rop.id = t.responsible_operator_id
                    WHERE {' AND '.join(where)}
                )
            """
            count_params = [*base_params, now_dt, day_start, day_end]
            now_param = len(base_params) + 1
            day_start_param = len(base_params) + 2
            day_end_param = len(base_params) + 3
            count_row = await conn.fetchrow(
                f"""
                {cte}
                SELECT COUNT(*) AS all_total,
                       COUNT(*) FILTER (WHERE status = 'pending') AS pending,
                       COUNT(*) FILTER (WHERE status = 'completed') AS completed,
                       COUNT(*) FILTER (WHERE status = 'waived') AS waived,
                       COUNT(*) FILTER (WHERE status = 'failed') AS failed,
                       COUNT(*) FILTER (WHERE status = 'canceled') AS canceled,
                       COUNT(*) FILTER (
                           WHERE status = 'pending'
                             AND NULLIF(due_at, '')::TIMESTAMPTZ < ${now_param}
                       ) AS overdue,
                       COUNT(*) FILTER (
                           WHERE status = 'pending'
                             AND NULLIF(due_at, '')::TIMESTAMPTZ >= ${day_start_param}
                             AND NULLIF(due_at, '')::TIMESTAMPTZ < ${day_end_param}
                       ) AS due_today,
                       COUNT(*) FILTER (
                           WHERE status = 'pending'
                             AND NULLIF(due_at, '')::TIMESTAMPTZ >= ${now_param}
                       ) AS upcoming
                FROM scoped_tasks
                """,
                *count_params,
            )
            counts_raw = dict(count_row) if count_row else {}
            counts = {
                "all": int(counts_raw.get("all_total") or 0),
                "pending": int(counts_raw.get("pending") or 0),
                "completed": int(counts_raw.get("completed") or 0),
                "waived": int(counts_raw.get("waived") or 0),
                "failed": int(counts_raw.get("failed") or 0),
                "canceled": int(counts_raw.get("canceled") or 0),
                "overdue": int(counts_raw.get("overdue") or 0),
                "due_today": int(counts_raw.get("due_today") or 0),
                "upcoming": int(counts_raw.get("upcoming") or 0),
            }
            if status_filter == "all":
                total = counts["all"]
            elif status_filter in ("open", "pending"):
                total = counts["pending"]
            else:
                total = counts[status_filter]

            item_params = list(base_params)
            status_where = ""
            if status_filter in ("open", "pending"):
                status_where = "WHERE status = 'pending'"
            elif status_filter in TASK_STATUSES:
                item_params.append(status_filter)
                status_where = f"WHERE status = ${len(item_params)}"
            elif status_filter == "overdue":
                item_params.append(now_dt)
                status_where = (
                    "WHERE status = 'pending' "
                    f"AND NULLIF(due_at, '')::TIMESTAMPTZ < ${len(item_params)}"
                )
            elif status_filter == "due_today":
                item_params.extend([day_start, day_end])
                status_where = (
                    "WHERE status = 'pending' "
                    f"AND NULLIF(due_at, '')::TIMESTAMPTZ >= ${len(item_params) - 1} "
                    f"AND NULLIF(due_at, '')::TIMESTAMPTZ < ${len(item_params)}"
                )
            elif status_filter == "upcoming":
                item_params.append(now_dt)
                status_where = (
                    "WHERE status = 'pending' "
                    f"AND NULLIF(due_at, '')::TIMESTAMPTZ >= ${len(item_params)}"
                )
            limit_param = len(item_params) + 1
            offset_param = len(item_params) + 2
            rows = await conn.fetch(
                f"""
                {cte}
                SELECT * FROM scoped_tasks
                {status_where}
                ORDER BY
                    CASE WHEN status = 'pending' THEN 0 ELSE 1 END,
                    CASE WHEN due_at IS NULL OR due_at = '' THEN 1 ELSE 0 END,
                    NULLIF(due_at, '')::TIMESTAMPTZ ASC NULLS LAST,
                    created_at DESC,
                    id DESC
                LIMIT ${limit_param} OFFSET ${offset_param}
                """,
                *item_params,
                per_page,
                (page - 1) * per_page,
            )
            tasks = []
            page_deal_ids = sorted({
                str(raw.get("deal_id"))
                for raw in rows
                if raw.get("deal_id")
            })
            perms_by_deal = await self._task_permissions_by_deal(
                conn, actor, current_user, page_deal_ids, scope=scope
            )
            for raw in rows:
                row = dict(raw)
                due_dt = _parse_iso(row.get("due_at"))
                overdue = bool(
                    row.get("status") in TASK_OPEN_STATUSES
                    and due_dt is not None
                    and due_dt < now_dt
                )
                task_id = row.get("id")
                deal_id = row.get("deal_id")
                lead_id = row.get("lead_id")
                effective_operator_id = row.get("effective_responsible_operator_id")
                deal_perms = perms_by_deal.get(str(deal_id)) if deal_id else None
                can_financial = bool(
                    deal_perms and can_view_task_evidence(deal_perms)
                )
                tasks.append({
                    "id": task_id,
                    "deal_id": deal_id,
                    "lead_id": lead_id,
                    "task_type": row.get("task_type"),
                    "title": row.get("title"),
                    "description": row.get("description"),
                    "responsible_department": row.get("responsible_department"),
                    "responsible_operator_id": row.get("responsible_operator_id"),
                    "responsible_operator_name": row.get("responsible_operator_name"),
                    "effective_responsible_operator_id": effective_operator_id,
                    "effective_responsible_operator_name": row.get(
                        "effective_responsible_operator_name"
                    ),
                    "due_at": row.get("due_at"),
                    "status": row.get("status"),
                    "is_overdue": overdue,
                    "completion_evidence": (
                        row.get("completion_evidence") if can_financial else None
                    ),
                    "completion_notes": (
                        row.get("completion_notes") if can_financial else None
                    ),
                    "completed_at": row.get("completed_at"),
                    "completed_by_operator_id": row.get("completed_by_operator_id"),
                    "waived_at": row.get("waived_at"),
                    "waived_by_operator_id": row.get("waived_by_operator_id"),
                    "waiver_reason": (
                        row.get("waiver_reason") if can_financial else None
                    ),
                    "failed_at": row.get("failed_at"),
                    "canceled_at": row.get("canceled_at"),
                    "created_at": row.get("created_at"),
                    "updated_at": row.get("updated_at"),
                    "deal_stage": row.get("deal_stage"),
                    "transaction_type": row.get("transaction_type"),
                    "lead_address": row.get("lead_address"),
                    "lead_city": row.get("lead_city"),
                    "lead_state": row.get("lead_state"),
                    "is_responsible": str(effective_operator_id or "") == str(actor_id),
                    "href": f"/leads/{lead_id}?deal={deal_id}&task={task_id}",
                })
            return {
                "tasks": tasks,
                "total": total,
                "page": page,
                "per_page": per_page,
                "pages": max(1, (total + per_page - 1) // per_page),
                "scope": scope_mode,
                "status": status_filter,
                "department": department,
                "organization_timezone": tz_name,
                "server_time": now_iso,
                "counts": counts,
            }

    async def get_task(self, deal_id: str, task_id: str, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            authority = await self._operator_authority(conn, actor, current_user, deal, context)
            tz_name = await self._timezone_name(conn, deal["organization_id"])
            row = await self._fetch_task(conn, deal["organization_id"], deal_id, task_id)
            return {
                "task": self._task_public(row, tz_name=tz_name, authority=authority, actor_id=actor["id"], perms=perms),
                "events": await self._event_public(conn, deal["organization_id"], task_id, perms=perms),
                "permissions": self._permission_flags(authority),
                "organization_timezone": tz_name,
            }

    # ── Task creation ────────────────────────────────────────────────────
    async def create_task(self, deal_id: str, data: TaskCreateRequest, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            authority = await self._operator_authority(conn, actor, current_user, deal, context)
            task_type = str(data.task_type or "").strip()
            if task_type not in TASK_TYPES:
                raise DealWorkflowValidation("Unknown transaction task type.")
            dept = data.responsible_department or TASK_TYPE_DEFAULT_DEPARTMENT.get(task_type)
            if dept is not None and dept not in TASK_RESPONSIBLE_DEPARTMENTS:
                raise DealWorkflowValidation("Unknown responsible department.")
            responsible_operator_id = data.responsible_operator_id or None
            if responsible_operator_id:
                await self._validate_operator(
                    conn, deal["organization_id"], responsible_operator_id, "Responsible operator"
                )
            if not dept and not responsible_operator_id:
                raise DealWorkflowValidation(
                    "A task must have an accountable responsible department and/or responsible operator."
                )
            allowed = bool(
                authority["can_manage"]
                or (dept and dept in authority["department_authority"])
                or (responsible_operator_id and responsible_operator_id == actor["id"])
            )
            if not allowed:
                raise DealWorkflowForbidden(
                    "You may only create tasks for your accountable department, yourself, "
                    "or when authorized to coordinate the transaction."
                )
            if dept == "transaction_coordination" and not (
                authority["is_tc_owner"] or authority["can_manage"]
            ) and responsible_operator_id != actor["id"]:
                raise DealWorkflowForbidden(
                    "Creating Transaction Coordination tasks for others requires TC ownership/coordination authority."
                )
            tz_name = await self._timezone_name(conn, deal["organization_id"])
            due_at = self._parse_due_at(data.due_at, tz_name)
            now = _now_iso()
            task_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO deal_tasks (
                    id, organization_id, deal_id, lead_id, task_type, title, description,
                    responsible_department, responsible_operator_id, due_at, status,
                    created_by_operator_id, updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'pending',$11,$11,$12,$12)
                """,
                task_id, deal["organization_id"], deal_id, deal["lead_id"], task_type,
                data.title.strip(), (data.description or "").strip() or None,
                dept, responsible_operator_id, due_at, actor["id"], now,
            )
            task = await self._fetch_task(conn, deal["organization_id"], deal_id, task_id)
            created_event_id = await self._insert_task_event(
                conn, task=task, event_type="created", actor_id=actor["id"],
                from_status=None, to_status="pending", reason=None,
                metadata={
                    "task_type": task_type,
                    "responsible_department": dept,
                    "responsible_operator_id": responsible_operator_id,
                    "due_at": due_at,
                },
                now=now,
            )
            await _emit_task_notification(
                conn, task=task, event_type="created", event_id=created_event_id,
                actor_operator_id=actor["id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="task_created",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=deal.get("assignment_buyer_id"),
                occurred_at=now,
                notes=task.get("title"),
                metadata={
                    "task_id": task_id,
                    "task_type": task_type,
                    "responsible_department": dept,
                    "responsible_operator_id": responsible_operator_id,
                    "due_at": due_at,
                },
            )
            tz_name = await self._timezone_name(conn, deal["organization_id"])
            return {
                "task": self._task_public(task, tz_name=tz_name, authority=authority, actor_id=actor["id"], perms=perms),
                "events": await self._event_public(conn, deal["organization_id"], task_id, perms=perms),
                "permissions": self._permission_flags(authority),
                "organization_timezone": tz_name,
            }

    # ── Task update / lifecycle actions ──────────────────────────────────
    async def update_task(
        self, deal_id: str, task_id: str, data: TaskUpdateRequest, current_user: dict
    ) -> dict:
        fields = data.model_dump(exclude_unset=True)
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            authority = await self._operator_authority(conn, actor, current_user, deal, context)
            task = await self._fetch_task(
                conn, deal["organization_id"], deal_id, task_id, for_update=True
            )
            old_status = task["status"]
            old_dept = task.get("responsible_department")
            old_resp = task.get("responsible_operator_id")
            old_due = task.get("due_at")
            old_title = task.get("title")
            old_description = task.get("description")

            can_manage = authority["can_manage"]
            can_correct = authority["can_correct"]
            dept_auth = authority["department_authority"]
            assigned_self = old_resp == actor["id"]
            dept_authorized = bool(old_dept and old_dept in dept_auth)
            can_operate = bool(can_manage or dept_authorized or assigned_self)
            if not can_operate:
                raise DealWorkflowForbidden(
                    "You are not authorized to update this transaction task."
                )

            reason = (fields.get("reason") or "").strip() or None
            updates: dict[str, Any] = {}
            metadata: dict[str, Any] = {}
            event_type = "updated"

            # Basic fields
            if "title" in fields:
                title = str(fields.get("title") or "").strip()
                if not title:
                    raise DealWorkflowValidation("Task title is required.")
                if title != old_title:
                    updates["title"] = title
                    metadata["title"] = {"from": old_title, "to": title}
            if "description" in fields:
                desc = str(fields.get("description") or "").strip() or None
                if desc != old_description:
                    updates["description"] = desc
                    metadata["description_changed"] = True

            # Responsible department / operator reassignment
            new_dept = old_dept
            if "responsible_department" in fields:
                raw_dept = fields.get("responsible_department")
                if raw_dept not in (None, "") and raw_dept not in TASK_RESPONSIBLE_DEPARTMENTS:
                    raise DealWorkflowValidation("Unknown responsible department.")
                new_dept = raw_dept or None
            requested_operator = old_resp
            operator_key_present = "responsible_operator_id" in fields
            if operator_key_present:
                requested_operator = fields.get("responsible_operator_id") or None
            dept_changed = bool("responsible_department" in fields and new_dept != old_dept)
            operator_changed = bool(operator_key_present and requested_operator != old_resp)
            if dept_changed or operator_changed:
                if not can_manage:
                    # Same-department owner authority may reassign within the department.
                    if old_dept and old_dept == new_dept and old_dept in dept_auth:
                        pass
                    else:
                        raise DealWorkflowForbidden(
                            "Reassigning a task across departments or outside your accountability requires TC/management authority."
                        )
                if not reason:
                    raise DealWorkflowValidation("A reason is required to reassign a task.")
                if requested_operator:
                    await self._validate_operator(
                        conn, deal["organization_id"], requested_operator, "Responsible operator"
                    )
                if not new_dept and not requested_operator:
                    raise DealWorkflowValidation(
                        "A task must retain an accountable responsible department and/or operator."
                    )
                if old_status in TASK_TERMINAL_STATUSES and not can_correct:
                    raise DealWorkflowForbidden(
                        "Reassigning a terminal task requires authorized correction authority."
                    )
                if old_status in TASK_TERMINAL_STATUSES and not reason:
                    raise DealWorkflowValidation("A correction reason is required for terminal tasks.")
                updates["responsible_department"] = new_dept
                updates["responsible_operator_id"] = requested_operator
                metadata["assignment"] = {
                    "from_department": old_dept,
                    "to_department": new_dept,
                    "from_operator_id": old_resp,
                    "to_operator_id": requested_operator,
                }

            # Due date / rescheduling
            tz_name = await self._timezone_name(conn, deal["organization_id"])
            if "due_at" in fields:
                new_due = self._parse_due_at(fields.get("due_at"), tz_name)
                if new_due != old_due:
                    if old_status in TASK_TERMINAL_STATUSES and not can_correct:
                        raise DealWorkflowForbidden(
                            "Rescheduling a terminal task requires authorized correction authority."
                        )
                    updates["due_at"] = new_due
                    metadata["due_at"] = {"from": old_due, "to": new_due}

            # Completion evidence/notes updates
            completion_evidence = task.get("completion_evidence")
            completion_notes = task.get("completion_notes")
            if "completion_evidence" in fields:
                completion_evidence = str(fields.get("completion_evidence") or "").strip() or None
            if "completion_notes" in fields:
                completion_notes = str(fields.get("completion_notes") or "").strip() or None

            new_status = fields.get("status") or old_status
            if new_status not in TASK_STATUSES:
                raise DealWorkflowValidation("Unknown task status.")
            status_changed = new_status != old_status
            performed_by_actor_param = fields.get("performed_by_operator_id") or None
            performed_by_id = performed_by_actor_param or actor["id"]

            if status_changed:
                if old_status in TASK_TERMINAL_STATUSES and new_status != "pending":
                    raise DealWorkflowConflict(
                        "A terminal task must be reopened (pending) before another terminal outcome."
                    )
                if old_status in TASK_TERMINAL_STATUSES and new_status == "pending":
                    if not can_correct:
                        raise DealWorkflowForbidden(
                            "Reopening a terminal task requires authorized correction authority."
                        )
                    if not reason:
                        raise DealWorkflowValidation("A reason is required to reopen a task.")
                    updates["completed_at"] = None
                    updates["completed_by_operator_id"] = None
                    updates["completion_evidence"] = None
                    updates["completion_notes"] = None
                    metadata["reopened_from"] = {
                        "status": old_status,
                        "completed_at": task.get("completed_at"),
                        "completed_by_operator_id": task.get("completed_by_operator_id"),
                        "completion_evidence": task.get("completion_evidence"),
                        "completion_notes": task.get("completion_notes"),
                    }
                    completion_evidence = None
                    completion_notes = None
                else:
                    if performed_by_actor_param:
                        await self._validate_operator(
                            conn, deal["organization_id"], performed_by_actor_param,
                            "Performed-by operator",
                        )
                        if performed_by_actor_param != actor["id"] and not can_manage:
                            raise DealWorkflowForbidden(
                                "Crediting a different actual performer requires TC/management authority."
                            )
                    if new_status == "completed":
                        if not completion_evidence:
                            raise DealWorkflowValidation(
                                "Completion evidence is required to complete a transaction task."
                            )
                        if task.get("task_type") == "closing_completion":
                            closing_state = await closing_responsibility_state(conn, deal)
                            if not closing_state["accounted"]:
                                raise DealWorkflowConflict(
                                    "Closing responsibility must be accepted/authorized for Transaction Coordination "
                                    "or an audited authorized exception recorded before closing completion."
                                )
                        updates["completed_at"] = _now_iso()
                        updates["completed_by_operator_id"] = performed_by_id
                    elif new_status in ("waived", "failed", "canceled"):
                        if not reason:
                            raise DealWorkflowValidation(
                                f"A reason is required to mark a task {new_status}."
                            )
                        updates["completed_at"] = _now_iso()
                        updates["completed_by_operator_id"] = performed_by_id
                    # Store evidence/notes changes in the same transaction.
                    if "completion_evidence" in fields:
                        updates["completion_evidence"] = completion_evidence
                    if "completion_notes" in fields:
                        updates["completion_notes"] = completion_notes
                    metadata["performed_by_operator_id"] = performed_by_id
                    metadata["recording_actor_operator_id"] = actor["id"]
                    if completion_evidence:
                        metadata["completion_evidence"] = completion_evidence
            else:
                # Non-status updates
                if old_status in TASK_TERMINAL_STATUSES:
                    if not can_correct:
                        raise DealWorkflowForbidden(
                            "Editing a terminal task requires authorized correction authority."
                        )
                    if not reason:
                        raise DealWorkflowValidation(
                            "A correction reason is required when editing a terminal task."
                        )
                if "completion_evidence" in fields or "completion_notes" in fields:
                    if old_status not in TASK_TERMINAL_STATUSES:
                        raise DealWorkflowValidation(
                            "Completion evidence/notes can only be set when completing a task."
                        )
                    if "completion_evidence" in fields:
                        updates["completion_evidence"] = completion_evidence
                    if "completion_notes" in fields:
                        updates["completion_notes"] = completion_notes

            changed_keys = set(updates.keys())
            if not changed_keys and not status_changed:
                # No-op update still returns current state without audit noise.
                return {
                    "task": self._task_public(task, tz_name=tz_name, authority=authority, actor_id=actor["id"], perms=perms),
                    "events": await self._event_public(conn, deal["organization_id"], task_id, perms=perms),
                    "permissions": self._permission_flags(authority),
                    "organization_timezone": tz_name,
                }

            # Determine audit event type.
            if status_changed:
                event_type = {
                    "completed": "completed",
                    "waived": "waived",
                    "failed": "failed",
                    "canceled": "canceled",
                    "pending": "reopened",
                }.get(new_status, "updated")
            elif any(k in changed_keys for k in ("responsible_department", "responsible_operator_id")):
                event_type = "assigned"
            elif "due_at" in changed_keys:
                event_type = "rescheduled"

            if status_changed:
                updates["status"] = new_status
            updates["updated_by_operator_id"] = actor["id"]
            updates["updated_at"] = _now_iso()

            now_updated = _now_iso()
            updated = await conn.execute(
                """
                UPDATE deal_tasks
                   SET title = $1,
                       description = $2,
                       responsible_department = $3,
                       responsible_operator_id = $4,
                       due_at = $5,
                       status = $6,
                       completion_evidence = $7,
                       completion_notes = $8,
                       completed_at = $9,
                       completed_by_operator_id = $10,
                       updated_by_operator_id = $11,
                       updated_at = $12
                 WHERE id = $13
                   AND organization_id = $14
                   AND status = $15
                """,
                updates.get("title", task.get("title")),
                updates.get("description", task.get("description")),
                updates.get("responsible_department", task.get("responsible_department")),
                updates.get("responsible_operator_id", task.get("responsible_operator_id")),
                updates.get("due_at", task.get("due_at")),
                new_status,
                updates.get("completion_evidence", task.get("completion_evidence")),
                updates.get("completion_notes", task.get("completion_notes")),
                updates.get("completed_at", task.get("completed_at")),
                updates.get("completed_by_operator_id", task.get("completed_by_operator_id")),
                actor["id"],
                now_updated,
                task_id,
                deal["organization_id"],
                old_status,
            )
            if _status_rowcount(updated) <= 0:
                raise DealWorkflowConflict("This task was updated concurrently; refresh and retry.")

            refreshed = await self._fetch_task(conn, deal["organization_id"], deal_id, task_id)
            previous_effective_operator_id = await _effective_task_operator(conn, task)
            update_event_id = await self._insert_task_event(
                conn, task=refreshed, event_type=event_type, actor_id=actor["id"],
                from_status=old_status, to_status=new_status,
                reason=reason,
                metadata={
                    **metadata,
                    "changes": sorted(changed_keys),
                    "completion_evidence": refreshed.get("completion_evidence"),
                    "performed_by_operator_id": (
                        refreshed.get("completed_by_operator_id")
                        if new_status in TASK_TERMINAL_STATUSES else None
                    ),
                },
                now=refreshed["updated_at"],
            )
            await _emit_task_notification(
                conn, task=refreshed, event_type=event_type, event_id=update_event_id,
                actor_operator_id=actor["id"],
                previous_effective_operator_id=previous_effective_operator_id,
            )
            deal_event_type = {
                "completed": "task_completed",
                "waived": "task_waived",
                "failed": "task_failed",
                "canceled": "task_canceled",
            }.get(new_status if status_changed else "")
            if deal_event_type:
                performer = refreshed.get("completed_by_operator_id") or actor["id"]
                await _insert_deal_event(
                    conn,
                    organization_id=deal["organization_id"],
                    deal_id=deal_id,
                    lead_id=deal["lead_id"],
                    event_type=deal_event_type,
                    from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"),
                    actor_operator_id=actor["id"],
                    performed_by_operator_id=performer,
                    buyer_id=deal.get("assignment_buyer_id"),
                    occurred_at=refreshed["updated_at"],
                    notes=reason or refreshed.get("completion_notes") or refreshed.get("completion_evidence"),
                    metadata={
                        "task_id": task_id,
                        "task_type": refreshed.get("task_type"),
                        "responsible_department": refreshed.get("responsible_department"),
                        "responsible_operator_id": refreshed.get("responsible_operator_id"),
                        "performed_by_operator_id": performer,
                        "recording_actor_operator_id": actor["id"],
                        "completion_evidence": refreshed.get("completion_evidence"),
                    },
                    evidence_reference=refreshed.get("completion_evidence"),
                )
            return {
                "task": self._task_public(refreshed, tz_name=tz_name, authority=authority, actor_id=actor["id"], perms=perms),
                "events": await self._event_public(conn, deal["organization_id"], task_id, perms=perms),
                "permissions": self._permission_flags(authority),
                "organization_timezone": tz_name,
            }

    # ── Closing responsibility exception / readiness ─────────────────────
    async def record_closing_exception(
        self, deal_id: str, data: ClosingExceptionRequest, current_user: dict
    ) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id, lock=True)
            authority = await self._operator_authority(conn, actor, current_user, deal, context)
            if not (authority["is_admin"] or (
                authority["is_scoped_manager"] and actor.get("can_manage_deal_corrections")
            )):
                raise DealWorkflowForbidden(
                    "Recording a closing responsibility exception requires administrator or "
                    "scoped management correction authority."
                )
            reason = (data.reason or "").strip()
            if not reason:
                raise DealWorkflowValidation("An audited reason is required for a closing responsibility exception.")
            if deal.get("stage") == "fell_through":
                raise DealWorkflowConflict("A fell-through acquisition contract cannot record closing completion exception.")
            now = _now_iso()
            previous = {
                "reason": deal.get("closing_responsibility_exception_reason"),
                "by_operator_id": deal.get("closing_responsibility_exception_by_operator_id"),
                "at": deal.get("closing_responsibility_exception_at"),
            }
            await conn.execute(
                """
                UPDATE deals
                   SET closing_responsibility_exception_reason = $1,
                       closing_responsibility_exception_by_operator_id = $2,
                       closing_responsibility_exception_at = $3,
                       updated_by_operator_id = $2,
                       updated_at = $3
                 WHERE id = $4 AND organization_id = $5
                """,
                reason, actor["id"], now, deal_id, deal["organization_id"],
            )
            await _insert_deal_event(
                conn,
                organization_id=deal["organization_id"],
                deal_id=deal_id,
                lead_id=deal["lead_id"],
                event_type="closing_exception_recorded",
                from_stage=deal.get("stage"),
                to_stage=deal.get("stage"),
                actor_operator_id=actor["id"],
                performed_by_operator_id=actor["id"],
                buyer_id=deal.get("assignment_buyer_id"),
                occurred_at=now,
                notes=reason,
                metadata={
                    "reason": reason,
                    "previous_exception": previous,
                    "exception_recorded": True,
                },
            )
            refreshed = await self.wf._fetch_deal(conn, deal["organization_id"], deal_id)
            return await self._closing_readiness_payload(conn, refreshed, actor, current_user, perms, context)

    async def get_closing_readiness(self, deal_id: str, current_user: dict) -> dict:
        async with transaction(self.db) as conn:
            actor, deal, perms, context = await self._load(conn, current_user, deal_id)
            return await self._closing_readiness_payload(conn, deal, actor, current_user, perms, context)

    async def _closing_readiness_payload(
        self, conn: Any, deal: dict, actor: dict, current_user: dict, perms: Any, context: dict
    ) -> dict:
        authority = await self._operator_authority(conn, actor, current_user, deal, context)
        prerequisites = await closing_prerequisites(conn, deal)
        closing_state = prerequisites["closing_responsibility"]
        tz_name = await self._timezone_name(conn, deal["organization_id"])
        now_dt = datetime.now(timezone.utc)
        task_rows = await self._list_tasks_rows(conn, deal["organization_id"], deal["id"])
        tasks = [self._task_public(r, now_dt=now_dt, tz_name=tz_name, authority=authority, actor_id=actor['id'], perms=perms) for r in task_rows]
        blockers: list[dict[str, Any]] = list(prerequisites["blockers"])
        warnings: list[dict[str, Any]] = []
        stage = deal.get("stage")
        already_closed = bool(prerequisites["already_closed"])

        # Warnings: coordination tasks never fabricate blockers or close the deal.
        open_tasks = [t for t in tasks if t["status"] in TASK_OPEN_STATUSES]
        overdue_tasks = [t for t in open_tasks if t["is_overdue"]]
        if overdue_tasks:
            warnings.append({
                "code": "overdue_tasks",
                "message": f"{len(overdue_tasks)} open transaction task(s) are overdue.",
                "count": len(overdue_tasks),
                "task_ids": [t["id"] for t in overdue_tasks],
            })
        if open_tasks:
            warnings.append({
                "code": "pending_transaction_tasks",
                "message": f"{len(open_tasks)} transaction task(s) remain pending.",
                "count": len(open_tasks),
                "task_ids": [t["id"] for t in open_tasks],
            })
        pending_by_type = {}
        for task in open_tasks:
            pending_by_type.setdefault(task["task_type"], []).append(task["id"])
        if pending_by_type.get("closing_completion"):
            warnings.append({
                "code": "closing_completion_task_pending",
                "message": "The closing completion coordination task is still pending.",
                "task_ids": pending_by_type["closing_completion"],
            })
        if pending_by_type.get("funds_reconciliation"):
            warnings.append({
                "code": "funds_reconciliation_pending",
                "message": "Funds reconciliation task is pending; actual receipts must be recorded separately in the receipt ledger.",
                "task_ids": pending_by_type["funds_reconciliation"],
            })
        if not deal.get("closing_target_date"):
            warnings.append({
                "code": "missing_closing_target_date",
                "message": "No closing target date is recorded.",
            })

        ready_to_close = bool(not blockers and not already_closed and stage != "fell_through")
        return {
            "deal_id": deal["id"],
            "lead_id": deal["lead_id"],
            "organization_id": deal["organization_id"],
            "stage": stage,
            "transaction_type": deal.get("transaction_type"),
            "already_closed": already_closed,
            "ready_to_close": ready_to_close,
            "blockers": blockers,
            "warnings": warnings,
            "closing_responsibility": closing_state,
            "tasks": tasks,
            "task_counts": {
                "total": len(tasks),
                "pending": len(open_tasks),
                "overdue": len(overdue_tasks),
                "completed": sum(1 for t in tasks if t["status"] == "completed"),
            },
            "organization_timezone": tz_name,
            "server_time": now_dt.isoformat(),
            "permissions": {
                "can_close": bool(perms.can_close),
                "can_manage_tasks": authority["can_manage"],
                "can_correct_tasks": authority["can_correct"],
                "can_record_exception": bool(
                    authority["is_admin"]
                    or (
                        authority["is_scoped_manager"]
                        and actor.get("can_manage_deal_corrections")
                    )
                ),
            },
        }
