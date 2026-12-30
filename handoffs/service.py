"""backend/handoffs/service.py — Phase 5C acquisition handoff service.

Owns the authoritative opportunity-responsibility lifecycle and all handoff
SQL. Handoff is intentionally a lead/property-opportunity workflow with an
optional appointment link; it never duplicates contacts, leads, offers,
documents or deals. Relationship ownership remains separate
(leads.assigned_representative_id except agent-linked leads, where the agent
relationship owner is agents.owner_operator_id).
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from core.allocation_lock import acquire_allocation_rep_lock
from core.db import transaction
from core.departments import PRESET_FULL_CYCLE_ACQUISITIONS_REP, PRESETS
from core.deps import get_scoped_operator_ids
from core.ownership import (
    OwnershipTargetInvalidError,
    apply_ownership_change,
)
from core.training import is_training_restricted
from commitments.service import sync_sms_commitments_for_event
from events.schemas import CreateEventRequest
from events.service import EventService
from inventory.eligibility import ENTITY_CONFIG, worked_sql
from handoffs.schemas import (
    HandoffCreateRequest,
    OpportunityManagerAssignRequest,
)
from notifications.service import NotificationService

VALID_STATUSES = ("pending", "accepted", "declined", "withdrawn", "returned", "reassigned")
PROGRESSION_STAGES = {"Under Contract", "Sent to Buyers"}
PRESET_FULL_CYCLE = PRESET_FULL_CYCLE_ACQUISITIONS_REP

OPERATOR_NAME_SQL = (
    "COALESCE(NULLIF(TRIM(COALESCE({a}.first_name, '') || ' ' || "
    "COALESCE({a}.last_name, '')), ''), {a}.username)"
)

HANDOFF_SELECT = f"""
    SELECT h.*,
           l.organization_id AS lead_organization_id,
           l.address AS lead_address,
           l.city AS lead_city,
           l.state AS lead_state,
           l.lead_source,
           l.kanban_stage,
           l.agent_id AS lead_agent_id,
           l.owner_name AS lead_owner_name,
           l.owner_phone AS lead_owner_phone,
           l.opportunity_owner_operator_id,
           l.opportunity_reassignment_required AS lead_opportunity_reassignment_required,
           l.assigned_representative_id AS relationship_owner_operator_id,
           l.contract_signed_at,
           l.deleted_at AS lead_deleted_at,
           {OPERATOR_NAME_SQL.format(a='fop')} AS from_operator_name,
           {OPERATOR_NAME_SQL.format(a='top')} AS to_operator_name,
           {OPERATOR_NAME_SQL.format(a='oop')} AS opportunity_owner_name,
           {OPERATOR_NAME_SQL.format(a='rop')} AS relationship_owner_name,
           {OPERATOR_NAME_SQL.format(a='aop')} AS appointment_assignee_name,
           {OPERATOR_NAME_SQL.format(a='iop')} AS initiated_by_operator_name,
           e.event_time AS appointment_time,
           e.status AS appointment_status,
           e.assigned_operator_id AS appointment_assigned_operator_id,
           e.event_purpose AS appointment_purpose,
           e.outcome_notes AS appointment_notes,
           e.deleted_at AS appointment_deleted_at
      FROM opportunity_handoffs h
      JOIN leads l ON l.id = h.lead_id
      LEFT JOIN operators fop ON fop.id = h.from_operator_id
      LEFT JOIN operators top ON top.id = h.to_operator_id
      LEFT JOIN operators oop ON oop.id = l.opportunity_owner_operator_id
      LEFT JOIN operators rop ON rop.id = l.assigned_representative_id
      LEFT JOIN events e ON e.id = h.appointment_id
      LEFT JOIN operators aop ON aop.id = e.assigned_operator_id
      LEFT JOIN operators iop ON iop.id = h.initiated_by_operator_id
"""


class HandoffError(Exception):
    status_code = 400
    slug = "handoff-error"
    title = "Handoff Error"

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class HandoffForbidden(HandoffError):
    status_code = 403
    slug = "forbidden"
    title = "Forbidden"


class HandoffNotFound(HandoffError):
    status_code = 404
    slug = "not-found"
    title = "Not Found"


class HandoffConflict(HandoffError):
    status_code = 409
    slug = "handoff-conflict"
    title = "Handoff Conflict"


class HandoffValidation(HandoffError):
    status_code = 422
    slug = "validation-error"
    title = "Validation Error"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    except ValueError:
        return None


def _operator_ref(operator_id: Optional[str], name: Optional[str]) -> Optional[dict]:
    if not operator_id and not name:
        return None
    return {"operator_id": operator_id, "name": name or "Unknown"}


def _display_name(op: dict) -> str:
    full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
    return full or op.get("username") or "Unknown"


def _status_rowcount(result: Any) -> int:
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0


def _is_eligible_operator(op: dict, organization_id: Optional[str]) -> bool:
    if not op or op.get("deleted_at") is not None:
        return False
    if not op.get("is_active"):
        return False
    if organization_id and op.get("organization_id") != organization_id:
        return False
    if op.get("role") not in ("admin", "manager", "employee"):
        return False
    if op.get("role") != "admin" and not op.get("prospect_dialer_access"):
        return False
    if is_training_restricted(
        op.get("role"),
        bool(op.get("training_required", 0)),
        op.get("training_qualified_at"),
        bool(op.get("training_requalification_required", 0)),
    ):
        return False
    return True


def _request_hash(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class HandoffService:
    def __init__(self, db):
        self.db = db

    # ------------------------------------------------------------------ helpers
    async def _fetch_operator(self, executor, operator_id: Optional[str], organization_id: Optional[str] = None) -> Optional[dict]:
        if not operator_id:
            return None
        row = await executor.fetchrow(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, prospect_dialer_access,
                   training_required, training_qualified_at,
                   training_requalification_required
            FROM operators WHERE id = $1
            """,
            operator_id,
        )
        return dict(row) if row else None

    async def _require_eligible_operator(self, executor, operator_id: str, organization_id: str) -> dict:
        op = await self._fetch_operator(executor, operator_id, organization_id)
        if not op:
            raise HandoffValidation("The selected recipient is not an active operator in this organization.")
        if not _is_eligible_operator(op, organization_id):
            raise HandoffValidation(
                "The selected recipient is not an eligible active representative with prospect domain access."
            )
        return op

    async def _team_scope(self, current_user: dict, executor) -> Optional[list[str]]:
        return await get_scoped_operator_ids(current_user, executor)

    async def _can_manage_operator(self, current_user: dict, operator_id: Optional[str], executor) -> bool:
        if not operator_id:
            return False
        if current_user.get("role") == "admin":
            return True
        if current_user.get("role") != "manager":
            return False
        scoped = await self._team_scope(current_user, executor)
        return bool(scoped and operator_id in scoped)

    async def _fetch_lead(self, executor, lead_id: str, organization_id: str, *, for_update: bool = False) -> dict:
        row = await executor.fetchrow(
            f"""
            SELECT l.*, {OPERATOR_NAME_SQL.format(a='op')} AS opportunity_owner_name
            FROM leads l
            LEFT JOIN operators op ON op.id = l.opportunity_owner_operator_id
            WHERE l.id = $1 AND l.organization_id = $2
            {'FOR UPDATE OF l' if for_update else ''}
            """,
            lead_id,
            organization_id,
        )
        if not row or row.get("deleted_at") is not None:
            raise HandoffNotFound("Lead not found")
        return dict(row)

    async def _agent_owner_id(self, executor, agent_id: Optional[str], organization_id: str) -> Optional[str]:
        if not agent_id:
            return None
        row = await executor.fetchrow(
            "SELECT owner_operator_id FROM agents WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
            agent_id,
            organization_id,
        )
        return row["owner_operator_id"] if row else None

    @staticmethod
    def _effective_opportunity_owner(lead: dict) -> Optional[str]:
        """Authoritative current opportunity owner.

        Direct-to-seller ownership is operationally aligned: legacy/partially
        migrated rows without an explicit opportunity owner fall back to the
        assigned representative. Agent-linked leads NEVER infer opportunity
        ownership from the agent relationship owner.
        """
        owner = lead.get("opportunity_owner_operator_id")
        if owner:
            return owner
        if int(lead.get("opportunity_reassignment_required") or 0) == 1:
            # Durable management-reassignment state: relationship ownership
            # may remain as a non-shared anchor, but does not restore
            # opportunity responsibility automatically.
            return None
        if not lead.get("agent_id") and lead.get("assigned_representative_id"):
            return lead.get("assigned_representative_id")
        return None

    async def _managed_context_operator(self, executor, lead: dict) -> Optional[str]:
        """Employee whose responsibility establishes manager authority."""
        owner = self._effective_opportunity_owner(lead)
        if owner:
            return owner
        if lead.get("assigned_representative_id"):
            return lead.get("assigned_representative_id")
        if lead.get("agent_id"):
            return await self._agent_owner_id(executor, lead.get("agent_id"), lead["organization_id"])
        return None

    async def _previous_responsible_context(
        self, executor, lead: dict, actor_id: str, actor_role: str
    ) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
        """Return (previous_opportunity_owner, previous_relationship_owner,
        previous_responsible, handoff_from_operator) from recorded lead state."""
        prev_opp = self._effective_opportunity_owner(lead)
        prev_rel = lead.get("assigned_representative_id")
        agent_owner = None
        if lead.get("agent_id"):
            agent_owner = await self._agent_owner_id(executor, lead.get("agent_id"), lead["organization_id"])
        prev_responsible = prev_opp or prev_rel or agent_owner
        if not prev_responsible and actor_role in ("employee", "manager"):
            # Only an employee/manager with an established context can be
            # treated as responsible; administrators acting on a completely
            # unowned shared record are administrative initiators only.
            if lead.get("opportunity_owner_operator_id") is None:
                prev_responsible = None
        from_operator = prev_responsible or actor_id
        return prev_opp, prev_rel, prev_responsible, from_operator

    @staticmethod
    def _is_cold_lead(lead: dict) -> bool:
        return (
            str(lead.get("kanban_stage") or "Prospect") == "Prospect"
            and int(lead.get("buyer_intent") or 0) == 0
        )

    async def _has_active_reservation_or_call(self, executor, lead: dict) -> bool:
        """Phase 3 protection: canonical normalized phone-key reservations
        (including cross-contact reservations) and active call sessions."""
        lead_id = lead["id"]
        org = lead["organization_id"]
        phone_key = lead.get("owner_phone_key")
        row = await executor.fetchrow(
            """
            SELECT
              EXISTS (
                SELECT 1 FROM active_call_sessions acs
                WHERE acs.status = 'active' AND acs.deleted_at IS NULL
                  AND acs.lead_id = $1
                  AND (acs.organization_id IS NULL OR acs.organization_id = $2)
              ) AS active_call,
              EXISTS (
                SELECT 1 FROM contact_reservations cr
                WHERE cr.status = 'active' AND cr.expires_at > $4
                  AND (cr.organization_id IS NULL OR cr.organization_id = $2)
                  AND (
                    (cr.entity_type = 'lead' AND cr.entity_id = $1)
                    OR (
                      $3::TEXT IS NOT NULL AND $3::TEXT <> ''
                      AND cr.phone_key IS NOT NULL AND cr.phone_key <> ''
                      AND cr.phone_key = $3
                    )
                  )
              ) AS active_reservation
            """,
            lead_id, org, phone_key, _now_iso(),
        )
        return bool(row and (row.get("active_call") or row.get("active_reservation")))

    async def _acquire_target_allocation_lock(
        self, executor, operator_id: Optional[str], organization_id: Optional[str]
    ) -> None:
        """Serialize ownership transfers with the canonical Phase 3
        per-representative allocation advisory lock."""
        await acquire_allocation_rep_lock(executor, organization_id, operator_id)

    async def _enforce_unworked_allocation_capacity(
        self,
        executor,
        *,
        lead: dict,
        target_operator_id: Optional[str],
        organization_id: str,
    ) -> None:
        """Apply existing Phase 3 allocation capacity to unworked seller
        transfers. Agent-linked property opportunities are independent of the
        cold seller allocation cap; worked opportunities do not consume it."""
        if not target_operator_id or lead.get("agent_id"):
            return
        if self._is_cold_lead(lead) and not lead.get("assigned_representative_id"):
            # Handled by the untouched-shared-inventory guards.
            pass
        is_worked = await executor.fetchval(
            f"SELECT {worked_sql('lead', 'l')} FROM leads l WHERE l.id = $1",
            lead["id"],
        )
        if is_worked:
            return
        org = organization_id or lead["organization_id"]
        cap_row = await executor.fetchrow(
            "SELECT default_allocation_cap FROM organizations WHERE id = $1", org
        )
        cap = int((cap_row or {}).get("default_allocation_cap") or 100)
        active_unworked = 0
        for entity in ("agent", "buyer", "lead"):
            cfg = ENTITY_CONFIG[entity]
            count = await executor.fetchval(
                f"""
                SELECT COUNT(*)
                FROM work_allocations wa
                JOIN {cfg['table']} c ON c.id = wa.entity_id
                WHERE wa.entity_type = $1 AND wa.allocated_to_operator_id = $3
                  AND wa.state = 'active' AND c.deleted_at IS NULL
                  AND c.organization_id = $2
                  AND (wa.organization_id = $2 OR wa.organization_id IS NULL)
                  AND NOT {worked_sql(entity, 'c')}
                """,
                entity, org, target_operator_id,
            )
            active_unworked += int(count or 0)
        if active_unworked >= cap:
            raise HandoffConflict(
                f"Allocation cap reached for the receiving representative ({active_unworked}/{cap} active unworked)."
            )

    async def _progression_locked(self, executor, lead: dict) -> bool:
        if lead.get("contract_signed_at"):
            return True
        if str(lead.get("kanban_stage") or "") in PROGRESSION_STAGES:
            return True
        row = await executor.fetchrow(
            "SELECT EXISTS (SELECT 1 FROM deals WHERE lead_id = $1) AS has_deal",
            lead["id"],
        )
        return bool(row and row["has_deal"])

    async def _can_initiate(self, current_user: dict, lead: dict, executor) -> bool:
        role = current_user.get("role")
        actor_id = current_user.get("operator_id")
        if role == "admin":
            return True
        owner = self._effective_opportunity_owner(lead)
        if owner:
            if owner == actor_id:
                return True
            if role == "manager" and await self._can_manage_operator(current_user, owner, executor):
                return True
            return False
        # Agent-linked lead with no opportunity owner yet: authority follows
        # the independent agent relationship owner, never inferred ownership.
        agent_owner = await self._agent_owner_id(executor, lead.get("agent_id"), lead["organization_id"])
        if agent_owner:
            if agent_owner == actor_id:
                return True
            if role == "manager" and await self._can_manage_operator(current_user, agent_owner, executor):
                return True
            return False
        if lead.get("assigned_representative_id") == actor_id:
            return True
        # Truly unowned/shared records are not transferable by arbitrary
        # managers/employees; preserve shared-inventory allocation controls.
        return False

    async def _record_responsibility_history(
        self,
        executor,
        *,
        organization_id: str,
        lead_id: str,
        previous_operator_id: Optional[str],
        new_operator_id: Optional[str],
        changed_by_operator_id: Optional[str],
        change_source: str,
        reason: Optional[str],
        handoff_id: Optional[str],
        now: str,
    ) -> None:
        await executor.execute(
            """
            INSERT INTO lead_opportunity_responsibility_history (
                id, organization_id, lead_id, previous_operator_id,
                new_operator_id, changed_by_operator_id, change_source,
                reason, handoff_id, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            """,
            str(uuid.uuid4()),
            organization_id,
            lead_id,
            previous_operator_id,
            new_operator_id,
            changed_by_operator_id,
            change_source,
            reason,
            handoff_id,
            now,
        )

    async def _record_handoff_event(
        self,
        executor,
        *,
        organization_id: str,
        handoff: dict,
        event_type: str,
        from_status: Optional[str],
        to_status: Optional[str],
        actor_operator_id: Optional[str],
        from_operator_id: Optional[str],
        to_operator_id: Optional[str],
        reason: Optional[str],
        now: str,
        metadata: Optional[dict] = None,
    ) -> None:
        await executor.execute(
            """
            INSERT INTO opportunity_handoff_events (
                id, organization_id, handoff_id, lead_id, event_type,
                from_status, to_status, actor_operator_id, from_operator_id,
                to_operator_id, reason, metadata_json, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
            """,
            str(uuid.uuid4()),
            organization_id,
            handoff["id"],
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

    async def _update_opportunity_owner(
        self,
        executor,
        *,
        lead: dict,
        new_operator_id: Optional[str],
        actor_operator_id: Optional[str],
        change_source: str,
        reason: Optional[str],
        handoff_id: Optional[str],
        now: str,
    ) -> Optional[str]:
        previous = self._effective_opportunity_owner(lead)
        result = await executor.execute(
            """
            UPDATE leads
               SET opportunity_owner_operator_id = $1::TEXT,
                   opportunity_reassignment_required = CASE
                       WHEN $1::TEXT IS NOT NULL THEN 0
                       ELSE opportunity_reassignment_required END,
                   updated_at = $2
             WHERE id = $3 AND organization_id = $4
               AND (
                     CASE
                       WHEN opportunity_reassignment_required = 1
                       THEN opportunity_owner_operator_id
                       ELSE COALESCE(
                         NULLIF(opportunity_owner_operator_id, ''),
                         CASE WHEN agent_id IS NULL THEN NULLIF(assigned_representative_id, '') ELSE NULL END
                       )
                     END
                   ) IS NOT DISTINCT FROM $5::TEXT
            """,
            new_operator_id,
            now,
            lead["id"],
            lead["organization_id"],
            previous,
        )
        if _status_rowcount(result) <= 0:
            raise HandoffConflict(
                "The opportunity responsibility changed since this action started. Refresh and try again."
            )
        await self._record_responsibility_history(
            executor,
            organization_id=lead["organization_id"],
            lead_id=lead["id"],
            previous_operator_id=previous,
            new_operator_id=new_operator_id,
            changed_by_operator_id=actor_operator_id,
            change_source=change_source,
            reason=reason,
            handoff_id=handoff_id,
            now=now,
        )
        return previous

    async def _transfer_pending_appointments(
        self,
        executor,
        *,
        lead_id: str,
        organization_id: str,
        previous_operator_id: Optional[str],
        new_operator_id: Optional[str],
        actor_operator_id: Optional[str],
        reason: str,
        now: str,
        appointment_ids: Optional[list[str]] = None,
    ) -> list[str]:
        """Move unresolved (Pending) lead appointments with responsibility.

        Only appointments currently assigned to previous_operator_id are
        touched. Completed/no-show/canceled history is never rewritten.
        """
        if not previous_operator_id or previous_operator_id == new_operator_id:
            return []
        params: list[Any] = [lead_id, organization_id, previous_operator_id]
        sql = """
            SELECT id FROM events
            WHERE lead_id = $1 AND organization_id = $2
              AND deleted_at IS NULL AND status = 'Pending'
              AND event_purpose = 'appointment'
              AND assigned_operator_id = $3
        """
        if appointment_ids is not None:
            if not appointment_ids:
                return []
            params.append(appointment_ids)
            sql += " AND id = ANY($4::TEXT[])"
        sql += " FOR UPDATE"
        rows = await executor.fetch(sql, *params)
        moved: list[str] = []
        if not rows:
            return moved
        ids = [row["id"] for row in rows]
        result = await executor.execute(
            """
            UPDATE events
               SET assigned_operator_id = $1, assigned_by_operator_id = $2,
                   assigned_at = $3, updated_at = $3
             WHERE id = ANY($4::TEXT[]) AND status = 'Pending'
            """,
            new_operator_id,
            actor_operator_id,
            now,
            ids,
        )
        _status_rowcount(result)
        moved = ids
        history_rows = [
            (
                str(uuid.uuid4()),
                event_id,
                previous_operator_id,
                new_operator_id,
                actor_operator_id,
                now,
            )
            for event_id in ids
        ]
        await executor.executemany(
            """
            INSERT INTO event_assignment_history (
                id, event_id, previous_assignee_operator_id,
                new_assignee_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,$3,$4,$5,$6)
            """,
            history_rows,
        )
        # Commitment synchronization is part of the same transaction: a sync
        # failure must roll back the ownership transfer rather than leave
        # partially transferred work.
        for event_id in ids:
            await sync_sms_commitments_for_event(
                executor, event_id=event_id, assigned_operator_id=new_operator_id
            )
        return moved

    async def _emit(
        self,
        event_type: str,
        *,
        organization_id: str,
        title: str,
        body: str,
        entity_id: Optional[str] = None,
        link: Optional[str] = None,
        recipient_operator_ids: Optional[list[str]] = None,
        exclude_operator_ids: Optional[list[str]] = None,
        dedupe_suffix: Optional[str] = None,
    ) -> None:
        try:
            await NotificationService(self.db).emit(
                event_type=event_type,
                organization_id=organization_id,
                title=title,
                body=body,
                entity_type="handoff" if entity_id else None,
                entity_id=entity_id,
                link=link,
                recipient_operator_ids=recipient_operator_ids,
                exclude_operator_ids=exclude_operator_ids,
                dedupe_suffix=dedupe_suffix,
            )
        except Exception:
            # Best-effort contract: notifications must never break lifecycle writes.
            pass

    async def _manager_recipient_ids(self, executor, organization_id: str) -> list[str]:
        rows = await executor.fetch(
            """
            SELECT id FROM operators
            WHERE organization_id = $1 AND deleted_at IS NULL AND is_active = 1
              AND role IN ('admin','manager')
            """,
            organization_id,
        )
        return [r["id"] for r in rows]

    def _enrich_handoff(self, row: dict, *, now_dt: Optional[datetime] = None) -> dict:
        now = now_dt or datetime.now(timezone.utc)
        item = dict(row)
        created = _parse_dt(item.get("created_at"))
        item["pending_age_seconds"] = (
            max(0, int((now - created).total_seconds())) if created and item.get("status") == "pending" else None
        )
        if item.get("pending_age_seconds") is not None:
            item["pending_age_hours"] = round(item["pending_age_seconds"] / 3600, 1)
        else:
            item["pending_age_hours"] = None
        appt_time = _parse_dt(item.get("appointment_time"))
        appt_pending = bool(
            item.get("appointment_id")
            and item.get("appointment_deleted_at") is None
            and str(item.get("appointment_status") or "") == "Pending"
        )
        item["appointment_pending"] = appt_pending
        item["appointment_overdue"] = bool(appt_pending and appt_time and appt_time < now)
        item["appointment_soon"] = bool(
            appt_pending
            and appt_time
            and 0 <= (appt_time - now).total_seconds() <= 86400
        )
        item["time_sensitive"] = bool(
            item.get("status") == "pending"
            and (
                item["appointment_overdue"]
                or item["appointment_soon"]
                or (item.get("pending_age_seconds") or 0) >= 86400
            )
        )
        item["from_operator"] = _operator_ref(item.get("from_operator_id"), item.get("from_operator_name"))
        item["to_operator"] = _operator_ref(item.get("to_operator_id"), item.get("to_operator_name"))
        item["opportunity_owner"] = _operator_ref(
            item.get("opportunity_owner_operator_id"), item.get("opportunity_owner_name")
        )
        item["relationship_owner"] = _operator_ref(
            item.get("relationship_owner_operator_id"), item.get("relationship_owner_name")
        )
        item["appointment_assignee"] = _operator_ref(
            item.get("appointment_assigned_operator_id"), item.get("appointment_assignee_name")
        )
        item["initiated_by"] = _operator_ref(
            item.get("initiated_by_operator_id"), item.get("initiated_by_operator_name")
        )
        item["previous_responsible"] = _operator_ref(
            item.get("previous_responsible_operator_id"),
            item.get("from_operator_name")
            if item.get("previous_responsible_operator_id") == item.get("from_operator_id")
            else None,
        )
        item["is_agent_originated"] = bool(item.get("lead_agent_id"))
        item["transfer_relationship"] = bool(item.get("transfer_relationship"))
        item["manager_assignment"] = bool(item.get("manager_assignment"))
        item["needs_management_reassignment"] = bool(
            item.get("management_reassignment_needed")
            or item.get("lead_opportunity_reassignment_required")
        )
        return item

    async def _fetch_handoff_row(self, executor, handoff_id: str, organization_id: str, *, for_update: bool = False) -> Optional[dict]:
        suffix = " FOR UPDATE OF h" if for_update else ""
        row = await executor.fetchrow(
            f"{HANDOFF_SELECT} WHERE h.id = $1 AND h.organization_id = $2{suffix}",
            handoff_id,
            organization_id,
        )
        return dict(row) if row else None

    async def get_handoff(self, handoff_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        row = await self._fetch_handoff_row(self.db, handoff_id, org)
        if not row:
            raise HandoffNotFound("Handoff not found")
        await self._assert_can_view_handoff(row, current_user)
        history_rows = await self.db.fetch(
            """
            SELECT ev.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM opportunity_handoff_events ev
            LEFT JOIN operators op ON op.id = ev.actor_operator_id
            WHERE ev.handoff_id = $1 AND ev.organization_id = $2
            ORDER BY (ev.created_at)::timestamptz ASC, ev.id ASC
            """,
            handoff_id,
            org,
        )
        item = self._enrich_handoff(row)
        return {
            "handoff": item,
            "history": [
                {
                    **dict(ev),
                    "metadata": json.loads(ev["metadata_json"]) if ev.get("metadata_json") else None,
                    "actor": _operator_ref(ev.get("actor_operator_id"), ev.get("actor_name")),
                }
                for ev in history_rows
            ],
        }

    async def _assert_can_view_handoff(self, row: dict, current_user: dict) -> None:
        role = current_user.get("role")
        actor_id = current_user.get("operator_id")
        if role == "admin":
            return
        if actor_id in (row.get("from_operator_id"), row.get("to_operator_id")):
            return
        if role == "manager":
            scoped = await self._team_scope(current_user, self.db)
            if scoped and (
                row.get("from_operator_id") in scoped or row.get("to_operator_id") in scoped
            ):
                return
        # Domain-wide lead read visibility is preserved: users with prospect
        # access may inspect handoff history for a lead they can open.
        if current_user.get("prospect_dialer_access") or current_user.get("is_training_context"):
            return
        raise HandoffForbidden("You do not have access to this handoff.")

    # ------------------------------------------------------------------ listing
    async def list_handoffs(
        self,
        current_user: dict,
        *,
        box: str = "incoming",
        status: Optional[str] = None,
        lead_id: Optional[str] = None,
        page: int = 1,
        per_page: int = 20,
    ) -> dict:
        org = current_user.get("organization_id")
        role = current_user.get("role")
        actor_id = current_user.get("operator_id")
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 20)))
        conditions = ["h.organization_id = $1", "l.deleted_at IS NULL"]
        params: list[Any] = [org]
        idx = 2
        box_norm = (box or "incoming").strip().lower()
        if lead_id:
            conditions.append(f"h.lead_id = ${idx}")
            params.append(lead_id)
            idx += 1
        else:
            if box_norm == "incoming":
                conditions.append(f"h.to_operator_id = ${idx}")
                params.append(actor_id)
                idx += 1
            elif box_norm == "outgoing":
                conditions.append(f"h.from_operator_id = ${idx}")
                params.append(actor_id)
                idx += 1
            elif box_norm in ("managed", "all"):
                if role == "employee":
                    conditions.append(f"(h.from_operator_id = ${idx} OR h.to_operator_id = ${idx})")
                    params.append(actor_id)
                    idx += 1
                elif role == "manager":
                    scoped = await self._team_scope(current_user, self.db) or [actor_id]
                    conditions.append(
                        f"(h.from_operator_id = ANY(${idx}::TEXT[]) OR h.to_operator_id = ANY(${idx}::TEXT[]))"
                    )
                    params.append(scoped)
                    idx += 1
                else:
                    pass
            else:
                raise HandoffValidation("box must be one of incoming, outgoing, managed, all.")
        if status:
            status_norm = status.strip().lower()
            if status_norm not in VALID_STATUSES:
                raise HandoffValidation(f"Invalid handoff status '{status}'.")
            conditions.append(f"h.status = ${idx}")
            params.append(status_norm)
            idx += 1
        where_sql = " AND ".join(conditions)
        total_row = await self.db.fetchrow(
            f"SELECT COUNT(*) AS total FROM opportunity_handoffs h JOIN leads l ON l.id = h.lead_id WHERE {where_sql}",
            *params,
        )
        total = int(total_row["total"]) if total_row else 0
        offset = (page - 1) * per_page
        rows = await self.db.fetch(
            f"""
            {HANDOFF_SELECT}
            WHERE {where_sql}
            ORDER BY (h.created_at)::timestamptz DESC, h.id DESC
            LIMIT ${idx} OFFSET ${idx + 1}
            """,
            *params,
            per_page,
            offset,
        )
        items = [self._enrich_handoff(dict(r)) for r in rows]
        pages = (total + per_page - 1) // per_page if total else 0
        return {"items": items, "total": total, "page": page, "per_page": per_page, "pages": pages}

    async def eligible_recipients(self, current_user: dict, *, q: Optional[str] = None) -> list[dict]:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        rows = await self.db.fetch(
            """
            SELECT o.id, o.username, o.first_name, o.last_name, o.role,
                   o.prospect_dialer_access, o.training_required,
                   o.training_qualified_at, o.training_requalification_required,
                   o.is_active, o.deleted_at, o.organization_id,
                   COALESCE(
                       ARRAY_AGG(orl.responsibility_id ORDER BY orl.responsibility_id)
                       FILTER (WHERE orl.responsibility_id IS NOT NULL), '{}'
                   ) AS responsibilities
            FROM operators o
            LEFT JOIN operator_responsibilities orl ON orl.operator_id = o.id
            WHERE o.organization_id = $1 AND o.deleted_at IS NULL AND o.is_active = 1
              AND o.id <> $2
            GROUP BY o.id
            ORDER BY o.first_name NULLS LAST, o.last_name NULLS LAST, o.username
            """,
            org,
            actor_id,
        )
        needle = (q or "").strip().lower()
        result: list[dict] = []
        for raw in rows:
            op = dict(raw)
            if not _is_eligible_operator(op, org):
                continue
            name = _display_name(op)
            if needle and needle not in name.lower() and needle not in (op.get("username") or "").lower():
                continue
            resps = list(op.get("responsibilities") or [])
            resp_set = set(resps)
            matched_presets = [
                preset_id
                for preset_id, preset in PRESETS.items()
                if set(preset["responsibilities"]).issubset(resp_set)
            ]
            result.append(
                {
                    "operator_id": op["id"],
                    "name": name,
                    "username": op.get("username"),
                    "role": op.get("role"),
                    "responsibilities": resps,
                    "preset_ids": matched_presets,
                    "recommended": PRESET_FULL_CYCLE in matched_presets,
                }
            )
        return result

    # ------------------------------------------------------------------ creation
    async def create_handoff(self, data: HandoffCreateRequest, current_user: dict, *, idempotency_key: Optional[str] = None) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        if not org or not actor_id:
            raise HandoffForbidden("Authentication context is missing an organization/operator.")
        payload = data.model_dump()
        req_hash = _request_hash(payload)
        created_notification: dict[str, Any] = {}
        try:
            async with transaction(self.db) as conn:
                if idempotency_key:
                    existing = await conn.fetchrow(
                        """
                        SELECT id, request_hash FROM opportunity_handoffs
                        WHERE organization_id = $1 AND idempotency_key = $2
                        """,
                        org,
                        idempotency_key,
                    )
                    if existing:
                        if existing["request_hash"] != req_hash:
                            raise HandoffConflict(
                                "Idempotency key was already used with a different handoff request."
                            )
                        row = await self._fetch_handoff_row(conn, existing["id"], org)
                        return {"handoff": self._enrich_handoff(row), "history": [], "idempotent_replay": True}
                lead = await self._fetch_lead(conn, data.lead_id, org, for_update=True)
                if not await self._can_initiate(current_user, lead, conn):
                    raise HandoffForbidden(
                        "Only the current responsible representative (or their manager/admin) may initiate a handoff for this opportunity."
                    )
                if int(lead.get("opportunity_reassignment_required") or 0) == 1:
                    raise HandoffConflict(
                        "This opportunity requires authorized management reassignment before a handoff can be initiated."
                    )
                recipient = await self._require_eligible_operator(conn, data.to_operator_id, org)
                if recipient["id"] == actor_id:
                    raise HandoffValidation("You cannot hand off an opportunity to yourself.")
                effective_owner = self._effective_opportunity_owner(lead)
                if effective_owner == recipient["id"]:
                    raise HandoffValidation("The selected recipient is already responsible for this opportunity.")
                if await self._progression_locked(conn, lead):
                    raise HandoffConflict(
                        "This opportunity has reached contract/deal progression; an authorized manager must reassign responsibility."
                    )
                pending_row = await conn.fetchrow(
                    """
                    SELECT id FROM opportunity_handoffs
                    WHERE lead_id = $1 AND status = 'pending'
                    FOR UPDATE
                    """,
                    lead["id"],
                )
                if pending_row:
                    raise HandoffConflict("This opportunity already has a pending handoff.")
                transfer_relationship = data.transfer_relationship
                if lead.get("agent_id"):
                    transfer_relationship = False
                elif transfer_relationship is None:
                    transfer_relationship = True

                (
                    previous_opportunity_owner,
                    previous_relationship_owner,
                    previous_responsible,
                    from_operator_id,
                ) = await self._previous_responsible_context(
                    conn, lead, actor_id, current_user.get("role")
                )
                if self._is_cold_lead(lead) and previous_responsible is None:
                    raise HandoffForbidden(
                        "Untouched shared inventory must be allocated through Shared Inventory rather than handed off."
                    )
                accountable_id = previous_responsible or actor_id

                appointment_id = data.appointment_id
                expected_appt_assignee = None
                if data.appointment_event_time:
                    if appointment_id:
                        raise HandoffValidation(
                            "Provide either appointment_id or appointment_event_time, not both."
                        )
                    if not (data.appointment_notes or "").strip():
                        raise HandoffValidation(
                            "A note is required when booking a new appointment with a handoff."
                        )
                    event_service = EventService(conn)
                    event = await event_service.create_event(
                        CreateEventRequest(
                            lead_id=lead["id"],
                            event_time=data.appointment_event_time,
                            notes=data.appointment_notes.strip(),
                            event_purpose="appointment",
                            assigned_operator_id=accountable_id,
                        ),
                        operator_id=current_user.get("username") or current_user.get("sub"),
                        organization_id=org,
                        assigned_operator_id=accountable_id,
                        actor_operator_id=actor_id,
                    )
                    appointment_id = event["id"]
                    expected_appt_assignee = accountable_id
                elif appointment_id:
                    appt = await conn.fetchrow(
                        "SELECT * FROM events WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                        appointment_id,
                        org,
                    )
                    if not appt or appt.get("deleted_at") is not None:
                        raise HandoffValidation("The linked appointment was not found in this organization.")
                    if appt.get("lead_id") != lead["id"]:
                        raise HandoffValidation(
                            "The linked appointment must belong to this property lead (Direct-to-Agent property appointments use the authoritative property lead linkage)."
                        )
                    if str(appt.get("event_purpose") or "follow_up") != "appointment":
                        raise HandoffValidation("Only appointment events can be linked to a handoff.")
                    assignee = appt.get("assigned_operator_id")
                    if assignee not in (None, accountable_id, recipient["id"]):
                        raise HandoffValidation(
                            "The linked appointment is assigned to another employee; preserve it by reassigning explicitly or excluding it from this handoff."
                        )
                    expected_appt_assignee = assignee

                previous_handoff = await conn.fetchrow(
                    """
                    SELECT id FROM opportunity_handoffs
                    WHERE lead_id = $1 AND organization_id = $2
                    ORDER BY (created_at)::timestamptz DESC, id DESC
                    LIMIT 1
                    """,
                    lead["id"],
                    org,
                )
                now = _now_iso()
                handoff_id = str(uuid.uuid4())
                try:
                    await conn.execute(
                        """
                        INSERT INTO opportunity_handoffs (
                            id, organization_id, lead_id, status,
                            from_operator_id, to_operator_id, appointment_id,
                            transfer_relationship,
                            expected_opportunity_owner_operator_id,
                            expected_relationship_owner_operator_id,
                            expected_appointment_assignee_operator_id,
                            request_note, created_by_operator_id, created_at,
                            updated_at, previous_handoff_id,
                            idempotency_key, request_hash,
                            initiated_by_operator_id,
                            previous_opportunity_owner_operator_id,
                            previous_relationship_owner_operator_id,
                            previous_responsible_operator_id
                        ) VALUES ($1,$2,$3,'pending',$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13,$14,$15,$16,$17,$18,$19,$20)
                        """,
                        handoff_id,
                        org,
                        lead["id"],
                        from_operator_id,
                        recipient["id"],
                        appointment_id,
                        1 if transfer_relationship else 0,
                        effective_owner,
                        lead.get("assigned_representative_id"),
                        expected_appt_assignee,
                        data.request_note,
                        actor_id,
                        now,
                        previous_handoff["id"] if previous_handoff else None,
                        idempotency_key,
                        req_hash if idempotency_key else None,
                        actor_id,
                        previous_opportunity_owner,
                        previous_relationship_owner,
                        previous_responsible,
                    )
                except Exception as exc:
                    if "uq_opportunity_handoffs_one_pending" in str(exc) or "unique" in str(exc).lower():
                        raise HandoffConflict("This opportunity already has a pending handoff.") from exc
                    raise
                handoff_row = {"id": handoff_id, "lead_id": lead["id"]}
                await self._record_handoff_event(
                    conn,
                    organization_id=org,
                    handoff=handoff_row,
                    event_type="created",
                    from_status=None,
                    to_status="pending",
                    actor_operator_id=actor_id,
                    from_operator_id=from_operator_id,
                    to_operator_id=recipient["id"],
                    reason=data.request_note,
                    now=now,
                    metadata={
                        "appointment_id": appointment_id,
                        "transfer_relationship": bool(transfer_relationship),
                        "lead_id": lead["id"],
                        "initiated_by_operator_id": actor_id,
                        "previous_responsible_operator_id": previous_responsible,
                    },
                )
                row = await self._fetch_handoff_row(conn, handoff_id, org)
                item = self._enrich_handoff(row)
                created_notification = {
                    "handoff_id": handoff_id,
                    "lead_id": lead["id"],
                    "lead_address": lead.get("address"),
                    "to_operator_id": recipient["id"],
                    "from_operator_id": actor_id,
                    "actor_name": current_user.get("first_name") or current_user.get("username"),
                }
                result = {"handoff": item, "history": [], "idempotent_replay": False}
        except HandoffError:
            raise
        except OwnershipTargetInvalidError as exc:
            raise HandoffValidation(str(exc)) from exc

        if created_notification:
            await self._emit(
                "handoff.created",
                organization_id=org,
                title="New opportunity handoff awaiting acceptance",
                body=(
                    f"{created_notification['actor_name'] or 'A teammate'} handed off "
                    f"{created_notification['lead_address'] or 'a property opportunity'} to you."
                ),
                entity_id=created_notification["handoff_id"],
                link=f"/leads/{created_notification['lead_id']}",
                recipient_operator_ids=[created_notification["to_operator_id"]],
            )
        return result

    # ------------------------------------------------------------------ transitions
    async def _load_for_transition(self, conn, handoff_id: str, org: str) -> tuple[dict, dict]:
        pre = await conn.fetchrow(
            "SELECT id, lead_id FROM opportunity_handoffs WHERE id = $1 AND organization_id = $2",
            handoff_id,
            org,
        )
        if not pre:
            raise HandoffNotFound("Handoff not found")
        lead = await self._fetch_lead(conn, pre["lead_id"], org, for_update=True)
        handoff = await conn.fetchrow(
            "SELECT * FROM opportunity_handoffs WHERE id = $1 AND organization_id = $2 FOR UPDATE",
            handoff_id,
            org,
        )
        if not handoff:
            raise HandoffNotFound("Handoff not found")
        return lead, dict(handoff)

    async def _require_actor_eligible(self, conn, current_user: dict, org: str) -> dict:
        op = await self._fetch_operator(conn, current_user.get("operator_id"), org)
        if not op or not _is_eligible_operator(op, org):
            raise HandoffForbidden("Your account is not eligible to act on handoffs.")
        return op

    async def accept_handoff(self, handoff_id: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        notify: list[tuple[str, dict]] = []
        async with transaction(self.db) as conn:
            # Lock order: target representative advisory lock before the lead
            # row (same order as Phase 3 inventory allocation).
            await self._acquire_target_allocation_lock(conn, actor_id, org)
            await self._require_actor_eligible(conn, current_user, org)
            lead, handoff = await self._load_for_transition(conn, handoff_id, org)
            if handoff["status"] != "pending":
                raise HandoffConflict("Only a pending handoff can be accepted (it may already be resolved).")
            if handoff["to_operator_id"] != actor_id:
                raise HandoffForbidden("Only the intended recipient may accept this handoff.")
            if int(lead.get("opportunity_reassignment_required") or 0) == 1:
                raise HandoffConflict(
                    "This opportunity requires authorized management reassignment; a pending handoff cannot accept it."
                )
            current_effective_owner = self._effective_opportunity_owner(lead)
            expected_owner = handoff.get("expected_opportunity_owner_operator_id")
            if expected_owner is None and handoff.get("previous_responsible_operator_id"):
                expected_owner = handoff.get("previous_opportunity_owner_operator_id")
            if expected_owner != current_effective_owner:
                raise HandoffConflict(
                    "Opportunity responsibility changed after this handoff was created. Refresh and coordinate with a manager."
                )
            if (
                self._is_cold_lead(lead)
                and current_effective_owner is None
                and handoff.get("previous_responsible_operator_id") is None
            ):
                raise HandoffConflict(
                    "Untouched shared inventory cannot be assigned through handoff acceptance; use Shared Inventory allocation."
                )
            if handoff.get("transfer_relationship") and handoff.get(
                "expected_relationship_owner_operator_id"
            ) != lead.get("assigned_representative_id"):
                raise HandoffConflict(
                    "Seller relationship ownership changed after this handoff was created. Refresh and coordinate with a manager."
                )
            if await self._progression_locked(conn, lead):
                raise HandoffConflict(
                    "This opportunity has reached contract/deal progression; an authorized manager must reassign responsibility."
                )
            if await self._has_active_reservation_or_call(conn, lead):
                raise HandoffConflict(
                    "This contact is on an active call or reservation; retry acceptance after it ends."
                )
            await self._enforce_unworked_allocation_capacity(
                conn, lead=lead, target_operator_id=actor_id, organization_id=org
            )
            now = _now_iso()
            await self._update_opportunity_owner(
                conn,
                lead=lead,
                new_operator_id=actor_id,
                actor_operator_id=actor_id,
                change_source="handoff_accepted",
                reason=f"Accepted opportunity handoff {handoff_id}",
                handoff_id=handoff_id,
                now=now,
            )
            relationship_transferred = False
            if handoff.get("transfer_relationship"):
                await apply_ownership_change(
                    conn,
                    entity_type="lead",
                    entity_id=lead["id"],
                    organization_id=org,
                    current_owner_operator_id=lead.get("assigned_representative_id"),
                    new_owner_operator_id=actor_id,
                    actor_operator_id=actor_id,
                    actor_role=current_user.get("role"),
                    trigger_source="handoff_accepted",
                    reason=f"Accepted opportunity handoff {handoff_id}",
                    operation_id=handoff_id,
                    now=now,
                    authorized_override=True,
                    sync_opportunity_owner=False,
                )
                relationship_transferred = True
            appointment_skipped = False
            appointment_transferred = False
            appt = None
            if handoff.get("appointment_id"):
                appt = await conn.fetchrow(
                    "SELECT * FROM events WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                    handoff["appointment_id"],
                    org,
                )
                if appt and appt.get("deleted_at") is None and appt.get("status") == "Pending":
                    expected_assignee = handoff.get("expected_appointment_assignee_operator_id")
                    current_assignee = appt.get("assigned_operator_id")
                    if current_assignee in (expected_assignee, None) and current_assignee != actor_id:
                        appointment_transferred = True
                        await conn.execute(
                            """
                            UPDATE events
                               SET assigned_operator_id = $1, assigned_by_operator_id = $2,
                                   assigned_at = $3, updated_at = $3
                             WHERE id = $4 AND status = 'Pending'
                            """,
                            actor_id,
                            actor_id,
                            now,
                            appt["id"],
                        )
                        await conn.execute(
                            """
                            INSERT INTO event_assignment_history (
                                id, event_id, previous_assignee_operator_id,
                                new_assignee_operator_id, assigned_by_operator_id, assigned_at
                            ) VALUES ($1,$2,$3,$4,$5,$6)
                            """,
                            str(uuid.uuid4()),
                            appt["id"],
                            current_assignee,
                            actor_id,
                            actor_id,
                            now,
                        )
                        await sync_sms_commitments_for_event(
                            conn, event_id=appt["id"], assigned_operator_id=actor_id
                        )
                    elif current_assignee != actor_id:
                        appointment_skipped = True
                else:
                    appointment_skipped = bool(appt)
            updated = await conn.execute(
                """
                UPDATE opportunity_handoffs
                   SET status = 'accepted', accepted_at = $1, closed_at = $1,
                       management_reassignment_needed = 0,
                       appointment_transferred_on_accept = $3,
                       updated_at = $1
                 WHERE id = $2 AND status = 'pending'
                """,
                now,
                handoff_id,
                1 if appointment_transferred else 0,
            )
            if _status_rowcount(updated) <= 0:
                raise HandoffConflict("This handoff was already resolved concurrently.")
            await self._record_handoff_event(
                conn,
                organization_id=org,
                handoff=handoff,
                event_type="accepted",
                from_status="pending",
                to_status="accepted",
                actor_operator_id=actor_id,
                from_operator_id=handoff["from_operator_id"],
                to_operator_id=handoff["to_operator_id"],
                reason=None,
                now=now,
                metadata={
                    "relationship_transferred": relationship_transferred,
                    "appointment_transfer_skipped": appointment_skipped,
                },
            )
            row = await self._fetch_handoff_row(conn, handoff_id, org)
            item = self._enrich_handoff(row)
            notify.append(
                (
                    "handoff.accepted",
                    {
                        "org": org,
                        "handoff_id": handoff_id,
                        "lead_id": lead["id"],
                        "address": lead.get("address"),
                        "from_id": handoff["from_operator_id"],
                        "to_id": actor_id,
                        "actor_name": current_user.get("first_name") or current_user.get("username"),
                    },
                )
            )
        for event_type, meta in notify:
            await self._emit(
                event_type,
                organization_id=meta["org"],
                title="Opportunity handoff accepted",
                body=(
                    f"{meta['actor_name'] or 'The recipient'} accepted the handoff for "
                    f"{meta['address'] or 'your property opportunity'}."
                ),
                entity_id=meta["handoff_id"],
                link=f"/leads/{meta['lead_id']}",
                recipient_operator_ids=[meta["from_id"]],
                exclude_operator_ids=[meta["to_id"]],
            )
        return {"handoff": item, "history": []}

    async def decline_handoff(self, handoff_id: str, reason: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        meta: dict[str, Any] = {}
        async with transaction(self.db) as conn:
            await self._require_actor_eligible(conn, current_user, org)
            lead, handoff = await self._load_for_transition(conn, handoff_id, org)
            if handoff["status"] != "pending":
                raise HandoffConflict("Only a pending handoff can be declined.")
            if handoff["to_operator_id"] != actor_id:
                raise HandoffForbidden("Only the intended recipient may decline this handoff.")
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE opportunity_handoffs
                   SET status = 'declined', response_reason = $1,
                       closed_at = $2, updated_at = $2
                 WHERE id = $3 AND status = 'pending'
                """,
                reason,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise HandoffConflict("This handoff was already resolved concurrently.")
            await self._record_handoff_event(
                conn,
                organization_id=org,
                handoff=handoff,
                event_type="declined",
                from_status="pending",
                to_status="declined",
                actor_operator_id=actor_id,
                from_operator_id=handoff["from_operator_id"],
                to_operator_id=handoff["to_operator_id"],
                reason=reason,
                now=now,
            )
            row = await self._fetch_handoff_row(conn, handoff_id, org)
            item = self._enrich_handoff(row)
            meta = {
                "org": org,
                "handoff_id": handoff_id,
                "lead_id": lead["id"],
                "address": lead.get("address"),
                "from_id": handoff["from_operator_id"],
                "reason": reason,
            }
        await self._emit(
            "handoff.declined",
            organization_id=meta["org"],
            title="Opportunity handoff declined",
            body=(
                f"Your handoff for {meta['address'] or 'a property opportunity'} was declined: "
                f"{meta['reason']}"
            ),
            entity_id=meta["handoff_id"],
            link=f"/leads/{meta['lead_id']}",
            recipient_operator_ids=[meta["from_id"]],
        )
        return {"handoff": item, "history": []}

    async def withdraw_handoff(self, handoff_id: str, reason: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        meta: dict[str, Any] = {}
        async with transaction(self.db) as conn:
            lead, handoff = await self._load_for_transition(conn, handoff_id, org)
            if handoff["status"] != "pending":
                raise HandoffConflict("Only a pending handoff can be withdrawn.")
            initiator_id = handoff.get("initiated_by_operator_id") or handoff.get("from_operator_id")
            is_sender_action = actor_id in (handoff["from_operator_id"], initiator_id)
            allowed = is_sender_action
            if not allowed and role in ("admin", "manager"):
                allowed = bool(
                    await self._can_manage_operator(current_user, handoff["from_operator_id"], conn)
                    or await self._can_manage_operator(current_user, initiator_id, conn)
                )
            if not allowed:
                raise HandoffForbidden("Only the sender/initiator (or an authorized manager) may withdraw this handoff.")
            if not is_sender_action:
                await self._require_actor_eligible(conn, current_user, org)
            now = _now_iso()
            updated = await conn.execute(
                """
                UPDATE opportunity_handoffs
                   SET status = 'withdrawn', response_reason = $1,
                       manager_assignment = CASE WHEN $2 THEN 1 ELSE manager_assignment END,
                       closed_at = $3, updated_at = $3
                 WHERE id = $4 AND status = 'pending'
                """,
                reason,
                not is_sender_action,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise HandoffConflict("This handoff was already resolved concurrently.")
            await self._record_handoff_event(
                conn,
                organization_id=org,
                handoff=handoff,
                event_type="withdrawn",
                from_status="pending",
                to_status="withdrawn",
                actor_operator_id=actor_id,
                from_operator_id=handoff["from_operator_id"],
                to_operator_id=handoff["to_operator_id"],
                reason=reason,
                now=now,
                metadata={"by_manager": not is_sender_action},
            )
            row = await self._fetch_handoff_row(conn, handoff_id, org)
            item = self._enrich_handoff(row)
            meta = {
                "org": org,
                "handoff_id": handoff_id,
                "lead_id": lead["id"],
                "address": lead.get("address"),
                "to_id": handoff["to_operator_id"],
                "reason": reason,
                "actor_id": actor_id,
            }
        if meta["to_id"] != meta["actor_id"]:
            await self._emit(
                "handoff.withdrawn",
                organization_id=meta["org"],
                title="Opportunity handoff withdrawn",
                body=(
                    f"A pending handoff for {meta['address'] or 'a property opportunity'} was withdrawn: "
                    f"{meta['reason']}"
                ),
                entity_id=meta["handoff_id"],
                link=f"/leads/{meta['lead_id']}",
                recipient_operator_ids=[meta["to_id"]],
            )
        return {"handoff": item, "history": []}

    async def return_handoff(self, handoff_id: str, reason: str, current_user: dict) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        meta: dict[str, Any] = {}
        async with transaction(self.db) as conn:
            pre = await conn.fetchrow(
                """
                SELECT previous_responsible_operator_id, previous_opportunity_owner_operator_id,
                       from_operator_id, initiated_by_operator_id
                FROM opportunity_handoffs WHERE id = $1 AND organization_id = $2
                """,
                handoff_id, org,
            )
            if pre:
                pre_prev = (
                    pre.get("previous_responsible_operator_id")
                    or pre.get("previous_opportunity_owner_operator_id")
                    or (
                        pre.get("from_operator_id")
                        if pre.get("initiated_by_operator_id") == pre.get("from_operator_id")
                        else None
                    )
                )
                await self._acquire_target_allocation_lock(conn, pre_prev, org)
            await self._require_actor_eligible(conn, current_user, org)
            lead, handoff = await self._load_for_transition(conn, handoff_id, org)
            if handoff["status"] != "accepted":
                raise HandoffConflict("Only an accepted handoff can be returned.")
            if handoff["to_operator_id"] != actor_id:
                raise HandoffForbidden("Only the receiving representative may return an accepted handoff.")
            if self._effective_opportunity_owner(lead) != actor_id:
                raise HandoffConflict(
                    "You are no longer the responsible representative for this opportunity."
                )
            if await self._progression_locked(conn, lead):
                raise HandoffConflict(
                    "This opportunity has reached contract/deal progression; returning is disabled. Ask a manager to reassign responsibility."
                )
            if await self._has_active_reservation_or_call(conn, lead):
                raise HandoffConflict(
                    "This contact is on an active call or reservation; retry return after it ends."
                )
            now = _now_iso()
            # Restore recorded original ownership context, NOT the action
            # initiator (a manager may have initiated the handoff on behalf of
            # Representative A).
            previous_id = handoff.get("previous_responsible_operator_id")
            if previous_id is None:
                previous_id = handoff.get("previous_opportunity_owner_operator_id")
            if (
                previous_id is None
                and handoff.get("initiated_by_operator_id")
                and handoff.get("initiated_by_operator_id") == handoff.get("from_operator_id")
            ):
                previous_id = handoff.get("from_operator_id")
            previous_op = await self._fetch_operator(conn, previous_id, org)
            previous_eligible = _is_eligible_operator(previous_op, org) if previous_op else False
            restored_to = previous_id if previous_eligible else None

            previous_relationship_id = handoff.get("previous_relationship_owner_operator_id")
            prev_rel_op = await self._fetch_operator(conn, previous_relationship_id, org) if previous_relationship_id else None
            previous_relationship_eligible = (
                _is_eligible_operator(prev_rel_op, org) if prev_rel_op else False
            )
            management_needed = restored_to is None
            relationship_restored = False
            relationship_management_needed = False
            if restored_to:
                await self._enforce_unworked_allocation_capacity(
                    conn, lead=lead, target_operator_id=restored_to, organization_id=org
                )

            await self._update_opportunity_owner(
                conn,
                lead=lead,
                new_operator_id=restored_to,
                actor_operator_id=actor_id,
                change_source="handoff_returned",
                reason=reason,
                handoff_id=handoff_id,
                now=now,
            )

            if handoff.get("transfer_relationship") and lead.get("assigned_representative_id") == actor_id:
                if previous_relationship_id and previous_relationship_eligible:
                    await apply_ownership_change(
                        conn,
                        entity_type="lead",
                        entity_id=lead["id"],
                        organization_id=org,
                        current_owner_operator_id=actor_id,
                        new_owner_operator_id=previous_relationship_id,
                        actor_operator_id=actor_id,
                        actor_role=current_user.get("role"),
                        trigger_source="handoff_returned",
                        reason=reason,
                        operation_id=handoff_id,
                        now=now,
                        authorized_override=True,
                        sync_opportunity_owner=False,
                    )
                    relationship_restored = True
                elif previous_relationship_id is None or not previous_relationship_eligible:
                    # Do not clear relationship ownership and release the
                    # worked contact into shared inventory; surface management
                    # reassignment while leaving a non-null relationship anchor.
                    relationship_management_needed = True
                    management_needed = True

            if management_needed:
                await conn.execute(
                    """
                    UPDATE leads
                       SET opportunity_reassignment_required = 1,
                           updated_at = $1
                     WHERE id = $2 AND organization_id = $3
                    """,
                    now,
                    lead["id"],
                    org,
                )
            else:
                await conn.execute(
                    """
                    UPDATE leads
                       SET opportunity_reassignment_required = 0,
                           updated_at = $1
                     WHERE id = $2 AND organization_id = $3
                    """,
                    now,
                    lead["id"],
                    org,
                )

            # Preserve independently assigned commitments: only the appointment
            # linked to THIS handoff follows responsibility when a previous
            # eligible owner exists. Completed/terminal/unrelated appointments
            # are never touched.
            moved_appointments: list[str] = []
            if (
                restored_to
                and handoff.get("appointment_id")
                and int(handoff.get("appointment_transferred_on_accept") or 0) == 1
            ):
                moved_appointments = await self._transfer_pending_appointments(
                    conn,
                    lead_id=lead["id"],
                    organization_id=org,
                    previous_operator_id=actor_id,
                    new_operator_id=restored_to,
                    actor_operator_id=actor_id,
                    reason=reason,
                    now=now,
                    appointment_ids=[handoff["appointment_id"]],
                )
            updated = await conn.execute(
                """
                UPDATE opportunity_handoffs
                   SET status = 'returned', response_reason = $1,
                       management_reassignment_needed = $2,
                       closed_at = $3, updated_at = $3
                 WHERE id = $4 AND status = 'accepted'
                """,
                reason,
                1 if management_needed else 0,
                now,
                handoff_id,
            )
            if _status_rowcount(updated) <= 0:
                raise HandoffConflict("This handoff was already resolved concurrently.")
            await self._record_handoff_event(
                conn,
                organization_id=org,
                handoff=handoff,
                event_type="returned",
                from_status="accepted",
                to_status="returned",
                actor_operator_id=actor_id,
                from_operator_id=actor_id,
                to_operator_id=restored_to,
                reason=reason,
                now=now,
                metadata={
                    "restored_to_operator_id": restored_to,
                    "previous_responsible_operator_id": previous_id,
                    "previous_operator_eligible": previous_eligible,
                    "relationship_restored": relationship_restored,
                    "relationship_restored_to_operator_id": previous_relationship_id if relationship_restored else None,
                    "relationship_management_needed": relationship_management_needed,
                    "moved_appointment_ids": moved_appointments,
                    "needs_management_reassignment": management_needed,
                },
            )
            row = await self._fetch_handoff_row(conn, handoff_id, org)
            item = self._enrich_handoff(row)
            manager_ids = await self._manager_recipient_ids(conn, org) if management_needed else []
            meta = {
                "org": org,
                "handoff_id": handoff_id,
                "lead_id": lead["id"],
                "address": lead.get("address"),
                "restored_to": restored_to,
                "manager_ids": manager_ids,
                "actor_id": actor_id,
                "reason": reason,
                "management_needed": management_needed,
            }
        if meta["management_needed"]:
            recipients = list(meta["manager_ids"])
            if meta["restored_to"] and meta["restored_to"] not in recipients:
                recipients.append(meta["restored_to"])
            await self._emit(
                "handoff.returned",
                organization_id=meta["org"],
                title="Opportunity needs management reassignment",
                body=(
                    f"A returned opportunity ({meta['address'] or meta['lead_id']}) needs management "
                    f"reassignment because the original owner/relationship context is unavailable or "
                    f"ineligible: {meta['reason']}"
                ),
                entity_id=meta["handoff_id"],
                link=f"/leads/{meta['lead_id']}",
                recipient_operator_ids=recipients,
                exclude_operator_ids=[meta["actor_id"]],
            )
        elif meta["restored_to"]:
            await self._emit(
                "handoff.returned",
                organization_id=meta["org"],
                title="Opportunity handoff returned",
                body=(
                    f"{meta['address'] or 'A property opportunity'} was returned to your responsibility: "
                    f"{meta['reason']}"
                ),
                entity_id=meta["handoff_id"],
                link=f"/leads/{meta['lead_id']}",
                recipient_operator_ids=[meta["restored_to"]],
                exclude_operator_ids=[meta["actor_id"]],
            )
        else:
            await self._emit(
                "handoff.returned",
                organization_id=meta["org"],
                title="Opportunity needs management reassignment",
                body=(
                    f"A returned opportunity ({meta['address'] or meta['lead_id']}) needs management reassignment: {meta['reason']}"
                ),
                entity_id=meta["handoff_id"],
                link=f"/leads/{meta['lead_id']}",
                recipient_operator_ids=meta["manager_ids"],
                exclude_operator_ids=[meta["actor_id"]],
            )
        return {"handoff": item, "history": []}

    async def reassign_handoff(
        self, handoff_id: str, to_operator_id: str, reason: str, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        notification: dict[str, Any] = {}
        async with transaction(self.db) as conn:
            # Lock order: target representative advisory lock before lead row.
            await self._acquire_target_allocation_lock(conn, to_operator_id, org)
            lead, handoff = await self._load_for_transition(conn, handoff_id, org)
            if handoff["status"] not in ("pending", "accepted"):
                raise HandoffConflict("Only pending or accepted handoffs can be reassigned.")
            status = handoff["status"]
            initiator_id = handoff.get("initiated_by_operator_id") or handoff.get("from_operator_id")
            if status == "pending":
                allowed = actor_id in (handoff["from_operator_id"], initiator_id)
                if not allowed and role in ("admin", "manager"):
                    allowed = bool(
                        await self._can_manage_operator(current_user, handoff["from_operator_id"], conn)
                        or await self._can_manage_operator(current_user, initiator_id, conn)
                    )
                if not allowed:
                    raise HandoffForbidden("Only the sender/initiator or an authorized manager may reassign a pending handoff.")
            else:
                if role not in ("admin", "manager"):
                    raise HandoffForbidden("Only a manager or administrator may reassign an accepted handoff.")
                if not await self._can_manage_operator(current_user, handoff["to_operator_id"], conn):
                    raise HandoffForbidden("This handoff is outside your authorized team scope.")
            recipient = await self._require_eligible_operator(conn, to_operator_id, org)
            if recipient["id"] == handoff["to_operator_id"]:
                raise HandoffValidation("The selected recipient is already the handoff recipient.")
            if role == "manager":
                scoped = await self._team_scope(current_user, conn) or [actor_id]
                if recipient["id"] not in scoped:
                    raise HandoffForbidden(
                        "Managers may only reassign handoffs to representatives within their team scope."
                    )
            now = _now_iso()
            if status == "pending":
                # Never refresh expected ownership snapshots: a pending
                # reassignment must preserve the original stale-state guard.
                if handoff.get("expected_opportunity_owner_operator_id") is not None and (
                    self._effective_opportunity_owner(lead)
                    != handoff.get("expected_opportunity_owner_operator_id")
                ):
                    raise HandoffConflict(
                        "Opportunity responsibility changed since this handoff was created; resolve the stale handoff instead of reassigning it."
                    )
                if handoff.get("transfer_relationship") and (
                    lead.get("assigned_representative_id")
                    != handoff.get("expected_relationship_owner_operator_id")
                ):
                    raise HandoffConflict(
                        "Seller relationship ownership changed since this handoff was created; resolve the stale handoff instead of reassigning it."
                    )
                reassigned_by_manager = actor_id not in (handoff["from_operator_id"], initiator_id)
                updated = await conn.execute(
                    """
                    UPDATE opportunity_handoffs
                       SET status = 'reassigned', response_reason = $1,
                           manager_assignment = CASE WHEN $2 THEN 1 ELSE manager_assignment END,
                           closed_at = $3, updated_at = $3
                     WHERE id = $4 AND status = 'pending'
                    """,
                    reason,
                    reassigned_by_manager,
                    now,
                    handoff_id,
                )
                if _status_rowcount(updated) <= 0:
                    raise HandoffConflict("This handoff was already resolved concurrently.")
                await self._record_handoff_event(
                    conn,
                    organization_id=org,
                    handoff=handoff,
                    event_type="reassigned",
                    from_status="pending",
                    to_status="reassigned",
                    actor_operator_id=actor_id,
                    from_operator_id=handoff["from_operator_id"],
                    to_operator_id=handoff["to_operator_id"],
                    reason=reason,
                    now=now,
                    metadata={"new_recipient_operator_id": recipient["id"]},
                )
                new_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO opportunity_handoffs (
                        id, organization_id, lead_id, status,
                        from_operator_id, to_operator_id, appointment_id,
                        transfer_relationship,
                        expected_opportunity_owner_operator_id,
                        expected_relationship_owner_operator_id,
                        expected_appointment_assignee_operator_id,
                        request_note, created_by_operator_id,
                        created_at, updated_at, previous_handoff_id,
                        initiated_by_operator_id,
                        previous_opportunity_owner_operator_id,
                        previous_relationship_owner_operator_id,
                        previous_responsible_operator_id,
                        retargeted_from_handoff_id
                    ) VALUES ($1,$2,$3,'pending',$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13,$14,$15,$16,$17,$18,$19)
                    """,
                    new_id,
                    org,
                    lead["id"],
                    handoff["from_operator_id"],
                    recipient["id"],
                    handoff.get("appointment_id"),
                    handoff.get("transfer_relationship"),
                    handoff.get("expected_opportunity_owner_operator_id"),
                    handoff.get("expected_relationship_owner_operator_id"),
                    handoff.get("expected_appointment_assignee_operator_id"),
                    handoff.get("request_note"),
                    actor_id,
                    now,
                    handoff_id,
                    actor_id,
                    handoff.get("previous_opportunity_owner_operator_id"),
                    handoff.get("previous_relationship_owner_operator_id"),
                    handoff.get("previous_responsible_operator_id"),
                    handoff_id,
                )
                await self._record_handoff_event(
                    conn,
                    organization_id=org,
                    handoff={"id": new_id, "lead_id": lead["id"]},
                    event_type="created",
                    from_status=None,
                    to_status="pending",
                    actor_operator_id=actor_id,
                    from_operator_id=handoff["from_operator_id"],
                    to_operator_id=recipient["id"],
                    reason=reason,
                    now=now,
                    metadata={"reassigned_from_handoff_id": handoff_id},
                )
                row = await self._fetch_handoff_row(conn, new_id, org)
                item = self._enrich_handoff(row)
                notification = {
                    "event": "handoff.created",
                    "title": "Reassigned opportunity handoff awaiting acceptance",
                    "recipient": recipient["id"],
                    "lead_id": lead["id"],
                    "handoff_id": new_id,
                    "address": lead.get("address"),
                }
            else:
                if self._effective_opportunity_owner(lead) != handoff["to_operator_id"]:
                    raise HandoffConflict(
                        "Opportunity responsibility changed after acceptance; refresh and use the current responsible representative."
                    )
                if await self._has_active_reservation_or_call(conn, lead):
                    raise HandoffConflict(
                        "This contact is on an active call or reservation; retry reassignment after it ends."
                    )
                await self._enforce_unworked_allocation_capacity(
                    conn, lead=lead, target_operator_id=recipient["id"], organization_id=org
                )
                await self._update_opportunity_owner(
                    conn,
                    lead=lead,
                    new_operator_id=recipient["id"],
                    actor_operator_id=actor_id,
                    change_source="handoff_reassigned",
                    reason=reason,
                    handoff_id=handoff_id,
                    now=now,
                )
                if (
                    handoff.get("transfer_relationship")
                    and lead.get("assigned_representative_id") == handoff["to_operator_id"]
                ):
                    await apply_ownership_change(
                        conn,
                        entity_type="lead",
                        entity_id=lead["id"],
                        organization_id=org,
                        current_owner_operator_id=handoff["to_operator_id"],
                        new_owner_operator_id=recipient["id"],
                        actor_operator_id=actor_id,
                        actor_role=role,
                        trigger_source="handoff_reassigned",
                        reason=reason,
                        operation_id=handoff_id,
                        now=now,
                        authorized_override=True,
                        sync_opportunity_owner=False,
                    )
                moved: list[str] = []
                if (
                    handoff.get("appointment_id")
                    and int(handoff.get("appointment_transferred_on_accept") or 0) == 1
                ):
                    moved = await self._transfer_pending_appointments(
                        conn,
                        lead_id=lead["id"],
                        organization_id=org,
                        previous_operator_id=handoff["to_operator_id"],
                        new_operator_id=recipient["id"],
                        actor_operator_id=actor_id,
                        reason=reason,
                        now=now,
                        appointment_ids=[handoff["appointment_id"]],
                    )
                await conn.execute(
                    """
                    UPDATE leads
                    SET opportunity_reassignment_required = 0, updated_at = $1
                    WHERE id = $2 AND organization_id = $3
                    """,
                    now, lead["id"], org,
                )
                updated = await conn.execute(
                    """
                    UPDATE opportunity_handoffs
                       SET status = 'reassigned', response_reason = $1,
                           manager_assignment = 1, management_reassignment_needed = 0,
                           closed_at = $2, updated_at = $2
                     WHERE id = $3 AND status = 'accepted'
                    """,
                    reason,
                    now,
                    handoff_id,
                )
                if _status_rowcount(updated) <= 0:
                    raise HandoffConflict("This handoff was already resolved concurrently.")
                await self._record_handoff_event(
                    conn,
                    organization_id=org,
                    handoff=handoff,
                    event_type="reassigned",
                    from_status="accepted",
                    to_status="reassigned",
                    actor_operator_id=actor_id,
                    from_operator_id=handoff["to_operator_id"],
                    to_operator_id=recipient["id"],
                    reason=reason,
                    now=now,
                    metadata={
                        "manager_assignment": True,
                        "new_recipient_operator_id": recipient["id"],
                        "moved_appointment_ids": moved,
                    },
                )
                row = await self._fetch_handoff_row(conn, handoff_id, org)
                item = self._enrich_handoff(row)
                notification = {
                    "event": "handoff.reassigned",
                    "title": "Opportunity responsibility assigned to you",
                    "recipient": recipient["id"],
                    "lead_id": lead["id"],
                    "handoff_id": handoff_id,
                    "address": lead.get("address"),
                    "old_recipient": handoff["to_operator_id"],
                }
        await self._emit(
            notification["event"],
            organization_id=org,
            title=notification["title"],
            body=(
                f"You now have responsibility for {notification['address'] or 'a property opportunity'} "
                f"following an authorized reassignment."
            ),
            entity_id=notification["handoff_id"],
            link=f"/leads/{notification['lead_id']}",
            recipient_operator_ids=[notification["recipient"]],
            exclude_operator_ids=[actor_id],
        )
        return {"handoff": item, "history": []}

    # ------------------------------------------------------------------ direct responsibility
    async def self_assign_opportunity(self, lead_id: str, note: Optional[str], current_user: dict) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        async with transaction(self.db) as conn:
            await self._acquire_target_allocation_lock(conn, actor_id, org)
            await self._require_actor_eligible(conn, current_user, org)
            lead = await self._fetch_lead(conn, lead_id, org, for_update=True)
            if int(lead.get("opportunity_reassignment_required") or 0) == 1:
                raise HandoffConflict(
                    "This opportunity requires authorized management reassignment and cannot be self-assigned."
                )
            effective_owner = self._effective_opportunity_owner(lead)
            if effective_owner not in (None, actor_id):
                raise HandoffForbidden(
                    "This opportunity already has a responsible representative. Request or accept a handoff instead."
                )
            pending = await conn.fetchrow(
                "SELECT id, to_operator_id FROM opportunity_handoffs WHERE lead_id = $1 AND status = 'pending'",
                lead_id,
            )
            if pending:
                if pending["to_operator_id"] == actor_id:
                    raise HandoffConflict("You have a pending incoming handoff for this opportunity; accept it instead.")
                raise HandoffConflict("This opportunity has a pending handoff; resolve it before self-assigning.")
            if effective_owner is None and self._is_cold_lead(lead):
                raise HandoffForbidden(
                    "Unowned cold/shared inventory must be allocated through Shared Inventory rather than self-assigned."
                )
            if lead.get("agent_id"):
                agent_owner = await self._agent_owner_id(conn, lead.get("agent_id"), org)
                if agent_owner and agent_owner != actor_id:
                    raise HandoffForbidden(
                        "This property belongs to an agent relationship owned by another representative; request a handoff instead."
                    )
            if await self._has_active_reservation_or_call(conn, lead):
                raise HandoffConflict(
                    "This contact is on an active call or reservation and cannot be self-assigned right now."
                )
            if lead.get("acquisition_method") != "manual_entry":
                await self._enforce_unworked_allocation_capacity(
                    conn, lead=lead, target_operator_id=actor_id, organization_id=org
                )
            now = _now_iso()
            changed = False
            if lead.get("opportunity_owner_operator_id") != actor_id:
                await self._update_opportunity_owner(
                    conn,
                    lead=lead,
                    new_operator_id=actor_id,
                    actor_operator_id=actor_id,
                    change_source="self_assignment",
                    reason=note,
                    handoff_id=None,
                    now=now,
                )
                changed = True
            # Phase 3 functional alignment: direct-to-seller lead with no
            # outreach/relationship owner also records the actor as owner.
            if (
                not lead.get("agent_id")
                and not lead.get("assigned_representative_id")
            ):
                await apply_ownership_change(
                    conn,
                    entity_type="lead",
                    entity_id=lead["id"],
                    organization_id=org,
                    current_owner_operator_id=None,
                    new_owner_operator_id=actor_id,
                    actor_operator_id=actor_id,
                    actor_role=current_user.get("role"),
                    trigger_source="self_opportunity_assignment",
                    reason=note,
                    now=now,
                    authorized_override=True,
                    sync_opportunity_owner=False,
                )
            row = await self._fetch_lead(conn, lead_id, org)
            result = {
                "lead_id": lead_id,
                "opportunity_owner_operator_id": row.get("opportunity_owner_operator_id"),
                "opportunity_owner_name": row.get("opportunity_owner_name"),
                "relationship_owner_operator_id": row.get("assigned_representative_id"),
                "changed": changed,
            }
        return result

    async def manager_assign_opportunity(
        self, lead_id: str, data: OpportunityManagerAssignRequest, current_user: dict
    ) -> dict:
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        if role not in ("admin", "manager"):
            raise HandoffForbidden("Only a manager or administrator may directly assign opportunity responsibility.")
        notification: dict[str, Any] = {}
        async with transaction(self.db) as conn:
            # Lock order: target representative advisory lock before lead row.
            await self._acquire_target_allocation_lock(conn, data.to_operator_id, org)
            lead = await self._fetch_lead(conn, lead_id, org, for_update=True)
            if await self._has_active_reservation_or_call(conn, lead):
                raise HandoffConflict(
                    "This contact is on an active call or reservation; retry reassignment after it ends."
                )
            current_owner = self._effective_opportunity_owner(lead)
            managed_context = await self._managed_context_operator(conn, lead)
            if current_owner is None and managed_context is None and self._is_cold_lead(lead):
                raise HandoffValidation(
                    "Unowned cold/shared inventory must be assigned through Shared Inventory allocation, not direct opportunity assignment."
                )
            if role == "manager":
                if not managed_context or not await self._can_manage_operator(
                    current_user, managed_context, conn
                ):
                    raise HandoffForbidden("This opportunity is outside your authorized team scope.")
            recipient = await self._require_eligible_operator(conn, data.to_operator_id, org)
            if role == "manager":
                scoped = await self._team_scope(current_user, conn) or [actor_id]
                if recipient["id"] not in scoped:
                    raise HandoffForbidden(
                        "Managers may only assign responsibility within their team scope."
                    )
            if recipient["id"] == current_owner:
                raise HandoffValidation("The selected operator is already responsible for this opportunity.")
            await self._enforce_unworked_allocation_capacity(
                conn, lead=lead, target_operator_id=recipient["id"], organization_id=org
            )
            pending = await conn.fetchrow(
                "SELECT id FROM opportunity_handoffs WHERE lead_id = $1 AND status = 'pending' FOR UPDATE",
                lead_id,
            )
            if pending:
                raise HandoffConflict(
                    "This opportunity has a pending handoff. Withdraw or reassign the handoff instead of a direct assignment."
                )
            if data.transfer_relationship and lead.get("agent_id"):
                raise HandoffValidation(
                    "Agent relationship ownership is not transferred through an opportunity assignment."
                )
            latest = await conn.fetchrow(
                """
                SELECT * FROM opportunity_handoffs
                WHERE lead_id = $1 AND organization_id = $2
                  AND status IN ('accepted','returned')
                  AND (
                    (status = 'accepted' AND to_operator_id = $3::TEXT)
                    OR (status = 'returned' AND management_reassignment_needed = 1)
                  )
                ORDER BY COALESCE(accepted_at, created_at)::timestamptz DESC, id DESC
                LIMIT 1
                FOR UPDATE
                """,
                lead["id"],
                org,
                current_owner,
            ) if current_owner else await conn.fetchrow(
                """
                SELECT * FROM opportunity_handoffs
                WHERE lead_id = $1 AND organization_id = $2
                  AND status = 'returned' AND management_reassignment_needed = 1
                ORDER BY (created_at)::timestamptz DESC, id DESC
                LIMIT 1
                FOR UPDATE
                """,
                lead["id"],
                org,
            )
            now = _now_iso()
            await self._update_opportunity_owner(
                conn,
                lead=lead,
                new_operator_id=recipient["id"],
                actor_operator_id=actor_id,
                change_source="manager_reassignment",
                reason=data.reason,
                handoff_id=latest["id"] if latest else None,
                now=now,
            )
            relationship_transferred = False
            if data.transfer_relationship and lead.get("assigned_representative_id") != recipient["id"]:
                await apply_ownership_change(
                    conn,
                    entity_type="lead",
                    entity_id=lead["id"],
                    organization_id=org,
                    current_owner_operator_id=lead.get("assigned_representative_id"),
                    new_owner_operator_id=recipient["id"],
                    actor_operator_id=actor_id,
                    actor_role=role,
                    trigger_source="manager_opportunity_reassignment",
                    reason=data.reason,
                    now=now,
                    authorized_override=True,
                    sync_opportunity_owner=False,
                )
                relationship_transferred = True
            await conn.execute(
                """
                UPDATE leads
                SET opportunity_reassignment_required = 0, updated_at = $1
                WHERE id = $2 AND organization_id = $3
                """,
                now, lead["id"], org,
            )
            # Preserve independently assigned commitments; only the appointment
            # linked to the latest accepted/returned handoff follows the
            # explicit managerial responsibility reassignment.
            moved: list[str] = []
            appointment_previous_owner = current_owner or (
                latest.get("to_operator_id") if latest else None
            )
            if (
                latest
                and latest.get("appointment_id")
                and int(latest.get("appointment_transferred_on_accept") or 0) == 1
            ):
                moved = await self._transfer_pending_appointments(
                    conn,
                    lead_id=lead["id"],
                    organization_id=org,
                    previous_operator_id=appointment_previous_owner,
                    new_operator_id=recipient["id"],
                    actor_operator_id=actor_id,
                    reason=data.reason,
                    now=now,
                    appointment_ids=[latest["appointment_id"]],
                )
            if latest:
                if latest["status"] == "accepted":
                    await conn.execute(
                        """
                        UPDATE opportunity_handoffs
                           SET status = 'reassigned', response_reason = $1,
                               manager_assignment = 1, management_reassignment_needed = 0,
                               closed_at = $2, updated_at = $2
                         WHERE id = $3
                        """,
                        data.reason,
                        now,
                        latest["id"],
                    )
                else:
                    await conn.execute(
                        """
                        UPDATE opportunity_handoffs
                           SET response_reason = COALESCE(response_reason, $1),
                               manager_assignment = 1, management_reassignment_needed = 0,
                               updated_at = $2
                         WHERE id = $3
                        """,
                        data.reason,
                        now,
                        latest["id"],
                    )
                await self._record_handoff_event(
                    conn,
                    organization_id=org,
                    handoff=dict(latest),
                    event_type="reassigned",
                    from_status=latest["status"],
                    to_status=latest["status"] if latest["status"] == "returned" else "reassigned",
                    actor_operator_id=actor_id,
                    from_operator_id=current_owner,
                    to_operator_id=recipient["id"],
                    reason=data.reason,
                    now=now,
                    metadata={
                        "manager_direct_assignment": True,
                        "new_recipient_operator_id": recipient["id"],
                        "moved_appointment_ids": moved,
                    },
                )
            row = await self._fetch_lead(conn, lead_id, org)
            result = {
                "lead_id": lead_id,
                "opportunity_owner_operator_id": row.get("opportunity_owner_operator_id"),
                "opportunity_owner_name": row.get("opportunity_owner_name"),
                "relationship_owner_operator_id": row.get("assigned_representative_id"),
                "relationship_transferred": relationship_transferred,
                "moved_appointment_ids": moved,
                "manager_assignment": True,
            }
            notification = {
                "recipient": recipient["id"],
                "lead_id": lead_id,
                "address": lead.get("address"),
                "previous": current_owner,
                "reason": data.reason,
            }
        await self._emit(
            "handoff.assigned",
            organization_id=org,
            title="Opportunity responsibility assigned to you",
            body=(
                f"A manager assigned you responsibility for {notification['address'] or 'a property opportunity'}: "
                f"{notification['reason']}"
            ),
            entity_id=lead_id,
            link=f"/leads/{notification['lead_id']}",
            recipient_operator_ids=[notification["recipient"]],
            exclude_operator_ids=[actor_id],
        )
        return result
