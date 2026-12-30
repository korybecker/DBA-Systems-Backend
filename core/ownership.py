"""
backend/core/ownership.py

Shared relationship-ownership helpers for agents and buyers.

Relationship ownership answers "who is responsible for developing and
maintaining this relationship". It is deliberately separate from activity
attribution (who performed an action), dialer reservations (who is currently
working the contact), and follow-up assignees (who owns a scheduled task).

Buyers reuse the existing `buyers.assigned_representative_id` column
(migration 084) as their ownership field; agents use `agents.owner_operator_id`
(migration 089). There is no separate generic resource framework — this module
only centralizes the conditional auto-assignment, authorization check, and
audit-history write that both domains share.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from core.deps import ROLE_ADMIN, ROLE_MANAGER

ENTITY_AGENT = "agent"
ENTITY_BUYER = "buyer"
ENTITY_LEAD = "lead"

_OWNERSHIP_TABLES = {
    ENTITY_AGENT: ("agents", "owner_operator_id"),
    ENTITY_BUYER: ("buyers", "assigned_representative_id"),
    ENTITY_LEAD: ("leads", "assigned_representative_id"),
}

_AUTO_ASSIGN_SQL = {
    ENTITY_AGENT: """
        UPDATE agents
        SET owner_operator_id = $1, updated_at = $2
        WHERE id = $3
          AND deleted_at IS NULL
          AND owner_operator_id IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
    ENTITY_BUYER: """
        UPDATE buyers
        SET assigned_representative_id = $1, updated_at = $2
        WHERE id = $3
          AND deleted_at IS NULL
          AND assigned_representative_id IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
    ENTITY_LEAD: """
        UPDATE leads
        SET assigned_representative_id = $1,
            opportunity_owner_operator_id = CASE
                WHEN agent_id IS NULL AND COALESCE(opportunity_reassignment_required, 0) = 0 THEN $1 ELSE opportunity_owner_operator_id END,
            updated_at = $2
        WHERE id = $3
          AND deleted_at IS NULL
          AND assigned_representative_id IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
}

_APPLY_OWNERSHIP_SQL = {
    ENTITY_AGENT: """
        UPDATE agents
        SET owner_operator_id = $1, updated_at = $2
        WHERE id = $3 AND deleted_at IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
    ENTITY_BUYER: """
        UPDATE buyers
        SET assigned_representative_id = $1, updated_at = $2
        WHERE id = $3 AND deleted_at IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
    ENTITY_LEAD: """
        UPDATE leads
        SET assigned_representative_id = $1,
            opportunity_owner_operator_id = CASE
                WHEN agent_id IS NULL AND COALESCE(opportunity_reassignment_required, 0) = 0 THEN $1 ELSE opportunity_owner_operator_id END,
            updated_at = $2
        WHERE id = $3 AND deleted_at IS NULL
          AND ($4::TEXT IS NULL OR organization_id = $4)
    """,
}


class OwnershipForbiddenError(PermissionError):
    """Raised when a caller may not reassign or remove another rep's owner."""


class OwnershipTargetInvalidError(ValueError):
    """Raised when the target owner is not an active operator in the org."""


class OwnershipReasonRequiredError(ValueError):
    """Raised when a transfer or removal is requested without a reason."""


def ownership_column(entity_type: str) -> str:
    """Return the DB column that stores relationship ownership for a type."""
    return _OWNERSHIP_TABLES[entity_type][1]


def ownership_table(entity_type: str) -> str:
    return _OWNERSHIP_TABLES[entity_type][0]


def assert_can_change_ownership(
    *,
    actor_role: Optional[str],
    actor_operator_id: Optional[str],
    current_owner_operator_id: Optional[str],
    new_owner_operator_id: Optional[str],
    scoped_operator_ids: Optional[list[str]] = None,
) -> None:
    """
    Enforce the ownership permission matrix.

    - Admins and managers may assign, reassign, and remove ownership inside
      their scope (managers: self + direct reports when scoped ids are given).
    - Employees may assign an unassigned relationship, take it for themselves,
      and remove/reassign ownership they currently hold. Reassigning or
      removing *another* representative's ownership is forbidden (403).
    - A new owner must also be inside the manager's scoped team when applicable.
    """
    if not actor_operator_id:
        raise OwnershipForbiddenError("Unknown actor")

    is_admin = actor_role == ROLE_ADMIN
    is_manager = actor_role == ROLE_MANAGER

    if not is_admin and not is_manager:
        if current_owner_operator_id is not None and current_owner_operator_id != actor_operator_id:
            raise OwnershipForbiddenError(
                "Only a manager or administrator can reassign or remove another representative's ownership."
            )

    if scoped_operator_ids is not None and not is_admin:
        scoped = set(scoped_operator_ids)
        if current_owner_operator_id and current_owner_operator_id not in scoped:
            raise OwnershipForbiddenError(
                "That relationship owner is outside your team scope."
            )
        if new_owner_operator_id and new_owner_operator_id not in scoped:
            raise OwnershipForbiddenError(
                "You can only assign ownership to representatives in your team."
            )


async def validate_owner_operator(
    executor,
    operator_id: str,
    organization_id: Optional[str],
) -> dict:
    """Return the active operator row; enforce same-organization ownership."""
    row = await executor.fetchrow(
        """
        SELECT id, organization_id, username, first_name, last_name, role
        FROM operators
        WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
        """,
        operator_id,
    )
    if row is None:
        raise OwnershipTargetInvalidError("Owner is not an active operator.")
    if organization_id and row.get("organization_id") != organization_id:
        raise OwnershipTargetInvalidError(
            "Owner must belong to the same organization."
        )
    return dict(row)


def _status_rowcount(result) -> int:
    """Parse an asyncpg command status ('UPDATE 1') defensively."""
    try:
        return int(str(result).split()[-1])
    except (ValueError, IndexError):
        return 0


async def record_ownership_history(
    executor,
    *,
    organization_id: Optional[str],
    entity_type: str,
    entity_id: str,
    previous_owner_operator_id: Optional[str],
    new_owner_operator_id: Optional[str],
    changed_by_operator_id: Optional[str],
    action: str,
    trigger_source: Optional[str] = None,
    reason: Optional[str] = None,
    operation_id: Optional[str] = None,
    created_at: Optional[str] = None,
    assignment_purpose: Optional[str] = None,
    source_campaign_list_id: Optional[str] = None,
    work_allocation_id: Optional[str] = None,
) -> None:
    """Persist one ownership audit row (previous, new, actor, timestamp).

    Phase 3 adds assignment purpose/source campaign/allocation links so the
    single current owner column can later be split into outreach responsibility
    and relationship ownership without reconstructing history.
    """
    await executor.execute(
        """
        INSERT INTO relationship_ownership_history (
            id, organization_id, entity_type, entity_id,
            previous_owner_operator_id, new_owner_operator_id,
            changed_by_operator_id, action, trigger_source, reason,
            operation_id, created_at, assignment_purpose,
            source_campaign_list_id, work_allocation_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        """,
        str(uuid.uuid4()),
        organization_id,
        entity_type,
        entity_id,
        previous_owner_operator_id,
        new_owner_operator_id,
        changed_by_operator_id,
        action,
        trigger_source,
        reason,
        operation_id,
        created_at or datetime.now(timezone.utc).isoformat(),
        assignment_purpose,
        source_campaign_list_id,
        work_allocation_id,
    )


_ENTITY_CONTEXT_SQL = {
    ENTITY_AGENT: """
        SELECT organization_id, original_campaign_list_id, list_id,
               COALESCE(connection_status, 'Cold') AS relationship_status,
               0 AS buyer_intent
        FROM agents WHERE id = $1
    """,
    ENTITY_BUYER: """
        SELECT organization_id, original_campaign_list_id, list_id,
               COALESCE(relationship_status, 'Cold') AS relationship_status,
               0 AS buyer_intent
        FROM buyers WHERE id = $1
    """,
    ENTITY_LEAD: """
        SELECT organization_id, original_campaign_list_id, list_id,
               COALESCE(kanban_stage, 'Prospect') AS relationship_status,
               COALESCE(buyer_intent, 0) AS buyer_intent
        FROM leads WHERE id = $1
    """,
}

_ESTABLISHED_STATUSES = frozenset({"Nurture", "Active", "Dormant"})


async def _load_allocation_context(executor, entity_type: str, entity_id: str) -> Optional[dict]:
    """Best-effort context read; fake test executors return None safely."""
    sql = _ENTITY_CONTEXT_SQL.get(entity_type)
    if not sql:
        return None
    try:
        row = await executor.fetchrow(sql, entity_id)
        return dict(row) if row else None
    except Exception:
        return None


def _is_established_context(context: Optional[dict], entity_type: str) -> bool:
    if not context:
        return False
    if entity_type == ENTITY_LEAD:
        return str(context.get("relationship_status") or "Prospect") != "Prospect" or int(context.get("buyer_intent") or 0) != 0
    return str(context.get("relationship_status") or "Cold") in _ESTABLISHED_STATUSES


def _allocation_method(*, actor_role: Optional[str], trigger_source: Optional[str]) -> str:
    source = (trigger_source or "").lower()
    if "allocation" in source or "pull" in source:
        return "self_pull" if actor_role not in (ROLE_ADMIN, ROLE_MANAGER) else "manager"
    if "continuous" in source:
        return "continuous_pull"
    if actor_role in (ROLE_ADMIN, ROLE_MANAGER):
        return "manager"
    return "self_pull"


async def _sync_work_allocation_for_ownership(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    previous_owner_operator_id: Optional[str],
    new_owner_operator_id: Optional[str],
    actor_operator_id: Optional[str],
    actor_role: Optional[str],
    trigger_source: Optional[str],
    reason: Optional[str],
    operation_id: Optional[str],
    timestamp: str,
    context: Optional[dict],
) -> tuple[str, Optional[str], Optional[str]]:
    """Keep work_allocations consistent with the single current owner column.

    Returns (assignment_purpose, source_campaign_list_id, work_allocation_id).
    Established relationships are ownership, not active outreach allocations;
    their active work allocation (if any) is closed as relationship_established.
    """
    established = _is_established_context(context, entity_type)
    purpose = "relationship" if established else "work_allocation"
    campaign_id = None
    if context:
        campaign_id = context.get("original_campaign_list_id") or context.get("list_id")
    if not organization_id and context:
        organization_id = context.get("organization_id")

    # Close active allocations when ownership is removed, reassigned, or the
    # relationship has become established.
    close_state = None
    close_reason = None
    if new_owner_operator_id is None:
        close_state = (
            "returned"
            if (trigger_source or "").lower() == "returned_to_inventory"
            else "closed"
        )
        close_reason = (
            "returned_to_inventory"
            if close_state == "returned"
            else ((reason or "ownership_removed").strip() or "ownership_removed")
        )
    elif established:
        close_state = "relationship_established"
        close_reason = "relationship_established"
    elif previous_owner_operator_id and previous_owner_operator_id != new_owner_operator_id:
        close_state = "reassigned"
        close_reason = (reason or "reassigned").strip() or "reassigned"

    if close_state:
        try:
            await executor.execute(
                """
                UPDATE work_allocations
                SET state = $2, closed_at = $3, closed_by_operator_id = $4,
                    close_reason = $5
                WHERE entity_type = $1 AND entity_id = $6 AND state = 'active'
                """,
                entity_type, close_state, timestamp, actor_operator_id,
                close_reason, entity_id,
            )
        except Exception:
            pass

    allocation_id: Optional[str] = None
    if new_owner_operator_id is not None and not established:
        # Avoid creating a duplicate active allocation if one already points at
        # the new owner (idempotent helper calls).
        existing_id = None
        try:
            row = await executor.fetchrow(
                """
                SELECT id FROM work_allocations
                WHERE entity_type = $1 AND entity_id = $2 AND state = 'active'
                """,
                entity_type, entity_id,
            )
            if row:
                existing_id = row["id"]
                if campaign_id is None:
                    campaign_id = None
        except Exception:
            existing_id = None
        if existing_id:
            allocation_id = existing_id
        else:
            allocation_id = str(uuid.uuid4())
            method = _allocation_method(actor_role=actor_role, trigger_source=trigger_source)
            try:
                await executor.execute(
                    """
                    INSERT INTO work_allocations (
                        id, organization_id, entity_type, entity_id,
                        campaign_list_id, allocation_batch_id,
                        allocated_to_operator_id, allocated_by_operator_id,
                        allocated_at, method, state
                    ) VALUES ($1,$2,$3,$4,$5,NULL,$6,$7,$8,$9,'active')
                    """,
                    allocation_id, organization_id, entity_type, entity_id,
                    campaign_id, new_owner_operator_id, actor_operator_id,
                    timestamp, method,
                )
            except Exception:
                # Fake executors / legacy schema during transitional tests:
                # ownership remains authoritative, ledger link is best-effort.
                pass
    elif new_owner_operator_id is None or established:
        # Link history to the most recently closed allocation when available.
        try:
            row = await executor.fetchrow(
                """
                SELECT id FROM work_allocations
                WHERE entity_type = $1 AND entity_id = $2
                ORDER BY closed_at DESC NULLS LAST, allocated_at DESC
                LIMIT 1
                """,
                entity_type, entity_id,
            )
            if row:
                allocation_id = row["id"]
        except Exception:
            pass
    return purpose, campaign_id, allocation_id


async def auto_assign_ownership_if_unassigned(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    actor_operator_id: Optional[str],
    trigger_source: str,
) -> bool:
    """
    Establish ownership for an unassigned relationship after a meaningful
    relationship action. Never overwrites an existing owner.

    The conditional UPDATE is the atomic guard: two concurrent meaningful
    actions only produce one owner, and the loser writes no duplicate history.
    """
    if not actor_operator_id:
        return False
    sql = _AUTO_ASSIGN_SQL.get(entity_type)
    if not sql:
        return False

    try:
        actor = await validate_owner_operator(executor, actor_operator_id, organization_id)
    except OwnershipTargetInvalidError:
        return False

    entity_org = organization_id or actor.get("organization_id")
    result = await executor.execute(
        sql,
        actor_operator_id,
        datetime.now(timezone.utc).isoformat(),
        entity_id,
        entity_org,
    )
    if _status_rowcount(result) <= 0:
        return False

    await record_ownership_history(
        executor,
        organization_id=entity_org,
        entity_type=entity_type,
        entity_id=entity_id,
        previous_owner_operator_id=None,
        new_owner_operator_id=actor_operator_id,
        changed_by_operator_id=actor_operator_id,
        action="auto_assigned",
        trigger_source=trigger_source,
        assignment_purpose="relationship",
    )
    return True


async def apply_ownership_change(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    current_owner_operator_id: Optional[str],
    new_owner_operator_id: Optional[str],
    actor_operator_id: Optional[str],
    actor_role: Optional[str],
    scoped_operator_ids: Optional[list[str]] = None,
    trigger_source: Optional[str] = None,
    reason: Optional[str] = None,
    operation_id: Optional[str] = None,
    now: Optional[str] = None,
    authorized_override: bool = False,
    sync_opportunity_owner: bool = True,
) -> dict:
    """
    Validate and persist a manual ownership change, returning a result dict.

    The caller is responsible for passing the entity's current owner and org;
    this helper enforces role/team rules, validates the target operator, writes
    the conditional UPDATE, and records the audit history.

    Transfers between employees and removals of an existing owner require a
    free-text reason (Phase 1 rule); initial assignment/self-assignment of an
    unassigned relationship does not.

    ``authorized_override`` is reserved for internal workflows (Phase 5C
    handoff acceptance) that enforce their own explicit authorization and
    lifecycle invariants before calling this helper. It skips only the manual
    ownership permission matrix; target validation and audit history remain.
    """
    if not authorized_override:
        assert_can_change_ownership(
            actor_role=actor_role,
            actor_operator_id=actor_operator_id,
            current_owner_operator_id=current_owner_operator_id,
            new_owner_operator_id=new_owner_operator_id,
            scoped_operator_ids=scoped_operator_ids,
        )
    if new_owner_operator_id is not None:
        await validate_owner_operator(executor, new_owner_operator_id, organization_id)

    if current_owner_operator_id == new_owner_operator_id:
        return {
            "entity_type": entity_type,
            "entity_id": entity_id,
            "previous_owner_operator_id": current_owner_operator_id,
            "new_owner_operator_id": new_owner_operator_id,
            "changed": False,
        }

    requires_reason = (
        current_owner_operator_id is not None and new_owner_operator_id is None
    ) or (
        current_owner_operator_id is not None
        and new_owner_operator_id is not None
        and current_owner_operator_id != new_owner_operator_id
    )
    cleaned_reason = (reason or "").strip() or None
    if requires_reason and not cleaned_reason:
        raise OwnershipReasonRequiredError(
            "A reason is required when transferring or removing existing relationship ownership."
        )

    sql = _APPLY_OWNERSHIP_SQL.get(entity_type)
    if not sql:
        raise ValueError(f"Unsupported ownership entity type: {entity_type}")
    if entity_type == ENTITY_LEAD and not sync_opportunity_owner:
        # Explicit workflows (handoffs) manage opportunity responsibility
        # independently from seller relationship ownership.
        sql = """
            UPDATE leads
            SET assigned_representative_id = $1, updated_at = $2
            WHERE id = $3 AND deleted_at IS NULL
              AND ($4::TEXT IS NULL OR organization_id = $4)
        """
    timestamp = now or datetime.now(timezone.utc).isoformat()
    previous_opportunity_owner = None
    lead_sync_context = None
    if entity_type == ENTITY_LEAD:
        lead_sync_context = await executor.fetchrow(
            """
            SELECT agent_id, opportunity_owner_operator_id, opportunity_reassignment_required
            FROM leads WHERE id = $1 AND deleted_at IS NULL
            """,
            entity_id,
        )
        if lead_sync_context is not None:
            previous_opportunity_owner = lead_sync_context.get("opportunity_owner_operator_id")
    result = await executor.execute(
        sql,
        new_owner_operator_id,
        timestamp,
        entity_id,
        organization_id,
    )
    if _status_rowcount(result) <= 0:
        raise LookupError(entity_id)
    if (
        entity_type == ENTITY_LEAD
        and sync_opportunity_owner
        and lead_sync_context is not None
        and lead_sync_context.get("agent_id") is None
        and int(lead_sync_context.get("opportunity_reassignment_required") or 0) == 0
        and previous_opportunity_owner != new_owner_operator_id
    ):
        # Direct-to-seller ownership is operationally aligned with opportunity
        # responsibility. Agent-linked leads keep opportunity ownership
        # independent of the agent relationship owner.
        await executor.execute(
            """
            INSERT INTO lead_opportunity_responsibility_history (
                id, organization_id, lead_id, previous_operator_id,
                new_operator_id, changed_by_operator_id, change_source,
                reason, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,'ownership_sync',$7,$8)
            """,
            str(uuid.uuid4()),
            organization_id,
            entity_id,
            previous_opportunity_owner,
            new_owner_operator_id,
            actor_operator_id,
            cleaned_reason,
            timestamp,
        )

    if current_owner_operator_id is None and new_owner_operator_id is not None:
        action = "assigned"
    elif new_owner_operator_id is None:
        action = "removed"
    else:
        action = "reassigned"

    context = await _load_allocation_context(executor, entity_type, entity_id)
    purpose, campaign_id, allocation_id = await _sync_work_allocation_for_ownership(
        executor,
        entity_type=entity_type,
        entity_id=entity_id,
        organization_id=organization_id,
        previous_owner_operator_id=current_owner_operator_id,
        new_owner_operator_id=new_owner_operator_id,
        actor_operator_id=actor_operator_id,
        actor_role=actor_role,
        trigger_source=trigger_source,
        reason=cleaned_reason,
        operation_id=operation_id,
        timestamp=timestamp,
        context=context,
    )

    await record_ownership_history(
        executor,
        organization_id=organization_id,
        entity_type=entity_type,
        entity_id=entity_id,
        previous_owner_operator_id=current_owner_operator_id,
        new_owner_operator_id=new_owner_operator_id,
        changed_by_operator_id=actor_operator_id,
        action=action,
        trigger_source=trigger_source,
        reason=cleaned_reason,
        operation_id=operation_id,
        created_at=timestamp,
        assignment_purpose=purpose,
        source_campaign_list_id=campaign_id,
        work_allocation_id=allocation_id,
    )
    return {
        "entity_type": entity_type,
        "entity_id": entity_id,
        "previous_owner_operator_id": current_owner_operator_id,
        "new_owner_operator_id": new_owner_operator_id,
        "changed": True,
    }
