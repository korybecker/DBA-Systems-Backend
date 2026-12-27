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
        SET assigned_representative_id = $1, updated_at = $2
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
        SET assigned_representative_id = $1, updated_at = $2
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
) -> None:
    """Persist one ownership audit row (previous, new, actor, timestamp)."""
    await executor.execute(
        """
        INSERT INTO relationship_ownership_history (
            id, organization_id, entity_type, entity_id,
            previous_owner_operator_id, new_owner_operator_id,
            changed_by_operator_id, action, trigger_source, reason,
            operation_id, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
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
    )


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
) -> dict:
    """
    Validate and persist a manual ownership change, returning a result dict.

    The caller is responsible for passing the entity's current owner and org;
    this helper enforces role/team rules, validates the target operator, writes
    the conditional UPDATE, and records the audit history.

    Transfers between employees and removals of an existing owner require a
    free-text reason (Phase 1 rule); initial assignment/self-assignment of an
    unassigned relationship does not.
    """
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
    timestamp = now or datetime.now(timezone.utc).isoformat()
    result = await executor.execute(
        sql,
        new_owner_operator_id,
        timestamp,
        entity_id,
        organization_id,
    )
    if _status_rowcount(result) <= 0:
        raise LookupError(entity_id)

    if current_owner_operator_id is None and new_owner_operator_id is not None:
        action = "assigned"
    elif new_owner_operator_id is None:
        action = "removed"
    else:
        action = "reassigned"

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
    )
    return {
        "entity_type": entity_type,
        "entity_id": entity_id,
        "previous_owner_operator_id": current_owner_operator_id,
        "new_owner_operator_id": new_owner_operator_id,
        "changed": True,
    }
