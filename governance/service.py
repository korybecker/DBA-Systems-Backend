"""Governance service for delegated global suppression authority and audit."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from core.db import transaction
from governance.audit import (
    AUDIT_ACTION_GRANT_CREATED,
    AUDIT_ACTION_GRANT_REVOKED,
    insert_governance_audit,
    lock_governance,
    parse_jsonb,
)
from governance.authority import (
    load_operator_context,
    operator_context_eligible,
    resolve_actor_global_authority,
)
from governance.errors import ERROR_BASE, GovernanceError


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _value(row: Any, key: str, default: Any = None) -> Any:
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[key]
    except (KeyError, TypeError):
        return default


def _require_text(value: Any, field: str) -> str:
    cleaned = str(value or "").strip()
    if not cleaned:
        raise GovernanceError(
            422,
            f"{ERROR_BASE}/validation",
            "Input Validation Failed",
            f"{field} is required.",
        )
    return cleaned


def _operator_eligible_sql(op_alias: str, org_alias: str) -> str:
    truthy = "('1','true','t','yes','on')"
    return f"""(
        {op_alias}.id IS NOT NULL
        AND ({op_alias}.deleted_at IS NULL OR btrim({op_alias}.deleted_at) = '')
        AND lower(coalesce({op_alias}.is_active::text, '')) IN {truthy}
        AND nullif(btrim(coalesce({op_alias}.organization_id, '')), '') IS NOT NULL
        AND {org_alias}.id IS NOT NULL
        AND lower(coalesce({org_alias}.is_approved::text, '')) IN {truthy}
        AND lower(coalesce({org_alias}.is_demo::text, '')) NOT IN {truthy}
        AND btrim({op_alias}.organization_id) <> 'org-demo-sandbox'
        AND btrim({op_alias}.organization_id) NOT LIKE 'training-sandbox-%'
        AND (
            lower(coalesce({op_alias}.training_required::text, '')) NOT IN {truthy}
            OR (
                {op_alias}.training_qualified_at IS NOT NULL
                AND btrim({op_alias}.training_qualified_at) <> ''
                AND lower(coalesce(
                    {op_alias}.training_requalification_required::text, ''
                )) NOT IN {truthy}
            )
        )
    )"""


_GRANTOR_ELIGIBLE_SQL = _operator_eligible_sql("go", "gorg")
_DELEGATE_ELIGIBLE_SQL = _operator_eligible_sql("de", "dorg")
_DESIGNATION_BOUND_SQL = """(
    g.granted_by_designation_id IS NOT NULL
    AND btrim(g.granted_by_designation_id) <> ''
    AND d.id IS NOT NULL
    AND d.operator_id = g.granted_by_operator_id
)"""

_GRANT_OUTSTANDING_SQL = "(g.revoked_at IS NULL)"
_GRANT_EFFECTIVE_SQL = f"""(
    {_GRANT_OUTSTANDING_SQL}
    AND g.suspended_at IS NULL
    AND {_DESIGNATION_BOUND_SQL}
    AND d.removed_at IS NULL
    AND d.suspended_at IS NULL
    AND {_GRANTOR_ELIGIBLE_SQL}
    AND {_DELEGATE_ELIGIBLE_SQL}
)"""

_GRANT_EFFECTIVE_STATUS_SQL = f"""CASE
    WHEN g.revoked_at IS NOT NULL THEN 'revoked'
    WHEN g.suspended_at IS NOT NULL THEN 'suspended'
    WHEN g.granted_by_designation_id IS NULL
         OR btrim(g.granted_by_designation_id) = '' THEN 'designation_unbound'
    WHEN d.id IS NULL THEN 'designation_missing'
    WHEN d.operator_id <> g.granted_by_operator_id THEN 'designation_mismatch'
    WHEN d.removed_at IS NOT NULL THEN 'designation_removed'
    WHEN d.suspended_at IS NOT NULL THEN 'designation_suspended'
    WHEN NOT {_GRANTOR_ELIGIBLE_SQL} THEN 'grantor_ineligible'
    WHEN NOT {_DELEGATE_ELIGIBLE_SQL} THEN 'delegate_ineligible'
    ELSE 'effective'
END"""

_GRANT_SELECT_SQL = f"""
    SELECT g.*,
           {_GRANT_OUTSTANDING_SQL} AS outstanding,
           {_GRANT_EFFECTIVE_SQL} AS effective,
           {_GRANT_EFFECTIVE_STATUS_SQL} AS effective_status
    FROM global_suppression_grants g
    LEFT JOIN system_owner_designations d
           ON d.id = g.granted_by_designation_id
    LEFT JOIN operators go ON go.id = g.granted_by_operator_id
    LEFT JOIN organizations gorg ON gorg.id = go.organization_id
    LEFT JOIN operators de ON de.id = g.delegate_operator_id
    LEFT JOIN organizations dorg ON dorg.id = de.organization_id
"""


def _serialize_grant(row: Any) -> dict:
    revoked_at = _value(row, "revoked_at")
    suspended_at = _value(row, "suspended_at")
    effective_value = _value(row, "effective")
    effective = (
        bool(effective_value)
        if effective_value is not None
        else revoked_at is None and suspended_at is None
    )
    outstanding_value = _value(row, "outstanding")
    outstanding = (
        bool(outstanding_value)
        if outstanding_value is not None
        else revoked_at is None
    )
    effective_status = _value(row, "effective_status") or (
        "effective"
        if effective
        else "revoked"
        if revoked_at is not None
        else "suspended"
        if suspended_at is not None
        else "inactive"
    )
    return {
        "id": _value(row, "id"),
        "delegate_operator_id": _value(row, "delegate_operator_id"),
        "delegate_identity": _value(row, "delegate_identity"),
        "granted_by_operator_id": _value(row, "granted_by_operator_id"),
        "granted_by_identity": _value(row, "granted_by_identity"),
        "granted_by_designation_id": _value(row, "granted_by_designation_id"),
        "granted_at": _value(row, "granted_at"),
        "reason": _value(row, "reason"),
        "active": effective,
        "effective": effective,
        "outstanding": outstanding,
        "effective_status": effective_status,
        "suspended_at": suspended_at,
        "suspension_reason": _value(row, "suspension_reason"),
        "revoked_at": revoked_at,
        "revoked_by_operator_id": _value(row, "revoked_by_operator_id"),
        "revoked_by_identity": _value(row, "revoked_by_identity"),
        "revocation_reason": _value(row, "revocation_reason"),
    }


def _serialize_owner(row: Any) -> dict:
    removed_at = _value(row, "removed_at")
    suspended_at = _value(row, "suspended_at")
    return {
        "id": _value(row, "id"),
        "operator_id": _value(row, "operator_id"),
        "operator_identity": _value(row, "operator_identity"),
        "designated_by_identity": _value(row, "designated_by_identity"),
        "designated_at": _value(row, "designated_at"),
        "reason": _value(row, "reason"),
        "evidence_reference": _value(row, "evidence_reference"),
        "active": removed_at is None and suspended_at is None,
        "suspended_at": suspended_at,
        "suspension_reason": _value(row, "suspension_reason"),
        "removed_at": removed_at,
        "removed_by_identity": _value(row, "removed_by_identity"),
        "removal_reason": _value(row, "removal_reason"),
    }


def _serialize_audit(row: Any) -> dict:
    return {
        "id": _value(row, "id"),
        "seq": int(_value(row, "seq") or 0),
        "organization_id": _value(row, "organization_id"),
        "actor_organization_id": _value(row, "actor_organization_id"),
        "action": _value(row, "action"),
        "actor_operator_id": _value(row, "actor_operator_id"),
        "actor_identity": _value(row, "actor_identity"),
        "target_type": _value(row, "target_type"),
        "target_id": _value(row, "target_id"),
        "target_operator_id": _value(row, "target_operator_id"),
        "target_identity": _value(row, "target_identity"),
        "reason": _value(row, "reason"),
        "previous_state": parse_jsonb(_value(row, "previous_state")),
        "new_state": parse_jsonb(_value(row, "new_state")),
        "evidence": parse_jsonb(_value(row, "evidence")),
        "created_at": _value(row, "created_at"),
    }


class GovernanceService:
    def __init__(self, db):
        self.db = db

    async def assert_system_owner(self, actor: dict) -> dict:
        authority = await resolve_actor_global_authority(self.db, actor)
        if authority is None or authority.kind != "owner":
            raise GovernanceError(
                403,
                f"{ERROR_BASE}/forbidden",
                "Forbidden",
                "System owner authority required.",
            )
        return {
            "operator_id": authority.operator_id,
            "operator_identity": authority.operator_identity,
        }

    async def _require_owner(self, conn, actor: dict) -> dict:
        authority = await resolve_actor_global_authority(conn, actor, lock=True)
        if authority is None or authority.kind != "owner":
            raise GovernanceError(
                403,
                f"{ERROR_BASE}/forbidden",
                "Forbidden",
                "System owner authority required.",
            )
        return {
            "operator_id": authority.operator_id,
            "operator_identity": authority.operator_identity,
            "organization_id": authority.organization_id,
            "designation_id": authority.designation_id,
        }

    async def grant_delegated_authority(
        self,
        actor: dict,
        *,
        delegate_operator_id: str,
        reason: str,
    ) -> dict:
        delegate_id = _require_text(delegate_operator_id, "delegate_operator_id")
        why = _require_text(reason, "reason")
        actor_id = str((actor or {}).get("operator_id") or "").strip()
        if actor_id and delegate_id == actor_id:
            raise GovernanceError(
                422,
                f"{ERROR_BASE}/validation",
                "Input Validation Failed",
                "System owners cannot grant delegated authority to themselves.",
            )
        async with transaction(self.db) as conn:
            await lock_governance(conn)
            owner = await self._require_owner(conn, actor)
            if not owner.get("designation_id"):
                raise GovernanceError(
                    403,
                    f"{ERROR_BASE}/forbidden",
                    "Forbidden",
                    "System owner authority required.",
                )
            ctx = await load_operator_context(conn, delegate_id, lock=True)
            if ctx is None:
                raise GovernanceError(
                    404,
                    f"{ERROR_BASE}/not-found",
                    "Not Found",
                    "Operator not found.",
                )
            if not operator_context_eligible(ctx):
                raise GovernanceError(
                    422,
                    f"{ERROR_BASE}/validation",
                    "Input Validation Failed",
                    "The delegate operator is not eligible for delegated authority.",
                )
            existing = await conn.fetchrow(
                "SELECT id FROM global_suppression_grants "
                "WHERE delegate_operator_id = $1 AND revoked_at IS NULL LIMIT 1",
                delegate_id,
            )
            if existing is not None:
                raise GovernanceError(
                    409,
                    f"{ERROR_BASE}/conflict",
                    "Conflict",
                    "An active delegated authority grant already exists for this operator.",
                )
            grant_id = str(uuid.uuid4())
            now = _now()
            delegate_identity = str(_value(ctx, "username") or "")
            await conn.execute(
                """
                INSERT INTO global_suppression_grants (
                    id, delegate_operator_id, delegate_identity,
                    granted_by_operator_id, granted_by_identity,
                    granted_by_designation_id, granted_at, reason
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                """,
                grant_id,
                delegate_id,
                delegate_identity,
                owner["operator_id"],
                owner["operator_identity"],
                owner["designation_id"],
                now,
                why,
            )
            await insert_governance_audit(
                conn,
                action=AUDIT_ACTION_GRANT_CREATED,
                actor_identity=owner["operator_identity"],
                actor_operator_id=owner["operator_id"],
                actor_organization_id=owner.get("organization_id"),
                target_type="operator",
                target_id=delegate_id,
                target_operator_id=delegate_id,
                target_identity=delegate_identity,
                reason=why,
                previous_state={"active": False},
                new_state={
                    "active": True,
                    "grant_id": grant_id,
                    "delegate_operator_id": delegate_id,
                    "delegate_identity": delegate_identity,
                    "granted_by_designation_id": owner["designation_id"],
                },
                evidence={
                    "grant_id": grant_id,
                    "granted_by_operator_id": owner["operator_id"],
                    "granted_by_designation_id": owner["designation_id"],
                },
            )
            row = await conn.fetchrow(
                f"SELECT * FROM ({_GRANT_SELECT_SQL}) AS grant_row WHERE id = $1",
                grant_id,
            )
            return _serialize_grant(row)

    async def revoke_delegated_authority(
        self,
        actor: dict,
        *,
        grant_id: str,
        reason: str,
    ) -> dict:
        target_grant_id = _require_text(grant_id, "grant_id")
        why = _require_text(reason, "reason")
        async with transaction(self.db) as conn:
            await lock_governance(conn)
            owner = await self._require_owner(conn, actor)
            existing = await conn.fetchrow(
                "SELECT * FROM global_suppression_grants WHERE id = $1 FOR UPDATE",
                target_grant_id,
            )
            if existing is None:
                raise GovernanceError(
                    404,
                    f"{ERROR_BASE}/not-found",
                    "Not Found",
                    "Delegated authority grant not found.",
                )
            if _value(existing, "revoked_at") is not None:
                row = await conn.fetchrow(
                    f"SELECT * FROM ({_GRANT_SELECT_SQL}) AS grant_row WHERE id = $1",
                    target_grant_id,
                )
                return _serialize_grant(row)
            now = _now()
            await conn.execute(
                """
                UPDATE global_suppression_grants
                   SET revoked_at = $1,
                       revoked_by_operator_id = $2,
                       revoked_by_identity = $3,
                       revocation_reason = $4
                 WHERE id = $5 AND revoked_at IS NULL
                """,
                now,
                owner["operator_id"],
                owner["operator_identity"],
                why,
                target_grant_id,
            )
            delegate_id = str(_value(existing, "delegate_operator_id") or "")
            delegate_identity = _value(existing, "delegate_identity")
            await insert_governance_audit(
                conn,
                action=AUDIT_ACTION_GRANT_REVOKED,
                actor_identity=owner["operator_identity"],
                actor_operator_id=owner["operator_id"],
                actor_organization_id=owner.get("organization_id"),
                target_type="operator",
                target_id=delegate_id,
                target_operator_id=delegate_id,
                target_identity=delegate_identity,
                reason=why,
                previous_state={
                    "active": True,
                    "grant_id": target_grant_id,
                    "delegate_operator_id": delegate_id,
                    "delegate_identity": delegate_identity,
                },
                new_state={
                    "active": False,
                    "grant_id": target_grant_id,
                    "revoked_at": now,
                    "revoked_by_operator_id": owner["operator_id"],
                    "revoked_by_identity": owner["operator_identity"],
                    "revocation_reason": why,
                },
                evidence={
                    "grant_id": target_grant_id,
                    "granted_by_operator_id": _value(existing, "granted_by_operator_id"),
                },
            )
            row = await conn.fetchrow(
                f"SELECT * FROM ({_GRANT_SELECT_SQL}) AS grant_row WHERE id = $1",
                target_grant_id,
            )
            return _serialize_grant(row)

    async def list_grants(
        self, actor: dict, *, active_only: bool = False
    ) -> dict:
        await self.assert_system_owner(actor)
        if active_only:
            query = (
                f"SELECT * FROM ({_GRANT_SELECT_SQL}) AS grant_row "
                "WHERE effective ORDER BY granted_at DESC, id DESC"
            )
        else:
            query = (
                f"SELECT * FROM ({_GRANT_SELECT_SQL}) AS grant_row "
                "ORDER BY granted_at DESC, id DESC"
            )
        rows = await self.db.fetch(query)
        items = [_serialize_grant(row) for row in (rows or [])]
        return {"items": items, "total": len(items)}

    async def list_owners(self, actor: dict) -> dict:
        await self.assert_system_owner(actor)
        rows = await self.db.fetch(
            "SELECT * FROM system_owner_designations "
            "ORDER BY designated_at DESC, id DESC"
        )
        items = [_serialize_owner(row) for row in (rows or [])]
        return {"items": items, "total": len(items)}

    async def list_audit(
        self,
        actor: dict,
        *,
        action: Optional[str] = None,
        target_id: Optional[str] = None,
        organization_id: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict:
        await self.assert_system_owner(actor)
        bounded_limit = max(1, min(int(limit or 100), 200))
        bounded_offset = max(0, int(offset or 0))
        clauses: list[str] = []
        params: list[Any] = []
        if action:
            params.append(str(action).strip())
            clauses.append(f"action = ${len(params)}")
        if target_id:
            params.append(str(target_id).strip())
            clauses.append(f"target_id = ${len(params)}")
        if organization_id:
            params.append(str(organization_id).strip())
            clauses.append(f"organization_id = ${len(params)}")
        where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        count_sql = f"SELECT COUNT(*) AS total FROM governance_audit_log{where_sql}"
        total_row = await self.db.fetchrow(count_sql, *params)
        total = int(_value(total_row, "total") or 0)
        limit_idx = len(params) + 1
        offset_idx = len(params) + 2
        rows = await self.db.fetch(
            f"""
            SELECT * FROM governance_audit_log{where_sql}
            ORDER BY created_at DESC, seq DESC
            LIMIT ${limit_idx} OFFSET ${offset_idx}
            """,
            *params,
            bounded_limit,
            bounded_offset,
        )
        items = [_serialize_audit(row) for row in (rows or [])]
        return {
            "items": items,
            "total": total,
            "limit": bounded_limit,
            "offset": bounded_offset,
        }
