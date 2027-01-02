"""Live system-owner and delegated global-suppression authority evaluation.

System-owner authority is independent of the administrator role, defaults to no
owners, and can only be provisioned through the controlled out-of-band
procedure implemented in this module (exposed by scripts/system_owners.py).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from core.db import transaction
from core.demo import DEMO_ORG_ID
from core.training import is_training_org
from governance.audit import (
    AUDIT_ACTION_OWNER_DESIGNATED,
    AUDIT_ACTION_OWNER_REMOVED,
    insert_governance_audit,
    lock_governance,
)
from governance.errors import ProvisioningError

_OPERATOR_CONTEXT_SQL = """
    SELECT o.id, o.username, o.role, o.organization_id, o.is_active, o.deleted_at,
           o.training_required, o.training_qualified_at,
           o.training_requalification_required,
           org.id AS organization_exists_id,
           org.is_approved AS organization_is_approved,
           COALESCE(org.is_demo, 0) AS organization_is_demo
    FROM operators o
    LEFT JOIN organizations org ON org.id = o.organization_id
    WHERE o.id = $1
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _value(row: Any, key: str, default: Any = None) -> Any:
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row.get(key, default)
    except AttributeError:
        try:
            return row[key]
        except (KeyError, TypeError):
            return default


@dataclass(frozen=True)
class AuthorityGrant:
    kind: str
    operator_id: str
    operator_identity: str
    grant_id: Optional[str] = None
    grantor_operator_id: Optional[str] = None
    organization_id: Optional[str] = None
    designation_id: Optional[str] = None


async def load_operator_context(
    db, operator_id: Optional[str], *, lock: bool = False
) -> Optional[dict]:
    cleaned = str(operator_id or "").strip()
    if not cleaned:
        return None
    if not lock:
        row = await db.fetchrow(_OPERATOR_CONTEXT_SQL, cleaned)
        return dict(row) if row is not None else None
    # Privileged mutation consistency: lock the live operator row (and its
    # organization row when present) so concurrent deactivation/eligibility or
    # organization approval changes serialize with authorization checks.
    row = await db.fetchrow(_OPERATOR_CONTEXT_SQL + " FOR SHARE OF o", cleaned)
    if row is None:
        return None
    org_id = _value(row, "organization_id")
    if org_id:
        await db.fetchrow(
            "SELECT id FROM organizations WHERE id = $1 FOR SHARE", org_id
        )
        row = await db.fetchrow(_OPERATOR_CONTEXT_SQL + " FOR SHARE OF o", cleaned)
    return dict(row) if row is not None else None


def _context_eligible(ctx: Optional[dict], *, identity: Optional[dict] = None) -> tuple[bool, str]:
    if ctx is None:
        return False, "operator_missing"
    if identity is not None:
        if _truthy(identity.get("is_training_context")):
            return False, "training_context"
        if _truthy(identity.get("is_demo")):
            return False, "demo"
        if _truthy(identity.get("training_restricted")):
            return False, "training_restricted"
    deleted_at = _value(ctx, "deleted_at")
    if deleted_at is not None and str(deleted_at).strip():
        return False, "operator_deleted"
    if not _truthy(_value(ctx, "is_active")):
        return False, "operator_inactive"
    org_id = str(_value(ctx, "organization_id") or "").strip()
    if not org_id or _value(ctx, "organization_exists_id") is None:
        return False, "org_required"
    if not _truthy(_value(ctx, "organization_is_approved")):
        return False, "org_unapproved"
    if _truthy(_value(ctx, "organization_is_demo")) or org_id == DEMO_ORG_ID:
        return False, "demo"
    if is_training_org(org_id):
        return False, "training_org"
    if _truthy(_value(ctx, "training_required")):
        qualified = _value(ctx, "training_qualified_at")
        requalification = _truthy(_value(ctx, "training_requalification_required"))
        if not qualified or requalification:
            return False, "training_restricted"
    return True, "eligible"


def operator_context_eligible(ctx: Optional[dict], *, identity: Optional[dict] = None) -> bool:
    ok, _ = _context_eligible(ctx, identity=identity)
    return ok


def _profile_eligible(profile: Optional[Any], *, operator_id: str) -> tuple[bool, str]:
    if profile is None:
        return False, "operator_missing"
    ctx = {
        "id": operator_id,
        "username": _value(profile, "username"),
        "organization_id": _value(profile, "organization_id"),
        "is_active": _value(profile, "is_active", 1),
        "deleted_at": _value(profile, "deleted_at"),
        "training_required": _value(profile, "training_required", 0),
        "training_qualified_at": _value(profile, "training_qualified_at"),
        "training_requalification_required": _value(
            profile, "training_requalification_required", 0
        ),
        "organization_exists_id": (
            _value(profile, "organization_id")
            if _value(profile, "organization_is_approved") is not None
            else None
        ),
        "organization_is_approved": _value(profile, "organization_is_approved"),
        "organization_is_demo": _value(profile, "organization_is_demo", 0),
    }
    return _context_eligible(
        ctx,
        identity={
            "is_training_context": _value(profile, "is_training_context", False),
            "is_demo": _value(profile, "is_demo", False)
            or bool(_value(profile, "organization_is_demo", 0)),
            "training_restricted": _value(profile, "training_restricted", False),
        },
    )


async def _designation_is_active_owner(
    db,
    designation_id: Optional[str],
    operator_id: str,
    *,
    lock: bool = False,
) -> bool:
    designation = str(designation_id or "").strip()
    if not designation:
        # Delegations recorded before designation binding (or otherwise
        # unbound) fail closed until explicitly renewed.
        return False
    ctx = await load_operator_context(db, operator_id, lock=lock)
    if not operator_context_eligible(ctx):
        return False
    lock_sql = " FOR SHARE" if lock else ""
    row = await db.fetchrow(
        "SELECT id FROM system_owner_designations "
        "WHERE id = $1 AND operator_id = $2 AND removed_at IS NULL "
        "AND suspended_at IS NULL LIMIT 1" + lock_sql,
        designation,
        str(operator_id),
    )
    return row is not None


async def _operator_is_active_owner(db, operator_id: str, *, lock: bool = False) -> bool:
    ctx = await load_operator_context(db, operator_id, lock=lock)
    if not operator_context_eligible(ctx):
        return False
    lock_sql = " FOR SHARE" if lock else ""
    row = await db.fetchrow(
        "SELECT id FROM system_owner_designations "
        "WHERE operator_id = $1 AND removed_at IS NULL "
        "AND suspended_at IS NULL LIMIT 1" + lock_sql,
        str(operator_id),
    )
    return row is not None


async def resolve_operator_global_authority(
    db,
    operator_id: Optional[str],
    *,
    identity: Optional[dict] = None,
    lock: bool = False,
) -> Optional[AuthorityGrant]:
    operator_id = str(operator_id or "").strip()
    if not operator_id:
        return None
    ctx = await load_operator_context(db, operator_id, lock=lock)
    eligible, _ = _context_eligible(ctx, identity=identity)
    if not eligible:
        return None
    lock_sql = " FOR SHARE" if lock else ""
    owner_row = await db.fetchrow(
        "SELECT id FROM system_owner_designations "
        "WHERE operator_id = $1 AND removed_at IS NULL "
        "AND suspended_at IS NULL LIMIT 1" + lock_sql,
        operator_id,
    )
    if owner_row is not None:
        return AuthorityGrant(
            kind="owner",
            operator_id=operator_id,
            operator_identity=str(_value(ctx, "username") or ""),
            organization_id=_value(ctx, "organization_id"),
            designation_id=str(_value(owner_row, "id") or ""),
        )
    grant_row = await db.fetchrow(
        "SELECT id, granted_by_operator_id, granted_by_designation_id "
        "FROM global_suppression_grants "
        "WHERE delegate_operator_id = $1 AND revoked_at IS NULL "
        "AND suspended_at IS NULL LIMIT 1" + lock_sql,
        operator_id,
    )
    if grant_row is None:
        return None
    grantor_id = str(_value(grant_row, "granted_by_operator_id") or "").strip()
    designation_id = str(
        _value(grant_row, "granted_by_designation_id") or ""
    ).strip()
    if not grantor_id or not await _designation_is_active_owner(
        db, designation_id, grantor_id, lock=lock
    ):
        return None
    return AuthorityGrant(
        kind="delegate",
        operator_id=operator_id,
        operator_identity=str(_value(ctx, "username") or ""),
        grant_id=str(_value(grant_row, "id") or ""),
        grantor_operator_id=grantor_id,
        organization_id=_value(ctx, "organization_id"),
        designation_id=designation_id,
    )


async def resolve_actor_global_authority(
    db, actor: Optional[dict], *, lock: bool = False
) -> Optional[AuthorityGrant]:
    if not isinstance(actor, dict) or not actor:
        return None
    if _truthy(actor.get("is_training_context")) or _truthy(actor.get("is_demo")):
        return None
    operator_id = actor.get("operator_id") or actor.get("id")
    return await resolve_operator_global_authority(
        db, operator_id, identity=actor, lock=lock
    )


async def governance_capabilities(db, profile: Optional[dict]) -> dict:
    """Derived live capabilities for /auth/me (fail closed to false)."""
    caps = {
        "is_system_owner": False,
        "can_manage_global_suppressions": False,
    }
    if not isinstance(profile, dict):
        return caps
    operator_id = str(profile.get("id") or profile.get("operator_id") or "").strip()
    if not operator_id:
        return caps
    eligible, _ = _profile_eligible(profile, operator_id=operator_id)
    if not eligible:
        return caps
    try:
        owner_row = await db.fetchrow(
            "SELECT id FROM system_owner_designations "
            "WHERE operator_id = $1 AND removed_at IS NULL "
            "AND suspended_at IS NULL LIMIT 1",
            operator_id,
        )
        if owner_row is not None:
            caps["is_system_owner"] = True
            caps["can_manage_global_suppressions"] = True
            return caps
        grant_row = await db.fetchrow(
            "SELECT id, granted_by_operator_id, granted_by_designation_id "
            "FROM global_suppression_grants "
            "WHERE delegate_operator_id = $1 AND revoked_at IS NULL "
            "AND suspended_at IS NULL LIMIT 1",
            operator_id,
        )
        if grant_row is not None:
            grantor_id = str(_value(grant_row, "granted_by_operator_id") or "").strip()
            designation_id = _value(grant_row, "granted_by_designation_id")
            if grantor_id and await _designation_is_active_owner(
                db, designation_id, grantor_id
            ):
                caps["can_manage_global_suppressions"] = True
    except Exception:
        return {
            "is_system_owner": False,
            "can_manage_global_suppressions": False,
        }
    return caps


def _require_text(value: Any, field: str) -> str:
    cleaned = str(value or "").strip()
    if not cleaned:
        raise ProvisioningError(f"{field} is required.")
    return cleaned


async def provision_system_owner(
    db,
    *,
    target_operator_id: str,
    actor_identity: str,
    reason: str,
    evidence_reference: Optional[str] = None,
) -> dict:
    """Designate a system owner through the controlled out-of-band procedure."""
    target_id = _require_text(target_operator_id, "target_operator_id")
    actor = _require_text(actor_identity, "actor_identity")
    why = _require_text(reason, "reason")
    evidence_ref = str(evidence_reference).strip() if evidence_reference else None
    async with transaction(db) as conn:
        await lock_governance(conn)
        ctx = await load_operator_context(conn, target_id, lock=True)
        if ctx is None:
            raise ProvisioningError("Target operator does not exist (immutable operator id required).")
        eligible, failure = _context_eligible(ctx)
        if not eligible:
            raise ProvisioningError(
                f"Target operator is not eligible for system-owner designation: {failure}."
            )
        existing = await conn.fetchrow(
            "SELECT id FROM system_owner_designations "
            "WHERE operator_id = $1 AND removed_at IS NULL LIMIT 1 FOR UPDATE",
            target_id,
        )
        if existing is not None:
            raise ProvisioningError("Operator is already a designated system owner.")
        designation_id = str(uuid.uuid4())
        now = _now()
        username = str(_value(ctx, "username") or "")
        await conn.execute(
            """
            INSERT INTO system_owner_designations (
                id, operator_id, operator_identity, designated_by_identity,
                designated_at, reason, evidence_reference
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            designation_id,
            target_id,
            username,
            actor,
            now,
            why,
            evidence_ref,
        )
        await insert_governance_audit(
            conn,
            action=AUDIT_ACTION_OWNER_DESIGNATED,
            actor_identity=actor,
            actor_operator_id=None,
            target_type="operator",
            target_id=target_id,
            target_operator_id=target_id,
            target_identity=username,
            reason=why,
            previous_state={"active": False},
            new_state={
                "active": True,
                "designation_id": designation_id,
                "operator_id": target_id,
                "operator_identity": username,
            },
            evidence={
                "designation_id": designation_id,
                "procedure": "out_of_band_system_owner_provisioning",
                "evidence_reference": evidence_ref,
            },
        )
        return {
            "id": designation_id,
            "operator_id": target_id,
            "operator_identity": username,
            "designated_by_identity": actor,
            "designated_at": now,
            "reason": why,
            "evidence_reference": evidence_ref,
            "removed_at": None,
            "removed_by_identity": None,
            "removal_reason": None,
        }


async def deprovision_system_owner(
    db,
    *,
    target_operator_id: str,
    actor_identity: str,
    reason: str,
    evidence_reference: Optional[str] = None,
) -> dict:
    """Remove a system-owner designation through the controlled procedure."""
    target_id = _require_text(target_operator_id, "target_operator_id")
    actor = _require_text(actor_identity, "actor_identity")
    why = _require_text(reason, "reason")
    evidence_ref = str(evidence_reference).strip() if evidence_reference else None
    async with transaction(db) as conn:
        await lock_governance(conn)
        existing = await conn.fetchrow(
            "SELECT id, operator_id, operator_identity, designated_by_identity, "
            "designated_at, reason, evidence_reference "
            "FROM system_owner_designations "
            "WHERE operator_id = $1 AND removed_at IS NULL LIMIT 1 FOR UPDATE",
            target_id,
        )
        if existing is None:
            raise ProvisioningError("Operator has no active system-owner designation.")
        designation_id = str(_value(existing, "id"))
        username = str(_value(existing, "operator_identity") or "")
        now = _now()
        await conn.execute(
            """
            UPDATE system_owner_designations
               SET removed_at = $1,
                   removed_by_identity = $2,
                   removal_reason = $3
             WHERE id = $4 AND removed_at IS NULL
            """,
            now,
            actor,
            why,
            designation_id,
        )
        await insert_governance_audit(
            conn,
            action=AUDIT_ACTION_OWNER_REMOVED,
            actor_identity=actor,
            actor_operator_id=None,
            target_type="operator",
            target_id=target_id,
            target_operator_id=target_id,
            target_identity=username,
            reason=why,
            previous_state={
                "active": True,
                "designation_id": designation_id,
                "operator_id": target_id,
                "operator_identity": username,
            },
            new_state={
                "active": False,
                "designation_id": designation_id,
                "removed_at": now,
                "removed_by_identity": actor,
                "removal_reason": why,
            },
            evidence={
                "designation_id": designation_id,
                "procedure": "out_of_band_system_owner_provisioning",
                "evidence_reference": evidence_ref,
            },
        )
        return {
            "id": designation_id,
            "operator_id": target_id,
            "operator_identity": username,
            "designated_by_identity": _value(existing, "designated_by_identity"),
            "designated_at": _value(existing, "designated_at"),
            "reason": _value(existing, "reason"),
            "evidence_reference": _value(existing, "evidence_reference"),
            "removed_at": now,
            "removed_by_identity": actor,
            "removal_reason": why,
        }
