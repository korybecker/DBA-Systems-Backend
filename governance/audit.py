"""Append-only governance audit persistence helpers."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

GOVERNANCE_LOCK_ID = 7215001

AUDIT_ACTION_OWNER_DESIGNATED = "system_owner.designated"
AUDIT_ACTION_OWNER_REMOVED = "system_owner.removed"
AUDIT_ACTION_GRANT_CREATED = "global_suppression_grant.granted"
AUDIT_ACTION_GRANT_REVOKED = "global_suppression_grant.revoked"
AUDIT_ACTION_SUPPRESSION_REVOKED = "suppression.revoked"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def lock_governance(conn) -> None:
    """Serialize governance mutations inside the current transaction."""
    await conn.fetchval("SELECT pg_advisory_xact_lock($1)", GOVERNANCE_LOCK_ID)


def _json(value: Optional[dict[str, Any]]) -> str:
    return json.dumps(value or {}, ensure_ascii=False, sort_keys=True)


def parse_jsonb(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


async def insert_governance_audit(
    conn,
    *,
    action: str,
    actor_identity: str,
    target_type: str,
    target_id: str,
    reason: str,
    actor_operator_id: Optional[str] = None,
    organization_id: Optional[str] = None,
    actor_organization_id: Optional[str] = None,
    target_operator_id: Optional[str] = None,
    target_identity: Optional[str] = None,
    previous_state: Optional[dict] = None,
    new_state: Optional[dict] = None,
    evidence: Optional[dict] = None,
) -> str:
    audit_id = str(uuid.uuid4())
    now = _now()
    await conn.execute(
        """
        INSERT INTO governance_audit_log (
            id, organization_id, actor_organization_id, action,
            actor_operator_id, actor_identity,
            target_type, target_id, target_operator_id, target_identity,
            reason, previous_state, new_state, evidence, created_at
        ) VALUES (
            $1, $2, $3, $4, $5,
            $6, $7, $8, $9, $10,
            $11, $12::jsonb, $13::jsonb, $14::jsonb, $15
        )
        """,
        audit_id,
        organization_id,
        actor_organization_id,
        action,
        actor_operator_id,
        actor_identity,
        target_type,
        target_id,
        target_operator_id,
        target_identity,
        reason,
        _json(previous_state),
        _json(new_state),
        _json(evidence),
        now,
    )
    return audit_id
