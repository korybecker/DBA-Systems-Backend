"""
backend/sms/assignment.py

Phase 2E conversation-responsibility release helpers used when an employee is
deactivated. Keeps explicit SMS assignment cleanup separate from admin CRUD
and records auditable assignment history without touching relationship owners.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Optional


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def release_conversations_for_deactivated_operator(
    conn,
    *,
    operator_id: str,
    organization_id: Optional[str],
    actor_operator_id: Optional[str],
) -> list[dict[str, Any]]:
    """Release explicit SMS conversation assignments for a deactivated user.

    Effective responsibility then falls back to an active relationship owner
    or the shared unassigned queue. Relationship ownership columns are never
    modified and historical sender/assignment attribution is preserved.
    """
    params: list[Any] = [operator_id]
    org_clause = ""
    if organization_id:
        params.append(organization_id)
        org_clause = " AND organization_id = $2"
    rows = await conn.fetch(
        f"""
        SELECT id, organization_id, entity_kind, entity_id, contact_name
        FROM sms_conversations
        WHERE assigned_operator_id = $1
          AND deleted_at IS NULL{org_clause}
        """,
        *params,
    )
    released: list[dict[str, Any]] = []
    now = _now()
    for raw in rows or []:
        row = dict(raw)
        await conn.execute(
            """
            UPDATE sms_conversations
            SET assigned_operator_id = NULL,
                assigned_at = NULL,
                assigned_by_operator_id = NULL
            WHERE id = $1
            """,
            row["id"],
        )
        try:
            await conn.execute(
                """
                INSERT INTO sms_conversation_assignment_history (
                    id, conversation_id, previous_operator_id, new_operator_id,
                    assigned_by_operator_id, assigned_at, assignment_reason
                ) VALUES ($1,$2,$3,NULL,$4,$5,'operator_deactivated')
                """,
                str(uuid.uuid4()), row["id"], operator_id,
                actor_operator_id, now,
            )
        except Exception:
            # Fake DBs without the additive column should still release.
            await conn.execute(
                """
                INSERT INTO sms_conversation_assignment_history (
                    id, conversation_id, previous_operator_id, new_operator_id,
                    assigned_by_operator_id, assigned_at
                ) VALUES ($1,$2,$3,NULL,$4,$5)
                """,
                str(uuid.uuid4()), row["id"], operator_id,
                actor_operator_id, now,
            )
        released.append(row)
    return released


async def notify_management_of_released_conversations(
    db,
    *,
    released: list[dict[str, Any]],
    organization_id: Optional[str],
) -> None:
    """Alert managers/admins that deactivated work returned to the queue."""
    if not released:
        return
    try:
        from notifications.service import NotificationService

        svc = NotificationService(db)
        for row in released:
            await svc.emit(
                event_type="sms.reassignment_required",
                organization_id=row.get("organization_id") or organization_id,
                title="Text conversation needs reassignment",
                body=(
                    f"A deactivated employee's conversation with "
                    f"{row.get('contact_name') or 'a contact'} returned to the shared queue."
                ),
                entity_type="sms",
                entity_id=row["id"],
                link=f"/messages?conversation={row['id']}",
                recipient_roles=["admin", "manager"],
                dedupe_suffix=f"deactivated:{row['id']}",
            )
    except Exception:
        # Notification fan-out is best-effort; assignment release already committed.
        pass
