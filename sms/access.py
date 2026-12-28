"""
backend/sms/access.py

Phase 2E conversation access, reply-permission and atomic first-send claim
helpers. Shared by SmsService outbound dispatch and the response/workspace APIs
so every entry path enforces the same responsibility rules.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from core.deps import ROLE_ADMIN, ROLE_MANAGER, get_scoped_operator_ids


class SmsReplyForbidden(Exception):
    """Actor may view the conversation but cannot respond in current role."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def allowed_kinds_for_user(user: dict) -> list[str] | None:
    """None = unrestricted admin; otherwise visible conversation domains."""
    if user.get("role") == ROLE_ADMIN:
        return None
    allowed = {"unknown"}
    if user.get("prospect_dialer_access"):
        allowed.add("prospect")
    if user.get("agent_dialer_access"):
        allowed.add("agent")
    if user.get("buyer_dialer_access"):
        allowed.add("buyer")
    return sorted(allowed)


async def get_conversation_record(db, conversation_id: str) -> Optional[dict[str, Any]]:
    """Load conversation + effective/relationship owners (active operators only)."""
    from sms.service import _effective_inbox_owner_sql, _relationship_owner_sql

    row = await db.fetchrow(
        f"""
        SELECT c.id, c.organization_id, c.entity_kind, c.entity_id, c.contact_name,
               c.contact_phone, c.status, c.opted_out_at, c.last_message_at,
               c.assigned_operator_id, c.assigned_at, c.assigned_by_operator_id,
               {_relationship_owner_sql('c')} AS relationship_owner_operator_id,
               {_effective_inbox_owner_sql('c')} AS effective_owner_operator_id
        FROM sms_conversations c
        WHERE c.id = $1 AND c.deleted_at IS NULL
        """,
        conversation_id,
    )
    return dict(row) if row else None


async def scoped_operator_ids_for_user(user: dict, db) -> Optional[list[str]]:
    return await get_scoped_operator_ids(user, db)


def can_respond(conversation: dict, user: dict, scoped_ids: Optional[list[str]]) -> bool:
    """Employees: self/unassigned; managers: own team coverage; admins: all."""
    actor_id = user.get("operator_id")
    role = user.get("role")
    if role == ROLE_ADMIN:
        return True
    effective = conversation.get("effective_owner_operator_id")
    if effective == actor_id:
        return True
    if effective is None and conversation.get("assigned_operator_id") is None:
        # Genuinely unassigned shared work (no active owner) may be handled.
        return True
    if role == ROLE_MANAGER and scoped_ids is not None and effective in scoped_ids:
        return True
    return False


async def atomic_self_claim_if_unassigned(
    db,
    conversation_id: str,
    actor_operator_id: str,
) -> dict[str, Any]:
    """Atomically claim genuinely unassigned shared conversations on first send.

    Uses a conditional UPDATE so concurrent first sends cannot both win; the
    loser receives SmsReplyForbidden after re-reading the row.
    """
    now = _now()
    async with db.acquire() as conn:
        async with conn.transaction():
            row = await get_conversation_record(conn, conversation_id)
            if not row:
                raise SmsReplyForbidden("Conversation not found.")
            if row.get("assigned_operator_id") is not None or row.get("effective_owner_operator_id") is not None:
                return row
            updated = await conn.execute(
                """
                UPDATE sms_conversations
                SET assigned_operator_id = $1, assigned_at = $2,
                    assigned_by_operator_id = $1
                WHERE id = $3
                  AND assigned_operator_id IS NULL
                  AND deleted_at IS NULL
                """,
                actor_operator_id, now, conversation_id,
            )
            if int(str(updated).split()[-1]) == 0:
                fresh = await get_conversation_record(conn, conversation_id)
                if fresh and not can_respond(fresh, {
                    "operator_id": actor_operator_id, "role": "employee",
                }, [actor_operator_id]):
                    raise SmsReplyForbidden(
                        "This conversation was just claimed by another employee. Refresh and try again."
                    )
                return fresh or row
            try:
                await conn.execute(
                    """
                    INSERT INTO sms_conversation_assignment_history (
                        id, conversation_id, previous_operator_id, new_operator_id,
                        assigned_by_operator_id, assigned_at, assignment_reason
                    ) VALUES ($1,$2,NULL,$3,$4,$5,'first_send_claim')
                    """,
                    str(uuid.uuid4()), conversation_id, actor_operator_id,
                    actor_operator_id, now,
                )
            except Exception:
                await conn.execute(
                    """
                    INSERT INTO sms_conversation_assignment_history (
                        id, conversation_id, previous_operator_id, new_operator_id,
                        assigned_by_operator_id, assigned_at
                    ) VALUES ($1,$2,NULL,$3,$4,$5)
                    """,
                    str(uuid.uuid4()), conversation_id, actor_operator_id,
                    actor_operator_id, now,
                )
            row = await get_conversation_record(conn, conversation_id)
            return row or {}


async def ensure_reply_permission(
    db,
    *,
    conversation_id: str,
    actor: dict,
) -> dict[str, Any]:
    """Check reply permission and claim unassigned work before dispatch.

    Raises SmsReplyForbidden when another employee owns the conversation and
    the actor is neither in manager coverage scope nor an admin.
    """
    conv = await get_conversation_record(db, conversation_id)
    if not conv:
        raise SmsReplyForbidden("Conversation not found.")
    if conv.get("organization_id") != actor.get("organization_id"):
        raise SmsReplyForbidden("Conversation not found.")
    scoped = await scoped_operator_ids_for_user(actor, db)
    if not can_respond(conv, actor, scoped):
        raise SmsReplyForbidden(
            "This conversation is assigned to another employee. "
            "Ask a manager to transfer it or use manager coverage."
        )
    if conv.get("assigned_operator_id") is None and conv.get("effective_owner_operator_id") is None:
        conv = await atomic_self_claim_if_unassigned(
            db, conversation_id, str(actor.get("operator_id"))
        )
    return conv
