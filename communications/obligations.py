"""
backend/communications/obligations.py

Phase 2A shared communication obligation service.

Why:
- Outstanding work must be a first-class, auditable object independent of
  campaign lists and immutable call/message history.
- Later milestones (callback management, messages resolution, post-call
  outcomes) need one concurrency-safe place for creation/merging, assignment,
  attempts, resolution, dismissal, reopening, and transition history.

Scope:
- Callback obligations own their responsibility in this table.
- Message-response obligations link a conversation and deliberately do NOT
  store a duplicate assignee; sms_conversations remains their single
  responsibility source.
- No HTTP router or runtime webhook invokes these methods in Phase 2A/2B.
  They are exposed through tests and ready for Phase 2C/2E orchestration.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from core.db import transaction
from core.phone import phone_key

CALLBACK_ACTIVE_STATES = ("needs_callback", "scheduled")
CALLBACK_STATES = (*CALLBACK_ACTIVE_STATES, "resolved", "dismissed")
MESSAGE_RESPONSE_ACTIVE_STATES = ("needs_response", "awaiting_reply")
MESSAGE_RESPONSE_STATES = (*MESSAGE_RESPONSE_ACTIVE_STATES, "resolved", "dismissed")
TERMINAL_STATES = ("resolved", "dismissed")

DISMISSAL_REASONS = (
    "duplicate",
    "spam",
    "wrong_number",
    "vendor",
    "already_handled",
    "no_action_required",
    "other",
    "do_not_contact",
)
CALLBACK_ORIGINS = (
    "missed_inbound_call",
    "requested_callback",
    "employee_created",
    "legacy_callback_list",
)
ASSIGNMENT_SOURCES = (
    "relationship_owner",
    "assigned_representative",
    "manual",
    "delegated",
    "queue",
    "system",
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class ObligationNotFound(Exception):
    pass


class ObligationInvalid(Exception):
    pass


class ObligationForbidden(Exception):
    pass


class ObligationConflict(Exception):
    pass


class CommunicationObligationService:
    def __init__(self, db):
        self.db = db

    async def get_by_id(
        self, obligation_id: str, organization_id: Optional[str]
    ) -> Optional[dict[str, Any]]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            obligation_id,
            organization_id,
        )
        return dict(row) if row else None

    async def create_or_merge_callback(
        self,
        *,
        organization_id: str,
        phone: str,
        context_key: str = "",
        contact_type: Optional[str] = None,
        contact_id: Optional[str] = None,
        origin: str = "employee_created",
        legacy_source_list_id: Optional[str] = None,
        assigned_operator_id: Optional[str] = None,
        assignment_source: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        first_required_attention_at: Optional[str] = None,
        sources: Optional[Iterable[dict[str, Any]]] = None,
    ) -> dict[str, Any]:
        """Create one open callback or merge evidence into the existing open one.

        Identity is (organization, normalized phone, context_key). Repeated
        missed calls from the same context never create duplicate open work or
        reset the original first_required_attention_at clock.
        """
        key = phone_key(phone)
        if not organization_id:
            raise ObligationInvalid("organization_id is required")
        if not key:
            raise ObligationInvalid("A valid phone number is required")
        if origin not in CALLBACK_ORIGINS:
            raise ObligationInvalid("Unsupported callback origin")
        if contact_type not in (None, "agent", "buyer", "lead"):
            raise ObligationInvalid("Unsupported contact type")
        if bool(contact_type) != bool(contact_id):
            raise ObligationInvalid("contact_type and contact_id must be provided together")
        if assignment_source not in (None, *ASSIGNMENT_SOURCES):
            raise ObligationInvalid("Unsupported assignment source")

        source_list = self._normalize_sources(sources)
        if assigned_operator_id:
            await self._assert_active_operator(organization_id, assigned_operator_id)

        async with transaction(self.db) as conn:
            await self._validate_sources(conn, organization_id, source_list)
            resolved_sources = await self._with_call_timestamps(
                conn, organization_id, source_list
            )
            earliest = first_required_attention_at
            if not earliest and resolved_sources:
                earliest = min(
                    (s.get("occurred_at") for s in resolved_sources if s.get("occurred_at")),
                    default=None,
                )
            earliest = earliest or _now_iso()
            now = _now_iso()
            relationship_owner_id = None
            if contact_type and contact_id:
                if contact_type == "agent":
                    relationship_owner_id = await conn.fetchval(
                        "SELECT owner_operator_id FROM agents WHERE id = $1", contact_id
                    )
                elif contact_type == "buyer":
                    relationship_owner_id = await conn.fetchval(
                        "SELECT assigned_representative_id FROM buyers WHERE id = $1",
                        contact_id,
                    )
                elif contact_type == "lead":
                    relationship_owner_id = await conn.fetchval(
                        """
                        SELECT COALESCE(
                            NULLIF(l.assigned_representative_id, ''), la.owner_operator_id
                        )
                        FROM leads l LEFT JOIN agents la ON la.id = l.agent_id
                        WHERE l.id = $1
                        """,
                        contact_id,
                    )

            existing = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND kind = 'callback'
                  AND phone_key = $2 AND context_key = $3
                  AND state IN ('needs_callback', 'scheduled')
                """,
                organization_id,
                key,
                context_key or "",
            )
            if existing:
                obligation = dict(existing)
                if relationship_owner_id and not obligation.get("relationship_owner_id"):
                    await conn.execute(
                        "UPDATE communication_obligations SET relationship_owner_id = $2 WHERE id = $1",
                        obligation["id"], relationship_owner_id,
                    )
                    obligation["relationship_owner_id"] = relationship_owner_id
                await self._add_sources(
                    conn,
                    obligation,
                    resolved_sources,
                    actor_operator_id,
                )
                return await self._reload(conn, obligation["id"], organization_id)

            obligation_id = str(uuid.uuid4())
            row = await conn.fetchrow(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, relationship_owner_id, origin,
                    legacy_source_list_id,
                    assigned_operator_id, assignment_source, assigned_at,
                    first_required_attention_at, last_activity_at,
                    source_count, first_source_at, last_source_at,
                    attempt_count, created_by_operator_id, created_at, updated_at
                )
                VALUES (
                    $1,$2,'callback','call','needs_callback',$3,$4,
                    $5,$6,$16,$7,$8,
                    $9,$10,$11,
                    $12,$13,
                    0,NULL,NULL,
                    0,$14,$15,$15
                )
                ON CONFLICT DO NOTHING
                RETURNING *
                """,
                obligation_id,
                organization_id,
                key,
                context_key or "",
                contact_type,
                contact_id,
                origin,
                legacy_source_list_id,
                assigned_operator_id,
                assignment_source if assigned_operator_id else None,
                now if assigned_operator_id else None,
                earliest,
                now,
                actor_operator_id,
                now,
                relationship_owner_id,
            )
            if row is None:
                # A concurrent writer created the same open obligation.
                existing = await conn.fetchrow(
                    """
                    SELECT * FROM communication_obligations
                    WHERE organization_id = $1 AND kind = 'callback'
                      AND phone_key = $2 AND context_key = $3
                      AND state IN ('needs_callback', 'scheduled')
                    """,
                    organization_id,
                    key,
                    context_key or "",
                )
                if existing is None:
                    raise ObligationConflict(
                        "Could not create or locate the callback obligation"
                    )
                obligation = dict(existing)
                await self._add_sources(
                    conn, obligation, resolved_sources, actor_operator_id
                )
                return await self._reload(conn, obligation["id"], organization_id)

            obligation = dict(row)
            await self._insert_event(
                conn,
                obligation_id,
                organization_id,
                "created",
                to_state="needs_callback",
                actor_operator_id=actor_operator_id,
                reason=origin,
                metadata={"origin": origin, "context_key": context_key or ""},
            )
            if assigned_operator_id:
                await self._insert_event(
                    conn,
                    obligation_id,
                    organization_id,
                    "assigned",
                    actor_operator_id=actor_operator_id,
                    new_assignee_operator_id=assigned_operator_id,
                    reason=assignment_source,
                )
            if resolved_sources:
                obligation = await self._add_sources(
                    conn, obligation, resolved_sources, actor_operator_id
                )
            return obligation

    async def record_inbound_message(
        self,
        *,
        organization_id: str,
        conversation_id: str,
        message_id: str,
        occurred_at: Optional[str] = None,
        idle_reopen: bool = True,
        relationship_owner_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Mark a conversation as needing response (Phase 2E wiring point).

        Responsibility stays on sms_conversations; assigned_operator_id is
        deliberately NULL for message_response obligations.

        Phase 2E cycle rules:
        - Repeated inbound during an unanswered cycle adds evidence only and
          never resets first_required_attention_at / cycle_started_at.
        - Inbound after an awaiting_reply cycle starts a NEW response cycle on
          the same open row: cycle_started_at and cycle-addressed fields reset
          while append-only events/sources preserve the prior cycle's evidence.
        """
        async with transaction(self.db) as conn:
            conv = await conn.fetchrow(
                """
                SELECT id, organization_id, entity_kind, entity_id,
                       contact_phone, contact_phone_key
                FROM sms_conversations
                WHERE id = $1 AND organization_id = $2
                """,
                conversation_id,
                organization_id,
            )
            if conv is None:
                raise ObligationInvalid("SMS conversation not found in organization")
            conv = dict(conv)
            contact_type = conv.get("entity_kind")
            if contact_type == "prospect":
                contact_type = "lead"
            if contact_type not in ("agent", "buyer", "lead"):
                contact_type = None
            contact_id = conv.get("entity_id") if contact_type else None
            if contact_type is None:
                contact_id = None
            key = conv.get("contact_phone_key") or phone_key(conv.get("contact_phone"))
            if not key:
                raise ObligationInvalid("SMS conversation has no valid phone number")
            msg = await conn.fetchrow(
                """
                SELECT id, created_at FROM sms_messages
                WHERE id = $1 AND conversation_id = $2
                """,
                message_id,
                conversation_id,
            )
            if msg is None:
                raise ObligationInvalid("SMS message not found in conversation")
            happened_at = occurred_at or msg.get("created_at") or _now_iso()

            existing = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND kind = 'message_response'
                  AND conversation_id = $2
                  AND state IN ('needs_response', 'awaiting_reply')
                """,
                organization_id,
                conversation_id,
            )
            if existing:
                obligation = dict(existing)
                next_state = (
                    "needs_response" if idle_reopen else obligation["state"]
                )
                now = _now_iso()
                if next_state != obligation["state"]:
                    started_new_cycle = obligation["state"] == "awaiting_reply"
                    await conn.execute(
                        """
                        UPDATE communication_obligations
                        SET state = $3, updated_at = $4,
                            cycle_started_at = CASE WHEN $5 THEN $6 ELSE cycle_started_at END,
                            first_addressed_at = CASE WHEN $5 THEN NULL ELSE first_addressed_at END,
                            first_addressed_by_operator_id = CASE WHEN $5 THEN NULL ELSE first_addressed_by_operator_id END,
                            first_response_message_id = CASE WHEN $5 THEN NULL ELSE first_response_message_id END,
                            last_reopened_at = CASE WHEN $5 THEN $6 ELSE last_reopened_at END,
                            reopened_count = CASE WHEN $5 THEN COALESCE(reopened_count, 0) + 1 ELSE reopened_count END,
                            overdue_notified_at = CASE WHEN $5 THEN NULL ELSE overdue_notified_at END,
                            relationship_owner_id = COALESCE(relationship_owner_id, $7)
                        WHERE id = $1 AND organization_id = $2
                        """,
                        obligation["id"],
                        organization_id,
                        next_state,
                        now,
                        started_new_cycle,
                        happened_at,
                        relationship_owner_id,
                    )
                    update_fields: dict[str, Any] = {
                        "state": next_state,
                        "updated_at": now,
                        "relationship_owner_id": obligation.get("relationship_owner_id") or relationship_owner_id,
                    }
                    if started_new_cycle:
                        update_fields.update({
                            "cycle_started_at": happened_at,
                            "first_addressed_at": None,
                            "first_addressed_by_operator_id": None,
                            "first_response_message_id": None,
                            "last_reopened_at": happened_at,
                            "reopened_count": int(obligation.get("reopened_count") or 0) + 1,
                        })
                    obligation.update(update_fields)
                    await self._insert_event(
                        conn,
                        obligation["id"],
                        organization_id,
                        "state_changed",
                        from_state=existing["state"],
                        to_state=next_state,
                        reason="inbound_message_after_response" if started_new_cycle else "inbound_message",
                        source_type="sms_message",
                        source_id=message_id,
                    )
                return await self._add_sources(
                    conn,
                    obligation,
                    [
                        {
                            "source_type": "sms_message",
                            "source_id": message_id,
                            "source_role": "inbound_message",
                            "occurred_at": happened_at,
                        }
                    ],
                    None,
                )

            now = _now_iso()
            obligation_id = str(uuid.uuid4())
            row = await conn.fetchrow(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin,
                    assigned_operator_id, first_required_attention_at,
                    cycle_started_at, relationship_owner_id,
                    last_activity_at, source_count, attempt_count,
                    created_at, updated_at
                )
                VALUES (
                    $1,$2,'message_response','sms','needs_response',$3,'',
                    $4,$5,$6,'inbound_message',
                    NULL,$7,
                    $7,$8,
                    $7,0,0,
                    $9,$9
                )
                ON CONFLICT DO NOTHING
                RETURNING *
                """,
                obligation_id,
                organization_id,
                key,
                contact_type,
                contact_id,
                conversation_id,
                happened_at,
                relationship_owner_id,
                now,
            )
            if row is None:
                existing = await conn.fetchrow(
                    """
                    SELECT * FROM communication_obligations
                    WHERE organization_id = $1 AND kind = 'message_response'
                      AND conversation_id = $2
                      AND state IN ('needs_response', 'awaiting_reply')
                    """,
                    organization_id,
                    conversation_id,
                )
                if existing is None:
                    raise ObligationConflict(
                        "Could not create or locate the message-response obligation"
                    )
                obligation = dict(existing)
                return await self._add_sources(
                    conn,
                    obligation,
                    [
                        {
                            "source_type": "sms_message",
                            "source_id": message_id,
                            "source_role": "inbound_message",
                            "occurred_at": happened_at,
                        }
                    ],
                    None,
                )

            obligation = dict(row)
            await self._insert_event(
                conn,
                obligation_id,
                organization_id,
                "created",
                to_state="needs_response",
                reason="inbound_message",
                source_type="sms_message",
                source_id=message_id,
            )
            return await self._add_sources(
                conn,
                obligation,
                [
                    {
                        "source_type": "sms_message",
                        "source_id": message_id,
                        "source_role": "inbound_message",
                        "occurred_at": happened_at,
                    }
                ],
                None,
            )

    async def record_outbound_message(
        self,
        *,
        organization_id: str,
        conversation_id: str,
        message_id: str,
        occurred_at: Optional[str] = None,
        operator_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """A human 1:1 reply moves open response work to awaiting_reply.

        No obligation is created if none is open (batch/outreach/automated
        messages are intentionally excluded by callers in Phase 2E).
        """
        async with transaction(self.db) as conn:
            existing = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND kind = 'message_response'
                  AND conversation_id = $2
                  AND state IN ('needs_response', 'awaiting_reply')
                """,
                organization_id,
                conversation_id,
            )
            if existing is None:
                return None
            obligation = dict(existing)
            msg = await conn.fetchrow(
                """
                SELECT id, created_at FROM sms_messages
                WHERE id = $1 AND conversation_id = $2
                """,
                message_id,
                conversation_id,
            )
            if msg is None:
                raise ObligationInvalid("SMS message not found in conversation")
            happened_at = occurred_at or msg.get("created_at") or _now_iso()
            old_state = obligation["state"]
            if old_state != "awaiting_reply":
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET state = 'awaiting_reply',
                        first_addressed_at = COALESCE(first_addressed_at, $3),
                        first_addressed_by_operator_id = COALESCE(first_addressed_by_operator_id, $5),
                        first_response_message_id = COALESCE(first_response_message_id, $6),
                        updated_at = $4
                    WHERE id = $1 AND organization_id = $2
                      AND state = 'needs_response'
                    """,
                    obligation["id"],
                    organization_id,
                    happened_at,
                    _now_iso(),
                    operator_id,
                    message_id,
                )
                await self._insert_event(
                    conn,
                    obligation["id"],
                    organization_id,
                    "state_changed",
                    from_state=old_state,
                    to_state="awaiting_reply",
                    actor_operator_id=operator_id,
                    reason="outbound_message",
                    source_type="sms_message",
                    source_id=message_id,
                )
            return await self._add_sources(
                conn,
                obligation,
                [
                    {
                        "source_type": "sms_message",
                        "source_id": message_id,
                        "source_role": "outbound_message",
                        "occurred_at": happened_at,
                    }
                ],
                operator_id,
            )

    async def reopen_after_failed_response(
        self,
        *,
        organization_id: str,
        conversation_id: str,
        message_id: str,
        occurred_at: Optional[str] = None,
        reason: str = "delivery_failed",
    ) -> Optional[dict[str, Any]]:
        """Return an awaiting cycle to needs_response after reply delivery fails.

        Preserves the cycle deadline. Never overwrites newer customer activity,
        a newer valid human outbound reply, or independently resolved work.
        """
        async with transaction(self.db) as conn:
            msg = await conn.fetchrow(
                """
                SELECT id, created_at, operator_id, is_batch, origin
                FROM sms_messages
                WHERE id = $1 AND conversation_id = $2
                """,
                message_id,
                conversation_id,
            )
            if msg is None:
                return None
            msg = dict(msg)
            failed_at = msg.get("created_at") or _now_iso()
            existing = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND kind = 'message_response'
                  AND conversation_id = $2
                  AND state IN ('needs_response', 'awaiting_reply')
                """,
                organization_id,
                conversation_id,
            )
            if existing is None or existing["state"] != "awaiting_reply":
                return dict(existing) if existing else None
            obligation = dict(existing)
            # A newer inbound customer message is already a new activity; do
            # not erase it or mutate its cycle.
            newer_inbound = await conn.fetchrow(
                """
                SELECT 1 FROM sms_messages
                WHERE conversation_id = $1 AND direction = 'inbound'
                  AND created_at > $2
                LIMIT 1
                """,
                conversation_id, failed_at,
            )
            if newer_inbound:
                return obligation
            # A newer accepted human 1:1 outbound reply already satisfies the
            # response; this delayed failure for an older message must not
            # reopen the thread.
            newer_reply = await conn.fetchrow(
                """
                SELECT 1 FROM sms_messages
                WHERE conversation_id = $1 AND direction = 'outbound'
                  AND id <> $2 AND is_batch = 0
                  AND COALESCE(origin, 'manual') = 'manual'
                  AND status IN ('sent', 'delivered', 'accepted')
                  AND created_at >= $3
                LIMIT 1
                """,
                conversation_id, message_id, failed_at,
            )
            if newer_reply:
                return obligation
            first_msg = obligation.get("first_response_message_id")
            if first_msg and str(first_msg) != message_id:
                return obligation
            happened_at = occurred_at or _now_iso()
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state = 'needs_response',
                    first_addressed_at = NULL,
                    first_addressed_by_operator_id = NULL,
                    first_response_message_id = NULL,
                    cycle_started_at = COALESCE(cycle_started_at, first_required_attention_at),
                    last_reopened_at = $3,
                    reopened_count = COALESCE(reopened_count, 0) + 1,
                    updated_at = $3
                WHERE id = $1 AND organization_id = $2
                  AND state = 'awaiting_reply'
                """,
                obligation["id"], organization_id, happened_at,
            )
            await self._insert_event(
                conn,
                obligation["id"],
                organization_id,
                "reopened",
                from_state="awaiting_reply",
                to_state="needs_response",
                reason=reason,
                source_type="sms_message",
                source_id=message_id,
                metadata={"failed_message_id": message_id},
            )
            return await self._reload(conn, obligation["id"], organization_id)

    async def assign(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        new_assignee_operator_id: Optional[str],
        actor_operator_id: Optional[str],
        actor_role: str,
        scoped_operator_ids: Optional[list[str]] = None,
        source: str = "manual",
        reason: Optional[str] = None,
    ) -> dict[str, Any]:
        """Atomically claim, delegate, reassign, or release callback work."""
        if source not in ASSIGNMENT_SOURCES:
            raise ObligationInvalid("Unsupported assignment source")

        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["kind"] != "callback":
                raise ObligationInvalid(
                    "Message-response responsibility is owned by sms_conversations"
                )
            if obligation["state"] in TERMINAL_STATES:
                raise ObligationConflict("Cannot reassign terminal communication work")

            current_id = obligation.get("assigned_operator_id")
            scope = set(scoped_operator_ids or [])
            role = (actor_role or "").lower()

            if role != "admin":
                if role == "manager":
                    allowed = bool(
                        (current_id is None or current_id in scope)
                        and (
                            new_assignee_operator_id is None
                            or new_assignee_operator_id in scope
                        )
                    )
                else:
                    allowed = current_id in (None, actor_operator_id)
                if not allowed:
                    raise ObligationForbidden(
                        "You are not authorized to change this communication's assignee"
                    )

            if new_assignee_operator_id is not None:
                await self._assert_active_operator(
                    obligation["organization_id"], new_assignee_operator_id
                )

            if current_id == new_assignee_operator_id:
                return obligation

            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET assigned_operator_id = $3,
                    assignment_source = $4,
                    assigned_at = $5,
                    assigned_by_operator_id = $6,
                    updated_at = $7
                WHERE id = $1 AND organization_id = $2
                  AND state NOT IN ('resolved', 'dismissed')
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                new_assignee_operator_id,
                source if new_assignee_operator_id else None,
                now if new_assignee_operator_id else None,
                actor_operator_id if new_assignee_operator_id else None,
                now,
            )
            if updated is None:
                raise ObligationConflict(
                    "Communication work changed concurrently; refresh and retry"
                )

            if new_assignee_operator_id is None:
                event_type = "released"
            elif current_id is None:
                event_type = "assigned"
            else:
                event_type = "reassigned"
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                event_type,
                actor_operator_id=actor_operator_id,
                previous_assignee_operator_id=current_id,
                new_assignee_operator_id=new_assignee_operator_id,
                reason=reason,
                metadata={"assignment_source": source},
            )
            return dict(updated)

    async def acknowledge(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        actor_operator_id: str,
        actor_role: str,
        scoped_operator_ids: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["state"] in TERMINAL_STATES:
                raise ObligationConflict("Cannot acknowledge terminal communication work")

            assignee = obligation.get("assigned_operator_id")
            if obligation["kind"] == "message_response":
                conv = await conn.fetchrow(
                    "SELECT assigned_operator_id FROM sms_conversations WHERE id = $1",
                    obligation.get("conversation_id"),
                )
                assignee = conv.get("assigned_operator_id") if conv else None
            if actor_role != "admin":
                if assignee and actor_operator_id != assignee:
                    raise ObligationForbidden(
                        "Only the responsible employee can acknowledge this work"
                    )
                if (
                    actor_role == "manager"
                    and scoped_operator_ids is not None
                    and assignee
                    and assignee not in set(scoped_operator_ids)
                ):
                    raise ObligationForbidden(
                        "This communication is outside your authorized team"
                    )
            if obligation.get("acknowledged_at"):
                return obligation

            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET acknowledged_at = $3,
                    acknowledged_by_operator_id = $4,
                    updated_at = $3
                WHERE id = $1 AND organization_id = $2
                  AND acknowledged_at IS NULL
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                now,
                actor_operator_id,
            )
            if updated is None:
                return await self._reload(conn, obligation_id, organization_id)
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                "acknowledged",
                actor_operator_id=actor_operator_id,
            )
            return dict(updated)

    async def record_attempt(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        actor_operator_id: Optional[str],
        source_call_id: Optional[str] = None,
        occurred_at: Optional[str] = None,
        successful: bool = False,
        clear_schedule: bool = True,
        metadata: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        """Record a genuine human callback attempt without resolving by itself."""
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["kind"] != "callback":
                raise ObligationInvalid("Attempts apply only to callback obligations")
            if obligation["state"] in TERMINAL_STATES:
                raise ObligationConflict("Cannot record an attempt on terminal work")
            if source_call_id:
                await self._validate_sources(
                    conn,
                    obligation["organization_id"],
                    [
                        {
                            "source_type": "call_log",
                            "source_id": source_call_id,
                            "source_role": "callback_attempt",
                        }
                    ],
                )

            now = occurred_at or _now_iso()
            next_state = obligation["state"]
            scheduled_event_id = obligation.get("scheduled_event_id")
            scheduled_for = obligation.get("scheduled_for")
            if obligation["state"] == "scheduled" and clear_schedule:
                next_state = "needs_callback"
                scheduled_event_id = None
                scheduled_for = None

            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = $3,
                    attempt_count = attempt_count + 1,
                    last_attempt_at = $4,
                    first_addressed_at = COALESCE(first_addressed_at, $4),
                    first_successful_contact_at = CASE
                        WHEN $5 THEN COALESCE(first_successful_contact_at, $4)
                        ELSE first_successful_contact_at
                    END,
                    last_activity_at = GREATEST(COALESCE(last_activity_at, $4), $4),
                    scheduled_event_id = $6,
                    scheduled_for = $7,
                    updated_at = $8
                WHERE id = $1 AND organization_id = $2
                  AND state NOT IN ('resolved', 'dismissed')
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                next_state,
                now,
                bool(successful),
                scheduled_event_id,
                scheduled_for,
                _now_iso(),
            )
            if updated is None:
                raise ObligationConflict(
                    "Communication work changed concurrently; refresh and retry"
                )

            if source_call_id:
                source = {
                    "source_type": "call_log",
                    "source_id": source_call_id,
                    "source_role": "callback_attempt",
                    "occurred_at": now,
                }
                await self._add_sources(
                    conn, obligation, [source], actor_operator_id
                )
            if next_state != obligation["state"]:
                await self._insert_event(
                    conn,
                    obligation_id,
                    obligation["organization_id"],
                    "state_changed",
                    from_state=obligation["state"],
                    to_state=next_state,
                    actor_operator_id=actor_operator_id,
                    reason="unsuccessful_callback_attempt",
                )
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                "attempt_recorded",
                from_state=obligation["state"],
                to_state=next_state,
                actor_operator_id=actor_operator_id,
                source_type="call_log" if source_call_id else None,
                source_id=source_call_id,
                metadata=metadata,
            )
            return dict(updated)

    async def resolve(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        actor_operator_id: Optional[str],
        reason: Optional[str] = None,
        resolved_at: Optional[str] = None,
        successful_contact: bool = True,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        resolution_channel: Optional[str] = None,
    ) -> dict[str, Any]:
        """Atomically resolve active work. First resolver wins; others conflict."""
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["state"] in TERMINAL_STATES:
                raise ObligationConflict("Communication work is already closed")
            if source_type and source_id:
                await self._validate_sources(
                    conn,
                    obligation["organization_id"],
                    [
                        {
                            "source_type": source_type,
                            "source_id": source_id,
                            "source_role": "resolution",
                        }
                    ],
                )

            now = resolved_at or _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = 'resolved',
                    resolved_at = $3,
                    resolved_by_operator_id = $4,
                    resolution_reason = $5,
                    resolution_channel = COALESCE($8, resolution_channel),
                    first_addressed_at = COALESCE(first_addressed_at, $3),
                    first_successful_contact_at = CASE
                        WHEN $6 THEN COALESCE(first_successful_contact_at, $3)
                        ELSE first_successful_contact_at
                    END,
                    last_activity_at = GREATEST(COALESCE(last_activity_at, $3), $3),
                    updated_at = $7
                WHERE id = $1 AND organization_id = $2
                  AND state NOT IN ('resolved', 'dismissed')
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                now,
                actor_operator_id,
                reason,
                bool(successful_contact),
                _now_iso(),
                resolution_channel,
            )
            if updated is None:
                raise ObligationConflict(
                    "Communication work was resolved or dismissed concurrently"
                )

            if source_type and source_id:
                await self._add_sources(
                    conn,
                    obligation,
                    [
                        {
                            "source_type": source_type,
                            "source_id": source_id,
                            "source_role": "resolution",
                            "occurred_at": now,
                        }
                    ],
                    actor_operator_id,
                )
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                "resolved",
                from_state=obligation["state"],
                to_state="resolved",
                actor_operator_id=actor_operator_id,
                source_type=source_type,
                source_id=source_id,
                reason=reason,
                metadata={
                    "successful_contact": bool(successful_contact),
                    "resolution_channel": resolution_channel,
                },
            )
            return dict(updated)

    async def dismiss(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        actor_operator_id: Optional[str],
        reason: str,
        notes: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
    ) -> dict[str, Any]:
        if reason not in DISMISSAL_REASONS:
            raise ObligationInvalid("Unsupported dismissal reason")
        if reason == "other" and not (notes or "").strip():
            raise ObligationInvalid("Explanatory text is required for dismissal reason 'other'")

        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["state"] in TERMINAL_STATES:
                raise ObligationConflict("Communication work is already closed")

            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = 'dismissed',
                    dismissed_at = $3,
                    dismissed_by_operator_id = $4,
                    dismissal_reason = $5,
                    dismissal_notes = $6,
                    last_activity_at = GREATEST(COALESCE(last_activity_at, $3), $3),
                    updated_at = $7
                WHERE id = $1 AND organization_id = $2
                  AND state NOT IN ('resolved', 'dismissed')
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                now,
                actor_operator_id,
                reason,
                (notes or "").strip() or None,
                _now_iso(),
            )
            if updated is None:
                raise ObligationConflict(
                    "Communication work was resolved or dismissed concurrently"
                )
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                "dismissed",
                from_state=obligation["state"],
                to_state="dismissed",
                actor_operator_id=actor_operator_id,
                source_type=source_type,
                source_id=source_id,
                reason=reason,
                metadata={"notes": (notes or "").strip() or None},
            )
            return dict(updated)

    async def reopen(
        self,
        obligation_id: str,
        *,
        organization_id: Optional[str],
        actor_operator_id: Optional[str],
        reason: Optional[str] = None,
    ) -> dict[str, Any]:
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                obligation_id,
                organization_id,
            )
            if row is None:
                raise ObligationNotFound("Obligation not found")
            obligation = dict(row)
            if obligation["state"] not in TERMINAL_STATES:
                return obligation
            next_state = (
                "needs_response"
                if obligation["kind"] == "message_response"
                else "needs_callback"
            )
            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = $3,
                    resolved_at = NULL,
                    resolved_by_operator_id = NULL,
                    resolution_reason = NULL,
                    dismissed_at = NULL,
                    dismissed_by_operator_id = NULL,
                    dismissal_reason = NULL,
                    dismissal_notes = NULL,
                    cycle_started_at = $4,
                    first_addressed_at = NULL,
                    first_addressed_by_operator_id = NULL,
                    first_response_message_id = NULL,
                    overdue_notified_at = NULL,
                    reopened_count = reopened_count + 1,
                    last_reopened_at = $4,
                    updated_at = $5
                WHERE id = $1 AND organization_id = $2
                  AND state IN ('resolved', 'dismissed')
                RETURNING *
                """,
                obligation_id,
                obligation["organization_id"],
                next_state,
                now,
                _now_iso(),
            )
            if updated is None:
                raise ObligationConflict(
                    "Communication work changed concurrently; refresh and retry"
                )
            await self._insert_event(
                conn,
                obligation_id,
                obligation["organization_id"],
                "reopened",
                from_state=obligation["state"],
                to_state=next_state,
                actor_operator_id=actor_operator_id,
                reason=reason,
            )
            return dict(updated)

    # ── Internal helpers ────────────────────────────────────────────────

    async def mark_overdue_notified(
        self,
        obligation_id: str,
        *,
        organization_id: str,
        notified_at: Optional[str] = None,
        reason: str = "response_overdue",
    ) -> bool:
        """Atomically stamp overdue notification once per needs_response cycle."""
        now = notified_at or _now_iso()
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE id = $1 AND organization_id = $2
                  AND kind = 'message_response' AND state = 'needs_response'
                """,
                obligation_id, organization_id,
            )
            if row is None or row.get("overdue_notified_at"):
                return False
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET overdue_notified_at = $3, updated_at = $3
                WHERE id = $1 AND organization_id = $2
                  AND state = 'needs_response'
                  AND overdue_notified_at IS NULL
                RETURNING id
                """,
                obligation_id, organization_id, now,
            )
            if updated is None:
                return False
            await self._insert_event(
                conn,
                obligation_id,
                organization_id,
                "notification_emitted",
                from_state="needs_response",
                to_state="needs_response",
                reason=reason,
                metadata={"cycle_started_at": row.get("cycle_started_at")},
            )
            return True

    def _normalize_sources(
        self, sources: Optional[Iterable[dict[str, Any]]]
    ) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        seen: set[tuple[str, str, str]] = set()
        for raw in sources or []:
            if not isinstance(raw, dict):
                continue
            source_type = str(raw.get("source_type") or "").strip()
            source_id = str(raw.get("source_id") or "").strip()
            source_role = str(raw.get("source_role") or "").strip()
            if not source_type or not source_id or not source_role:
                continue
            key = (source_type, source_id, source_role)
            if key in seen:
                continue
            seen.add(key)
            out.append(
                {
                    "source_type": source_type,
                    "source_id": source_id,
                    "source_role": source_role,
                    "occurred_at": raw.get("occurred_at"),
                }
            )
        return out

    async def _validate_sources(
        self, conn, organization_id: str, sources: list[dict[str, Any]]
    ) -> None:
        for source in sources:
            source_type = source["source_type"]
            source_id = source["source_id"]
            if source_type == "call_log":
                row = await conn.fetchrow(
                    """
                    SELECT organization_id FROM call_logs
                    WHERE id = $1
                    """,
                    source_id,
                )
                if row is None:
                    raise ObligationInvalid("Source call log not found")
                source_org = row.get("organization_id")
                if source_org and source_org != organization_id:
                    raise ObligationInvalid("Source call log belongs to another organization")
            elif source_type == "sms_message":
                row = await conn.fetchrow(
                    """
                    SELECT c.organization_id
                    FROM sms_messages m
                    JOIN sms_conversations c ON c.id = m.conversation_id
                    WHERE m.id = $1
                    """,
                    source_id,
                )
                if row is None:
                    raise ObligationInvalid("Source SMS message not found")
                if row.get("organization_id") != organization_id:
                    raise ObligationInvalid("Source SMS message belongs to another organization")
            elif source_type == "event":
                row = await conn.fetchrow(
                    "SELECT organization_id FROM events WHERE id = $1",
                    source_id,
                )
                if row is None:
                    raise ObligationInvalid("Source event not found")
                if row.get("organization_id") != organization_id:
                    raise ObligationInvalid("Source event belongs to another organization")

    async def _with_call_timestamps(
        self, conn, organization_id: str, sources: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        resolved = []
        for source in sources:
            occurred_at = source.get("occurred_at")
            if source["source_type"] == "call_log" and not occurred_at:
                row = await conn.fetchrow(
                    """
                    SELECT created_at FROM call_logs
                    WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
                    """,
                    source["source_id"],
                    organization_id,
                )
                occurred_at = row.get("created_at") if row else None
            resolved.append({**source, "occurred_at": occurred_at})
        return resolved

    async def _add_sources(
        self,
        conn,
        obligation: dict[str, Any],
        sources: list[dict[str, Any]],
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        if not sources:
            return await self._reload(
                conn, obligation["id"], obligation["organization_id"]
            )
        now = _now_iso()
        for source in sources:
            inserted = await conn.fetchrow(
                """
                INSERT INTO communication_obligation_sources (
                    id, obligation_id, organization_id, source_type, source_id,
                    source_role, occurred_at, linked_by_operator_id, created_at
                )
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT DO NOTHING
                RETURNING id
                """,
                str(uuid.uuid4()),
                obligation["id"],
                obligation["organization_id"],
                source["source_type"],
                source["source_id"],
                source["source_role"],
                source.get("occurred_at"),
                actor_operator_id,
                now,
            )
            if inserted:
                await self._insert_event(
                    conn,
                    obligation["id"],
                    obligation["organization_id"],
                    "source_linked",
                    actor_operator_id=actor_operator_id,
                    source_type=source["source_type"],
                    source_id=source["source_id"],
                    reason=source["source_role"],
                )

        aggregated = await conn.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE source_role IN ('missed_call', 'inbound_message')
                )::INTEGER AS source_count,
                MIN(occurred_at) FILTER (
                    WHERE source_role IN ('missed_call', 'inbound_message')
                ) AS first_source_at,
                MAX(occurred_at) FILTER (
                    WHERE source_role IN ('missed_call', 'inbound_message')
                ) AS last_source_at
            FROM communication_obligation_sources
            WHERE obligation_id = $1
            """,
            obligation["id"],
        )
        source_count = (aggregated or {}).get("source_count") or 0
        first_source_at = (aggregated or {}).get("first_source_at")
        last_source_at = (aggregated or {}).get("last_source_at")
        await conn.execute(
            """
            UPDATE communication_obligations
            SET source_count = $3,
                first_source_at = $4::TEXT,
                last_source_at = $5::TEXT,
                last_activity_at = CASE
                    WHEN $5::TEXT IS NULL THEN last_activity_at
                    WHEN last_activity_at IS NULL OR $5::TEXT > last_activity_at THEN $5::TEXT
                    ELSE last_activity_at
                END,
                updated_at = $6
            WHERE id = $1 AND organization_id = $2
            """,
            obligation["id"],
            obligation["organization_id"],
            source_count,
            first_source_at,
            last_source_at,
            now,
        )
        return await self._reload(conn, obligation["id"], obligation["organization_id"])

    async def _insert_event(
        self,
        conn,
        obligation_id: str,
        organization_id: str,
        event_type: str,
        *,
        from_state: Optional[str] = None,
        to_state: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        previous_assignee_operator_id: Optional[str] = None,
        new_assignee_operator_id: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        reason: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        await conn.execute(
            """
            INSERT INTO communication_obligation_events (
                id, obligation_id, organization_id, event_type,
                from_state, to_state, actor_operator_id,
                previous_assignee_operator_id, new_assignee_operator_id,
                source_type, source_id, reason, metadata, created_at
            )
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            """,
            str(uuid.uuid4()),
            obligation_id,
            organization_id,
            event_type,
            from_state,
            to_state,
            actor_operator_id,
            previous_assignee_operator_id,
            new_assignee_operator_id,
            source_type,
            source_id,
            reason,
            json.dumps(metadata, sort_keys=True) if metadata is not None else None,
            _now_iso(),
        )

    async def _reload(self, conn, obligation_id: str, organization_id: Optional[str]):
        row = await conn.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            obligation_id,
            organization_id,
        )
        if row is None:
            raise ObligationNotFound("Obligation not found")
        return dict(row)

    async def _assert_active_operator(
        self, organization_id: str, operator_id: str
    ) -> None:
        row = await self.db.fetchrow(
            """
            SELECT id FROM operators
            WHERE id = $1 AND organization_id = $2
              AND is_active = 1 AND deleted_at IS NULL
            """,
            operator_id,
            organization_id,
        )
        if row is None:
            raise ObligationInvalid(
                "Assigned employee must be active and belong to the same organization"
            )
