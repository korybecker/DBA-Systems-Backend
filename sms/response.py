"""
backend/sms/response.py

Phase 2E-2 response-management operations for SMS conversations: configurable
business-hours SLA settings, resolve/dismiss/reopen obligations with audit and
permissions, scheduling follow-up/appointment/callback commitments using the
existing Calendar event + Callback services, and internal notes.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from communications.notes import CommunicationNoteService
from communications.obligations import (
    DISMISSAL_REASONS,
    CommunicationObligationService,
    ObligationConflict,
    ObligationInvalid,
    ObligationNotFound,
)
from sms.access import (
    allowed_kinds_for_user,
    can_respond,
    get_conversation_record,
    scoped_operator_ids_for_user,
)
from sms.workflow import (
    normalize_response_settings,
    response_deadline_for,
    response_workflow_enabled,
)


class MessageResponseError(Exception):
    """Base domain error for response API mapping."""


class MessageResponseNotFound(MessageResponseError):
    pass


class MessageResponseForbidden(MessageResponseError):
    pass


class MessageResponseConflict(MessageResponseError):
    pass


class MessageResponseInvalid(MessageResponseError):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


RESOLUTION_CHANNELS = frozenset({
    "sms", "call", "email", "internal", "in_person", "other", "manual",
})
RESOLUTION_REASONS = frozenset({
    "replied", "mark_addressed", "phone_call", "appointment_booked",
    "callback_resolved", "meeting", "no_longer_needed", "other",
})
COMMITMENT_TYPES = frozenset({"follow_up", "callback", "appointment"})
DISMISSAL_REASON_VALUES = DISMISSAL_REASONS
VALID_WORKSPACE_VIEWS = frozenset({
    "all", "needs_response", "mine", "unassigned", "awaiting",
    "scheduled", "overdue", "unread", "unknown", "resolved", "dismissed",
    "restricted",
})


class SmsResponseService:
    def __init__(self, db):
        self.db = db

    # ── response settings ────────────────────────────────────────────────
    async def get_settings(self, organization_id: str) -> dict[str, Any]:
        row = None
        try:
            row = await self.db.fetchrow(
                "SELECT * FROM sms_response_settings WHERE organization_id = $1",
                organization_id,
            )
        except Exception:
            row = None
        data = normalize_response_settings(dict(row) if row else None)
        data["organization_id"] = organization_id
        data["is_persisted"] = bool(row)
        data["updated_by_operator_id"] = row.get("updated_by_operator_id") if row else None
        data["updated_at"] = row.get("updated_at") if row else None
        return data

    async def update_settings(
        self,
        organization_id: str,
        values: dict[str, Any],
        *,
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        # Schema already validated types/ranges; normalize guarantees safe defaults.
        normalized = normalize_response_settings({**values})
        now = _now()
        await self.db.execute(
            """
            INSERT INTO sms_response_settings (
                organization_id, overdue_monitoring_enabled, timezone,
                business_days, business_start_minutes, business_end_minutes,
                response_threshold_minutes, updated_by_operator_id, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (organization_id) DO UPDATE SET
                overdue_monitoring_enabled = EXCLUDED.overdue_monitoring_enabled,
                timezone = EXCLUDED.timezone,
                business_days = EXCLUDED.business_days,
                business_start_minutes = EXCLUDED.business_start_minutes,
                business_end_minutes = EXCLUDED.business_end_minutes,
                response_threshold_minutes = EXCLUDED.response_threshold_minutes,
                updated_by_operator_id = EXCLUDED.updated_by_operator_id,
                updated_at = EXCLUDED.updated_at
            """,
            organization_id,
            normalized["overdue_monitoring_enabled"],
            normalized["timezone"],
            normalized["business_days"],
            normalized["business_start_minutes"],
            normalized["business_end_minutes"],
            normalized["response_threshold_minutes"],
            actor_operator_id,
            now,
        )
        return await self.get_settings(organization_id)

    # ── permission / lookup helpers ──────────────────────────────────────
    async def _conversation_for_actor(self, conversation_id: str, actor: dict) -> dict:
        conv = await get_conversation_record(self.db, conversation_id)
        if not conv or conv.get("organization_id") != actor.get("organization_id"):
            raise MessageResponseNotFound("SMS conversation not found.")
        allowed = allowed_kinds_for_user(actor)
        if allowed is not None and conv.get("entity_kind") not in allowed:
            raise MessageResponseNotFound("SMS conversation not found.")
        return conv

    async def _require_action_permission(self, conv: dict, actor: dict) -> None:
        scoped = await scoped_operator_ids_for_user(actor, self.db)
        if not can_respond(conv, actor, scoped):
            raise MessageResponseForbidden(
                "This conversation is assigned to another employee. "
                "Only the responsible employee, their manager, or an administrator may act on it."
            )

    async def _latest_obligation(self, conversation_id: str, organization_id: str) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE organization_id = $1 AND conversation_id = $2
              AND kind = 'message_response'
            ORDER BY CASE WHEN state IN ('needs_response', 'awaiting_reply') THEN 0 ELSE 1 END,
                     created_at DESC
            LIMIT 1
            """,
            organization_id, conversation_id,
        )
        return dict(row) if row else None

    async def _open_obligation(self, conversation_id: str, organization_id: str) -> Optional[dict]:
        row = await self.db.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE organization_id = $1 AND conversation_id = $2
              AND kind = 'message_response'
              AND state IN ('needs_response', 'awaiting_reply')
            ORDER BY created_at DESC
            LIMIT 1
            """,
            organization_id, conversation_id,
        )
        return dict(row) if row else None

    async def _validate_source(
        self, conv: dict, source_type: Optional[str], source_id: Optional[str]
    ) -> None:
        if not source_type or not source_id:
            if source_type == "manual" and not source_id:
                return
            if source_type or source_id:
                raise MessageResponseInvalid("Both source_type and source_id are required together.")
            return
        org = conv["organization_id"]
        if source_type == "sms_message":
            row = await self.db.fetchrow(
                """
                SELECT m.id FROM sms_messages m
                JOIN sms_conversations c ON c.id = m.conversation_id
                WHERE m.id = $1 AND c.organization_id = $2 AND c.id = $3
                """,
                source_id, org, conv["id"],
            )
            if not row:
                raise MessageResponseInvalid("Supporting SMS message was not found in this conversation.")
        elif source_type == "call_log":
            row = await self.db.fetchrow(
                "SELECT organization_id FROM call_logs WHERE id = $1",
                source_id,
            )
            if not row or row.get("organization_id") not in (None, org):
                raise MessageResponseInvalid("Supporting call record was not found.")
        elif source_type == "event":
            row = await self.db.fetchrow(
                "SELECT organization_id FROM events WHERE id = $1 AND deleted_at IS NULL",
                source_id,
            )
            if not row or row.get("organization_id") != org:
                raise MessageResponseInvalid("Supporting event was not found.")
        elif source_type not in ("manual", "legacy_list_entry"):
            raise MessageResponseInvalid("Unsupported supporting-evidence type.")

    # ── obligation actions ───────────────────────────────────────────────
    async def resolve_obligation(
        self,
        conversation_id: str,
        actor: dict,
        *,
        reason: str = "mark_addressed",
        channel: str = "manual",
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        notes: Optional[str] = None,
    ) -> dict[str, Any]:
        reason = (reason or "mark_addressed").strip()
        channel = (channel or "manual").strip()
        if reason not in RESOLUTION_REASONS:
            raise MessageResponseInvalid("Unsupported resolution reason.")
        if channel not in RESOLUTION_CHANNELS:
            raise MessageResponseInvalid("Unsupported resolution channel.")
        if reason == "other" and not (notes or "").strip():
            raise MessageResponseInvalid("Notes are required when the resolution reason is other.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        await self._validate_source(conv, source_type, source_id)
        obligation = await self._latest_obligation(conversation_id, conv["organization_id"])
        if not obligation:
            raise MessageResponseConflict("There is no response obligation to address.")
        if obligation["state"] in ("resolved", "dismissed"):
            # Idempotent double-submit: return the already-closed cycle.
            return {**obligation, "already_closed": True, "conversation_id": conversation_id}
        try:
            updated = await CommunicationObligationService(self.db).resolve(
                obligation["id"],
                organization_id=conv["organization_id"],
                actor_operator_id=actor.get("operator_id"),
                reason=reason,
                source_type=source_type,
                source_id=source_id,
                resolution_channel=channel,
            )
        except ObligationConflict as exc:
            raise MessageResponseConflict(str(exc)) from exc
        except ObligationNotFound as exc:
            raise MessageResponseNotFound(str(exc)) from exc
        except ObligationInvalid as exc:
            raise MessageResponseInvalid(str(exc)) from exc
        if (notes or "").strip():
            await CommunicationNoteService(self.db).create_note(
                organization_id=conv["organization_id"],
                author_operator_id=actor.get("operator_id"),
                body=notes,
                conversation_id=conversation_id,
                obligation_id=updated["id"],
                contact_type="lead" if conv.get("entity_kind") == "prospect" else conv.get("entity_kind") if conv.get("entity_kind") in ("agent", "buyer") else None,
                contact_id=conv.get("entity_id") if conv.get("entity_kind") in ("agent", "buyer", "prospect") else None,
            )
        return {**updated, "conversation_id": conversation_id, "already_closed": False}

    async def dismiss_obligation(
        self,
        conversation_id: str,
        actor: dict,
        *,
        reason: str,
        notes: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
    ) -> dict[str, Any]:
        reason = (reason or "").strip()
        if reason not in DISMISSAL_REASONS:
            raise MessageResponseInvalid("Unsupported dismissal reason.")
        if reason == "other" and not (notes or "").strip():
            raise MessageResponseInvalid("Notes are required when the dismissal reason is other.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        await self._validate_source(conv, source_type, source_id)
        obligation = await self._latest_obligation(conversation_id, conv["organization_id"])
        if not obligation:
            raise MessageResponseConflict("There is no response obligation to dismiss.")
        if obligation["state"] in ("resolved", "dismissed"):
            return {**obligation, "already_closed": True, "conversation_id": conversation_id}
        try:
            updated = await CommunicationObligationService(self.db).dismiss(
                obligation["id"],
                organization_id=conv["organization_id"],
                actor_operator_id=actor.get("operator_id"),
                reason=reason,
                notes=notes,
                source_type=source_type,
                source_id=source_id,
            )
        except ObligationConflict as exc:
            raise MessageResponseConflict(str(exc)) from exc
        except ObligationInvalid as exc:
            raise MessageResponseInvalid(str(exc)) from exc
        return {**updated, "conversation_id": conversation_id, "already_closed": False}

    async def reopen_obligation(
        self,
        conversation_id: str,
        actor: dict,
        *,
        reason: Optional[str] = None,
    ) -> dict[str, Any]:
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        obligation = await self._latest_obligation(conversation_id, conv["organization_id"])
        if not obligation:
            raise MessageResponseNotFound("No response obligation found for this conversation.")
        if obligation["state"] not in ("resolved", "dismissed"):
            return {**obligation, "already_open": True, "conversation_id": conversation_id}
        try:
            updated = await CommunicationObligationService(self.db).reopen(
                obligation["id"],
                organization_id=conv["organization_id"],
                actor_operator_id=actor.get("operator_id"),
                reason=reason or "reopened",
            )
        except ObligationConflict as exc:
            raise MessageResponseConflict(str(exc)) from exc
        return {**updated, "conversation_id": conversation_id, "already_open": False}

    # ── scheduling ───────────────────────────────────────────────────────
    async def schedule_commitment(
        self,
        conversation_id: str,
        actor: dict,
        *,
        commitment_type: str,
        scheduled_for: str,
        notes: Optional[str] = None,
        assigned_operator_id: Optional[str] = None,
        mark_addressed: bool = False,
        resolution_reason: Optional[str] = None,
    ) -> dict[str, Any]:
        if commitment_type not in COMMITMENT_TYPES:
            raise MessageResponseInvalid("Unsupported commitment type.")
        try:
            when = _parse_iso(scheduled_for)
        except Exception as exc:
            raise MessageResponseInvalid("scheduled_for must be an ISO-8601 timestamp.") from exc
        now_dt = datetime.now(timezone.utc)
        if when < now_dt - timedelta(minutes=5):
            raise MessageResponseInvalid("Scheduled time must be in the future.")
        if when > now_dt + timedelta(days=730):
            raise MessageResponseInvalid("Scheduled time is too far in the future.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        actor_id = actor.get("operator_id")
        org = conv["organization_id"]
        now = _now()
        scheduled_iso = when.isoformat()
        assigned = assigned_operator_id or conv.get("effective_owner_operator_id") or actor_id
        if assigned != actor_id and actor.get("role") not in ("admin", "manager"):
            raise MessageResponseForbidden("Only managers or administrators may assign a commitment to another employee.")

        kind = conv.get("entity_kind")
        obligation_for_link = (await self._latest_obligation(conversation_id, org) or {}).get("id")
        entity_col = {"prospect": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}.get(kind)
        event_id = str(uuid.uuid4())
        purpose = {"follow_up": "follow_up", "appointment": "appointment", "callback": "callback"}[commitment_type]
        async with self.db.acquire() as conn:
            async with conn.transaction():
                if entity_col and conv.get("entity_id"):
                    await conn.execute(
                        f"""
                        INSERT INTO events (
                            id, {entity_col}, event_time, outcome_notes, status,
                            created_at, updated_at, operator_id, organization_id,
                            assigned_operator_id, assigned_by_operator_id,
                            assigned_at, event_purpose, booked_by_operator_id, booked_at
                        ) VALUES ($1,$2,$3,$4,'Pending',$5,$5,$6,$7,$8,$9,$5,$10,$9,$5)
                        """,
                        event_id, conv["entity_id"], scheduled_iso,
                        (notes or "").strip() or None, now,
                        actor.get("username"), org, assigned, actor_id, purpose,
                    )
                else:
                    # Unknown contacts still get a calendar event; no CRM entity FK.
                    await conn.execute(
                        """
                        INSERT INTO events (
                            id, event_time, outcome_notes, status, created_at,
                            updated_at, operator_id, organization_id,
                            assigned_operator_id, assigned_by_operator_id,
                            assigned_at, event_purpose, booked_by_operator_id, booked_at
                        ) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6,$7,$8,$4,$9,$8,$4)
                        """,
                        event_id, scheduled_iso, (notes or "").strip() or None,
                        now, actor.get("username"), org, assigned, actor_id, purpose,
                    )

                callback_obligation_id = None
                if commitment_type == "callback":
                    from callbacks.service import CallbackService

                    cb_svc = CallbackService(self.db)
                    created = await cb_svc._create_or_merge_callback_on_conn(
                        conn,
                        organization_id=org,
                        phone=conv.get("contact_phone") or "",
                        contact_type="lead" if kind == "prospect" else kind if kind in ("agent", "buyer") else None,
                        contact_id=conv.get("entity_id") if kind in ("prospect", "agent", "buyer") else None,
                        context_key="",
                        owner_operator_id=assigned,
                        assignment_source="manual" if assigned == actor_id else "relationship_owner",
                        source_type="event",
                        source_id=event_id,
                        source_role="scheduled_event",
                        occurred_at=now,
                        origin="employee_created",
                        actor_id=actor_id,
                        metadata={"conversation_id": conversation_id, "scheduled_for": scheduled_iso},
                    )
                    callback_obligation_id = created.get("obligation_id")
                    if callback_obligation_id:
                        cb_row = await conn.fetchrow(
                            """
                            SELECT * FROM communication_obligations
                            WHERE id = $1 AND organization_id = $2
                            FOR UPDATE
                            """,
                            callback_obligation_id, org,
                        )
                        if cb_row and cb_row.get("state") in ("needs_callback", "scheduled"):
                            old_state = cb_row["state"]
                            await conn.execute(
                                """
                                UPDATE communication_obligations
                                SET state = 'scheduled', scheduled_event_id = $3,
                                    scheduled_for = $4, scheduled_by_operator_id = $5,
                                    updated_at = $6
                                WHERE id = $1 AND organization_id = $2
                                  AND state IN ('needs_callback', 'scheduled')
                                """,
                                callback_obligation_id, org, event_id,
                                scheduled_iso, actor_id, now,
                            )
                            if old_state != "scheduled":
                                await cb_svc._event(
                                    conn, dict(cb_row), "state_changed", actor_id,
                                    from_state=old_state, to_state="scheduled",
                                    source_type="event", source_id=event_id,
                                    reason="scheduled_from_messages",
                                )
                        else:
                            callback_obligation_id = None

                commitment_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO sms_conversation_commitments (
                        id, organization_id, conversation_id, obligation_id,
                        event_id, callback_obligation_id, commitment_type,
                        scheduled_for, status, notes, created_by_operator_id,
                        assigned_operator_id, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'pending',$9,$10,$11,$12,$12)
                    """,
                    commitment_id, org, conversation_id,
                    obligation_for_link,
                    event_id, callback_obligation_id, commitment_type,
                    scheduled_iso, (notes or "").strip() or None,
                    actor_id, assigned, now,
                )

        addressed_obligation = None
        if mark_addressed:
            addressed_obligation = await self.resolve_obligation(
                conversation_id,
                actor,
                reason=resolution_reason or (
                    "appointment_booked" if commitment_type == "appointment"
                    else "callback_resolved" if commitment_type == "callback"
                    else "mark_addressed"
                ),
                channel={
                    "appointment": "in_person",
                    "callback": "call",
                    "follow_up": "manual",
                }[commitment_type],
                source_type="event",
                source_id=event_id,
                notes=None,
            )
        return {
            "id": commitment_id,
            "conversation_id": conversation_id,
            "commitment_type": commitment_type,
            "scheduled_for": scheduled_iso,
            "status": "pending",
            "event_id": event_id,
            "callback_obligation_id": callback_obligation_id,
            "assigned_operator_id": assigned,
            "notes": (notes or "").strip() or None,
            "created_by_operator_id": actor_id,
            "created_at": now,
            "addressed_obligation": addressed_obligation,
        }

    # ── identity association / classification / DNC ─────────────────────
    async def _append_identity_event(
        self, conn, *, org: str, conversation_id: str, event_type: str,
        prev_kind, prev_id, new_kind, new_id, actor_id, reason=None, metadata=None,
    ) -> None:
        await conn.execute(
            """
            INSERT INTO sms_conversation_identity_history (
                id, organization_id, conversation_id, event_type,
                previous_entity_kind, previous_entity_id, new_entity_kind,
                new_entity_id, actor_operator_id, reason, metadata, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            """,
            str(uuid.uuid4()), org, conversation_id, event_type,
            prev_kind, prev_id, new_kind, new_id, actor_id, reason,
            json.dumps(metadata or {}), _now(),
        )

    async def _create_contact_record(self, conn, conv: dict, actor: dict, kind: str, name: str, address: Optional[str]) -> dict:
        if kind not in ("prospect", "agent", "buyer"):
            raise MessageResponseInvalid("entity_kind must be prospect, agent, or buyer.")
        name = (name or "").strip()
        if not name:
            raise MessageResponseInvalid("A contact name is required to create a record.")
        phone = conv.get("contact_phone") or ""
        pk = __import__("core.phone", fromlist=["phone_key"]).phone_key(phone)
        now = _now()
        org = conv["organization_id"]
        if kind == "prospect":
            from core.deps import has_prospect_access
            if not has_prospect_access(actor):
                raise MessageResponseForbidden("You do not have access to create prospect records.")
            new_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO leads (
                    id, source_url, address, owner_name, owner_phone,
                    kanban_stage, created_at, updated_at, organization_id,
                    lead_source, do_not_contact, city, state
                ) VALUES ($1,'sms_inbound',$2,$3,$4,'Prospect',$5,$5,$6,'inbound_sms',0,'','')
                """,
                new_id, (address or "").strip() or "Address pending", name,
                phone, now, org,
            )
            return {"kind": "prospect", "id": new_id, "name": name}
        if kind == "agent":
            from core.deps import has_agent_access
            if not has_agent_access(actor):
                raise MessageResponseForbidden("You do not have access to create agent records.")
            new_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO agents (
                    id, full_name, phone, source, created_at,
                    updated_at, organization_id, connection_status,
                    do_not_contact, licensed_city, licensed_state
                ) VALUES ($1,$2,$3,'sms_inbound',$4,$4,$5,'Cold',0,'','')
                """,
                new_id, name, phone, now, org,
            )
            return {"kind": "agent", "id": new_id, "name": name}
        from core.deps import has_buyer_access
        if not has_buyer_access(actor):
            raise MessageResponseForbidden("You do not have access to create buyer records.")
        new_id = str(uuid.uuid4())
        await conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source,
                created_at, updated_at, do_not_contact
            ) VALUES ($1,$2,$3,$4,'sms_inbound',$5,$5,0)
            """,
            new_id, org, name, phone, now,
        )
        return {"kind": "buyer", "id": new_id, "name": name}

    async def _merge_conversations(self, conn, *, source: dict, target: dict, actor: dict) -> None:
        src_id, tgt_id = source["id"], target["id"]
        org = source["organization_id"]
        # Do not merge two open response cycles into a single conversation.
        src_open = await conn.fetchrow(
            "SELECT id FROM communication_obligations WHERE organization_id=$1 AND conversation_id=$2 AND kind='message_response' AND state IN ('needs_response','awaiting_reply')",
            org, src_id,
        )
        tgt_open = await conn.fetchrow(
            "SELECT id FROM communication_obligations WHERE organization_id=$1 AND conversation_id=$2 AND kind='message_response' AND state IN ('needs_response','awaiting_reply')",
            org, tgt_id,
        )
        if src_open and tgt_open:
            raise MessageResponseConflict(
                "Both conversations have open response obligations. Resolve or dismiss one before merging."
            )
        if src_open:
            await conn.execute(
                "UPDATE communication_obligations SET conversation_id=$3, updated_at=$4 WHERE id=$1 AND organization_id=$2",
                src_open["id"], org, tgt_id, _now(),
            )
        for table, col in (
            ("sms_messages", "conversation_id"),
            ("sms_message_status_events", "conversation_id"),
            ("sms_conversation_commitments", "conversation_id"),
            ("communication_notes", "conversation_id"),
        ):
            try:
                async with conn.transaction():
                    await conn.execute(
                        f"UPDATE {table} SET {col}=$3 WHERE {col}=$1 AND organization_id=$2",
                        src_id, org, tgt_id,
                    )
            except Exception:
                # Some legacy/fake tables lack organization_id; savepoint rolled
                # back above keeps the outer merge transaction healthy.
                try:
                    async with conn.transaction():
                        await conn.execute(
                            f"UPDATE {table} SET {col}=$2 WHERE {col}=$1",
                            src_id, tgt_id,
                        )
                except Exception:
                    pass
        # Update latest conversation summary on target from the merged history.
        latest = await conn.fetchrow(
            "SELECT created_at FROM sms_messages WHERE conversation_id=$1 ORDER BY created_at DESC LIMIT 1",
            tgt_id,
        )
        await conn.execute(
            """
            UPDATE sms_conversations
            SET deleted_at = $2, status = 'closed'
            WHERE id = $1
            """,
            src_id, _now(),
        )
        if latest:
            await conn.execute(
                "UPDATE sms_conversations SET last_message_at=$2 WHERE id=$1",
                tgt_id, latest["created_at"],
            )
        await self._append_identity_event(
            conn, org=org, conversation_id=tgt_id, event_type="merged_conversation",
            prev_kind=target.get("entity_kind"), prev_id=target.get("entity_id"),
            new_kind=target.get("entity_kind"), new_id=target.get("entity_id"),
            actor_id=actor.get("operator_id"), reason="confirmed_merge",
            metadata={"merged_conversation_id": src_id, "merged_phone": source.get("contact_phone")},
        )
        await self._append_identity_event(
            conn, org=org, conversation_id=src_id, event_type="merged_into_conversation",
            prev_kind=source.get("entity_kind"), prev_id=source.get("entity_id"),
            new_kind=target.get("entity_kind"), new_id=target.get("entity_id"),
            actor_id=actor.get("operator_id"), reason="confirmed_merge",
            metadata={"target_conversation_id": tgt_id},
        )

    async def associate_contact(
        self,
        conversation_id: str,
        actor: dict,
        *,
        action: str,
        entity_kind: Optional[str] = None,
        entity_id: Optional[str] = None,
        name: Optional[str] = None,
        address: Optional[str] = None,
        confirm_merge: bool = False,
        reason: Optional[str] = None,
    ) -> dict[str, Any]:
        conv = await self._conversation_for_actor(conversation_id, actor)
        is_manager_or_admin = actor.get("role") in ("admin", "manager")
        was_unknown = conv.get("entity_kind") == "unknown"
        if not was_unknown and not is_manager_or_admin:
            raise MessageResponseForbidden(
                "Correcting an established identity requires manager or administrator authorization."
            )
        if was_unknown:
            await self._require_action_permission(conv, actor)
        if action not in ("associate", "create"):
            raise MessageResponseInvalid("action must be associate or create.")
        org = conv["organization_id"]
        target_kind = entity_kind
        target_id = entity_id
        target_name = name
        now = _now()
        async with self.db.acquire() as conn:
            async with conn.transaction():
                if was_unknown:
                    # Claim the unknown conversation if nobody owns it yet.
                    claimed = await conn.execute(
                        "UPDATE sms_conversations SET assigned_operator_id=$1, assigned_at=$2, assigned_by_operator_id=$1 WHERE id=$3 AND assigned_operator_id IS NULL",
                        actor.get("operator_id"), now, conversation_id,
                    )
                    if int(str(claimed).split()[-1]) == 0 and conv.get("assigned_operator_id") not in (None, actor.get("operator_id")):
                        if not is_manager_or_admin:
                            raise MessageResponseForbidden(
                                "This unknown conversation was just claimed by another employee."
                            )
                if action == "create":
                    created = await self._create_contact_record(
                        conn, conv, actor, entity_kind or "", name or "", address
                    )
                    target_kind, target_id, target_name = created["kind"], created["id"], created["name"]
                else:
                    if not target_kind or not target_id:
                        raise MessageResponseInvalid("entity_kind and entity_id are required.")
                    if target_kind not in ("prospect", "agent", "buyer"):
                        raise MessageResponseInvalid("Unsupported contact kind.")
                    from sms.access import allowed_kinds_for_user
                    allowed = allowed_kinds_for_user(actor)
                    if allowed is not None and target_kind not in allowed:
                        raise MessageResponseForbidden("You do not have access to that contact domain.")
                    table, name_col = {
                        "prospect": ("leads", "owner_name"),
                        "agent": ("agents", "full_name"),
                        "buyer": ("buyers", "full_name"),
                    }[target_kind]
                    trow = await conn.fetchrow(
                        f"SELECT id, {name_col} AS name FROM {table} WHERE id=$1 AND organization_id=$2 AND deleted_at IS NULL",
                        target_id, org,
                    )
                    if not trow:
                        raise MessageResponseNotFound("Target contact was not found.")
                    target_name = trow["name"]

                existing_target = await conn.fetchrow(
                    """
                    SELECT c.* FROM sms_conversations c
                    WHERE c.organization_id=$1 AND c.entity_kind=$2 AND c.entity_id=$3
                      AND c.deleted_at IS NULL AND c.id <> $4
                    LIMIT 1
                    """,
                    org, target_kind, target_id, conversation_id,
                )
                if existing_target:
                    if not is_manager_or_admin:
                        raise MessageResponseConflict(
                            "That contact already has a conversation. Ask a manager or administrator to merge them."
                        )
                    if not confirm_merge:
                        raise MessageResponseConflict(
                            "That contact already has a conversation. Confirm merge to combine the history."
                        )
                    await self._merge_conversations(
                        conn, source=conv, target=dict(existing_target), actor=actor
                    )
                    return {
                        "merged": True,
                        "target_conversation_id": existing_target["id"],
                        "merged_conversation_id": conversation_id,
                        "entity_kind": target_kind,
                        "entity_id": target_id,
                        "contact_name": target_name,
                    }

                await conn.execute(
                    """
                    UPDATE sms_conversations
                    SET entity_kind=$2, entity_id=$3, contact_name=$4
                    WHERE id=$1
                    """,
                    conversation_id, target_kind, target_id, target_name,
                )
                await self._append_identity_event(
                    conn, org=org, conversation_id=conversation_id,
                    event_type="created_contact" if action == "create" else "associated",
                    prev_kind=conv.get("entity_kind"), prev_id=conv.get("entity_id"),
                    new_kind=target_kind, new_id=target_id,
                    actor_id=actor.get("operator_id"), reason=reason or action,
                    metadata={"phone": conv.get("contact_phone"), "name": target_name},
                )
                ob = await conn.fetchrow(
                    """
                    SELECT id FROM communication_obligations
                    WHERE organization_id=$1 AND conversation_id=$2 AND kind='message_response'
                      AND state IN ('needs_response','awaiting_reply')
                    LIMIT 1
                    """,
                    org, conversation_id,
                )
                if ob:
                    await conn.execute(
                        """
                        UPDATE communication_obligations
                        SET contact_type=$3, contact_id=$4, updated_at=$5
                        WHERE id=$1 AND organization_id=$2
                        """,
                        ob["id"], org,
                        "lead" if target_kind == "prospect" else target_kind,
                        target_id, now,
                    )
        return {
            "merged": False,
            "conversation_id": conversation_id,
            "entity_kind": target_kind,
            "entity_id": target_id,
            "contact_name": target_name,
        }

    async def detach_contact(self, conversation_id: str, actor: dict, *, reason: Optional[str] = None) -> dict[str, Any]:
        if actor.get("role") not in ("admin", "manager"):
            raise MessageResponseForbidden("Only managers or administrators may detach a contact.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        now = _now()
        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "UPDATE sms_conversations SET entity_kind='unknown', entity_id=NULL, contact_name=NULL WHERE id=$1",
                    conversation_id,
                )
                await self._append_identity_event(
                    conn, org=conv["organization_id"], conversation_id=conversation_id,
                    event_type="detached", prev_kind=conv.get("entity_kind"),
                    prev_id=conv.get("entity_id"), new_kind="unknown", new_id=None,
                    actor_id=actor.get("operator_id"), reason=reason or "identity_correction",
                    metadata={"phone": conv.get("contact_phone")},
                )
        return {"conversation_id": conversation_id, "entity_kind": "unknown", "entity_id": None}

    async def classify_phone(
        self,
        conversation_id: str,
        actor: dict,
        *,
        classification: str,
        notes: Optional[str] = None,
        clear: bool = False,
    ) -> dict[str, Any]:
        allowed = ("spam", "wrong_number", "vendor", "unrelated")
        if classification not in allowed:
            raise MessageResponseInvalid("Unsupported classification.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        if classification in ("spam", "vendor") and actor.get("role") not in ("admin", "manager"):
            raise MessageResponseForbidden("Managers or administrators must apply spam/vendor classifications.")
        org = conv["organization_id"]
        pk = __import__("core.phone", fromlist=["phone_key"]).phone_key(conv.get("contact_phone") or "")
        kind = conv.get("entity_kind")
        target_type = "lead" if kind == "prospect" else kind if kind in ("agent", "buyer") else None
        target_id = conv.get("entity_id") if target_type else None
        now = _now()
        async with self.db.acquire() as conn:
            async with conn.transaction():
                if clear:
                    status = await conn.execute(
                        """
                        UPDATE communication_phone_classifications
                        SET cleared_at=$4, cleared_by_operator_id=$5, updated_at=$4
                        WHERE organization_id=$1 AND phone_key=$2
                          AND classification=$3 AND cleared_at IS NULL
                        """,
                        org, pk, classification, now, actor.get("operator_id"),
                    )
                    if int(str(status).split()[-1]) == 0:
                        raise MessageResponseConflict("No active classification matched.")
                    remaining = await conn.fetchval(
                        """
                        SELECT COUNT(*) FROM communication_phone_classifications
                        WHERE organization_id=$1 AND phone_key=$2 AND cleared_at IS NULL
                          AND classification IN ('spam','wrong_number','vendor','unrelated')
                        """,
                        org, pk,
                    )
                    if not remaining:
                        await conn.execute(
                            """
                            UPDATE sms_conversations
                            SET status='open'
                            WHERE id=$1 AND opted_out_at IS NULL
                              AND status='closed'
                            """,
                            conversation_id,
                        )
                    return {"conversation_id": conversation_id, "classification": classification, "cleared": True}
                existing = await conn.fetchrow(
                    """
                    SELECT id FROM communication_phone_classifications
                    WHERE organization_id=$1 AND phone_key=$2 AND classification=$3
                      AND cleared_at IS NULL
                      AND COALESCE(entity_type, '') = COALESCE($4, '')
                      AND COALESCE(entity_id, '') = COALESCE($5, '')
                    LIMIT 1
                    """,
                    org, pk, classification, target_type, target_id,
                )
                if existing:
                    await conn.execute(
                        "UPDATE communication_phone_classifications SET notes=COALESCE($2, notes), updated_at=$3 WHERE id=$1",
                        existing["id"], notes, now,
                    )
                else:
                    await conn.execute(
                        """
                        INSERT INTO communication_phone_classifications (
                            id, organization_id, phone_key, classification,
                            entity_type, entity_id, notes, created_by_operator_id,
                            created_at, updated_at
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
                        """,
                        str(uuid.uuid4()), org, pk, classification,
                        target_type, target_id, notes, actor.get("operator_id"), now,
                    )
                if classification in ("spam", "wrong_number", "vendor"):
                    await conn.execute(
                        "UPDATE sms_conversations SET status='closed' WHERE id=$1",
                        conversation_id,
                    )
                    await self._dismiss_open_on_conn(
                        conn, conv, actor, reason=classification,
                        notes=notes or f"Classified as {classification}.",
                    )
        return {"conversation_id": conversation_id, "classification": classification, "cleared": False}

    async def _dismiss_open_on_conn(self, conn, conv: dict, actor: dict, *, reason: str, notes: Optional[str]) -> None:
        row = await conn.fetchrow(
            """
            SELECT id FROM communication_obligations
            WHERE organization_id=$1 AND conversation_id=$2 AND kind='message_response'
              AND state IN ('needs_response','awaiting_reply')
            LIMIT 1
            """,
            conv["organization_id"], conv["id"],
        )
        if not row:
            return
        from communications.obligations import CommunicationObligationService

        await CommunicationObligationService(conn).dismiss(
            row["id"], organization_id=conv["organization_id"],
            actor_operator_id=actor.get("operator_id"), reason=reason, notes=notes,
        )

    async def apply_dnc(self, conversation_id: str, actor: dict, *, notes: Optional[str] = None) -> dict[str, Any]:
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        org = conv["organization_id"]
        phone = conv.get("contact_phone") or ""
        kind = conv.get("entity_kind")
        etype = "lead" if kind == "prospect" else kind if kind in ("agent", "buyer") else None
        eid = conv.get("entity_id") if etype else None
        now = _now()
        from communications.eligibility import (
            CommunicationEligibilityService,
            SUPPRESSION_CHANNEL_ALL,
            REASON_DO_NOT_CONTACT,
            SCOPE_ALL,
        )
        await CommunicationEligibilityService(self.db).record_suppression(
            channel=SUPPRESSION_CHANNEL_ALL,
            address=phone,
            reason=REASON_DO_NOT_CONTACT,
            source="manual_dnc",
            scope=SCOPE_ALL,
            organization_id=org,
            entity_type=etype,
            entity_id=eid,
            created_by=actor.get("operator_id"),
        )
        async with self.db.acquire() as conn:
            async with conn.transaction():
                if etype == "lead" and eid:
                    await conn.execute("UPDATE leads SET do_not_contact=1, updated_at=$3 WHERE id=$1 AND organization_id=$2", eid, org, now)
                elif etype == "agent" and eid:
                    await conn.execute("UPDATE agents SET do_not_contact=1, updated_at=$3 WHERE id=$1 AND organization_id=$2", eid, org, now)
                elif etype == "buyer" and eid:
                    await conn.execute("UPDATE buyers SET do_not_contact=1, updated_at=$3 WHERE id=$1 AND organization_id=$2", eid, org, now)
                await conn.execute(
                    "UPDATE sms_conversations SET status='closed', opted_out_at=COALESCE(opted_out_at,$2) WHERE id=$1",
                    conversation_id, now,
                )
                await self._dismiss_open_on_conn(
                    conn, conv, actor, reason="do_not_contact",
                    notes=notes or "Do Not Contact applied from Messages.",
                )
        return {"conversation_id": conversation_id, "restricted": True, "do_not_contact": True}

    async def log_meaningful(self, conversation_id: str, actor: dict, *, notes: Optional[str] = None) -> dict[str, Any]:
        """Explicit employee confirmation of a substantive SMS exchange."""
        conv = await self._conversation_for_actor(conversation_id, actor)
        await self._require_action_permission(conv, actor)
        if conv.get("entity_kind") not in ("prospect", "agent", "buyer") or not conv.get("entity_id"):
            raise MessageResponseInvalid(
                "Associate this unknown sender with a contact before logging a meaningful exchange."
            )
        obligation = await self._latest_obligation(conversation_id, conv["organization_id"])
        from sms.meaningful import record_sms_cycle_meaningful

        result = await record_sms_cycle_meaningful(
            self.db,
            conversation_id=conversation_id,
            obligation=obligation,
            actor_operator_id=actor.get("operator_id"),
            explicit=True,
            notes=notes,
        )
        if result is None:
            raise MessageResponseInvalid(
                "No substantive incoming text exists in this response cycle to log as meaningful."
            )
        return {**result, "conversation_id": conversation_id}

    # ── notes ────────────────────────────────────────────────────────────
    async def add_note(self, conversation_id: str, actor: dict, body: str) -> dict[str, Any]:
        if not (body or "").strip():
            raise MessageResponseInvalid("Note content is required.")
        conv = await self._conversation_for_actor(conversation_id, actor)
        kind = conv.get("entity_kind")
        contact_type = "lead" if kind == "prospect" else kind if kind in ("agent", "buyer") else None
        try:
            return await CommunicationNoteService(self.db).create_note(
                organization_id=conv["organization_id"],
                author_operator_id=actor.get("operator_id"),
                body=body,
                conversation_id=conversation_id,
                contact_type=contact_type,
                contact_id=conv.get("entity_id") if contact_type else None,
            )
        except Exception as exc:
            raise MessageResponseInvalid("Could not record the internal note.") from exc


# ═══════════════════════════════════════════════════════════════════════════
# Overdue worker (business-hours response SLA + 15-minute commitment grace)
# ═══════════════════════════════════════════════════════════════════════════

def response_overdue_worker_enabled() -> bool:
    if not response_workflow_enabled():
        return False
    return str(os.getenv("SMS_RESPONSE_OVERDUE_WORKER_ENABLED", "true")).strip().lower() in ("1", "true", "yes", "on")


def response_overdue_worker_interval_seconds() -> int:
    try:
        value = int(os.getenv("SMS_RESPONSE_OVERDUE_WORKER_INTERVAL_SECONDS", "60"))
    except ValueError:
        value = 60
    return min(max(value, 5), 3600)


class SmsResponseOverdueWorker:
    """Idempotent processor for overdue SMS response obligations/commitments."""

    def __init__(self, db):
        self.db = db
        self.response_service = SmsResponseService(db)

    async def _restricted(self, conv: dict) -> bool:
        if conv.get("status") == "closed" or conv.get("opted_out_at"):
            return True
        org = conv.get("organization_id")
        pk = __import__("core.phone", fromlist=["phone_key"]).phone_key(conv.get("contact_phone") or "")
        row = await self.db.fetchrow(
            """
            SELECT
                COALESCE(l.do_not_contact, a.do_not_contact, b.do_not_contact, 0) AS dnc,
                EXISTS (
                    SELECT 1 FROM communication_suppressions s
                    WHERE s.address_key = $2
                      AND s.channel IN ('all', 'sms', 'call')
                      AND s.revoked_at IS NULL
                      AND (s.organization_id IS NULL OR s.organization_id = $1)
                ) AS suppressed,
                EXISTS (
                    SELECT 1 FROM communication_phone_classifications pc
                    WHERE pc.organization_id = $1 AND pc.phone_key = $2
                      AND pc.cleared_at IS NULL
                      AND pc.classification IN ('spam','wrong_number','vendor','unrelated')
                ) AS classified_restricted
            FROM sms_conversations c
            LEFT JOIN leads l ON c.entity_kind='prospect' AND l.id=c.entity_id AND l.organization_id=c.organization_id AND l.deleted_at IS NULL
            LEFT JOIN agents a ON c.entity_kind='agent' AND a.id=c.entity_id AND a.organization_id=c.organization_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON c.entity_kind='buyer' AND b.id=c.entity_id AND b.organization_id=c.organization_id AND b.deleted_at IS NULL
            WHERE c.id = $3
            """,
            org, pk, conv["id"],
        )
        return bool(row and (
            int(row.get("dnc") or 0)
            or row.get("suppressed")
            or row.get("classified_restricted")
        ))

    async def _recipients(self, conv: dict) -> tuple[Optional[list[str]], Optional[list[str]]]:
        owner = conv.get("effective_owner_operator_id")
        if owner:
            return [owner], None
        return None, ["admin", "manager"]

    async def process_overdue(self) -> dict[str, int]:
        result = {"responses_notified": 0, "commitments_overdue": 0}
        if not response_workflow_enabled():
            return result
        from notifications.service import NotificationService
        from communications.obligations import CommunicationObligationService

        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        cutoff_commitment = (now_dt - timedelta(minutes=15)).isoformat()
        settings_cache: dict[str, dict] = {}

        async def settings_for(org: str) -> dict:
            if org not in settings_cache:
                settings_cache[org] = await self.response_service.get_settings(org)
            return settings_cache[org]

        ob_rows = await self.db.fetch(
            """
            SELECT o.id AS obligation_id, o.organization_id, o.conversation_id,
                   o.cycle_started_at, o.first_required_attention_at
            FROM communication_obligations o
            JOIN sms_conversations c ON c.id = o.conversation_id
            WHERE o.kind = 'message_response'
              AND o.state = 'needs_response'
              AND o.overdue_notified_at IS NULL
              AND c.deleted_at IS NULL
            ORDER BY COALESCE(o.cycle_started_at, o.first_required_attention_at) ASC
            LIMIT 2000
            """
        )
        notifier = NotificationService(self.db)
        obligations = CommunicationObligationService(self.db)
        for raw in ob_rows or []:
            ob = dict(raw)
            settings = await settings_for(ob["organization_id"])
            if not settings.get("overdue_monitoring_enabled"):
                continue
            cycle = ob.get("cycle_started_at") or ob.get("first_required_attention_at")
            deadline = response_deadline_for(cycle, settings)
            if not deadline or now <= deadline:
                continue
            conv = await get_conversation_record(self.db, ob["conversation_id"])
            if not conv or await self._restricted(conv):
                continue
            recipients, roles = await self._recipients(conv)
            try:
                await notifier.emit(
                    event_type="sms.overdue",
                    organization_id=ob["organization_id"],
                    title="Text response overdue",
                    body="A conversation needing a response passed its configured deadline.",
                    entity_type="sms",
                    entity_id=ob["obligation_id"],
                    link=f"/messages?conversation={ob['conversation_id']}",
                    recipient_operator_ids=recipients,
                    recipient_roles=roles,
                    dedupe_suffix=f"overdue:{ob['obligation_id']}:{cycle}",
                    raise_on_error=True,
                )
                marked = await obligations.mark_overdue_notified(
                    ob["obligation_id"],
                    organization_id=ob["organization_id"],
                    notified_at=now,
                )
                if marked:
                    result["responses_notified"] += 1
            except Exception:
                continue

        cm_rows = await self.db.fetch(
            """
            SELECT cm.*, c.contact_phone, c.status AS conversation_status,
                   c.opted_out_at
            FROM sms_conversation_commitments cm
            JOIN sms_conversations c ON c.id = cm.conversation_id
            WHERE cm.status = 'pending'
              AND cm.scheduled_for < $1
              AND c.deleted_at IS NULL
            ORDER BY cm.scheduled_for ASC
            LIMIT 2000
            """,
            cutoff_commitment,
        )
        for raw in cm_rows or []:
            cm = dict(raw)
            settings = await settings_for(cm["organization_id"])
            if not settings.get("overdue_monitoring_enabled"):
                continue
            conv = await get_conversation_record(self.db, cm["conversation_id"])
            if not conv or await self._restricted(conv):
                continue
            # Callback-linked commitments are alerted by the Phase 2C callback
            # overdue worker; mark overdue here without duplicate bell noise.
            notified = True
            if not cm.get("callback_obligation_id"):
                assigned = cm.get("assigned_operator_id") or conv.get("effective_owner_operator_id")
                recipients = [assigned] if assigned else None
                roles = None if assigned else ["admin", "manager"]
                try:
                    await notifier.emit(
                        event_type="sms.commitment_overdue",
                        organization_id=cm["organization_id"],
                        title="Scheduled text follow-up overdue",
                        body=f"A {cm['commitment_type'].replace('_', ' ')} scheduled from Messages is overdue.",
                        entity_type="sms",
                        entity_id=cm["id"],
                        link=f"/messages?conversation={cm['conversation_id']}",
                        recipient_operator_ids=recipients,
                        recipient_roles=roles,
                        dedupe_suffix=f"commitment_overdue:{cm['id']}",
                        raise_on_error=True,
                    )
                except Exception:
                    notified = False
            if not notified:
                continue
            await self.db.execute(
                """
                UPDATE sms_conversation_commitments
                SET status = 'overdue', overdue_notified_at = $2, updated_at = $2
                WHERE id = $1 AND status = 'pending'
                """,
                cm["id"], now,
            )
            result["commitments_overdue"] += 1
        return result
