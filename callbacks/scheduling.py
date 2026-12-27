"""
backend/callbacks/scheduling.py

Cohesive Phase 2C scheduling / rescheduling / cancel-schedule behavior and
timezone conversion helpers (REQUIREMENTS.md Phase 2C §13-§14). Extracted from
the main callback orchestration service to keep module responsibilities
focused while preserving CallbackService's public interface and transactions.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    _now_iso,
)
from core.db import transaction
from callbacks.contact_evidence import validate_successful_contact_call


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _parse_aware_utc(raw: str, field_name: str = "scheduled_for") -> datetime:
    """Parse a required timezone-aware ISO instant into UTC (never assume local)."""
    text = str(raw or "").strip()
    if not text:
        raise ObligationInvalid(f"{field_name} is required")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ObligationInvalid(f"{field_name} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ObligationInvalid(f"{field_name} must include an explicit timezone offset or UTC 'Z'")
    return parsed.astimezone(timezone.utc)


def _to_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(str(name).strip())
    except (ZoneInfoNotFoundError, ValueError, KeyError) as exc:
        raise ObligationInvalid("A valid IANA timezone is required for scheduling") from exc


def local_wall_clock_from_utc(utc_dt: datetime, timezone_name: str) -> str:
    """Convert a UTC instant to the wall-clock local string used by Calendar events."""
    local = utc_dt.astimezone(_zone(timezone_name))
    return local.replace(tzinfo=None).isoformat(timespec="seconds")


def utc_from_local_wall_clock(local_iso: str, timezone_name: str) -> datetime:
    """Convert a Calendar local wall-clock string to UTC using an explicit IANA zone."""
    zone = _zone(timezone_name)
    text = str(local_iso or "").strip()
    if not text:
        raise ObligationInvalid("event_time is required")
    try:
        naive = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ObligationInvalid("event_time is not a valid ISO-8601 timestamp") from exc
    if naive.tzinfo is not None:
        # Already aware: trust the explicit offset, then normalize to UTC.
        return naive.astimezone(timezone.utc)
    return naive.replace(tzinfo=zone).astimezone(timezone.utc)



class SchedulingMixin:
    # ── Scheduling / rescheduling / cancel schedule ─────────────────────

    async def schedule_callback(
        self,
        obligation_id: str,
        current_user: dict,
        *,
        scheduled_for: str,
        timezone_name: str,
        event_id: Optional[str] = None,
        notes: Optional[str] = None,
        assigned_operator_id: Optional[str] = None,
        successful_contact: bool = False,
        successful_contact_call_sid: Optional[str] = None,
        reschedule: bool = False,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        deadline_utc = _parse_aware_utc(scheduled_for, "scheduled_for")
        zone = _zone(timezone_name)
        deadline_iso = deadline_utc.isoformat()
        local_time = local_wall_clock_from_utc(deadline_utc, str(zone))

        async with transaction(self.db) as conn:
            base_ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
            await self._identity_lock(
                conn, ctx["organization_id"], base_ob["phone_key"], base_ob.get("context_key") or ""
            )
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                raise ObligationConflict("This callback is restricted and cannot be scheduled for outbound communication")
            self._require_act(ctx, ob)
            if successful_contact and successful_contact_call_sid:
                evidence_call = await conn.fetchrow(
                    """
                    SELECT * FROM call_logs
                    WHERE (call_sid = $1 OR id = $1)
                      AND ($2::TEXT IS NULL OR organization_id = $2)
                    """,
                    successful_contact_call_sid, ob.get("organization_id"),
                )
                validate_successful_contact_call(
                    dict(evidence_call) if evidence_call else None, ob
                )
            state = ob.get("state")
            if reschedule:
                if state != "scheduled":
                    raise ObligationConflict("Only a scheduled callback can be rescheduled")
                deleted = False
            else:
                if state == "scheduled":
                    # Treat a second schedule call as an idempotent reschedule.
                    reschedule = True
                elif state != "needs_callback":
                    raise ObligationConflict("Only outstanding callbacks can be scheduled")
            if ob.get("scheduled_event_id"):
                linked = await conn.fetchrow(
                    "SELECT * FROM events WHERE id = $1 AND deleted_at IS NULL",
                    ob["scheduled_event_id"],
                )
                linked = dict(linked) if linked else None
            else:
                linked = None

            # Resolve, validate, and possibly update assignment atomically.
            previous_assignee = ob.get("assigned_operator_id")
            target_assignee = previous_assignee
            if assigned_operator_id and assigned_operator_id.strip():
                requested = assigned_operator_id.strip()
                if requested != previous_assignee:
                    if not self._can_manage_assignment(ctx, ob):
                        raise ObligationForbidden("You are not authorized to change the callback's assignee")
                    if previous_assignee is None and not ctx["is_admin"] and not ctx.get("is_manager"):
                        if requested != actor_id:
                            raise ObligationForbidden(
                                "Employees must claim an unassigned callback themselves"
                            )
                    await self._validate_assignee(conn, requested, ob["organization_id"], ob)
                    target_assignee = requested
            elif previous_assignee is None:
                # Scheduling unassigned work requires an owner: default to the
                # acting employee if eligible.
                actor_row = await self._operator_row(conn, actor_id)
                if not actor_row or not self._operator_has_domain(actor_row, ob.get("contact_type")):
                    raise ObligationForbidden(
                        "An eligible responsible employee is required to schedule this callback"
                    )
                target_assignee = actor_id

            now = _now_iso()
            if target_assignee != previous_assignee:
                source = (
                    "queue" if previous_assignee is None
                    else ("delegated" if previous_assignee == actor_id else "manual")
                )
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET assigned_operator_id = $2, assignment_source = $3,
                        assigned_at = $4, assigned_by_operator_id = $5
                    WHERE id = $1
                    """,
                    ob["id"], target_assignee, source, now, actor_id,
                )
                await self._event(
                    conn, ob,
                    "assigned" if previous_assignee is None else "reassigned",
                    actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    previous_assignee_operator_id=previous_assignee,
                    new_assignee_operator_id=target_assignee,
                    reason=source,
                    metadata={"via": "schedule"},
                )
                ob["assigned_operator_id"] = target_assignee

            # Require a real contact before a Calendar-linked commitment.
            if not (ob.get("contact_type") and ob.get("contact_id")):
                raise ObligationInvalid(
                    "Associate the caller with an existing contact or create a contact before scheduling"
                )

            previous_event_id = ob.get("scheduled_event_id")
            previous_scheduled_for = ob.get("scheduled_for")
            if reschedule and linked is not None:
                if linked.get("status") != "Pending" or linked.get("deleted_at"):
                    raise ObligationConflict("The linked follow-up is no longer pending; schedule a new callback")
                if linked.get("recurrence_id"):
                    raise ObligationInvalid("Recurring follow-ups cannot be linked to callback obligations")
                if not self._event_matches_contact(linked, ob):
                    raise ObligationInvalid("The linked follow-up belongs to a different contact")
                if event_id and event_id != previous_event_id:
                    raise ObligationInvalid("Rescheduling must update the existing linked follow-up")
                target_event_id = previous_event_id
                await conn.execute(
                    """
                    UPDATE events
                    SET event_time = $2,
                        outcome_notes = COALESCE($3, outcome_notes),
                        updated_at = $4
                    WHERE id = $1
                    """,
                    target_event_id, local_time, notes, now,
                )
                if target_assignee != linked.get("assigned_operator_id"):
                    await self._sync_event_assignee(
                        conn, ob=ob, event_id=target_event_id,
                        previous=linked.get("assigned_operator_id"),
                        new=target_assignee, actor_id=actor_id,
                        actor_username=ctx.get("username"), now=now,
                    )
            elif event_id:
                target_event_id = event_id
                ev = await conn.fetchrow(
                    """
                    SELECT * FROM events
                    WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                    FOR UPDATE
                    """,
                    event_id, ob["organization_id"],
                )
                if ev is None:
                    raise ObligationInvalid("Selected follow-up event was not found")
                ev = dict(ev)
                if ev.get("status") != "Pending":
                    raise ObligationInvalid("Only pending follow-up events can be linked to callbacks")
                if ev.get("recurrence_id"):
                    raise ObligationInvalid("Recurring follow-ups cannot be linked to callback obligations")
                if not self._event_matches_contact(ev, ob):
                    raise ObligationInvalid("The selected follow-up belongs to a different contact")
                conflict = await conn.fetchrow(
                    """
                    SELECT id FROM communication_obligations
                    WHERE scheduled_event_id = $1 AND state = 'scheduled' AND id <> $2
                    LIMIT 1
                    """,
                    event_id, ob["id"],
                )
                if conflict:
                    raise ObligationConflict("That follow-up is already linked to another scheduled callback")
                await conn.execute(
                    """
                    UPDATE events
                    SET event_time = $2,
                        outcome_notes = COALESCE($3, outcome_notes),
                        updated_at = $4
                    WHERE id = $1
                    """,
                    target_event_id, local_time, notes, now,
                )
                if target_assignee != ev.get("assigned_operator_id"):
                    await self._sync_event_assignee(
                        conn, ob=ob, event_id=target_event_id,
                        previous=ev.get("assigned_operator_id"),
                        new=target_assignee, actor_id=actor_id,
                        actor_username=ctx.get("username"), now=now,
                    )
            else:
                default_notes = notes if notes is not None else (
                    f"Callback follow-up for {ob.get('phone_key') or 'caller'}"
                )
                target_event_id = await self._create_followup_event(
                    conn, ob=ob, actor_id=actor_id,
                    actor_username=ctx.get("username"),
                    event_time_local=local_time,
                    notes=default_notes,
                    assigned_operator_id=target_assignee,
                    now=now,
                )

            await self._link_source(
                conn, ob,
                source_type="event",
                source_id=target_event_id,
                source_role="scheduled_event",
                occurred_at=local_time,
                actor_id=actor_id,
            )
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = 'scheduled',
                    scheduled_event_id = $2,
                    scheduled_for = $3,
                    scheduled_by_operator_id = $4,
                    overdue_notified_at = NULL,
                    last_attempt_scheduled_for = NULL,
                    last_activity_at = COALESCE(last_activity_at, $5),
                    updated_at = $5
                WHERE id = $1 AND state IN ('needs_callback', 'scheduled')
                RETURNING *
                """,
                ob["id"], target_event_id, deadline_iso, actor_id, now,
            )
            if updated is None:
                raise ObligationConflict("Callback state changed concurrently; refresh and try again")
            if successful_contact:
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_successful_contact_at = COALESCE(first_successful_contact_at, $2),
                        first_successful_contact_by_operator_id = CASE
                            WHEN first_successful_contact_at IS NULL THEN $3
                            ELSE first_successful_contact_by_operator_id END
                    WHERE id = $1
                    """,
                    ob["id"], now, actor_id,
                )
            event_type = "rescheduled" if reschedule else "scheduled"
            await self._event(
                conn, ob, event_type, actor_id,
                from_state=state, to_state="scheduled",
                source_type="event", source_id=target_event_id,
                reason="rescheduled" if reschedule else "scheduled",
                metadata={
                    "scheduled_for": deadline_iso,
                    "scheduled_for_previous": previous_scheduled_for,
                    "event_id": target_event_id,
                    "event_id_previous": previous_event_id,
                    "timezone": str(zone),
                    "local_event_time": local_time,
                },
            )
            # Return a fully hydrated detail view (outside the transaction).
            result_id = ob["id"]
            assignment_changed = target_assignee != previous_assignee

        if assignment_changed:
            try:
                await self.notify_assignment(
                    self.db, updated, previous=previous_assignee,
                    new=target_assignee, actor_id=actor_id,
                )
            except Exception:
                logger.exception("Callback schedule assignment notification failed")
        return await self._detail_response(result_id, current_user)

    async def cancel_schedule(self, obligation_id: str, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") != "scheduled":
                raise ObligationConflict("This callback is not scheduled")
            self._require_act(ctx, ob)
            now = _now_iso()
            await self._finish_linked_event(conn, ob, actor_id=actor_id, now=now, outcome="canceled")
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state = 'needs_callback',
                    scheduled_event_id = NULL,
                    scheduled_for = NULL,
                    scheduled_by_operator_id = NULL,
                    overdue_notified_at = NULL,
                    last_attempt_scheduled_for = NULL,
                    updated_at = $2
                WHERE id = $1
                """,
                ob["id"], now,
            )
            await self._event(
                conn, ob, "schedule_cleared", actor_id,
                from_state="scheduled", to_state="needs_callback",
                source_type="event", source_id=ob.get("scheduled_event_id"),
                reason="schedule_canceled",
                metadata={"scheduled_for": ob.get("scheduled_for")},
            )
        return await self._detail_response(obligation_id, current_user)

