"""
backend/events/service.py

Event service for database operations.
Handles CRUD for polymorphic events (lead follow-ups, agent meetings, buyer
follow-ups) plus recurring follow-up series: weekly instances materialized as
real rows, lazily extended on read (rolling window), cancelable per-instance or
stopped (trashed) as a whole series.

Buyer follow-up semantics (Task 0.6):
- Buyer events key on `buyer_id` (never on list membership), so moving a buyer
  between campaign lists never detaches its scheduled callbacks/reminders.
- Service-layer validation enforces exactly one owner and verifies that a
  buyer exists, is not soft-deleted, and is visible to the caller's org before
  a buyer event can be created.
- Soft-deleted buyers keep their event rows untouched: reads hide those events
  while the buyer is deleted (`buyer_id IS NULL OR buyer.deleted_at IS NULL`),
  and restoring the buyer makes the existing events visible again. New events
  for a deleted buyer are rejected.
- `include_lead_events` / `include_agent_events` / `include_buyer_events`
  let routers hide events in domains the caller lacks scope for (organization
  boundaries + employee permissions). All default True for internal callers.

Maps the API field `notes` to the DB column `outcome_notes`
to match the SYSTEM_DESIGN.md schema.

Lifecycle rules (DIAGRAMS.md 6c):
- Past events are NEVER auto-soft-deleted; `deleted_at` is set only by
  manual user deletion (trash), keeping historical timelines intact.
- Finished/called-off events are marked via the `status` column
  ('Completed'/'Canceled'), never via soft-delete.

Recurrence model (migration 025): every instance is a real events row whose
denormalized recurrence_* columns link it to its series. Creating a series
materializes all pattern dates from the start date through the rolling
horizon; `expand_recurrences()` (called on reads) extends the window forward
as time passes. Per-instance status transitions keep working on single rows,
and stopping the series soft-deletes every remaining instance so it vanishes
from the calendar everywhere (its rows are excluded from lazy expansion).

Reschedule exceptions (migration 034): a single occurrence may be moved to a
new time/date; it keeps `recurrence_occurrence_date` = its original pattern
date so expansion dedupes by that marker instead of `event_time` and never
re-creates the vacated slot as a duplicate.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import date, datetime, timedelta, timezone

import asyncpg

from buyers.service import BuyerService
from core.db import transaction
from events.schemas import CreateEventRequest, UpdateEventRequest

logger = logging.getLogger(__name__)


class EventValidationError(ValueError):
    """Domain validation failure mapped to RFC 7807 422 by the events router."""


class EventOwnerUnavailableError(LookupError):
    """Buyer owner missing, soft-deleted, or outside the caller's org (404)."""


class EventAssigneeUnavailableError(LookupError):
    """Assigned operator missing, inactive, or outside the caller's org (404)."""

# Rolling horizon: a new series materializes instances through today+90 days,
# and every read lazily extends any series whose furthest instance has fallen
# behind the same cutoff. Bounded materialization keeps the calendar, agenda,
# analytics, and briefing queries fast while follow-ups keep recurring until
# the series is canceled (or its optional end date passes).
RECURRENCE_HORIZON_DAYS = 90

# Shared event column list so recurrence fields appear on every SELECT/RETURNING
# without drifting between call sites. `notes` maps outcome_notes.
# recurrence_occurrence_date is the canonical pattern date a row represents
# (migration 034); it survives a per-instance reschedule so expansion can tell
# a moved occurrence apart from a slot that was never materialized.
_EVENT_COLS = """
    id, lead_id, agent_id, buyer_id, event_time, outcome_notes AS notes,
    status, created_at, updated_at, operator_id, assigned_operator_id,
    assigned_by_operator_id, assigned_at,
    completed_by_operator_id, completed_at,
    recurrence_id, recurrence_start, recurrence_weekdays,
    recurrence_times, recurrence_until, recurrence_canceled_at,
    recurrence_occurrence_date,
    event_purpose, source_call_log_id, booked_by_operator_id, booked_at,
    rescheduled_at, reschedule_count, no_show_at,
    conducted_by_operator_id, no_show_by_operator_id,
    completion_evidence_type, completion_evidence_id
"""


def compute_recurrence_instances(
    start_date: str,
    weekdays: list[int],
    times: dict[str, str],
    until: str | None,
    cutoff: str,
) -> list[str]:
    """Return ISO-8601 event_time strings for every pattern date in the
    inclusive window [start_date, min(until, cutoff)] (YYYY-MM-DD inputs).

    Pure function, no DB access: each matching weekday gets its own "HH:MM"
    time from the per-day map. The start date's own time is irrelevant — the
    per-weekday times fully define the schedule.
    """
    out: list[str] = []
    cursor = date.fromisoformat(start_date)
    end = date.fromisoformat(cutoff)
    if until:
        until_date = date.fromisoformat(until)
        end = until_date if until_date < end else end

    while cursor <= end:
        t = times.get(str(cursor.isoweekday()))
        if t:
            out.append(f"{cursor.isoformat()}T{t}:00")
        cursor += timedelta(days=1)
    return out


def _event_domain_clause(
    include_lead_events: bool = True,
    include_agent_events: bool = True,
    include_buyer_events: bool = True,
) -> str:
    """SQL AND-clauses hiding event rows in domains the caller cannot access.

    Event rows are polymorphic (lead_id / agent_id / buyer_id). A caller
    without prospect/agent/buyer scope must not see (or mutate) that domain's
    events (Task 0.8 §11 — no unrestricted seller data for disposition-only
    staff).
    """
    clauses: list[str] = []
    if not include_lead_events:
        clauses.append(" AND lead_id IS NULL")
    if not include_agent_events:
        clauses.append(" AND agent_id IS NULL")
    if not include_buyer_events:
        clauses.append(" AND buyer_id IS NULL")
    return "".join(clauses)


class EventService:
    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def _validate_owner(
        self, data: CreateEventRequest, organization_id: str | None
    ) -> None:
        """Defense-in-depth polymorphic validation + buyer authorization.

        Pydantic already validates API requests, but service-level enforcement
        protects direct callers and recurring-series creation. A buyer event
        may only reference an active buyer visible to the caller's org (shared
        pool buyers with NULL org are visible to every org); missing,
        soft-deleted, or cross-org buyers are rejected as unavailable.
        """
        owner_count = sum(
            owner is not None
            for owner in (data.lead_id, data.agent_id, data.buyer_id)
        )
        if owner_count != 1:
            raise EventValidationError(
                "Polymorphic event must have exactly one owner: "
                "either lead_id, agent_id, or buyer_id."
            )
        if data.lead_id is not None:
            lead = await self.db.fetchrow(
                """
                SELECT id FROM leads
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                data.lead_id,
                organization_id,
            )
            if lead is None:
                raise EventOwnerUnavailableError(
                    "Lead not found or unavailable."
                )
        if data.agent_id is not None:
            agent = await self.db.fetchrow(
                """
                SELECT id FROM agents
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                data.agent_id,
                organization_id,
            )
            if agent is None:
                raise EventOwnerUnavailableError(
                    "Agent not found or unavailable."
                )
        if data.buyer_id is not None:
            buyer = await BuyerService(self.db).get_active_buyer_reference(
                data.buyer_id, organization_id
            )
            if buyer is None:
                raise EventOwnerUnavailableError(
                    "Buyer not found or unavailable."
                )

    async def _validate_assignee(
        self, assigned_operator_id: str | None, organization_id: str | None
    ) -> None:
        """Reject missing/inactive/cross-org assignees (404 at the router)."""
        if not assigned_operator_id:
            return
        row = await self.db.fetchrow(
            """
            SELECT id FROM operators
            WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            assigned_operator_id,
            organization_id,
        )
        if row is None:
            raise EventAssigneeUnavailableError(
                "Assigned operator not found or unavailable."
            )

    async def _attach_assignee_names(self, rows: list[dict]) -> list[dict]:
        """Hydrate display names for assignee, assigner, completer, and creator.

        Attribution names are display-only; underlying rows always store stable
        operator ids (or the creator username in legacy operator_id). Legacy
        rows missing an id stay None — never fabricated.
        """
        for row in rows:
            row.setdefault("assigned_operator_name", None)
            row.setdefault("assigned_by_operator_name", None)
            row.setdefault("completed_by_operator_name", None)
            row.setdefault("created_by_operator_name", None)
            row.setdefault("booked_by_operator_name", None)
        ids = set()
        for row in rows:
            for key in (
                "assigned_operator_id",
                "assigned_by_operator_id",
                "completed_by_operator_id",
                "booked_by_operator_id",
            ):
                if row.get(key):
                    ids.add(row[key])
        usernames = {
            row.get("operator_id")
            for row in rows
            if row.get("operator_id")
        }
        # Legacy unassigned rows do not trigger an operators lookup; they keep
        # all attribution names None (never fabricated).
        if not ids:
            return rows
        op_rows = await self.db.fetch(
            """
            SELECT id, username, first_name, last_name
            FROM operators
            WHERE id = ANY($1::TEXT[]) OR username = ANY($2::TEXT[])
            """,
            list(ids),
            list(usernames),
        )
        names_by_id: dict[str, str] = {}
        names_by_username: dict[str, str] = {}
        for op in op_rows:
            full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
            display = full or op.get("username") or "Unknown"
            if op.get("id"):
                names_by_id[op["id"]] = display
            if op.get("username"):
                names_by_username[op["username"]] = display
        for row in rows:
            aid = row.get("assigned_operator_id")
            row["assigned_operator_name"] = names_by_id.get(aid) if aid else None
            by_id = row.get("assigned_by_operator_id")
            row["assigned_by_operator_name"] = names_by_id.get(by_id) if by_id else None
            cid = row.get("completed_by_operator_id")
            row["completed_by_operator_name"] = names_by_id.get(cid) if cid else None
            bid = row.get("booked_by_operator_id")
            row["booked_by_operator_name"] = names_by_id.get(bid) if bid else None
            uname = row.get("operator_id")
            row["created_by_operator_name"] = (
                names_by_username.get(uname) if uname else None
            )
        return rows

    async def _attach_assignee_name(self, row: dict | None) -> dict | None:
        if row is None:
            return None
        await self._attach_assignee_names([row])
        return row

    async def create_event(
        self,
        data: CreateEventRequest,
        operator_id: str | None = None,
        organization_id: str | None = None,
        assigned_operator_id: str | None = None,
        actor_operator_id: str | None = None,
    ) -> dict | None:
        await self._validate_owner(data, organization_id)
        # Assignee: explicit request/param wins, otherwise the creating
        # operator (the router passes current_user.operator_id).
        assignee_id = assigned_operator_id or data.assigned_operator_id
        await self._validate_assignee(assignee_id, organization_id)
        if data.recurrence_weekdays is not None or data.recurrence_times is not None:
            # Recurring series: materialize every instance now (the request
            # validator guarantees all-or-none recurrence fields).
            result = await self._create_recurring_series(
                data, operator_id, organization_id, assignee_id,
                actor_operator_id=actor_operator_id,
            )
            # Phase 1: creating/scheduling a follow-up NEVER establishes or
            # transfers relationship ownership or changes relationship status.
            return result

        event_id = str(uuid.uuid4())
        now_utc = datetime.now(timezone.utc).isoformat()

        purpose = getattr(data, "event_purpose", None) or "follow_up"
        source_call_log_id = getattr(data, "source_call_log_id", None)
        await self.db.execute(
            """
            INSERT INTO events (id, lead_id, agent_id, buyer_id, event_time,
                                outcome_notes, status, operator_id, created_at,
                                updated_at, organization_id, assigned_operator_id,
                                assigned_by_operator_id, assigned_at,
                                event_purpose, source_call_log_id,
                                booked_by_operator_id, booked_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                    $15, $16, $17, $18)
            """,
            event_id, data.lead_id, data.agent_id, data.buyer_id, data.event_time,
            data.notes, 'Pending', operator_id, now_utc, now_utc, organization_id,
            assignee_id, actor_operator_id, now_utc,
            purpose, source_call_log_id, actor_operator_id, now_utc,
        )

        await self._record_followup_assignment(
            event_id,
            organization_id=organization_id,
            previous_assigned_operator_id=None,
            new_assigned_operator_id=assignee_id,
            assigned_by_operator_id=actor_operator_id,
            created_at=now_utc,
        )
        row = await self.db.fetchrow(
            f"""
            SELECT {_EVENT_COLS}
            FROM events WHERE id = $1
            """,
            event_id
        )
        return await self._attach_assignee_name(dict(row) if row else None)

    async def _record_followup_assignment(
        self,
        event_id: str,
        *,
        organization_id: str | None,
        previous_assigned_operator_id: str | None,
        new_assigned_operator_id: str | None,
        assigned_by_operator_id: str | None,
        operation_id: str | None = None,
        created_at: str | None = None,
    ) -> None:
        """Audit follow-up assignment/reassignment without touching ownership.

        Reuses the existing event_assignment_history table (migration 089);
        `events.operator_id` keeps the original creator, `assigned_by_operator_id`
        the latest assigner, and `completed_by_operator_id` completion.
        """
        try:
            await self.db.execute(
                """
                INSERT INTO event_assignment_history (
                    id, event_id, previous_assignee_operator_id,
                    new_assignee_operator_id, assigned_by_operator_id, assigned_at
                ) VALUES ($1, $2, $3, $4, $5, $6)
                """,
                str(uuid.uuid4()),
                event_id,
                previous_assigned_operator_id,
                new_assigned_operator_id,
                assigned_by_operator_id,
                created_at or datetime.now(timezone.utc).isoformat(),
            )
        except Exception:
            logger.debug("follow-up assignment history insert failed", exc_info=True)

    async def _create_recurring_series(
        self,
        data: CreateEventRequest,
        operator_id: str | None,
        organization_id: str | None,
        assigned_operator_id: str | None = None,
        actor_operator_id: str | None = None,
    ) -> dict:
        """Create a recurring follow-up series and its initial instances."""
        start_date = data.event_time[:10]
        cutoff = (date.today() + timedelta(days=RECURRENCE_HORIZON_DAYS)).isoformat()
        instances = compute_recurrence_instances(
            start_date,
            data.recurrence_weekdays,
            data.recurrence_times,
            data.recurrence_until,
            cutoff,
        )

        if not instances:
            raise EventValidationError(
                "Recurring follow-up pattern produced no occurrences in its window. "
                "Pick a start date before the end date."
            )

        recurrence_id = str(uuid.uuid4())
        now_utc = datetime.now(timezone.utc).isoformat()
        weekdays_json = json.dumps(data.recurrence_weekdays)
        times_json = json.dumps(data.recurrence_times)
        purpose = getattr(data, "event_purpose", None) or "follow_up"
        source_call_log_id = getattr(data, "source_call_log_id", None)

        rows = []
        for event_time in instances:
            rows.append({
                "id": str(uuid.uuid4()),
                "lead_id": data.lead_id,
                "agent_id": data.agent_id,
                "buyer_id": data.buyer_id,
                "event_time": event_time,
                "notes": data.notes,
                "operator_id": operator_id,
                "organization_id": organization_id,
                "created_at": now_utc,
                "updated_at": now_utc,
                "recurrence_id": recurrence_id,
                "recurrence_start": start_date,
                "recurrence_weekdays": weekdays_json,
                "recurrence_times": times_json,
                "recurrence_until": data.recurrence_until,
                "recurrence_canceled_at": None,
                # Canonical pattern date this instance was generated for. Kept
                # when the occurrence is later rescheduled so expansion does
                # not re-materialize the vacated slot.
                "recurrence_occurrence_date": event_time[:10],
                "assigned_operator_id": assigned_operator_id,
                "assigned_by_operator_id": actor_operator_id,
                "assigned_at": now_utc,
                "event_purpose": purpose,
                "source_call_log_id": source_call_log_id,
                "booked_by_operator_id": actor_operator_id,
                "booked_at": now_utc,
            })

        await self._insert_events(rows)

        return {
            "recurrence_id": recurrence_id,
            "event_count": len(rows),
            "next_occurrence": instances[0],
        }

    async def _insert_events(self, rows: list[dict]) -> None:
        """Insert many event rows atomically (transaction when the db is a pool)."""
        sql = """
            INSERT INTO events (id, lead_id, agent_id, buyer_id, event_time,
                                outcome_notes, status, operator_id, created_at,
                                updated_at, organization_id, recurrence_id,
                                recurrence_start, recurrence_weekdays,
                                recurrence_times, recurrence_until,
                                recurrence_canceled_at,
                                recurrence_occurrence_date,
                                assigned_operator_id,
                                assigned_by_operator_id, assigned_at,
                                event_purpose, source_call_log_id,
                                booked_by_operator_id, booked_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
                    $22, $23, $24, $25)
            ON CONFLICT (recurrence_id, recurrence_occurrence_date)
                WHERE recurrence_id IS NOT NULL AND recurrence_occurrence_date IS NOT NULL
            DO NOTHING
        """

        async def run(conn) -> None:
            # O-20: pipeline the whole series in one executemany (asyncpg
            # batches these) instead of a round-trip per occurrence.
            await conn.executemany(
                sql,
                [
                    (
                        r["id"], r["lead_id"], r["agent_id"], r["buyer_id"],
                        r["event_time"], r["notes"], "Pending", r["operator_id"],
                        r["created_at"], r["updated_at"], r["organization_id"],
                        r["recurrence_id"], r["recurrence_start"],
                        r["recurrence_weekdays"], r["recurrence_times"],
                        r["recurrence_until"], r["recurrence_canceled_at"],
                        r["recurrence_occurrence_date"],
                        r.get("assigned_operator_id"),
                        r.get("assigned_by_operator_id"),
                        r.get("assigned_at"),
                        r.get("event_purpose") or "follow_up",
                        r.get("source_call_log_id"),
                        r.get("booked_by_operator_id"),
                        r.get("booked_at"),
                    )
                    for r in rows
                ],
            )

        if hasattr(self.db, "acquire"):
            # Pool: one transaction so a partial series can never be left behind.
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await run(conn)
        else:
            # Plain connection (tests): still insert as issued.
            await run(self.db)

    async def get_events(
        self,
        agent_id: str | None = None,
        lead_id: str | None = None,
        buyer_id: str | None = None,
        date: str | None = None,
        organization_id: str | None = None,
        include_buyer_events: bool = True,
        include_lead_events: bool = True,
        include_agent_events: bool = True,
    ) -> list[dict]:
        """Fetch events optionally filtered by agent_id, lead_id, buyer_id, or date.

        Buyer-owned events whose buyer is soft-deleted stay hidden until the
        buyer is restored (the event rows are preserved). The include_* flags
        are False for domains the caller lacks scope for.
        """
        # Lazy rolling-window expansion keeps recurring series materialized
        # far enough ahead that list views show their upcoming instances.
        await self.expand_recurrences(organization_id)

        conditions = ["e.deleted_at IS NULL"]
        params = []
        idx = 1

        if agent_id:
            conditions.append(f"e.agent_id = ${idx}")
            params.append(agent_id)
            idx += 1

        if lead_id:
            conditions.append(f"e.lead_id = ${idx}")
            params.append(lead_id)
            idx += 1

        if buyer_id:
            conditions.append(f"e.buyer_id = ${idx}")
            params.append(buyer_id)
            idx += 1

        if date:
            # Matches ISO timestamps starting with YYYY-MM-DD (e.g., '2026-08-08%')
            conditions.append(f"e.event_time LIKE ${idx}")
            params.append(f"{date}%")
            idx += 1

        # P1-5: tenant scope
        if organization_id:
            conditions.append(f"e.organization_id = ${idx}")
            params.append(organization_id)
            idx += 1

        if not include_lead_events:
            conditions.append("e.lead_id IS NULL")
        if not include_agent_events:
            conditions.append("e.agent_id IS NULL")
        if not include_buyer_events:
            conditions.append("e.buyer_id IS NULL")

        # Soft-deleted buyers hide their follow-ups without touching event rows;
        # restoring the buyer makes the same events visible again.
        conditions.append(
            "(e.buyer_id IS NULL OR EXISTS ("
            "SELECT 1 FROM buyers b "
            "WHERE b.id = e.buyer_id AND b.deleted_at IS NULL"
            "))"
        )

        where_clause = " AND ".join(conditions)
        
        query = f"""
            SELECT {_EVENT_COLS}
            FROM events e
            WHERE {where_clause}
            ORDER BY event_time ASC
        """
        
        rows = await self.db.fetch(query, *params)
        return await self._attach_assignee_names([dict(row) for row in rows])
    
    async def soft_delete_event(
        self, event_id: str, organization_id: str | None = None,
        include_buyer_events: bool = True, include_lead_events: bool = True,
        include_agent_events: bool = True, actor_operator_id: str | None = None,
        actor_username: str | None = None,
    ) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $4" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [now, now, event_id, organization_id] if organization_id else [now, now, event_id]
        lookup_org_clause = " AND organization_id = $2" if organization_id else ""
        lookup_params = [event_id, organization_id] if organization_id else [event_id]
        async with transaction(self.db) as conn:
            existing = await conn.fetchrow(
                f"SELECT id FROM events WHERE id = $1 AND deleted_at IS NULL{lookup_org_clause}{buyer_clause}",
                *lookup_params,
            )
            if existing is None:
                return False
            await conn.execute(
                f"UPDATE events SET deleted_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL{org_clause}{buyer_clause}",
                *params
            )
            from callbacks.service import CallbackService

            await CallbackService(conn).release_for_deleted_events(
                conn, event_ids=[event_id], organization_id=organization_id,
                actor_id=actor_operator_id, actor_username=actor_username,
                reason="event_trashed",
            )
            from commitments.service import sync_sms_commitments_for_event

            await sync_sms_commitments_for_event(
                conn, event_id=event_id, status="Canceled"
            )
        return True

    async def restore_event(self, event_id: str, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> dict | None:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [now, event_id, organization_id] if organization_id else [now, event_id]
        status = await self.db.execute(
            f"UPDATE events SET deleted_at = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NOT NULL{org_clause}{buyer_clause}",
            *params
        )
        
        if int(status.split()[-1]) == 0:
            return None
            
        row = await self.db.fetchrow(
            f"""
            SELECT {_EVENT_COLS}
            FROM events WHERE id = $1
            """,
            event_id
        )
        if row:
            from commitments.service import sync_sms_commitments_for_event

            await sync_sms_commitments_for_event(
                self.db,
                event_id=event_id,
                event_time=row.get("event_time"),
                assigned_operator_id=row.get("assigned_operator_id"),
                status=row.get("status"),
            )
        return await self._attach_assignee_name(dict(row) if row else None)

    async def permanent_delete_event(self, event_id: str, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> bool:
        """Permanently deletes a single event (blocked while linked to a scheduled callback)."""
        org_clause = " AND organization_id = $2" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [event_id, organization_id] if organization_id else [event_id]
        async with transaction(self.db) as conn:
            from callbacks.service import CallbackService

            await CallbackService(conn).guard_event_delete(conn, [event_id], organization_id)
            status = await conn.execute(
                f"DELETE FROM events WHERE id = $1 AND deleted_at IS NOT NULL{org_clause}{buyer_clause}",
                *params
            )
        return int(status.split()[-1]) > 0

    async def bulk_permanent_delete(self, event_ids: list[str], organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> int:
        """Bulk permanent deletion utilizing asyncpg array matching.

        A trash id may be a recurrence_id (a collapsed series entry), so match
        on the event id OR the recurrence_id — deleting a series entry wipes
        every instance of that series. Active scheduled-callback links block
        permanent deletion.
        """
        org_clause = " AND organization_id = $2" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [event_ids, organization_id] if organization_id else [event_ids]
        async with transaction(self.db) as conn:
            matching = await conn.fetch(
                f"SELECT id FROM events WHERE (id = ANY($1) OR recurrence_id = ANY($1)) AND deleted_at IS NOT NULL{org_clause}{buyer_clause}",
                *params,
            )
            from callbacks.service import CallbackService

            await CallbackService(conn).guard_event_delete(
                conn, [str(r["id"]) for r in matching or []], organization_id
            )
            status = await conn.execute(
                f"DELETE FROM events WHERE (id = ANY($1) OR recurrence_id = ANY($1)) AND deleted_at IS NOT NULL{org_clause}{buyer_clause}",
                *params
            )
        return int(status.split()[-1])

    async def bulk_restore(self, event_ids: list[str], organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> int:
        """Bulk restore utilizing asyncpg array matching.

        Matching on recurrence_id as well as id means restoring a collapsed
        series entry revives every trashed instance of that series.
        """
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [now, event_ids, organization_id] if organization_id else [now, event_ids]
        status = await self.db.execute(
            f"UPDATE events SET deleted_at = NULL, updated_at = $1 WHERE (id = ANY($2) OR recurrence_id = ANY($2)){org_clause}{buyer_clause}",
            *params
        )
        return int(status.split()[-1])

    async def empty_trash(self, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> int:
        """Directly wipes all soft-deleted events in one database transaction.

        Blocked if any trashed event is still actively linked to a scheduled
        callback obligation (should be impossible via normal trash flow).
        """
        org_clause = " AND organization_id = $1" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [organization_id] if organization_id else []
        async with transaction(self.db) as conn:
            matching = await conn.fetch(
                f"SELECT id FROM events WHERE deleted_at IS NOT NULL{org_clause}{buyer_clause}",
                *params,
            )
            from callbacks.service import CallbackService

            await CallbackService(conn).guard_event_delete(
                conn, [str(r["id"]) for r in matching or []], organization_id
            )
            status = await conn.execute(
                f"DELETE FROM events WHERE deleted_at IS NOT NULL{org_clause}{buyer_clause}",
                *params
            )
        return int(status.split()[-1])

    async def get_trashed_events(self, page: int = 1, per_page: int = 50, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> tuple[list[dict], int]:
        """List trash entries, collapsing each recurring series into one row.

        Every instance of a series shares a recurrence_id, so grouping by
        COALESCE(recurrence_id, id) shows a stopped series once instead of once
        per occurrence. The returned `id` is the group key (the recurrence_id
        for a series, the event id for a plain event) and `instance_count` is
        how many trashed occurrences it represents; bulk restore / permanent
        delete match on that key so acting on the entry affects the whole
        series.
        """
        offset = (page - 1) * per_page
        group_key = "COALESCE(recurrence_id, id)"
        org_clause = " AND organization_id = $1" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)

        total = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM (
                SELECT 1 FROM events
                WHERE deleted_at IS NOT NULL{org_clause}{buyer_clause}
                GROUP BY {group_key}
            ) grouped
            """,
            *([organization_id] if organization_id else [])
        )

        limit_idx = 2 if organization_id else 1
        offset_idx = 3 if organization_id else 2
        params = [organization_id, per_page, offset] if organization_id else [per_page, offset]

        rows = await self.db.fetch(
            f"""
            SELECT * FROM (
                SELECT DISTINCT ON ({group_key})
                    {group_key} AS id,
                    lead_id, agent_id, buyer_id, event_time,
                    outcome_notes AS notes, status,
                    created_at, updated_at, operator_id, assigned_operator_id,
                    recurrence_id, recurrence_start, recurrence_weekdays,
                    recurrence_times, recurrence_until, recurrence_canceled_at,
                    MAX(deleted_at) OVER (PARTITION BY {group_key}) AS deleted_at,
                    COUNT(*) OVER (PARTITION BY {group_key}) AS instance_count
                FROM events
                WHERE deleted_at IS NOT NULL{org_clause}{buyer_clause}
                ORDER BY {group_key}, event_time ASC
            ) grouped
            ORDER BY deleted_at DESC
            LIMIT ${limit_idx} OFFSET ${offset_idx}
            """,
            *params
        )
        return await self._attach_assignee_names([dict(row) for row in rows]), total or 0

    async def _fetch_event(self, event_id: str, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True, organization_id: str | None = None) -> dict | None:
        """Shared SELECT for the event response shape (notes maps outcome_notes)."""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        org_clause = ""
        params: list = [event_id]
        if organization_id:
            org_clause = " AND organization_id = $2"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT {_EVENT_COLS}
            FROM events WHERE id = $1{buyer_clause}{org_clause}
            """,
            *params
        )
        return await self._attach_assignee_name(dict(row) if row else None)

    async def update_event(self, event_id: str, data: UpdateEventRequest, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True, actor_operator_id: str | None = None) -> dict | None:
        now_utc = datetime.now(timezone.utc).isoformat()
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        reassign_requested = "assigned_operator_id" in getattr(data, "model_fields_set", set())
        previous_assignee: str | None = None
        if reassign_requested:
            await self._validate_assignee(data.assigned_operator_id, organization_id)
            current_row = await self.db.fetchrow(
                "SELECT assigned_operator_id FROM events WHERE id = $1 AND deleted_at IS NULL"
                + buyer_clause,
                event_id,
            )
            if current_row is None:
                return None
            previous_assignee = current_row.get("assigned_operator_id")

        # Reviving a single Canceled instance of a canceled series (Restore in
        # the day modal) also revives the whole series: clear the cancel marker
        # so lazy expansion resumes generating future instances. Only applies
        # to a real PATCH (not the no-op path).
        recurrence_id_to_revive: str | None = None
        if data.status == "Pending":
            series_row = await self.db.fetchrow(
                "SELECT recurrence_id FROM events WHERE id = $1 AND deleted_at IS NULL" + buyer_clause,
                event_id
            )
            if series_row and series_row["recurrence_id"]:
                recurrence_id_to_revive = series_row["recurrence_id"]

        updates = []
        values = []
        idx = 1

        if data.notes is not None:
            updates.append(f"outcome_notes = ${idx}")
            values.append(data.notes)
            idx += 1

        if data.event_time is not None:
            # Per-instance reschedule of a recurring occurrence: move the row
            # but leave recurrence_occurrence_date alone so the original
            # pattern slot is never re-materialized (migration 034 exception).
            time_idx = idx
            updates.append(f"event_time = ${time_idx}")
            values.append(data.event_time)
            idx += 1
            # Phase 2D: rescheduling is distinguishable from initial booking
            # while booked_by/operator_id keep original booking attribution.
            updates.append(
                f"rescheduled_at = CASE WHEN event_time IS DISTINCT FROM ${time_idx} "
                f"THEN ${idx} ELSE rescheduled_at END"
            )
            values.append(now_utc)
            idx += 1
            updates.append(
                f"reschedule_count = CASE WHEN event_time IS DISTINCT FROM ${time_idx} "
                f"THEN COALESCE(reschedule_count, 0) + 1 ELSE COALESCE(reschedule_count, 0) END"
            )

        if data.status is not None:
            # Explicit lifecycle transition: 'Completed' (finished),
            # 'Canceled' (called off) or 'No Show' (appointment not attended).
            # Never touches deleted_at.
            updates.append(f"status = ${idx}")
            values.append(data.status)
            idx += 1
            if data.status == "Completed":
                if actor_operator_id:
                    updates.append(f"completed_by_operator_id = ${idx}")
                    values.append(actor_operator_id)
                    idx += 1
                updates.append(f"completed_at = ${idx}")
                values.append(now_utc)
                idx += 1
                updates.append("no_show_at = NULL")
                updates.append("no_show_by_operator_id = NULL")
            elif data.status == "No Show":
                updates.append(f"no_show_at = ${idx}")
                values.append(now_utc)
                idx += 1
                if actor_operator_id:
                    updates.append(f"no_show_by_operator_id = ${idx}")
                    values.append(actor_operator_id)
                    idx += 1
                updates.append("completed_by_operator_id = NULL")
                updates.append("completed_at = NULL")
            else:
                updates.append("completed_by_operator_id = NULL")
                updates.append("completed_at = NULL")
                updates.append("no_show_at = NULL")
                updates.append("no_show_by_operator_id = NULL")
        elif data.event_time is not None:
            # DIAGRAMS.md 6c: Canceled --> Pending when rescheduled to a new
            # event_time. An explicit status in the same request wins.
            updates.append("status = CASE WHEN status = 'Canceled' THEN 'Pending' ELSE status END")

        if data.conducted_by_operator_id is not None:
            await self._validate_assignee(data.conducted_by_operator_id, organization_id)
            updates.append(f"conducted_by_operator_id = ${idx}")
            values.append(data.conducted_by_operator_id)
            idx += 1
        if data.completion_evidence_type is not None:
            updates.append(f"completion_evidence_type = ${idx}")
            values.append(data.completion_evidence_type)
            idx += 1
        if data.completion_evidence_id is not None:
            updates.append(f"completion_evidence_id = ${idx}")
            values.append(data.completion_evidence_id)
            idx += 1

        if reassign_requested:
            # Reassignment updates Assigned To / Assigned By while leaving the
            # original creator attribution (operator_id) untouched.
            updates.append(f"assigned_operator_id = ${idx}")
            values.append(data.assigned_operator_id)
            idx += 1
            updates.append(f"assigned_by_operator_id = ${idx}")
            values.append(actor_operator_id)
            idx += 1
            updates.append(f"assigned_at = ${idx}")
            values.append(now_utc)
            idx += 1

        if not updates:
            # No-op PATCH: return the current row (get_event never existed).
            return await self._fetch_event(
                event_id,
                include_buyer_events=include_buyer_events,
                include_lead_events=include_lead_events,
                include_agent_events=include_agent_events,
                organization_id=organization_id,
            )

        updates.append(f"updated_at = ${idx}")
        values.append(now_utc)
        idx += 1

        id_idx = idx
        values.append(event_id)
        idx += 1

        # P1-5: tenant scope on the mutation
        org_clause = ""
        if organization_id:
            org_clause = f" AND organization_id = ${idx}"
            values.append(organization_id)

        query = f"""
            WITH previous_event AS (
                SELECT event_time AS previous_event_time,
                       assigned_operator_id AS previous_assigned_operator_id
                FROM events
                WHERE id = ${id_idx}
            )
            UPDATE events
            SET {', '.join(updates)}
            WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}{buyer_clause}
            RETURNING {_EVENT_COLS},
                      (SELECT previous_event_time FROM previous_event) AS previous_event_time,
                      (SELECT previous_assigned_operator_id FROM previous_event) AS previous_assigned_operator_id
        """
        
        changed_fields = set(getattr(data, "model_fields_set", set()))
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(query, *values)
            if row and row.get("previous_event_time") != row.get("event_time"):
                # Phase 4C: preserve reschedule history; reschedules never
                # create a new appointment booking row.
                insert_idx = 1
                resched_params: list[Any] = [
                    str(uuid.uuid4()),
                    organization_id,
                    event_id,
                    row.get("previous_event_time"),
                    row.get("event_time"),
                    row.get("previous_assigned_operator_id"),
                    row.get("assigned_operator_id"),
                    actor_operator_id,
                    getattr(data, "reschedule_reason", None),
                    now_utc,
                ]
                await conn.execute(
                    """
                    INSERT INTO event_reschedule_history (
                        id, organization_id, event_id, previous_event_time,
                        new_event_time, previous_assigned_operator_id,
                        new_assigned_operator_id, rescheduled_by_operator_id,
                        reason, created_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                    """,
                    *resched_params,
                )
            if row and reassign_requested and previous_assignee != data.assigned_operator_id:
                # Record the reassignment actor/timestamp without altering the
                # original creation attribution.
                await conn.execute(
                    """
                    INSERT INTO event_assignment_history (
                        id, event_id, previous_assignee_operator_id,
                        new_assignee_operator_id, assigned_by_operator_id, assigned_at
                    ) VALUES ($1, $2, $3, $4, $5, $6)
                    """,
                    str(uuid.uuid4()),
                    event_id,
                    previous_assignee,
                    data.assigned_operator_id,
                    actor_operator_id,
                    now_utc,
                )
            if row:
                # Phase 2C: keep linked callback obligations (time, assignee,
                # cancel/complete, trash) synchronized in the same transaction.
                from callbacks.service import CallbackService

                row_dict = dict(row)
                event_before = {
                    **row_dict,
                    "event_time": row_dict.get("previous_event_time", row_dict.get("event_time")),
                    "assigned_operator_id": row_dict.get(
                        "previous_assigned_operator_id", row_dict.get("assigned_operator_id")
                    ),
                }
                await CallbackService(conn).sync_event_after_update(
                    conn,
                    event_before=event_before,
                    event_after=row_dict,
                    actor_id=actor_operator_id,
                    actor_username=None,
                    timezone_name=getattr(data, "timezone", None),
                    changed_fields=changed_fields,
                )
                # Phase 5B: keep linked SMS conversation commitments aligned
                # with the authoritative event occurrence (time, assignee,
                # completion/cancellation) in the same transaction.
                from commitments.service import sync_sms_commitments_for_event

                await sync_sms_commitments_for_event(
                    conn,
                    event_id=event_id,
                    event_time=row_dict.get("event_time"),
                    assigned_operator_id=row_dict.get("assigned_operator_id"),
                    status=row_dict.get("status"),
                )
            if row and recurrence_id_to_revive:
                # Resurrect the series: without this, a restored instance would show
                # as Pending while the series stayed permanently dead.
                revive_org_clause = " AND organization_id = $3" if organization_id else ""
                revive_params = (
                    [now_utc, recurrence_id_to_revive, organization_id]
                    if organization_id
                    else [now_utc, recurrence_id_to_revive]
                )
                await conn.execute(
                    f"""UPDATE events
                        SET recurrence_canceled_at = NULL, updated_at = $1
                        WHERE recurrence_id = $2 AND recurrence_canceled_at IS NOT NULL
                        {revive_org_clause}{buyer_clause}""",
                    *revive_params
                )
        return await self._attach_assignee_name(dict(row) if row else None)

    # ── Recurring series: lazy expansion + whole-series stop ────────────────

    async def expand_recurrences(self, organization_id: str | None = None) -> int:
        """Extend recurring series whose furthest instance has fallen behind the
        rolling cutoff (called on reads). Returns the number of new instances
        inserted.

        Dedupes by recurrence_occurrence_date so rescheduled/canceled rows are
        never re-created; the group query only finds series with
        MAX(event_time) < cutoff, so series created this window are skipped
        until the cutoff rolls forward.
        """
        cutoff = (date.today() + timedelta(days=RECURRENCE_HORIZON_DAYS)).isoformat()
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [cutoff, organization_id] if organization_id else [cutoff]

        groups = await self.db.fetch(
            f"""
            SELECT recurrence_id,
                   MIN(recurrence_start) AS start_date,
                   MIN(recurrence_weekdays) AS weekdays,
                   MIN(recurrence_times) AS times,
                   MIN(recurrence_until) AS until_date
            FROM events
            WHERE recurrence_id IS NOT NULL
              AND recurrence_canceled_at IS NULL
              AND deleted_at IS NULL
              {org_clause}
            GROUP BY recurrence_id
            HAVING MAX(event_time) < $1
            """,
            *params
        )

        total = 0
        for group in groups:
            recurrence_id = group["recurrence_id"]
            start_date = group["start_date"]
            until = group["until_date"]

            try:
                weekdays = json.loads(group["weekdays"]) if group["weekdays"] else []
                times = json.loads(group["times"]) if group["times"] else {}
            except (ValueError, TypeError):
                # Defensive: a corrupt rule on an old row must not crash reads.
                continue

            if not weekdays or not times:
                continue

            # Dedupe against instances that already exist (rescheduled or
            # previously generated rows are never re-created with old times).
            new_times = await self._filter_new_instances(
                compute_recurrence_instances(start_date, weekdays, times, until, cutoff),
                recurrence_id,
            )
            total += len(new_times)
            if new_times:
                template = await self.db.fetchrow(
                    """SELECT lead_id, agent_id, buyer_id, outcome_notes AS notes, operator_id, organization_id, assigned_operator_id,
                              assigned_by_operator_id, assigned_at
                       FROM events
                       WHERE recurrence_id = $1 AND deleted_at IS NULL
                       ORDER BY event_time ASC LIMIT 1""",
                    recurrence_id,
                )
                if not template:
                    continue
                rows = []
                for event_time in new_times:
                    rows.append({
                        "id": str(uuid.uuid4()),
                        "lead_id": template["lead_id"],
                        "agent_id": template["agent_id"],
                        "buyer_id": template["buyer_id"],
                        "event_time": event_time,
                        "notes": template["notes"],
                        "operator_id": template["operator_id"],
                        "organization_id": template["organization_id"],
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                        "recurrence_id": recurrence_id,
                        "recurrence_start": start_date,
                        "recurrence_weekdays": json.dumps(weekdays),
                        "recurrence_times": json.dumps(times),
                        "recurrence_until": until,
                        "recurrence_canceled_at": None,
                        "recurrence_occurrence_date": event_time[:10],
                        "assigned_operator_id": template.get("assigned_operator_id"),
                        "assigned_by_operator_id": template.get("assigned_by_operator_id"),
                        "assigned_at": template.get("assigned_at"),
                    })
                await self._insert_events(rows)

        return total

    async def _filter_new_instances(self, candidate_times: list[str], recurrence_id: str) -> list[str]:
        """Drop candidate instances whose pattern date is already represented
        in the series, so a rescheduled (moved) occurrence is never re-created
        at its original slot.

        Dedupe is by `recurrence_occurrence_date` (migration 034), NOT by the
        current `event_time`: a user-moved occurrence keeps its original date
        marker even though its timestamp changed, which is exactly what lets
        the vacated slot stay empty while the rest of the series advances.
        NULL markers (rows written before migration 034) fall back to the
        event_time date so an un-backfilled series still dedupes correctly.
        """
        if not candidate_times:
            return candidate_times
        existing_rows = await self.db.fetch(
            "SELECT event_time, recurrence_occurrence_date FROM events "
            "WHERE recurrence_id = $1",
            recurrence_id,
        )
        existing_dates = {
            (row["recurrence_occurrence_date"] or row["event_time"][:10])
            for row in existing_rows
        }
        return [ts for ts in candidate_times if ts[:10] not in existing_dates]

    async def stop_recurring_series(self, recurrence_id: str, organization_id: str | None = None, include_buyer_events: bool = True, include_lead_events: bool = True, include_agent_events: bool = True) -> int:
        """Stop a recurring follow-up series and remove it from the calendar.

        Soft-deletes every non-deleted instance of the series (deleted_at), so
        the occurrences disappear from the calendar in every month instead of
        lingering as Canceled rows. Lazy expansion also stops because its group
        query only considers non-deleted rows. Returns the number of instances
        removed.

        Instances are moved to trash (never hard-deleted), so an operator can
        still recover the series from the Trash page if it was stopped by
        mistake.
        """
        now = datetime.now(timezone.utc).isoformat()
        # Tenant scope is the third placeholder ($3) — $1/$2 are the timestamp
        # and recurrence_id. Reusing $2 here previously passed 3 args for a
        # 2-placeholder query, so every org-scoped mutation raised InterfaceError.
        org_clause = " AND organization_id = $3" if organization_id else ""
        buyer_clause = _event_domain_clause(include_lead_events, include_agent_events, include_buyer_events)
        params = [now, recurrence_id, organization_id] if organization_id else [now, recurrence_id]
        status = await self.db.execute(
            f"""UPDATE events
                SET deleted_at = $1, updated_at = $1
                WHERE recurrence_id = $2 AND deleted_at IS NULL{org_clause}{buyer_clause}""",
            *params
        )
        return int(status.split()[-1])
