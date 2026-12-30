"""
backend/app_calendar/service.py

Calendar service for the Full-Month Grid View (Section 3.10).
Owns the polymorphic events query (LEFT JOINs to leads/agents/buyers) and the
grouping/transformation into per-date buckets; the router only maps the
result onto the response schema.
"""

from __future__ import annotations

import asyncpg

from core.email import is_synthetic_placeholder_email
from events.service import EventService


class CalendarAssigneeUnavailableError(LookupError):
    """Requested assignee missing, inactive, or outside the caller's org (404)."""


class CalendarService:
    """Service class for calendar queries."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_month(
        self,
        year: int,
        month: int,
        organization_id: str | None = None,
        include_buyer_events: bool = True,
        include_lead_events: bool = True,
        include_agent_events: bool = True,
        assignee_id: str | None = None,
        scope: str | None = None,
        viewer_operator_id: str | None = None,
        viewer_username: str | None = None,
        scoped_operator_ids: list[str] | None = None,
        viewer_is_admin: bool = False,
    ) -> dict:
        """
        Fetch all events in the given calendar month, grouped by date.

        Returns every non-deleted event regardless of age or status —
        Completed and Canceled events stay visible so users can inspect
        historical dates (the frontend renders them with completed /
        strikethrough styling). Only trashed events (deleted_at IS NOT NULL)
        and events linked to soft-deleted leads or soft-deleted buyers are
        excluded; restoring the buyer/lead makes its events visible again.
        include_lead_events / include_agent_events / include_buyer_events
        restrict calendar rows to domains the caller can access (admins bypass).

        Assignee scoping (migration 086):
        - default ("mine", when viewer context is supplied): appointments
          assigned to the viewer OR created by the viewer (so an employee who
          scheduled for someone else still sees it).
        - assignee_id: appointments assigned to that operator.
        - scope == "all": every appointment the caller may view — admin: whole
          org; manager: scoped_operator_ids (self + direct reports).
        Legacy rows with assigned_operator_id IS NULL stay visible in every
        view ("keep current appointments visible to everyone").

        Returns a dict matching CalendarResponse:
        year, month, days (date -> list of CalendarDayItem-shaped dicts),
        total_count, day_counts.
        """
        if assignee_id:
            op_row = await self.db.fetchrow(
                """
                SELECT id FROM operators
                WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                assignee_id,
                organization_id,
            )
            if op_row is None:
                raise CalendarAssigneeUnavailableError(
                    "Assigned operator not found or unavailable."
                )
        # Lazy rolling-window expansion: recurring series stay materialized
        # through the horizon so the month grid always shows upcoming instances.
        await EventService(self.db).expand_recurrences(organization_id)

        start_date = f"{year:04d}-{month:02d}-01"
        next_month = month % 12 + 1
        next_year = year + (month // 12)
        end_date = f"{next_year:04d}-{next_month:02d}-01"

        # P1-5: tenant scope
        org_clause = " AND e.organization_id = $3" if organization_id else ""
        # Domain-scope clauses: callers only see events for domains they can
        # access (prospect/agent/buyer); admins bypass all scopes.
        scope_clauses = ""
        if not include_lead_events:
            scope_clauses += " AND e.lead_id IS NULL"
        if not include_agent_events:
            scope_clauses += " AND e.agent_id IS NULL"
        if not include_buyer_events:
            scope_clauses += " AND e.buyer_id IS NULL"
        buyer_scope_clause = scope_clauses
        params: list = [start_date, end_date, organization_id] if organization_id else [start_date, end_date]

        # Assignee scoping predicate (see method docstring). Parameters are
        # appended after the fixed month/org params and referenced by position.
        def _param(value) -> str:
            params.append(value)
            return f"${len(params)}"

        assignee_clauses: list[str] = []
        if assignee_id:
            if viewer_operator_id and assignee_id == viewer_operator_id:
                p_id = _param(viewer_operator_id)
                p_user = _param(viewer_username or "")
                assignee_clauses.append(
                    f"(e.assigned_operator_id IS NULL OR e.assigned_operator_id = {p_id} "
                    f"OR e.operator_id = {p_user} "
                    f"OR EXISTS (SELECT 1 FROM opportunity_handoffs ohv "
                    f"WHERE ohv.appointment_id = e.id AND ohv.status = 'pending' "
                    f"AND ohv.to_operator_id = {p_id}))"
                )
            else:
                p_assignee = _param(assignee_id)
                assignee_clauses.append(
                    f"(e.assigned_operator_id IS NULL OR e.assigned_operator_id = {p_assignee})"
                )
        elif scope == "all":
            if scoped_operator_ids is not None:
                p_team = _param(list(scoped_operator_ids))
                assignee_clauses.append(
                    f"(e.assigned_operator_id IS NULL OR e.assigned_operator_id = ANY({p_team}::TEXT[]) "
                    f"OR EXISTS (SELECT 1 FROM opportunity_handoffs ohv "
                    f"WHERE ohv.appointment_id = e.id AND ohv.status = 'pending' "
                    f"AND ohv.to_operator_id = ANY({p_team}::TEXT[])))"
                )
            # admins (scoped_operator_ids None) see every org appointment
        elif viewer_operator_id:
            p_id = _param(viewer_operator_id)
            p_user = _param(viewer_username or "")
            assignee_clauses.append(
                f"(e.assigned_operator_id IS NULL OR e.assigned_operator_id = {p_id} "
                f"OR e.operator_id = {p_user} "
                f"OR EXISTS (SELECT 1 FROM opportunity_handoffs ohv "
                f"WHERE ohv.appointment_id = e.id AND ohv.status = 'pending' "
                f"AND ohv.to_operator_id = {p_id}))"
            )
        assignee_clause = (" AND " + " AND ".join(assignee_clauses)) if assignee_clauses else ""

        # Callback obligation context (Phase 5B): only expose the linked
        # obligation id/state when the viewer could see that obligation under
        # the callback source visibility rules (assigned/owner/team/unassigned).
        cb_join_cond = ""
        unrestricted = (
            not viewer_operator_id
            or viewer_is_admin
            or (scope == "all" and not scoped_operator_ids)
        )
        if viewer_operator_id and not unrestricted:
            team = list(scoped_operator_ids or [viewer_operator_id])
            if viewer_operator_id not in team:
                team.append(viewer_operator_id)
            p_team = _param(team)
            cb_join_cond = (
                f"AND (o.assigned_operator_id IS NULL "
                f"OR o.assigned_operator_id = ANY({p_team}::TEXT[]) "
                f"OR o.relationship_owner_id = ANY({p_team}::TEXT[]))"
            )

        rows = await self.db.fetch(
            f"""
            SELECT
                e.id, e.event_time, e.status, e.lead_id, e.agent_id, e.buyer_id,
                e.operator_id, e.assigned_operator_id,
                e.assigned_by_operator_id, e.assigned_at,
                e.completed_by_operator_id, e.completed_at,
                e.event_purpose, e.booked_by_operator_id, e.booked_at,
                e.rescheduled_at, e.reschedule_count, e.no_show_at,
                e.conducted_by_operator_id, e.no_show_by_operator_id,
                e.completion_evidence_type, e.completion_evidence_id,
                COALESCE(
                    NULLIF(TRIM(COALESCE(bo.first_name, '') || ' ' || COALESCE(bo.last_name, '')), ''),
                    bo.username
                ) AS booked_by_operator_name,
                NULLIF(TRIM(COALESCE(cdo.first_name, '') || ' ' || COALESCE(cdo.last_name, '')), '')
                    AS conducted_by_operator_name,
                COALESCE(
                    NULLIF(TRIM(COALESCE(ao.first_name, '') || ' ' || COALESCE(ao.last_name, '')), ''),
                    ao.username
                ) AS assigned_operator_name,
                NULLIF(TRIM(COALESCE(ab.first_name, '') || ' ' || COALESCE(ab.last_name, '')), '')
                    AS assigned_by_operator_name,
                NULLIF(TRIM(COALESCE(co.first_name, '') || ' ' || COALESCE(co.last_name, '')), '')
                    AS completed_by_operator_name,
                NULLIF(TRIM(COALESCE(creator.first_name, '') || ' ' || COALESCE(creator.last_name, '')), '')
                    AS created_by_operator_name,
                l.address, l.kanban_stage, l.owner_name, l.owner_phone,
                l.owner_email, l.listed_price, l.lead_source,
                e.outcome_notes AS lead_notes,
                a.full_name AS agent_name, a.phone AS agent_phone, a.email AS agent_email,
                b.full_name AS buyer_name, b.phone AS buyer_phone, b.email AS buyer_email,
                cb.id AS callback_obligation_id,
                cb.state AS callback_obligation_state,
                cb.scheduled_for AS callback_scheduled_for,
                (SELECT oh.id FROM opportunity_handoffs oh
                  WHERE oh.appointment_id = e.id AND oh.status = 'pending'
                  ORDER BY (oh.created_at)::timestamptz DESC, oh.id DESC LIMIT 1) AS pending_handoff_id,
                (SELECT oh.to_operator_id FROM opportunity_handoffs oh
                  WHERE oh.appointment_id = e.id AND oh.status = 'pending'
                  ORDER BY (oh.created_at)::timestamptz DESC, oh.id DESC LIMIT 1) AS pending_handoff_to_operator_id,
                (SELECT oh.from_operator_id FROM opportunity_handoffs oh
                  WHERE oh.appointment_id = e.id AND oh.status = 'pending'
                  ORDER BY (oh.created_at)::timestamptz DESC, oh.id DESC LIMIT 1) AS pending_handoff_from_operator_id,
                e.recurrence_id, e.recurrence_start, e.recurrence_weekdays,
                e.recurrence_times, e.recurrence_until, e.recurrence_canceled_at
            FROM events e
            LEFT JOIN leads l ON e.lead_id = l.id
            LEFT JOIN agents a ON e.agent_id = a.id
            LEFT JOIN buyers b ON e.buyer_id = b.id
            LEFT JOIN operators ao ON e.assigned_operator_id = ao.id
            LEFT JOIN operators ab ON e.assigned_by_operator_id = ab.id
            LEFT JOIN operators co ON e.completed_by_operator_id = co.id
            LEFT JOIN operators bo ON e.booked_by_operator_id = bo.id
            LEFT JOIN operators cdo ON e.conducted_by_operator_id = cdo.id
            LEFT JOIN operators creator ON creator.username = e.operator_id
            LEFT JOIN LATERAL (
                SELECT o.id, o.state, o.scheduled_for
                FROM communication_obligations o
                WHERE o.kind = 'callback'
                  AND o.scheduled_event_id = e.id
                  AND o.merged_into_obligation_id IS NULL
                  {cb_join_cond}
                ORDER BY o.created_at DESC
                LIMIT 1
            ) cb ON TRUE
            WHERE e.event_time >= $1
              AND e.event_time < $2
              AND e.deleted_at IS NULL
              AND (e.lead_id IS NULL OR l.deleted_at IS NULL)
              AND (e.buyer_id IS NULL OR b.deleted_at IS NULL){buyer_scope_clause}{assignee_clause}{org_clause}
            ORDER BY e.event_time ASC
            """,
            *params
        )

        days: dict[str, list[dict]] = {}
        day_counts: dict[str, int] = {}

        for row in rows:
            event_time = row["event_time"]
            date_key = event_time[:10] if event_time else ""

            listed_price_cents = row["listed_price"]
            listed_price_dollars = (
                listed_price_cents / 100.0 if listed_price_cents is not None else None
            )

            item = {
                "id": row["id"], "event_time": event_time, "status": row["status"],
                "lead_id": row["lead_id"], "agent_id": row["agent_id"],
                "buyer_id": row.get("buyer_id"),
                "operator_id": row.get("operator_id"),
                "assigned_operator_id": row.get("assigned_operator_id"),
                "assigned_operator_name": row.get("assigned_operator_name"),
                "assigned_by_operator_id": row.get("assigned_by_operator_id"),
                "assigned_by_operator_name": row.get("assigned_by_operator_name"),
                "assigned_at": row.get("assigned_at"),
                "completed_by_operator_id": row.get("completed_by_operator_id"),
                "completed_by_operator_name": row.get("completed_by_operator_name"),
                "completed_at": row.get("completed_at"),
                "event_purpose": row.get("event_purpose") or "follow_up",
                "callback_obligation_id": row.get("callback_obligation_id"),
                "callback_obligation_state": row.get("callback_obligation_state"),
                "callback_scheduled_for": row.get("callback_scheduled_for"),
                "pending_handoff_id": row.get("pending_handoff_id"),
                "pending_handoff_to_operator_id": row.get("pending_handoff_to_operator_id"),
                "pending_handoff_from_operator_id": row.get("pending_handoff_from_operator_id"),
                "incoming_pending_handoff": bool(
                    row.get("pending_handoff_id")
                    and viewer_operator_id
                    and row.get("pending_handoff_to_operator_id") == viewer_operator_id
                ),
                "booked_by_operator_id": row.get("booked_by_operator_id"),
                "booked_by_operator_name": row.get("booked_by_operator_name"),
                "booked_at": row.get("booked_at"),
                "rescheduled_at": row.get("rescheduled_at"),
                "reschedule_count": row.get("reschedule_count"),
                "no_show_at": row.get("no_show_at"),
                "conducted_by_operator_id": row.get("conducted_by_operator_id"),
                "conducted_by_operator_name": row.get("conducted_by_operator_name"),
                "no_show_by_operator_id": row.get("no_show_by_operator_id"),
                "completion_evidence_type": row.get("completion_evidence_type"),
                "completion_evidence_id": row.get("completion_evidence_id"),
                "created_by_operator_name": row.get("created_by_operator_name"),
                "address": row["address"],
                "kanban_stage": row["kanban_stage"], "owner_name": row["owner_name"],
                "owner_phone": row["owner_phone"], "owner_email": row["owner_email"],
                "listed_price": listed_price_dollars,
                "lead_source": row["lead_source"], "lead_notes": row["lead_notes"],
                "agent_name": row["agent_name"], "agent_phone": row["agent_phone"],
                "agent_email": (
                    None
                    if is_synthetic_placeholder_email(row["agent_email"])
                    else row["agent_email"]
                ),
                "buyer_name": row.get("buyer_name"), "buyer_phone": row.get("buyer_phone"),
                "buyer_email": row.get("buyer_email"),
                "recurrence_id": row["recurrence_id"], "recurrence_start": row["recurrence_start"],
                "recurrence_weekdays": row["recurrence_weekdays"],
                "recurrence_times": row["recurrence_times"],
                "recurrence_until": row["recurrence_until"],
                "recurrence_canceled_at": row["recurrence_canceled_at"],
            }

            if date_key not in days:
                days[date_key] = []
                day_counts[date_key] = 0

            days[date_key].append(item)
            day_counts[date_key] += 1

        return {
            "year": year,
            "month": month,
            "days": days,
            "total_count": sum(day_counts.values()),
            "day_counts": day_counts,
        }
