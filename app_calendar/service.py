"""
backend/app_calendar/service.py

Calendar service for the Full-Month Grid View (Section 3.10).
Owns the polymorphic events query (LEFT JOINs to leads/agents) and the
grouping/transformation into per-date buckets; the router only maps the
result onto the response schema.
"""

from __future__ import annotations

import asyncpg

from events.service import EventService


class CalendarService:
    """Service class for calendar queries."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_month(self, year: int, month: int, organization_id: str | None = None) -> dict:
        """
        Fetch all events in the given calendar month, grouped by date.

        Returns every non-deleted event regardless of age or status —
        Completed and Canceled events stay visible so users can inspect
        historical dates (the frontend renders them with completed /
        strikethrough styling). Only trashed events (deleted_at IS NOT NULL)
        and events linked to soft-deleted leads are excluded.
        Returns a dict matching CalendarResponse:
        year, month, days (date -> list of CalendarDayItem-shaped dicts),
        total_count, day_counts.
        """
        # Lazy rolling-window expansion: recurring series stay materialized
        # through the horizon so the month grid always shows upcoming instances.
        await EventService(self.db).expand_recurrences(organization_id)

        start_date = f"{year:04d}-{month:02d}-01"
        next_month = month % 12 + 1
        next_year = year + (month // 12)
        end_date = f"{next_year:04d}-{next_month:02d}-01"

        # P1-5: tenant scope
        org_clause = " AND e.organization_id = $3" if organization_id else ""
        params = [start_date, end_date, organization_id] if organization_id else [start_date, end_date]

        rows = await self.db.fetch(
            f"""
            SELECT
                e.id, e.event_time, e.status, e.lead_id, e.agent_id,
                l.address, l.kanban_stage, l.owner_name, l.owner_phone,
                l.owner_email, l.listed_price, l.lead_source,
                e.outcome_notes AS lead_notes,
                a.full_name AS agent_name, a.phone AS agent_phone, a.email AS agent_email,
                e.recurrence_id, e.recurrence_start, e.recurrence_weekdays,
                e.recurrence_times, e.recurrence_until, e.recurrence_canceled_at
            FROM events e
            LEFT JOIN leads l ON e.lead_id = l.id
            LEFT JOIN agents a ON e.agent_id = a.id
            WHERE e.event_time >= $1
              AND e.event_time < $2
              AND e.deleted_at IS NULL
              AND (e.lead_id IS NULL OR l.deleted_at IS NULL){org_clause}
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
                "lead_id": row["lead_id"], "agent_id": row["agent_id"], "address": row["address"],
                "kanban_stage": row["kanban_stage"], "owner_name": row["owner_name"],
                "owner_phone": row["owner_phone"], "owner_email": row["owner_email"],
                "listed_price": listed_price_dollars,
                "lead_source": row["lead_source"], "lead_notes": row["lead_notes"],
                "agent_name": row["agent_name"], "agent_phone": row["agent_phone"],
                "agent_email": row["agent_email"],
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
