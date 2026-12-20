"""
backend/app_calendar/router.py

FastAPI router for the Calendar Full-Month Grid View (Section 3.10).
Polymorphic events system — queries the events table with LEFT JOINs
to leads (for lead-linked events), agents (for agent-linked events), and
buyers (for buyer follow-ups). Buyer events are hidden from callers without
buyer scope.

Endpoints:
- GET /api/calendar — Returns events grouped by date for a given month/year

Auth: Required (Bearer JWT)

Thin HTTP layer: the query and grouping logic live in
app_calendar/service.py.
"""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Query, Request

from core.deps import get_db, get_current_user, has_agent_access, has_buyer_access, has_prospect_access
from app_calendar.schemas import CalendarResponse
from app_calendar.service import CalendarService

router = APIRouter(prefix="/api", tags=["calendar"])


@router.get(
    "/calendar",
    response_model=CalendarResponse,
    summary="Get calendar events grouped by date",
    description=(
        "Returns all non-deleted events whose event_time falls within the "
        "requested calendar month — including Completed and Canceled events "
        "of any age, so historical dates remain inspectable — excluding only "
        "trashed events and events linked to soft-deleted leads or buyers. "
        "Buyer follow-ups require buyer scope to appear. Events are "
        "grouped by date (YYYY-MM-DD) and sorted by event_time ASC within "
        "each date group."
    ),
)
async def get_calendar(
    request: Request,
    current_user: dict = Depends(get_current_user),
    year: int = Query(default=None, ge=1),
    month: int = Query(default=None, ge=1, le=12),
) -> CalendarResponse:
    now = datetime.now(timezone.utc)
    resolved_year = year if year is not None else now.year
    resolved_month = month if month is not None else now.month

    service = CalendarService(get_db(request))
    data = await service.get_month(
        resolved_year, resolved_month,
        organization_id=current_user.get("organization_id"),
        include_lead_events=has_prospect_access(current_user),
        include_agent_events=has_agent_access(current_user),
        include_buyer_events=has_buyer_access(current_user),
    )

    return CalendarResponse(**data)
