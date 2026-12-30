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
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_db,
    get_current_user,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.errors import not_found, problem as create_problem_detail
from app_calendar.schemas import CalendarResponse
from app_calendar.service import CalendarAssigneeUnavailableError, CalendarService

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
        "each date group. Defaults to the caller's own appointments (assigned "
        "to them or created by them, plus legacy unassigned rows); admins and "
        "managers may filter by a scoped team member via assignee_id or pass "
        "scope=all (admins: whole organization; managers: self + direct reports)."
    ),
)
async def get_calendar(
    request: Request,
    current_user: dict = Depends(get_current_user),
    year: int = Query(default=None, ge=1),
    month: int = Query(default=None, ge=1, le=12),
    assignee_id: Optional[str] = Query(
        None, description="Filter to appointments assigned to this operator id."
    ),
    scope: Optional[str] = Query(
        None,
        pattern="^(all|mine)$",
        description="'all' returns every appointment the caller may view "
                    "(admin: whole org; manager: self + direct reports). Omit for own.",
    ),
) -> CalendarResponse:
    now = datetime.now(timezone.utc)
    resolved_year = year if year is not None else now.year
    resolved_month = month if month is not None else now.month

    db = get_db(request)
    role = current_user.get("role")
    scoped_ids = await get_scoped_operator_ids(current_user, db)

    # Individual-member filter: non-admins may only pick operators in their
    # scoped set (employee: self; manager: self + direct reports).
    if assignee_id and scoped_ids is not None and assignee_id not in scoped_ids:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You can only view appointments for operators in your team.",
                instance=request.url.path,
            ),
        )

    # "All" toggle is a team-leadership surface: admins see the org, managers
    # see themselves + direct reports. Employees have no all-appointments view.
    if scope == "all" and role not in (ROLE_ADMIN, ROLE_MANAGER):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Manager or administrator role required to view all appointments.",
                instance=request.url.path,
            ),
        )

    service = CalendarService(db)
    try:
        data = await service.get_month(
            resolved_year, resolved_month,
            organization_id=current_user.get("organization_id"),
            include_lead_events=has_prospect_access(current_user),
            include_agent_events=has_agent_access(current_user),
            include_buyer_events=has_buyer_access(current_user),
            assignee_id=assignee_id,
            scope=scope,
            viewer_operator_id=current_user.get("operator_id"),
            viewer_username=current_user.get("sub"),
            scoped_operator_ids=scoped_ids,
            viewer_is_admin=role == ROLE_ADMIN,
        )
    except CalendarAssigneeUnavailableError as exc:
        raise not_found(str(exc), request.url.path)

    return CalendarResponse(**data)
