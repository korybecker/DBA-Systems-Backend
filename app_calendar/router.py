"""
backend/app_calendar/router.py

FastAPI router for the Calendar Full-Month Grid View (Section 3.10).
Polymorphic events system — queries the events table with LEFT JOINs
to leads (for lead-linked events) and agents (for agent-linked events).

Endpoints:
- GET /api/calendar — Returns events grouped by date for a given month/year

Auth: Required (Bearer JWT)
"""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import asyncpg

from auth.service import AuthService
from app_calendar.schemas import CalendarDayItem, CalendarResponse

bearer_scheme = HTTPBearer(auto_error=False)

router = APIRouter(prefix="/api", tags=["calendar"])


def _get_db(request: Request) -> asyncpg.Pool:
    """Get database connection from app state."""
    return request.app.state.db


def _authenticate(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> None:
    """
    Dependency that validates JWT token and raises 401 if missing or invalid.
    Follows the same pattern as backend/leads/router.py.
    """
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Missing or invalid Authorization header.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = credentials.credentials
    is_valid, error_type, error_detail = AuthService.verify_token(token)

    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": error_type,
                "title": "Authentication Failed",
                "status": 401,
                "detail": error_detail,
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )


@router.get(
    "/calendar",
    response_model=CalendarResponse,
    summary="Get calendar events grouped by date",
    description=(
        "Returns all events whose event_time falls within the requested "
        "calendar month, excluding canceled events and events linked to "
        "soft-deleted leads. Events are grouped by date (YYYY-MM-DD) and "
        "sorted by event_time ASC within each date group."
    ),
)
async def get_calendar(
    request: Request,
    _auth: None = Depends(_authenticate),
    year: int = Query(default=None, ge=1),
    month: int = Query(default=None, ge=1, le=12),
) -> CalendarResponse:
    
    now = datetime.now(timezone.utc)
    resolved_year = year if year is not None else now.year
    resolved_month = month if month is not None else now.month

    db = _get_db(request)

    start_date = f"{resolved_year:04d}-{resolved_month:02d}-01"
    next_month = resolved_month % 12 + 1
    next_year = resolved_year + (resolved_month // 12)
    end_date = f"{next_year:04d}-{next_month:02d}-01"

    # PostgreSQL Conversion: 
    # 1. Swapped ? for $1 and $2
    # 2. Used db.fetch() instead of db.execute() + cursor.fetchall()
    # 3. Passed arguments directly, not as a tuple
    rows = await db.fetch(
        """
        SELECT
            e.id, e.event_time, e.status, e.lead_id, e.agent_id,
            l.address, l.kanban_stage, l.owner_name, l.owner_phone,
            l.owner_email, l.listed_price, l.lead_source,
            e.outcome_notes AS lead_notes,
            a.full_name AS agent_name, a.phone AS agent_phone, a.email AS agent_email
        FROM events e
        LEFT JOIN leads l ON e.lead_id = l.id
        LEFT JOIN agents a ON e.agent_id = a.id
        WHERE e.event_time >= $1
          AND e.event_time < $2
          AND e.status != 'Canceled'
          AND e.deleted_at IS NULL
          AND (e.lead_id IS NULL OR l.deleted_at IS NULL)
        ORDER BY e.event_time ASC
        """,
        start_date, end_date
    )

    days: dict[str, list[CalendarDayItem]] = {}
    day_counts: dict[str, int] = {}

    for row in rows:
        event_time = row["event_time"]
        date_key = event_time[:10] if event_time else ""

        listed_price_cents = row["listed_price"]
        listed_price_dollars = (
            listed_price_cents / 100.0 if listed_price_cents is not None else None
        )

        item = CalendarDayItem(
            id=row["id"], event_time=event_time, status=row["status"],
            lead_id=row["lead_id"], agent_id=row["agent_id"], address=row["address"],
            kanban_stage=row["kanban_stage"], owner_name=row["owner_name"],
            owner_phone=row["owner_phone"], owner_email=row["owner_email"],
            listed_price=listed_price_dollars,
            lead_source=row["lead_source"], lead_notes=row["lead_notes"],
            agent_name=row["agent_name"], agent_phone=row["agent_phone"],
            agent_email=row["agent_email"],
        )

        if date_key not in days:
            days[date_key] = []
            day_counts[date_key] = 0

        days[date_key].append(item)
        day_counts[date_key] += 1

    return CalendarResponse(
        year=resolved_year, month=resolved_month, days=days,
        total_count=sum(day_counts.values()), day_counts=day_counts,
    )