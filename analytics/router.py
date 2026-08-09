"""
backend/analytics/router.py

FastAPI router for analytics & KPI endpoints.

- GET /api/analytics/activity?period=daily|weekly|monthly
- GET /api/analytics/funnel?days=30
- GET /api/analytics/sources?days=90
- GET /api/analytics/operators?period=daily|weekly|monthly

All endpoints require JWT authentication. All timestamps are ISO-8601 TEXT
in the database, so period bounds are computed in Python and passed as
strings (lexicographic comparison is correct for the format used).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request, status, Query
import asyncpg

from auth.service import AuthService
from analytics.schemas import (
    ActivityResponse,
    FunnelResponse,
    SourcesResponse,
    OperatorsResponse,
)
from analytics.service import AnalyticsService


router = APIRouter(prefix="/api/analytics", tags=["analytics"])

Period = Literal["daily", "weekly", "monthly"]


def get_db(request: Request) -> asyncpg.Connection:
    """Get database connection from app state."""
    return request.app.state.db


def get_current_user(request: Request) -> dict:
    """Validate JWT token; raises 401 if missing/invalid/expired."""
    auth_header = request.headers.get("Authorization")

    if not auth_header or not auth_header.startswith("Bearer "):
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

    token = auth_header.replace("Bearer ", "")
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

    return {"authenticated": True}


def _period_bounds(period: Period) -> tuple[str, str]:
    """Return (start, end) ISO strings for the requested period (UTC)."""
    now = datetime.now(timezone.utc)
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    if period == "daily":
        start = day_start
    elif period == "weekly":
        start = day_start - timedelta(days=day_start.weekday())  # Monday
    else:  # monthly
        start = day_start.replace(day=1)

    end = now
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return start.strftime(fmt), end.strftime(fmt)


def _since(days: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")


@router.get("/activity", response_model=ActivityResponse)
async def get_activity(
    request: Request,
    period: Period = Query("daily"),
    current_user: dict = Depends(get_current_user),
):
    """Activity metrics: calls, offers, scheduling, sourcing for the period."""
    db = get_db(request)
    service = AnalyticsService(db)
    start, end = _period_bounds(period)
    data = await service.get_activity(start, end)
    return ActivityResponse(period=period, period_start=start, period_end=end, **data)


@router.get("/funnel", response_model=FunnelResponse)
async def get_funnel(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(get_current_user),
):
    """Pipeline funnel: stage entries, conversions, agent funnel, speed metrics."""
    db = get_db(request)
    service = AnalyticsService(db)
    data = await service.get_funnel(_since(days))
    return FunnelResponse(days=days, **data)


@router.get("/sources", response_model=SourcesResponse)
async def get_sources(
    request: Request,
    days: int = Query(90, ge=1, le=365),
    current_user: dict = Depends(get_current_user),
):
    """Source ROI: lead volume, contact/offer/contract rates by lead_source."""
    db = get_db(request)
    service = AnalyticsService(db)
    sources = await service.get_sources(_since(days))
    return SourcesResponse(days=days, sources=sources)


@router.get("/operators", response_model=OperatorsResponse)
async def get_operators(
    request: Request,
    period: Period = Query("weekly"),
    current_user: dict = Depends(get_current_user),
):
    """Per-operator leaderboard: dials, conversations, follow-ups, offers, contracts."""
    db = get_db(request)
    service = AnalyticsService(db)
    start, end = _period_bounds(period)
    operators = await service.get_operators(start, end)
    return OperatorsResponse(period=period, period_start=start, period_end=end, operators=operators)
