"""
backend/analytics/router.py

FastAPI router for analytics & KPI endpoints.

- GET /api/analytics/activity?period=daily|weekly|monthly|yearly
- GET /api/analytics/funnel?days=30
- GET /api/analytics/sources?days=90
- GET /api/analytics/operators?period=daily|weekly|monthly|yearly
- GET /api/analytics/team?days=30   (admin/manager team-performance leaderboard)

All endpoints require JWT authentication. Thin HTTP layer: all queries and
period math live in analytics/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Query

from core.deps import get_db, get_current_user, get_scoped_operator_ids, require_manager_or_admin
from analytics.schemas import (
    ActivityResponse,
    FunnelResponse,
    SourcesResponse,
    OperatorsResponse,
    TeamMetricsResponse,
)
from analytics.service import AnalyticsService, Period


router = APIRouter(prefix="/api/analytics", tags=["analytics"])


@router.get("/activity", response_model=ActivityResponse)
async def get_activity(
    request: Request,
    period: Period = Query("daily"),
    current_user: dict = Depends(get_current_user),
):
    """Activity metrics: calls, offers, scheduling, sourcing for the period
    (daily|weekly|monthly|yearly)."""
    service = AnalyticsService(get_db(request))
    data = await service.get_activity_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return ActivityResponse(period=period, **data)


@router.get("/funnel", response_model=FunnelResponse)
async def get_funnel(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(get_current_user),
):
    """Pipeline funnel: stage entries, conversions, agent funnel, speed metrics."""
    service = AnalyticsService(get_db(request))
    data = await service.get_funnel_last_days(
        days, organization_id=current_user.get("organization_id")
    )
    return FunnelResponse(days=days, **data)


@router.get("/sources", response_model=SourcesResponse)
async def get_sources(
    request: Request,
    days: int = Query(90, ge=1, le=365),
    current_user: dict = Depends(get_current_user),
):
    """Source ROI: prospect rates by lead_source, agent rates by source."""
    service = AnalyticsService(get_db(request))
    data = await service.get_sources_last_days(
        days, organization_id=current_user.get("organization_id")
    )
    return SourcesResponse(days=days, **data)


@router.get("/operators", response_model=OperatorsResponse)
async def get_operators(
    request: Request,
    period: Period = Query("weekly"),
    current_user: dict = Depends(get_current_user),
):
    """Per-operator leaderboard: dials, conversations, follow-ups, offers, contracts."""
    service = AnalyticsService(get_db(request))
    data = await service.get_operators_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return OperatorsResponse(period=period, **data)


@router.get("/team", response_model=TeamMetricsResponse)
async def get_team(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(require_manager_or_admin),
):
    """
    GET /api/analytics/team

    Manager/admin team-performance leaderboard over the last `days` days.
    Respects get_scoped_operator_ids: managers see themselves + direct
    reports, admins see every operator in the organization. Returns
    per-operator dials, talk time, leads claimed, and leads converted.
    """
    db = get_db(request)
    service = AnalyticsService(db)
    operator_ids = await get_scoped_operator_ids(current_user, db)
    data = await service.get_team_last_days(
        days,
        organization_id=current_user.get("organization_id"),
        operator_ids=operator_ids,
    )
    return TeamMetricsResponse(days=days, **data)
