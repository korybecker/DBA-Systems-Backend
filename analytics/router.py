"""
backend/analytics/router.py

FastAPI router for analytics & KPI endpoints.

- GET /api/analytics/activity?period=daily|weekly|monthly|yearly|all
- GET /api/analytics/funnel?period=monthly
- GET /api/analytics/sources?period=monthly
- GET /api/analytics/operators?period=daily|weekly|monthly|yearly|all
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
    OutcomeMetricsResponse,
    TeamMetricsResponse,
    MessagesMetricsResponse,
)
from analytics.messages import MessageMetricsService
from analytics.outcomes import OutcomeMetricsService
from analytics.service import AnalyticsService, Period, period_bounds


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
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Pipeline funnel: stage entries, lane conversions, agent funnel, speed.

    Every section uses the same period selector (today / this week / this month
    / this year / all time), so the numbers line up across the page."""
    service = AnalyticsService(get_db(request))
    data = await service.get_funnel_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return FunnelResponse(**data)


@router.get("/sources", response_model=SourcesResponse)
async def get_sources(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Source performance split by population: sellers, listings, and buyers, plus the
    agent-source table."""
    service = AnalyticsService(get_db(request))
    data = await service.get_sources_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return SourcesResponse(**data)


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


@router.get("/outcomes", response_model=OutcomeMetricsResponse)
async def get_outcome_metrics(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Phase 2D foundational outcome metrics with employee, ownership,
    contact-type, and responsibility attribution (no dashboard redesign)."""
    start, end = period_bounds(period)
    service = OutcomeMetricsService(get_db(request))
    data = await service.get_outcome_metrics(
        start, end, organization_id=current_user.get("organization_id")
    )
    return OutcomeMetricsResponse(**data)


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


@router.get("/messages", response_model=MessagesMetricsResponse)
async def get_messages_metrics(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Phase 2E foundational SMS metrics: activity/responsiveness/relationship/
    business/safety attribution with documented definitions and denominators."""
    service = MessageMetricsService(get_db(request))
    data = await service.get_messages_metrics(
        period, organization_id=current_user.get("organization_id")
    )
    return MessagesMetricsResponse(**data)
