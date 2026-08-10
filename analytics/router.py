"""
backend/analytics/router.py

FastAPI router for analytics & KPI endpoints.

- GET /api/analytics/activity?period=daily|weekly|monthly
- GET /api/analytics/funnel?days=30
- GET /api/analytics/sources?days=90
- GET /api/analytics/operators?period=daily|weekly|monthly

All endpoints require JWT authentication. Thin HTTP layer: all queries and
period math live in analytics/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Query

from core.deps import get_db, get_current_user
from analytics.schemas import (
    ActivityResponse,
    FunnelResponse,
    SourcesResponse,
    OperatorsResponse,
)
from analytics.service import AnalyticsService, Period


router = APIRouter(prefix="/api/analytics", tags=["analytics"])


@router.get("/activity", response_model=ActivityResponse)
async def get_activity(
    request: Request,
    period: Period = Query("daily"),
    current_user: dict = Depends(get_current_user),
):
    """Activity metrics: calls, offers, scheduling, sourcing for the period."""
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
    """Source ROI: lead volume, contact/offer/contract rates by lead_source."""
    service = AnalyticsService(get_db(request))
    sources = await service.get_sources_last_days(
        days, organization_id=current_user.get("organization_id")
    )
    return SourcesResponse(days=days, sources=sources)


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
