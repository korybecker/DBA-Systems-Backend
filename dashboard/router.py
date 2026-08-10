"""
backend/dashboard/router.py

FastAPI router for dashboard endpoints.

Based on SYSTEM_DESIGN.md contracts:
- GET /api/dashboard/daily-offers (deprecated — use GET /api/dashboard/metrics)
- GET /api/dashboard/metrics       (v2 — aggregated time-series metrics)

Thin HTTP layer: all queries and time-window math live in
dashboard/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from core.deps import get_db, get_current_user
from dashboard.schemas import DailyOffersResponse, MetricsResponse
from dashboard.service import DashboardService


router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])


@router.get("/daily-offers")
async def get_daily_offers(request: Request, current_user: dict = Depends(get_current_user)):
    """
    GET /api/dashboard/daily-offers (DEPRECATED — use GET /api/dashboard/metrics)

    Protected endpoint requiring JWT authentication.
    """
    service = DashboardService(get_db(request))
    data = await service.get_daily_offers(organization_id=current_user.get("organization_id"))
    return DailyOffersResponse(**data)


@router.get("/metrics")
async def get_metrics(request: Request, current_user: dict = Depends(get_current_user)):
    """
    GET /api/dashboard/metrics

    Protected endpoint requiring JWT authentication.
    Aggregated daily/monthly/yearly offer and contract counts.
    """
    service = DashboardService(get_db(request))
    data = await service.get_metrics(organization_id=current_user.get("organization_id"))
    return MetricsResponse(**data)
