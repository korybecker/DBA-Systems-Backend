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

from core.deps import get_db, require_admin
from dashboard.schemas import DailyOffersResponse, MetricsResponse
from dashboard.service import DashboardService


router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])


@router.get("/daily-offers")
async def get_daily_offers(request: Request, current_user: dict = Depends(require_admin)):
    """
    GET /api/dashboard/daily-offers (DEPRECATED — use Phase 4 Performance).

    Legacy org-wide target counter retained for administrator compatibility.
    """
    service = DashboardService(get_db(request))
    data = await service.get_daily_offers(organization_id=current_user.get("organization_id"))
    return DailyOffersResponse(**data)


@router.get("/metrics")
async def get_metrics(request: Request, current_user: dict = Depends(require_admin)):
    """
    GET /api/dashboard/metrics

    Legacy organization-wide offer/contract counters. Phase 4 dashboards use
    the role-scoped Performance endpoint instead; this endpoint is admin-only.
    """
    service = DashboardService(get_db(request))
    data = await service.get_metrics(organization_id=current_user.get("organization_id"))
    return MetricsResponse(**data)
