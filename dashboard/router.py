"""
backend/dashboard/router.py

FastAPI router for dashboard endpoints.

Based on SYSTEM_DESIGN.md contracts:
- GET /api/dashboard/daily-offers (deprecated — use GET /api/dashboard/metrics)
- GET /api/dashboard/metrics       (v2 — aggregated time-series metrics)
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from fastapi import APIRouter, Depends, HTTPException, Request, status
import asyncpg

from auth.service import AuthService
from dashboard.schemas import DailyOffersResponse, MetricsResponse, MetricsSubgroup, TimeBucket


router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])


def get_db(request: Request) -> asyncpg.Connection:
    """Get database connection from app state."""
    return request.app.state.db


def get_current_user(request: Request) -> dict:
    """
    Dependency that validates JWT token and returns the current user.
    Raises 401 if token is missing, invalid, or expired.
    """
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


@router.get("/daily-offers")
async def get_daily_offers(request: Request, current_user: dict = Depends(get_current_user)):
    """
    GET /api/dashboard/daily-offers (DEPRECATED — use GET /api/dashboard/metrics)
    
    Protected endpoint requiring JWT authentication.
    """
    db = get_db(request)
    
    now_utc = datetime.now(timezone.utc)
    day_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = day_start + timedelta(days=1)
    
    day_start_str = day_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    day_end_str = day_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    row = await db.fetchrow(
        """
        SELECT COUNT(*) as count
        FROM leads
        WHERE offer_submitted_at >= $1 AND offer_submitted_at < $2
        """,
        day_start_str, day_end_str
    )
    count = row["count"] if row else 0
    
    target = 15
    progress_percent = min(max((count / target) * 100, 0), 100)
    reset_at = day_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    return DailyOffersResponse(
        count=count,
        target=target,
        reset_at=reset_at,
        progress_percent=progress_percent
    )


def _make_bucket(count: int, target: int) -> TimeBucket:
    """Create a TimeBucket with computed progress_percent."""
    progress_percent = min(max((count / target) * 100, 0), 100) if target > 0 else 0.0
    return TimeBucket(count=count, target=target, progress_percent=progress_percent)


@router.get("/metrics")
async def get_metrics(request: Request, current_user: dict = Depends(get_current_user)):
    db = get_db(request)
    
    now_utc = datetime.now(timezone.utc)
    
    day_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = day_start + timedelta(days=1)
    
    month_start = now_utc.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if month_start.month == 12:
        month_end = month_start.replace(year=month_start.year + 1, month=1)
    else:
        month_end = month_start.replace(month=month_start.month + 1)
    
    year_start = now_utc.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    year_end = year_start.replace(year=year_start.year + 1)
    
    day_start_str = day_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    day_end_str = day_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    month_start_str = month_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    month_end_str = month_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    year_start_str = year_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    year_end_str = year_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    row = await db.fetchrow(
        """
        SELECT
            COALESCE(SUM(CASE WHEN offer_submitted_at >= $1 AND offer_submitted_at < $2 THEN 1 ELSE 0 END), 0) AS offers_daily,
            COALESCE(SUM(CASE WHEN offer_submitted_at >= $3 AND offer_submitted_at < $4 THEN 1 ELSE 0 END), 0) AS offers_monthly,
            COALESCE(SUM(CASE WHEN offer_submitted_at >= $5 AND offer_submitted_at < $6 THEN 1 ELSE 0 END), 0) AS offers_yearly,
            COALESCE(SUM(CASE WHEN contract_signed_at >= $7 AND contract_signed_at < $8 THEN 1 ELSE 0 END), 0) AS contracts_daily,
            COALESCE(SUM(CASE WHEN contract_signed_at >= $9 AND contract_signed_at < $10 THEN 1 ELSE 0 END), 0) AS contracts_monthly,
            COALESCE(SUM(CASE WHEN contract_signed_at >= $11 AND contract_signed_at < $12 THEN 1 ELSE 0 END), 0) AS contracts_yearly
        FROM leads
        WHERE deleted_at IS NULL
        """,
        day_start_str, day_end_str,
        month_start_str, month_end_str,
        year_start_str, year_end_str,
        day_start_str, day_end_str,
        month_start_str, month_end_str,
        year_start_str, year_end_str,
    )
    
    offers_daily = row["offers_daily"] if row else 0
    offers_monthly = row["offers_monthly"] if row else 0
    offers_yearly = row["offers_yearly"] if row else 0
    contracts_daily = row["contracts_daily"] if row else 0
    contracts_monthly = row["contracts_monthly"] if row else 0
    contracts_yearly = row["contracts_yearly"] if row else 0
    
    offers = MetricsSubgroup(
        daily=_make_bucket(offers_daily, 15),
        monthly=_make_bucket(offers_monthly, 300),
        yearly=_make_bucket(offers_yearly, 3600),
    )
    contracts = MetricsSubgroup(
        daily=_make_bucket(contracts_daily, 15),
        monthly=_make_bucket(contracts_monthly, 300),
        yearly=_make_bucket(contracts_yearly, 3600),
    )
    
    reset_at = day_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    return MetricsResponse(offers=offers, contracts=contracts, reset_at=reset_at)