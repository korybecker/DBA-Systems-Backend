"""
backend/dashboard/service.py

Dashboard metrics service.
Owns all SQL and time-window math for the dashboard endpoints;
routers only map the returned dicts onto response schemas.

All timestamps are ISO-8601 TEXT in the database, so window bounds are
computed in Python and passed as strings (lexicographic comparison is
correct for the format used).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import asyncpg

# Offer/contract targets per time window
DAILY_TARGET = 15
MONTHLY_TARGET = 300
YEARLY_TARGET = 3600

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _make_bucket(count: int, target: int) -> dict:
    """Create a time-bucket dict with computed progress_percent."""
    progress_percent = min(max((count / target) * 100, 0), 100) if target > 0 else 0.0
    return {"count": count, "target": target, "progress_percent": progress_percent}


class DashboardService:
    """Service class for dashboard metric queries."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_daily_offers(self, organization_id: str | None = None) -> dict:
        """
        Today's offer count against the daily target.

        Returns a dict matching DailyOffersResponse:
        count, target, reset_at, progress_percent.
        """
        now_utc = datetime.now(timezone.utc)
        day_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = day_start + timedelta(days=1)

        day_start_str = day_start.strftime(_TS_FMT)
        day_end_str = day_end.strftime(_TS_FMT)

        # P1-5: tenant scope
        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [day_start_str, day_end_str, organization_id] if organization_id else [day_start_str, day_end_str]

        row = await self.db.fetchrow(
            f"""
            SELECT COUNT(*) as count
            FROM leads
            WHERE offer_submitted_at >= $1 AND offer_submitted_at < $2
              AND deleted_at IS NULL{org_clause}
            """,
            *params
        )
        count = row["count"] if row else 0

        target = DAILY_TARGET
        progress_percent = min(max((count / target) * 100, 0), 100)

        return {
            "count": count,
            "target": target,
            "reset_at": day_end.strftime(_TS_FMT),
            "progress_percent": progress_percent,
        }

    async def get_metrics(self, organization_id: str | None = None) -> dict:
        """
        Aggregated daily/monthly/yearly offer and contract counts.

        Returns a dict matching MetricsResponse (nested buckets coerce into
        the MetricsSubgroup/TimeBucket schemas):
        offers, contracts, reset_at.
        """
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

        day_start_str = day_start.strftime(_TS_FMT)
        day_end_str = day_end.strftime(_TS_FMT)
        month_start_str = month_start.strftime(_TS_FMT)
        month_end_str = month_end.strftime(_TS_FMT)
        year_start_str = year_start.strftime(_TS_FMT)
        year_end_str = year_end.strftime(_TS_FMT)

        # P1-5: tenant scope (org rides as $13 after the twelve window bounds)
        org_clause = " AND organization_id = $13" if organization_id else ""
        params: list = [
            day_start_str, day_end_str,
            month_start_str, month_end_str,
            year_start_str, year_end_str,
            day_start_str, day_end_str,
            month_start_str, month_end_str,
            year_start_str, year_end_str,
        ]
        if organization_id:
            params.append(organization_id)

        row = await self.db.fetchrow(
            f"""
            SELECT
                COALESCE(SUM(CASE WHEN offer_submitted_at >= $1 AND offer_submitted_at < $2 THEN 1 ELSE 0 END), 0) AS offers_daily,
                COALESCE(SUM(CASE WHEN offer_submitted_at >= $3 AND offer_submitted_at < $4 THEN 1 ELSE 0 END), 0) AS offers_monthly,
                COALESCE(SUM(CASE WHEN offer_submitted_at >= $5 AND offer_submitted_at < $6 THEN 1 ELSE 0 END), 0) AS offers_yearly,
                COALESCE(SUM(CASE WHEN contract_signed_at >= $7 AND contract_signed_at < $8 THEN 1 ELSE 0 END), 0) AS contracts_daily,
                COALESCE(SUM(CASE WHEN contract_signed_at >= $9 AND contract_signed_at < $10 THEN 1 ELSE 0 END), 0) AS contracts_monthly,
                COALESCE(SUM(CASE WHEN contract_signed_at >= $11 AND contract_signed_at < $12 THEN 1 ELSE 0 END), 0) AS contracts_yearly
            FROM leads
            WHERE deleted_at IS NULL{org_clause}
            """,
            *params
        )

        offers_daily = row["offers_daily"] if row else 0
        offers_monthly = row["offers_monthly"] if row else 0
        offers_yearly = row["offers_yearly"] if row else 0
        contracts_daily = row["contracts_daily"] if row else 0
        contracts_monthly = row["contracts_monthly"] if row else 0
        contracts_yearly = row["contracts_yearly"] if row else 0

        return {
            "offers": {
                "daily": _make_bucket(offers_daily, DAILY_TARGET),
                "monthly": _make_bucket(offers_monthly, MONTHLY_TARGET),
                "yearly": _make_bucket(offers_yearly, YEARLY_TARGET),
            },
            "contracts": {
                "daily": _make_bucket(contracts_daily, DAILY_TARGET),
                "monthly": _make_bucket(contracts_monthly, MONTHLY_TARGET),
                "yearly": _make_bucket(contracts_yearly, YEARLY_TARGET),
            },
            "reset_at": day_end.strftime(_TS_FMT),
        }
