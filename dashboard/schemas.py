"""
backend/dashboard/schemas.py

Pydantic V2 models for dashboard endpoints.

Based on SYSTEM_DESIGN.md contracts:
- GET /api/dashboard/metrics  (v2 — replaces GET /api/dashboard/daily-offers)
"""

from __future__ import annotations

from pydantic import BaseModel


class DailyOffersResponse(BaseModel):
    """
    Response model for GET /api/dashboard/daily-offers (deprecated).

    Per SYSTEM_DESIGN.md Section 3.8:
    - count: leads with offer_submitted_at in current UTC calendar day
    - target: always 15
    - reset_at: ISO 8601 UTC timestamp of next midnight
    - progress_percent: (count / target) * 100, floored at 0, capped at 100
    """
    count: int
    target: int
    reset_at: str
    progress_percent: float


class TimeBucket(BaseModel):
    """
    A single time-bucketed metric with count, target, and progress.

    Used for daily/monthly/yearly windows for both offers and contracts.
    """
    count: int
    target: int
    progress_percent: float


class MetricsSubgroup(BaseModel):
    """
    Subgroup of metrics for one type (offers or contracts).
    Contains daily, monthly, and yearly TimeBuckets.
    """
    daily: TimeBucket
    monthly: TimeBucket
    yearly: TimeBucket


class MetricsResponse(BaseModel):
    """
    Response model for GET /api/dashboard/metrics.

    Aggregates daily, monthly, and yearly counts for both Offers
    and Contracts in a single optimized query response.
    """
    offers: MetricsSubgroup
    contracts: MetricsSubgroup
    reset_at: str
