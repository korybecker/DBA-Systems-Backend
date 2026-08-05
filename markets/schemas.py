"""
backend/markets/schemas.py

Pydantic models for Market Search Engine endpoints.
Based on SYSTEM_DESIGN.md.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class MarketResponse(BaseModel):
    """Response model for a single market record."""

    model_config = ConfigDict(from_attributes=True)

    id: str
    city: str
    state: str
    median_price: int
    is_active: bool


class MarketListResponse(BaseModel):
    """Response model for GET /api/markets."""

    items: list[MarketResponse]
