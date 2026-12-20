"""
backend/markets/schemas.py

Pydantic models for Market Search Engine endpoints.
Based on SYSTEM_DESIGN.md.

Covers the read model plus the admin CRUD payloads used by the market editor
(reachable from the Market Search modal on the Agents page).
"""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

from markets.geography import normalize_city as _normalize_city
from markets.geography import normalize_state as _normalize_state

# 2-letter US state abbreviations, normalized to uppercase on write.
VALID_STATE_PATTERN = r"^[A-Z]{2}$"


class MarketSelection(BaseModel):
    """An explicit investment-market selection (city may be NULL = whole state)."""

    city: Optional[str] = Field(None, max_length=120, description="City name; omit for whole-state coverage")
    state: str = Field(..., min_length=2, max_length=2, description="2-letter US state abbreviation")

    @field_validator("state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        normalized = _normalize_state(v)
        if normalized is None:
            raise ValueError("state must be a 2-letter US abbreviation")
        return normalized

    @field_validator("city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_city(v)


class MarketResponse(BaseModel):
    """Response model for a single market record."""

    model_config = ConfigDict(from_attributes=True)

    id: str
    city: str
    state: str
    median_price: int
    is_active: bool
    platform_config: Optional[dict[str, Any]] = None


class MarketCreateRequest(BaseModel):
    """Admin create payload for a tracked market."""

    city: str = Field(..., min_length=1, max_length=100, description="City name")
    state: str = Field(..., min_length=2, max_length=2, description="2-letter US state abbreviation")
    median_price: int = Field(
        ..., ge=0, description="Median home price in integer cents (Zillow search ceiling)"
    )
    is_active: bool = Field(False, description="Whether the market appears in Market Search quick-select")
    platform_config: Optional[dict[str, Any]] = Field(
        None,
        description="Per-platform saved search URLs / Redfin region IDs (JSON object)",
    )

    @field_validator("state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        """Strip whitespace and uppercase so 'tn' / 'TN' / ' Tn ' all become 'TN'."""
        if v is None:
            return None
        return str(v).strip().upper()

    @field_validator("city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        """Trim surrounding whitespace (a blank city is rejected by min_length)."""
        if v is None:
            return None
        return str(v).strip()


class MarketUpdateRequest(BaseModel):
    """Admin PATCH payload — every field optional (exclude_unset semantics)."""

    city: Optional[str] = Field(None, min_length=1, max_length=100)
    state: Optional[str] = Field(None, min_length=2, max_length=2)
    median_price: Optional[int] = Field(None, ge=0)
    is_active: Optional[bool] = None
    platform_config: Optional[dict[str, Any]] = None

    @field_validator("state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip().upper()

    @field_validator("city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip()


class MarketListResponse(BaseModel):
    """Response model for GET /api/markets."""

    items: list[MarketResponse]
