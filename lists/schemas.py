"""
backend/lists/schemas.py

Pydantic V2 models for the list claiming and creation endpoints.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator


class CreateListRequest(BaseModel):
    """Body for POST /api/lists (operator-created custom campaign list)."""

    name: str = Field(
        ...,
        min_length=1,
        max_length=200,
        description="Display name for the campaign list",
    )
    list_type: Literal["AGENT", "PROSPECT", "BUYER"] = Field(
        "AGENT",
        description="Entity family the list holds (AGENT, PROSPECT, BUYER)",
    )

    @field_validator("name")
    @classmethod
    def _normalize_name(cls, value: str) -> str:
        # Collapse whitespace so "  My  List " and "My List" are the same list
        # name — the duplicate check compares the stored value case-insensitively.
        name = " ".join(str(value or "").split())
        if not name:
            raise ValueError("name must not be blank")
        return name


class CreateListResponse(BaseModel):
    """Response for a newly created campaign list."""

    id: str
    name: str
    list_type: str
    created_at: str


class ClaimStateResponse(BaseModel):
    """Claim state for a single campaign list after a claim/release action."""
    list_id: str
    list_name: str
    claimed_by_user_id: Optional[str] = None
    claimed_by_name: Optional[str] = None
    claimed_at: Optional[str] = None
    message: str


class DeleteListResponse(BaseModel):
    """Result of deleting a campaign list and trashing its members."""
    list_id: str
    list_name: str
    trashed_prospects: int
    trashed_agents: int
    message: str
