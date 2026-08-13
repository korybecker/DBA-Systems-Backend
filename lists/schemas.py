"""
backend/lists/schemas.py

Pydantic V2 models for the list claiming endpoints.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel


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
