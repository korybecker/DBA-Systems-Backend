"""
backend/prospects/router.py

FastAPI router for prospects endpoints.

Based on SYSTEM_DESIGN.md:
- GET /api/prospects/lists (Protected)
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Request
import asyncpg

from prospects.schemas import CampaignListResponse
from prospects.service import ProspectService


router = APIRouter(prefix="/api/prospects", tags=["prospects"])


def get_db(request: Request) -> asyncpg.Connection:
    """Get database connection from app state."""
    return request.app.state.db


def get_current_user(request: Request) -> dict:
    """
    Dependency that validates JWT token and returns the current user.
    Reuses the same logic as leads/router.py to maintain consistency.
    """
    from leads.router import get_current_user as _auth
    return _auth(request)


@router.get(
    "/lists",
    response_model=list[CampaignListResponse],
    summary="List all campaign lists",
    description="Returns all campaign lists ordered by created_at DESC.",
)
async def list_campaign_lists(
    request: Request,
    list_type: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/prospects/lists

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 2.5:
    - Returns all campaign_lists records
    - Ordered by created_at DESC
    - Each item has: id, name, created_at
    """
    db = get_db(request)
    service = ProspectService(db)

    lists = await service.get_campaign_lists(list_type=list_type)

    return [CampaignListResponse(**lst) for lst in lists]
