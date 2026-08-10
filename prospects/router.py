"""
backend/prospects/router.py

FastAPI router for prospects endpoints.

Based on SYSTEM_DESIGN.md:
- GET /api/prospects/lists (Protected)

Thin HTTP layer: all database operations live in prospects/service.py.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Request

from core.deps import get_db, get_current_user
from prospects.schemas import CampaignListResponse
from prospects.service import ProspectService


router = APIRouter(prefix="/api/prospects", tags=["prospects"])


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
    service = ProspectService(get_db(request))
    lists = await service.get_campaign_lists(
        list_type=list_type,
        organization_id=current_user.get("organization_id"),
    )

    return [CampaignListResponse(**lst) for lst in lists]
