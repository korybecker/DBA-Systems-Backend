"""
backend/markets/router.py

FastAPI router for Market Search Engine endpoints.
Based on SYSTEM_DESIGN.md.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from markets.schemas import MarketResponse, MarketListResponse
from leads.router import get_current_user


router = APIRouter(prefix="/api/markets", tags=["markets"])


@router.get(
    "",
    response_model=MarketListResponse,
    responses={
        401: {"description": "Unauthorized"},
    }
)
async def list_markets(
    request: Request,
    current_user: dict = Depends(get_current_user)
):
    """
    List all tracked markets.

    Per SYSTEM_DESIGN.md GET /api/markets.
    """
    from markets.service import MarketService

    service = MarketService(request.app.state.db)
    markets = await service.get_markets()

    return MarketListResponse(
        items=[MarketResponse(**m) for m in markets]
    )
