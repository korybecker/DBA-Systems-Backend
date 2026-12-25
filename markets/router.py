"""
backend/markets/router.py

FastAPI router for Market Search Engine endpoints.
Based on SYSTEM_DESIGN.md.

Thin HTTP layer: all database operations live in markets/service.py.

Endpoints:
- GET    /api/markets              any authenticated operator (search/filter)
- POST   /api/markets              ADMIN
- PATCH  /api/markets/{market_id}  ADMIN
- DELETE /api/markets/{market_id}  ADMIN (soft-delete)
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import Response

from core.deps import get_current_user, get_db, require_admin
from core.errors import problem as create_problem_detail
from markets.schemas import (
    MarketCreateRequest,
    MarketListResponse,
    MarketResponse,
    MarketUpdateRequest,
)
from markets.service import MarketService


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
    service = MarketService(get_db(request))
    markets = await service.get_markets(organization_id=current_user.get("organization_id"))

    return MarketListResponse(
        items=[MarketResponse(**m) for m in markets]
    )


@router.post(
    "",
    response_model=MarketResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a tracked market (admin)",
)
async def create_market(
    request: Request,
    data: MarketCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/markets

    Admin-only market creation. New markets default to inactive unless
    `is_active` is set, so the Market Search quick-select stays curated.
    """
    service = MarketService(get_db(request))
    market = await service.create_market(
        city=data.city,
        state=data.state,
        median_price=data.median_price,
        is_active=data.is_active,
        platform_config=data.platform_config,
        organization_id=current_user.get("organization_id"),
    )
    return MarketResponse(**market)


@router.patch(
    "/{market_id}",
    response_model=MarketResponse,
    summary="Update a tracked market (admin)",
)
async def update_market(
    request: Request,
    market_id: str,
    data: MarketUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/markets/{market_id}

    Admin-only partial update (city / state / median_price / is_active).
    404 RFC 7807 when the market does not exist.
    """
    service = MarketService(get_db(request))
    market = await service.update_market(
        market_id, data.model_dump(exclude_unset=True)
    )
    if market is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Market with id '{market_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return MarketResponse(**market)


@router.delete(
    "/{market_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete a tracked market (admin)",
)
async def delete_market(
    request: Request,
    market_id: str,
    current_user: dict = Depends(require_admin),
):
    """
    DELETE /api/markets/{market_id}

    Admin-only soft-delete (deleted_at stamp). 404 RFC 7807 when missing.
    """
    service = MarketService(get_db(request))
    deleted = await service.soft_delete_market(market_id)
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Market with id '{market_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
