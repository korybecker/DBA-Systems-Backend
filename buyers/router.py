"""
backend/buyers/router.py

FastAPI router for the buyer-blaster module.

Thin HTTP layer: parses request bodies, delegates to BuyerService, maps
domain exceptions to RFC 7807 Problem Details. All SQL and business rules
live in buyers/service.py; the background email task lives in buyers/tasks.py.

Endpoints:
- POST   /api/buyers/signup        PUBLIC (main-website form), rate-limited
- GET    /api/buyers              ADMIN
- POST   /api/buyers              ADMIN
- PATCH  /api/buyers/{buyer_id}   ADMIN
- DELETE /api/buyers/{buyer_id}   ADMIN (soft-delete)
- POST   /api/buyers/blasts/{lead_id}   ADMIN -> 202 Accepted (task queue)
- GET    /api/buyers/blasts       ADMIN (blast history)
"""

from __future__ import annotations

import math

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, status
from fastapi.responses import Response

from buyers.schemas import (
    BlastHistoryItem,
    BlastHistoryResponse,
    BlastResponse,
    BlastTriggerRequest,
    BuyerCreateRequest,
    BuyerListResponse,
    BuyerResponse,
    BuyerSignupRequest,
    BuyerUpdateRequest,
)
from buyers.service import BuyerEmailTakenError, BuyerService
from core.deps import get_db, require_admin
from core.errors import problem as create_problem_detail
from core.ratelimit import rate_limit

router = APIRouter(prefix="/api/buyers", tags=["buyers"])


@router.post(
    "/signup",
    response_model=BuyerResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Public buyer self-registration (main website form)",
    description=(
        "Creates a buyer with their markets from the main website signup form. "
        "No auth required; rate-limited per IP. Shared-pool buyers (NULL org) "
        "receive blasts for every organization's leads."
    ),
)
async def signup_buyer(
    request: Request,
    data: BuyerSignupRequest,
    # P1-7: enrollment spam throttle — same policy as org signup.
    _limited: None = Depends(rate_limit("buyer-signup", 5, 60)),
):
    """
    POST /api/buyers/signup

    Public endpoint (no auth) used by the drivenbyassets.com buyer form.
    Responds 201 with the created buyer, or 409 (RFC 7807) when the email is
    already registered (single generic message — no enumeration).
    """
    service = BuyerService(get_db(request))
    try:
        buyer = await service.create_buyer(
            full_name=data.full_name,
            phone=data.phone,
            email=data.email,
            markets=[m.model_dump() for m in data.markets],
            source="public_form",
            organization_id=None,
        )
    except BuyerEmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="Duplicate Resource",
                detail="A buyer with this email already exists.",
                instance=request.url.path,
            ),
        )

    return BuyerResponse(**buyer)


@router.get(
    "",
    response_model=BuyerListResponse,
    summary="List buyers (admin)",
)
async def list_buyers(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/buyers

    Admin-only paginated list of active buyers, each with their markets.
    """
    service = BuyerService(get_db(request))
    buyers, total = await service.list_buyers(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
    )
    pages = math.ceil(total / per_page) if total > 0 else 0
    return BuyerListResponse(
        items=[BuyerResponse(**b) for b in buyers],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.post(
    "",
    response_model=BuyerResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Add a buyer manually (admin)",
)
async def create_buyer(
    request: Request,
    data: BuyerCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/buyers

    Admin-only manual buyer creation (source='manual').
    """
    service = BuyerService(get_db(request))
    try:
        buyer = await service.create_buyer(
            full_name=data.full_name,
            phone=data.phone,
            email=data.email,
            markets=[m.model_dump() for m in data.markets],
            source="manual",
            organization_id=current_user.get("organization_id"),
        )
    except BuyerEmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="Duplicate Resource",
                detail="A buyer with this email already exists.",
                instance=request.url.path,
            ),
        )

    return BuyerResponse(**buyer)


@router.post(
    "/blasts/{lead_id}",
    response_model=BlastResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Trigger a buyer blast for a lead (admin)",
    description=(
        "Queues a buyer blast for a lead and returns 202 Accepted — the emails "
        "are sent by the in-app BackgroundTask after the response. Default "
        "idempotency: a lead with a pending/in_progress blast gets the existing "
        "blast back. force=true bypasses the gate for genuine resends."
    ),
)
async def trigger_blast(
    request: Request,
    lead_id: str,
    data: BlastTriggerRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/buyers/blasts/{lead_id}

    Admin-only manual blast trigger (task-queue pattern). Returns 202 Accepted
    with the blast row; the background task sends the emails.
    """
    service = BuyerService(get_db(request))
    blast = await service.enqueue_blast(
        lead_id,
        organization_id=current_user.get("organization_id"),
        force=data.force,
        background_tasks=background_tasks,
    )
    if blast is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Lead with id '{lead_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BlastResponse(**blast)


@router.get(
    "/blasts",
    response_model=BlastHistoryResponse,
    summary="Buyer blast history (admin)",
)
async def list_blasts(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/buyers/blasts

    Admin-only paginated blast history (newest first) with the lead address
    joined, plus per-blast status and recipient/sent counts.
    """
    service = BuyerService(get_db(request))
    blasts, total = await service.list_blasts(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
    )
    pages = math.ceil(total / per_page) if total > 0 else 0
    return BlastHistoryResponse(
        items=[BlastHistoryItem(**b) for b in blasts],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.patch(
    "/{buyer_id}",
    response_model=BuyerResponse,
    summary="Update a buyer (admin)",
)
async def update_buyer(
    request: Request,
    buyer_id: str,
    data: BuyerUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/buyers/{buyer_id}

    Admin-only update of contact fields and/or markets. 404 RFC 7807 when the
    buyer does not exist.
    """
    service = BuyerService(get_db(request))

    fields = data.model_dump(exclude_unset=True)
    if "markets" in fields:
        fields["markets"] = [m.model_dump() for m in data.markets]

    buyer = await service.update_buyer(
        buyer_id,
        fields,
        organization_id=current_user.get("organization_id"),
    )
    if buyer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return BuyerResponse(**buyer)


@router.delete(
    "/{buyer_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete a buyer (admin)",
)
async def delete_buyer(
    request: Request,
    buyer_id: str,
    current_user: dict = Depends(require_admin),
):
    """
    DELETE /api/buyers/{buyer_id}

    Admin-only soft-delete (deleted_at stamp; the row and its markets remain
    for restore-on-resubscription). 404 RFC 7807 when missing.
    """
    service = BuyerService(get_db(request))
    deleted = await service.soft_delete_buyer(
        buyer_id, organization_id=current_user.get("organization_id")
    )
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Buyer with id '{buyer_id}' does not exist.",
                instance=request.url.path,
            ),
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
