"""
backend/deals/router.py

FastAPI router for Phase 4D practical deal lifecycle and buyer engagement
workflow. All routes require authentication, organization scope, deal-domain
(prospect or buyer) access, and the Phase 4 feature flag.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from core.deps import (
    get_current_user,
    get_db,
    has_buyer_access,
    has_prospect_access,
)
from core.errors import ERROR_BASE, problem
from core.phase4 import require_phase4
from deals.schemas import (
    BuyerEngagementCreateRequest,
    BuyerEngagementUpdateRequest,
    DealUpdateRequest,
    EmailReplyCreateRequest,
)
from deals.service import (
    DealNotFoundError,
    DealService,
    DealValidationError,
)

router = APIRouter(
    prefix="/api/deals",
    tags=["deals"],
    dependencies=[Depends(require_phase4)],
)


def _require_deal_access(request: Request, current_user: dict) -> str:
    if current_user.get("role") == "admin":
        org = current_user.get("organization_id")
        if not org:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden",
                               "Organization context is required.", request.url.path),
            )
        return org
    if not (has_prospect_access(current_user) or has_buyer_access(current_user)):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(
                403, f"{ERROR_BASE}/forbidden", "Forbidden",
                "Deal workflow requires prospect or buyer access.", request.url.path,
            ),
        )
    org = current_user.get("organization_id")
    if not org:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden",
                           "Organization context is required.", request.url.path),
        )
    return org


def _http_error(exc: Exception, path: str) -> HTTPException:
    if isinstance(exc, DealNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=problem(404, f"{ERROR_BASE}/not-found", "Not Found", str(exc), path),
        )
    if isinstance(exc, DealValidationError):
        return HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), path),
        )
    return HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=problem(400, f"{ERROR_BASE}/bad-request", "Bad Request", str(exc), path),
    )


@router.get("", response_model=dict)
async def list_deals(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    stage: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.list_deals(org, page=page, per_page=per_page, stage=stage)
    except DealValidationError as exc:
        raise _http_error(exc, request.url.path)


@router.get("/buyers", response_model=dict)
async def search_deal_buyers(
    request: Request,
    search: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    items = await service.list_buyer_options(org, search=search)
    return {"items": items}


@router.get("/by-lead/{lead_id}", response_model=dict)
async def get_deal_by_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.get_deal_by_lead(org, lead_id)
    except DealNotFoundError as exc:
        raise _http_error(exc, request.url.path)


@router.patch("/by-lead/{lead_id}", response_model=dict)
async def update_deal_by_lead(
    request: Request,
    lead_id: str,
    data: DealUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.upsert_deal(
            org, lead_id, data, current_user.get("operator_id")
        )
    except (DealNotFoundError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/by-lead/{lead_id}/engagements", response_model=dict, status_code=201)
async def create_buyer_engagement(
    request: Request,
    lead_id: str,
    data: BuyerEngagementCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.create_engagement(
            org, lead_id, data, current_user.get("operator_id")
        )
    except (DealNotFoundError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.patch("/engagements/{engagement_id}", response_model=dict)
async def update_buyer_engagement(
    request: Request,
    engagement_id: str,
    data: BuyerEngagementUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.update_engagement(
            org, engagement_id, data, current_user.get("operator_id")
        )
    except (DealNotFoundError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/by-lead/{lead_id}/email-replies", response_model=dict, status_code=201)
async def record_buyer_email_reply(
    request: Request,
    lead_id: str,
    data: EmailReplyCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_deal_access(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.record_email_reply(
            org, lead_id, data, current_user.get("operator_id")
        )
    except (DealNotFoundError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)
