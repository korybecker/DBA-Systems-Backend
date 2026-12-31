"""
backend/deals/router.py

FastAPI router for Phase 4D corrected deal lifecycle, buyer engagement,
receipt ledger and verified email reply workflow. Authentication + organization
+ explicit deal permissions (core role/domain/team scope) are enforced in the
service via deals.permissions; responsibility presets are never permissions.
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
from core.feature_flags import phase5e_enabled
from core.phase4 import require_phase4
from deals.permissions import DealForbiddenError
from deals.schemas import (
    BuyerEngagementCreateRequest,
    BuyerEngagementUpdateRequest,
    DealReceiptCreateRequest,
    DealReceiptUpdateRequest,
    DealReceiptVoidRequest,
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


def _require_org_and_domain(request: Request, current_user: dict, *, buyer_only: bool = False) -> str:
    org = current_user.get("organization_id")
    if not org:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden",
                           "Organization context is required.", request.url.path),
        )
    if current_user.get("role") == "admin":
        return org
    if buyer_only:
        if not has_buyer_access(current_user):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden",
                               "Buyer directory access requires buyer domain access.", request.url.path),
            )
        return org
    if phase5e_enabled():
        return org
    if not (has_prospect_access(current_user) or has_buyer_access(current_user)):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden",
                           "Deal access requires prospect or buyer domain access.", request.url.path),
        )
    return org


def _http_error(exc: Exception, path: str) -> HTTPException:
    if isinstance(exc, DealNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=problem(404, f"{ERROR_BASE}/not-found", "Not Found", str(exc), path),
        )
    if isinstance(exc, DealForbiddenError):
        return HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), path),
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
    scope: Optional[str] = Query(None),
    responsibility: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.list_deals(
            org,
            page=page,
            per_page=per_page,
            stage=stage,
            scope_mode=scope,
            responsibility=responsibility,
            current_user=current_user,
        )
    except (DealValidationError, DealForbiddenError, DealNotFoundError) as exc:
        raise _http_error(exc, request.url.path)


@router.get("/buyers", response_model=dict)
async def search_deal_buyers(
    request: Request,
    search: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user, buyer_only=True)
    service = DealService(get_db(request))
    try:
        items = await service.list_buyer_options(org, search=search, current_user=current_user)
    except (DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)
    return {"items": items}


@router.get("/by-lead/{lead_id}", response_model=dict)
async def get_deal_by_lead(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.get_deal_by_lead(org, lead_id, current_user=current_user)
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.patch("/by-lead/{lead_id}", response_model=dict)
async def update_deal_by_lead(
    request: Request,
    lead_id: str,
    data: DealUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.upsert_deal(
            org, lead_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/by-lead/{lead_id}/engagements", response_model=dict, status_code=201)
async def create_buyer_engagement(
    request: Request,
    lead_id: str,
    data: BuyerEngagementCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.create_engagement(
            org, lead_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.patch("/engagements/{engagement_id}", response_model=dict)
async def update_buyer_engagement(
    request: Request,
    engagement_id: str,
    data: BuyerEngagementUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.update_engagement(
            org, engagement_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/by-lead/{lead_id}/email-replies", response_model=dict, status_code=201)
async def record_buyer_email_reply(
    request: Request,
    lead_id: str,
    data: EmailReplyCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.record_email_reply(
            org, lead_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/by-lead/{lead_id}/receipts", response_model=dict, status_code=201)
async def create_deal_receipt(
    request: Request,
    lead_id: str,
    data: DealReceiptCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    if not data.idempotency_key:
        data.idempotency_key = request.headers.get("Idempotency-Key")
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.create_receipt(
            org, lead_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.patch("/receipts/{receipt_id}", response_model=dict)
async def update_deal_receipt(
    request: Request,
    receipt_id: str,
    data: DealReceiptUpdateRequest,
    current_user: dict = Depends(get_current_user),
):
    if not data.idempotency_key:
        data.idempotency_key = request.headers.get("Idempotency-Key")
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.update_receipt(
            org, receipt_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)


@router.post("/receipts/{receipt_id}/void", response_model=dict)
async def void_deal_receipt(
    request: Request,
    receipt_id: str,
    data: DealReceiptVoidRequest,
    current_user: dict = Depends(get_current_user),
):
    if not data.idempotency_key:
        data.idempotency_key = request.headers.get("Idempotency-Key")
    org = _require_org_and_domain(request, current_user)
    service = DealService(get_db(request))
    try:
        return await service.void_receipt(
            org, receipt_id, data, current_user.get("operator_id"), current_user=current_user,
        )
    except (DealNotFoundError, DealForbiddenError, DealValidationError) as exc:
        raise _http_error(exc, request.url.path)
