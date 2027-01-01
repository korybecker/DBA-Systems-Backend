"""Owner-only governance API for global suppression authority."""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from core.deps import get_current_user, get_db
from governance.errors import GovernanceError
from governance.schemas import (
    DelegatedAuthorityGrantItem,
    DelegatedAuthorityGrantListResponse,
    DelegatedAuthorityGrantRequest,
    DelegatedAuthorityRevokeRequest,
    GovernanceAuditListResponse,
    OwnerDesignationListResponse,
)
from governance.service import GovernanceService

router = APIRouter(prefix="/api/governance", tags=["governance"])


def _http_error(request: Request, exc: GovernanceError) -> HTTPException:
    return HTTPException(
        status_code=exc.status_code,
        detail={
            "type": exc.error_type,
            "title": exc.title,
            "status": exc.status_code,
            "detail": exc.detail,
            "instance": request.url.path,
        },
    )


async def require_system_owner(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    service = GovernanceService(get_db(request))
    try:
        await service.assert_system_owner(current_user)
    except GovernanceError as exc:
        raise _http_error(request, exc)
    return current_user


@router.get("/owners", response_model=OwnerDesignationListResponse)
async def list_system_owners(
    request: Request,
    actor: dict = Depends(require_system_owner),
):
    service = GovernanceService(get_db(request))
    try:
        return await service.list_owners(actor)
    except GovernanceError as exc:
        raise _http_error(request, exc)


@router.get(
    "/global-suppression-grants",
    response_model=DelegatedAuthorityGrantListResponse,
)
async def list_global_suppression_grants(
    request: Request,
    active_only: bool = Query(False),
    actor: dict = Depends(require_system_owner),
):
    service = GovernanceService(get_db(request))
    try:
        return await service.list_grants(actor, active_only=active_only)
    except GovernanceError as exc:
        raise _http_error(request, exc)


@router.post(
    "/global-suppression-grants",
    response_model=DelegatedAuthorityGrantItem,
    status_code=201,
)
async def grant_global_suppression_authority(
    payload: DelegatedAuthorityGrantRequest,
    request: Request,
    actor: dict = Depends(require_system_owner),
):
    service = GovernanceService(get_db(request))
    try:
        return await service.grant_delegated_authority(
            actor,
            delegate_operator_id=payload.delegate_operator_id,
            reason=payload.reason,
        )
    except GovernanceError as exc:
        raise _http_error(request, exc)


@router.post(
    "/global-suppression-grants/{grant_id}/revoke",
    response_model=DelegatedAuthorityGrantItem,
)
async def revoke_global_suppression_authority(
    grant_id: str,
    payload: DelegatedAuthorityRevokeRequest,
    request: Request,
    actor: dict = Depends(require_system_owner),
):
    service = GovernanceService(get_db(request))
    try:
        return await service.revoke_delegated_authority(
            actor,
            grant_id=grant_id,
            reason=payload.reason,
        )
    except GovernanceError as exc:
        raise _http_error(request, exc)


@router.get("/audit", response_model=GovernanceAuditListResponse)
async def list_governance_audit(
    request: Request,
    action: Optional[str] = Query(None),
    target_id: Optional[str] = Query(None),
    organization_id: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=200),
    offset: int = Query(0, ge=0),
    actor: dict = Depends(require_system_owner),
):
    service = GovernanceService(get_db(request))
    try:
        return await service.list_audit(
            actor,
            action=action,
            target_id=target_id,
            organization_id=organization_id,
            limit=limit,
            offset=offset,
        )
    except GovernanceError as exc:
        raise _http_error(request, exc)
