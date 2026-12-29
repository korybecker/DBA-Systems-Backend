"""
backend/calls/router.py

FastAPI router for the Phase 2B centralized Calls workspace.

Thin HTTP layer over CallService. All access checks, SQL, visibility, filters,
and pagination live in calls/service.py. Every error is RFC 7807.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from calls.schemas import (
    CallDetail,
    CallFilterOptions,
    CallListResponse,
    NeedsCallbackResponse,
    ObligationDetail,
)
from calls.service import (
    CallQueryInvalid,
    CallService,
    CallsForbidden,
    CallsNotFound,
)
from core.deps import get_current_user, get_db
from core.errors import problem as create_problem_detail

router = APIRouter(prefix="/api/calls", tags=["calls"])


def _forbidden(detail: str, instance: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=detail,
            instance=instance,
        ),
    )


def _not_found(detail: str, instance: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=create_problem_detail(
            status_code=404,
            error_type="https://dba-system.example.com/errors/not-found",
            title="Resource Not Found",
            detail=detail,
            instance=instance,
        ),
    )


def _validation(detail: str, instance: str) -> HTTPException:
    return HTTPException(
        status_code=422,
        detail=create_problem_detail(
            status_code=422,
            error_type="https://dba-system.example.com/errors/validation-error",
            title="Validation Error",
            detail=detail,
            instance=instance,
        ),
    )


@router.get("", response_model=CallListResponse)
async def list_calls(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    view: str = Query("all"),
    responsibility: str = Query("all"),
    operator_id: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    contact_type: Optional[str] = Query(None),
    direction: Optional[str] = Query(None),
    outcome: Optional[str] = Query(None),
    outcome_state: Optional[str] = Query(None),
    resolution_status: Optional[str] = Query(None),
    campaign: Optional[str] = Query(None),
    market: Optional[str] = Query(None),
    relationship_status: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Organization-scoped global call history with server-side pagination."""
    service = CallService(get_db(request))
    try:
        result = await service.list_calls(
            current_user,
            page=page,
            per_page=per_page,
            view=view,
            responsibility=responsibility,
            operator_id=operator_id,
            date_from=date_from,
            date_to=date_to,
            contact_type=contact_type,
            direction=direction,
            outcome=outcome,
            outcome_state=outcome_state,
            resolution_status=resolution_status,
            campaign=campaign,
            market=market,
            relationship_status=relationship_status,
            q=q,
        )
    except CallsForbidden as exc:
        raise _forbidden(str(exc), request.url.path) from exc
    except CallsNotFound as exc:
        raise _not_found(str(exc), request.url.path) from exc
    except CallQueryInvalid as exc:
        raise _validation(str(exc), request.url.path) from exc
    return CallListResponse(**result)


@router.get("/filter-options", response_model=CallFilterOptions)
async def get_filter_options(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """Authorized filter options for the Calls workspace controls."""
    service = CallService(get_db(request))
    try:
        result = await service.get_filter_options(current_user)
    except CallsForbidden as exc:
        raise _forbidden(str(exc), request.url.path) from exc
    return CallFilterOptions(**result)


@router.get("/needs-callback", response_model=NeedsCallbackResponse)
async def list_needs_callback(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    responsibility: str = Query("all"),
    operator_id: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    contact_type: Optional[str] = Query(None),
    campaign: Optional[str] = Query(None),
    market: Optional[str] = Query(None),
    relationship_status: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Grouped outstanding callback obligations (read-only in Phase 2B)."""
    service = CallService(get_db(request))
    try:
        result = await service.list_needs_callback(
            current_user,
            page=page,
            per_page=per_page,
            responsibility=responsibility,
            operator_id=operator_id,
            date_from=date_from,
            date_to=date_to,
            contact_type=contact_type,
            campaign=campaign,
            market=market,
            relationship_status=relationship_status,
            q=q,
        )
    except CallsForbidden as exc:
        raise _forbidden(str(exc), request.url.path) from exc
    except CallsNotFound as exc:
        raise _not_found(str(exc), request.url.path) from exc
    except CallQueryInvalid as exc:
        raise _validation(str(exc), request.url.path) from exc
    return NeedsCallbackResponse(**result)


@router.get("/obligations/{obligation_id}", response_model=ObligationDetail)
async def get_obligation_detail(
    request: Request,
    obligation_id: str,
    current_user: dict = Depends(get_current_user),
):
    """Read-only grouped callback detail with its underlying call records."""
    service = CallService(get_db(request))
    try:
        result = await service.get_obligation_detail(obligation_id, current_user)
    except CallsForbidden as exc:
        raise _forbidden(str(exc), request.url.path) from exc
    except CallsNotFound as exc:
        raise _not_found(str(exc), request.url.path) from exc
    return ObligationDetail(**result)


@router.get("/{call_id}", response_model=CallDetail)
async def get_call_detail(
    request: Request,
    call_id: str,
    current_user: dict = Depends(get_current_user),
):
    """Call details, contact context, notes, obligations, and recent activity."""
    service = CallService(get_db(request))
    try:
        result = await service.get_call_detail(call_id, current_user)
    except CallsForbidden as exc:
        raise _forbidden(str(exc), request.url.path) from exc
    except CallsNotFound as exc:
        raise _not_found(str(exc), request.url.path) from exc
    return CallDetail(**result)
