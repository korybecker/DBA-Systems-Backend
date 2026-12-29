"""
backend/post_call/router.py

Thin HTTP surface for Phase 2D unified post-call outcomes: context read,
coordinated submission, corrections, and outstanding outcomes. All business
logic lives in post_call/service.py; errors are RFC 7807 Problem Details.
"""

from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status

from core.deps import get_current_user, get_db
from core.errors import problem as create_problem_detail
from post_call.schemas import (
    OutstandingOutcomesResponse,
    PostCallContextResponse,
    PostCallOutcomeCorrectionRequest,
    PostCallOutcomeResponse,
    PostCallOutcomeSubmitRequest,
)
from post_call.service import (
    PostCallConflict,
    PostCallError,
    PostCallForbidden,
    PostCallNotFound,
    PostCallService,
    PostCallValidation,
)

router = APIRouter(prefix="/api/post-call", tags=["post-call"])
logger = logging.getLogger(__name__)


def _problem(
    status_code: int, slug: str, title: str, detail: str, instance: str
) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail=create_problem_detail(
            status_code=status_code,
            error_type=f"https://dba-system.example.com/errors/{slug}",
            title=title,
            detail=detail,
            instance=instance,
        ),
    )


def _map_error(exc: Exception, instance: str) -> HTTPException:
    if isinstance(exc, PostCallForbidden):
        return _problem(
            403, "forbidden", "Forbidden",
            exc.detail or "You are not authorized to perform this post-call action.",
            instance,
        )
    if isinstance(exc, PostCallNotFound):
        return _problem(
            404, "not-found", "Resource Not Found",
            exc.detail or "The requested call was not found.", instance,
        )
    if isinstance(exc, PostCallConflict):
        return _problem(
            409, "post-call-conflict", "Post-Call Conflict",
            exc.detail or "The call changed. Refresh and try again.", instance,
        )
    if isinstance(exc, PostCallValidation):
        return _problem(
            422, "validation-error", "Validation Error",
            exc.detail or "The post-call request could not be validated.", instance,
        )
    logger.warning("Post-call request failed at %s: %s", instance, type(exc).__name__, exc_info=exc)
    if isinstance(exc, PostCallError):
        return _problem(400, exc.slug, "Post-Call Error", exc.detail, instance)
    raise exc


@router.get(
    "/context",
    response_model=PostCallContextResponse,
    status_code=status.HTTP_200_OK,
    summary="Post-call context for a call (contact, relationship, callback, permissions)",
)
async def post_call_context(
    request: Request,
    call_id: Optional[str] = Query(None),
    call_sid: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = PostCallService(get_db(request))
    try:
        return await service.get_context(
            current_user, call_id=call_id, call_sid=call_sid
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get(
    "/outstanding",
    response_model=OutstandingOutcomesResponse,
    status_code=status.HTTP_200_OK,
    summary="Outstanding required call outcomes for the current employee scope",
)
async def post_call_outstanding(
    request: Request,
    limit: int = Query(25, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    service = PostCallService(get_db(request))
    try:
        return await service.list_outstanding(current_user, limit=limit)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post(
    "/outcomes",
    response_model=PostCallOutcomeResponse,
    status_code=status.HTTP_200_OK,
    summary="Submit a coordinated post-call outcome with notes, next actions, callback resolution, and DNC",
)
async def submit_post_call_outcome(
    request: Request,
    data: PostCallOutcomeSubmitRequest,
    current_user: dict = Depends(get_current_user),
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
):
    service = PostCallService(get_db(request))
    try:
        return await service.submit_outcome(
            current_user, data, idempotency_key=idempotency_key
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post(
    "/calls/{call_id}/correction",
    response_model=PostCallOutcomeResponse,
    status_code=status.HTTP_200_OK,
    summary="Correct a recorded call outcome with an audited correction reason",
)
async def correct_post_call_outcome(
    request: Request,
    call_id: str,
    data: PostCallOutcomeCorrectionRequest,
    current_user: dict = Depends(get_current_user),
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
):
    service = PostCallService(get_db(request))
    try:
        return await service.correct_outcome(
            current_user,
            call_id=call_id,
            req=data,
            idempotency_key=idempotency_key,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc
