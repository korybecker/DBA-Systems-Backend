"""
backend/work/router.py

FastAPI router for Phase 3 personal work queues: summary, items, Call Again,
Parked, and unpark actions.
"""

from __future__ import annotations

from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from core.deps import get_current_user, get_db, require_not_demo
from core.errors import problem as create_problem_detail
from work.schemas import ParkRequest, WorkListResponse, WorkSummaryResponse
from work.service import (
    WorkDisabledError,
    WorkForbiddenError,
    WorkNotFoundError,
    WorkService,
    WorkValidationError,
)

router = APIRouter(prefix="/api/work", tags=["work"])


def _problem(exc: Exception, instance: str) -> HTTPException:
    if isinstance(exc, WorkDisabledError):
        code, slug, title = 404, "work-queues-disabled", "Resource Not Found"
    elif isinstance(exc, WorkForbiddenError):
        code, slug, title = 403, "forbidden", "Forbidden"
    elif isinstance(exc, WorkNotFoundError):
        code, slug, title = 404, "not-found", "Resource Not Found"
    elif isinstance(exc, WorkValidationError):
        code, slug, title = 422, "validation-error", "Validation Error"
    else:
        code, slug, title = 400, "work-queue-error", "Work Queue Error"
    return HTTPException(
        status_code=code,
        detail=create_problem_detail(
            status_code=code,
            error_type=f"https://dba-system.example.com/errors/{slug}",
            title=title,
            detail=str(exc),
            instance=instance,
        ),
    )


@router.get("/summary", response_model=WorkSummaryResponse, summary="Personal work queue summary counts")
async def get_work_summary(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    operator_id: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = WorkService(get_db(request))
    try:
        return await service.get_summary(current_user=current_user, domain=domain, target_operator_id=operator_id)
    except Exception as exc:
        raise _problem(exc, "/api/work/summary")


@router.get("/items", response_model=WorkListResponse, summary="Items in one dynamic work queue")
async def get_work_items(
    request: Request,
    domain: Literal["agent", "buyer", "lead"] = Query("agent"),
    queue: str = Query("work_queue"),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    operator_id: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    market: Optional[str] = Query(None),
    campaign_id: Optional[str] = Query(None),
    source: Optional[str] = Query(None),
    method: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    outcome: Optional[str] = Query(None),
    readiness: Optional[str] = Query(None),
    sort: Optional[str] = Query(None),
    direction: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    service = WorkService(get_db(request))
    try:
        return await service.list_items(
            current_user=current_user, domain=domain, queue=queue,
            page=page, per_page=per_page, target_operator_id=operator_id,
            search=search, market=market, campaign_id=campaign_id,
            source=source, method=method, status=status, outcome=outcome,
            readiness=readiness, sort=sort, direction=direction,
        )
    except Exception as exc:
        raise _problem(exc, "/api/work/items")


@router.post("/contacts/{domain}/{entity_id}/call-again", summary="Manually move a contact to Call Again")
async def mark_work_call_again(
    domain: Literal["agent", "buyer", "lead"],
    entity_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = WorkService(get_db(request))
    try:
        return await service.mark_call_again(current_user=current_user, domain=domain, entity_id=entity_id)
    except Exception as exc:
        raise _problem(exc, f"/api/work/contacts/{domain}/{entity_id}/call-again")


@router.post("/contacts/{domain}/{entity_id}/clear-call-again", summary="Clear a manual Call Again deferral")
async def clear_work_call_again(
    domain: Literal["agent", "buyer", "lead"],
    entity_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = WorkService(get_db(request))
    try:
        return await service.clear_call_again_contact(current_user=current_user, domain=domain, entity_id=entity_id)
    except Exception as exc:
        raise _problem(exc, f"/api/work/contacts/{domain}/{entity_id}/clear-call-again")


@router.post("/contacts/{domain}/{entity_id}/park", summary="Park a contact (seller prospect Nurture replacement)")
async def park_work_contact(
    domain: Literal["agent", "buyer", "lead"],
    entity_id: str,
    request: Request,
    data: Optional[ParkRequest] = None,
    current_user: dict = Depends(require_not_demo),
):
    service = WorkService(get_db(request))
    try:
        return await service.park_contact(
            current_user=current_user, domain=domain, entity_id=entity_id,
            note=data.note if data else None,
            follow_up_at=data.follow_up_at if data else None,
        )
    except Exception as exc:
        raise _problem(exc, f"/api/work/contacts/{domain}/{entity_id}/park")


@router.post("/contacts/{domain}/{entity_id}/unpark", summary="Return a parked contact to its work flow")
async def unpark_work_contact(
    domain: Literal["agent", "buyer", "lead"],
    entity_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = WorkService(get_db(request))
    try:
        return await service.unpark_contact(current_user=current_user, domain=domain, entity_id=entity_id)
    except Exception as exc:
        raise _problem(exc, f"/api/work/contacts/{domain}/{entity_id}/unpark")
