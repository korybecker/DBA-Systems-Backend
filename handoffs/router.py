"""backend/handoffs/router.py — Phase 5C handoff HTTP endpoints."""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request

from core.deps import get_db, require_prospect_access
from core.errors import problem as create_problem_detail
from handoffs.schemas import (
    HandoffCreateRequest,
    HandoffReasonRequest,
    HandoffReassignRequest,
    HandoffWithdrawRequest,
    OpportunityManagerAssignRequest,
    OpportunitySelfAssignRequest,
)
from handoffs.service import HandoffError, HandoffService

router = APIRouter(prefix="/api/handoffs", tags=["handoffs"])


def _handoff_error(exc: HandoffError, path: str) -> HTTPException:
    return HTTPException(
        status_code=exc.status_code,
        detail=create_problem_detail(
            exc.status_code,
            f"https://dba-system.example.com/errors/{exc.slug}",
            exc.title,
            exc.detail,
            path,
        ),
    )


@router.get("")
async def list_handoffs(
    request: Request,
    box: str = Query("incoming"),
    status: Optional[str] = Query(None),
    lead_id: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.list_handoffs(
            current_user,
            box=box,
            status=status,
            lead_id=lead_id,
            page=page,
            per_page=per_page,
        )
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.get("/eligible-recipients")
async def eligible_recipients(
    request: Request,
    q: Optional[str] = Query(None),
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    return {"items": await service.eligible_recipients(current_user, q=q)}


@router.post("/opportunity/{lead_id}/self-assign")
async def self_assign_opportunity(
    lead_id: str,
    request: Request,
    data: Optional[OpportunitySelfAssignRequest] = None,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.self_assign_opportunity(
            lead_id, data.note if data else None, current_user
        )
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/opportunity/{lead_id}/manager-assign")
async def manager_assign_opportunity(
    lead_id: str,
    data: OpportunityManagerAssignRequest,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.manager_assign_opportunity(lead_id, data, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("", status_code=201)
async def create_handoff(
    data: HandoffCreateRequest,
    request: Request,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.create_handoff(
            data, current_user, idempotency_key=idempotency_key
        )
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.get("/{handoff_id}")
async def get_handoff(
    handoff_id: str,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.get_handoff(handoff_id, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/{handoff_id}/accept")
async def accept_handoff(
    handoff_id: str,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.accept_handoff(handoff_id, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/{handoff_id}/decline")
async def decline_handoff(
    handoff_id: str,
    data: HandoffReasonRequest,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.decline_handoff(handoff_id, data.reason, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/{handoff_id}/withdraw")
async def withdraw_handoff(
    handoff_id: str,
    data: HandoffWithdrawRequest,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.withdraw_handoff(handoff_id, data.reason, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/{handoff_id}/return")
async def return_handoff(
    handoff_id: str,
    data: HandoffReasonRequest,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.return_handoff(handoff_id, data.reason, current_user)
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc


@router.post("/{handoff_id}/reassign")
async def reassign_handoff(
    handoff_id: str,
    data: HandoffReassignRequest,
    request: Request,
    current_user: dict = Depends(require_prospect_access),
):
    service = HandoffService(get_db(request))
    try:
        return await service.reassign_handoff(
            handoff_id, data.to_operator_id, data.reason, current_user
        )
    except HandoffError as exc:
        raise _handoff_error(exc, request.url.path) from exc
