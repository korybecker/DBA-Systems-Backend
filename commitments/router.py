"""
backend/commitments/router.py

Thin FastAPI HTTP surface for the Phase 5B canonical commitment projection:
paginated commitment list and the compact dashboard due-today/overdue summary.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from commitments.service import (
    CommitmentForbidden,
    CommitmentService,
    CommitmentValidationError,
)
from core.deps import get_current_user, get_db
from core.errors import ERROR_BASE, problem

router = APIRouter(prefix="/api/commitments", tags=["commitments"])


@router.get("/summary")
async def get_commitment_summary(
    request: Request,
    operator_id: Optional[str] = Query(None, description="Manager/admin: target team member"),
    current_user: dict = Depends(get_current_user),
    db=Depends(get_db),
):
    service = CommitmentService(db)
    try:
        return await service.summary(current_user, target_operator_id=operator_id)
    except CommitmentForbidden as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(
                403,
                f"{ERROR_BASE}/forbidden",
                "Forbidden",
                str(exc),
                request.url.path,
            ),
        ) from exc
    except CommitmentValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=problem(
                422,
                f"{ERROR_BASE}/validation-error",
                "Validation Error",
                str(exc),
                request.url.path,
            ),
        ) from exc


@router.get("")
async def list_commitments(
    request: Request,
    domain: Optional[str] = Query(None, description="agent, buyer or lead"),
    operator_id: Optional[str] = Query(None, description="Manager/admin: target team member"),
    contact_type: Optional[str] = Query(None),
    contact_id: Optional[str] = Query(None),
    status_filter: Optional[str] = Query(
        None,
        alias="status",
        description="open, overdue, due_today, upcoming or all",
    ),
    type_filter: Optional[str] = Query(None, alias="type"),
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
    db=Depends(get_db),
):
    service = CommitmentService(db)
    try:
        return await service.list_commitments(
            current_user,
            domain=domain,
            target_operator_id=operator_id,
            contact_type=contact_type,
            contact_id=contact_id,
            status_filter=status_filter,
            type_filter=type_filter,
            page=page,
            per_page=per_page,
        )
    except CommitmentForbidden as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(
                403,
                f"{ERROR_BASE}/forbidden",
                "Forbidden",
                str(exc),
                request.url.path,
            ),
        ) from exc
    except CommitmentValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=problem(
                422,
                f"{ERROR_BASE}/validation-error",
                "Validation Error",
                str(exc),
                request.url.path,
            ),
        ) from exc
