"""
backend/timeline/router.py

Thin FastAPI HTTP surface for Phase 5A unified contact timelines.
Authorization, source-mirroring visibility, deduplication, cursor pagination
and contact/domain resolution live in timeline/service.py.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from core.deps import get_current_user, get_db
from core.errors import ERROR_BASE, problem
from timeline.service import (
    ContactTimelineService,
    TimelineForbidden,
    TimelineNotFound,
    TimelineValidationError,
)

router = APIRouter(prefix="/api/contacts", tags=["contact-timeline"])


@router.get("/{contact_type}/{contact_id}/timeline")
async def get_contact_timeline(
    contact_type: str,
    contact_id: str,
    request: Request,
    category: Optional[str] = Query(None, description="Comma-separated timeline categories"),
    date_from: Optional[str] = Query(None, description="Occurred-at start date (YYYY-MM-DD)"),
    date_to: Optional[str] = Query(None, description="Occurred-at end date (YYYY-MM-DD)"),
    cursor: Optional[str] = Query(None, description="Opaque keyset cursor from a prior page"),
    limit: int = Query(20, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
    db=Depends(get_db),
):
    service = ContactTimelineService(db)
    try:
        return await service.get_timeline(
            contact_type,
            contact_id,
            current_user,
            category=category,
            date_from=date_from,
            date_to=date_to,
            cursor=cursor,
            limit=limit,
        )
    except TimelineNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=problem(
                404,
                f"{ERROR_BASE}/not-found",
                "Resource Not Found",
                str(exc),
                request.url.path,
            ),
        ) from exc
    except TimelineForbidden as exc:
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
    except TimelineValidationError as exc:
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
