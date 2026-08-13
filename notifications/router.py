"""
backend/notifications/router.py

FastAPI router for the in-app notification system.

Thin HTTP layer: parses request bodies, delegates to NotificationService,
maps domain exceptions to RFC 7807 Problem Details. All SQL and business
rules live in notifications/service.py.

Endpoints:
- GET    /api/notifications                 own feed (paginated)
- GET    /api/notifications/unread-count    bell badge count
- POST   /api/notifications/read-all        mark all read
- POST   /api/notifications/{id}/read       mark one read
- GET    /api/notifications/preferences     merged two-tier preferences
- PATCH  /api/notifications/preferences     per-user toggle (optional tier)
- GET    /api/notifications/preferences/org org-wide mandatory prefs (ADMIN)
- PATCH  /api/notifications/preferences/org org-wide toggle (ADMIN)

Static paths are declared before the parameterized /{id}/read route
(root AGENTS.md route-ordering rule).
"""

from __future__ import annotations

import math

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from core.deps import get_db, get_current_user, require_admin
from core.errors import problem as create_problem_detail
from notifications.schemas import (
    NOTIFICATION_CATALOG,
    NotificationListResponse,
    NotificationItem,
    PreferencesResponse,
    PreferenceItem,
    PreferenceUpdateRequest,
    UnreadCountResponse,
)
from notifications.service import NotificationPreferenceError, NotificationService

router = APIRouter(prefix="/api/notifications", tags=["notifications"])


def _pref_error(exc: NotificationPreferenceError, path: str) -> HTTPException:
    """Map an invalid tier/type preference update onto RFC 7807 422."""
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=create_problem_detail(
            status_code=422,
            error_type="https://dba-system.example.com/errors/validation",
            title="Input Validation Failed",
            detail=str(exc),
            instance=path,
        ),
    )


@router.get(
    "",
    response_model=NotificationListResponse,
    summary="List the current operator's notifications",
)
async def list_notifications(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/notifications?page=&per_page=

    The caller's own feed (recipient_operator_id = current user), unread
    first, newest first. Clamped per_page 1-100.
    """
    service = NotificationService(get_db(request))
    items, total = await service.list_notifications(
        current_user["operator_id"], page=page, per_page=per_page
    )
    return NotificationListResponse(
        items=[NotificationItem(**i) for i in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=math.ceil(total / per_page) if total > 0 else 0,
    )


@router.get(
    "/unread-count",
    response_model=UnreadCountResponse,
    summary="Unread notification count for the bell badge",
)
async def get_unread_count(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/notifications/unread-count

    Cheap count polled by the navbar bell for the unread badge.
    """
    service = NotificationService(get_db(request))
    count = await service.unread_count(current_user["operator_id"])
    return UnreadCountResponse(unread_count=count)


@router.post(
    "/read-all",
    response_model=UnreadCountResponse,
    summary="Mark all notifications read",
)
async def mark_all_read(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/notifications/read-all

    Marks every unread row read; returns the count that was updated.
    """
    service = NotificationService(get_db(request))
    updated = await service.mark_all_read(current_user["operator_id"])
    return UnreadCountResponse(unread_count=updated)


@router.get(
    "/preferences",
    response_model=PreferencesResponse,
    summary="Notification preferences merged with effective state",
)
async def get_preferences(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/notifications/preferences

    Full event catalog with the effective enabled state: mandatory items
    reflect the org-wide admin switch (read-only for non-admins); optional
    items reflect the caller's own toggle.
    """
    service = NotificationService(get_db(request))
    items = await service.get_preferences(
        current_user["operator_id"], current_user.get("organization_id")
    )
    return PreferencesResponse(items=[PreferenceItem(**i) for i in items])


@router.patch(
    "/preferences",
    response_model=PreferenceItem,
    summary="Toggle one optional-tier notification for the caller",
)
async def update_preference(
    data: PreferenceUpdateRequest,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    PATCH /api/notifications/preferences  {event_type, enabled}

    Per-user toggle. Only OPTIONAL-tier events are accepted; mandatory
    events are admin-controlled organization-wide (422 otherwise).
    """
    service = NotificationService(get_db(request))
    try:
        result = await service.update_preference(
            current_user["operator_id"],
            current_user.get("organization_id"),
            data.event_type,
            data.enabled,
            updated_by=current_user.get("username"),
        )
    except NotificationPreferenceError as exc:
        raise _pref_error(exc, "/api/notifications/preferences")
    return PreferenceItem(
        **result,
        label=NOTIFICATION_CATALOG[data.event_type]["label"],
        description=NOTIFICATION_CATALOG[data.event_type]["description"],
    )


@router.get(
    "/preferences/org",
    response_model=PreferencesResponse,
    summary="Org-wide mandatory notification switches (ADMIN)",
)
async def get_org_preferences(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/notifications/preferences/org (ADMIN)

    Mandatory-tier events with the organization-wide enabled state.
    """
    service = NotificationService(get_db(request))
    items = await service.get_org_preferences(current_user.get("organization_id"))
    return PreferencesResponse(items=[PreferenceItem(**i) for i in items])


@router.patch(
    "/preferences/org",
    response_model=PreferenceItem,
    summary="Toggle one mandatory notification organization-wide (ADMIN)",
)
async def update_org_preference(
    data: PreferenceUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/notifications/preferences/org  {event_type, enabled} (ADMIN)

    Org-wide toggle for mandatory-tier events. Optional events are per-user
    and rejected here (422).
    """
    service = NotificationService(get_db(request))
    try:
        result = await service.update_org_preference(
            current_user.get("organization_id"),
            data.event_type,
            data.enabled,
            updated_by=current_user.get("username"),
        )
    except NotificationPreferenceError as exc:
        raise _pref_error(exc, "/api/notifications/preferences/org")
    return PreferenceItem(
        **result,
        label=NOTIFICATION_CATALOG[data.event_type]["label"],
        description=NOTIFICATION_CATALOG[data.event_type]["description"],
    )


@router.post(
    "/{notification_id}/read",
    response_model=NotificationItem,
    summary="Mark one notification read",
)
async def mark_read(
    notification_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/notifications/{notification_id}/read

    Marks one feed row read. 404 when the row is missing, already read, or
    belongs to another operator (never leaked).
    """
    service = NotificationService(get_db(request))
    row = await service.mark_read(notification_id, current_user["operator_id"])
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Notification not found.",
                instance=f"/api/notifications/{notification_id}/read",
            ),
        )
    return NotificationItem(**row)
