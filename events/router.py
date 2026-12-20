"""
backend/events/router.py

FastAPI router for the polymorphic Events API.

POST /api/events — Create a new event (lead follow-up, agent meeting, or buyer follow-up).
DELETE /api/events/{id} — Soft-delete an event.
POST /api/events/{id}/restore — Restore a soft-deleted event.
DELETE /api/events/{id}/permanent — Permanently delete an event.
GET /api/events/trash — List soft-deleted events.
Protected endpoints requiring JWT authentication.

Per SYSTEM_DESIGN.md Section 3.4:
- Request: CreateEventRequest with polymorphic lead_id/agent_id/buyer_id constraint
- Response 201 Created with the persisted event
- Response 422 for orphan/mutant events (handled by Pydantic validator + service)
- Response 401 for missing/invalid JWT

Buyer-owned events are additionally gated on prospect access (admins bypass):
creating, filtering, or mutating a buyer event without the scope is rejected,
and unfiltered/trash reads hide buyer events for callers without the scope.
Lead/agent event behavior is preserved unchanged.

Thin HTTP layer: all database operations live in events/service.py.
"""

from __future__ import annotations
import math

from fastapi import APIRouter, Depends, HTTPException, Request, status, Query
from fastapi.responses import Response
from typing import Optional

from core.deps import get_db, get_current_user, has_prospect_access
from core.errors import not_found, problem as create_problem_detail
from core.models import BulkActionRequest
from events.schemas import (
    CreateEventRequest,
    EventResponse,
    RecurringEventCreateResponse,
    TrashedEventResponse,
    UpdateEventRequest,
)
from events.service import (
    EventOwnerUnavailableError,
    EventService,
    EventValidationError,
)


router = APIRouter(prefix="/api", tags=["events"])


@router.post(
    "/events",
    response_model=None,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new event",
    description=(
        "Creates a polymorphic event owned by exactly one resource. "
        "Provide exactly one of lead_id (lead follow-up), agent_id (agent meeting), "
        "or buyer_id (buyer follow-up), never more than one and never none. "
        "With recurrence_weekdays + recurrence_times the request creates a weekly "
        "recurring follow-up series and returns a RecurringEventCreateResponse "
        "(recurrence_id, event_count, next_occurrence) instead of a single event."
    ),
)
async def create_event(
    request: Request,
    data: CreateEventRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/events

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.4:
    - Polymorphic validation is enforced by the CreateEventRequest Pydantic model
      and re-checked in EventService
    - Response 201 Created with the full event object including DB-generated fields
    - Response 422 for validation errors (orphan/mutant events)
    - Response 401 for missing or invalid JWT
    - Response 403 when scheduling a buyer event without prospect scope
    - Response 404 when the buyer is missing, soft-deleted, or outside the org
    """
    if data.buyer_id is not None and not has_prospect_access(current_user):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have prospect dialer access. Contact your administrator.",
                instance=request.url.path,
            ),
        )

    service = EventService(get_db(request))
    try:
        event = await service.create_event(
            data,
            operator_id=current_user.get("sub"),
            organization_id=current_user.get("organization_id"),
        )
    except EventValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except EventOwnerUnavailableError as exc:
        raise not_found(str(exc), request.url.path)

    if "event_count" in event and "recurrence_id" in event:
        return RecurringEventCreateResponse(**event).model_dump()

    return EventResponse(**event).model_dump()


@router.post(
    "/events/recurrence/{recurrence_id}/stop",
    summary="Stop a recurring follow-up series",
    description=(
        "Stops a recurring follow-up series and removes it from the calendar: "
        "every remaining instance is soft-deleted (moved to trash), so no "
        "occurrence shows on any day and no new instances are generated."
    ),
)
async def stop_recurring_series(
    request: Request,
    recurrence_id: str,
    current_user: dict = Depends(get_current_user),
):
    """POST /api/events/recurrence/{recurrence_id}/stop"""
    service = EventService(get_db(request))
    count = await service.stop_recurring_series(
        recurrence_id,
        organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )
    return {"recurrence_id": recurrence_id, "removed_count": count}

@router.get(
    "/events",
    summary="List events",
)
async def list_events(
    request: Request,
    agent_id: Optional[str] = None,
    lead_id: Optional[str] = None,
    buyer_id: Optional[str] = None,
    date: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/events
    Fetch a list of events, optionally filtered by agent_id, lead_id, buyer_id,
    or date (YYYY-MM-DD). Buyer events are hidden from callers without prospect
    scope; filtering by buyer_id requires that scope.
    """
    include_buyer_events = has_prospect_access(current_user)
    if buyer_id is not None and not include_buyer_events:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have prospect dialer access. Contact your administrator.",
                instance=request.url.path,
            ),
        )
    service = EventService(get_db(request))
    events = await service.get_events(
        agent_id=agent_id, lead_id=lead_id, buyer_id=buyer_id, date=date,
        organization_id=current_user.get("organization_id"),
        include_buyer_events=include_buyer_events,
    )

    return {"items": [EventResponse(**e).model_dump() for e in events]}

@router.patch(
    "/events/{event_id}",
    response_model=EventResponse,
    summary="Update an event",
)
async def update_event(
    request: Request,
    event_id: str,
    data: UpdateEventRequest,
    current_user: dict = Depends(get_current_user),
):
    """PATCH /api/events/{id} - Update event notes or time."""
    service = EventService(get_db(request))
    event = await service.update_event(
        event_id, data, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )

    if not event:
        raise not_found("Event not found", f"/api/events/{event_id}")

    return EventResponse(**event)


@router.delete(
    "/events/{event_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete an event",
)
async def delete_event(
    request: Request,
    event_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/events/{id}
    Soft-deletes an event by setting deleted_at.
    """
    service = EventService(get_db(request))
    deleted = await service.soft_delete_event(
        event_id, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Event with id '{event_id}' not found.",
                "instance": f"/api/events/{event_id}",
            },
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/events/{event_id}/restore",
    response_model=EventResponse,
    summary="Restore a soft-deleted event",
)
async def restore_event(
    request: Request,
    event_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/events/{id}/restore
    Restore a soft-deleted event from trash.
    """
    service = EventService(get_db(request))
    event = await service.restore_event(
        event_id, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )

    if event is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Event with id '{event_id}' not found in trash.",
                "instance": f"/api/events/{event_id}/restore",
            },
        )

    return EventResponse(**event)


@router.delete(
    "/events/{event_id}/permanent",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Permanently delete an event",
)
async def permanent_delete_event(
    request: Request,
    event_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/events/{id}/permanent
    Permanently delete a soft-deleted event from trash.
    """
    service = EventService(get_db(request))
    deleted = await service.permanent_delete_event(
        event_id, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Event with id '{event_id}' not found in trash.",
                "instance": f"/api/events/{event_id}/permanent",
            },
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)

@router.get(
    "/events/trash",
    summary="List soft-deleted events with pagination",
)
async def list_trashed_events(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/events/trash
    List all soft-deleted events (paginated).
    """
    service = EventService(get_db(request))
    events, total = await service.get_trashed_events(
        page=page, per_page=per_page,
        organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )
    pages = math.ceil(total / per_page) if total > 0 else 0

    return {
        "items": [TrashedEventResponse(**e).model_dump() for e in events],
        "total": total,
        "page": page,
        "per_page": per_page,
        "pages": pages
    }

@router.post("/events/trash/bulk-restore", summary="Bulk restore trashed events")
async def bulk_restore_events(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    count = await service.bulk_restore(
        data.ids, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )
    return {"restored_count": count}

@router.post("/events/trash/bulk-permanent-delete", summary="Bulk permanent delete events")
async def bulk_permanent_delete_events(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    count = await service.bulk_permanent_delete(
        data.ids, organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )
    return {"deleted_count": count}

@router.post("/events/trash/empty", summary="Empty the trash for events")
async def empty_events_trash(
    request: Request,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    count = await service.empty_trash(
        organization_id=current_user.get("organization_id"),
        include_buyer_events=has_prospect_access(current_user),
    )
    return {"deleted_count": count}
