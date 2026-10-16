"""
backend/events/router.py

FastAPI router for the polymorphic Events API.

POST /api/events — Create a new event (lead follow-up or agent meeting).
DELETE /api/events/{id} — Soft-delete an event.
POST /api/events/{id}/restore — Restore a soft-deleted event.
DELETE /api/events/{id}/permanent — Permanently delete an event.
GET /api/events/trash — List soft-deleted events.
Protected endpoints requiring JWT authentication.

Per SYSTEM_DESIGN.md Section 3.4:
- Request: CreateEventRequest with polymorphic lead_id/agent_id constraint
- Response 201 Created with the persisted event
- Response 422 for orphan/mutant events (handled by Pydantic validator)
- Response 401 for missing/invalid JWT

Thin HTTP layer: all database operations live in events/service.py.
"""

from __future__ import annotations
import math

from fastapi import APIRouter, Depends, HTTPException, Request, status, Query
from fastapi.responses import Response
from typing import Optional

from core.deps import get_db, get_current_user
from core.errors import not_found
from core.models import BulkActionRequest
from events.schemas import (
    CreateEventRequest,
    EventResponse,
    RecurringEventCreateResponse,
    TrashedEventResponse,
    UpdateEventRequest,
)
from events.service import EventService


router = APIRouter(prefix="/api", tags=["events"])


@router.post(
    "/events",
    response_model=None,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new event",
    description=(
        "Creates a polymorphic event owned by exactly one resource. "
        "Provide either lead_id (for a lead follow-up) or agent_id (for an agent meeting), "
        "but never both and never neither. "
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
    - Response 201 Created with the full event object including DB-generated fields
    - Response 422 for validation errors (orphan/mutant events)
    - Response 401 for missing or invalid JWT
    """
    service = EventService(get_db(request))
    event = await service.create_event(
        data,
        operator_id=current_user.get("sub"),
        organization_id=current_user.get("organization_id"),
    )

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
    date: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/events
    Fetch a list of events, optionally filtered by agent_id, lead_id, or date (YYYY-MM-DD).
    """
    service = EventService(get_db(request))
    events = await service.get_events(
        agent_id=agent_id, lead_id=lead_id, date=date,
        organization_id=current_user.get("organization_id"),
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
        event_id, data, organization_id=current_user.get("organization_id")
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
        event_id, organization_id=current_user.get("organization_id")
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
        event_id, organization_id=current_user.get("organization_id")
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
        event_id, organization_id=current_user.get("organization_id")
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
    count = await service.bulk_restore(data.ids, organization_id=current_user.get("organization_id"))
    return {"restored_count": count}

@router.post("/events/trash/bulk-permanent-delete", summary="Bulk permanent delete events")
async def bulk_permanent_delete_events(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    count = await service.bulk_permanent_delete(
        data.ids, organization_id=current_user.get("organization_id")
    )
    return {"deleted_count": count}

@router.post("/events/trash/empty", summary="Empty the trash for events")
async def empty_events_trash(
    request: Request,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    count = await service.empty_trash(organization_id=current_user.get("organization_id"))
    return {"deleted_count": count}
