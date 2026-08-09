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
"""

from __future__ import annotations
import math
from pydantic import BaseModel

from fastapi import APIRouter, Depends, HTTPException, Request, status, Query
from fastapi.responses import Response
import asyncpg

from auth.service import AuthService
from db.connection import get_db
from events.schemas import CreateEventRequest, EventResponse, UpdateEventRequest
from events.service import EventService
from typing import Optional


router = APIRouter(prefix="/api", tags=["events"])

class BulkActionRequest(BaseModel):
    ids: list[str]

def get_current_user(request: Request) -> dict:
    """
    Dependency that validates JWT token and returns the current user.
    Raises 401 if token is missing, invalid, or expired.
    """
    auth_header = request.headers.get("Authorization")

    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Missing or invalid Authorization header.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = auth_header.replace("Bearer ", "")

    is_valid, error_type, error_detail = AuthService.verify_token(token)

    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": error_type,
                "title": "Authentication Failed",
                "status": 401,
                "detail": error_detail,
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Return the decoded payload so downstream handlers can attribute
    # activity to the operator (JWT `sub` = username) for analytics.
    payload = AuthService.decode_token(token)
    return {"authenticated": True, "sub": payload.get("sub")}


@router.post(
    "/events",
    response_model=EventResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new event",
    description=(
        "Creates a polymorphic event owned by exactly one resource. "
        "Provide either lead_id (for a lead follow-up) or agent_id (for an agent meeting), "
        "but never both and never neither."
    ),
)
async def create_event(
    data: CreateEventRequest,
    db: asyncpg.Connection = Depends(get_db),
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
    service = EventService(db)

    event = await service.create_event(data, operator_id=current_user.get("sub"))

    return EventResponse(**event)

@router.get(
    "/events",
    summary="List events",
)
async def list_events(
    agent_id: Optional[str] = None,
    lead_id: Optional[str] = None,
    date: Optional[str] = None,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/events
    Fetch a list of events, optionally filtered by agent_id, lead_id, or date (YYYY-MM-DD).
    """
    service = EventService(db)
    events = await service.get_events(agent_id=agent_id, lead_id=lead_id, date=date)
    
    return {"items": [EventResponse(**e).model_dump() for e in events]}

@router.patch(
    "/events/{event_id}",
    response_model=EventResponse,
    summary="Update an event",
)
async def update_event(
    event_id: str,
    data: UpdateEventRequest,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """PATCH /api/events/{id} - Update event notes or time."""
    service = EventService(db)
    event = await service.update_event(event_id, data)

    if not event:
        raise HTTPException(status_code=404, detail="Event not found")

    return EventResponse(**event)


@router.delete(
    "/events/{event_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete an event",
)
async def delete_event(
    event_id: str,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/events/{id}
    Soft-deletes an event by setting deleted_at.
    """
    service = EventService(db)
    deleted = await service.soft_delete_event(event_id)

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
    event_id: str,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/events/{id}/restore
    Restore a soft-deleted event from trash.
    """
    service = EventService(db)
    event = await service.restore_event(event_id)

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
    event_id: str,
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    DELETE /api/events/{id}/permanent
    Permanently delete a soft-deleted event from trash.
    """
    service = EventService(db)
    deleted = await service.permanent_delete_event(event_id)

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
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    db: asyncpg.Connection = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/events/trash
    List all soft-deleted events (paginated).
    """
    service = EventService(db)
    events, total = await service.get_trashed_events(page=page, per_page=per_page)
    pages = math.ceil(total / per_page) if total > 0 else 0
    
    return {
        "items": [EventResponse(**e).model_dump() for e in events],
        "total": total,
        "page": page,
        "per_page": per_page,
        "pages": pages
    }

@router.post("/events/trash/bulk-restore", summary="Bulk restore trashed events")
async def bulk_restore_events(
    data: BulkActionRequest, 
    db: asyncpg.Connection = Depends(get_db), 
    current_user: dict = Depends(get_current_user)
):
    service = EventService(db)
    count = await service.bulk_restore(data.ids)
    return {"restored_count": count}

@router.post("/events/trash/bulk-permanent-delete", summary="Bulk permanent delete events")
async def bulk_permanent_delete_events(
    data: BulkActionRequest, 
    db: asyncpg.Connection = Depends(get_db), 
    current_user: dict = Depends(get_current_user)
):
    service = EventService(db)
    count = await service.bulk_permanent_delete(data.ids)
    return {"deleted_count": count}

@router.post("/events/trash/empty", summary="Empty the trash for events")
async def empty_events_trash(
    db: asyncpg.Connection = Depends(get_db), 
    current_user: dict = Depends(get_current_user)
):
    service = EventService(db)
    count = await service.empty_trash()
    return {"deleted_count": count}
