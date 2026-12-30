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

Event visibility is domain-scoped (Task 0.8, admins bypass): lead-owned events
require prospect access, agent-owned events require agent access, and
buyer-owned events require buyer access. Creating, filtering or mutating an
event in a domain the caller lacks scope for is rejected 403, and unfiltered
or trash reads hide out-of-scope domains.

Thin HTTP layer: all database operations live in events/service.py.
"""

from __future__ import annotations
import math

from fastapi import APIRouter, Depends, HTTPException, Request, status, Query
from fastapi.responses import Response
from typing import Optional

from communications.obligations import ObligationConflict, ObligationForbidden, ObligationInvalid
from core.deps import (
    get_db,
    get_current_user,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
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
    EventAssigneeUnavailableError,
    EventOwnerUnavailableError,
    EventService,
    EventValidationError,
)


router = APIRouter(prefix="/api", tags=["events"])


def _event_scope_kwargs(user: dict) -> dict:
    """Domain visibility flags for EventService (admins bypass all scopes)."""
    return {
        "include_lead_events": has_prospect_access(user),
        "include_agent_events": has_agent_access(user),
        "include_buyer_events": has_buyer_access(user),
    }


def _callback_exception_to_http(exc: Exception, instance: str) -> HTTPException:
    if isinstance(exc, ObligationConflict):
        return HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                409, "https://dba-system.example.com/errors/callback-conflict",
                "Callback Conflict", str(exc), instance,
            ),
        )
    if isinstance(exc, ObligationForbidden):
        return HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                403, "https://dba-system.example.com/errors/forbidden",
                "Forbidden", str(exc), instance,
            ),
        )
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=create_problem_detail(
            422, "https://dba-system.example.com/errors/validation-error",
            "Validation Error", str(exc), instance,
        ),
    )


def _require_event_domain_scope(request: Request, user: dict, *, lead_id=None, agent_id=None, buyer_id=None) -> None:
    """403 when a caller references an event domain they lack scope for."""
    checks = (
        ("prospect", lead_id, has_prospect_access(user)),
        ("agent", agent_id, has_agent_access(user)),
        ("buyer", buyer_id, has_buyer_access(user)),
    )
    for domain, owner_id, allowed in checks:
        if owner_id is not None and not allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    status_code=403,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail=(
                        f"You do not have {domain} dialer access. "
                        "Contact your administrator."
                    ),
                    instance=request.url.path,
                ),
            )


async def _validate_appointment_evidence(db, organization_id, existing: dict, evidence_type: str, evidence_id: str) -> None:
    """Validate linked outcome evidence exists in org and matches the contact."""
    allowed = {"call_log", "sms_message", "document", "note"}
    if evidence_type not in allowed:
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation-error",
                "Validation Error",
                "Unsupported completion evidence type. Use call_log, sms_message, document, or note.",
                f"/api/events/{existing.get('id')}",
            ),
        )
    evidence_id = (evidence_id or "").strip()
    if len(evidence_id) < 1:
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation-error",
                "Validation Error", "Evidence reference is required.",
                f"/api/events/{existing.get('id')}",
            ),
        )
    if evidence_type == "note":
        if len(evidence_id) < 3:
            raise HTTPException(
                status_code=422,
                detail=create_problem_detail(
                    422, "https://dba-system.example.com/errors/validation-error",
                    "Validation Error", "Evidence reference must be descriptive.",
                    f"/api/events/{existing.get('id')}",
                ),
            )
        return
    event_lead = existing.get("lead_id")
    event_agent = existing.get("agent_id")
    event_buyer = existing.get("buyer_id")
    if evidence_type == "call_log":
        row = await db.fetchrow(
            "SELECT organization_id, lead_id, agent_id, buyer_id FROM call_logs WHERE id = $1",
            evidence_id,
        )
        if not row:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked call log was not found.", f"/api/events/{existing.get('id')}"))
        if organization_id and row["organization_id"] != organization_id:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked call log belongs to another organization.", f"/api/events/{existing.get('id')}"))
        matches = (
            (event_lead is not None and row.get("lead_id") == event_lead)
            or (event_agent is not None and row.get("agent_id") == event_agent)
            or (event_buyer is not None and row.get("buyer_id") == event_buyer)
        )
        if not matches:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked call log is not associated with this appointment's contact.", f"/api/events/{existing.get('id')}"))
        return
    if evidence_type == "document":
        row = await db.fetchrow(
            "SELECT organization_id, lead_id, agent_id FROM documents WHERE id = $1 AND deleted_at IS NULL",
            evidence_id,
        )
        if not row:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked document was not found.", f"/api/events/{existing.get('id')}"))
        if organization_id and row["organization_id"] != organization_id:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked document belongs to another organization.", f"/api/events/{existing.get('id')}"))
        matches = (
            (event_lead is not None and row.get("lead_id") == event_lead)
            or (event_agent is not None and row.get("agent_id") == event_agent)
        )
        if not matches:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked document is not associated with this appointment's contact.", f"/api/events/{existing.get('id')}"))
        return
    if evidence_type == "sms_message":
        row = await db.fetchrow(
            """
            SELECT m.organization_id, conv.entity_id
            FROM sms_messages m
            LEFT JOIN sms_conversations conv ON conv.id = m.conversation_id
            WHERE m.id = $1
            """,
            evidence_id,
        )
        if not row:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked SMS message was not found.", f"/api/events/{existing.get('id')}"))
        if organization_id and row["organization_id"] != organization_id:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked SMS message belongs to another organization.", f"/api/events/{existing.get('id')}"))
        event_contact = event_lead or event_agent or event_buyer
        if not event_contact or row.get("entity_id") != event_contact:
            raise HTTPException(status_code=422, detail=create_problem_detail(422, "https://dba-system.example.com/errors/validation-error", "Validation Error", "Linked SMS message is not associated with this appointment's contact.", f"/api/events/{existing.get('id')}"))
        return


async def _manager_team_scope(db, current_user: dict) -> tuple[set[str], set[str]]:
    actor_id = current_user.get("operator_id")
    org = current_user.get("organization_id")
    rows = await db.fetch(
        """
        SELECT id, username FROM operators
        WHERE manager_id = $1 AND deleted_at IS NULL
          AND ($2::TEXT IS NULL OR organization_id = $2)
        """,
        actor_id, org,
    )
    ids = {actor_id} if actor_id else set()
    usernames = {current_user.get("username") or current_user.get("sub")} - {None}
    for r in rows:
        ids.add(r["id"])
        if r.get("username"):
            usernames.add(r["username"])
    return ids, usernames


@router.post(
    "/events",
    response_model=None,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new event",
    description=(
        "Creates a polymorphic event owned by exactly one resource. "
        "Provide exactly one of lead_id (lead follow-up), agent_id (agent meeting), "
        "or buyer_id (buyer follow-up), never more than one and never none. "
        "assigned_operator_id optionally names the operator the appointment is "
        "for (defaults to the caller). "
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
    - Response 403 when scheduling an event for a domain the caller lacks scope for
    - Response 404 when the buyer is missing, soft-deleted, or outside the org
    """
    _require_event_domain_scope(
        request, current_user,
        lead_id=data.lead_id, agent_id=data.agent_id, buyer_id=data.buyer_id,
    )
    service = EventService(get_db(request))
    try:
        event = await service.create_event(
            data,
            operator_id=current_user.get("sub"),
            organization_id=current_user.get("organization_id"),
            # Appointments default to the creating operator unless the caller
            # picked someone else (any operator in the same org is allowed).
            assigned_operator_id=data.assigned_operator_id or current_user.get("operator_id"),
            actor_operator_id=current_user.get("operator_id"),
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
    except EventAssigneeUnavailableError as exc:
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
        **_event_scope_kwargs(current_user),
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
    or date (YYYY-MM-DD). Events in domains the caller lacks scope for are
    hidden; filtering by lead/agent/buyer id requires the matching scope.
    """
    _require_event_domain_scope(
        request, current_user, lead_id=lead_id, agent_id=agent_id, buyer_id=buyer_id,
    )
    service = EventService(get_db(request))
    events = await service.get_events(
        agent_id=agent_id, lead_id=lead_id, buyer_id=buyer_id, date=date,
        organization_id=current_user.get("organization_id"),
        **_event_scope_kwargs(current_user),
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
    """PATCH /api/events/{id} - Update event notes, time, or lifecycle."""
    service = EventService(get_db(request))
    existing = await service._fetch_event(
        event_id,
        organization_id=current_user.get("organization_id"),
        **_event_scope_kwargs(current_user),
    )
    if not existing:
        raise not_found("Event not found", f"/api/events/{event_id}")
    _require_event_domain_scope(
        request, current_user,
        lead_id=existing.get("lead_id"),
        agent_id=existing.get("agent_id"),
        buyer_id=existing.get("buyer_id"),
    )

    # Phase 4C authorization: appointment completion/correction is limited to
    # the assigned/booked/conducting employee (or creator) and manager/admin.
    # Follow-up and callback events keep their existing domain-scope mutation
    # behavior (legacy tests and workflows depend on it).
    is_appointment_event = str(existing.get("event_purpose") or "follow_up") == "appointment"
    touches_appointment_outcome = bool(
        is_appointment_event
        and (
            data.status is not None
            or data.conducted_by_operator_id is not None
            or data.completion_evidence_type is not None
            or data.completion_evidence_id is not None
            or data.event_time is not None
            or (
                data.assigned_operator_id is not None
                and data.assigned_operator_id != existing.get("assigned_operator_id")
            )
            or (data.notes is not None and str(existing.get("status") or "") in ("Completed", "No Show", "Canceled"))
        )
    )
    role = current_user.get("role")
    db = get_db(request)
    allowed_ids = {
        existing.get("assigned_operator_id"),
        existing.get("booked_by_operator_id"),
        existing.get("conducted_by_operator_id"),
        existing.get("completed_by_operator_id"),
        existing.get("no_show_by_operator_id"),
    }
    allowed_ids.discard(None)
    creator_username = existing.get("operator_id")
    actor_id = current_user.get("operator_id")
    username = current_user.get("username") or current_user.get("sub")
    if touches_appointment_outcome:
        if role == "admin":
            authorized = True
        elif role == "manager":
            team_ids, team_usernames = await _manager_team_scope(db, current_user)
            authorized = bool(allowed_ids & team_ids) or (creator_username in team_usernames if creator_username else False)
        else:
            authorized = (actor_id in allowed_ids) or (creator_username is not None and creator_username == username)
        if not authorized:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=create_problem_detail(
                    403,
                    "https://dba-system.example.com/errors/forbidden",
                    "Forbidden",
                    "Only the assigned, booking, or conducting employee (or their manager), or an administrator may complete, reschedule, or correct this appointment.",
                    request.url.path,
                ),
            )

    evidence_type = data.completion_evidence_type
    evidence_id = data.completion_evidence_id
    if (evidence_type is None) != (evidence_id is None):
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation-error",
                "Validation Error",
                "completion_evidence_type and completion_evidence_id must be provided together.",
                request.url.path,
            ),
        )
    if evidence_type is not None and evidence_id is not None:
        await _validate_appointment_evidence(
            db, current_user.get("organization_id"), existing, evidence_type, evidence_id
        )
    if (
        is_appointment_event
        and data.status == "Completed"
        and data.status != existing.get("status")
    ):
        conducting = data.conducted_by_operator_id or existing.get("conducted_by_operator_id")
        if not conducting:
            raise HTTPException(
                status_code=422,
                detail=create_problem_detail(
                    422, "https://dba-system.example.com/errors/validation-error",
                    "Validation Error",
                    "Marking an appointment Completed requires the conducting employee.",
                    request.url.path,
                ),
            )

    if (
        is_appointment_event
        and data.status in ("Completed", "No Show")
        and data.status != existing.get("status")
    ):
        has_note = bool(data.notes and data.notes.strip())
        has_evidence = bool(evidence_type and evidence_id)
        if not (has_note or has_evidence):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=create_problem_detail(
                    422,
                    "https://dba-system.example.com/errors/validation-error",
                    "Outcome note or evidence required",
                    "Marking an appointment Completed or No Show requires a brief outcome note or linked evidence.",
                    request.url.path,
                ),
            )

    try:
        event = await service.update_event(
            event_id, data, organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
            **_event_scope_kwargs(current_user),
        )
    except EventValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                422,
                "https://dba-system.example.com/errors/validation",
                "Input Validation Failed",
                str(exc),
                request.url.path,
            ),
        ) from exc
    except EventAssigneeUnavailableError as exc:
        raise not_found(str(exc), request.url.path) from exc
    except (ObligationConflict, ObligationForbidden, ObligationInvalid) as exc:
        raise _callback_exception_to_http(exc, f"/api/events/{event_id}") from exc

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
        actor_operator_id=current_user.get("operator_id"),
        actor_username=current_user.get("username"),
        **_event_scope_kwargs(current_user),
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
        **_event_scope_kwargs(current_user),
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
    try:
        deleted = await service.permanent_delete_event(
            event_id, organization_id=current_user.get("organization_id"),
            **_event_scope_kwargs(current_user),
        )
    except (ObligationConflict, ObligationForbidden, ObligationInvalid) as exc:
        raise _callback_exception_to_http(exc, f"/api/events/{event_id}/permanent") from exc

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
        **_event_scope_kwargs(current_user),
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
        **_event_scope_kwargs(current_user),
    )
    return {"restored_count": count}

@router.post("/events/trash/bulk-permanent-delete", summary="Bulk permanent delete events")
async def bulk_permanent_delete_events(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    try:
        count = await service.bulk_permanent_delete(
            data.ids, organization_id=current_user.get("organization_id"),
            **_event_scope_kwargs(current_user),
        )
    except (ObligationConflict, ObligationForbidden, ObligationInvalid) as exc:
        raise _callback_exception_to_http(exc, "/api/events/trash/bulk-permanent-delete") from exc
    return {"deleted_count": count}

@router.post("/events/trash/empty", summary="Empty the trash for events")
async def empty_events_trash(
    request: Request,
    current_user: dict = Depends(get_current_user)
):
    service = EventService(get_db(request))
    try:
        count = await service.empty_trash(
            organization_id=current_user.get("organization_id"),
            **_event_scope_kwargs(current_user),
        )
    except (ObligationConflict, ObligationForbidden, ObligationInvalid) as exc:
        raise _callback_exception_to_http(exc, "/api/events/trash/empty") from exc
    return {"deleted_count": count}
