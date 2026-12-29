"""
backend/callbacks/router.py

Thin HTTP surface for Phase 2C callback operations (REQUIREMENTS.md Phase 2C). All authorization,
validation, SQL, state transitions, event synchronization, and notification
rules live in callbacks/service.py. Errors are RFC 7807 Problem Details.
"""

from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from callbacks.schemas import (
    AddNoteRequest,
    AssignCallbackRequest,
    AssociateContactRequest,
    CallbackDetailResponse,
    CallbackListResponse,
    CallbackSummaryResponse,
    CallbackWorkflowConfigResponse,
    ReservationListResponse,
    ReleaseStaleReservationRequest,
    ReservationReleaseDetailResponse,
    ClassifyPhoneRequest,
    ClearClassificationRequest,
    CreateContactFromCallbackRequest,
    DismissCallbackRequest,
    ForwardedCallReviewRequest,
    ForwardedReviewResponse,
    KeepOutstandingRequest,
    LegacyReviewActionRequest,
    LegacyReviewListResponse,
    LegacyReviewResolutionResponse,
    NoteResponse,
    OpenCallbackMatchResponse,
    PrepareCallResponse,
    ReleaseCallbackRequest,
    ReleaseReservationResponse,
    ReopenCallbackRequest,
    RescheduleCallbackRequest,
    ResolveCallbackRequest,
    ScheduleCallbackRequest,
    TimelineResponse,
)
from callbacks.service import CallbackService, get_ring_config, overdue_grace_minutes, overdue_worker_enabled
from calls.service import CallsForbidden, CallsNotFound
from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    ObligationNotFound,
)
from core.deps import get_current_user, get_db, require_not_demo
from core.errors import problem as create_problem_detail

router = APIRouter(prefix="/api/callbacks", tags=["callbacks"])
logger = logging.getLogger(__name__)


def _problem(status_code: int, slug: str, title: str, detail: str, instance: str) -> HTTPException:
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
    """Translate domain exceptions into RFC 7807 without leaking exception text."""
    logger.warning("Callback request failed at %s: %s", instance, type(exc).__name__, exc_info=exc)
    if isinstance(exc, (ObligationForbidden, CallsForbidden)):
        return _problem(
            403, "forbidden", "Forbidden",
            "You are not authorized to perform this callback action.", instance,
        )
    if isinstance(exc, (ObligationNotFound, CallsNotFound)):
        return _problem(
            404, "not-found", "Resource Not Found",
            "The requested callback resource was not found.", instance,
        )
    if isinstance(exc, ObligationConflict):
        return _problem(
            409, "callback-conflict", "Callback Conflict",
            "The callback changed or another employee is handling this communication. Refresh and try again.",
            instance,
        )
    if isinstance(exc, ObligationInvalid):
        return _problem(
            422, "validation-error", "Validation Error",
            "The callback request could not be validated.", instance,
        )
    raise exc


# ── Static routes first (before /{obligation_id}) ────────────────────────


@router.get("/summary", response_model=CallbackSummaryResponse, status_code=status.HTTP_200_OK, summary="Callback summary")
async def callback_summary(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """Actionable/personal/unassigned/overdue/restricted counts for Calls UI."""
    service = CallbackService(get_db(request))
    try:
        return await service.get_summary(current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get("/config", response_model=CallbackWorkflowConfigResponse, status_code=status.HTTP_200_OK, summary="Effective callback workflow activation configuration")
async def callback_workflow_config(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """Expose the effective activation state so navigation and legacy fallbacks
    stay consistent with backend routing/ingestion behavior."""
    from callbacks.service import callback_workflow_enabled

    ring = get_ring_config()
    return {
        "enabled": callback_workflow_enabled(),
        "priority_ring_seconds": ring["priority_seconds"],
        "pool_ring_seconds": ring["pool_seconds"],
        "overdue_grace_minutes": overdue_grace_minutes(),
        "overdue_worker_enabled": overdue_worker_enabled(),
    }


@router.get("/reservations", response_model=ReservationListResponse, status_code=status.HTTP_200_OK, summary="List active dialing reservations in management scope")
async def list_callback_reservations(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = CallbackService(get_db(request))
    try:
        return await service.list_reservations(current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/reservations/{reservation_id}/release", response_model=ReservationReleaseDetailResponse, status_code=status.HTTP_200_OK, summary="Audited management release of a stale dialing reservation")
async def release_stale_reservation(
    reservation_id: str,
    req: ReleaseStaleReservationRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.release_stale_reservation(reservation_id, current_user, req.notes)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get("/open-match", response_model=OpenCallbackMatchResponse, status_code=status.HTTP_200_OK, summary="Open callback match")
async def open_callback_match(
    request: Request,
    phone: str = Query(..., min_length=1),
    contact_type: Optional[str] = Query(None),
    contact_id: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Find visible outstanding callback work for a phone/contact before direct dialing."""
    service = CallbackService(get_db(request))
    try:
        return await service.find_open_callback_match(
            current_user, phone=phone, contact_type=contact_type, contact_id=contact_id
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get("/legacy-review", response_model=LegacyReviewListResponse, status_code=status.HTTP_200_OK, summary="List legacy review")
async def list_legacy_review(
    request: Request,
    status_filter: str = Query("pending", alias="status"),
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """Manager/admin queue of ambiguous legacy callback-list entries."""
    service = CallbackService(get_db(request))
    try:
        return await service.list_legacy_review(
            current_user, status_filter=status_filter, page=max(1, page),
            per_page=min(max(1, per_page), 100),
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/legacy-review/{review_id}/resolve", response_model=LegacyReviewResolutionResponse, status_code=status.HTTP_200_OK, summary="Resolve legacy review")
async def resolve_legacy_review(
    review_id: str,
    req: LegacyReviewActionRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """Convert a legacy entry into a callback or dismiss/clean the legacy pointer."""
    service = CallbackService(get_db(request))
    try:
        return await service.resolve_legacy_review(
            review_id, current_user, action=req.action,
            contact_type=req.contact_type, contact_id=req.contact_id, notes=req.notes,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/forwarded/{call_id}/review", response_model=ForwardedReviewResponse, status_code=status.HTTP_200_OK, summary="Review forwarded call")
async def review_forwarded_call(
    call_id: str,
    req: ForwardedCallReviewRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """Confirm handling or create callback work for a forwarded, unconfirmed call."""
    service = CallbackService(get_db(request))
    try:
        return await service.review_forwarded_call(
            call_id, current_user, action=req.action, notes=req.notes
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get("", response_model=CallbackListResponse, status_code=status.HTTP_200_OK, summary="List callbacks")
async def list_callbacks(
    request: Request,
    state: str = Query("active"),
    responsibility: str = Query("all"),
    contact_type: Optional[str] = Query(None),
    restricted: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(25, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """Callback workspace list with lifecycle/restriction/responsibility filters."""
    service = CallbackService(get_db(request))
    try:
        return await service.list_callbacks(
            current_user,
            state=state,
            responsibility=responsibility,
            contact_type=contact_type,
            restricted=restricted,
            q=q,
            page=max(1, page),
            per_page=min(max(1, per_page), 100),
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


# ── Parameterized obligation routes ──────────────────────────────────────


@router.get("/{obligation_id}", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Get callback")
async def get_callback(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = CallbackService(get_db(request))
    try:
        return await service.get_obligation_detail(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.get("/{obligation_id}/timeline", response_model=TimelineResponse, status_code=status.HTTP_200_OK, summary="Get callback timeline")
async def get_callback_timeline(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = CallbackService(get_db(request))
    try:
        return await service.get_timeline(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/claim", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Claim callback")
async def claim_callback(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.claim(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/assign", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Assign callback")
async def assign_callback(
    obligation_id: str,
    req: AssignCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.assign(
            obligation_id, current_user, req.assigned_operator_id,
            source=req.source, note=req.note,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/release", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Release callback")
async def release_callback(
    obligation_id: str,
    req: ReleaseCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.release(obligation_id, current_user, note=req.note)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/schedule", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Schedule callback")
async def schedule_callback(
    obligation_id: str,
    req: ScheduleCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.schedule_callback(
            obligation_id, current_user,
            scheduled_for=req.scheduled_for, timezone_name=req.timezone,
            event_id=req.event_id, notes=req.notes,
            assigned_operator_id=req.assigned_operator_id,
            successful_contact=req.successful_contact,
            successful_contact_call_sid=req.successful_contact_call_sid,
            reschedule=False,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/reschedule", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Reschedule callback")
async def reschedule_callback(
    obligation_id: str,
    req: RescheduleCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.schedule_callback(
            obligation_id, current_user,
            scheduled_for=req.scheduled_for, timezone_name=req.timezone,
            event_id=req.event_id, notes=req.notes,
            assigned_operator_id=req.assigned_operator_id,
            successful_contact=req.successful_contact,
            successful_contact_call_sid=req.successful_contact_call_sid,
            reschedule=True,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/cancel-schedule", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Cancel callback schedule")
async def cancel_callback_schedule(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.cancel_schedule(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/note", response_model=NoteResponse, status_code=status.HTTP_200_OK, summary="Add callback note")
async def add_callback_note(
    obligation_id: str,
    req: AddNoteRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.add_note(
            obligation_id, current_user, req.body, body_format=req.body_format
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/resolve", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Resolve callback")
async def resolve_callback(
    obligation_id: str,
    req: ResolveCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.resolve(
            obligation_id, current_user,
            reason=req.reason, note=req.note, channel=req.channel,
            source_type=req.source_type, source_id=req.source_id,
            successful_contact=req.successful_contact,
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/dismiss", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Dismiss callback")
async def dismiss_callback(
    obligation_id: str,
    req: DismissCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.dismiss(
            obligation_id, current_user, reason=req.reason, notes=req.notes
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/reopen", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Reopen callback")
async def reopen_callback(
    obligation_id: str,
    req: ReopenCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.reopen(
            obligation_id, current_user, reason=req.reason, note=req.note
        )
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/associate", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Associate callback contact")
async def associate_callback_contact(
    obligation_id: str,
    req: AssociateContactRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.associate_contact(obligation_id, current_user, req)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/create-contact", response_model=CallbackDetailResponse, status_code=status.HTTP_201_CREATED, summary="Create contact from callback")
async def create_contact_from_callback(
    obligation_id: str,
    req: CreateContactFromCallbackRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.create_contact_from_callback(obligation_id, current_user, req)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/classify", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Classify callback phone")
async def classify_callback_phone(
    obligation_id: str,
    req: ClassifyPhoneRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.classify_phone(obligation_id, current_user, req)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/clear-classification", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Clear callback classification")
async def clear_callback_classification(
    obligation_id: str,
    req: ClearClassificationRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.clear_classification(obligation_id, current_user, req)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/prepare-call", response_model=PrepareCallResponse, status_code=status.HTTP_200_OK, summary="Prepare callback return")
async def prepare_callback_return(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """Atomically claim (if needed) and reserve the contact for a callback return."""
    service = CallbackService(get_db(request))
    try:
        return await service.prepare_return_call(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/release-reservation", response_model=ReleaseReservationResponse, status_code=status.HTTP_200_OK, summary="Release callback reservation")
async def release_callback_reservation(
    obligation_id: str,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.release_unused_reservation(obligation_id, current_user)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc


@router.post("/{obligation_id}/keep-outstanding", response_model=CallbackDetailResponse, status_code=status.HTTP_200_OK, summary="Keep callback outstanding")
async def keep_callback_outstanding(
    obligation_id: str,
    req: KeepOutstandingRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    service = CallbackService(get_db(request))
    try:
        return await service.keep_outstanding(obligation_id, current_user, req)
    except Exception as exc:
        raise _map_error(exc, request.url.path) from exc
