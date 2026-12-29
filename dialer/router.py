"""
backend/dialer/router.py

FastAPI router for the manager-facing dialer surfaces.

- GET  /api/dialer/active-calls    (manager/admin)
- POST /api/dialer/coaching/join   (manager/admin)

Both are gated by require_manager_or_admin and scoped via
get_scoped_operator_ids: managers see/join only calls from themselves and
their direct reports; admins see/join every active call in the organization.
Thin HTTP layer — all logic lives in dialer/service.py and the telephony
service in twilio_integration/.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_current_user,
    get_db,
    get_scoped_operator_ids,
    require_manager_or_admin,
)
from core.errors import problem as create_problem_detail
from core.ownership import OwnershipTargetInvalidError, validate_owner_operator
from dialer.schemas import (
    ActiveCallResponse,
    CoachingJoinRequest,
    CoachingJoinResponse,
    NextContactRequest,
    NextContactResponse,
    CampaignDispatchCheckRequest,
    CampaignDispatchCheckResponse,
    QueueEligibilityResponse,
    QueueReservationInfo,
    ReleaseReservationRequest,
    RenewReservationResponse,
    ReservationReleaseResponse,
)
from dialer.service import DialerQueueService, DialerService
from agents.schemas import AgentResponse
from buyers.schemas import BuyerResponse
from leads.schemas import LeadResponse


router = APIRouter(prefix="/api/dialer", tags=["dialer"])

_ENTITY_SCOPE_FIELD = {
    "lead": ("prospect_dialer_access", "prospect"),
    "agent": ("agent_dialer_access", "agent"),
    "buyer": ("buyer_dialer_access", "buyer"),
}


def _forbidden(request: Request, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=detail,
            instance=request.url.path,
        ),
    )


def _require_entity_scope(request: Request, user: dict, entity_type: str) -> None:
    if user.get("role") == ROLE_ADMIN:
        return
    field, label = _ENTITY_SCOPE_FIELD[entity_type]
    if not user.get(field):
        raise _forbidden(
            request,
            f"You do not have {label} dialer access. Contact your administrator.",
        )


def _serialize_contact(entity_type: str, row: dict) -> dict:
    """Normalize the allocated row through the domain response schema."""
    if entity_type == "lead":
        return LeadResponse(**row).model_dump()
    if entity_type == "agent":
        return AgentResponse(**row).model_dump()
    return BuyerResponse(**row).model_dump()


@router.get(
    "/active-calls",
    response_model=list[ActiveCallResponse],
    summary="List live calls (manager/admin)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def list_active_calls(
    request: Request,
    current_user: dict = Depends(require_manager_or_admin),
):
    """
    GET /api/dialer/active-calls

    Live call sessions currently in a Twilio conference, scoped by
    get_scoped_operator_ids (managers: self + direct reports; admins: all).
    """
    db = get_db(request)
    operator_ids = await get_scoped_operator_ids(current_user, db)
    service = DialerService(db)
    calls = await service.list_active_calls(
        operator_ids,
        current_user.get("organization_id"),
    )
    return [ActiveCallResponse(**call) for call in calls]


@router.post(
    "/coaching/join",
    response_model=CoachingJoinResponse,
    summary="Join a live call (listen / whisper / barge)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        404: {"description": "Active call not found"},
        422: {"description": "Input Validation Failed"},
    },
)
async def coaching_join(
    data: CoachingJoinRequest,
    request: Request,
    current_user: dict = Depends(require_manager_or_admin),
):
    """
    POST /api/dialer/coaching/join

    Returns the WebRTC token + conference details that connect the manager's
    browser to the live call with the requested mode:
    - listen:  manager hears the call, no one hears them
    - whisper: manager + agent converse privately over the live call
    - barge:   full 3-way conversation
    Rejects (403) calls outside the manager's scoped team; employees are
    rejected by require_manager_or_admin.
    """
    db = get_db(request)
    service = DialerService(db)

    session = await service.get_active_call(data.call_id)
    if not session:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="No active call with that id.",
                instance=request.url.path,
            ),
        )

    # Data scoping: the call's operator must be inside the caller's scope
    # (admins bypass via None), and sessions never cross organizations.
    operator_ids = await get_scoped_operator_ids(current_user, db)
    if operator_ids is not None and session.get("operator_id") not in operator_ids:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You can only join calls from operators in your team.",
                instance=request.url.path,
            ),
        )
    if (
        current_user.get("organization_id")
        and session.get("organization_id") != current_user.get("organization_id")
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You cannot join calls outside your organization.",
                instance=request.url.path,
            ),
        )

    result = service.join_coaching(session, data.mode, current_user)
    return CoachingJoinResponse(**result)


@router.post(
    "/queue/next",
    response_model=NextContactResponse,
    summary="Atomically allocate the next eligible contact for this representative",
)
async def next_queue_contact(
    request: Request,
    data: NextContactRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/dialer/queue/next

    Shared Queue (mode=shared) allocates unassigned agents/buyers or eligible
    prospects; My Queue (mode=mine) allocates contacts owned by the caller;
    mode=owner lets managers/admins cover another representative's queue
    without transferring ownership. Every returned contact carries an active
    contact-level reservation held by the caller.
    """
    _require_entity_scope(request, current_user, data.entity_type)
    db = request.app.state.db

    if data.mode == "owner" and data.owner_operator_id != current_user.get("operator_id"):
        if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
            raise _forbidden(
                request,
                "Only a manager or administrator can work another representative's queue.",
            )
        if not data.owner_operator_id:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=create_problem_detail(
                    status_code=422,
                    error_type="https://dba-system.example.com/errors/validation",
                    title="Validation Error",
                    detail="owner_operator_id is required when mode is 'owner'.",
                    instance=request.url.path,
                ),
            )
        try:
            await validate_owner_operator(
                db, data.owner_operator_id, current_user.get("organization_id")
            )
        except OwnershipTargetInvalidError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=create_problem_detail(
                    status_code=422,
                    error_type="https://dba-system.example.com/errors/validation",
                    title="Validation Error",
                    detail=str(exc),
                    instance=request.url.path,
                ),
            )
        scoped = await get_scoped_operator_ids(current_user, db)
        if scoped is not None and data.owner_operator_id not in scoped:
            raise _forbidden(request, "That representative is outside your team scope.")

    try:
        result = await DialerQueueService(db).acquire_next(
            current_user=current_user,
            entity_type=data.entity_type,
            list_id=data.list_id,
            market=data.market,
            mode=data.mode,
            owner_operator_id=data.owner_operator_id,
            exclude_ids=data.exclude_ids,
            ad_hoc=data.ad_hoc,
            filters=data.filters,
            ttl_seconds=data.ttl_seconds,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )

    if not result:
        return NextContactResponse(entity_type=data.entity_type, contact=None, reservation=None)

    return NextContactResponse(
        entity_type=result["entity_type"],
        contact=_serialize_contact(result["entity_type"], result["contact"]),
        reservation=QueueReservationInfo(**result["reservation"]),
    )


@router.post(
    "/reservations/{reservation_id}/release",
    response_model=ReservationReleaseResponse,
    summary="Release a contact reservation held by the caller",
)
async def release_reservation(
    request: Request,
    reservation_id: str,
    current_user: dict = Depends(get_current_user),
):
    db = request.app.state.db
    released = await DialerQueueService(db).release_reservation(
        reservation_id,
        operator_id=current_user.get("operator_id"),
        is_admin=current_user.get("role") == ROLE_ADMIN,
        reason="released",
    )
    return ReservationReleaseResponse(released=released)


@router.post(
    "/reservations/{reservation_id}/renew",
    response_model=RenewReservationResponse,
    summary="Renew a contact reservation held by the caller",
)
async def renew_reservation(
    request: Request,
    reservation_id: str,
    current_user: dict = Depends(get_current_user),
):
    db = request.app.state.db
    row = await DialerQueueService(db).renew_reservation(
        reservation_id, operator_id=current_user.get("operator_id")
    )
    return RenewReservationResponse(
        renewed=row is not None,
        expires_at=row.get("expires_at") if row else None,
    )


@router.post(
    "/reservations/release",
    response_model=ReservationReleaseResponse,
    summary="Release the active reservation for a contact",
)
async def release_entity_reservation(
    request: Request,
    data: ReleaseReservationRequest,
    current_user: dict = Depends(get_current_user),
):
    db = request.app.state.db
    queue = DialerQueueService(db)
    if data.reservation_id:
        released = await queue.release_reservation(
            data.reservation_id,
            operator_id=current_user.get("operator_id"),
            is_admin=current_user.get("role") == ROLE_ADMIN,
            reason=data.reason or "released",
        )
        return ReservationReleaseResponse(released=released)
    if not data.entity_type or not data.entity_id:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail="reservation_id or both entity_type and entity_id are required.",
                instance=request.url.path,
            ),
        )
    _require_entity_scope(request, current_user, data.entity_type)
    released = await queue.release_active_for_entity(
        data.entity_type,
        data.entity_id,
        operator_id=current_user.get("operator_id"),
        is_admin=current_user.get("role") == ROLE_ADMIN,
        reason=data.reason or "released",
    )
    return ReservationReleaseResponse(released=released)


@router.post("/queue/eligibility", response_model=QueueEligibilityResponse)
async def get_queue_eligibility(
    request: Request,
    data: NextContactRequest,
    current_user: dict = Depends(get_current_user),
):
    """Backend-derived counts/explanations for an empty Power Dialer queue."""
    _require_entity_scope(request, current_user, data.entity_type)
    db = get_db(request)
    if data.mode == "owner" and data.owner_operator_id != current_user.get("operator_id"):
        if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
            raise _forbidden(request, "Only a manager or administrator can inspect another representative's queue.")
        if not data.owner_operator_id:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=create_problem_detail(
                    422, "https://dba-system.example.com/errors/validation",
                    "Validation Error", "owner_operator_id is required when mode is 'owner'.",
                    request.url.path,
                ),
            )
        try:
            await validate_owner_operator(db, data.owner_operator_id, current_user.get("organization_id"))
        except OwnershipTargetInvalidError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=create_problem_detail(
                    422, "https://dba-system.example.com/errors/validation",
                    "Validation Error", str(exc), request.url.path,
                ),
            )
        scoped = await get_scoped_operator_ids(current_user, db)
        if scoped is not None and data.owner_operator_id not in scoped:
            raise _forbidden(request, "That representative is outside your team scope.")
    from dialer.queue_eligibility import inspect_queue_eligibility

    try:
        result = await inspect_queue_eligibility(
            db,
            current_user=current_user,
            entity_type=data.entity_type,
            list_id=data.list_id,
            market=data.market,
            mode=data.mode,
            owner_operator_id=data.owner_operator_id,
            exclude_ids=data.exclude_ids,
            ad_hoc=data.ad_hoc,
            filters=data.filters,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation",
                "Validation Error", str(exc), request.url.path,
            ),
        )
    return QueueEligibilityResponse(**result)


@router.post("/dispatch-check", response_model=CampaignDispatchCheckResponse)
async def check_campaign_dispatch(
    request: Request,
    data: CampaignDispatchCheckRequest,
    current_user: dict = Depends(get_current_user),
):
    """Preflight check before campaign/adhoc provider dispatch (advisory; the
    backend revalidates again immediately before the provider call)."""
    _require_entity_scope(request, current_user, data.entity_type)
    if data.dial_mode == "direct":
        return CampaignDispatchCheckResponse(allowed=True)
    db = get_db(request)
    entity_id = data.entity_id
    phone = data.to_number
    if not phone:
        table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[data.entity_type]
        col = "owner_phone" if data.entity_type == "lead" else "phone"
        row = await db.fetchrow(f"SELECT {col} AS phone FROM {table} WHERE id = $1", entity_id)
        if row:
            phone = row["phone"]
    from dialer.queue_eligibility import revalidate_campaign_dispatch

    # Ignore this operator's own unused prefetch hold for this contact; the
    # final dispatch revalidation excludes the specific reservation it is
    # transitioning. Other active holds/calls still block.
    exclude_res_id = None
    try:
        op_row = await db.fetchrow(
            "SELECT id FROM operators WHERE id = $1 OR LOWER(username) = LOWER($1) LIMIT 1",
            str(current_user.get("operator_id") or ""),
        )
        if op_row:
            res_row = await db.fetchrow(
                """
                SELECT id FROM contact_reservations
                WHERE operator_id = $1 AND entity_type = $2 AND entity_id = $3
                  AND status = 'active' AND confirmed_at IS NULL
                  AND call_sid IS NULL AND initiation_call_sid IS NULL
                  AND purpose = 'campaign'
                LIMIT 1
                """,
                str(op_row["id"]), data.entity_type, entity_id,
            )
            if res_row:
                exclude_res_id = res_row["id"]
    except Exception:
        exclude_res_id = None

    result = await revalidate_campaign_dispatch(
        db,
        entity_type=data.entity_type,
        entity_id=entity_id,
        phone=phone,
        organization_id=current_user.get("organization_id"),
        operator_id=current_user.get("operator_id"),
        operator_role=current_user.get("role"),
        queue_mode=data.queue_mode,
        queue_owner_operator_id=data.queue_owner_operator_id,
        queue_list_id=data.queue_list_id,
        exclude_reservation_id=exclude_res_id,
    )
    return CampaignDispatchCheckResponse(**result)
