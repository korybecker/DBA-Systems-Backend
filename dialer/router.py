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

from core.deps import get_db, get_scoped_operator_ids, require_manager_or_admin
from core.errors import problem as create_problem_detail
from dialer.schemas import (
    ActiveCallResponse,
    CoachingJoinRequest,
    CoachingJoinResponse,
)
from dialer.service import DialerService


router = APIRouter(prefix="/api/dialer", tags=["dialer"])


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
