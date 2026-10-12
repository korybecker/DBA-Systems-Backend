"""
backend/sms/router.py

FastAPI router for the SMS Messaging Service.

Thin HTTP layer: parses request bodies, delegates to SmsService, maps
domain exceptions to RFC 7807 Problem Details. All SQL and business rules
live in sms/service.py.

Endpoints (all Depends(get_current_user) except the Twilio-originated
webhooks, which live in twilio_integration/router.py):
- POST   /api/sms                     1:1 send (per-kind scope gate)
- POST   /api/sms/batch               202 batch text (mixed-kind scope skips)
- GET    /api/sms/conversations       paginated rail (unread / kind filters,
                                     plus entity_kind+entity_id thread lookup)
- GET    /api/sms/conversations/{id}/messages   paginated thread
- POST   /api/sms/conversations/{id}/read       204 mark read
- GET    /api/sms/unread-counts       {total, by_kind} for nav dot + rail

Static paths are declared before parameterized ones (root AGENTS.md
route-ordering rule).
"""

from __future__ import annotations

import math

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, Response, status

from core.deps import ROLE_ADMIN, get_current_user, get_db
from core.errors import not_found, problem as create_problem_detail
from sms.schemas import (
    SmsBatchRequest,
    SmsBatchResponse,
    SmsConversationItem,
    SmsListResponse,
    SmsMessageItem,
    SmsMessagesResponse,
    SmsSendRequest,
    SmsUnreadCounts,
    VALID_ENTITY_KINDS,
)
from sms.service import SmsBatchTooLarge, SmsContactUnavailable, SmsOptedOut, SmsService

router = APIRouter(prefix="/api/sms", tags=["sms"])


def _send_scope_gate(request: Request, user: dict, kind: str) -> None:
    """Per-kind domain scope for 1:1 sends (admins bypass; buyer = admin-only)."""
    if user.get("role") == ROLE_ADMIN:
        return
    field = {
        "prospect": "prospect_dialer_access",
        "agent": "agent_dialer_access",
    }.get(kind)
    if kind == "buyer" or (field and not user.get(field, False)):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=f"You do not have access to text {kind} contacts. Contact your administrator.",
                instance=request.url.path,
            ),
        )


@router.post(
    "",
    response_model=SmsMessageItem,
    summary="Send a 1:1 SMS to an agent, prospect, or buyer",
)
async def send_sms(
    request: Request,
    data: SmsSendRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/sms  {entity_kind, entity_id, body}

    Sends one message through the Twilio Messaging Service and records the
    conversation + message + message_logs mirror. 403 when the contact opted
    out, 409 when the contact is unavailable (no phone / missing row).
    """
    _send_scope_gate(request, current_user, data.entity_kind)
    service = SmsService(get_db(request))
    try:
        message = await service.send_message(
            kind=data.entity_kind,
            entity_id=data.entity_id,
            body=data.body,
            operator_id=current_user.get("username"),
            organization_id=current_user.get("organization_id"),
        )
    except SmsOptedOut as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/sms-opted-out",
                title="Contact Opted Out",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except SmsContactUnavailable as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/sms-contact-unavailable",
                title="Contact Unavailable",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return SmsMessageItem(**message)


@router.post(
    "/batch",
    response_model=SmsBatchResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Queue a batch text to a mixed audience",
)
async def send_sms_batch(
    request: Request,
    data: SmsBatchRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/sms/batch  {template_key | body, recipients, list_ids?, include_all_contacts?}

    Resolves every recipient, skips out-of-scope / DNC / missing contacts
    (per-kind scope — a mixed batch never 403s the whole request), dedupes
    phone numbers batch-wide (one send per unique number), then queues the
    actual sends as a BackgroundTask. Returns 202 immediately with
    {queued_count, skipped_count, skipped}. `list_ids` marks the originating
    campaign lists as Texted (last_texted_at) on the sidebars. Fan-out is
    owner_phone-only unless `include_all_contacts` is set; either way the
    total send count is capped at BATCH_MAX_SENDS (422 when exceeded).
    """
    service = SmsService(get_db(request))
    try:
        return await service.send_batch(
            template_key=data.template_key,
            body=data.body,
            recipients=[r.model_dump() for r in data.recipients],
            list_ids=data.list_ids,
            include_all_contacts=data.include_all_contacts,
            user=current_user,
            background_tasks=background_tasks,
        )
    except SmsBatchTooLarge as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-batch-too-large",
                title="Batch Too Large",
                detail=str(exc),
                instance=request.url.path,
            ),
        )


@router.get(
    "/unread-counts",
    response_model=SmsUnreadCounts,
    summary="Unread SMS totals for the nav dot and rail",
)
async def get_unread_counts(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/sms/unread-counts

    Cheap aggregate polled by the Layout nav dot and the Messages rail.
    """
    service = SmsService(get_db(request))
    counts = await service.unread_counts(
        current_user["operator_id"], current_user.get("organization_id")
    )
    return SmsUnreadCounts(**counts)


@router.get(
    "/conversations",
    response_model=SmsListResponse,
    summary="List SMS conversations (Messages rail)",
)
async def list_conversations(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    only_unread: bool = Query(False),
    kind: str | None = Query(None),
    entity_kind: str | None = Query(None),
    entity_id: str | None = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/sms/conversations?page=&per_page=&only_unread=&kind=
        &entity_kind=&entity_id=

    Paginated, newest last_message_at first. `kind` filters to a single
    entity kind (agent|prospect|buyer|unknown). The rail lists conversations
    with an inbound reply — plus Facebook/Meta ad-lead outreach, which
    surfaces before a reply. Pass BOTH entity_kind AND entity_id to resolve
    one specific thread (the /messages deep-link lookup), which bypasses the
    rail rule entirely so any outbound-only thread can open.
    """
    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    if bool(entity_kind) != bool(entity_id):
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail="entity_kind and entity_id must be provided together.",
                instance=request.url.path,
            ),
        )
    target_kind = entity_kind or kind
    if target_kind and target_kind not in VALID_ENTITY_KINDS and target_kind != "unknown":
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=f"Invalid kind filter '{target_kind}'.",
                instance=request.url.path,
            ),
        )
    service = SmsService(get_db(request))
    items, total = await service.list_sms_conversations(
        current_user["operator_id"],
        current_user.get("organization_id"),
        page=page,
        per_page=per_page,
        only_unread=only_unread,
        kind_filter=kind,
        entity_kind=entity_kind,
        entity_id=entity_id,
    )
    return SmsListResponse(
        items=[SmsConversationItem(**i) for i in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=math.ceil(total / per_page) if total > 0 else 0,
    )


@router.get(
    "/conversations/{conversation_id}/messages",
    response_model=SmsMessagesResponse,
    summary="List messages in one thread",
)
async def get_conversation_messages(
    conversation_id: str,
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/sms/conversations/{conversation_id}/messages?page=&per_page=

    Oldest-first on the wire. 404 when the conversation is missing or outside
    the caller's organization. Read-marking is NOT implied — navigation alone
    must not spam writes; the frontend POSTs /read explicitly.
    """
    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    service = SmsService(get_db(request))
    result = await service.get_sms_messages(
        conversation_id,
        current_user["operator_id"],
        current_user.get("organization_id"),
        page=page,
        per_page=per_page,
    )
    if result is None:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    items, total = result
    return SmsMessagesResponse(
        items=[SmsMessageItem(**i) for i in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=math.ceil(total / per_page) if total > 0 else 0,
    )


@router.post(
    "/conversations/{conversation_id}/read",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Mark one conversation read for the caller",
)
async def mark_conversation_read(
    conversation_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/sms/conversations/{conversation_id}/read

    Upserts the caller's read cursor to the thread's newest message. 404 when
    the conversation is missing or outside the caller's organization.
    """
    service = SmsService(get_db(request))
    ok = await service.mark_conversation_read(
        conversation_id, current_user["operator_id"]
    )
    if not ok:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
