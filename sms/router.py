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

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    File,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
    status,
)

from core.deps import (
    ROLE_ADMIN,
    get_current_user,
    get_db,
    get_scoped_operator_ids,
    require_admin,
    require_not_demo,
)
from core.errors import not_found, problem as create_problem_detail
from core.ownership import OwnershipForbiddenError, OwnershipTargetInvalidError
from sms.schemas import (
    SmsAssociationRequest,
    SmsBatchRequest,
    SmsBatchResponse,
    SmsContactMessagesResponse,
    SmsContactSearchResponse,
    SmsClassifyRequest,
    SmsConversationAssignmentRequest,
    SmsConversationAssignmentResponse,
    SmsConversationItem,
    SmsConversationSendRequest,
    SmsDetachRequest,
    SmsDismissRequest,
    SmsDncRequest,
    SmsFlexibleResponse,
    SmsListResponse,
    SmsMeaningfulRequest,
    SmsMediaUploadResponse,
    SmsMessageItem,
    SmsMessagesResponse,
    SmsNoteCreateRequest,
    SmsReopenRequest,
    SmsResolveRequest,
    SmsResponseSettingsResponse,
    SmsResponseSettingsUpdate,
    SmsRetryRequest,
    SmsScheduleRequest,
    SmsSendRequest,
    SmsTemplateCreateRequest,
    SmsTemplateItem,
    SmsTemplateListResponse,
    SmsTemplateUpdateRequest,
    SmsUnreadCounts,
    SmsWorkspaceContextResponse,
    SmsWorkspaceListResponse,
    SmsWorkspaceSummaryResponse,
    VALID_ENTITY_KINDS,
)
from sms.access import SmsReplyForbidden
from sms.response import (
    MessageResponseConflict,
    MessageResponseError,
    MessageResponseForbidden,
    MessageResponseInvalid,
    MessageResponseNotFound,
    SmsResponseService,
)
from sms.workspace import SmsWorkspaceService
from sms.service import (
    SmsBatchTooLarge,
    SmsContactUnavailable,
    SmsMediaInvalid,
    SmsMediaTooLarge,
    SmsOptedOut,
    SmsService,
    SmsTemplateDuplicate,
    SmsTemplateInvalid,
    SmsTemplateNotFound,
)

router = APIRouter(prefix="/api/sms", tags=["sms"])


def _template_item(row: dict) -> SmsTemplateItem:
    """Map an sms_templates row to the API shape."""
    return SmsTemplateItem(
        id=str(row["id"]),
        organization_id=row.get("organization_id"),
        template_key=str(row["template_key"]),
        label=str(row["label"]),
        audience=row["audience"],
        body=str(row["body"]),
        version=int(row.get("version") or 1),
        is_active=bool(row.get("is_active")),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
    )


@router.get(
    "/templates",
    response_model=SmsTemplateListResponse,
    summary="List campaign text templates (org overrides shadowing globals)",
)
async def list_sms_templates(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/sms/templates

    Active templates resolved for the caller's org (an org row shadows the
    global seed of the same key). Drives the template pickers and the admin
    CRUD table. Read is available to every authenticated operator; writes are
    ADMIN-only.
    """
    service = SmsService(get_db(request))
    rows = await service.list_sms_templates(
        organization_id=current_user.get("organization_id")
    )
    return SmsTemplateListResponse(items=[_template_item(r) for r in rows])


@router.post(
    "/templates",
    response_model=SmsTemplateItem,
    status_code=status.HTTP_201_CREATED,
    summary="Create a campaign text template (ADMIN only)",
)
async def create_sms_template(
    request: Request,
    data: SmsTemplateCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/sms/templates

    Create a new template for the admin's org. 409 when the key already
    exists, 422 when the audience/body fails validation.
    """
    service = SmsService(get_db(request))
    try:
        row = await service.create_sms_template(
            template_key=data.template_key,
            label=data.label,
            audience=data.audience,
            body=data.body,
            organization_id=current_user.get("organization_id"),
            actor_id=current_user.get("operator_id"),
        )
    except SmsTemplateDuplicate as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/sms-template-duplicate",
                title="Template Already Exists",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except SmsTemplateInvalid as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-template-invalid",
                title="Invalid Template",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return _template_item(row)


@router.patch(
    "/templates/{template_key}",
    response_model=SmsTemplateItem,
    summary="Update a campaign text template (ADMIN only)",
)
async def update_sms_template(
    template_key: str,
    request: Request,
    data: SmsTemplateUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/sms/templates/{template_key}

    Edit label/audience/body/is_active (ADMIN only). The key is immutable
    (historical sends reference it). 404 when the key is unknown.
    """
    service = SmsService(get_db(request))
    patch = data.model_dump(exclude_unset=True)
    try:
        row = await service.update_sms_template(
            template_key=template_key,
            organization_id=current_user.get("organization_id"),
            actor_id=current_user.get("operator_id"),
            patch=patch,
        )
    except SmsTemplateInvalid as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-template-invalid",
                title="Invalid Template",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if row is None:
        raise not_found("Campaign template not found.", instance=request.url.path)
    return _template_item(row)


@router.delete(
    "/templates/{template_key}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Retire a campaign text template (ADMIN only)",
)
async def delete_sms_template(
    template_key: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    DELETE /api/sms/templates/{template_key}

    Soft-delete a template (ADMIN only). The row is never hard-deleted —
    historical message_logs keep the key for audit. 404 when the key is
    unknown.
    """
    service = SmsService(get_db(request))
    ok = await service.delete_sms_template(
        template_key=template_key,
        organization_id=current_user.get("organization_id"),
    )
    if not ok:
        raise not_found("Campaign template not found.", instance=request.url.path)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


def _allowed_conversation_kinds(user: dict) -> set[str]:
    """Conversation domains visible to a caller (Task 0.8 §11).

    Admins see every domain. Non-admins see only the domains matching their
    dialer scopes, plus 'unknown' inbound threads (unmatched numbers).
    """
    if user.get("role") == ROLE_ADMIN:
        return set(VALID_ENTITY_KINDS) | {"unknown"}
    allowed = {"unknown"}
    if user.get("prospect_dialer_access"):
        allowed.add("prospect")
    if user.get("agent_dialer_access"):
        allowed.add("agent")
    if user.get("buyer_dialer_access"):
        allowed.add("buyer")
    return allowed


def _scope_kinds_param(user: dict) -> list[str] | None:
    """allowed_kinds argument for SmsService (None = unrestricted admin)."""
    if user.get("role") == ROLE_ADMIN:
        return None
    return sorted(_allowed_conversation_kinds(user))


def _send_scope_gate(request: Request, user: dict, kind: str) -> None:
    """Per-kind domain scope for 1:1 sends (admins bypass)."""
    if user.get("role") == ROLE_ADMIN:
        return
    field = {
        "prospect": "prospect_dialer_access",
        "agent": "agent_dialer_access",
        "buyer": "buyer_dialer_access",
    }.get(kind)
    if not field or not user.get(field, False):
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
    current_user: dict = Depends(require_not_demo),
):
    """
    POST /api/sms  {entity_kind, entity_id, body?, media_ids?}

    Sends one message through the Twilio Messaging Service and records the
    conversation + message + message_logs mirror. `media_ids` attach images
    previously staged via POST /api/sms/media (body may be empty when media is
    present). 403 when the contact opted out, 409 when the contact is
    unavailable (no phone / missing row).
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
            media_ids=data.media_ids,
            client_request_id=data.client_request_id,
            contact_phone=data.contact_phone,
            reply_to_message_id=data.reply_to_message_id,
            retry_of_message_id=data.retry_of_message_id,
            sender_operator_id=current_user.get("operator_id"),
            actor=current_user,
        )
    except SmsReplyForbidden as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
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
    "/media",
    response_model=SmsMediaUploadResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Stage an image attachment for a text message (JPEG/PNG/GIF)",
)
async def upload_sms_media(
    request: Request,
    file: UploadFile = File(...),
    current_user: dict = Depends(require_not_demo),
):
    """
    POST /api/sms/media  (multipart, field `file`)

    Stages one outbound image attachment. Only JPEG, PNG, and GIF are accepted
    (422 otherwise) and the file must be <= 5 MB. The backend resizes/compresses
    the image before storing it and returns an id to pass back in
    SmsSendRequest.media_ids.
    """
    data = await file.read()
    service = SmsService(get_db(request))
    try:
        result = await service.store_upload(
            data=data,
            content_type=file.content_type,
            filename=file.filename,
            organization_id=current_user.get("organization_id"),
            actor_id=current_user.get("username"),
        )
    except SmsMediaInvalid as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-media-invalid",
                title="Unsupported Attachment",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except SmsMediaTooLarge as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-media-too-large",
                title="Attachment Too Large",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return SmsMediaUploadResponse(**result)


@router.get(
    "/media/{media_id}",
    summary="Stream a stored text-message attachment (authenticated)",
)
async def get_sms_media(
    request: Request,
    media_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/sms/media/{media_id}

    Streams one stored attachment inline. The client fetches this with its
    Authorization header into a blob URL, so the JWT never lands in an <img>
    query string and the bucket itself is never exposed. 404 when the
    attachment is missing or outside the caller's org scope.
    """
    service = SmsService(get_db(request))
    result = await service.get_sms_media(
        media_id,
        organization_id=current_user.get("organization_id"),
        allowed_kinds=_scope_kinds_param(current_user),
    )
    if result is None:
        raise not_found(detail="Attachment not found.", instance=request.url.path)
    content_type, filename, data = result
    headers = {"Cache-Control": "private, max-age=3600"}
    if filename:
        # Inline so the browser renders it; the filename is a display hint only.
        headers["Content-Disposition"] = f'inline; filename="{filename}"'
    return Response(
        content=data,
        media_type=content_type or "application/octet-stream",
        headers=headers,
    )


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
    current_user: dict = Depends(require_not_demo),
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
    except SmsTemplateNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/sms-template-not-found",
                title="Unknown Template",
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
        current_user["operator_id"],
        current_user.get("organization_id"),
        allowed_kinds=_scope_kinds_param(current_user),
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
    inbox: str | None = Query(
        None,
        description=(
            "Ownership-aware inbox filter: all (default), mine, unassigned, "
            "or a specific representative's operator id (managers/admins)."
        ),
    ),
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
    allowed_kinds = _allowed_conversation_kinds(current_user)
    if target_kind and target_kind not in allowed_kinds:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=(
                    f"You do not have access to {target_kind} conversations. "
                    "Contact your administrator."
                ),
                instance=request.url.path,
            ),
        )
    inbox_filter = None
    if isinstance(inbox, str) and inbox.strip():
        value = inbox.strip()
        if value == "all":
            inbox_filter = None
        elif value == "mine":
            inbox_filter = current_user.get("operator_id")
        elif value == "unassigned":
            inbox_filter = "__unassigned__"
        else:
            scoped = await get_scoped_operator_ids(
                current_user, request.app.state.db
            )
            if scoped is not None and value not in scoped:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=create_problem_detail(
                        status_code=403,
                        error_type="https://dba-system.example.com/errors/forbidden",
                        title="Forbidden",
                        detail="You cannot filter by a representative outside your scope.",
                        instance=request.url.path,
                    ),
                )
            inbox_filter = value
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
        allowed_kinds=_scope_kinds_param(current_user),
        inbox_filter=inbox_filter,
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
        allowed_kinds=_scope_kinds_param(current_user),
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


@router.put(
    "/conversations/{conversation_id}/assignment",
    response_model=SmsConversationAssignmentResponse,
    summary="Assign or clear conversation responsibility (never changes relationship ownership)",
)
async def assign_conversation(
    conversation_id: str,
    request: Request,
    data: SmsConversationAssignmentRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    PUT /api/sms/conversations/{conversation_id}/assignment

    Sets the explicit conversation inbox responsibility (operators.id) or
    clears it with null so the inbox falls back to the relationship owner.
    Reassigning another representative's conversation is restricted to
    managers/admins; covering a conversation does not touch the agent/buyer
    relationship owner.
    """
    service = SmsService(get_db(request))
    db = request.app.state.db
    scoped = await get_scoped_operator_ids(current_user, db)
    try:
        result = await service.assign_conversation(
            conversation_id,
            data.operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            allowed_kinds=_scope_kinds_param(current_user),
        )
    except OwnershipForbiddenError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except OwnershipTargetInvalidError as exc:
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
    if result is None:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    return SmsConversationAssignmentResponse(**result)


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
        conversation_id,
        current_user["operator_id"],
        organization_id=current_user.get("organization_id"),
        allowed_kinds=_scope_kinds_param(current_user),
    )
    if not ok:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ═══════════════════════════════════════════════════════════════════════════
# Phase 2E-2 response-management / workspace APIs
# ═══════════════════════════════════════════════════════════════════════════

def _raise_response_http(exc: Exception, request: Request):
    if isinstance(exc, MessageResponseNotFound):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Not Found",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if isinstance(exc, (MessageResponseForbidden, SmsReplyForbidden, SmsOptedOut)):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if isinstance(exc, (MessageResponseConflict, SmsContactUnavailable)):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/sms-response-conflict",
                title="Conflict",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if isinstance(exc, MessageResponseInvalid):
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
    raise exc


@router.get(
    "/response-settings",
    response_model=SmsResponseSettingsResponse,
    summary="Get SMS response SLA/business-hours settings",
)
async def get_sms_response_settings(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    return SmsResponseSettingsResponse(**await svc.get_settings(current_user.get("organization_id")))


@router.put(
    "/response-settings",
    response_model=SmsResponseSettingsResponse,
    summary="Update SMS response SLA/business-hours settings (admin)",
)
async def update_sms_response_settings(
    request: Request,
    data: SmsResponseSettingsUpdate,
    current_user: dict = Depends(require_admin),
):
    svc = SmsResponseService(get_db(request))
    updated = await svc.update_settings(
        current_user.get("organization_id"),
        data.model_dump(),
        actor_operator_id=current_user.get("operator_id"),
    )
    return SmsResponseSettingsResponse(**updated)


@router.get(
    "/workspace/conversations",
    response_model=SmsWorkspaceListResponse,
    summary="Messages workspace conversations (views, filters, search, SLA states)",
)
async def list_workspace_conversations(
    request: Request,
    view: str = Query("needs_response"),
    q: str | None = Query(None, max_length=200),
    entity_kind: str | None = Query(None),
    assignee_operator_id: str | None = Query(None),
    relationship_owner_operator_id: str | None = Query(None),
    unread_only: bool = Query(False),
    unknown_only: bool = Query(False),
    restricted_only: bool = Query(False),
    response_state: str | None = Query(None),
    sort: str | None = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(30, ge=1, le=100),
    current_user: dict = Depends(get_current_user),
):
    from sms.response import VALID_WORKSPACE_VIEWS

    view = (view or "needs_response").strip()
    if view not in VALID_WORKSPACE_VIEWS:
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=f"Unsupported view '{view}'.",
                instance=request.url.path,
            ),
        )
    allowed = _allowed_conversation_kinds(current_user)
    if entity_kind and entity_kind not in allowed:
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You do not have access to that conversation domain.",
                instance=request.url.path,
            ),
        )
    if assignee_operator_id:
        scoped = await get_scoped_operator_ids(current_user, request.app.state.db)
        if scoped is not None and assignee_operator_id not in scoped:
            raise HTTPException(
                status_code=403,
                detail=create_problem_detail(
                    status_code=403,
                    error_type="https://dba-system.example.com/errors/forbidden",
                    title="Forbidden",
                    detail="You cannot filter by a representative outside your scope.",
                    instance=request.url.path,
                ),
            )
    svc = SmsWorkspaceService(get_db(request))
    result = await svc.list_workspace(
        current_user,
        view=view,
        q=q,
        entity_kind=entity_kind,
        assignee_operator_id=assignee_operator_id,
        relationship_owner_operator_id=relationship_owner_operator_id,
        unread_only=unread_only,
        unknown_only=unknown_only,
        restricted_only=restricted_only,
        response_state=response_state,
        sort=sort,
        page=max(1, page),
        per_page=min(max(1, per_page), 100),
    )
    return SmsWorkspaceListResponse(**result)


@router.get(
    "/workspace/summary",
    response_model=SmsWorkspaceSummaryResponse,
    summary="Messages workspace badge and view counts",
)
async def get_workspace_summary(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsWorkspaceService(get_db(request))
    result = await svc.list_workspace(current_user, view="all", page=1, per_page=1)
    return SmsWorkspaceSummaryResponse(
        counts=result["counts"],
        settings=result["settings"],
        workflow_enabled=result["workflow_enabled"],
    )


@router.get(
    "/workspace/conversations/{conversation_id}/context",
    response_model=SmsWorkspaceContextResponse,
    summary="Messages workspace conversation context panel",
)
async def get_workspace_conversation_context(
    conversation_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsWorkspaceService(get_db(request))
    result = await svc.get_context(conversation_id, current_user)
    if result is None:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    return SmsWorkspaceContextResponse(**result)


@router.post(
    "/conversations/{conversation_id}/messages",
    response_model=SmsMessageItem,
    summary="Send a 1:1 reply within a conversation (permission + idempotency enforced)",
)
async def send_conversation_message(
    conversation_id: str,
    request: Request,
    data: SmsConversationSendRequest,
    current_user: dict = Depends(get_current_user),
):
    service = SmsService(get_db(request))
    try:
        message = await service.send_conversation_message(
            conversation_id, current_user, data
        )
    except (SmsReplyForbidden, SmsOptedOut, SmsContactUnavailable, MessageResponseError) as exc:
        _raise_response_http(exc, request)
    return SmsMessageItem(**message)


@router.post(
    "/conversations/{conversation_id}/obligation/resolve",
    response_model=SmsFlexibleResponse,
    summary="Mark the conversation's response obligation addressed/resolved",
)
async def resolve_conversation_obligation(
    conversation_id: str,
    request: Request,
    data: SmsResolveRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.resolve_obligation(
            conversation_id, current_user,
            reason=data.reason, channel=data.channel,
            source_type=data.source_type, source_id=data.source_id, notes=data.notes,
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/obligation/dismiss",
    response_model=SmsFlexibleResponse,
    summary="Dismiss response work with a recorded reason",
)
async def dismiss_conversation_obligation(
    conversation_id: str,
    request: Request,
    data: SmsDismissRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.dismiss_obligation(
            conversation_id, current_user,
            reason=data.reason, notes=data.notes,
            source_type=data.source_type, source_id=data.source_id,
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/obligation/reopen",
    response_model=SmsFlexibleResponse,
    summary="Reopen a resolved/dismissed response obligation with audit",
)
async def reopen_conversation_obligation(
    conversation_id: str,
    request: Request,
    data: SmsReopenRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.reopen_obligation(conversation_id, current_user, reason=data.reason)
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/schedule",
    response_model=SmsFlexibleResponse,
    summary="Schedule follow-up, callback, or appointment from Messages",
)
async def schedule_conversation_commitment(
    conversation_id: str,
    request: Request,
    data: SmsScheduleRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.schedule_commitment(
            conversation_id, current_user,
            commitment_type=data.commitment_type,
            scheduled_for=data.scheduled_for,
            notes=data.notes,
            assigned_operator_id=data.assigned_operator_id,
            mark_addressed=data.mark_addressed,
            resolution_reason=data.resolution_reason,
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.get(
    "/conversations/{conversation_id}/notes",
    response_model=SmsFlexibleResponse,
    summary="List internal communication notes for a conversation",
)
async def list_conversation_notes(
    conversation_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    svc = SmsWorkspaceService(db)
    ctx = await svc.get_context(conversation_id, current_user)
    if ctx is None:
        raise not_found("SMS conversation not found.", instance=request.url.path)
    return {"items": ctx["notes"]}


@router.post(
    "/conversations/{conversation_id}/notes",
    response_model=SmsFlexibleResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Add an internal note (never sent to the contact)",
)
async def add_conversation_note(
    conversation_id: str,
    request: Request,
    data: SmsNoteCreateRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.add_note(conversation_id, current_user, data.body)
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/associate",
    response_model=SmsFlexibleResponse,
    summary="Associate/create a contact for an unknown sender or correct identity",
)
async def associate_conversation_contact(
    conversation_id: str,
    request: Request,
    data: SmsAssociationRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.associate_contact(
            conversation_id, current_user,
            action=data.action, entity_kind=data.entity_kind,
            entity_id=data.entity_id, name=data.name, address=data.address,
            confirm_merge=data.confirm_merge, reason=data.reason,
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/detach",
    response_model=SmsFlexibleResponse,
    summary="Detach an incorrectly associated contact (manager/admin)",
)
async def detach_conversation_contact(
    conversation_id: str,
    request: Request,
    data: SmsDetachRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.detach_contact(conversation_id, current_user, reason=data.reason)
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/classify",
    response_model=SmsFlexibleResponse,
    summary="Classify the sender phone (spam/vendor/wrong number/unrelated) or clear",
)
async def classify_conversation_phone(
    conversation_id: str,
    request: Request,
    data: SmsClassifyRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.classify_phone(
            conversation_id, current_user,
            classification=data.classification, notes=data.notes, clear=data.clear,
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/dnc",
    response_model=SmsFlexibleResponse,
    summary="Apply Do Not Contact globally for this contact",
)
async def apply_conversation_dnc(
    conversation_id: str,
    request: Request,
    data: SmsDncRequest,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.apply_dnc(conversation_id, current_user, notes=data.notes)
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.post(
    "/conversations/{conversation_id}/messages/{message_id}/retry",
    response_model=SmsMessageItem,
    summary="Manually retry a failed/undelivered message as a new attributed message",
)
async def retry_failed_message(
    conversation_id: str,
    message_id: str,
    request: Request,
    data: SmsRetryRequest,
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    service = SmsService(db)
    try:
        message = await service.retry_conversation_message(
            conversation_id, message_id, current_user, data
        )
    except (SmsReplyForbidden, SmsOptedOut, SmsContactUnavailable, MessageResponseError) as exc:
        _raise_response_http(exc, request)
    return SmsMessageItem(**message)


@router.post(
    "/conversations/{conversation_id}/meaningful",
    response_model=SmsFlexibleResponse,
    summary="Explicitly confirm a meaningful SMS exchange for the current cycle",
)
async def log_meaningful_conversation_exchange(
    conversation_id: str,
    request: Request,
    data: SmsMeaningfulRequest | None = None,
    current_user: dict = Depends(get_current_user),
):
    svc = SmsResponseService(get_db(request))
    try:
        return await svc.log_meaningful(
            conversation_id, current_user, notes=(data.notes if data else None)
        )
    except MessageResponseError as exc:
        _raise_response_http(exc, request)


@router.get(
    "/contacts/search",
    response_model=SmsContactSearchResponse,
    summary="Search authorized contacts for Messages association",
)
async def search_sms_contacts(
    request: Request,
    q: str = Query("", max_length=120),
    kind: str | None = Query(None),
    conversation_id: str | None = Query(None),
    limit: int = Query(20, ge=1, le=50),
    current_user: dict = Depends(get_current_user),
):
    from sms.contact_search import search_contacts

    if kind and kind not in ("lead", "prospect", "agent", "buyer"):
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation",
                "Validation Error", "kind must be lead/prospect, agent, or buyer.",
                request.url.path,
            ),
        )
    result = await search_contacts(
        get_db(request), current_user, q=q, kind=kind,
        conversation_id=conversation_id, limit=limit,
    )
    return SmsContactSearchResponse(**result)


@router.get(
    "/contact-messages",
    response_model=SmsContactMessagesResponse,
    summary="Contact-scoped SMS messages for callback evidence selection",
)
async def list_contact_sms_messages(
    request: Request,
    contact_type: str | None = Query(None),
    contact_id: str | None = Query(None),
    phone_key: str | None = Query(None),
    limit: int = Query(20, ge=1, le=50),
    current_user: dict = Depends(get_current_user),
):
    org = current_user.get("organization_id")
    if not org:
        return SmsContactMessagesResponse(items=[])
    from core.phone import phone_key as _phone_key
    if contact_type and contact_type not in ("lead", "prospect", "agent", "buyer"):
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                422, "https://dba-system.example.com/errors/validation",
                "Validation Error", "contact_type must be lead/prospect, agent, or buyer.",
                request.url.path,
            ),
        )
    norm_kind = "prospect" if contact_type == "lead" else contact_type
    if norm_kind:
        allowed = _allowed_conversation_kinds(current_user)
        if norm_kind not in allowed:
            raise HTTPException(
                status_code=403,
                detail=create_problem_detail(
                    403, "https://dba-system.example.com/errors/forbidden",
                    "Forbidden", "You do not have access to that conversation domain.",
                    request.url.path,
                ),
            )
    pk = _phone_key(phone_key) if phone_key else None
    if not pk and not (norm_kind and contact_id):
        return SmsContactMessagesResponse(items=[])
    from sms.contact_search import list_contact_messages

    items = await list_contact_messages(
        get_db(request), current_user,
        contact_type=contact_type, contact_id=contact_id,
        phone_key_value=phone_key, limit=limit,
    )
    return SmsContactMessagesResponse(items=items)
