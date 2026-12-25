"""
backend/marketing/router.py

FastAPI router for the Marketing module (/api/marketing/*).

Admin-only CRUD over marketing entries (buyer broadcasts + agent offers), the
uploaded PDF per entry, market coverage, the send queue, and the send log.

PUBLIC (no session JWT) endpoints are the two CAN-SPAM unsubscribe surfaces —
GET (link click) and POST (RFC 8058 one-click) — each gated by a stateless
HMAC token over the email address, never by a session.

Thin HTTP layer only — all SQL and rules live in marketing/service.py.
"""

from __future__ import annotations

import math
from typing import Optional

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
from fastapi.responses import HTMLResponse

from core.deps import get_db, require_admin, require_not_demo
from core.errors import not_found, problem as create_problem_detail
from core.ratelimit import rate_limit
from marketing.schemas import (
    MarketToSourceItem,
    MarketingContractGenerateRequest,
    MarketingContractOptionsResponse,
    MarketingEnvelopeSendRequest,
    MarketingEnvelopeSendResponse,
    MarketingEntryCreateRequest,
    MarketingEntryDocumentListResponse,
    MarketingEntryDocumentResponse,
    MarketingEntryListResponse,
    MarketingEntryResponse,
    MarketingEntryUpdateRequest,
    MarketingRecipientsResponse,
    MarketingSendLogItem,
    MarketingSendLogResponse,
    MarketingSendRequest,
    MarketingSendResult,
    MarketingSettingsResponse,
    MarketingTestSendRequest,
    MarketsToSourceResponse,
    MarketingRecipient,
    SubscriptionStatusResponse,
)
from marketing.service import (
    MarketingNotFoundError,
    MarketingService,
    MarketingValidationError,
    build_unsubscribe_page_url,
    marketing_test_settings,
    verify_unsubscribe_token,
)


router = APIRouter(prefix="/api/marketing", tags=["marketing"])


def _entry_response(entry: dict) -> MarketingEntryResponse:
    return MarketingEntryResponse(
        id=entry["id"],
        organization_id=entry.get("organization_id"),
        kind=entry["kind"],
        title=entry.get("title"),
        lead_id=entry.get("lead_id"),
        lead_address=entry.get("lead_address"),
        agent_id=entry.get("agent_id"),
        agent_name=entry.get("agent_name"),
        agent_email=entry.get("agent_email"),
        market_city=entry.get("market_city"),
        market_state=entry.get("market_state"),
        market_id=entry.get("market_id"),
        offer_type=entry.get("offer_type"),
        params=entry.get("params"),
        has_document=bool(entry.get("has_document")),
        document_filename=entry.get("document_filename"),
        status=entry.get("status"),
        created_by=entry.get("created_by"),
        created_at=entry.get("created_at"),
        updated_at=entry.get("updated_at"),
        buyer_count=entry.get("buyer_count"),
    )


def _document_response(row: dict) -> MarketingEntryDocumentResponse:
    """Map one marketing_entry_documents row onto the wire model."""
    return MarketingEntryDocumentResponse(
        id=row["id"],
        entry_id=row["entry_id"],
        lead_id=row.get("lead_id"),
        lead_ids=list(row.get("lead_ids") or ([row["lead_id"]] if row.get("lead_id") else [])),
        property_addresses=list(
            row.get("property_addresses")
            or ([row["lead_address"]] if row.get("lead_address") else [])
        ),
        contract_key=row.get("contract_key")
        or row.get("lead_id")
        or f"manual:{row['id']}",
        lead_address=row.get("lead_address"),
        version=int(row.get("version") or 1),
        is_current=bool(row.get("is_current")),
        filename=row["filename"],
        title=row.get("title"),
        source=row.get("source") or "generated",
        created_by=row.get("created_by"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        contract_options=MarketingContractOptionsResponse(
            **(row.get("contract_options") or {})
        ),
        purchase_price=row.get("purchase_price"),
    )


def _validation_error(detail: str, instance: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=create_problem_detail(
            status_code=422,
            error_type="https://dba-system.example.com/errors/validation",
            title="Input Validation Failed",
            detail=detail,
            instance=instance,
        ),
    )


# ─────────────────────────────────────────────────────────────────────────────
# ENTRIES
# ─────────────────────────────────────────────────────────────────────────────

@router.get(
    "/entries",
    response_model=MarketingEntryListResponse,
    summary="List marketing entries",
)
async def list_entries(
    request: Request,
    current_user: dict = Depends(require_admin),
    kind: Optional[str] = None,
    status: Optional[str] = None,
    search: Optional[str] = None,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
):
    """GET /api/marketing/entries — admin-only, org-scoped, paginated."""
    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    service = MarketingService(get_db(request))
    items, total = await service.list_entries(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
        kind=kind,
        status=status,
        search=(search or "").strip() or None,
    )
    return MarketingEntryListResponse(
        items=[_entry_response(e) for e in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=math.ceil(total / per_page) if total else 0,
    )


@router.post(
    "/entries",
    response_model=MarketingEntryResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a marketing entry",
)
async def create_entry(
    request: Request,
    payload: MarketingEntryCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """POST /api/marketing/entries — create a buyer broadcast or agent offer."""
    service = MarketingService(get_db(request))
    try:
        entry = await service.create_entry(
            kind=payload.kind,
            organization_id=current_user.get("organization_id"),
            created_by=current_user.get("sub"),
            title=payload.title,
            lead_id=payload.lead_id,
            agent_id=payload.agent_id,
            market_city=payload.market_city,
            market_state=payload.market_state,
            market_id=payload.market_id,
            offer_type=payload.offer_type,
            params=payload.params,
            status=payload.status,
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), "/api/marketing/entries")
    if entry is None:
        raise _validation_error("Could not create the marketing entry.", "/api/marketing/entries")
    return _entry_response(entry)


@router.get("/markets", response_model=MarketsToSourceResponse, summary="Markets to source buyers in")
async def markets_to_source(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/markets — active broadcast markets + buyer coverage."""
    service = MarketingService(get_db(request))
    items = await service.markets_to_source(
        organization_id=current_user.get("organization_id")
    )
    return MarketsToSourceResponse(items=[MarketToSourceItem(**item) for item in items])


@router.get(
    "/settings",
    response_model=MarketingSettingsResponse,
    summary="Marketing test-safety settings",
)
async def get_settings(current_user: dict = Depends(require_admin)):
    """
    GET /api/marketing/settings — admin-only.

    Exposes the test-safety config: whether real sends are blocked
    (`test_mode`) and the default test recipients the Send test action uses.
    """
    return MarketingSettingsResponse(**marketing_test_settings())


@router.get(
    "/sends",
    response_model=MarketingSendLogResponse,
    summary="List marketing send log",
)
async def list_sends(
    request: Request,
    current_user: dict = Depends(require_admin),
    entry_id: Optional[str] = None,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
):
    """GET /api/marketing/sends — admin-only, org-scoped, paginated."""
    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    service = MarketingService(get_db(request))
    items, total = await service.list_sends(
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
        entry_id=entry_id,
    )
    return MarketingSendLogResponse(
        items=[MarketingSendLogItem(**row) for row in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=math.ceil(total / per_page) if total else 0,
    )


@router.get(
    "/entries/{entry_id}",
    response_model=MarketingEntryResponse,
    summary="Get a marketing entry",
)
async def get_entry(
    request: Request,
    entry_id: str,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/entries/{id} — admin-only, org-scoped."""
    service = MarketingService(get_db(request))
    entry = await service.get_entry(
        entry_id, organization_id=current_user.get("organization_id")
    )
    if entry is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}",
        )
    return _entry_response(entry)


@router.patch(
    "/entries/{entry_id}",
    response_model=MarketingEntryResponse,
    summary="Update a marketing entry",
)
async def update_entry(
    request: Request,
    entry_id: str,
    payload: MarketingEntryUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """PATCH /api/marketing/entries/{id} — partial update (clear-vs-ignore)."""
    service = MarketingService(get_db(request))
    fields = payload.model_dump(exclude_unset=True)
    try:
        entry = await service.update_entry(
            entry_id, fields, organization_id=current_user.get("organization_id")
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}")
    if entry is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}",
        )
    return _entry_response(entry)


@router.delete(
    "/entries/{entry_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a marketing entry",
)
async def delete_entry(
    request: Request,
    entry_id: str,
    current_user: dict = Depends(require_admin),
):
    """DELETE /api/marketing/entries/{id} — soft-delete (204)."""
    service = MarketingService(get_db(request))
    deleted = await service.soft_delete_entry(
        entry_id, organization_id=current_user.get("organization_id")
    )
    if not deleted:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}",
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ─────────────────────────────────────────────────────────────────────────────
# DOCUMENT (uploaded PDF)
# ─────────────────────────────────────────────────────────────────────────────

@router.post(
    "/entries/{entry_id}/document",
    response_model=MarketingEntryResponse,
    summary="Upload the entry's PDF (flier or offer)",
)
async def upload_document(
    request: Request,
    entry_id: str,
    file: UploadFile = File(...),
    current_user: dict = Depends(require_admin),
):
    """POST /api/marketing/entries/{id}/document — multipart PDF upload."""
    data = await file.read()
    service = MarketingService(get_db(request))
    try:
        entry = await service.store_document(
            entry_id,
            filename=file.filename or "document.pdf",
            content_type=file.content_type,
            data=data,
            organization_id=current_user.get("organization_id"),
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}/document")
    if entry is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/document",
        )
    return _entry_response(entry)


@router.get(
    "/entries/{entry_id}/document",
    summary="Download the entry's uploaded PDF",
)
async def download_document(
    request: Request,
    entry_id: str,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/entries/{id}/document — streams the PDF inline."""
    service = MarketingService(get_db(request))
    result = await service.get_entry_document(
        entry_id, organization_id=current_user.get("organization_id")
    )
    if result is None:
        raise not_found(
            detail=f"No document is attached to marketing entry '{entry_id}'.",
            instance=f"/api/marketing/entries/{entry_id}/document",
        )
    pdf_bytes, filename = result
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'inline; filename="{filename}"'},
    )


# ─────────────────────────────────────────────────────────────────────────────
# GENERATED CONTRACT DOCUMENTS (versioned; agent offers)
# ─────────────────────────────────────────────────────────────────────────────

@router.post(
    "/entries/{entry_id}/documents/generate",
    response_model=MarketingEntryDocumentListResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Generate (and version) contract PDFs for an agent offer",
)
async def generate_entry_documents(
    request: Request,
    entry_id: str,
    payload: MarketingContractGenerateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/marketing/entries/{id}/documents/generate — 201 Created.

    Renders one draft contract PDF per item. An item is one listing or, for a
    joint purchase, several listings on a single contract. Each PDF is recorded
    as the next version in its contract group (marked current). Regenerate to
    bump V2/V3; revert to restore a prior version.
    """
    service = MarketingService(get_db(request))
    items = [item.model_dump() for item in payload.items]
    terms = payload.model_dump(exclude={"items"})
    try:
        docs = await service.generate_entry_documents(
            entry_id,
            items,
            terms=terms,
            organization_id=current_user.get("organization_id"),
            created_by=current_user.get("sub"),
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}/documents/generate")
    if docs is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/documents/generate",
        )
    return MarketingEntryDocumentListResponse(
        items=[_document_response(d) for d in docs], total=len(docs)
    )


@router.get(
    "/entries/{entry_id}/documents",
    response_model=MarketingEntryDocumentListResponse,
    summary="List an entry's generated contract versions",
)
async def list_entry_documents(
    request: Request,
    entry_id: str,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/entries/{id}/documents — versioned contract list."""
    service = MarketingService(get_db(request))
    docs = await service.list_entry_documents(
        entry_id, organization_id=current_user.get("organization_id")
    )
    if docs is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/documents",
        )
    return MarketingEntryDocumentListResponse(
        items=[_document_response(d) for d in docs], total=len(docs)
    )


@router.get(
    "/entries/{entry_id}/documents/{document_id}/pdf",
    summary="Preview a generated contract PDF",
)
async def download_entry_document(
    request: Request,
    entry_id: str,
    document_id: str,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/entries/{id}/documents/{documentId}/pdf — inline."""
    service = MarketingService(get_db(request))
    result = await service.get_entry_document_bytes(
        entry_id, document_id, organization_id=current_user.get("organization_id")
    )
    if result is None:
        raise not_found(
            detail=f"Contract document '{document_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/documents/{document_id}/pdf",
        )
    pdf_bytes, filename = result
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'inline; filename="{filename}"'},
    )


@router.post(
    "/entries/{entry_id}/documents/{document_id}/revert",
    response_model=MarketingEntryDocumentListResponse,
    summary="Revert a listing to a previous contract version",
)
async def revert_entry_document(
    request: Request,
    entry_id: str,
    document_id: str,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/marketing/entries/{id}/documents/{documentId}/revert.

    Marks the chosen version current for its listing and demotes its siblings,
    so the next send attaches the reverted contract.
    """
    service = MarketingService(get_db(request))
    docs = await service.set_current_entry_document(
        entry_id, document_id, organization_id=current_user.get("organization_id")
    )
    if docs is None:
        raise not_found(
            detail=f"Contract document '{document_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/documents/{document_id}/revert",
        )
    return MarketingEntryDocumentListResponse(
        items=[_document_response(d) for d in docs], total=len(docs)
    )


@router.post(
    "/entries/{entry_id}/documents/{document_id}/send-envelope",
    response_model=MarketingEnvelopeSendResponse,
    summary="Send an official Documenso envelope for a generated contract",
)
async def send_entry_document_envelope(
    request: Request,
    entry_id: str,
    document_id: str,
    payload: MarketingEnvelopeSendRequest,
    current_user: dict = Depends(require_admin),
    _live: dict = Depends(require_not_demo),
):
    """
    POST /api/marketing/entries/{id}/documents/{documentId}/send-envelope.

    Replays the generated contract's stored price, deal terms and
    contract-language modifiers through the official offer render/dispatch path,
    so the agent receives an envelope with the same modifiers as the draft.
    The operator supplies the seller identity and agent-signature choice.
    """
    service = MarketingService(get_db(request))
    try:
        result = await service.send_entry_document_envelope(
            entry_id,
            document_id,
            payload,
            organization_id=current_user.get("organization_id"),
            operator_id=current_user.get("sub"),
        )
    except MarketingValidationError as exc:
        raise _validation_error(
            str(exc),
            f"/api/marketing/entries/{entry_id}/documents/{document_id}/send-envelope",
        )
    if result is None:
        raise not_found(
            detail=f"Contract document '{document_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/documents/{document_id}/send-envelope",
        )
    return MarketingEnvelopeSendResponse(**result)


# ─────────────────────────────────────────────────────────────────────────────
# RECIPIENTS + SEND
# ─────────────────────────────────────────────────────────────────────────────

@router.get(
    "/entries/{entry_id}/recipients",
    response_model=MarketingRecipientsResponse,
    summary="Candidate recipients for a buyer broadcast",
)
async def list_recipients(
    request: Request,
    entry_id: str,
    current_user: dict = Depends(require_admin),
):
    """GET /api/marketing/entries/{id}/recipients — matched buyers + coverage."""
    service = MarketingService(get_db(request))
    try:
        buyers = await service.list_recipients(
            entry_id, organization_id=current_user.get("organization_id")
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}/recipients")
    if buyers is None:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/recipients",
        )
    items = [
        MarketingRecipient(
            id=b["id"],
            full_name=b.get("full_name") or b["id"],
            email=b.get("email"),
            is_nationwide=bool(b.get("is_nationwide")),
            buyer_type=b.get("buyer_type"),
            last_sent_at=b.get("last_sent_at"),
        )
        for b in buyers
    ]
    return MarketingRecipientsResponse(items=items, total=len(items))


@router.post(
    "/entries/{entry_id}/send",
    response_model=MarketingSendResult,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(rate_limit("marketing-send", 10, 60))],
    summary="Send a buyer flier or an agent offer",
)
async def send_entry(
    request: Request,
    entry_id: str,
    payload: MarketingSendRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_admin),
    _live: dict = Depends(require_not_demo),
):
    """
    POST /api/marketing/entries/{id}/send — 202 Accepted (task-queue contract).

    Buyer broadcasts send to `buyer_ids` or, when omitted, every market-matched
    buyer (bulk). Agent offers send to the entry's agent. Rate-limited per IP;
    the actual dispatch is a background task with per-send throttling.
    """
    service = MarketingService(get_db(request), background_tasks=background_tasks)
    try:
        result = await service.queue_send(
            entry_id,
            audience=payload.audience,
            buyer_ids=payload.buyer_ids,
            document_ids=payload.document_ids,
            organization_id=current_user.get("organization_id"),
            background_tasks=background_tasks,
        )
    except MarketingNotFoundError:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/send",
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}/send")
    return MarketingSendResult(**result)


@router.post(
    "/entries/{entry_id}/send-test",
    response_model=MarketingSendResult,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(rate_limit("marketing-send-test", 20, 60))],
    summary="Send a single test email (never reaches real recipients)",
)
async def send_test(
    request: Request,
    entry_id: str,
    payload: MarketingTestSendRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_admin),
    _live: dict = Depends(require_not_demo),
):
    """
    POST /api/marketing/entries/{id}/send-test — 202 Accepted.

    Emails the entry's flier/offer to exactly ONE address (the body's
    `recipient_email`, else the entry's agent for offers or the configured test
    buyer email). This is the safe way to exercise the email pipeline; it never
    touches the market-matched recipients.
    """
    service = MarketingService(get_db(request), background_tasks=background_tasks)
    try:
        result = await service.queue_test_send(
            entry_id,
            recipient_email=payload.recipient_email,
            organization_id=current_user.get("organization_id"),
            background_tasks=background_tasks,
        )
    except MarketingNotFoundError:
        raise not_found(
            detail=f"Marketing entry '{entry_id}' does not exist.",
            instance=f"/api/marketing/entries/{entry_id}/send-test",
        )
    except MarketingValidationError as exc:
        raise _validation_error(str(exc), f"/api/marketing/entries/{entry_id}/send-test")
    return MarketingSendResult(**result)


# ─────────────────────────────────────────────────────────────────────────────
# PUBLIC: email subscription (CAN-SPAM unsubscribe + resubscribe)
#
# All four endpoints are gated by a stateless HMAC token binding the email
# address (`e` + `t`) — never by a session. The human unsubscribe link in the
# email body lands on the CRM /unsubscribe page, which calls these endpoints,
# records the opt-out (buyer.email_subscribed = 0), and offers a resubscribe
# CTA. The RFC 8058 one-click POST is what mailbox providers hit.
# ─────────────────────────────────────────────────────────────────────────────

_SUB_INVALID_TITLE = "Invalid Subscription Link"


def _validated_email(e: Optional[str], t: Optional[str]) -> Optional[str]:
    """Return the normalized email when the HMAC token is valid, else None."""
    if not e or not t or not verify_unsubscribe_token(e, t):
        return None
    return e.strip()


def _invalid_link(instance: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=create_problem_detail(
            status_code=400,
            error_type="https://dba-system.example.com/errors/validation",
            title=_SUB_INVALID_TITLE,
            detail="This subscription link is invalid or has expired.",
            instance=instance,
        ),
    )


async def _status(request: Request, email: str) -> SubscriptionStatusResponse:
    status = await MarketingService(get_db(request)).get_subscription_status(email)
    return SubscriptionStatusResponse(**status)


@router.get(
    "/subscription",
    response_model=SubscriptionStatusResponse,
    summary="Email subscription status (token-gated, public)",
)
async def get_subscription(
    request: Request,
    e: Optional[str] = Query(None, description="Email address"),
    t: Optional[str] = Query(None, description="HMAC token"),
):
    """
    PUBLIC GET /api/marketing/subscription — read-only status for the CRM
    /unsubscribe page (status, buyer name, covered markets). Does not mutate.
    """
    email = _validated_email(e, t)
    if email is None:
        raise _invalid_link("/api/marketing/subscription")
    return await _status(request, email)


@router.post(
    "/unsubscribe",
    response_model=SubscriptionStatusResponse,
    dependencies=[Depends(rate_limit("marketing-unsubscribe", 30, 60))],
    summary="Unsubscribe (token-gated, public)",
)
async def unsubscribe_post(
    request: Request,
    e: Optional[str] = Query(None, description="Email address"),
    t: Optional[str] = Query(None, description="HMAC token"),
):
    """
    PUBLIC POST /api/marketing/unsubscribe — records the opt-out (RFC 8058
    one-click target, and the CRM page's action). Flips the buyer's
    email_subscribed flag off and returns the updated status.
    """
    email = _validated_email(e, t)
    if email is None:
        raise _invalid_link("/api/marketing/unsubscribe")
    service = MarketingService(get_db(request))
    await service.record_unsubscribe(email, reason="one-click")
    return SubscriptionStatusResponse(**await service.get_subscription_status(email))


@router.post(
    "/resubscribe",
    response_model=SubscriptionStatusResponse,
    dependencies=[Depends(rate_limit("marketing-resubscribe", 30, 60))],
    summary="Resubscribe (token-gated, public)",
)
async def resubscribe_post(
    request: Request,
    e: Optional[str] = Query(None, description="Email address"),
    t: Optional[str] = Query(None, description="HMAC token"),
):
    """
    PUBLIC POST /api/marketing/resubscribe — clears the opt-out (drop the
    suppression row, flip buyer.email_subscribed back on) and returns the
    updated status.
    """
    email = _validated_email(e, t)
    if email is None:
        raise _invalid_link("/api/marketing/resubscribe")
    service = MarketingService(get_db(request))
    await service.record_resubscribe(email)
    return SubscriptionStatusResponse(**await service.get_subscription_status(email))


@router.get("/unsubscribe", summary="Unsubscribe (read-only confirmation)")
async def unsubscribe_get(
    request: Request,
    e: Optional[str] = Query(None, description="Email address"),
    t: Optional[str] = Query(None, description="HMAC token"),
):
    """
    PUBLIC GET /api/marketing/unsubscribe — READ-ONLY.

    Mailbox link scanners (Outlook SafeLinks, security gateways) prefetch links,
    so a GET must never mutate subscription state. This handler only renders a
    confirmation page that links to the CRM /unsubscribe page (which performs the
    opt-out via POST) and offers a no-JS click-to-confirm form that POSTs to the
    RFC 8058 one-click endpoint. The POST route is the sole mutating path.
    """
    from html import escape as html_escape
    from urllib.parse import quote

    headers = {"Cache-Control": "no-store", "X-Robots-Tag": "noindex"}
    email = _validated_email(e, t)
    if email is None:
        return HTMLResponse(
            content=(
                "<html><body style='font-family:sans-serif;padding:2rem;'>"
                "<h2>Invalid unsubscribe link</h2>"
                "<p>This link is invalid or has expired.</p></body></html>"
            ),
            status_code=400,
            headers=headers,
        )
    page = build_unsubscribe_page_url(email)
    post_url = f"/api/marketing/unsubscribe?e={quote(email)}&t={quote(t or '')}"
    safe_email = html_escape(email)
    return HTMLResponse(
        content=(
            "<html><body style='font-family:sans-serif;padding:2rem;'>"
            "<h2>Manage your subscription</h2>"
            f"<p>{safe_email} is still subscribed.</p>"
            f"<form method=\"post\" action=\"{html_escape(post_url, quote=True)}\">"
            "<button type='submit' style='padding:.5rem 1rem;'>Unsubscribe</button>"
            "</form>"
            f"<p><a href=\"{html_escape(page, quote=True)}\">"
            "Manage your subscription / see what you're missing</a></p>"
            "</body></html>"
        ),
        headers=headers,
    )
