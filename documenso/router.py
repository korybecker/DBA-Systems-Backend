# backend/documenso/router.py
"""
FastAPI router for the Documenso offer endpoints.

Thin HTTP layer: request parsing and OfferError -> HTTPException mapping
only. All lead/party resolution, rendering, dispatch, and webhook
processing live in documenso/service.py (OfferService).
"""

import hmac
import logging
import os

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, Response

from core.deps import get_db, get_current_user, require_manager_or_admin, require_not_demo
from core.errors import problem as create_problem_detail
from .schemas import (
    DraftOfferRequest,
    PreviewOfferRequest,
    SendOfferRequest,
    TemplateSourceRequest,
    TemplateSourceResponse,
)
from .service import OfferService, OfferError

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/documenso", tags=["documenso"])


def _verify_webhook_secret(request: Request) -> None:
    """
    P1-2: Documenso authenticates webhooks by sending the webhook's shared
    secret in the X-Documenso-Secret header. When DOCUMENSO_WEBHOOK_SECRET is
    configured, requests without a matching header are rejected (403).

    When the env var is not configured (local/mock mode), the check is skipped
    with a warning — mirroring the existing DOCUMENSO_API_KEY=mock_key
    development fallback. Production MUST configure the secret.
    """
    expected = os.getenv("DOCUMENSO_WEBHOOK_SECRET")
    if not expected:
        logger.warning(
            "DOCUMENSO_WEBHOOK_SECRET not set — accepting webhook without "
            "signature verification (mock/dev mode)."
        )
        return

    provided = request.headers.get("x-documenso-secret", "")
    if not hmac.compare_digest(provided, expected):
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Invalid Documenso webhook secret.",
                instance=request.url.path,
            ),
        )



def _raise_offer_error(e: OfferError, instance: str) -> None:
    """
    Map OfferError onto an RFC 7807 Problem Details HTTPException.

    Slugs reuse the registered registry (not-found / validation / internal)
    plus the domain 'provider-failed' for upstream email/signature-provider
    failures, mirroring billing's domain-slug precedent. The frontend's
    problem-detail extractors consume this shape.
    """
    slug = {
        404: "not-found",
        422: "validation",
        500: "internal",
        502: "provider-failed",
    }.get(e.status_code, "internal")
    title = {
        404: "Resource Not Found",
        422: "Input Validation Failed",
        500: "Internal Server Error",
        502: "Upstream Provider Failed",
    }.get(e.status_code, "Request Failed")
    raise HTTPException(
        status_code=e.status_code,
        detail=create_problem_detail(
            status_code=e.status_code,
            error_type=f"https://dba-system.example.com/errors/{slug}",
            title=title,
            detail=e.detail,
            instance=instance,
        ),
    )


def _assert_can_customize(req, current_user: dict, instance: str) -> None:
    """
    Per-generation document editing (custom_html) is a manager/admin
    capability. Server-side enforcement is the gate; the frontend merely hides
    the editor for employees. A request that carries custom_html without the
    required role is rejected 403 before any render.
    """
    if getattr(req, "custom_html", None) and current_user.get("role") not in ("admin", "manager"):
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Manager or administrator role required to customize document content.",
                instance=instance,
            ),
        )


def _assert_can_execute_contract(current_user: dict, instance: str) -> None:
    """
    Contract execution (draft email dispatch and official e-signature
    envelopes) is restricted to managers and administrators, matching the
    frontend's canUseOfferTools visibility (Task 0.8 §7/§12). Employees —
    including buyer-scoped operators — remain blocked server-side.
    """
    if current_user.get("role") not in ("admin", "manager"):
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Manager or administrator role required to execute contracts.",
                instance=instance,
            ),
        )


@router.post("/draft-offer")
async def draft_offer(
    req: DraftOfferRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """
    Review-and-Trigger draft path: compile the Jinja HTML, render a flat PDF
    in RAM via WeasyPrint, and email it as a Resend attachment directly to the
    listing agent. This route never calls Documenso, never extracts placeholder
    positions, and never writes `documenso_document_id`.
    Protected: dispatches real email from the company domain (P0-1).
    """
    service = OfferService(get_db(request))
    _assert_can_execute_contract(current_user, request.url.path)
    _assert_can_customize(req, current_user, request.url.path)
    try:
        return await service.send_draft_offer(
            req,
            organization_id=current_user.get("organization_id"),
            operator_id=current_user.get("operator_id"),
            operator_username=current_user.get("sub"),
        )
    except OfferError as e:
        _raise_offer_error(e, request.url.path)


@router.post("/send-offer")
async def send_offer(
    req: SendOfferRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """
    Official signature path: render the token-bearing contract, extract
    placeholder positions, and dispatch the Documenso envelope with a dynamic
    recipient array (Buyer r1 + Seller r2, plus Agent r3 iff
    require_agent_signature). The model validator has already guaranteed agent
    identity is present when the flag is set.
    Protected: dispatches legally-binding e-signature envelopes (P0-1).
    """
    service = OfferService(get_db(request))
    _assert_can_execute_contract(current_user, request.url.path)
    _assert_can_customize(req, current_user, request.url.path)
    try:
        return await service.send_offer(
            req,
            organization_id=current_user.get("organization_id"),
            operator_id=current_user.get("sub"),
        )
    except OfferError as e:
        _raise_offer_error(e, request.url.path)


@router.post("/preview-offer")
async def preview_offer(
    req: PreviewOfferRequest,
    request: Request,
    current_user: dict = Depends(require_not_demo),
):
    """
    Pure preview path: render the contract PDF in RAM and stream it inline —
    zero DB writes, zero emails, zero Documenso calls, zero disk writes.

    `preview_mode=draft` renders the token-free draft variant the listing
    agent would receive; `preview_mode=official` renders the token-bearing
    e-signature contract the parties would sign. The browser's native PDF
    viewer renders the response (CSP exemption added in main.py).
    Protected: JWT required; resolution is org-scoped and read-only.
    """
    service = OfferService(get_db(request))
    _assert_can_customize(req, current_user, request.url.path)
    try:
        result = await service.preview_offer(
            req, organization_id=current_user.get("organization_id")
        )
    except OfferError as e:
        _raise_offer_error(e, request.url.path)
    return Response(
        content=result["pdf_bytes"],
        media_type="application/pdf",
        headers={"Content-Disposition": f'inline; filename="{result["filename"]}"'},
    )


@router.post(
    "/template-source",
    response_model=TemplateSourceResponse,
    summary="Base contract template source for the document editor",
)
async def template_source(
    req: TemplateSourceRequest,
    request: Request,
    current_user: dict = Depends(require_manager_or_admin),
    _live: dict = Depends(require_not_demo),
):
    """
    Return the untouched base template source a given deal configuration would
    render. Seeds the Documents-page editor: the operator edits a per-generation
    copy returned as `custom_html`; the base template file is never modified.

    Manager/admin only (P: document editing is a leadership capability).
    """
    service = OfferService(get_db(request))
    contract_type = "agent" if req.dialer_source == "agents" else "dts"
    try:
        return await service.get_template_source(req, contract_type)
    except OfferError as e:
        _raise_offer_error(e, request.url.path)


@router.post("/webhook")
async def documenso_webhook(request: Request, background_tasks: BackgroundTasks):
    """
    Receives webhook events from Documenso (such as document completion)
    and updates the lead's kanban stage to 'Under Contract'.
    PUBLIC (Documenso-originated): X-Documenso-Secret verified when
    DOCUMENSO_WEBHOOK_SECRET is configured (P1-2).
    """
    _verify_webhook_secret(request)

    try:
        body = await request.json()
    except Exception:
        return {"status": "ignored", "reason": "invalid json"}

    service = OfferService(get_db(request))
    await service.handle_webhook(body, background_tasks=background_tasks)

    # Immediately acknowledge receipt with 200 OK to prevent timeout retries
    return {"status": "success"}
