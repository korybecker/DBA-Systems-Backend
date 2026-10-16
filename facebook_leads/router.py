"""
backend/facebook_leads/router.py

Thin HTTP layer for the public Meta Lead Ads webhook pair.

Implements .kilo/tasks/A3-facebook-leadgen-webhook-ingress.md §3.3:

- `GET /api/facebook/webhooks/leads` — Meta's subscription handshake. The raw
  `hub.challenge` value must be echoed as a plain-text 200 (a bare 200 is not
  enough for Meta). Fails closed (500) when FACEBOOK_VERIFY_TOKEN is unset, and
  returns 403 on a bad mode/token.
- `POST /api/facebook/webhooks/leads` — Meta's leadgen notification. The raw
  body is read before any parsing so the X-Hub-Signature-256 HMAC is verified
  over exactly what Meta signed; processing is deferred to a background task
  and the endpoint always ACKs 200 fast (Meta retries on non-2xx or slowness).

PUBLIC (no session JWT): Meta cannot send our Bearer/API-key credentials, so
this pair is gated by its own mechanisms instead — the verify token on GET and
the app-secret HMAC on POST (backend/AGENTS.md public-endpoint rule).
"""

from __future__ import annotations

import hmac
import json
import logging
import os

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse

from core.deps import get_db
from core.errors import problem as create_problem_detail
from core.ratelimit import rate_limit
from facebook_leads.schemas import WebhookAck
from facebook_leads.service import (
    FacebookLeadError,
    FacebookLeadService,
    resolve_organization_id,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/facebook", tags=["facebook-leads"])


@router.get(
    "/webhooks/leads",
    response_class=PlainTextResponse,
    summary="Meta leadgen webhook verification handshake",
)
async def verify_webhook(
    request: Request,
    hub_mode: str | None = Query(None, alias="hub.mode"),
    hub_verify_token: str | None = Query(None, alias="hub.verify_token"),
    hub_challenge: str | None = Query(None, alias="hub.challenge"),
) -> PlainTextResponse:
    """
    PUBLIC (Meta-originated): completes Meta's subscription handshake.

    Fail-closed when FACEBOOK_VERIFY_TOKEN is unset — an unverifiable
    handshake must never succeed (mirrors twilio_integration/security.py).
    On success the body is the raw challenge string, unquoted.
    """
    expected = os.getenv("FACEBOOK_VERIFY_TOKEN")
    if not expected:
        raise HTTPException(
            status_code=500,
            detail=create_problem_detail(
                status_code=500,
                error_type="https://dba-system.example.com/errors/internal",
                title="Internal Server Error",
                detail="Webhook verification is not configured.",
                instance=request.url.path,
            ),
        )

    provided = hub_verify_token or ""
    if hub_mode != "subscribe" or not hmac.compare_digest(provided, expected):
        raise HTTPException(
            status_code=403,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Invalid webhook verification token.",
                instance=request.url.path,
            ),
        )

    return PlainTextResponse(hub_challenge or "")


@router.post(
    "/webhooks/leads",
    response_model=WebhookAck,
    dependencies=[Depends(rate_limit("facebook-lead-webhook", 120, 60))],
    summary="Receive Meta leadgen notifications",
)
async def receive_webhook(
    request: Request, background_tasks: BackgroundTasks
) -> WebhookAck:
    """
    PUBLIC (Meta-originated): verifies the app-secret HMAC, then ACKs fast.

    The body is intentionally NOT a Pydantic parameter: FastAPI must not
    consume the stream before the HMAC is computed over the raw bytes.
    Processing runs in a BackgroundTask after the response, so Meta always
    gets its 200 promptly regardless of Graph API latency.
    """
    raw = await request.body()

    service = FacebookLeadService(get_db(request))
    try:
        service.verify_signature(raw, request.headers.get("x-hub-signature-256", ""))
    except FacebookLeadError as exc:
        slug = {403: "forbidden", 422: "validation"}.get(exc.status_code, "internal")
        title = {403: "Forbidden", 422: "Input Validation Failed"}.get(
            exc.status_code, "Internal Server Error"
        )
        raise HTTPException(
            status_code=exc.status_code,
            detail=create_problem_detail(
                status_code=exc.status_code,
                error_type=f"https://dba-system.example.com/errors/{slug}",
                title=title,
                detail=exc.detail,
                instance=request.url.path,
            ),
        )

    try:
        payload = json.loads(raw)
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=422,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail="Webhook body is not valid JSON.",
                instance=request.url.path,
            ),
        )

    # ACK first: Meta retries on non-2xx and slow responses. Failures inside
    # processing are swallowed per-entry by the service.
    background_tasks.add_task(
        service.process_notification, payload, resolve_organization_id()
    )
    return WebhookAck()
