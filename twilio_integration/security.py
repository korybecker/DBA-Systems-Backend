# backend/twilio_integration/security.py
"""
Twilio webhook authenticity verification (P1-1).

Every public Twilio webhook must prove the request originated from Twilio:
Twilio signs the full request URL + POST parameters with the account auth
token and sends the result in the X-Twilio-Signature header. We recompute
and compare with twilio.request_validator.RequestValidator.

Fail-closed: requests without a valid signature (or when TWILIO_AUTH_TOKEN
is not configured) are rejected — an unverifiable webhook is indistinguishable
from a spoofed one.

URL reconstruction: TLS terminates at the hosting proxy (Render), so the
internally-visible request URL is http:// while Twilio signed the external
https:// URL. X-Forwarded-Proto / X-Forwarded-Host are honored when present.
"""

from __future__ import annotations

import os
from urllib.parse import urlsplit, urlunsplit

from fastapi import HTTPException, Request, status
from twilio.request_validator import RequestValidator

from core.errors import problem as create_problem_detail


def _external_url(request: Request) -> str:
    """Rebuild the URL Twilio actually called (pre-proxy scheme/host)."""
    url = str(request.url)
    parts = urlsplit(url)

    scheme = request.headers.get("x-forwarded-proto", parts.scheme)
    host = request.headers.get("x-forwarded-host", parts.netloc)

    return urlunsplit((scheme, host, parts.path, parts.query, ""))


async def verify_twilio_signature(request: Request) -> None:
    """
    FastAPI dependency for Twilio-originated webhooks.

    Raises 403 (RFC 7807) when the signature is missing/invalid, and 500
    when the server lacks the auth token needed to verify signatures.
    """
    auth_token = os.getenv("TWILIO_AUTH_TOKEN")
    if not auth_token:
        # Fail closed: without the auth token no webhook can be authenticated.
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=create_problem_detail(
                status_code=500,
                error_type="https://dba-system.example.com/errors/internal",
                title="Internal Server Error",
                detail="Webhook signature verification is not configured.",
                instance=request.url.path,
            ),
        )

    signature = request.headers.get("X-Twilio-Signature", "")

    # request.form() is cached by Starlette, so route handlers can safely
    # re-read the same parsed form after this dependency has consumed it.
    form_data = await request.form()
    params = dict(form_data)

    validator = RequestValidator(auth_token)
    if not signature or not validator.validate(_external_url(request), params, signature):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Invalid Twilio request signature.",
                instance=request.url.path,
            ),
        )
