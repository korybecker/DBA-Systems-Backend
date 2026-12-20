# backend/resend/service.py

import base64
import hashlib
import logging
import os
from typing import Any, Dict, Optional

import httpx

from core.email import is_synthetic_placeholder_email

logger = logging.getLogger("resend")

RESEND_API_URL = "https://api.resend.com/emails"


def assert_sendable_recipient(to_email: str) -> None:
    """Reject legacy generated @scraped.com placeholders at the send boundary.

    Defense in depth: eligibility and queue builders already reject them, but
    this guarantees no email workflow can ever dispatch to a synthetic address
    (including mock mode, which otherwise returns success without network IO).
    """
    if is_synthetic_placeholder_email(to_email):
        raise ValueError(
            "Generated placeholder email addresses cannot receive email."
        )


def _redact_address(email: str) -> str:
    """Stable non-reversible short hash of a recipient address (no PII in logs)."""
    return hashlib.sha256((email or "").encode("utf-8")).hexdigest()[:12]


class ResendService:
    """
    Thin wrapper around the Resend email API.

    Used exclusively by the offer "Review-and-Trigger" draft path to dispatch
    a flat, token-free PDF draft as an email attachment. This service never
    touches Documenso machinery, and the Documenso module never imports this
    service (P2: fork at the edge, share only the render core).

    Mirrors DocumensoService's configuration pattern: API key from env with a
    mock/log-only mode for local development when no key is provisioned.
    """

    def __init__(self):
        self.api_key = os.getenv("RESEND_API_KEY") or os.getenv("NEXT_PRIVATE_RESEND_API_KEY", "")
        self.from_email = (
            os.getenv("RESEND_FROM_EMAIL")
            or os.getenv("SENDER_EMAIL")
            or "acquisitions@drivenbyassets.com"
        )

    async def send_html(
        self,
        to_email: str,
        subject: str,
        html_body: str,
        reply_to: Optional[str] = None,
        attachments: Optional[list[dict]] = None,
        from_email: Optional[str] = None,
        from_name: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """
        Send an HTML email via Resend, optionally with file attachments.

        Used by the buyer-blaster background task to notify every buyer whose
        markets match an Under Contract lead. Mirrors send_draft_pdf's
        mock/log-only mode and error sanitization (ASVS V7.4.1): upstream
        response bodies go to server logs, clients only ever see a generic
        message.

        `attachments` is a list of dicts with keys 'filename' (str) and
        'content' (str — base64-encoded file bytes), matching the Resend API
        attachments shape.

        `from_email` overrides the service default sender for this call only
        (buyer blasts use deals@; draft PDFs keep the shared default).
        `from_name` overrides the display name (defaults to "Driven By Assets
        Acquisitions"). `headers` adds extra RFC 5322 headers to the message —
        used by the Marketing module for the CAN-SPAM List-Unsubscribe pair.
        """
        assert_sendable_recipient(to_email)
        if not self.api_key:
            attach_desc = (
                f" + {len(attachments)} attachment(s)" if attachments else ""
            )
            logger.info(
                f"📧 [MOCK RESEND] HTML email '{subject}'{attach_desc} sent to {to_email}"
            )
            return {"id": f"resend_mock_{to_email}", "status": "SENT", "mock": True}

        sender = from_email or self.from_email
        display_name = from_name or "Driven By Assets Acquisitions"
        payload: dict[str, object] = {
            "from": f"{display_name} <{sender}>",
            "to": [to_email],
            "subject": subject,
            "html": html_body,
            "reply_to": reply_to or sender,
        }
        if attachments:
            payload["attachments"] = attachments
        if headers:
            payload["headers"] = headers

        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                res = await client.post(
                    RESEND_API_URL,
                    json=payload,
                    headers={
                        "Authorization": f"Bearer {self.api_key}",
                        "Content-Type": "application/json",
                    },
                )
                res.raise_for_status()
                data = res.json()
                return {"id": data.get("id"), "status": "SENT"}
            except httpx.HTTPStatusError as e:
                # P2-1: upstream response bodies stay in server logs; the raised
                # message is sanitized because it can propagate to task logs
                # (ASVS V7.4.1). Recipient is identified by a hash, not the
                # raw address (no PII in logs).
                logger.error(
                    f"Resend API {e.response.status_code} on {e.request.method} "
                    f"{e.request.url} to={_redact_address(to_email)}: {e.response.text}"
                )
                raise RuntimeError(
                    f"Email provider rejected the request (status {e.response.status_code})."
                )
            except Exception as e:
                logger.error(
                    f"Resend API Error to={_redact_address(to_email)}: {str(e)}"
                )
                raise RuntimeError("Email provider request failed.")

    async def send_draft_pdf(
        self,
        to_email: str,
        subject: str,
        html_body: str,
        pdf_bytes: bytes,
        filename: str,
        reply_to: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Send an email with a single PDF attachment via Resend.

        `pdf_bytes` is the in-memory WeasyPrint output; it is base64-encoded
        for the Resend attachments payload and never touches disk.

        Delegates the real send to send_html with a single attachment (audit
        PR 4 §3) — the mock branch is kept verbatim so its distinct log line and
        mock id are preserved for tests.
        """
        assert_sendable_recipient(to_email)
        if not self.api_key:
            logger.info(
                f"[MOCK RESEND] Draft PDF '{filename}' ({len(pdf_bytes)} bytes) "
                f"emailed to {_redact_address(to_email)} | Subject: {subject}"
            )
            return {"id": f"resend_mock_{filename}", "status": "SENT", "mock": True}

        return await self.send_html(
            to_email=to_email,
            subject=subject,
            html_body=html_body,
            reply_to=reply_to,
            attachments=[self.attachment(filename, pdf_bytes)],
        )

    @staticmethod
    def attachment(filename: str, data: bytes) -> Dict[str, str]:
        """
        Build one Resend attachments entry (audit PR 4 §3): base64-encode the
        file bytes once here instead of duplicating the payload shape in every
        caller.
        """
        return {
            "filename": filename,
            "content": base64.b64encode(data).decode("ascii"),
        }
