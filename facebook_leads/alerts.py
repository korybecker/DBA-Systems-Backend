"""
backend/facebook_leads/alerts.py

Outbound SMS alerts for inbound Meta/Facebook Lead Ads.

When an organization configures one or more alert phone numbers (Settings ->
Organization -> Facebook Lead SMS Alerts), the ingest path texts them the
Instant Form answers as soon as a new Meta lead lands, and the website
completion path texts them the property address once the seller finishes the
two-step funnel.

Design:
- Recipients live in organizations.facebook_lead_sms_numbers as a JSON array
  (migration 041). An empty list disables the alerts.
- Best-effort, exactly like the notification layer: no failure here may ever
  break webhook ingestion or the public signup, so every path swallows and
  logs. Phone numbers are PII and are never logged.
- Cross-domain sends go through TwilioService (twilio_integration/service.py),
  never raw HTTP — mirrors the SMS module.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

from twilio_integration.service import get_twilio_service

logger = logging.getLogger(__name__)

# Upper bound for one outbound alert. Twilio splits longer bodies across
# segments; the cap only guards against accidental paste-bombs.
MAX_SMS_LENGTH = 1500


def parse_sms_numbers(raw: Optional[str]) -> list[str]:
    """
    Defensive normalization at the storage boundary: facebook_lead_sms_numbers
    is a JSON array of phone strings; corrupt or missing values degrade to [].
    """
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError):
        return []
    if not isinstance(parsed, list):
        return []
    return [str(n).strip() for n in parsed if str(n).strip()]


def format_field_data(field_data: Any) -> list[str]:
    """
    Render raw Graph `field_data` answers as "question: answer" lines.

    The question `name` is form-defined, so underscores are turned into spaces
    for readability; empty questions/answers are skipped.
    """
    lines: list[str] = []
    for item in field_data or []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").replace("_", " ").strip()
        values = item.get("values") or []
        if not isinstance(values, list):
            values = [values]
        value = ", ".join(str(v).strip() for v in values if str(v).strip())
        if name and value:
            lines.append(f"{name}: {value}")
    return lines


async def get_facebook_lead_sms_numbers(db, organization_id: Optional[str]) -> list[str]:
    """Resolve the org's configured alert numbers (empty when unset)."""
    if not organization_id:
        return []
    row = await db.fetchrow(
        "SELECT facebook_lead_sms_numbers FROM organizations WHERE id = $1",
        organization_id,
    )
    if not row:
        return []
    # asyncpg.Record has no .get(); dict() normalizes both it and the test
    # doubles' plain dicts.
    return parse_sms_numbers(dict(row).get("facebook_lead_sms_numbers"))


async def send_facebook_lead_sms(
    db, *, organization_id: Optional[str], body: str
) -> None:
    """
    Best-effort SMS alert to every configured number; NEVER raises.

    A missing org, no configured numbers, or a Twilio failure is logged and
    swallowed so the caller's webhook ACK / signup response is unaffected.
    """
    try:
        numbers = await get_facebook_lead_sms_numbers(db, organization_id)
        if not numbers:
            return
        text = (body or "").strip()[:MAX_SMS_LENGTH]
        if not text:
            return
        # §4: shared singleton — no per-alert SDK Client construction.
        twilio = get_twilio_service()
        from communications.eligibility import (
            CHANNEL_SMS,
            PURPOSE_INTERNAL,
            CommunicationEligibilityService,
        )

        eligibility = CommunicationEligibilityService(db)
        for number in numbers:
            # Internal operational alert to the org's own configured numbers:
            # validate the number, no marketing suppression applies.
            decision = await eligibility.evaluate(
                channel=CHANNEL_SMS,
                purpose=PURPOSE_INTERNAL,
                organization_id=organization_id,
                phone=number,
            )
            if not decision.eligible:
                logger.info("Facebook lead SMS alert skipped: invalid configured number.")
                continue
            try:
                await twilio.send_sms_async(to=number, body=text)
            except Exception:
                # PII: the number is never logged.
                logger.exception("Facebook lead SMS send failed (best-effort).")
    except Exception:
        logger.exception("Facebook lead SMS lookup failed (best-effort).")
