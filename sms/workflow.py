"""
backend/sms/workflow.py

Phase 2E deterministic response-workflow helpers.

Contains the feature-mode switch, conservative inbound message classification
(no AI/paid services), Twilio OptOutType normalization, and business-hours
arithmetic used for response deadlines and overdue views.
"""

from __future__ import annotations

import os
import re
from datetime import datetime, time, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sms.schemas import HELP_KEYWORDS, OPT_IN_KEYWORDS, OPT_OUT_KEYWORDS

# Primary response lifecycle states (mirrors communication_obligations CHECK).
MESSAGE_RESPONSE_STATES = ("needs_response", "awaiting_reply", "resolved", "dismissed")
ACTIVE_RESPONSE_STATES = ("needs_response", "awaiting_reply")

# Stored message classifications. NULL on legacy rows means unclassified.
VALID_CLASSIFICATIONS = frozenset({
    "human",
    "automated",
    "acknowledgment",
    "opt_out",
    "opt_in",
    "help",
    "spam",
    "delivery_notification",
    "reaction",
})

DEFAULT_RESPONSE_SETTINGS = {
    "overdue_monitoring_enabled": 1,
    "timezone": "America/New_York",
    "business_days": "1,2,3,4,5",
    "business_start_minutes": 9 * 60,
    "business_end_minutes": 17 * 60,
    "response_threshold_minutes": 120,
}

_TRUTHY = {"1", "true", "yes", "on"}


def response_workflow_enabled() -> bool:
    """Master reversible switch for Phase 2E response/list/dialer behavior.

    Safety and org-isolation corrections do NOT depend on this flag; only the
    workflow cutover (obligation notifications, Texted Back write retirement,
    Power Dialer response holds) is coordinated through it.
    """
    return str(os.getenv("SMS_RESPONSE_WORKFLOW_ENABLED", "") or "").strip().lower() in _TRUTHY


def normalize_twilio_opt_out_type(value: Optional[str]) -> Optional[str]:
    """Normalize Twilio Advanced Opt-Out's OptOutType form field."""
    if not value:
        return None
    upper = str(value).strip().upper()
    if upper in ("STOP", "OPT_OUT", "OPTOUT"):
        return "STOP"
    if upper in ("START", "OPT_IN", "OPTIN"):
        return "START"
    if upper == "HELP":
        return "HELP"
    return None


_DELIVERY_NOTIFICATION_PATTERNS = (
    r"delivery status notification",
    r"message (?:was )?not delivered",
    r"message (?:failed|failure) to deliver",
    r"undeliverable",
    r"delivery failed",
)

_AUTOMATED_PATTERNS = (
    r"^\s*(?:auto(?:matic)?[- ]?reply|automated (?:reply|response|message)|auto response)\b",
    r"\bthis (?:is|was) an automated (?:message|response|reply)\b",
    r"\bout of (?:the )?office\b",
    r"\bdo not reply to this (?:message|email|text)\b",
    r"\bautomatic system message\b",
)

_SPAM_PATTERNS = (
    r"\b(?:seo|search engine optimization) (?:services?|offer|expert)\b",
    r"\b(?:website|web) (?:design|development) (?:services?|offer)\b",
    r"\bgoogle business profile (?:services?|optimization)\b",
    r"\bwe can (?:help|get) your (?:website|business) (?:rank|to page one)\b",
    r"\blead generation (?:services?|program)\b",
    r"\bdigital marketing (?:services?|agency)\b",
)

_ACK_EXACT = {
    "ok", "okay", "k", "kk", "thanks", "thank you", "thx", "ty",
    "sounds good", "got it", "cool", "great", "perfect", "awesome",
    "noted", "alright", "all right", "fine", "no problem", "np",
    "👍", "👍🏻", "👍🏼", "👍🏽", "👍🏾", "👍🏿", "🙏", "🙏🏻", "🙏🏼", "🙏🏽", "🙏🏾", "🙏🏿",
}

_REACTION_ONLY_RE = re.compile(r"^[\U0001F000-\U0001FAFF\u2600-\u27BF\s]+$")
_DELIVERY_RE = re.compile("|".join(_DELIVERY_NOTIFICATION_PATTERNS), re.IGNORECASE)
_AUTOMATED_RE = re.compile("|".join(_AUTOMATED_PATTERNS), re.IGNORECASE)
_SPAM_RE = re.compile("|".join(_SPAM_PATTERNS), re.IGNORECASE)


def classify_inbound_message(
    body: Optional[str],
    *,
    opt_out_type: Optional[str] = None,
    num_media: int = 0,
) -> dict[str, Any]:
    """Conservatively classify one inbound message.

    Uncertain content stays `human` so it surfaces for employee review. No
    paid/AI classification is used.
    """
    text = (body or "").strip()
    upper = text.upper()
    provider_keyword = normalize_twilio_opt_out_type(opt_out_type)

    if provider_keyword == "STOP" or upper in OPT_OUT_KEYWORDS:
        return {"classification": "opt_out", "keyword": upper or "STOP", "requires_response": False}
    if provider_keyword == "START" or upper in OPT_IN_KEYWORDS:
        return {"classification": "opt_in", "keyword": upper or "START", "requires_response": False}
    if provider_keyword == "HELP" or upper in HELP_KEYWORDS:
        return {"classification": "help", "keyword": upper or "HELP", "requires_response": False}

    if text and _DELIVERY_RE.search(text):
        return {"classification": "delivery_notification", "keyword": None, "requires_response": False}
    if text and _AUTOMATED_RE.search(text):
        return {"classification": "automated", "keyword": None, "requires_response": False}
    if text and _SPAM_RE.search(text):
        return {"classification": "spam", "keyword": None, "requires_response": False}

    normalized_ack = re.sub(r"[\s.!?,;:]+", " ", text.lower()).strip()
    if text and (normalized_ack in _ACK_EXACT or _REACTION_ONLY_RE.match(text)):
        classification = "reaction" if _REACTION_ONLY_RE.match(text) else "acknowledgment"
        return {"classification": classification, "keyword": None, "requires_response": False}

    # Empty body with media or unrecognized text requires human review.
    if not text and num_media <= 0:
        return {"classification": "unknown", "keyword": None, "requires_response": False}
    return {"classification": "human", "keyword": None, "requires_response": True}


def _parse_days(value: Any) -> list[int]:
    if isinstance(value, (list, tuple, set)):
        raw = list(value)
    else:
        raw = re.split(r"[,\s]+", str(value or ""))
    days: set[int] = set()
    for item in raw:
        try:
            day = int(str(item).strip())
        except (TypeError, ValueError):
            continue
        if 1 <= day <= 7:
            days.add(day)
    return sorted(days) or [1, 2, 3, 4, 5]


def normalize_response_settings(row: Optional[dict]) -> dict[str, Any]:
    data = dict(DEFAULT_RESPONSE_SETTINGS)
    if row:
        for key in data:
            if row.get(key) is not None:
                data[key] = row[key]
    try:
        days = _parse_days(data["business_days"])
    except Exception:
        days = [1, 2, 3, 4, 5]
    start = int(data.get("business_start_minutes") or 0)
    end = int(data.get("business_end_minutes") or 0)
    start = min(max(start, 0), 1439)
    end = min(max(end, 1), 1440)
    if end <= start:
        start, end = 9 * 60, 17 * 60
    threshold = max(1, min(int(data.get("response_threshold_minutes") or 120), 7 * 24 * 60))
    tz_name = str(data.get("timezone") or "America/New_York")
    try:
        ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError):
        tz_name = "America/New_York"
    return {
        "overdue_monitoring_enabled": 1 if int(data.get("overdue_monitoring_enabled", 1)) else 0,
        "timezone": tz_name,
        "business_days": ",".join(str(d) for d in days),
        "business_start_minutes": start,
        "business_end_minutes": end,
        "response_threshold_minutes": threshold,
    }


def _parse_iso_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def add_business_minutes(
    start_iso: str,
    minutes: int,
    settings: Optional[dict] = None,
) -> str:
    """Advance `minutes` of open-business time and return a UTC ISO timestamp.

    Closed hours are never counted. If `start_iso` is outside business hours,
    counting begins at the next open interval.
    """
    cfg = normalize_response_settings(settings)
    tz = ZoneInfo(cfg["timezone"])
    days = set(_parse_days(cfg["business_days"]))
    open_t = cfg["business_start_minutes"]
    close_t = cfg["business_end_minutes"]

    cur = _parse_iso_utc(start_iso).astimezone(tz)
    remaining = max(0, int(minutes))

    def minutes_of_day(dt: datetime) -> int:
        return dt.hour * 60 + dt.minute + dt.second / 60.0

    def at_minutes(day_dt: datetime, minute_value: int) -> datetime:
        base = day_dt.replace(hour=0, minute=0, second=0, microsecond=0)
        return base + timedelta(minutes=minute_value)

    def next_open(dt: datetime) -> datetime:
        probe_date = dt.date()
        for _ in range(0, 3660):
            iso_day = probe_date.isoweekday()
            if iso_day in days:
                candidate = at_minutes(dt, open_t)
                if candidate.date() == probe_date and candidate > dt:
                    return candidate
                if candidate.date() == probe_date and candidate == dt:
                    return candidate
                if probe_date > dt.date():
                    return candidate
            probe_date += timedelta(days=1)
        return dt

    # Move into the next open interval if currently closed.
    if cur.isoweekday() not in days or minutes_of_day(cur) >= close_t:
        cur = next_open(at_minutes(cur, close_t) if cur.isoweekday() in days else cur)
    elif minutes_of_day(cur) < open_t:
        cur = at_minutes(cur, open_t)

    if remaining <= 0:
        return cur.astimezone(timezone.utc).isoformat()

    for _ in range(0, 10000):
        if cur.isoweekday() not in days:
            cur = next_open(cur)
            continue
        mod = minutes_of_day(cur)
        if mod >= close_t:
            cur = next_open(cur)
            continue
        if mod < open_t:
            cur = at_minutes(cur, open_t)
            continue
        close_dt = at_minutes(cur, close_t)
        available = (close_dt - cur).total_seconds() / 60.0
        if remaining <= available:
            return (cur + timedelta(minutes=remaining)).astimezone(timezone.utc).isoformat()
        remaining -= available
        cur = next_open(close_dt)
    return cur.astimezone(timezone.utc).isoformat()


def response_deadline_for(
    cycle_started_iso: str,
    settings: Optional[dict] = None,
) -> Optional[str]:
    cfg = normalize_response_settings(settings)
    if not cfg["overdue_monitoring_enabled"]:
        return None
    return add_business_minutes(cycle_started_iso, cfg["response_threshold_minutes"], cfg)


def is_past_iso(value: Optional[str], now_iso: Optional[str] = None) -> bool:
    if not value:
        return False
    now_dt = _parse_iso_utc(now_iso) if now_iso else datetime.now(timezone.utc)
    try:
        return _parse_iso_utc(value) < now_dt
    except Exception:
        return False
