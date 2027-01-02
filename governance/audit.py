"""Append-only governance audit persistence helpers."""

from __future__ import annotations

import json
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

GOVERNANCE_LOCK_ID = 7215001

MAX_AUDIT_TEXT_LENGTH = 500

_EMAIL_RE = re.compile(
    r"(?<![\w.+*-])([A-Za-z0-9._%+-]+)@([A-Za-z0-9.-]+\.[A-Za-z]{2,})(?![\w.-])"
)
_PHONE_RE = re.compile(r"(?<!\w)(\+?\d[\d\s().-]{6,}\d)(?!\w)")
_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*")
_SENSITIVE_KEY_VALUE_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key|access[_-]?token|"
    r"refresh[_-]?token|authorization|credential|credentials|ssn|"
    r"social[_-]?security|credit[_-]?card|card[_-]?number|cvv|cvc|pin|"
    r"sensitive[_-]?value)\b(\s*(?:=|:|is)\s*)([^\s,;]+)"
)
_SENSITIVE_TOKEN_PATTERNS = (
    re.compile(r"\b(?:sk|pk|rk)_(?:live|test)_[A-Za-z0-9]{8,}\b", re.IGNORECASE),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{16,}\b"),
    re.compile(
        r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"
    ),
    re.compile(
        r"(?<![\w-])(?=[A-Za-z0-9_-]{16,}(?![\w-]))(?=[A-Za-z0-9_-]*\d)"
        r"(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]+"
    ),
)
_SENSITIVE_WORD_RE = re.compile(r"(?i)\b[A-Za-z0-9_-]{8,}\b")
_SENSITIVE_WORD_MARKERS = (
    "secret",
    "token",
    "password",
    "passwd",
    "apikey",
    "api_key",
    "credential",
    "sensitive",
)
_SENSITIVE_KEY_NAMES = {
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "authorization",
    "credential",
    "credentials",
    "ssn",
    "pin",
}


def _mask_email(match: re.Match) -> str:
    local = match.group(1)
    domain = match.group(2)
    visible = local[:1] if local else ""
    return f"{visible}***@{domain}"


def _mask_phone(match: re.Match) -> str:
    digits = re.sub(r"\D", "", match.group(1))
    if len(digits) < 9:
        return match.group(0)
    return f"***-***-{digits[-4:]}"


def _redact_sensitive_word(match: re.Match) -> str:
    token = match.group(0)
    lowered = token.lower()
    if lowered in _SENSITIVE_KEY_NAMES:
        return token
    if any(marker in lowered for marker in _SENSITIVE_WORD_MARKERS):
        return "[REDACTED]"
    return token


def sanitize_audit_text(value: Any, *, max_length: int = MAX_AUDIT_TEXT_LENGTH) -> str:
    """Bound and mask recipient/sensitive data in governance audit free text.

    Plain-language reasons remain meaningful: only detected email addresses,
    telephone numbers and secret/token-like placeholders are masked or
    redacted, and the result is bounded to a stable maximum length.
    """
    if value is None:
        return ""
    text = str(value).strip()
    if not text:
        return ""
    text = _EMAIL_RE.sub(_mask_email, text)
    text = _PHONE_RE.sub(_mask_phone, text)
    text = _BEARER_RE.sub("Bearer [REDACTED]", text)
    text = _SENSITIVE_KEY_VALUE_RE.sub(
        lambda m: f"{m.group(1)}{m.group(2)}[REDACTED]", text
    )
    for pattern in _SENSITIVE_TOKEN_PATTERNS:
        text = pattern.sub("[REDACTED]", text)
    text = _SENSITIVE_WORD_RE.sub(_redact_sensitive_word, text)
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return "[REDACTED]"
    if len(text) > max_length:
        keep = max(1, max_length - 3)
        text = text[:keep].rstrip() + "..."
    return text


def _sanitize_reason_fields(value: Any) -> Any:
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if (
                isinstance(item, str)
                and (lowered == "reason" or lowered.endswith("_reason"))
            ):
                cleaned[key] = sanitize_audit_text(item)
            else:
                cleaned[key] = _sanitize_reason_fields(item)
        return cleaned
    if isinstance(value, list):
        return [_sanitize_reason_fields(item) for item in value]
    return value

AUDIT_ACTION_OWNER_DESIGNATED = "system_owner.designated"
AUDIT_ACTION_OWNER_REMOVED = "system_owner.removed"
AUDIT_ACTION_GRANT_CREATED = "global_suppression_grant.granted"
AUDIT_ACTION_GRANT_REVOKED = "global_suppression_grant.revoked"
AUDIT_ACTION_SUPPRESSION_REVOKED = "suppression.revoked"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def lock_governance(conn) -> None:
    """Serialize governance mutations inside the current transaction."""
    await conn.fetchval("SELECT pg_advisory_xact_lock($1)", GOVERNANCE_LOCK_ID)


def _json(value: Optional[dict[str, Any]]) -> str:
    return json.dumps(value or {}, ensure_ascii=False, sort_keys=True)


def parse_jsonb(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


async def insert_governance_audit(
    conn,
    *,
    action: str,
    actor_identity: str,
    target_type: str,
    target_id: str,
    reason: str,
    actor_operator_id: Optional[str] = None,
    organization_id: Optional[str] = None,
    actor_organization_id: Optional[str] = None,
    target_operator_id: Optional[str] = None,
    target_identity: Optional[str] = None,
    previous_state: Optional[dict] = None,
    new_state: Optional[dict] = None,
    evidence: Optional[dict] = None,
) -> str:
    audit_id = str(uuid.uuid4())
    now = _now()
    safe_reason = sanitize_audit_text(reason)
    safe_previous = _sanitize_reason_fields(previous_state)
    safe_new = _sanitize_reason_fields(new_state)
    safe_evidence = _sanitize_reason_fields(evidence)
    await conn.execute(
        """
        INSERT INTO governance_audit_log (
            id, organization_id, actor_organization_id, action,
            actor_operator_id, actor_identity,
            target_type, target_id, target_operator_id, target_identity,
            reason, previous_state, new_state, evidence, created_at
        ) VALUES (
            $1, $2, $3, $4, $5,
            $6, $7, $8, $9, $10,
            $11, $12::jsonb, $13::jsonb, $14::jsonb, $15
        )
        """,
        audit_id,
        organization_id,
        actor_organization_id,
        action,
        actor_operator_id,
        actor_identity,
        target_type,
        target_id,
        target_operator_id,
        target_identity,
        safe_reason,
        _json(safe_previous),
        _json(safe_new),
        _json(safe_evidence),
        now,
    )
    return audit_id
