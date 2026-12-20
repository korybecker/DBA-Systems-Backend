"""
backend/core/email.py

Email normalization, synthetic-placeholder classification, and the agent
email availability/verification vocabulary.

Older bookmarklet builds fabricated deterministic placeholder addresses under
the reserved `@scraped.com` domain when a listing exposed no real email. Those
addresses are never deliverable, so this module is the single classifier used
by ingestion (backward-compatible ignore), schema validation, the data
migration, and every outbound email guard.
"""

from __future__ import annotations

import re
from typing import Any, Optional

# Reserved domain used by legacy bookmarklet builds for generated placeholders.
SYNTHETIC_EMAIL_DOMAIN = "scraped.com"

# Agent email availability / verification states. Unsubscribe-suppression
# status lives independently in email_unsubscribes / communication_suppressions
# and is never folded into this vocabulary.
AGENT_EMAIL_STATUS_UNKNOWN = "unknown"
AGENT_EMAIL_STATUS_UNVERIFIED = "unverified"
AGENT_EMAIL_STATUS_VERIFIED = "verified"
AGENT_EMAIL_STATUS_BOUNCED = "bounced"
AGENT_EMAIL_STATUSES = (
    AGENT_EMAIL_STATUS_UNKNOWN,
    AGENT_EMAIL_STATUS_UNVERIFIED,
    AGENT_EMAIL_STATUS_VERIFIED,
    AGENT_EMAIL_STATUS_BOUNCED,
)
VALID_AGENT_EMAIL_STATUSES = frozenset(AGENT_EMAIL_STATUSES)

_EMAIL_RE = re.compile(
    r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@"
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$"
)

# Shape emitted by the legacy scraper/backend placeholder generators:
#   <slug>@scraped.com  or  <slug>.<last10digits>@scraped.com
# where <slug> is lowercase alphanumeric segments separated by dots.
_GENERATED_PLACEHOLDER_LOCAL_RE = re.compile(
    r"^[a-z0-9]+(?:\.[a-z0-9]+)*(?:\.[0-9]{10})?$"
)


def normalize_email_value(value: Any) -> Optional[str]:
    """Return a lowercased/trimmed address, or None for blank input."""
    if value is None:
        return None
    cleaned = str(value).strip().lower()
    return cleaned or None


def is_synthetic_placeholder_email(value: Any) -> bool:
    """True for any address under the reserved synthetic placeholder domain.

    Used for outbound rejection: a conservative domain check means even an
    oddly-shaped @scraped.com address can never receive email.
    """
    cleaned = normalize_email_value(value)
    if not cleaned or "@" not in cleaned:
        return False
    _, _, domain = cleaned.rpartition("@")
    return domain == SYNTHETIC_EMAIL_DOMAIN


def is_confidently_generated_placeholder_email(value: Any) -> bool:
    """True when the address matches the exact legacy generator shape.

    Migration uses this stricter check so an unusual/possibly-legitimate
    @scraped.com address is preserved and flagged for review instead of erased.
    """
    cleaned = normalize_email_value(value)
    if not cleaned or not is_synthetic_placeholder_email(cleaned):
        return False
    local, _, _ = cleaned.rpartition("@")
    return bool(_GENERATED_PLACEHOLDER_LOCAL_RE.match(local))


def is_valid_email(value: Any) -> bool:
    cleaned = normalize_email_value(value)
    return bool(cleaned and len(cleaned) <= 254 and _EMAIL_RE.match(cleaned))


def assert_not_synthetic_email(value: Any, *, field: str = "email") -> None:
    """Raise ValueError when an explicit email input is a known placeholder."""
    if is_synthetic_placeholder_email(value):
        raise ValueError(
            f"{field} cannot be a generated placeholder address "
            f"(@{SYNTHETIC_EMAIL_DOMAIN}). Provide a real email address or leave it blank."
        )


def validate_email_status_pair(email: Any, status: Optional[str]) -> str:
    """Resolve and validate an (email, email_status) pair.

    Rules:
      - No address => status is 'unknown' (availability unknown).
      - Address present => one of 'unverified' / 'verified' / 'bounced';
        omitted defaults to 'unverified'.
    """
    cleaned = normalize_email_value(email)
    if status is None:
        return (
            AGENT_EMAIL_STATUS_UNVERIFIED if cleaned else AGENT_EMAIL_STATUS_UNKNOWN
        )
    norm = str(status).strip().lower()
    if norm not in VALID_AGENT_EMAIL_STATUSES:
        raise ValueError(
            "email_status must be one of: " + ", ".join(AGENT_EMAIL_STATUSES)
        )
    if cleaned is None and norm != AGENT_EMAIL_STATUS_UNKNOWN:
        raise ValueError(
            "email_status must be 'unknown' when no email address is stored"
        )
    if cleaned is not None and norm == AGENT_EMAIL_STATUS_UNKNOWN:
        raise ValueError(
            "email_status cannot be 'unknown' while an email address is stored"
        )
    return norm
