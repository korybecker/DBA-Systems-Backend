"""
backend/core/address.py

Canonical US property-address parsing helpers (audit PR 4 §3).

The system stores a single free-text `address` column in the
"123 Main St, Nashville, TN 37201" shape. Several modules independently
re-derived the street / city / state / zip from that string; this module is the
one home for those rules so they never drift. All helpers are total: they
return empty/None for unparseable input rather than raising, because addresses
arrive from third-party exports and webhooks.
"""

from __future__ import annotations

import re
from typing import Optional

# "123 Main St, Nashville, TN 37201" -> the comma-delimited parts.
_COMMA_SPLIT = re.compile(r"\s*,\s*")


def compose_address(
    street: object, city: object, state: object, zip_code: object
) -> str:
    """
    Compose "Street, City, ST ZIP", tolerating any missing component.

    A blank street yields "" (callers only compose when they actually have a
    street). city/state/zip are joined with the shape the rest of the system
    parses back out, so a round-trip through parse_address_market works.
    """
    street_s = str(street or "").strip()
    city_s = str(city or "").strip()
    state_s = str(state or "").strip()
    zip_s = str(zip_code or "").strip()
    if not street_s:
        return ""
    city_state = f"{city_s}, {state_s}".strip(", ") if (city_s or state_s) else ""
    if city_state and zip_s:
        return f"{street_s}, {city_state} {zip_s}"
    if city_state:
        return f"{street_s}, {city_state}"
    if zip_s:
        return f"{street_s}, {zip_s}"
    return street_s


def parse_address_market(address: Optional[str]) -> tuple[Optional[str], Optional[str]]:
    """
    Extract (city, state) from a free-text property address.

    Expects the "123 Main St, Nashville, TN 37201" shape. Returns (None, None)
    when the address cannot be parsed — callers treat that as "no market".
    """
    if not address or not str(address).strip():
        return None, None
    parts = [p.strip() for p in str(address).split(",")]
    if len(parts) < 2:
        return None, None
    city = parts[-2].strip().title()
    state_token = parts[-1].strip().split(" ")[0].upper()
    if len(state_token) != 2 or not state_token.isalpha():
        return None, None
    return (city or None), state_token


def street_of(address: Optional[str]) -> str:
    """
    Street portion of a "Street, City, ST ZIP" address — everything before the
    first comma, trimmed. Used for offer-email subjects and attach-list text.
    """
    if not address:
        return ""
    return str(address).split(",")[0].strip()


def parse_address_parts(
    address: Optional[str],
) -> tuple[str, str, str, str]:
    """
    Best-effort (street, city, state, zip) split of a comma-delimited address.

    Returns empty strings for components that are absent. Used by buyer-blast
    emails that only need to name the market.
    """
    if not address or not str(address).strip():
        return "", "", "", ""
    parts = [p.strip() for p in _COMMA_SPLIT.split(str(address).strip())]
    street = parts[0] if parts else ""
    city = parts[-2] if len(parts) >= 2 else ""
    tail = parts[-1] if len(parts) >= 2 else ""
    tokens = tail.split(" ") if tail else []
    state = tokens[0].upper() if tokens else ""
    zip_code = " ".join(tokens[1:]).strip() if len(tokens) > 1 else ""
    return street, city, state, zip_code


def slugify(value: object) -> str:
    """Lowercase, hyphen-joined, ASCII-safe slug for filenames/keys."""
    text = re.sub(r"[^a-zA-Z0-9]+", "-", str(value or "").strip().lower())
    return text.strip("-")
