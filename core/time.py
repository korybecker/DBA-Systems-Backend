"""
backend/core/time.py

Canonical UTC timestamp helpers (audit PR 4 §3).

Every persisted timestamp in this repository is an ISO 8601 UTC string in a
TEXT column (`datetime.now(timezone.utc).isoformat()`), and every parser must
tolerate the trailing `Z` form some external payloads (Twilio, Documenso)
produce. Centralizing both here keeps the format identical across modules.
"""

from __future__ import annotations

from datetime import datetime, timezone


def utc_now_iso() -> str:
    """Current UTC instant as an ISO 8601 string with a +00:00 offset."""
    return datetime.now(timezone.utc).isoformat()


def parse_iso_utc(value: str | None) -> datetime | None:
    """
    Parse an ISO-8601 TEXT timestamp, accepting a trailing `Z` as UTC.

    Returns None for empty/invalid input (callers treat an unparseable
    external timestamp as absent rather than raising on a webhook path).
    """
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
