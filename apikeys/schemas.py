"""
backend/apikeys/schemas.py

Pydantic v2 models for the per-operator API key endpoints
(GET/POST/DELETE /api/api-keys).

Security contract: the raw key secret appears ONLY in
ApiKeyCreateResponse at creation time. List/get payloads carry the
non-sensitive key_prefix (e.g. "dba_X9k2") so operators can identify
keys without the secret ever being re-exposed.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class ApiKeyCreateRequest(BaseModel):
    """Request model for POST /api/api-keys."""

    name: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Human-readable label for the key (e.g. 'Listing scraper bookmarklet')",
    )


class ApiKeySummary(BaseModel):
    """
    List/get view of an API key. NEVER includes the raw key or its hash —
    only the display prefix and lifecycle timestamps.
    """

    id: str = Field(..., description="API key row UUID")
    name: str = Field(..., description="Human-readable label")
    key_prefix: str = Field(..., description="First characters of the key for identification (e.g. 'dba_X9k2')")
    created_at: str = Field(..., description="ISO 8601 UTC creation timestamp")
    last_used_at: Optional[str] = Field(None, description="ISO 8601 UTC timestamp of last successful authentication")
    revoked_at: Optional[str] = Field(None, description="ISO 8601 UTC revocation timestamp; null while active")


class ApiKeyCreateResponse(ApiKeySummary):
    """
    Response model for POST /api/api-keys — the ONLY payload that ever
    carries the raw key. Clients must show it once and discard it.
    """

    key: str = Field(..., description="The raw API key secret, returned exactly once at creation")
