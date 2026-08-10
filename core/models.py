"""
backend/core/models.py

Request models and shared constants used across multiple routers.
"""

from __future__ import annotations

from pydantic import BaseModel

# Well-known ID of the default organization created in migration 003
# (003_multi_tenant_claims.py). System/webhook-created rows that carry no
# operator context (e.g. bookmarklet-ingested leads) are attributed here.
DEFAULT_ORG_ID = "org-driven-by-assets"


class BulkActionRequest(BaseModel):
    """Payload for bulk trash operations (restore / permanent delete)."""
    ids: list[str]
