"""
backend/core/models.py

Request models shared across multiple routers.
"""

from __future__ import annotations

from pydantic import BaseModel


class BulkActionRequest(BaseModel):
    """Payload for bulk trash operations (restore / permanent delete)."""
    ids: list[str]
