"""
backend/prospects/service.py

Service layer for prospects-related database operations.
Handles campaign list queries.
"""

from __future__ import annotations

from typing import Optional

import asyncpg


class ProspectService:
    """Service class for prospect/campaign list database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_campaign_lists(self, list_type: Optional[str] = None) -> list[dict]:
        if list_type:
            rows = await self.db.fetch(
                """
                SELECT id, name, created_at, list_type
                FROM campaign_lists
                WHERE list_type = $1
                ORDER BY created_at DESC
                """,
                list_type
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id, name, created_at, list_type
                FROM campaign_lists
                ORDER BY created_at DESC
                """
            )
        return [dict(row) for row in rows]