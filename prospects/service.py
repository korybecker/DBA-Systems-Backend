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
        # Claim state is joined in so sidebars can render Unclaimed / Claimed
        # badges without a second round-trip.
        base_select = """
                SELECT cl.id, cl.name, cl.created_at, cl.list_type,
                       cl.claimed_by_user_id, cl.claimed_at,
                       NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), '') AS claimed_by_name
                FROM campaign_lists cl
                LEFT JOIN operators op ON op.id = cl.claimed_by_user_id
        """
        if list_type:
            rows = await self.db.fetch(
                base_select + """
                WHERE cl.list_type = $1
                ORDER BY cl.created_at DESC
                """,
                list_type
            )
        else:
            rows = await self.db.fetch(
                base_select + """
                ORDER BY cl.created_at DESC
                """
            )
        return [dict(row) for row in rows]