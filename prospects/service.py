"""
backend/prospects/service.py

Service layer for prospects-related database operations.
Handles campaign list queries.
"""

from __future__ import annotations

from typing import Optional

import asyncpg

from core.demo import shared_org_visibility_sql


class ProspectService:
    """Service class for prospect/campaign list database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_campaign_lists(
        self,
        list_type: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> list[dict]:
        # Claim state is joined in so sidebars can render Unclaimed / Claimed
        # badges without a second round-trip; last_texted_at drives the
        # "Texted" tag (stamped by SmsService._mark_lists_texted on batch).
        base_select = """
                SELECT cl.id, cl.name, cl.created_at, cl.list_type,
                       cl.is_buyer_list, cl.is_directory,
                       cl.claimed_by_user_id, cl.claimed_at,
                       cl.last_texted_at,
                       NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), '') AS claimed_by_name
                FROM campaign_lists cl
                LEFT JOIN operators op ON op.id = cl.claimed_by_user_id
        """
        # P1-5: tenant scope. Lists with organization_id IS NULL are the
        # seeded system lists — shared infrastructure visible to every org.
        # Soft-deleted lists (migration 024) never appear in sidebars.
        conditions = ["cl.deleted_at IS NULL"]
        params = []
        if list_type:
            params.append(list_type)
            conditions.append(f"cl.list_type = ${len(params)}")
        if organization_id:
            params.append(organization_id)
            conditions.append(shared_org_visibility_sql(f"${len(params)}", "cl.organization_id"))

        where_sql = ""
        if conditions:
            where_sql = "\n                WHERE " + "\n                  AND ".join(conditions)

        rows = await self.db.fetch(
            base_select + where_sql + """
                ORDER BY cl.created_at DESC
                """,
            *params
        )
        return [dict(row) for row in rows]