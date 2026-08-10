"""
backend/communications/service.py

Communications service for Outbound Communications & Drip Scheduling.
Owns all SQL and template-context assembly; the router only maps results
onto response schemas.

Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from communications.schemas import DripScheduleRequest
from communications.templates import get_email_links, get_sms_links


class CommunicationService:
    """Service class for communications and drip-scheduling operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_lead(self, lead_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        """Fetch a non-deleted lead by id, or None when it does not exist.

        P1-5: when an organization scope is supplied, rows outside it are
        invisible (treated as non-existent -> router 404).
        """
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [lead_id, organization_id] if organization_id else [lead_id]
        row = await self.db.fetchrow(
            f"SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params
        )
        return dict(row) if row else None

    def build_communication_links(self, lead: dict, username: str) -> dict:
        """
        Build outbound communication links (mailto: and sms:) for a lead.

        Returns {"email_links": [...], "sms_links": [...]} with pre-built
        URLs. mailto: subject/body are URL-encoded; sms: body is URL-encoded
        and truncated to 160 characters maximum.
        """
        # Build lead data for template interpolation
        lead_data = {
            "address": lead.get("address", ""),
            "listed_price": lead.get("listed_price", 0),
            "seller_name": "Seller",  # Could be extended to store seller name
            "seller_email": "seller@example.com",  # Could be extended
            "seller_phone": "+15551234567",  # Could be extended
            "agent_name": username,
            "agent_phone": "555-123-4567",
            "city": "New York",  # Could be extracted from address
            "offer_amount": f"${lead.get('listed_price', 0):,}",
        }

        return {
            "email_links": get_email_links(lead_data),
            "sms_links": get_sms_links(lead_data),
        }

    async def schedule_drip(self, lead_id: str, schedule: DripScheduleRequest) -> list[str]:
        """
        Insert drip actions for a lead. Returns the created drip action ids.
        """
        drip_ids: list[str] = []
        now = datetime.now(timezone.utc).isoformat()

        for action in schedule.actions:
            action_id = str(uuid.uuid4())

            await self.db.execute(
                """
                INSERT INTO drip_actions (id, lead_id, action_type, template_key, scheduled_at, created_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                action_id, lead_id, action.type, action.template_key, action.scheduled_at, now
            )

            drip_ids.append(action_id)

        return drip_ids

    async def get_drip_timeline(self, lead_id: str, organization_id: Optional[str] = None) -> list[dict]:
        """
        Fetch the drip timeline for a lead, oldest first, with the
        is_past_due flag computed for each action.

        P1-5: when an organization scope is supplied, timelines for leads
        outside it resolve as empty (no existence leak, no contract change).
        """
        if organization_id:
            rows = await self.db.fetch(
                """
                SELECT d.id, d.action_type, d.template_key, d.scheduled_at, d.executed_at
                FROM drip_actions d
                JOIN leads l ON l.id = d.lead_id
                WHERE d.lead_id = $1 AND l.organization_id = $2
                ORDER BY d.scheduled_at ASC
                """,
                lead_id, organization_id
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id, action_type, template_key, scheduled_at, executed_at
                FROM drip_actions
                WHERE lead_id = $1
                ORDER BY scheduled_at ASC
                """,
                lead_id
            )

        now = datetime.now(timezone.utc)
        actions: list[dict] = []

        for row in rows:
            scheduled_at = datetime.fromisoformat(row["scheduled_at"].replace("Z", "+00:00"))
            is_past_due = scheduled_at < now and row["executed_at"] is None

            actions.append({
                "id": row["id"],
                "action_type": row["action_type"],
                "template_key": row["template_key"],
                "scheduled_at": row["scheduled_at"],
                "executed_at": row["executed_at"],
                "is_past_due": is_past_due,
            })

        return actions
