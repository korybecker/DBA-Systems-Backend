"""
backend/communications/service.py

Communications service for Outbound Communications.
Owns all SQL and template-context assembly; the router only maps results
onto response schemas.

Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from typing import Optional

import asyncpg

from communications.templates import get_email_links, get_sms_links


class CommunicationService:
    """Service class for communications operations."""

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
