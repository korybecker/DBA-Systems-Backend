"""
backend/communications/schemas.py

Pydantic schemas for Outbound Communications.
Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from pydantic import BaseModel, Field


class EmailLink(BaseModel):
    """Email link with mailto: href."""
    template_key: str
    label: str
    href: str


class SmsLink(BaseModel):
    """SMS link with sms: href."""
    template_key: str
    label: str
    href: str


class CommunicationsResponse(BaseModel):
    """Response for GET /api/leads/{id}/communications."""
    lead_id: str
    email_links: list[EmailLink]
    sms_links: list[SmsLink]
