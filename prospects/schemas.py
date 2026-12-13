"""
backend/prospects/schemas.py

Pydantic V2 models for prospects endpoints.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel


class CampaignListResponse(BaseModel):
    """
    Response model for a campaign list item.

    Per SYSTEM_DESIGN.md Section 2.5:
    - id: TEXT PRIMARY KEY
    - name: TEXT NOT NULL
    - created_at: TEXT NOT NULL (ISO 8601 UTC)

    Claim fields are additive (nullable) for the List Claiming engine.
    """
    id: str
    name: str
    created_at: str
    list_type: str = "PROSPECT"
    # Buyer list (migration 037): a prospect list whose members are prospective
    # buyers; the dialer offers "Qualify to Buyer" for these lists.
    is_buyer_list: bool = False
    # Directory list (migration 074): an AGENT list holding unconfirmed agents
    # scraped from a directory (no listing / not confirmed active). Kept
    # separate in the Agents sidebar but still claimable and power-dialable.
    is_directory: bool = False
    claimed_by_user_id: Optional[str] = None
    claimed_by_name: Optional[str] = None
    claimed_at: Optional[str] = None
    last_texted_at: Optional[str] = None