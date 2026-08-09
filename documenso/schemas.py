# backend/documenso/schemas.py
"""
Request models for the Documenso offer endpoints.

Draft path (Review-and-Trigger): flat PDF emailed to the listing agent.
Official path: Documenso e-signature envelope for all parties.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, model_validator


class DraftOfferRequest(BaseModel):
    """Draft path payload — flat PDF compiled in RAM and emailed to the
    listing agent via Resend. Never touches Documenso."""
    prospect_or_lead_id: str
    dialer_source: Optional[str] = "prospects"  # "prospects" vs "agents"
    purchase_price: float
    earnest_money: float = 1000.0
    closing_days: int = 30
    # Isolated party fields (manual operator input is authoritative, P3)
    seller_name: Optional[str] = None
    seller_email: Optional[str] = None   # upserted onto the lead when present
    agent_name: Optional[str] = None
    agent_email: str                     # Resend delivery target (required)


class SendOfferRequest(BaseModel):
    """Official path payload — Documenso e-signature envelope for Buyer (r1),
    Seller (r2), and conditionally the Listing Agent (r3)."""
    prospect_or_lead_id: str
    dialer_source: Optional[str] = "prospects"  # parity with the draft model (D1)
    purchase_price: float
    earnest_money: float = 1000.0
    closing_days: int = 30
    # Isolated party fields
    seller_name: str
    seller_email: str
    agent_name: Optional[str] = None
    agent_email: Optional[str] = None
    require_agent_signature: bool = False

    @model_validator(mode="after")
    def _agent_fields_required_when_signature_requested(self):
        """Fail fast (HTTP 422) before any PDF or Documenso work occurs when
        the operator requires an agent signature but omitted agent identity."""
        if self.require_agent_signature:
            if not self.agent_name or not self.agent_name.strip():
                raise ValueError("agent_name is required when require_agent_signature is true")
            if not self.agent_email or not self.agent_email.strip():
                raise ValueError("agent_email is required when require_agent_signature is true")
        return self
