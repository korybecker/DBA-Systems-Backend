"""
backend/buyers/schemas.py

Pydantic v2 models for the buyer-blaster module.

Covers:
- Public self-signup (main website form) and admin CRUD payloads
- Market entries (city NULL = entire state)
- Blast trigger / status responses (202-accepted task-queue contract)
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field, field_validator

# 2-letter US state abbreviations, normalized to uppercase on write.
VALID_STATE_PATTERN = r"^[A-Z]{2}$"


class BuyerMarketInput(BaseModel):
    """One market entry for a buyer. `city` omitted/None = entire state."""

    city: Optional[str] = Field(
        None, max_length=100, description="City name (None = entire state)"
    )
    state: str = Field(..., min_length=2, max_length=2, description="2-letter US state abbreviation")

    @field_validator("state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        """Strip whitespace and uppercase so 'tn' / 'TN' / ' Tn ' all become 'TN'."""
        if v is None:
            return None
        return str(v).strip().upper()

    @field_validator("city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        """Trim whitespace; blank strings collapse to None (entire state)."""
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned.title() if cleaned else None


class BuyerSignupRequest(BaseModel):
    """Public self-registration payload (main website form, no auth)."""

    full_name: str = Field(..., min_length=1, max_length=200, description="Buyer full name")
    phone: str = Field(..., min_length=7, max_length=30, description="Buyer phone number")
    email: Optional[str] = Field(
        None, max_length=254, description="Buyer email address (optional)"
    )
    markets: list[BuyerMarketInput] = Field(
        ..., min_length=1, description="Markets the buyer wants blasts for (min 1)"
    )

    @field_validator("email", mode="before")
    @classmethod
    def normalize_email(cls, v: Optional[str]) -> Optional[str]:
        """Lowercase emails so dedup is case-insensitive (matches operators.email).

        Blank/whitespace collapses to None so buyers without an email store NULL
        (a buyer is not required to have one)."""
        if v is None:
            return None
        cleaned = str(v).strip().lower()
        return cleaned or None


class BuyerCreateRequest(BuyerSignupRequest):
    """Admin manual-add payload — same fields as signup, source='manual'."""


class BuyerMarketResponse(BaseModel):
    """One market entry on the wire."""

    id: str
    city: Optional[str] = None
    state: str


class BuyerResponse(BaseModel):
    """Single buyer record with their markets."""

    id: str
    organization_id: Optional[str] = None
    full_name: str
    phone: str
    email: Optional[str] = None
    source: str
    markets: list[BuyerMarketResponse] = Field(default_factory=list)
    created_at: str
    updated_at: str


class BuyerListResponse(BaseModel):
    """Paginated buyers list (standard envelope)."""

    items: list[BuyerResponse]
    total: int
    page: int
    per_page: int
    pages: int


class BuyerUpdateRequest(BaseModel):
    """Admin update payload — replace name/phone/email and optionally markets."""

    full_name: Optional[str] = Field(None, min_length=1, max_length=200)
    phone: Optional[str] = Field(None, min_length=7, max_length=30)
    email: Optional[str] = Field(None, max_length=254)
    markets: Optional[list[BuyerMarketInput]] = Field(None, min_length=1)

    @field_validator("email", mode="before")
    @classmethod
    def normalize_email(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip().lower()
        return cleaned or None


class BlastTriggerRequest(BaseModel):
    """
    Manual blast trigger. `force=true` bypasses the idempotency gate
    (the check for an existing pending/in_progress blast for the lead),
    allowing a genuine resend after a failed blast.
    """

    force: bool = Field(False, description="Skip the existing-pending-blast check and enqueue a fresh blast")


class BlastResponse(BaseModel):
    """202 Accepted response for a queued blast."""

    blast_id: str
    lead_id: str
    status: str
    recipient_count: int


class BlastRecipientResponse(BaseModel):
    """Per-recipient outcome within a blast."""

    id: str
    buyer_id: str
    email: str
    status: str
    error: Optional[str] = None
    sent_at: Optional[str] = None


class BlastHistoryItem(BaseModel):
    """One blast row for the history view."""

    id: str
    lead_id: Optional[str] = None
    lead_address: Optional[str] = None
    status: str
    recipient_count: int
    sent_count: int
    error: Optional[str] = None
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None


class BlastHistoryResponse(BaseModel):
    """Paginated blast history."""

    items: list[BlastHistoryItem]
    total: int
    page: int
    per_page: int
    pages: int
