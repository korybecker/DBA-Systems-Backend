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

from pydantic import BaseModel, Field, field_validator, model_validator

# 2-letter US state abbreviations, normalized to uppercase on write.
VALID_STATE_PATTERN = r"^[A-Z]{2}$"

# Buyer kinds (migration 042): ordinary Buyers vs Developers (buy land/teardowns
# to build). Mirrors the buyers_buyer_type_check DB CHECK and the frontend
# BUYER_TYPES constant — change all copies together.
VALID_BUYER_TYPES = ("buyer", "developer")

# Buyer sources (migration 046 widened the CHECK): 'manual' (admin add),
# 'public_form' (website signup), 'dialer' (qualified from a prospect), and
# 'facebook' (admin add carrying a Facebook profile URL). Mirrors the
# buyers_source_check DB CHECK and the frontend BUYER_SOURCES constant —
# change all copies together.
VALID_BUYER_SOURCES = ("manual", "public_form", "dialer", "facebook", "import")


def normalize_facebook_url(value: Optional[str]) -> Optional[str]:
    """Trim a Facebook profile URL; blank collapses to None.

    A bare value without a scheme (e.g. 'facebook.com/jane') gets an https://
    prefix so the stored URL is always a safe, clickable link. Non-Facebook
    domains are left untouched — the field is a free-form profile link."""
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    if not cleaned.lower().startswith(("http://", "https://")):
        cleaned = f"https://{cleaned}"
    return cleaned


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
        default_factory=list,
        description="Markets the buyer wants blasts for (empty when is_nationwide)",
    )
    buyer_type: str = Field(
        "buyer", description="Buyer kind: 'buyer' or 'developer'"
    )
    is_nationwide: bool = Field(
        False, description="Receive every blast regardless of market"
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

    @field_validator("buyer_type", mode="before")
    @classmethod
    def normalize_buyer_type(cls, v: Optional[str]) -> str:
        """Trim + lowercase; blank defaults to 'buyer'. Reject unknown kinds."""
        cleaned = str(v).strip().lower() if v is not None else ""
        if not cleaned:
            return "buyer"
        if cleaned not in VALID_BUYER_TYPES:
            raise ValueError(f"buyer_type must be one of {', '.join(VALID_BUYER_TYPES)}")
        return cleaned

    @model_validator(mode="after")
    def require_markets_unless_nationwide(self) -> "BuyerSignupRequest":
        """A market is required unless the buyer opted into nationwide reach."""
        if not self.is_nationwide and not self.markets:
            raise ValueError("At least one market is required unless the buyer is nationwide.")
        return self


class BuyerCreateRequest(BuyerSignupRequest):
    """Admin manual-add payload — signup fields plus an optional Facebook URL.

    When `facebook_url` is set the buyer is stored with source='facebook'
    (a manual buyer distinguishable by their social profile).
    """

    facebook_url: Optional[str] = Field(
        None, max_length=500, description="Facebook profile URL (source='facebook')"
    )

    @field_validator("facebook_url", mode="before")
    @classmethod
    def normalize_facebook(cls, v: Optional[str]) -> Optional[str]:
        return normalize_facebook_url(v)


class BuyerMarketResponse(BaseModel):
    """One market entry on the wire."""

    id: str
    city: Optional[str] = None
    state: str


class BuyerResponse(BaseModel):
    """Single buyer record with their markets and dialer state."""

    id: str
    organization_id: Optional[str] = None
    full_name: str
    phone: str
    email: Optional[str] = None
    source: str
    buyer_type: str = "buyer"
    is_nationwide: bool = False
    facebook_url: Optional[str] = None
    list_id: Optional[str] = None
    notes: Optional[str] = None
    no_answer_count: int = 0
    last_contacted_at: Optional[str] = None
    last_inbound_call_at: Optional[str] = None
    call_count: int = 0
    answered_count: int = 0
    markets: list[BuyerMarketResponse] = Field(default_factory=list)
    created_at: str
    updated_at: str

    @field_validator("is_nationwide", mode="before")
    @classmethod
    def coerce_nationwide_flag(cls, v) -> bool:
        """DB stores INTEGER 0/1; expose a real bool on the wire."""
        return bool(v)


class BuyerListResponse(BaseModel):
    """Paginated buyers list (standard envelope)."""

    items: list[BuyerResponse]
    total: int
    page: int
    per_page: int
    pages: int


class BuyerUpdateRequest(BaseModel):
    """Admin update payload — replace name/phone/email/type and optionally markets."""

    full_name: Optional[str] = Field(None, min_length=1, max_length=200)
    phone: Optional[str] = Field(None, min_length=7, max_length=30)
    email: Optional[str] = Field(None, max_length=254)
    buyer_type: Optional[str] = Field(None, description="'buyer' or 'developer'")
    is_nationwide: Optional[bool] = None
    facebook_url: Optional[str] = Field(
        None, max_length=500, description="Facebook profile URL ('' clears it)"
    )
    markets: Optional[list[BuyerMarketInput]] = Field(
        None, description="Replace markets; empty clears them (nationwide buyers)"
    )
    notes: Optional[str] = Field(
        None, max_length=4000, description="Operator notes (migration 075)"
    )

    @field_validator("facebook_url", mode="before")
    @classmethod
    def normalize_facebook(cls, v: Optional[str]) -> Optional[str]:
        return normalize_facebook_url(v)

    @field_validator("email", mode="before")
    @classmethod
    def normalize_email(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip().lower()
        return cleaned or None

    @field_validator("buyer_type", mode="before")
    @classmethod
    def normalize_buyer_type(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip().lower()
        if not cleaned:
            return None
        if cleaned not in VALID_BUYER_TYPES:
            raise ValueError(f"buyer_type must be one of {', '.join(VALID_BUYER_TYPES)}")
        return cleaned


class BuyerListMoveRequest(BaseModel):
    """Power-dialer disposition: move a buyer to another buyer list."""

    list_id: str = Field(..., min_length=1, max_length=200, description="Target campaign list ID")
    notes: Optional[str] = Field(
        None, max_length=4000, description="Optional dialer notes draft to persist"
    )


class BuyerNoAnswerRequest(BaseModel):
    """Power-dialer No Answer disposition.

    `market` is optional and only used by the API/UI to scope the redial
    floor; the counter itself is always global to the buyer.
    """

    market: Optional[str] = Field(None, max_length=120, description="'City, ST' scope")
    notes: Optional[str] = Field(
        None, max_length=4000, description="Optional dialer notes draft to persist"
    )


class BuyerMarketOption(BaseModel):
    """Distinct buyer market used by the filter picker."""

    city: Optional[str] = None
    state: str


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
