"""
backend/marketing/schemas.py

Pydantic v2 request/response models for the Marketing module.

A marketing entry is a work item in one of two flows (SYSTEM_DESIGN.md —
marketing/broadcast surface):
  - 'buyer_broadcast': a property flier (uploaded PDF) marketed to buyers in a
    market — the "which markets do I need buyers in?" list.
  - 'agent_offer': an offer PDF (uploaded) to be emailed to one agent for a
    listing, with the offer type and free-form parameters.

Vocabulary constants here mirror the DB CHECK constraints (migration 047) and
the frontend mirrors in lib/types.ts / useMarketing.ts — change all copies
together (root AGENTS.md vocabulary rule).
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

# Reuse the offer-domain option-term mixins so a generated marketing contract
# validates its deal economics exactly like the Documents-page offer modal
# (single source of truth for the creative/novation/subject-to rules).
from documenso.schemas import (
    ContractTermsOptionsMixin,
    CreativeTermsMixin,
    NovationTermsMixin,
    SubjectToTermsMixin,
)

# ── Vocabulary (mirrors migration 047 CHECK constraints) ────────────────────
VALID_ENTRY_KINDS = ("buyer_broadcast", "agent_offer")
VALID_ENTRY_STATUSES = ("active", "paused", "closed")
VALID_OFFER_TYPES = ("Cash", "Subject-To", "Seller Finance")
VALID_SEND_AUDIENCES = ("buyer", "agent")

EntryKind = Literal["buyer_broadcast", "agent_offer"]
EntryStatus = Literal["active", "paused", "closed"]
OfferType = Literal["Cash", "Subject-To", "Seller Finance"]
SendAudience = Literal["buyer", "agent"]

# A caps guard for the free-form parameter bag (future flier/offer generation).
MAX_PARAMS_JSON_BYTES = 20_000


def _normalize_state(value: Optional[str]) -> Optional[str]:
    """Normalize a US state token to a 2-letter uppercase code, else None."""
    if value is None:
        return None
    token = str(value).strip().upper()
    if len(token) != 2 or not token.isalpha():
        return None
    return token


class MarketingEntryCreateRequest(BaseModel):
    """Create a marketing entry (buyer broadcast or agent offer)."""

    kind: EntryKind = Field(..., description="'buyer_broadcast' or 'agent_offer'.")
    title: Optional[str] = Field(None, max_length=200, description="Optional label; derived when omitted.")
    lead_id: Optional[str] = Field(None, description="Linked lead (the property/listing).")
    agent_id: Optional[str] = Field(None, description="Linked agent (agent_offer only).")
    market_city: Optional[str] = Field(None, max_length=120, description="Market city (free-form; not required to be in the catalog).")
    market_state: Optional[str] = Field(None, max_length=2, description="2-letter market state.")
    market_id: Optional[str] = Field(None, description="Optional global markets catalog link.")
    offer_type: Optional[OfferType] = Field(None, description="Offer type for agent_offer entries.")
    params: Optional[dict[str, Any]] = Field(None, description="Free-form parameter bag (forward-compatible).")
    status: EntryStatus = Field("active", description="Manual marketing toggle.")

    @field_validator("market_state", mode="before")
    @classmethod
    def _state(cls, value: Optional[str]) -> Optional[str]:
        return _normalize_state(value)

    @field_validator("market_city", mode="before")
    @classmethod
    def _city(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        token = str(value).strip()
        return token or None

    @field_validator("lead_id", "agent_id", "market_id", mode="before")
    @classmethod
    def _blank_to_none(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        token = str(value).strip()
        return token or None

    @field_validator("params")
    @classmethod
    def _cap_params(cls, value: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
        if value is None:
            return None
        import json

        if len(json.dumps(value).encode("utf-8")) > MAX_PARAMS_JSON_BYTES:
            raise ValueError("params payload is too large.")
        return value


class MarketingEntryUpdateRequest(BaseModel):
    """Partial update; use model_dump(exclude_unset=True) for clear-vs-ignore."""

    title: Optional[str] = Field(None, max_length=200)
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    market_city: Optional[str] = Field(None, max_length=120)
    market_state: Optional[str] = Field(None, max_length=2)
    market_id: Optional[str] = None
    offer_type: Optional[OfferType] = None
    params: Optional[dict[str, Any]] = None
    status: Optional[EntryStatus] = None

    @field_validator("market_state", mode="before")
    @classmethod
    def _state(cls, value: Optional[str]) -> Optional[str]:
        return _normalize_state(value)

    @field_validator("params")
    @classmethod
    def _cap_params(cls, value: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
        if value is None:
            return None
        import json

        if len(json.dumps(value).encode("utf-8")) > MAX_PARAMS_JSON_BYTES:
            raise ValueError("params payload is too large.")
        return value


class MarketingEntryResponse(BaseModel):
    """A marketing entry as returned to the client."""

    id: str
    organization_id: Optional[str] = None
    kind: str
    title: Optional[str] = None
    lead_id: Optional[str] = None
    lead_address: Optional[str] = None
    agent_id: Optional[str] = None
    agent_name: Optional[str] = None
    agent_email: Optional[str] = None
    market_city: Optional[str] = None
    market_state: Optional[str] = None
    market_id: Optional[str] = None
    offer_type: Optional[str] = None
    params: Optional[dict[str, Any]] = None
    has_document: bool = False
    document_filename: Optional[str] = None
    status: str
    created_by: Optional[str] = None
    created_at: str
    updated_at: str
    # Convenience coverage: number of market-matched buyers, computed for
    # buyer_broadcast entries (None for agent_offer).
    buyer_count: Optional[int] = None


class MarketingEntryListResponse(BaseModel):
    items: list[MarketingEntryResponse]
    total: int
    page: int
    per_page: int
    pages: int


class MarketingRecipient(BaseModel):
    """One candidate recipient for a buyer broadcast (preview / selection)."""

    id: str
    full_name: str
    email: Optional[str] = None
    is_nationwide: bool = False
    buyer_type: Optional[str] = None
    last_sent_at: Optional[str] = None


class MarketingRecipientsResponse(BaseModel):
    items: list[MarketingRecipient]
    total: int


class MarketToSourceItem(BaseModel):
    """A market that active buyer broadcasts target, with buyer coverage."""

    market_city: Optional[str] = None
    market_state: str
    entry_count: int
    buyer_count: int


class MarketsToSourceResponse(BaseModel):
    items: list[MarketToSourceItem]


class MarketingSendRequest(BaseModel):
    """Trigger a send for an entry.

    `audience='buyer'` (buyer_broadcast): `buyer_ids` selects specific buyers;
    omit/null to send to every market-matched buyer (bulk).
    `audience='agent'` (agent_offer): `buyer_ids` is ignored; `document_ids`
    selects which current contract versions to attach (omit/null = all current,
    or the legacy single upload).
    """

    audience: SendAudience = Field(..., description="'buyer' or 'agent'.")
    buyer_ids: Optional[list[str]] = Field(None, description="Explicit buyer selection; omit for all matching.")
    document_ids: Optional[list[str]] = Field(
        None,
        description="Current marketing_entry_documents ids to attach for agent offers; omit for all current.",
    )


class MarketingSendResult(BaseModel):
    entry_id: str
    audience: str
    queued_count: int
    skipped_count: int
    suppressed_count: int = 0
    skipped: list[dict[str, str]] = Field(default_factory=list)


class MarketingSendLogItem(BaseModel):
    id: str
    entry_id: str
    audience: str
    recipient_email: str
    recipient_name: Optional[str] = None
    status: str
    error: Optional[str] = None
    is_test: bool = False
    created_at: str
    sent_at: Optional[str] = None
    suppressed_at: Optional[str] = None
    suppressed_reason: Optional[str] = None


class MarketingSendLogResponse(BaseModel):
    items: list[MarketingSendLogItem]
    total: int
    page: int
    per_page: int
    pages: int


class MarketingTestSendRequest(BaseModel):
    """
    Body for POST /api/marketing/entries/{id}/send-test. When omitted, the
    recipient defaults to the entry's agent (offers) or the configured test
    buyer email (broadcasts).
    """

    recipient_email: Optional[str] = Field(None, max_length=320, description="The single test address; defaults per entry kind.")

    @field_validator("recipient_email", mode="before")
    @classmethod
    def _blank_to_none(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        token = str(value).strip()
        if not token:
            return None
        from core.email import assert_not_synthetic_email
        assert_not_synthetic_email(token, field="recipient_email")
        return token


class MarketingSettingsResponse(BaseModel):
    """Test-safety configuration surfaced to the admin Marketing page."""

    test_mode: bool = False
    test_buyer_email: Optional[str] = None
    test_agent_email: Optional[str] = None


class SubscriptionMarket(BaseModel):
    """A market a subscriber covers (for the unsubscribe page content)."""

    city: Optional[str] = None
    state: str


class SubscriptionStatusResponse(BaseModel):
    """
    Public email-subscription context for the CRM /unsubscribe page and the
    unsubscribe/resubscribe actions (all token-gated, no session).
    """

    email: str
    status: Literal["subscribed", "unsubscribed"]
    is_buyer: bool = False
    name: Optional[str] = None
    markets: list[SubscriptionMarket] = Field(default_factory=list)


# ── Generated contract documents (marketing_entry_documents) ─────────────────
# The versioned contract PDFs attached to an agent-offer entry. Each generate
# call renders one draft contract per selected listing and persists it to R2;
# regenerating the same listing creates the next version, and the send attaches
# every listing's current version.

class MarketingContractItem(BaseModel):
    """One contract to render.

    An item covers one listing (single offer) or several listings (joint
    purchase), and carries the combined asking price for that contract.
    `lead_ids` is the canonical input; the legacy singular `lead_id` is still
    accepted and folded into `lead_ids` so older clients keep working.

    `custom_html`, when present, is the operator-edited base template used for
    this generation only (manager/admin capability, enforced by the admin-only
    marketing router).
    """

    lead_ids: list[str] = Field(
        default_factory=list,
        description="Listings covered by this contract, in display order. Multiple ids render a joint-purchase contract.",
    )
    lead_id: Optional[str] = Field(
        None,
        description="Legacy single-listing id; normalized into lead_ids.",
    )
    purchase_price: float = Field(
        ..., gt=0, description="Combined offer price in dollars for this contract."
    )
    property_address: Optional[str] = Field(
        None, description="Subject address used when no lead record is selected (manual entry)."
    )
    custom_html: Optional[str] = Field(
        None, description="Operator-edited base-template HTML for this generation only; the base file is never modified."
    )

    @model_validator(mode="after")
    def _normalize_lead_ids(self):
        """Fold legacy `lead_id` into `lead_ids`, strip blanks, and de-duplicate
        while preserving the operator's display order."""
        ids: list[str] = []
        for raw in [*(self.lead_ids or []), self.lead_id]:
            token = str(raw).strip() if raw is not None else ""
            if token and token not in ids:
                ids.append(token)
        self.lead_ids = ids
        self.lead_id = ids[0] if ids else None
        return self


class MarketingContractGenerateRequest(
    ContractTermsOptionsMixin, CreativeTermsMixin, NovationTermsMixin, SubjectToTermsMixin
):
    """Body for POST /api/marketing/entries/{id}/documents/generate.

    Shared deal economics apply to every item in the batch (the deal mode is a
    property of the offer, not the listing); each item is one contract with its
    own covered listings and combined asking price.
    """

    items: list[MarketingContractItem] = Field(
        ..., min_length=1, description="One entry per contract to render."
    )

    @model_validator(mode="after")
    def _no_listing_in_two_contracts(self):
        """A listing can only be on one contract: duplicate coverage would
        produce two current documents for the same property and advance the
        same lead twice on send."""
        seen: set[str] = set()
        for item in self.items:
            for lead_id in item.lead_ids:
                if lead_id in seen:
                    raise ValueError("Each listing can appear in only one contract.")
                seen.add(lead_id)
        return self


class MarketingContractOptionsResponse(BaseModel):
    """Contract-language modifiers persisted with a generated contract."""

    include_emd: bool = True
    buyer_pays_agent_fees: bool = True
    include_included_items: bool = True
    seller_belongings_days: Optional[int] = None


class MarketingEnvelopeSendRequest(BaseModel):
    """
    Body for POST /api/marketing/entries/{id}/documents/{documentId}/send-envelope.

    The envelope reuses the generated contract's price, deal terms and saved
    contract modifiers; the operator supplies only the seller identity (the
    marketing draft intentionally leaves the Seller line blank) and whether the
    listing agent must sign.
    """

    seller_name: str = Field(..., min_length=1, max_length=200)
    seller_email: str = Field(..., min_length=3, max_length=320)
    require_agent_signature: bool = False

    @field_validator("seller_name", "seller_email", mode="before")
    @classmethod
    def _strip_required(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value


class MarketingEnvelopeSendResponse(BaseModel):
    status: str
    entry_id: str
    marketing_document_id: str
    document_id: str
    mock: bool = False
    contract_type: Optional[str] = None


class MarketingEntryDocumentResponse(BaseModel):
    """One generated/attached contract PDF on a marketing entry."""

    id: str
    entry_id: str
    lead_id: Optional[str] = None
    lead_ids: list[str] = Field(
        default_factory=list,
        description="Every listing covered by this contract, in display order.",
    )
    property_addresses: list[str] = Field(
        default_factory=list,
        description="Addresses covered by this contract; more than one means a joint purchase.",
    )
    contract_key: str
    lead_address: Optional[str] = None
    version: int
    is_current: bool
    filename: str
    title: Optional[str] = None
    source: str
    created_by: Optional[str] = None
    created_at: str
    updated_at: str
    contract_options: MarketingContractOptionsResponse = Field(
        default_factory=MarketingContractOptionsResponse,
        description="Contract-language modifiers used to render this version.",
    )
    purchase_price: Optional[float] = Field(
        None,
        description="Contract asking price in dollars; None on legacy rows.",
    )

    @field_validator("is_current", mode="before")
    @classmethod
    def _coerce_current(cls, value: Any) -> bool:
        """DB stores INTEGER 0/1; expose a real bool on the wire."""
        return bool(value)


class MarketingEntryDocumentListResponse(BaseModel):
    items: list[MarketingEntryDocumentResponse]
    total: int
