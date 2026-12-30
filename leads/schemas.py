"""
backend/leads/schemas.py

Pydantic V2 models for leads endpoints.
Handles dollar float to cent integer conversion per SYSTEM_DESIGN.md Section 2.7.

Updated for Off-Market & Campaign List architecture:
- source_url and listed_price are now Optional (nullable)
- New fields: owner_name, owner_phone, lead_source, agent_id, list_id
- Prospect stage added to kanban stages
"""

from __future__ import annotations

from typing import Optional, Any, Literal
from pydantic import BaseModel, Field, field_validator, model_validator
import json

from facebook_leads.ad_creatives import resolve_ad_creative
from core.money import cents_to_dollars, dollars_to_cents
from leads.constants import BOARD_KANBAN_STAGES, VALID_KANBAN_STAGES
from leads.importer import adapt_csv_rows
from markets.geography import normalize_market_selections
from markets.schemas import MarketSelection

# Re-exported from leads/constants.py (the canonical vocabulary) so existing
# importers of `leads.schemas.VALID_KANBAN_STAGES` keep working. See that
# module for the stage history and the DB-CHECK parity contract.


# Columns the list view may sort on. Whitelisted so the ORDER BY can never be
# built from unsanitized client input.
SORTABLE_LEAD_COLUMNS = {
    "address": "leads.address",
    "listed_price": "leads.listed_price",
    "lead_source": "leads.lead_source",
    "kanban_stage": "leads.kanban_stage",
    "created_at": "leads.created_at",
}


class WebhookIngestRequest(BaseModel):
    """
    Request model for POST /api/webhook/ingest.

    Per SYSTEM_DESIGN.md Section 3.2:
    - source_url: optional (nullable for Off-Market leads)
    - address: required
    - listed_price: optional (nullable for Off-Market leads with no list price)
    - Optional fields: beds, baths, sqft, year_built, dom, price_cuts, raw_description
    - New optional fields: owner_name, owner_phone, lead_source, agent_id
    """
    source_url: Optional[str] = Field(None, description="Source URL of the listing (nullable for Off-Market)")
    address: str = Field(..., min_length=1, description="Property address")
    listed_price: Optional[float] = Field(None, gt=0, description="Listed price in dollars (converted to cents)")
    beds: Optional[int] = Field(None, ge=0, description="Number of bedrooms")
    baths: Optional[float] = Field(None, ge=0, description="Number of bathrooms")
    sqft: Optional[int] = Field(None, ge=0, description="Square footage")
    year_built: Optional[int] = Field(None, ge=0, description="Year built")
    dom: Optional[int] = Field(None, ge=0, description="Days on market")
    price_cuts: Optional[list[float]] = Field(None, description="Array of price cut amounts in dollars")
    raw_description: Optional[str] = Field(None, description="Raw listing description")
    owner_name: Optional[str] = Field(None, description="Seller/owner name for Off-Market leads")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone for Off-Market leads")
    lead_source: Optional[str] = Field(None, description="Lead origin channel (Zillow, Realtor.com, Homes.com, Trulia, etc.)")
    source: Optional[str] = Field(None, max_length=50, description="Scraper platform/source (Zillow, Realtor.com, Homes.com, Trulia)")
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    agent_name: Optional[str] = Field(None, description="Full name of the listing agent from bookmarklet")
    agent_email: Optional[str] = Field(None, description="Email of the listing agent from bookmarklet")
    agent_phone: Optional[str] = Field(None, description="Direct phone of the listing agent from bookmarklet")
    agent_broker_phone: Optional[str] = Field(None, description="Broker/office phone when the source only exposes the office line")
    agent_broker: Optional[str] = Field(None, max_length=200, description="Listing brokerage/office name")
    agent_license: Optional[str] = Field(None, max_length=50, description="Agent real-estate license number when exposed")
    kanban_stage: Optional[str] = Field(None, description="Kanban stage override; if 'Agent Listing' the lead enters that stage, otherwise defaults to 'Ingested'")

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert dollar float to cents integer for storage."""
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return dollars_to_cents(v)
        return v


class WebhookIngestResponse(BaseModel):
    """Response model for POST /api/webhook/ingest."""

    lead_id: str
    lead_created: bool = False
    agent_id: Optional[str] = None
    agent_created: bool = False
    agent_restored: bool = False
    agent_name: Optional[str] = None
    phone_filled: bool = False
    phone_type: Optional[str] = None
    email_filled: bool = False


class DirectoryAgentItem(BaseModel):
    """One agent card scraped from a Homes.com directory page."""

    name: str = Field(..., min_length=1, max_length=200, description="Agent display name")
    phone: Optional[str] = Field(None, max_length=50, description="Dialable phone from the directory card")
    phone_secondary: Optional[str] = Field(None, max_length=50, description="Optional second phone")
    email: Optional[str] = Field(None, max_length=254, description="Agent email when the directory/profile exposes it")
    brokerage: Optional[str] = Field(None, max_length=250, description="Brokerage/office name")
    license: Optional[str] = Field(None, max_length=60, description="License number when exposed")
    profile_url: Optional[str] = Field(None, max_length=1000, description="Agent profile URL used for idempotency")

    @field_validator("name", "phone", "phone_secondary", "email", "brokerage", "license", "profile_url", mode="before")
    @classmethod
    def strip_directory_text(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip() or None


class DirectoryAgentsIngestRequest(BaseModel):
    """Batch payload for POST /api/webhook/ingest/directory-agents."""

    source: str = Field("Homes.com", min_length=1, max_length=50)
    source_url: str = Field(..., min_length=1, max_length=1000, description="Directory page URL")
    market_city: str = Field(..., min_length=1, max_length=120)
    market_state: str = Field(..., min_length=2, max_length=2)
    agents: list[DirectoryAgentItem] = Field(..., min_length=1, max_length=100)


class DirectoryAgentResult(BaseModel):
    name: str
    status: Literal["created", "existing", "skipped"]
    agent_id: Optional[str] = None
    reason: Optional[str] = None


class DirectoryAgentsIngestResponse(BaseModel):
    list_id: Optional[str] = None
    list_name: str
    created: int
    existing: int
    skipped: int
    results: list[DirectoryAgentResult]


class LeadSignupRequest(BaseModel):
    """
    Public seller payload from the main-website cash-offer form.

    This is the second half of the two-step Meta ad funnel: the Instant Form
    (housing special ad category) cannot ask for a street address, so it
    captures name + phone and drops the seller onto the website, which collects
    the property address here. `POST /api/leads/signup` matches this submission
    back onto the existing lead by phone and fills the missing property fields.

    Validation mirrors the buyer/agent signup forms: text trimmed, email
    lowercased for case-insensitive handling. Email stays optional so a form
    that omits it can never cost us the property address.
    """

    full_name: str = Field(..., min_length=1, max_length=200, description="Seller full name")
    phone: str = Field(..., min_length=7, max_length=30, description="Seller phone number")
    email: Optional[str] = Field(None, max_length=254, description="Seller email address")
    address: str = Field(..., min_length=1, max_length=500, description="Property address")
    notes: Optional[str] = Field(
        None, max_length=4000, description="Free-form message from the seller"
    )

    @field_validator("full_name", "phone", "address", mode="before")
    @classmethod
    def strip_text(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip()

    @field_validator("email", mode="before")
    @classmethod
    def normalize_email(cls, v: Optional[str]) -> Optional[str]:
        """Lowercase emails so dedup is case-insensitive; blank collapses to None."""
        if v is None:
            return None
        return str(v).strip().lower() or None


class LeadSignupResponse(BaseModel):
    """
    Response for POST /api/leads/signup.

    `matched` is True when the submission merged onto an existing lead (the
    expected two-step Meta funnel), False when a brand-new inbound lead was
    created (a seller who came straight to the website, or a submission that
    arrived before the Meta webhook finished processing).
    """

    lead_id: str
    matched: bool = Field(..., description="True when merged onto an existing lead; False when created")
    address: str
    kanban_stage: str


class LeadResponse(BaseModel):
    """
    Response model for a single lead.

    Per SYSTEM_DESIGN.md Section 2.7:
    - All API input/output JSON uses dollar floats
    - Database stores cent integers
    - Pydantic validators handle the bidirectional conversion
    """
    id: str
    source_url: Optional[str] = None
    address: str
    listed_price: Optional[float] = None  # dollars (converted from cents for output)
    arv_override: Optional[float] = None  # dollars
    owner_name: Optional[str] = None
    owner_phone: Optional[str] = None
    owner_email: Optional[str] = None
    potential_contacts: Optional[str] = None  # JSON array of {name, phones[]}
    lead_source: Optional[str] = None
    agent_id: Optional[str] = None
    list_id: Optional[str] = None
    # Durable buyer-source intent set at import/sourcing time. Unlike the
    # list-level is_buyer_list flag, it survives No Answer/Nurture/Call Again
    # moves, so the dialer and analytics keep treating the contact as a buyer.
    buyer_intent: bool = False
    # ── Meta/Facebook ad attribution (Ad Creative feature) ──────────────────
    # Raw provenance captured at leadgen ingest (migration 035).
    facebook_ad_id: Optional[str] = None
    facebook_adset_id: Optional[str] = None
    facebook_adset_name: Optional[str] = None
    facebook_ad_name: Optional[str] = None
    # Server-resolved ad creative: the media type drives which element the
    # Lead Detail page renders and the label names the copy that was clicked.
    # Both are None for organic / non-Facebook / unattributed leads, which is
    # what keeps the Ad card hidden.
    ad_creative_media_type: Optional[str] = None  # "image" | "video"
    ad_creative_label: Optional[str] = None
    beds: Optional[int] = None
    baths: Optional[float] = None
    sqft: Optional[int] = None
    year_built: Optional[int] = None
    dom: Optional[int] = None
    price_cuts: Optional[list[float]] = None  # dollars
    raw_description: Optional[str] = None
    notes: Optional[str] = None  # free-form operator notes (append-only by convention)
    # Notes attribution (migration 089): stable operator id + hydrated name.
    notes_updated_by_operator_id: Optional[str] = None
    notes_updated_by_name: Optional[str] = None
    # Seller-prospect assignment (Phase 1) — distinct from property owner info.
    assigned_representative_id: Optional[str] = None
    assigned_representative_name: Optional[str] = None
    # Phase 5C: authoritative responsible acquisitions representative for the
    # property opportunity. Logically distinct from relationship ownership.
    opportunity_owner_operator_id: Optional[str] = None
    opportunity_owner_name: Optional[str] = None
    # Durable original acquisition attribution (Phase 1)
    acquisition_method: Optional[str] = None
    acquisition_source: Optional[str] = None
    acquired_by_operator_id: Optional[str] = None
    acquired_by_name: Optional[str] = None
    acquired_at: Optional[str] = None
    acquisition_metadata: Optional[str] = None
    referring_operator_id: Optional[str] = None
    referring_external: Optional[str] = None
    campaign_memberships: list[dict] = Field(default_factory=list)
    # Related agent relationship owner (display convenience; populated when
    # available from the linked agent — never mutates lead attribution).
    agent_owner_operator_id: Optional[str] = None
    agent_owner_name: Optional[str] = None
    kanban_stage: str
    estimated_repairs: Optional[float] = None  # dollars
    hvac_condition: Optional[str] = None
    roof_condition: Optional[str] = None
    motivation_level: Optional[str] = None
    offer_type: Optional[str] = None
    loi_pdf_path: Optional[str] = None
    offer_submitted_at: Optional[str] = None
    contract_signed_at: Optional[str] = None
    verbal_offer_given_at: Optional[str] = None  # ISO 8601 UTC; NULL = no verbal offer yet
    verbal_offer_given_by: Optional[str] = None  # operator username (JWT sub)
    next_follow_up_at: Optional[str] = None  # ISO 8601 UTC
    # Timestamp of the lead's most recent inbound call (derived from
    # call_logs via a LATERAL join in LeadService.get_leads). Powers the
    # "Last Callback" column on the Callbacks list.
    last_inbound_call_at: Optional[str] = None  # ISO 8601 UTC
    # Per-lead dial counters (derived from call_logs in LeadService). They
    # power the dialer's follow-up/touch counter: call_count is the total
    # number of outbound attempts (repeat dials included), answered_count is
    # how many of those the contact answered (disposition 'Answered').
    call_count: int = 0
    answered_count: int = 0
    created_at: str
    updated_at: str

    @model_validator(mode='after')
    def resolve_ad_creative_fields(self):
        """
        Map Meta ad attribution onto a displayable ad-creative asset.

        The mapping lives in facebook_leads.ad_creatives (product-owned) so the
        frontend never re-implements it. A lead with no attribution — organic
        Facebook traffic, non-Facebook sources, or a pre-migration row —
        resolves to None and the Ad card stays hidden.
        """
        creative = resolve_ad_creative(
            adset_id=self.facebook_adset_id,
            adset_name=self.facebook_adset_name,
            ad_name=self.facebook_ad_name,
        )
        if creative is not None:
            self.ad_creative_media_type = creative.media_type
            self.ad_creative_label = creative.label
        return self

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return cents_to_dollars(v)

    @field_validator('arv_override', mode='before')
    @classmethod
    def convert_arv_override_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return cents_to_dollars(v)

    @field_validator('estimated_repairs', mode='before')
    @classmethod
    def convert_estimated_repairs_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return cents_to_dollars(v)

    @field_validator('price_cuts', mode='before')
    @classmethod
    def parse_price_cuts_from_json_and_convert(cls, v):
        """
        Parse price_cuts JSON string to list and convert cents to dollars.

        Per SYSTEM_DESIGN.md Section 2.7:
        - Database stores: JSON array of INTEGER cents
        - API outputs: list of dollar floats
        """
        if v is None:
            return None
        if isinstance(v, str):
            cents_list = json.loads(v)
            return [cents_to_dollars(c) for c in cents_list]
        if isinstance(v, list):
            return [cents_to_dollars(c) for c in v]
        return v


class LeadListResponse(BaseModel):
    """Paginated response for leads list."""
    items: list[LeadResponse]
    total: int
    page: int
    per_page: int
    pages: int


class BoardLeadCard(BaseModel):
    """
    Slim lead projection for the kanban board (GET /api/leads/board).

    The board renders every active-pipeline card at once, so the payload is
    deliberately narrowed to the fields a card paints (title, price, source,
    stage, created date). Heavy columns (raw_description, notes,
    potential_contacts, Meta ad attribution) and the per-row call_logs LATERAL
    join are omitted — that is what keeps the board response small and fast.
    """
    id: str
    address: str
    owner_name: Optional[str] = None
    listed_price: Optional[float] = None  # dollars (converted from cents)
    lead_source: Optional[str] = None
    kanban_stage: str
    created_at: str
    # Agent attribution drives the board's per-stage agent grouping (one card
    # per agent, expandable to its properties). Null for off-market leads with
    # no referring agent, which stay individual cards.
    agent_id: Optional[str] = None
    agent_name: Optional[str] = None
    # Verbal-offer marker (migration 054 retired its stage): rendered as a badge
    # so the info survives without a dedicated column.
    verbal_offer_given_at: Optional[str] = None

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return cents_to_dollars(v)


class LeadBoardResponse(BaseModel):
    """
    Response for the kanban board: every lead in the active pipeline stages
    (BOARD_KANBAN_STAGES), already grouped-ready for the client. `total` is the
    number of board cards returned so the client can render column counts.
    """
    items: list[BoardLeadCard]
    total: int


class LeadStageUpdateRequest(BaseModel):
    """Request model for PATCH /api/leads/{id}/stage."""
    kanban_stage: str = Field(..., description="New kanban stage")


class LeadUpdateRequest(BaseModel):
    """
    Request model for PATCH /api/leads/{id}.

    Per SYSTEM_DESIGN.md Section 3.4 (updated):
    - arv_override: nullable dollar float
    - owner_name, owner_phone, lead_source: nullable string
    - agent_id: nullable string (UUID)
    - list_id: nullable string (UUID of campaign list for reassignment)
    - next_follow_up_at: nullable ISO 8601 UTC string
    - address, listed_price, beds, baths, sqft: property details editable
      from the lead detail page
    - notes: free-form operator notes (max 4000 chars)
    """
    arv_override: Optional[float] = Field(None, description="ARV override in dollars")
    owner_name: Optional[str] = Field(None, description="Seller/owner name")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone")
    lead_source: Optional[str] = Field(None, description="Lead origin channel")
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    list_id: Optional[str] = Field(None, description="UUID of campaign list for reassignment")
    next_follow_up_at: Optional[str] = Field(None, description="ISO 8601 UTC follow-up timestamp")
    address: Optional[str] = Field(None, min_length=1, description="Property address")
    listed_price: Optional[float] = Field(None, gt=0, description="Listed price in dollars")
    beds: Optional[int] = Field(None, ge=0, description="Number of bedrooms")
    baths: Optional[float] = Field(None, ge=0, description="Number of bathrooms")
    sqft: Optional[int] = Field(None, ge=0, description="Square footage")
    notes: Optional[str] = Field(None, max_length=4000, description="Free-form operator notes (append-only by convention)")

    @field_validator('arv_override', mode='before')
    @classmethod
    def convert_arv_override_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert ARV dollar float to cents integer for storage."""
        if v is None:
            return None
        return dollars_to_cents(v)

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert listed-price dollar float to cents integer for storage."""
        if v is None:
            return None
        return dollars_to_cents(v)


class LeadSubmitResponse(BaseModel):
    """
    Response model for PATCH /api/leads/{id}/submit.

    Per SYSTEM_DESIGN.md Section 3.3:
    - id: lead ID
    - kanban_stage: "Offer Submitted"
    - offer_submitted_at: ISO 8601 UTC timestamp
    """
    id: str
    kanban_stage: str
    offer_submitted_at: str


# ==============================================================================
# BULK IMPORT MODELS
# ==============================================================================

class LeadCreateRequest(BaseModel):
    """
    Request model for POST /api/leads (manual lead creation).
    """
    address: str = Field(..., min_length=1, description="Property address")
    listed_price: Optional[float] = Field(None, gt=0, description="Listed price in dollars")
    owner_name: Optional[str] = Field(None, description="Seller/owner name")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone")
    lead_source: str = Field(
        ...,
        min_length=1,
        description=(
            "Lead origin channel (required). Manual adds must attribute the "
            "lead so Source ROI never has to fall back to an 'Unknown' bucket; "
            "pocket listings send 'Agent Listing' or the listing portal."
        ),
    )
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    beds: Optional[int] = Field(None, ge=0, description="Number of bedrooms")
    baths: Optional[float] = Field(None, ge=0, description="Number of bathrooms")
    sqft: Optional[int] = Field(None, ge=0, description="Square footage")
    year_built: Optional[int] = Field(None, ge=0, description="Year built")
    dom: Optional[int] = Field(None, ge=0, description="Days on market")
    raw_description: Optional[str] = Field(None, description="Raw listing description")
    kanban_stage: Optional[str] = Field(
        None,
        description=(
            "Kanban stage override; only 'Agent Listing' is honored (pocket "
            "listings created from the dialer/agent modal), otherwise the lead "
            "enters 'Ingested'"
        ),
    )

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return dollars_to_cents(v)
        return v

    def to_lead_data(self) -> dict:
        """
        Assemble the create payload for LeadService (audit PR 4 §7).

        Only the 'Agent Listing' kanban override is honored (the "+ Add Pocket
        Listing" button in the power dialer and agent modal); every other value
        — and omission — lands the lead in 'Ingested', mirroring the
        webhook-ingest contract. Previously this assembly lived in the router.
        """
        return {
            "address": self.address,
            "listed_price": self.listed_price,
            "owner_name": self.owner_name,
            "owner_phone": self.owner_phone,
            "lead_source": self.lead_source,
            "agent_id": self.agent_id,
            "beds": self.beds,
            "baths": self.baths,
            "sqft": self.sqft,
            "year_built": self.year_built,
            "dom": self.dom,
            "raw_description": self.raw_description,
            "kanban_stage": (
                self.kanban_stage if self.kanban_stage == "Agent Listing" else "Ingested"
            ),
        }


class BuyerIntelligenceInput(BaseModel):
    """
    Structured vendor observation carried through a buyer CSV import.

    Vendor-provided attributes are intentionally separate from the manually
    verified buyer fields (buyer_type, contact details, notes): a vendor
    classification such as "Flipper" never sets buyer_type or marks the buyer
    as verified. Numeric counts are nullable integers and avg_sale_price is a
    nullable dollar amount converted to integer cents for storage, so missing
    vendor data stays unknown instead of becoming zero.
    """

    provider: str = Field(
        "propwire", min_length=1, max_length=64,
        description="Original data provider key (e.g. 'propwire')",
    )
    source_buyer_type: Optional[str] = Field(
        None, max_length=120,
        description="Vendor's original buyer classification (unverified)",
    )
    total_transactions: Optional[int] = Field(
        None, ge=0, description="Vendor-reported total transactions",
    )
    avg_sale_price: Optional[float] = Field(
        None, ge=0, description="Vendor-reported average sale price in dollars (converted to cents)",
    )
    properties_owned: Optional[int] = Field(
        None, ge=0, description="Vendor-reported properties owned",
    )
    county: Optional[str] = Field(None, max_length=120, description="Property county")
    last_transaction_date: Optional[str] = Field(
        None, max_length=40, description="Vendor-reported last transaction date",
    )
    contact_name: Optional[str] = Field(
        None, max_length=200, description="Vendor contact/principal name (PropWire Name 1)",
    )
    source_profile_url: Optional[str] = Field(
        None, max_length=1000, description="Source profile URL for this observation",
    )
    source_metadata: Optional[dict[str, Any]] = Field(
        None, description="Recognized raw vendor context (phone slots, DNC flags, litigator)",
    )

    @field_validator(
        "source_buyer_type", "county", "last_transaction_date",
        "contact_name", "source_profile_url", mode="before",
    )
    @classmethod
    def blank_text_to_none(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("provider", mode="before")
    @classmethod
    def normalize_provider(cls, v: Optional[str]) -> str:
        cleaned = str(v or "").strip().lower()
        return cleaned or "propwire"

    @field_validator("avg_sale_price", mode="before")
    @classmethod
    def convert_avg_sale_to_cents(cls, v: Any) -> Any:
        """Dollar input -> integer cents (nullable), shared core helper."""
        if v is None or v == "":
            return None
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return dollars_to_cents(v)
        return v


class BulkLeadItem(BaseModel):
    """
    A single lead record within a bulk import request.

    Per SYSTEM_DESIGN.md Section 3.3:
    - address is required; all other fields are optional
    """
    address: str = Field("", description="Property address (optional for buyer-list rows)")
    owner_name: Optional[str] = Field(None, description="Seller/owner name")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone")
    owner_email: Optional[str] = Field(None, description="Seller/owner email (Propwire buyer Email column)")
    # Task 0.4: mailing location is stored on the buyer only and never
    # inferred as an investment market.
    mailing_address: Optional[str] = Field(None, description="Buyer mailing street/full address")
    mailing_city: Optional[str] = Field(None, description="Buyer mailing city")
    mailing_state: Optional[str] = Field(None, description="Buyer mailing 2-letter state")
    mailing_zip: Optional[str] = Field(None, description="Buyer mailing ZIP/postal code")
    # Confirmed transaction/property location from the CSV -> observed activity.
    property_address: Optional[str] = Field(None, description="Confirmed property/transaction address")
    property_city: Optional[str] = Field(None, description="Confirmed property/transaction city")
    property_state: Optional[str] = Field(None, description="Confirmed property/transaction state")
    property_zip: Optional[str] = Field(None, description="Confirmed property/transaction ZIP")
    source_url: Optional[str] = Field(None, description="Source URL")
    listed_price: Optional[float] = Field(None, gt=0, description="Listed price in dollars")
    beds: Optional[int] = Field(None, ge=0, description="Number of bedrooms")
    baths: Optional[float] = Field(None, ge=0, description="Number of bathrooms")
    sqft: Optional[int] = Field(None, ge=0, description="Square footage")
    year_built: Optional[int] = Field(None, ge=0, description="Year built")
    dom: Optional[int] = Field(None, ge=0, description="Days on market")
    lead_source: Optional[str] = Field(None, description="Lead origin channel")
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    raw_description: Optional[str] = Field(None, description="Raw listing description")
    intelligence: Optional[BuyerIntelligenceInput] = Field(
        None,
        description="Structured vendor buyer intelligence observation (PropWire cash-buyer imports)",
    )

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert dollar float to cents integer for storage."""
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return dollars_to_cents(v)
        return v


class BulkImportRequest(BaseModel):
    """
    Request model for POST /api/leads/import.

    `is_buyer_list` flags the created campaign list as a buyer list
    (migration 037): its members are prospective buyers, so the power dialer
    offers "Qualify to Buyer" instead of "Qualify to Lead".

    Raw CSV rows are normalized onto BulkLeadItem fields by leads/importer.py
    (header-alias registry, Propwire/DealMachine/generic format detection,
    owner x phone expansion, per-row sanitization).

    `request_id` is an optional client-generated idempotency key (migration
    075). A retried request or status reconciliation after a gateway timeout
    reuses the already-created list instead of duplicating it.
    """
    list_name: str = Field(..., min_length=1, description="Name for the campaign list")
    campaign_list_id: Optional[str] = Field(
        None,
        description="Optional existing campaign to append to instead of creating a new campaign",
    )
    is_buyer_list: bool = Field(
        False,
        description="Flag the created list as a buyer list (dialer offers Qualify to Buyer)",
    )
    leads: list[BulkLeadItem] = Field(..., min_length=1, description="Array of lead records to import")
    request_id: Optional[str] = Field(
        None,
        max_length=64,
        description="Optional client-generated idempotency key for retry/reconciliation",
    )
    investment_markets: list[MarketSelection] = Field(
        default_factory=list,
        description=(
            "Optional explicit investment markets for a buyer CSV import "
            "(one or more city/state or whole-state selections). These are "
            "attributed as campaign_import; mailing addresses are never used."
        ),
    )
    market_city: Optional[str] = Field(
        None, description="Legacy explicit single campaign market city (optional)"
    )
    market_state: Optional[str] = Field(
        None, description="Legacy explicit single campaign market state (optional)"
    )
    market: Optional[str] = Field(
        None,
        description="Optional single explicit market string ('City, ST' or 'ST')",
    )

    @field_validator("investment_markets", mode="before")
    @classmethod
    def normalize_investment_markets(cls, v: Any) -> list[dict]:
        pairs = normalize_market_selections(v if isinstance(v, (list, tuple)) else [v] if v else [])
        return [{"city": city, "state": state} for city, state in pairs]

    @model_validator(mode='before')
    @classmethod
    def adapter_csv_expansion(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        if not data.get('investment_markets') and data.get('markets'):
            data['investment_markets'] = data.get('markets')
        if not data.get('investment_markets') and data.get('market'):
            data['investment_markets'] = [data.get('market')]
        raw_leads = data.get('leads', [])
        data['leads'] = adapt_csv_rows(
            list(raw_leads) if raw_leads else [],
            allow_missing_address=bool(data.get('is_buyer_list')),
            include_dnc_phones=bool(data.get('is_buyer_list')),
        )
        if isinstance(data.get('request_id'), str):
            cleaned = data['request_id'].strip()
            data['request_id'] = cleaned or None
        return data

    @model_validator(mode='after')
    def require_non_buyer_addresses(self):
        if not self.is_buyer_list:
            for item in self.leads:
                if not (item.address or "").strip():
                    raise ValueError("address is required for lead imports")
        return self


class BulkImportResponse(BaseModel):
    """
    Response model for POST /api/leads/import.

    Per SYSTEM_DESIGN.md Section 3.3:
    - list_id: ID of the created campaign list
    - list_name: name of the campaign list
    - imported_count: number of leads/buyers imported
    - lead_ids: array of created lead UUIDs (empty for buyer imports)
    - request_id: echoed idempotency key when the client supplied one
    - skipped_count: rows skipped (invalid / duplicate / DNC) — reporting only
    """
    list_id: str
    list_name: str
    imported_count: int
    lead_ids: list[str]
    request_id: Optional[str] = None
    skipped_count: int = 0
    created_count: int = 0
    enriched_count: int = 0
    duplicate_count: int = 0
    invalid_count: int = 0


class ImportStatusResponse(BaseModel):
    """
    Response model for GET /api/leads/import/status?request_id=...

    Lets the frontend reconcile an ambiguous failure (gateway timeout / network
    abort) against the server: `completed` means the transaction committed and
    carries the same shape as a successful import; `pending` means no list with
    that request_id exists yet (the request never started or is still running).
    """
    status: Literal["completed", "pending"]
    request_id: str
    list_id: Optional[str] = None
    list_name: Optional[str] = None
    imported_count: int = 0
    is_buyer_list: bool = False
