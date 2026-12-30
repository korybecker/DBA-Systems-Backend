"""
backend/buyers/schemas.py

Pydantic v2 models for the buyer-blaster module.

Covers:
- Public self-signup (main website form) and admin CRUD payloads
- Market entries (city NULL = entire state)
- Blast trigger / status responses (202-accepted task-queue contract)
- Buyer-facing distributions (migration 076): separate, explicitly approved
  asking price / property terms / disclosures that drive buyer blasts instead
  of the acquisition offer price and signed contract PDF
- Structured investment buy boxes (migration 085, Task 1.2): multi-box request
  and response models, vocabulary constants mirrored by DB CHECKs + frontend,
  audit history entries and manual-buy-box market attribution responses
"""

from __future__ import annotations

import json
import math
import re
from datetime import date as date_type
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

from core.money import cents_to_dollars, dollars_to_cents
from markets.geography import (
    MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
    MARKET_PROVENANCE_LEGACY_INFERENCE,
    VALID_MARKET_PROVENANCES,
    normalize_city,
    normalize_market_selections,
    normalize_state,
)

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

# Sources that represent an explicit buyer qualification at creation time.
# CSV imports ('import') are contacts only until an operator explicitly moves
# them into the Active Deals qualified pool (qualification_source
# 'active_deals_move'). Mirrors migration 084's widened
# buyers_qualification_source_check.
BUYER_QUALIFYING_SOURCES = ("manual", "public_form", "dialer", "facebook")
BUYER_QUALIFICATION_ACTIVE_DEALS = "active_deals_move"
BUYER_QUALIFICATION_UPDATE = "qualification_update"
BUYER_QUALIFICATION_VERIFICATION = "verification"
VALID_QUALIFICATION_SOURCES = BUYER_QUALIFYING_SOURCES + (
    BUYER_QUALIFICATION_ACTIVE_DEALS,
    BUYER_QUALIFICATION_UPDATE,
    BUYER_QUALIFICATION_VERIFICATION,
)

# ── Structured investor profile vocabulary (migration 084, Task 1.1) ─────────
# Every tuple mirrors a DB CHECK constraint added by migration 084 and the
# frontend constants in hooks/useBuyers.ts — change all copies together.
BUYER_QUALIFICATION_UNQUALIFIED = "unqualified"
BUYER_QUALIFICATION_CONTACTED = "contacted"
BUYER_QUALIFICATION_QUALIFIED = "qualified"
BUYER_QUALIFICATION_VERIFIED = "verified"
BUYER_QUALIFICATION_DISQUALIFIED = "disqualified"
VALID_QUALIFICATION_STATUSES = (
    BUYER_QUALIFICATION_UNQUALIFIED,
    BUYER_QUALIFICATION_CONTACTED,
    BUYER_QUALIFICATION_QUALIFIED,
    BUYER_QUALIFICATION_VERIFIED,
    BUYER_QUALIFICATION_DISQUALIFIED,
)
QUALIFICATION_STATUSES_QUALIFYING = (
    BUYER_QUALIFICATION_QUALIFIED,
    BUYER_QUALIFICATION_VERIFIED,
)

BUYER_AVAILABILITY_UNKNOWN = "unknown"
VALID_PURCHASING_AVAILABILITIES = (
    BUYER_AVAILABILITY_UNKNOWN,
    "actively_buying",
    "selectively_buying",
    "temporarily_paused",
    "no_longer_buying",
)

VALID_INVESTMENT_STRATEGIES = (
    "fix_and_flip",
    "buy_and_hold",
    "brrrr",
    "developer",
    "homebuilder",
    "institutional_investor",
    "wholesaler_intermediary",
    "other",
)

VALID_FUNDING_METHODS = (
    "cash",
    "hard_money",
    "private_money",
    "conventional_financing",
    "seller_financing",
    "private_equity",
    "syndication",
    "other",
)

VALID_COMMUNICATION_METHODS = ("phone", "sms", "email", "mail", "other")

VALID_CLOSING_TIMEFRAMES = (
    "within_7_days",
    "within_14_days",
    "within_30_days",
    "within_60_days",
    "over_60_days",
    "flexible",
)

VALID_PURCHASE_FREQUENCIES = (
    "first_purchase",
    "occasional",
    "one_to_two_per_year",
    "three_to_five_per_year",
    "six_to_ten_per_year",
    "more_than_ten_per_year",
)

BUYER_PROOF_OF_FUNDS_UNKNOWN = "unknown"
BUYER_PROOF_OF_FUNDS_VERIFIED = "verified"
VALID_PROOF_OF_FUNDS_STATUSES = (
    BUYER_PROOF_OF_FUNDS_UNKNOWN,
    "not_submitted",
    "pending",
    BUYER_PROOF_OF_FUNDS_VERIFIED,
    "rejected",
)

BUYER_HISTORY_PROFILE_UPDATED = "profile_updated"
BUYER_HISTORY_QUALIFICATION_UPDATED = "qualification_updated"
BUYER_HISTORY_VERIFICATION_RECORDED = "verification_recorded"
VALID_QUALIFICATION_HISTORY_ACTIONS = (
    BUYER_HISTORY_PROFILE_UPDATED,
    BUYER_HISTORY_QUALIFICATION_UPDATED,
    BUYER_HISTORY_VERIFICATION_RECORDED,
)

# Update fields that represent qualification/relationship state and therefore
# belong to the auditable qualification history. Changes to only other fields
# (contact info, notes) are logged as profile_updated.
QUALIFICATION_HISTORY_FIELDS: frozenset[str] = frozenset(
    {
        "qualification_status",
        "purchasing_availability",
        "investment_strategies",
        "funding_methods",
        "proof_of_funds_status",
        "status_reason",
        "last_qualification_date",
        "assigned_representative_id",
        "typical_closing_timeframe",
        "purchase_frequency",
        "last_confirmed_acquisition_date",
        "expected_capital_availability_date",
    }
)

# ── Structured investment buy boxes (migration 085, Task 1.2) ────────────────
# Every tuple mirrors a DB CHECK constraint added by migration 085 and the
# frontend constants in hooks/useBuyers.ts — change all copies together.
BUY_BOX_PROPERTY_TYPES = (
    "single_family",
    "duplex",
    "triplex",
    "fourplex",
    "multifamily",
    "townhouse",
    "condominium",
    "manufactured_home",
    "vacant_land",
    "other",
)

BUY_BOX_RENOVATION_SEVERITIES = (
    "turnkey",
    "cosmetic",
    "moderate",
    "heavy",
    "full_gut",
    "teardown",
)

BUY_BOX_COVERAGE_LOCAL = "local"
BUY_BOX_COVERAGE_STATEWIDE = "statewide"
BUY_BOX_COVERAGE_NATIONWIDE = "nationwide"
BUY_BOX_COVERAGE_SCOPES = (
    BUY_BOX_COVERAGE_LOCAL,
    BUY_BOX_COVERAGE_STATEWIDE,
    BUY_BOX_COVERAGE_NATIONWIDE,
)

BUY_BOX_OCCUPANCY_PREFERENCES = (
    "vacant",
    "occupied",
    "owner_occupied",
    "tenant_occupied",
)

# Canonical criterion keys used by `hard_requirements`. A criterion that is
# specified but not listed here is a lower-priority preference. Excluded ZIP
# codes are not in this list because they are always hard exclusions.
BUY_BOX_CRITERIA = (
    "geography",
    "investment_strategy",
    "acquisition_price",
    "arv",
    "property_types",
    "bedrooms",
    "bathrooms",
    "square_feet",
    "year_built",
    "lot_size",
    "renovation_budget",
    "renovation_severity",
    "occupancy",
    "funding",
    "max_percent_of_arv",
    "min_projected_profit",
)
DEFAULT_BUY_BOX_HARD_REQUIREMENTS = (
    "geography",
    "investment_strategy",
    "acquisition_price",
    "property_types",
)

BUY_BOX_HISTORY_CREATED = "created"
BUY_BOX_HISTORY_UPDATED = "updated"
BUY_BOX_HISTORY_DUPLICATED = "duplicated"
BUY_BOX_HISTORY_DEACTIVATED = "deactivated"
BUY_BOX_HISTORY_REACTIVATED = "reactivated"
BUY_BOX_HISTORY_ARCHIVED = "archived"
BUY_BOX_HISTORY_ACTIONS = (
    BUY_BOX_HISTORY_CREATED,
    BUY_BOX_HISTORY_UPDATED,
    BUY_BOX_HISTORY_DUPLICATED,
    BUY_BOX_HISTORY_DEACTIVATED,
    BUY_BOX_HISTORY_REACTIVATED,
    BUY_BOX_HISTORY_ARCHIVED,
)

# Request money fields stored as integer cents (dollars -> cents validator).
BUY_BOX_MONEY_FIELDS = (
    "min_acquisition_price",
    "max_acquisition_price",
    "min_arv",
    "max_arv",
    "max_renovation_budget",
    "min_projected_profit",
)

BUY_BOX_MIN_MAX_PAIRS = (
    ("min_acquisition_price", "max_acquisition_price", "acquisition price"),
    ("min_arv", "max_arv", "ARV"),
    ("min_bedrooms", "max_bedrooms", "bedrooms"),
    ("min_bathrooms", "max_bathrooms", "bathrooms"),
    ("min_square_feet", "max_square_feet", "square footage"),
    ("min_year_built", "max_year_built", "year built"),
    ("min_lot_size_sqft", "max_lot_size_sqft", "lot size"),
)

_ZIP_RE = re.compile(r"^(\d{5})(?:-\d{4})?$")
_MAX_MONEY_CENTS = 10**13  # $100B guard against overflow / nonsense input


def normalize_buy_box_zip(value: Any) -> str:
    """Normalize one US ZIP code to its 5-digit form; reject malformed input."""
    if value is None or isinstance(value, bool):
        raise ValueError("ZIP codes must be 5 digits")
    if isinstance(value, int):
        if value < 0 or value > 99999:
            raise ValueError("ZIP codes must be 5 digits")
        text = f"{value:05d}"
    else:
        text = str(value).strip()
    match = _ZIP_RE.match(text)
    if not match:
        raise ValueError("ZIP codes must be 5 digits")
    return match.group(1)


def normalize_buy_box_zip_list(value: Any, field_name: str = "zip codes") -> list[str]:
    """Normalize a ZIP list: 5-digit canonical, deduped, sorted; blank -> []."""
    if value is None:
        return []
    if isinstance(value, str):
        raw_items: list[Any] = [part for part in re.split(r"[,\s]+", value.strip()) if part]
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raise ValueError(f"{field_name} must be a list of ZIP codes")
    zips: set[str] = set()
    for raw in raw_items:
        if raw is None:
            continue
        if isinstance(raw, str) and not raw.strip():
            continue
        zips.add(normalize_buy_box_zip(raw))
    return sorted(zips)


def normalize_buy_box_county(value: Any) -> str:
    """Trim/collapse county name whitespace and title-case; blank is rejected."""
    text = " ".join(str(value or "").strip().split())
    if not text:
        raise ValueError("county is required")
    if len(text) > 120:
        raise ValueError("county must be 120 characters or fewer")
    return text.title()


# Fields a buyer-scoped (disposition) operator may edit without the admin role
# (Task 0.8 §6 "editing approved buyer relationship fields" + Task 1.1
# structured relationship/qualification fields). Market matching configuration
# (`markets`) stays administrator-only because it drives buyer blasts.
BUYER_RELATIONSHIP_FIELDS: frozenset[str] = frozenset(
    {
        "full_name",
        "phone",
        "email",
        "buyer_type",
        "is_nationwide",
        "facebook_url",
        "mailing_address",
        "mailing_city",
        "mailing_state",
        "mailing_zip",
        "notes",
        "company_name",
        "primary_decision_maker",
        "preferred_communication_method",
        "assigned_representative_id",
        "ownership_reason",
        "typical_closing_timeframe",
        "purchase_frequency",
        "last_confirmed_acquisition_date",
        "last_qualification_date",
        "expected_capital_availability_date",
        "proof_of_funds_status",
        "qualification_notes",
        "status_reason",
        "qualification_status",
        "purchasing_availability",
        "investment_strategies",
        "funding_methods",
    }
)


def _normalize_optional_enum(
    value: Optional[str], allowed: tuple[str, ...], field_name: str
) -> Optional[str]:
    """Trim + lowercase an optional enum string; blank collapses to None."""
    if value is None:
        return None
    cleaned = str(value).strip().lower()
    if not cleaned:
        return None
    if cleaned not in allowed:
        raise ValueError(f"{field_name} must be one of {', '.join(allowed)}")
    return cleaned


def _normalize_iso_date(value: Optional[str], field_name: str) -> Optional[str]:
    """Validate an optional YYYY-MM-DD date; blank collapses to None."""
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    try:
        parsed = date_type.fromisoformat(cleaned)
    except ValueError:
        raise ValueError(f"{field_name} must be an ISO date (YYYY-MM-DD)")
    return parsed.isoformat()


def _normalize_enum_list(
    value: Any, allowed: tuple[str, ...], field_name: str
) -> list[str]:
    """Normalize a multi-select enum list: trim, dedupe, validate, order."""
    if value is None:
        return []
    if isinstance(value, str):
        raw_items = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raise ValueError(f"{field_name} must be a list")
    cleaned: set[str] = set()
    for raw in raw_items:
        if raw is None:
            continue
        token = str(raw).strip().lower()
        if not token:
            continue
        if token not in allowed:
            raise ValueError(f"{field_name} contains unsupported value '{token}'")
        cleaned.add(token)
    return [item for item in allowed if item in cleaned]

# Buyer-facing sale basis (migration 076): marketing an assignable contractual
# interest (A-B assignment) vs. selling a property owned by the company. Drives
# the default disclosure; mirrors the buyer_distributions.sale_basis DB CHECK
# and the frontend BUYER_SALE_BASES constant — change all copies together.
SALE_BASIS_ASSIGNABLE_CONTRACT = "assignable_contract"
SALE_BASIS_OWNED_PROPERTY = "owned_property"
VALID_SALE_BASES = (SALE_BASIS_ASSIGNABLE_CONTRACT, SALE_BASIS_OWNED_PROPERTY)

# Stable missing-required-field keys exposed by the approval preview so the UI
# can map them to human labels without string-matching server prose.
MISSING_BUYER_ASKING_PRICE = "buyer_asking_price"
MISSING_RECIPIENTS = "recipients"

# Configurable disclosure defaults. A distribution may override via
# disclosure_text; when blank the basis-appropriate default is used.
DEFAULT_SALE_DISCLOSURES = {
    SALE_BASIS_ASSIGNABLE_CONTRACT: (
        "Driven By Assets is marketing an assignable contractual interest in "
        "the purchase agreement for this property, not selling property owned "
        "by Driven By Assets. The buyer will receive an assignment of the "
        "company's contractual interest and should independently verify all "
        "property information, condition, and terms."
    ),
    SALE_BASIS_OWNED_PROPERTY: (
        "Driven By Assets owns this property and is selling it directly. "
        "Buyer should independently verify all property information and "
        "condition."
    ),
}


def effective_sale_disclosure(sale_basis: Optional[str], disclosure_text: Optional[str]) -> str:
    """Resolve the disclosure shown in buyer emails/previews."""
    custom = (disclosure_text or "").strip()
    if custom:
        return custom
    basis = sale_basis if sale_basis in DEFAULT_SALE_DISCLOSURES else SALE_BASIS_ASSIGNABLE_CONTRACT
    return DEFAULT_SALE_DISCLOSURES[basis]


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
        normalized = normalize_state(v)
        if normalized is None:
            raise ValueError("state must be a 2-letter US abbreviation")
        return normalized

    @field_validator("city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        """Trim whitespace; blank strings collapse to None (entire state)."""
        return normalize_city(v)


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
    # Mailing location is stored for display/reference only — it is never
    # interpreted as the buyer's investment market (Task 0.4).
    mailing_address: Optional[str] = Field(
        None, max_length=500, description="Mailing street address"
    )
    mailing_city: Optional[str] = Field(None, max_length=120)
    mailing_state: Optional[str] = Field(None, max_length=32)
    mailing_zip: Optional[str] = Field(None, max_length=20)

    @field_validator("mailing_address", "mailing_zip", mode="before")
    @classmethod
    def blank_mailing_text_to_none(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("mailing_city", mode="before")
    @classmethod
    def normalize_mailing_city(cls, v: Optional[str]) -> Optional[str]:
        return normalize_city(v)

    @field_validator("mailing_state", mode="before")
    @classmethod
    def normalize_mailing_state(cls, v: Optional[str]) -> Optional[str]:
        # Malformed mailing states are preserved as unknown rather than
        # rejecting an entire buyer import/profile save.
        return normalize_state(v)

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
    """One market entry on the wire, including attribution provenance."""

    id: str
    city: Optional[str] = None
    state: str
    provenance: str = MARKET_PROVENANCE_LEGACY_INFERENCE
    campaign_list_id: Optional[str] = None
    created_at: Optional[str] = None

    @field_validator("provenance", mode="before")
    @classmethod
    def normalize_provenance(cls, v: Optional[str]) -> str:
        value = str(v or "").strip().lower()
        if value in VALID_MARKET_PROVENANCES:
            return value
        return MARKET_PROVENANCE_LEGACY_INFERENCE


class BuyerMarketObservationResponse(BaseModel):
    """Historically observed transaction location (evidence, not consent)."""

    id: str
    city: Optional[str] = None
    state: str
    postal_code: Optional[str] = None
    address: Optional[str] = None
    county: Optional[str] = None
    observed_at: Optional[str] = None
    source: str = "import"
    source_detail: Optional[str] = None
    provenance: str = MARKET_PROVENANCE_HISTORICAL_TRANSACTION


class BuyerIntelligenceResponse(BaseModel):
    """One vendor source observation attached to a buyer (migration 078).

    This is vendor-provided data, not manually verified buyer information:
    `source_buyer_type` is the vendor's original classification and never
    drives buyers.buyer_type. Missing vendor values stay None (unknown).
    """

    id: str
    provider: str
    source_buyer_type: Optional[str] = None
    total_transactions: Optional[int] = None
    avg_sale_price: Optional[float] = Field(
        None, description="Vendor average sale price in dollars (stored as cents)"
    )
    properties_owned: Optional[int] = None
    county: Optional[str] = None
    last_transaction_date: Optional[str] = None
    contact_name: Optional[str] = None
    source_profile_url: Optional[str] = None
    source_metadata: Optional[dict[str, Any]] = None
    first_imported_at: Optional[str] = None
    last_imported_at: Optional[str] = None
    import_count: int = 1

    @model_validator(mode="before")
    @classmethod
    def accept_cents_alias(cls, data: Any) -> Any:
        """Accept service-layer rows keyed avg_sale_price_cents."""
        if (
            isinstance(data, dict)
            and "avg_sale_price" not in data
            and "avg_sale_price_cents" in data
        ):
            data = dict(data)
            data["avg_sale_price"] = data.get("avg_sale_price_cents")
        return data

    @field_validator("avg_sale_price", mode="before")
    @classmethod
    def convert_avg_sale_to_dollars(cls, v: Any) -> Any:
        if v is None:
            return None
        return cents_to_dollars(v)

    @field_validator("source_metadata", mode="before")
    @classmethod
    def parse_source_metadata(cls, v: Any) -> Optional[dict[str, Any]]:
        if v is None:
            return None
        if isinstance(v, str):
            try:
                parsed = json.loads(v)
            except (TypeError, ValueError):
                return None
            return parsed if isinstance(parsed, dict) else None
        return v if isinstance(v, dict) else None


class BuyerMarketOption(BaseModel):
    """Distinct buyer market used by the filter picker / observed-market list."""

    city: Optional[str] = None
    state: str


class BuyerResponse(BaseModel):
    """Single buyer record with markets, vendor intelligence and dialer state."""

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
    mailing_address: Optional[str] = None
    mailing_city: Optional[str] = None
    mailing_state: Optional[str] = None
    mailing_zip: Optional[str] = None
    # Durable first-qualification event (migration 080). NULL means the buyer
    # is a contact record (e.g. a CSV import) that has not been qualified yet.
    qualified_at: Optional[str] = None
    qualification_source: Optional[str] = None
    # ── Structured investor profile (migration 084, Task 1.1) ──────────────
    qualification_status: str = BUYER_QUALIFICATION_UNQUALIFIED
    purchasing_availability: str = BUYER_AVAILABILITY_UNKNOWN
    investment_strategies: list[str] = Field(default_factory=list)
    funding_methods: list[str] = Field(default_factory=list)
    company_name: Optional[str] = None
    primary_decision_maker: Optional[str] = None
    preferred_communication_method: Optional[str] = None
    assigned_representative_id: Optional[str] = None
    assigned_representative_name: Optional[str] = None
    # Unified ownership aliases (relationship ownership for buyers is stored in
    # the existing assigned_representative_id column — no competing field).
    owner_operator_id: Optional[str] = None
    owner_name: Optional[str] = None
    notes_updated_by_operator_id: Optional[str] = None
    notes_updated_by_name: Optional[str] = None
    typical_closing_timeframe: Optional[str] = None
    purchase_frequency: Optional[str] = None
    last_confirmed_acquisition_date: Optional[str] = None
    last_qualification_date: Optional[str] = None
    expected_capital_availability_date: Optional[str] = None
    proof_of_funds_status: str = BUYER_PROOF_OF_FUNDS_UNKNOWN
    proof_of_funds_verified_at: Optional[str] = None
    qualification_notes: Optional[str] = None
    status_reason: Optional[str] = None
    # Phase 1 relationship lifecycle (independent of qualification/purchasing).
    relationship_status: str = "Cold"
    relationship_established_at: Optional[str] = None
    relationship_status_changed_at: Optional[str] = None
    relationship_status_reason: Optional[str] = None
    relationship_status_notes: Optional[str] = None
    last_meaningful_interaction_at: Optional[str] = None
    next_check_in_at: Optional[str] = None
    maintenance_interval_days: Optional[int] = None
    maintenance_due_at: Optional[str] = None
    maintenance_overdue: bool = False
    next_commitment_at: Optional[str] = None
    next_overdue_commitment_at: Optional[str] = None
    commitment_pending: bool = False
    commitment_overdue: bool = False
    upcoming_commitment_count: int = 0
    overdue_commitment_count: int = 0
    pending_commitments: list[dict] = Field(default_factory=list)
    meaningful_interactions: list[dict] = Field(default_factory=list)
    uncontacted: Optional[bool] = None
    contact_attempted: Optional[bool] = None
    successfully_contacted: Optional[bool] = None
    productive_relationship: Optional[bool] = None
    # Durable acquisition attribution
    acquisition_method: Optional[str] = None
    acquisition_source: Optional[str] = None
    acquired_by_operator_id: Optional[str] = None
    acquired_by_name: Optional[str] = None
    acquired_at: Optional[str] = None
    acquisition_metadata: Optional[str] = None
    referring_operator_id: Optional[str] = None
    referring_external: Optional[str] = None
    campaign_memberships: list[dict] = Field(default_factory=list)
    markets: list[BuyerMarketResponse] = Field(default_factory=list)
    market_observations: list[BuyerMarketObservationResponse] = Field(default_factory=list)
    observed_markets: list[BuyerMarketOption] = Field(default_factory=list)
    intelligence: list[BuyerIntelligenceResponse] = Field(default_factory=list)
    created_at: str
    updated_at: str

    @field_validator("relationship_status", mode="before")
    @classmethod
    def normalize_response_relationship_status(cls, v) -> str:
        from core.relationships import normalize_legacy_status_only
        return normalize_legacy_status_only(str(v or "").strip() or "Cold")

    @field_validator("is_nationwide", mode="before")
    @classmethod
    def coerce_nationwide_flag(cls, v) -> bool:
        """DB stores INTEGER 0/1; expose a real bool on the wire."""
        return bool(v)

    @field_validator("qualification_status", mode="before")
    @classmethod
    def normalize_response_qualification_status(cls, v) -> str:
        cleaned = str(v or "").strip().lower()
        return (
            cleaned
            if cleaned in VALID_QUALIFICATION_STATUSES
            else BUYER_QUALIFICATION_UNQUALIFIED
        )

    @field_validator("purchasing_availability", mode="before")
    @classmethod
    def normalize_response_availability(cls, v) -> str:
        cleaned = str(v or "").strip().lower()
        return (
            cleaned
            if cleaned in VALID_PURCHASING_AVAILABILITIES
            else BUYER_AVAILABILITY_UNKNOWN
        )

    @field_validator("proof_of_funds_status", mode="before")
    @classmethod
    def normalize_response_proof_of_funds(cls, v) -> str:
        cleaned = str(v or "").strip().lower()
        return (
            cleaned
            if cleaned in VALID_PROOF_OF_FUNDS_STATUSES
            else BUYER_PROOF_OF_FUNDS_UNKNOWN
        )

    @field_validator("investment_strategies", mode="before")
    @classmethod
    def normalize_response_strategies(cls, v) -> list[str]:
        if not v:
            return []
        return [s for s in v if s in VALID_INVESTMENT_STRATEGIES]

    @field_validator("funding_methods", mode="before")
    @classmethod
    def normalize_response_funding(cls, v) -> list[str]:
        if not v:
            return []
        return [m for m in v if m in VALID_FUNDING_METHODS]


class BuyerListResponse(BaseModel):
    """Paginated buyers list (standard envelope)."""

    items: list[BuyerResponse]
    total: int
    page: int
    per_page: int
    pages: int


class BuyerTrashRestoreResponse(BaseModel):
    """Bulk restore result for trashed buyers."""

    restored_count: int = Field(
        ..., description="Number of trashed buyers restored"
    )


class BuyerTrashDeleteResponse(BaseModel):
    """Bulk permanent-delete / empty-trash result for trashed buyers."""

    deleted_count: int = Field(
        ..., description="Number of trashed buyers permanently deleted"
    )


class BuyerUpdateRequest(BaseModel):
    """Buyer update payload — relationship/contact fields and optional markets.

    Buyer-scoped operators may edit relationship fields; `markets` is
    administrator-only (enforced in buyers/router.py).
    """

    full_name: Optional[str] = Field(None, min_length=1, max_length=200)
    phone: Optional[str] = Field(None, min_length=7, max_length=30)
    email: Optional[str] = Field(None, max_length=254)
    buyer_type: Optional[str] = Field(None, description="'buyer' or 'developer'")
    is_nationwide: Optional[bool] = None
    facebook_url: Optional[str] = Field(
        None, max_length=500, description="Facebook profile URL ('' clears it)"
    )
    mailing_address: Optional[str] = Field(None, max_length=500)
    mailing_city: Optional[str] = Field(None, max_length=120)
    mailing_state: Optional[str] = Field(None, max_length=32)
    mailing_zip: Optional[str] = Field(None, max_length=20)
    markets: Optional[list[BuyerMarketInput]] = Field(
        None,
        description=(
            "Replace confirmed markets (provenance=manual_confirmation); "
            "empty clears them (nationwide buyers)"
        ),
    )
    notes: Optional[str] = Field(
        None, max_length=4000, description="Operator notes (migration 075)"
    )
    # ── Structured investor relationship fields (migration 084) ─────────────
    company_name: Optional[str] = Field(None, max_length=200)
    primary_decision_maker: Optional[str] = Field(None, max_length=200)
    preferred_communication_method: Optional[str] = None
    assigned_representative_id: Optional[str] = Field(None, max_length=200)
    ownership_reason: Optional[str] = Field(
        None,
        max_length=500,
        description="Required when transferring between employees or removing an existing owner.",
    )
    typical_closing_timeframe: Optional[str] = None
    purchase_frequency: Optional[str] = None
    last_confirmed_acquisition_date: Optional[str] = None
    last_qualification_date: Optional[str] = None
    expected_capital_availability_date: Optional[str] = None
    proof_of_funds_status: Optional[str] = None
    qualification_notes: Optional[str] = Field(None, max_length=8000)
    status_reason: Optional[str] = Field(None, max_length=2000)
    qualification_status: Optional[str] = None
    purchasing_availability: Optional[str] = None
    investment_strategies: Optional[list[str]] = None
    funding_methods: Optional[list[str]] = None

    @field_validator("mailing_address", "mailing_zip", mode="before")
    @classmethod
    def blank_mailing_text_to_none(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("mailing_city", mode="before")
    @classmethod
    def normalize_mailing_city(cls, v: Optional[str]) -> Optional[str]:
        return normalize_city(v)

    @field_validator("mailing_state", mode="before")
    @classmethod
    def normalize_mailing_state(cls, v: Optional[str]) -> Optional[str]:
        return normalize_state(v)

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

    @field_validator(
        "company_name", "primary_decision_maker", "assigned_representative_id",
        "qualification_notes", "status_reason", mode="before",
    )
    @classmethod
    def blank_profile_text_to_none(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("preferred_communication_method", mode="before")
    @classmethod
    def normalize_preferred_communication(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_COMMUNICATION_METHODS, "preferred_communication_method"
        )

    @field_validator("typical_closing_timeframe", mode="before")
    @classmethod
    def normalize_closing_timeframe(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_CLOSING_TIMEFRAMES, "typical_closing_timeframe"
        )

    @field_validator("purchase_frequency", mode="before")
    @classmethod
    def normalize_purchase_frequency(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_PURCHASE_FREQUENCIES, "purchase_frequency"
        )

    @field_validator("qualification_status", mode="before")
    @classmethod
    def normalize_update_qualification_status(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_QUALIFICATION_STATUSES, "qualification_status"
        )

    @field_validator("purchasing_availability", mode="before")
    @classmethod
    def normalize_update_availability(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_PURCHASING_AVAILABILITIES, "purchasing_availability"
        )

    @field_validator("proof_of_funds_status", mode="before")
    @classmethod
    def normalize_update_proof_of_funds(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(
            v, VALID_PROOF_OF_FUNDS_STATUSES, "proof_of_funds_status"
        )

    @field_validator(
        "last_confirmed_acquisition_date",
        "last_qualification_date",
        "expected_capital_availability_date",
        mode="before",
    )
    @classmethod
    def normalize_profile_dates(cls, v: Optional[str], info) -> Optional[str]:
        return _normalize_iso_date(v, info.field_name)

    @field_validator("investment_strategies", mode="before")
    @classmethod
    def normalize_update_strategies(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, VALID_INVESTMENT_STRATEGIES, "investment_strategies")

    @field_validator("funding_methods", mode="before")
    @classmethod
    def normalize_update_funding_methods(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, VALID_FUNDING_METHODS, "funding_methods")


class BuyerVerificationRequest(BaseModel):
    """Explicit authorized verification action (Task 1.1 requirement 14).

    Verification is never inferred from vendor imports or a generic PATCH:
    the caller must hit POST /api/buyers/{id}/verify, which records the
    responsible operator in the qualification history.
    """

    note: Optional[str] = Field(None, max_length=2000, description="Optional verification note")

    @field_validator("note", mode="before")
    @classmethod
    def blank_note_to_none(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None


class BuyerRepresentativeResponse(BaseModel):
    """Minimal operator identity for the relationship-representative picker."""

    id: str
    display_name: str
    username: str
    role: str = "employee"


class BuyerQualificationHistoryEntry(BaseModel):
    """One auditable relationship/qualification change with its operator."""

    id: str
    buyer_id: str
    organization_id: Optional[str] = None
    actor_operator_id: Optional[str] = None
    actor_username: Optional[str] = None
    actor_display_name: Optional[str] = None
    action: str = BUYER_HISTORY_PROFILE_UPDATED
    changes: dict[str, Any] = Field(default_factory=dict)
    summary: str = ""
    note: Optional[str] = None
    created_at: str

    @field_validator("changes", mode="before")
    @classmethod
    def parse_changes(cls, v: Any) -> dict[str, Any]:
        if v is None:
            return {}
        if isinstance(v, str):
            try:
                parsed = json.loads(v)
            except (TypeError, ValueError):
                return {}
            return parsed if isinstance(parsed, dict) else {}
        return v if isinstance(v, dict) else {}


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


# ── Legacy market attribution review (Task 0.4) ──────────────────────────────

class LegacyMarketReviewItem(BaseModel):
    """A legacy buyer_markets row whose attribution cannot be established."""

    id: str
    buyer_id: str
    buyer_name: str
    buyer_phone: Optional[str] = None
    buyer_email: Optional[str] = None
    city: Optional[str] = None
    state: str
    provenance: str = MARKET_PROVENANCE_LEGACY_INFERENCE
    campaign_list_id: Optional[str] = None
    created_at: Optional[str] = None


class LegacyMarketReviewResponse(BaseModel):
    """Report of legacy inferred markets for admin review."""

    items: list[LegacyMarketReviewItem] = Field(default_factory=list)
    total: int = 0


class LegacyMarketResolveRequest(BaseModel):
    """Resolve a legacy market row: confirm it or remove the inferred row."""

    action: str = Field(..., description="'confirm' or 'remove'")

    @field_validator("action", mode="before")
    @classmethod
    def normalize_action(cls, v: Optional[str]) -> str:
        cleaned = str(v or "").strip().lower()
        if cleaned not in ("confirm", "remove"):
            raise ValueError("action must be 'confirm' or 'remove'")
        return cleaned


class LegacyMarketResolveResponse(BaseModel):
    """Outcome of confirming/removing a legacy market row."""

    id: str
    action: str
    provenance: Optional[str] = None


# ── Buyer-facing distribution (migration 076) ─────────────────────────────────

class BuyerDistributionUpdateRequest(BaseModel):
    """Buyer-facing terms and explicit document selection for a lead/contract.

    Monetary fields are dollars on the wire and converted to integer cents for
    storage. Every field is optional/nullable: a distribution can be saved
    incrementally, but approval requires a positive buyer-facing asking price.
    The acquisition `offer_price` is never used as a fallback.
    """

    buyer_asking_price: Optional[float] = Field(
        None, ge=0, description="Buyer-facing asking price in dollars (required for approval)"
    )
    property_description: Optional[str] = Field(
        None, max_length=8000, description="Buyer-facing property description"
    )
    estimated_arv: Optional[float] = Field(
        None, ge=0, description="Estimated after-repair value in dollars"
    )
    estimated_renovation_cost: Optional[float] = Field(
        None, ge=0, description="Estimated renovation cost in dollars"
    )
    buyer_earnest_money: Optional[float] = Field(
        None, ge=0, description="Buyer earnest money requirement in dollars"
    )
    closing_deadline: Optional[str] = Field(
        None, max_length=200, description="Closing deadline (date or descriptive window)"
    )
    property_information: Optional[str] = Field(
        None, max_length=8000, description="Additional available property information"
    )
    additional_terms: Optional[str] = Field(
        None, max_length=8000, description="Additional buyer-facing terms"
    )
    sale_basis: Optional[str] = Field(
        None,
        description=(
            "Disclosure basis: 'assignable_contract' (marketing an assignable "
            "contractual interest) or 'owned_property' (selling company-owned property)"
        ),
    )
    disclosure_text: Optional[str] = Field(
        None, max_length=4000, description="Custom buyer-facing disclosure (blank = basis default)"
    )
    contract_document_id: Optional[str] = Field(
        None, description="Contract document (documents.id) associated with this distribution"
    )
    lead_ids: Optional[list[str]] = Field(
        None,
        description=(
            "All listings covered by this contract in display order (joint-property "
            "agreements). Omit to preserve existing coverage (or the single lead)."
        ),
    )
    approved_document_ids: Optional[list[str]] = Field(
        None,
        description=(
            "Explicitly approved buyer-facing document ids (documents.id). Replaces "
            "the distribution's document selection when provided; nothing is attached by default."
        ),
    )
    allow_sensitive_documents: bool = Field(
        False,
        description=(
            "Explicit authorization required to select original signed/envelope "
            "contracts as buyer-facing attachments"
        ),
    )

    @field_validator(
        "buyer_asking_price", "estimated_arv", "estimated_renovation_cost",
        "buyer_earnest_money", mode="before",
    )
    @classmethod
    def convert_money_to_cents(cls, v):
        """Dollar input -> integer cents (nullable), shared core helper."""
        if v is None or v == "":
            return None
        return dollars_to_cents(v)

    @field_validator(
        "property_description", "closing_deadline", "property_information",
        "additional_terms", "disclosure_text", "contract_document_id", mode="before",
    )
    @classmethod
    def blank_text_to_none(cls, v):
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("sale_basis", mode="before")
    @classmethod
    def normalize_sale_basis(cls, v):
        if v is None:
            return None
        cleaned = str(v).strip().lower()
        if not cleaned:
            return None
        if cleaned not in VALID_SALE_BASES:
            raise ValueError(f"sale_basis must be one of {', '.join(VALID_SALE_BASES)}")
        return cleaned

    @field_validator("lead_ids", mode="before")
    @classmethod
    def normalize_lead_ids(cls, v):
        if v is None:
            return None
        ids: list[str] = []
        for raw in v:
            token = str(raw).strip() if raw is not None else ""
            if token and token not in ids:
                ids.append(token)
        return ids

    @field_validator("approved_document_ids", mode="before")
    @classmethod
    def normalize_document_ids(cls, v):
        if v is None:
            return None
        ids: list[str] = []
        for raw in v:
            token = str(raw).strip() if raw is not None else ""
            if token and token not in ids:
                ids.append(token)
        return ids


class BuyerDistributionDocumentResponse(BaseModel):
    """One explicitly approved buyer-facing document on a distribution."""

    id: str
    document_id: Optional[str] = None
    title: Optional[str] = None
    filename: str
    is_sensitive: bool = False
    approved_by: Optional[str] = None
    approved_at: Optional[str] = None

    @field_validator("is_sensitive", mode="before")
    @classmethod
    def coerce_sensitive(cls, v) -> bool:
        return bool(v)


class BuyerAvailableDocumentResponse(BaseModel):
    """A lead document eligible for explicit buyer-facing selection."""

    id: str
    title: Optional[str] = None
    kind: Optional[str] = None
    template_key: Optional[str] = None
    status: Optional[str] = None
    has_pdf: bool = False
    sensitive: bool = False

    @field_validator("has_pdf", "sensitive", mode="before")
    @classmethod
    def coerce_flags(cls, v) -> bool:
        return bool(v)


class BuyerDistributionResponse(BaseModel):
    """Buyer-facing distribution package for a lead/contract."""

    id: str
    organization_id: Optional[str] = None
    lead_id: str
    lead_ids: list[str] = Field(default_factory=list)
    contract_document_id: Optional[str] = None
    contract_key: str
    buyer_asking_price: Optional[float] = None
    property_description: Optional[str] = None
    estimated_arv: Optional[float] = None
    estimated_renovation_cost: Optional[float] = None
    buyer_earnest_money: Optional[float] = None
    closing_deadline: Optional[str] = None
    property_information: Optional[str] = None
    additional_terms: Optional[str] = None
    sale_basis: str = SALE_BASIS_ASSIGNABLE_CONTRACT
    disclosure_text: Optional[str] = None
    effective_disclosure: str = ""
    version: int = 1
    missing_required_fields: list[str] = Field(default_factory=list)
    approved_documents: list[BuyerDistributionDocumentResponse] = Field(default_factory=list)
    available_documents: list[BuyerAvailableDocumentResponse] = Field(default_factory=list)
    created_at: Optional[str] = None
    updated_at: Optional[str] = None


class BlastAttachmentPreview(BaseModel):
    """One attachment that will be attached to the approved blast email."""

    document_id: Optional[str] = None
    title: Optional[str] = None
    filename: str
    is_sensitive: bool = False

    @field_validator("is_sensitive", mode="before")
    @classmethod
    def coerce_sensitive(cls, v) -> bool:
        return bool(v)


class BlastApprovalPreview(BaseModel):
    """Exact content the admin is approving (subject/body/price/recipients)."""

    blast_id: str
    lead_id: Optional[str] = None
    lead_addresses: list[str] = Field(default_factory=list)
    status: str
    recipient_count: int = 0
    subject: str
    html_body: str
    buyer_asking_price: Optional[float] = None
    buyer_asking_price_display: str = "Not set"
    selected_attachments: list[BlastAttachmentPreview] = Field(default_factory=list)
    missing_required_fields: list[str] = Field(default_factory=list)
    can_approve: bool = False
    preview_hash: Optional[str] = None
    distribution: Optional[BuyerDistributionResponse] = None
    available_documents: list[BuyerAvailableDocumentResponse] = Field(default_factory=list)
    marketing_readiness: Optional[dict] = None
    marketing_blockers: list[dict] = Field(default_factory=list)
    approval_invalidated: bool = False
    approval_invalidated_reason: Optional[str] = None


class BlastApproveRequest(BaseModel):
    """Optional approval body carrying the preview hash the admin reviewed."""

    preview_hash: Optional[str] = Field(
        None,
        description=(
            "Preview hash shown in GET /api/buyers/blasts/{blast_id}/preview. "
            "When provided, approval is rejected if buyer-facing terms changed "
            "since that preview was generated."
        ),
    )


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
    suppressed_at: Optional[str] = None
    suppressed_reason: Optional[str] = None
    suppressed_source: Optional[str] = None


class BlastHistoryItem(BaseModel):
    """One blast row for the history view."""

    id: str
    lead_id: Optional[str] = None
    lead_address: Optional[str] = None
    status: str
    recipient_count: int
    sent_count: int
    failed_count: int = 0
    suppressed_count: int = 0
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

# ── Structured investment buy boxes (migration 085, Task 1.2) ────────────────

class BuyBoxCountyInput(BaseModel):
    """One county preference for a buy box ("Davidson County", "TN")."""

    county: str = Field(..., min_length=1, max_length=120, description="County name")
    state: str = Field(..., min_length=2, max_length=2, description="2-letter US state abbreviation")

    @model_validator(mode="before")
    @classmethod
    def parse_county_string(cls, data: Any) -> Any:
        if isinstance(data, str):
            parts = [part.strip() for part in data.split(",")]
            if len(parts) == 2 and parts[0] and parts[1]:
                return {"county": parts[0], "state": parts[1]}
            raise ValueError("County must be provided as {county, state} or 'County, ST'")
        return data

    @field_validator("state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> str:
        normalized = normalize_state(v)
        if normalized is None:
            raise ValueError("state must be a 2-letter US abbreviation")
        return normalized

    @field_validator("county", mode="before")
    @classmethod
    def normalize_county(cls, v: Any) -> str:
        return normalize_buy_box_county(v)


def _coerce_money_to_cents(value: Any) -> Any:
    """Dollars -> integer cents for buy box money inputs (None stays None)."""
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    if isinstance(value, bool):
        raise ValueError("monetary values must be numbers")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("monetary values must be finite numbers")
    cents = dollars_to_cents(value)
    if not isinstance(cents, int) or isinstance(cents, bool):
        raise ValueError("monetary values must be numbers")
    if cents < 0:
        raise ValueError("monetary values cannot be negative")
    if cents > _MAX_MONEY_CENTS:
        raise ValueError("monetary value exceeds the maximum supported amount")
    return cents


class BuyerBuyBoxBaseInput(BaseModel):
    """Shared optional criteria fields for creating/updating a buy box.

    Every criterion is optional: omitted scalar fields are `None` (unspecified),
    omitted list fields are empty (unspecified), and only `name` is required on
    create. PATCH semantics use `model_dump(exclude_unset=True)` so an explicit
    null clears a scalar and an explicit empty list clears a list.
    """

    investment_strategy: Optional[str] = Field(
        None, description="Investment strategy (see VALID_INVESTMENT_STRATEGIES); None = unspecified"
    )
    coverage_scope: Optional[str] = Field(
        None, description="'local', 'statewide', or 'nationwide'"
    )
    preferred_markets: Optional[list[BuyerMarketInput]] = Field(
        None, description="Preferred markets (city null = entire state for statewide coverage)"
    )
    preferred_zip_codes: Optional[list[str]] = Field(
        None, description="Preferred 5-digit ZIP codes; empty = unspecified"
    )
    excluded_zip_codes: Optional[list[str]] = Field(
        None, description="Explicitly excluded 5-digit ZIP codes (always hard exclusions)"
    )
    counties: Optional[list[BuyBoxCountyInput]] = Field(
        None, description="Preferred counties where available"
    )
    min_acquisition_price: Optional[float] = Field(
        None, description="Minimum acquisition price in dollars"
    )
    max_acquisition_price: Optional[float] = Field(
        None, description="Maximum acquisition price in dollars"
    )
    min_arv: Optional[float] = Field(None, description="Minimum after-repair value in dollars")
    max_arv: Optional[float] = Field(None, description="Maximum after-repair value in dollars")
    max_renovation_budget: Optional[float] = Field(
        None, description="Maximum renovation budget in dollars"
    )
    max_percent_of_arv: Optional[float] = Field(
        None, gt=0, le=100, allow_inf_nan=False,
        description="Maximum purchase price as a percentage of ARV (0-100], optional",
    )
    min_projected_profit: Optional[float] = Field(
        None, description="Minimum required projected profit in dollars, optional"
    )
    min_bedrooms: Optional[int] = Field(None, ge=0, le=100, description="Minimum bedrooms")
    max_bedrooms: Optional[int] = Field(None, ge=0, le=100, description="Maximum bedrooms")
    min_bathrooms: Optional[float] = Field(
        None, ge=0, le=100, allow_inf_nan=False, description="Minimum bathrooms (half baths allowed)"
    )
    max_bathrooms: Optional[float] = Field(
        None, ge=0, le=100, allow_inf_nan=False, description="Maximum bathrooms (half baths allowed)"
    )
    min_square_feet: Optional[int] = Field(
        None, ge=0, le=10_000_000, description="Minimum square footage"
    )
    max_square_feet: Optional[int] = Field(
        None, ge=0, le=10_000_000, description="Maximum square footage"
    )
    min_year_built: Optional[int] = Field(
        None, ge=1000, le=2200, description="Minimum year built"
    )
    max_year_built: Optional[int] = Field(
        None, ge=1000, le=2200, description="Maximum year built"
    )
    min_lot_size_sqft: Optional[int] = Field(
        None, ge=0, le=100_000_000, description="Minimum lot size in square feet"
    )
    max_lot_size_sqft: Optional[int] = Field(
        None, ge=0, le=100_000_000, description="Maximum lot size in square feet"
    )
    property_types: Optional[list[str]] = Field(
        None, description="Accepted property types; empty = unspecified"
    )
    renovation_severities: Optional[list[str]] = Field(
        None, description="Acceptable renovation severities; empty = unspecified"
    )
    occupancy_preferences: Optional[list[str]] = Field(
        None, description="Occupancy preferences; empty = unspecified"
    )
    funding_preferences: Optional[list[str]] = Field(
        None, description="Funding preferences; empty = unspecified"
    )
    additional_notes: Optional[str] = Field(None, max_length=8000, description="Additional notes")
    last_confirmed_date: Optional[str] = Field(
        None, description="Date criteria were last confirmed with the buyer (YYYY-MM-DD)"
    )
    hard_requirements: Optional[list[str]] = Field(
        None,
        description=(
            "Criteria treated as hard requirements (see BUY_BOX_CRITERIA). Specified "
            "criteria not listed are preferences. Excluded ZIPs are always hard."
        ),
    )

    @field_validator(*BUY_BOX_MONEY_FIELDS, mode="before")
    @classmethod
    def convert_money_to_cents(cls, v: Any) -> Any:
        return _coerce_money_to_cents(v)

    @field_validator("investment_strategy", mode="before")
    @classmethod
    def normalize_strategy(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(v, VALID_INVESTMENT_STRATEGIES, "investment_strategy")

    @field_validator("coverage_scope", mode="before")
    @classmethod
    def normalize_coverage_scope(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_optional_enum(v, BUY_BOX_COVERAGE_SCOPES, "coverage_scope")

    @field_validator("property_types", mode="before")
    @classmethod
    def normalize_property_types(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, BUY_BOX_PROPERTY_TYPES, "property_types")

    @field_validator("renovation_severities", mode="before")
    @classmethod
    def normalize_renovation_severities(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, BUY_BOX_RENOVATION_SEVERITIES, "renovation_severities")

    @field_validator("occupancy_preferences", mode="before")
    @classmethod
    def normalize_occupancy_preferences(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, BUY_BOX_OCCUPANCY_PREFERENCES, "occupancy_preferences")

    @field_validator("funding_preferences", mode="before")
    @classmethod
    def normalize_funding_preferences(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, VALID_FUNDING_METHODS, "funding_preferences")

    @field_validator("hard_requirements", mode="before")
    @classmethod
    def normalize_hard_requirements(cls, v: Any) -> list[str]:
        return _normalize_enum_list(v, BUY_BOX_CRITERIA, "hard_requirements")

    @field_validator("preferred_zip_codes", mode="before")
    @classmethod
    def normalize_preferred_zips(cls, v: Any) -> list[str]:
        return normalize_buy_box_zip_list(v, "preferred_zip_codes")

    @field_validator("excluded_zip_codes", mode="before")
    @classmethod
    def normalize_excluded_zips(cls, v: Any) -> list[str]:
        return normalize_buy_box_zip_list(v, "excluded_zip_codes")

    @field_validator("preferred_markets", mode="before")
    @classmethod
    def normalize_preferred_markets(cls, v: Any) -> list[dict] | None:
        if v is None:
            return []
        if isinstance(v, (list, tuple, set)):
            normalized = normalize_market_selections(v)
            return [{"city": city, "state": state} for city, state in normalized]
        raise ValueError("preferred_markets must be a list of markets")

    @field_validator("counties", mode="before")
    @classmethod
    def normalize_counties(cls, v: Any) -> list[Any]:
        if v is None:
            return []
        if isinstance(v, (list, tuple, set)):
            return list(v)
        raise ValueError("counties must be a list of counties")

    @field_validator("additional_notes", mode="before")
    @classmethod
    def normalize_notes(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned or None

    @field_validator("last_confirmed_date", mode="before")
    @classmethod
    def normalize_confirmed_date(cls, v: Optional[str]) -> Optional[str]:
        return _normalize_iso_date(v, "last_confirmed_date")

    @model_validator(mode="after")
    def validate_min_max_and_zips(self) -> "BuyerBuyBoxBaseInput":
        for min_field, max_field, label in BUY_BOX_MIN_MAX_PAIRS:
            low = getattr(self, min_field)
            high = getattr(self, max_field)
            if low is not None and high is not None and float(low) > float(high):
                raise ValueError(f"Minimum {label} cannot exceed maximum {label}")
        overlap = sorted(set(self.preferred_zip_codes or []) & set(self.excluded_zip_codes or []))
        if overlap:
            raise ValueError(
                "ZIP codes cannot be both preferred and excluded: " + ", ".join(overlap)
            )
        return self


class BuyerBuyBoxCreateRequest(BuyerBuyBoxBaseInput):
    """Create a buy box: only `name` is required (progressive disclosure)."""

    name: str = Field(..., min_length=1, max_length=200, description="Buy box name")
    is_active: bool = Field(True, description="Whether the box participates in active matching")

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, v: Any) -> str:
        cleaned = " ".join(str(v or "").strip().split())
        if not cleaned:
            raise ValueError("name is required")
        if len(cleaned) > 200:
            raise ValueError("name must be 200 characters or fewer")
        return cleaned


class BuyerBuyBoxUpdateRequest(BuyerBuyBoxBaseInput):
    """Edit a buy box (omitted fields unchanged; explicit null clears scalars)."""

    name: Optional[str] = Field(None, description="Buy box name")
    is_active: Optional[bool] = Field(None, description="Active/inactive status")

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, v: Any) -> Optional[str]:
        if v is None:
            return None
        cleaned = " ".join(str(v).strip().split())
        if not cleaned:
            raise ValueError("name cannot be empty")
        if len(cleaned) > 200:
            raise ValueError("name must be 200 characters or fewer")
        return cleaned


class BuyerBuyBoxDuplicateRequest(BaseModel):
    """Optional name override for a duplicated buy box."""

    name: Optional[str] = Field(None, max_length=200, description="Name for the duplicated box")

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, v: Any) -> Optional[str]:
        if v is None:
            return None
        cleaned = " ".join(str(v).strip().split())
        if not cleaned:
            return None
        if len(cleaned) > 200:
            raise ValueError("name must be 200 characters or fewer")
        return cleaned


class BuyerBuyBoxMarketResponse(BaseModel):
    """One preferred market entry stored on a buy box."""

    id: Optional[str] = None
    city: Optional[str] = None
    state: str


class BuyerBuyBoxCountyResponse(BaseModel):
    """One county preference stored on a buy box."""

    id: Optional[str] = None
    county: str
    state: str


class BuyerBuyBoxResponse(BaseModel):
    """Full structured investment buy box on the wire (money values in dollars)."""

    id: str
    organization_id: Optional[str] = None
    buyer_id: str
    name: str
    is_active: bool = True
    is_archived: bool = False
    archived_at: Optional[str] = None
    investment_strategy: Optional[str] = None
    coverage_scope: str = BUY_BOX_COVERAGE_LOCAL
    preferred_markets: list[BuyerBuyBoxMarketResponse] = Field(default_factory=list)
    preferred_zip_codes: list[str] = Field(default_factory=list)
    excluded_zip_codes: list[str] = Field(default_factory=list)
    counties: list[BuyerBuyBoxCountyResponse] = Field(default_factory=list)
    min_acquisition_price: Optional[float] = None
    max_acquisition_price: Optional[float] = None
    min_arv: Optional[float] = None
    max_arv: Optional[float] = None
    max_renovation_budget: Optional[float] = None
    max_percent_of_arv: Optional[float] = None
    min_projected_profit: Optional[float] = None
    min_bedrooms: Optional[int] = None
    max_bedrooms: Optional[int] = None
    min_bathrooms: Optional[float] = None
    max_bathrooms: Optional[float] = None
    min_square_feet: Optional[int] = None
    max_square_feet: Optional[int] = None
    min_year_built: Optional[int] = None
    max_year_built: Optional[int] = None
    min_lot_size_sqft: Optional[int] = None
    max_lot_size_sqft: Optional[int] = None
    property_types: list[str] = Field(default_factory=list)
    renovation_severities: list[str] = Field(default_factory=list)
    occupancy_preferences: list[str] = Field(default_factory=list)
    funding_preferences: list[str] = Field(default_factory=list)
    additional_notes: Optional[str] = None
    last_confirmed_date: Optional[str] = None
    hard_requirements: list[str] = Field(default_factory=list)
    preference_criteria: list[str] = Field(default_factory=list)
    specified_criteria: list[str] = Field(default_factory=list)
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    created_by_operator_id: Optional[str] = None
    created_by_username: Optional[str] = None
    updated_by_operator_id: Optional[str] = None
    updated_by_username: Optional[str] = None

    @field_validator("is_active", "is_archived", mode="before")
    @classmethod
    def coerce_bool(cls, v: Any) -> bool:
        return bool(v)


class BuyerBuyBoxListResponse(BaseModel):
    """Buy box collection for a buyer (archived excluded unless requested)."""

    items: list[BuyerBuyBoxResponse] = Field(default_factory=list)
    total: int = 0


class BuyerBuyBoxHistoryEntry(BaseModel):
    """One auditable buy box change with actor, timestamp and field diffs."""

    id: str
    buyer_id: str
    buy_box_id: Optional[str] = None
    organization_id: Optional[str] = None
    actor_operator_id: Optional[str] = None
    actor_username: Optional[str] = None
    actor_display_name: Optional[str] = None
    action: str = BUY_BOX_HISTORY_UPDATED
    changes: dict[str, Any] = Field(default_factory=dict)
    summary: str = ""
    created_at: str

    @field_validator("changes", mode="before")
    @classmethod
    def parse_changes(cls, v: Any) -> dict[str, Any]:
        if v is None:
            return {}
        if isinstance(v, str):
            try:
                parsed = json.loads(v)
            except (TypeError, ValueError):
                return {}
            return parsed if isinstance(parsed, dict) else {}
        return v if isinstance(v, dict) else {}


class BuyerMarketAttributionEntry(BaseModel):
    """One effective market with its provenance and optional source buy box."""

    city: Optional[str] = None
    state: str
    provenance: str
    buy_box_id: Optional[str] = None
    buy_box_name: Optional[str] = None


class BuyerMarketAttributionResponse(BaseModel):
    """Effective buyer market attribution with manual-buy-box precedence.

    Manual buy box geography (`source='manual_buy_box'`) overrides conflicting
    inferred/historical `buyer_markets` rows without mutating or deleting them;
    the displaced rows are reported separately in `shadowed_inferred_markets`.
    """

    buyer_id: str
    source: str = "unspecified"
    nationwide: bool = False
    markets: list[BuyerMarketAttributionEntry] = Field(default_factory=list)
    preferred_zip_codes: list[str] = Field(default_factory=list)
    excluded_zip_codes: list[str] = Field(default_factory=list)
    counties: list[BuyerBuyBoxCountyResponse] = Field(default_factory=list)
    existing_markets: list[BuyerMarketResponse] = Field(default_factory=list)
    shadowed_inferred_markets: list[BuyerMarketResponse] = Field(default_factory=list)
