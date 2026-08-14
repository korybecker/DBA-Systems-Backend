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

from pydantic import BaseModel, Field, field_validator, model_validator
from typing import Optional, Any
import json


# Valid kanban stages per REQUIREMENTS.md FR-009
# ('Offer Generated' was removed — an offer cannot be generated without
# being submitted, so leads move straight to 'Offer Submitted'. 'Dead' was
# removed — trash (soft delete) replaces it. 'Sent to Buyers' was added
# (migration 019): the buyer-blaster automation advances a lead here after
# its Under Contract deal is emailed to the buyers in the lead's market.)
VALID_KANBAN_STAGES = frozenset([
    "Prospect", "Agent Listing", "Ingested",
    "Offer Submitted", "Drip Follow-up", "Under Contract",
    "Sent to Buyers"
])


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
    lead_source: Optional[str] = Field(None, description="Lead origin channel (Zillow, Propwire, Referral, etc.)")
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    agent_name: Optional[str] = Field(None, description="Full name of the listing agent from bookmarklet")
    agent_email: Optional[str] = Field(None, description="Email of the listing agent from bookmarklet")
    agent_phone: Optional[str] = Field(None, description="Phone of the listing agent from bookmarklet")
    kanban_stage: Optional[str] = Field(None, description="Kanban stage override; if 'Agent Listing' the lead enters that stage, otherwise defaults to 'Ingested'")

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert dollar float to cents integer for storage."""
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return int(round(v * 100))
        return v


class WebhookIngestResponse(BaseModel):
    """Response model for POST /api/webhook/ingest."""
    lead_id: str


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
    potential_contacts: Optional[str] = None  # JSON array of {name, phones[]}
    lead_source: Optional[str] = None
    agent_id: Optional[str] = None
    list_id: Optional[str] = None
    beds: Optional[int] = None
    baths: Optional[float] = None
    sqft: Optional[int] = None
    year_built: Optional[int] = None
    dom: Optional[int] = None
    price_cuts: Optional[list[float]] = None  # dollars
    raw_description: Optional[str] = None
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
    created_at: str
    updated_at: str

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return v / 100.0

    @field_validator('arv_override', mode='before')
    @classmethod
    def convert_arv_override_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return v / 100.0

    @field_validator('estimated_repairs', mode='before')
    @classmethod
    def convert_estimated_repairs_to_dollars(cls, v):
        """Convert cents integer to dollars float for API output."""
        if v is None:
            return None
        return v / 100.0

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
            return [c / 100.0 for c in cents_list]
        if isinstance(v, list):
            return [c / 100.0 for c in v]
        return v


class LeadListResponse(BaseModel):
    """Paginated response for leads list."""
    items: list[LeadResponse]
    total: int
    page: int
    per_page: int
    pages: int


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

    @field_validator('arv_override', mode='before')
    @classmethod
    def convert_arv_override_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert ARV dollar float to cents integer for storage."""
        if v is None:
            return None
        return int(round(v * 100))

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert listed-price dollar float to cents integer for storage."""
        if v is None:
            return None
        return int(round(v * 100))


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
    lead_source: Optional[str] = Field(None, description="Lead origin channel")
    agent_id: Optional[str] = Field(None, description="UUID of the referring agent")
    beds: Optional[int] = Field(None, ge=0, description="Number of bedrooms")
    baths: Optional[float] = Field(None, ge=0, description="Number of bathrooms")
    sqft: Optional[int] = Field(None, ge=0, description="Square footage")
    year_built: Optional[int] = Field(None, ge=0, description="Year built")
    dom: Optional[int] = Field(None, ge=0, description="Days on market")
    raw_description: Optional[str] = Field(None, description="Raw listing description")

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return int(round(v * 100))
        return v


class BulkLeadItem(BaseModel):
    """
    A single lead record within a bulk import request.

    Per SYSTEM_DESIGN.md Section 3.3:
    - address is required; all other fields are optional
    """
    address: str = Field(..., min_length=1, description="Property address")
    owner_name: Optional[str] = Field(None, description="Seller/owner name")
    owner_phone: Optional[str] = Field(None, description="Seller/owner phone")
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

    @field_validator('listed_price', mode='before')
    @classmethod
    def convert_listed_price_to_cents(cls, v: Optional[float]) -> Optional[int]:
        """Convert dollar float to cents integer for storage."""
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return int(round(v * 100))
        return v


class BulkImportRequest(BaseModel):
    """
    Request model for POST /api/leads/import.
    """
    list_name: str = Field(..., min_length=1, description="Name for the campaign list")
    leads: list[BulkLeadItem] = Field(..., min_length=1, description="Array of lead records to import")

    @model_validator(mode='before')
    @classmethod
    def adapter_dealmachine_expansion(cls, data: Any) -> Any:
        print("====== [VALIDATOR START] RAW DATA TYPE ======")
        print(f"Data type: {type(data)}")
        if not isinstance(data, dict):
            print("WARNING: Data is not a dict!")
            return data
        
        raw_leads = data.get('leads', [])
        print(f"Found {len(raw_leads)} rows in 'leads' array.")
        print(f"Sample row 0 (Before processing): {raw_leads[0] if raw_leads else 'Empty'}")
        expanded_leads = []
        
        # All valid fields defined in BulkLeadItem
        VALID_KEYS = {
            "source_url", "address", "listed_price", "arv_override", 
            "owner_name", "owner_phone", "lead_source", "agent_id", "list_id",
            "beds", "baths", "sqft", "year_built", "dom", "price_cuts", "raw_description"
        }
        
        for row in raw_leads:
            # 1. Map Address
            address = row.get('address')
            if not address:
                address = row.get('associated_property_address_full')
                if not address:
                    addr1 = row.get('associated_property_address_line_1', '')
                    city = row.get('associated_property_address_city', '')
                    state = row.get('associated_property_address_state', '')
                    if addr1:
                        address = f"{addr1}, {city}, {state}".strip(", ")

            # 2. Map Owner Name
            owner_name = row.get('owner_name')
            if not owner_name:
                first = row.get('first_name', '')
                last = row.get('last_name', '')
                if first or last:
                    owner_name = f"{first} {last}".strip()

            # 3. Expand Multiple Phones
            phones = []
            for p_key in ['phone_1', 'phone_2', 'phone_3']:
                val = row.get(p_key)
                if val and str(val).strip():
                    phones.append(str(val).strip())
            
            # 4. Strip extra garbage columns to prevent 422 Extra Input errors
            clean_row = {k: v for k, v in row.items() if k in VALID_KEYS}
            clean_row['address'] = address
            clean_row['owner_name'] = owner_name

            if phones:
                # Clone the clean row for each phone number
                for phone in phones:
                    cloned_row = dict(clean_row)
                    cloned_row['owner_phone'] = phone
                    expanded_leads.append(cloned_row)
            else:
                # No DealMachine phones, pass clean row through
                expanded_leads.append(clean_row)

        print("====== [VALIDATOR END] FINAL CLEANED ROW ======")
        print(f"Sample expanded row 0: {expanded_leads[0] if expanded_leads else 'Empty'}")
        print("===============================================")

        data['leads'] = expanded_leads
        return data

class BulkImportResponse(BaseModel):
    """
    Response model for POST /api/leads/import.

    Per SYSTEM_DESIGN.md Section 3.3:
    - list_id: ID of the created campaign list
    - list_name: name of the campaign list
    - imported_count: number of leads imported
    - lead_ids: array of created lead UUIDs
    """
    list_id: str
    list_name: str
    imported_count: int
    lead_ids: list[str]
