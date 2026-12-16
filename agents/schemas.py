"""
backend/agents/schemas.py

Pydantic models for Agent / Birddog Ledger endpoints.
Based on SYSTEM_DESIGN.md Section 3.6.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional, Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator


ConnectionStatus = Literal["Cold", "Nurture", "Active Deals"]


class AgentSignupRequest(BaseModel):
    """
    Public self-registration payload (main website form, no auth).

    Mirrors BuyerSignupRequest: emails lowercased for case-insensitive dedup,
    licensed_state normalized to a 2-letter uppercase abbreviation, and
    licensed_city title-cased. The form's license fields are stored on the
    agent (migration 026) and the agent lands in the seeded
    'agent-website-list' pipeline so it is power-dialable.
    """

    full_name: str = Field(..., min_length=1, max_length=200, description="Agent full name")
    email: str = Field(..., max_length=254, description="Agent email address")
    phone: str = Field(..., min_length=7, max_length=30, description="Agent phone number")
    licensed_city: Optional[str] = Field(
        None, max_length=100, description="City where the agent is licensed"
    )
    licensed_state: Optional[str] = Field(
        None, min_length=2, max_length=2, description="2-letter US state abbreviation"
    )
    license_number: Optional[str] = Field(
        None, max_length=50, description="Real estate license number"
    )

    @field_validator("email", mode="before")
    @classmethod
    def normalize_email(cls, v: Optional[str]) -> Optional[str]:
        """Lowercase emails so dedup is case-insensitive (matches operators.email)."""
        if v is None:
            return None
        return str(v).strip().lower()

    @field_validator("full_name", "phone", mode="before")
    @classmethod
    def strip_whitespace(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip()

    @field_validator("licensed_state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        """Strip whitespace and uppercase so 'tn' / 'TN' / ' Tn ' all become 'TN'."""
        if v is None:
            return None
        return str(v).strip().upper() or None

    @field_validator("licensed_city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        """Trim whitespace; blank strings collapse to None (title-cased on write)."""
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned.title() if cleaned else None

    @field_validator("license_number", mode="before")
    @classmethod
    def strip_license_number(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        return str(v).strip() or None


class AgentCreateRequest(BaseModel):
    """Request model for POST /api/agents."""
    
    model_config = ConfigDict(
        str_strip_whitespace=True,
        use_enum_values=False
    )
    
    full_name: str
    phone: str
    email: str
    phone_secondary: Optional[str] = None
    phone_type: Optional[str] = None
    brokerage: Optional[str] = None
    state_licensed: bool = False
    license_number: Optional[str] = None
    connection_status: ConnectionStatus = "Cold"
    list_id: Optional[str] = None
    source: Optional[str] = None
    
    @field_validator("email", mode="before")
    @classmethod
    def lowercase_email(cls, v: str) -> str:
        return v.lower().strip()
    
    @field_validator("full_name", "phone", mode="before")
    @classmethod
    def strip_whitespace(cls, v: str) -> str:
        return v.strip()


class AgentUpdateRequest(BaseModel):
    """Request model for PATCH /api/agents/{id}."""
    
    model_config = ConfigDict(
        str_strip_whitespace=True,
        use_enum_values=False,
        patch_enabled=True
    )
    
    full_name: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None
    phone_secondary: Optional[str] = None
    phone_type: Optional[str] = None
    brokerage: Optional[str] = None
    state_licensed: Optional[bool] = None
    license_number: Optional[str] = None
    licensed_city: Optional[str] = Field(None, max_length=100)
    licensed_state: Optional[str] = Field(None, max_length=2)
    connection_status: Optional[ConnectionStatus] = None
    last_contacted_at: Optional[str] = None  # ISO 8601 UTC
    list_id: Optional[str] = None
    description: Optional[str] = None
    source: Optional[str] = None
    
    @field_validator("email", mode="before")
    @classmethod
    def lowercase_email(cls, v: Optional[str]) -> Optional[str]:
        if v is not None:
            return v.lower().strip()
        return v

    @field_validator("licensed_state", mode="before")
    @classmethod
    def normalize_state(cls, v: Optional[str]) -> Optional[str]:
        """Match AgentSignupRequest: strip + uppercase; blank clears the field."""
        if v is None:
            return None
        return str(v).strip().upper() or None

    @field_validator("licensed_city", mode="before")
    @classmethod
    def normalize_city(cls, v: Optional[str]) -> Optional[str]:
        """Match AgentSignupRequest: trim + title-case; blank clears the field."""
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned.title() if cleaned else None


class AgentResponse(BaseModel):
    """Response model for single agent."""
    
    model_config = ConfigDict(from_attributes=True)
    
    id: str
    full_name: str
    phone: str
    phone_secondary: Optional[str] = None
    phone_type: Optional[str] = None
    brokerage: Optional[str] = None
    email: str
    state_licensed: bool
    license_number: Optional[str]
    licensed_city: Optional[str] = None
    licensed_state: Optional[str] = None
    connection_status: str
    last_contacted_at: Optional[str]
    created_at: str
    updated_at: str
    list_id: Optional[str] = None
    description: Optional[str] = None
    source: Optional[str] = None
    property_address: Optional[str] = None
    property_price: Optional[int] = None
    # Latest listing's source_url (Zillow) — surfaced so the agent power
    # dialer can link the "Listed Property" banner to the source listing.
    property_source_url: Optional[str] = None
    # Timestamp of the agent's most recent inbound call (derived from
    # call_logs via a LATERAL join in AgentService.get_agents). Powers the
    # "Last Callback" column on the Callbacks list.
    last_inbound_call_at: Optional[str] = None
    # Per-agent dial counters (call_logs LATERAL). call_count = outbound
    # attempts (repeat dials included); answered_count = attempts answered.
    # Powers the agent dialer's follow-up/touch counter.
    call_count: int = 0
    answered_count: int = 0
    # Monotonic count of power-dialer No Answer dispositions (migration 058).
    # The Agent No-Answer list is a min-count rotation queue and the dialer
    # hides the No Answer action once this reaches AGENT_NO_ANSWER_COUNT_CAP.
    no_answer_count: int = 0


class AgentNoAnswerRequest(BaseModel):
    """Request model for POST /api/agents/{id}/no-answer (power dialer)."""

    model_config = ConfigDict(str_strip_whitespace=True)

    description: Optional[str] = None


class AgentListResponse(BaseModel):
    """Response model for GET /api/agents (paginated)."""
    
    items: list[AgentResponse]
    total: int
    page: int
    per_page: int
    pages: int
