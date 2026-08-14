"""
backend/agents/schemas.py

Pydantic models for Agent / Birddog Ledger endpoints.
Based on SYSTEM_DESIGN.md Section 3.6.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional, Literal
from pydantic import BaseModel, ConfigDict, field_validator


ConnectionStatus = Literal["Cold", "Nurture", "Active Deals"]


class AgentCreateRequest(BaseModel):
    """Request model for POST /api/agents."""
    
    model_config = ConfigDict(
        str_strip_whitespace=True,
        use_enum_values=False
    )
    
    full_name: str
    phone: str
    email: str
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
    state_licensed: Optional[bool] = None
    license_number: Optional[str] = None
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


class AgentResponse(BaseModel):
    """Response model for single agent."""
    
    model_config = ConfigDict(from_attributes=True)
    
    id: str
    full_name: str
    phone: str
    email: str
    state_licensed: bool
    license_number: Optional[str]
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


class AgentListResponse(BaseModel):
    """Response model for GET /api/agents (paginated)."""
    
    items: list[AgentResponse]
    total: int
    page: int
    per_page: int
    pages: int
