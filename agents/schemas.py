"""
backend/agents/schemas.py

Pydantic models for Agent / Birddog Ledger endpoints.
Based on SYSTEM_DESIGN.md Section 3.6.

Task 0.7: agents may have no known email address. Synthetic @scraped.com
placeholders are rejected on explicit operator/admin writes; webhook ingest
accepts legacy bookmarklet payloads and ignores the placeholder there.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional, Literal, Any
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from core.email import (
    AGENT_EMAIL_STATUS_UNKNOWN,
    AGENT_EMAIL_STATUS_UNVERIFIED,
    assert_not_synthetic_email,
    normalize_email_value,
    validate_email_status_pair,
)
from core.phone import phone_key


ConnectionStatus = Literal["Cold", "Nurture", "Active", "Dormant", "Disqualified"]
EmailStatus = Literal["unknown", "unverified", "verified", "bounced"]


def _normalize_connection_status(value: Any) -> Any:
    """Accept the one-release legacy alias 'Active Deals' -> 'Active'."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.lower() == "active deals":
        return "Active"
    for canonical in ("Cold", "Nurture", "Active", "Dormant", "Disqualified"):
        if canonical.lower() == text.lower():
            return canonical
    return value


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
        cleaned = normalize_email_value(v)
        if cleaned is None:
            raise ValueError("A real email address is required.")
        assert_not_synthetic_email(cleaned)
        return cleaned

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
    email: Optional[str] = None
    email_status: Optional[EmailStatus] = None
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
    def lowercase_email(cls, v: Optional[str]) -> Optional[str]:
        cleaned = normalize_email_value(v)
        if cleaned is None:
            return None
        assert_not_synthetic_email(cleaned)
        return cleaned

    @model_validator(mode="after")
    def validate_email_state(self):
        try:
            self.email_status = validate_email_status_pair(self.email, self.email_status)
        except ValueError as exc:
            raise ValueError(str(exc))
        return self
    
    @field_validator("full_name", "phone", mode="before")
    @classmethod
    def strip_whitespace(cls, v: str) -> str:
        return v.strip()

    @field_validator("connection_status", mode="before")
    @classmethod
    def normalize_status(cls, v: Any) -> Any:
        return _normalize_connection_status(v)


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
    email_status: Optional[EmailStatus] = None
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
    # Explicit relationship-status change metadata (Phase 1). Used when
    # `connection_status` is supplied through the legacy PATCH surface.
    relationship_reason: Optional[str] = Field(None, max_length=100)
    relationship_notes: Optional[str] = Field(None, max_length=2000)
    next_check_in_at: Optional[str] = None

    @field_validator("connection_status", mode="before")
    @classmethod
    def normalize_status(cls, v: Any) -> Any:
        return _normalize_connection_status(v)
    
    @field_validator("email", mode="before")
    @classmethod
    def lowercase_email(cls, v: Optional[str]) -> Optional[str]:
        cleaned = normalize_email_value(v)
        if cleaned is None:
            return None
        assert_not_synthetic_email(cleaned)
        return cleaned

    @model_validator(mode="after")
    def validate_explicit_email_pair(self):
        fields_set = getattr(self, "model_fields_set", set())
        if "email" in fields_set and self.email_status is not None:
            try:
                validate_email_status_pair(self.email, self.email_status)
            except ValueError as exc:
                raise ValueError(str(exc))
        return self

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
    email: Optional[str] = None
    email_status: str = AGENT_EMAIL_STATUS_UNKNOWN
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
    # Relationship ownership (migration 089). Stable operator id internally;
    # the display name is hydrated from the operators join on list reads.
    owner_operator_id: Optional[str] = None
    owner_name: Optional[str] = None
    notes_updated_by_operator_id: Optional[str] = None
    notes_updated_by_name: Optional[str] = None
    # Relationship lifecycle (migration 092)
    relationship_status: Optional[str] = None
    relationship_established_at: Optional[str] = None
    relationship_status_changed_at: Optional[str] = None
    relationship_status_reason: Optional[str] = None
    relationship_status_notes: Optional[str] = None
    last_meaningful_interaction_at: Optional[str] = None
    # Explicit next check-in override; maintenance_due_at is derived.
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
    # Durable acquisition attribution (migration 092)
    acquisition_method: Optional[str] = None
    acquisition_source: Optional[str] = None
    acquired_by_operator_id: Optional[str] = None
    acquired_by_name: Optional[str] = None
    acquired_at: Optional[str] = None
    acquisition_metadata: Optional[str] = None
    referring_operator_id: Optional[str] = None
    referring_external: Optional[str] = None
    # Durable campaign memberships (active only)
    campaign_memberships: list[dict] = Field(default_factory=list)
    is_directory_origin: bool = False

    @model_validator(mode="before")
    @classmethod
    def infer_missing_email_status(cls, data: Any) -> Any:
        """Backfill a sensible status for rows from fakes/older writers."""
        if isinstance(data, dict):
            values = dict(data)
            if values.get("email_status") is None:
                values["email_status"] = (
                    AGENT_EMAIL_STATUS_UNVERIFIED
                    if normalize_email_value(values.get("email"))
                    else AGENT_EMAIL_STATUS_UNKNOWN
                )
            return values
        return data


class AgentNoAnswerRequest(BaseModel):
    """Request model for POST /api/agents/{id}/no-answer (power dialer)."""

    model_config = ConfigDict(str_strip_whitespace=True)

    description: Optional[str] = None


class AgentPersonalPhoneRequest(BaseModel):
    """
    Request model for POST /api/agents/{id}/personal-phone.

    Directory imports (Homes.com) only expose the public directory number,
    which is often a brokerage/office line rather than the agent's personal
    phone. The power dialer uses this payload to promote a verified personal
    number to the dialed primary while preserving the directory number.
    """

    model_config = ConfigDict(str_strip_whitespace=True)

    phone: str = Field(
        ...,
        min_length=1,
        max_length=50,
        description="Agent's personal phone number (at least 10 digits)",
    )

    @field_validator("phone")
    @classmethod
    def validate_personal_phone(cls, v: str) -> str:
        if phone_key(v) is None:
            raise ValueError("Enter a valid phone number with at least 10 digits.")
        return v


class AgentListResponse(BaseModel):
    """Response model for GET /api/agents (paginated)."""
    
    items: list[AgentResponse]
    total: int
    page: int
    per_page: int
    pages: int


class OwnershipUpdateRequest(BaseModel):
    """Body for PUT /api/agents/{id}/owner and /api/buyers/{id}/owner."""

    owner_operator_id: Optional[str] = Field(
        None,
        description="Operator id to assign as relationship owner; null clears ownership.",
    )
    reason: Optional[str] = Field(
        None,
        max_length=500,
        description="Required when transferring between employees or removing an existing owner.",
    )


class BulkOwnershipUpdateRequest(BaseModel):
    """Body for POST /api/agents/bulk-ownership and buyers bulk ownership."""

    agent_ids: Optional[list[str]] = None
    buyer_ids: Optional[list[str]] = None
    owner_operator_id: Optional[str] = None
    reason: Optional[str] = Field(
        None,
        max_length=500,
        description="Required when bulk-transferring or removing existing ownership.",
    )


class BulkOwnershipUpdateResponse(BaseModel):
    """Result of a bulk ownership assignment/reassignment."""

    updated: int
    entity_ids: list[str]
    operation_id: Optional[str] = None


class OwnershipHistoryEntry(BaseModel):
    """One audited relationship-ownership change."""

    id: str
    entity_type: str
    entity_id: str
    previous_owner_operator_id: Optional[str] = None
    previous_owner_name: Optional[str] = None
    new_owner_operator_id: Optional[str] = None
    new_owner_name: Optional[str] = None
    changed_by_operator_id: Optional[str] = None
    changed_by_name: Optional[str] = None
    action: str
    trigger_source: Optional[str] = None
    reason: Optional[str] = None
    operation_id: Optional[str] = None
    created_at: str


class AgentRelationshipUpdateRequest(BaseModel):
    """Body for PATCH /api/agents/{id}/relationship (explicit relationship action)."""

    status: ConnectionStatus = Field(..., description="New relationship status")
    reason: Optional[str] = Field(None, max_length=100, description="Structured reason (required for Disqualified)")
    notes: Optional[str] = Field(None, max_length=2000, description="Optional explanatory notes")
    next_check_in_at: Optional[str] = Field(
        None,
        description="Explicit next check-in date/time override (ISO 8601); null clears the override.",
    )

    @field_validator("status", mode="before")
    @classmethod
    def normalize_status(cls, v: Any) -> Any:
        return _normalize_connection_status(v)


class RelationshipHistoryEntry(BaseModel):
    """One audited relationship status transition."""

    id: str
    entity_type: str
    entity_id: str
    previous_status: Optional[str] = None
    new_status: str
    reason: Optional[str] = None
    notes: Optional[str] = None
    changed_by_operator_id: Optional[str] = None
    changed_by_name: Optional[str] = None
    trigger_source: Optional[str] = None
    previous_next_check_in_at: Optional[str] = None
    metadata: Optional[Any] = None
    created_at: str


class MeaningfulInteractionRequest(BaseModel):
    """Body for POST /api/agents/{id}/meaningful-interaction (and buyers).

    Source references: a call_sid (or source_type='call' + source_id), an
    sms_message_id (or source_type='sms' + source_id), or a manually logged
    conversation when neither is supplied. Duplicate records from the same
    underlying call/SMS event are ignored by the backend.
    """

    notes: Optional[str] = Field(None, max_length=4000)
    call_sid: Optional[str] = Field(None, max_length=200)
    sms_message_id: Optional[str] = Field(None, max_length=200)
    source_type: Optional[str] = Field(None, max_length=40)
    source_id: Optional[str] = Field(None, max_length=200)
    occurred_at: Optional[str] = Field(None, max_length=64)
