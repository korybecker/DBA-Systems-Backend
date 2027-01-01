"""
backend/communications/schemas.py

Pydantic schemas for Outbound Communications.
Based on SYSTEM_DESIGN.md Section 3.7.
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, model_validator


class EmailLink(BaseModel):
    """Email link with mailto: href."""
    template_key: str
    label: str
    href: str


class SmsLink(BaseModel):
    """SMS link with sms: href."""
    template_key: str
    label: str
    href: str


class CommunicationsResponse(BaseModel):
    """Response for GET /api/leads/{id}/communications."""
    lead_id: str
    email_links: list[EmailLink]
    sms_links: list[SmsLink]

# ── Communication eligibility / suppression / consent (task 0.2) ───────────


class EligibilityCheckRequest(BaseModel):
    """Evaluate one recipient for an outbound communication channel."""

    channel: Literal["email", "sms", "call"]
    purpose: Literal["promotional", "transactional", "internal"] = "promotional"
    entity_type: Optional[Literal["lead", "prospect", "agent", "buyer"]] = None
    entity_id: Optional[str] = Field(None, max_length=200)
    email: Optional[str] = Field(None, max_length=254)
    phone: Optional[str] = Field(None, max_length=50)
    is_test: bool = False


class EligibilityCheckResponse(BaseModel):
    """Safe eligibility response — no contact PII is echoed back."""

    eligible: bool
    reason: str
    message: str


class SuppressionCreateRequest(BaseModel):
    """Record a manual suppression for an organization or shared pool."""

    channel: Literal["all", "email", "sms", "call"] = "all"
    scope: Literal["all", "marketing"] = "all"
    email: Optional[str] = Field(None, max_length=254)
    phone: Optional[str] = Field(None, max_length=50)
    address: Optional[str] = Field(None, max_length=320)
    reason: str = Field(..., min_length=1, max_length=200)
    source: Optional[str] = Field(None, max_length=200)
    entity_type: Optional[Literal["lead", "prospect", "agent", "buyer"]] = None
    entity_id: Optional[str] = Field(None, max_length=200)
    expires_at: Optional[str] = Field(None, max_length=64)

    @model_validator(mode="after")
    def _require_address(self) -> "SuppressionCreateRequest":
        if not (self.email or self.phone or self.address or (self.entity_type and self.entity_id)):
            raise ValueError("Provide email, phone, address, or an entity reference.")
        return self


class SuppressionItem(BaseModel):
    """One active suppression record (address is masked)."""

    id: str
    channel: str
    scope: str
    masked_address: str
    reason: str
    source: Optional[str] = None
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None
    created_at: str
    expires_at: Optional[str] = None


class SuppressionListResponse(BaseModel):
    items: list[SuppressionItem]
    total: int


class SuppressionRevokeRequest(BaseModel):
    """Manual suppression revocation with an audited reason."""

    reason: str = Field(..., min_length=1, max_length=500)
    scope: Literal["organization", "global"] = "organization"


class SuppressionRevokeResponse(BaseModel):
    id: str
    revoked: bool
    revoked_by_operator_id: Optional[str] = None
    revocation_reason: Optional[str] = None


class ConsentCreateRequest(BaseModel):
    """Record explicit consent evidence (or a revocation) for a channel."""

    channel: Literal["email", "sms", "call"]
    status: Literal["granted", "revoked"] = "granted"
    email: Optional[str] = Field(None, max_length=254)
    phone: Optional[str] = Field(None, max_length=50)
    address: Optional[str] = Field(None, max_length=320)
    source: str = Field(..., min_length=1, max_length=200)
    evidence: Optional[str] = Field(None, max_length=2000)
    entity_type: Optional[Literal["lead", "prospect", "agent", "buyer"]] = None
    entity_id: Optional[str] = Field(None, max_length=200)

    @model_validator(mode="after")
    def _require_address(self) -> "ConsentCreateRequest":
        if not (self.email or self.phone or self.address or (self.entity_type and self.entity_id)):
            raise ValueError("Provide email, phone, address, or an entity reference.")
        return self


class ConsentResponse(BaseModel):
    id: str
    channel: str
    status: str
    source: str
    granted_at: str
    revoked_at: Optional[str] = None


class CommunicationPolicyResponse(BaseModel):
    """Configurable policy flags + documented outstanding decisions."""

    consent_required_channels: list[str]
    enforce_marketing_suppression_on_transactional: bool
    block_transactional_on_do_not_contact: bool
    outstanding_decisions: list[dict[str, Any]]
