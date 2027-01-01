"""Schemas for owner-only governance endpoints."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class DelegatedAuthorityGrantRequest(BaseModel):
    delegate_operator_id: str = Field(min_length=1, max_length=200)
    reason: str = Field(min_length=1, max_length=500)


class DelegatedAuthorityRevokeRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=500)


class DelegatedAuthorityGrantItem(BaseModel):
    id: str
    delegate_operator_id: str
    delegate_identity: str
    granted_by_operator_id: str
    granted_by_identity: str
    granted_by_designation_id: Optional[str] = None
    granted_at: str
    reason: str
    active: bool
    effective: bool = True
    outstanding: bool = True
    effective_status: str = "effective"
    suspended_at: Optional[str] = None
    suspension_reason: Optional[str] = None
    revoked_at: Optional[str] = None
    revoked_by_operator_id: Optional[str] = None
    revoked_by_identity: Optional[str] = None
    revocation_reason: Optional[str] = None


class DelegatedAuthorityGrantListResponse(BaseModel):
    items: list[DelegatedAuthorityGrantItem]
    total: int


class OwnerDesignationItem(BaseModel):
    id: str
    operator_id: str
    operator_identity: str
    designated_by_identity: str
    designated_at: str
    reason: str
    evidence_reference: Optional[str] = None
    active: bool
    suspended_at: Optional[str] = None
    suspension_reason: Optional[str] = None
    removed_at: Optional[str] = None
    removed_by_identity: Optional[str] = None
    removal_reason: Optional[str] = None


class OwnerDesignationListResponse(BaseModel):
    items: list[OwnerDesignationItem]
    total: int


class GovernanceAuditItem(BaseModel):
    id: str
    seq: int
    organization_id: Optional[str] = None
    actor_organization_id: Optional[str] = None
    action: str
    actor_operator_id: Optional[str] = None
    actor_identity: str
    target_type: str
    target_id: str
    target_operator_id: Optional[str] = None
    target_identity: Optional[str] = None
    reason: str
    previous_state: dict
    new_state: dict
    evidence: dict
    created_at: str


class GovernanceAuditListResponse(BaseModel):
    items: list[GovernanceAuditItem]
    total: int
    limit: int
    offset: int
