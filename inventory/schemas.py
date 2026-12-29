"""
backend/inventory/schemas.py

Pydantic schemas for Phase 3 shared inventory, allocation, work queues, needs
review, attribution summaries and feature-gated configuration.

SYSTEM_DESIGN.md §3 (Shared Inventory / Personal Work Queues, Phase 3).
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class Phase3ConfigResponse(BaseModel):
    inventory_allocation_enabled: bool = Field(..., description="Shared Inventory + allocation UI/API flag")
    work_queues_enabled: bool = Field(..., description="Dynamic personal work queues flag")
    continuous_allocation_enabled: bool = Field(..., description="Whether continuous allocation is enabled for this org")
    continuous_allocation_available: bool = Field(..., description="Master kill switch for continuous allocation")
    continuous_allocation_batch_size: int = Field(..., description="Default continuous allocation batch size")
    allocation_cap: int = Field(..., description="Default active unworked allocations per representative")
    retry_interval_minutes: int = Field(..., description="Canonical No Answer/Voicemail/Busy retry window")
    no_contact_attempt_cap: int = Field(..., description="Server-enforced unsuccessful attempt cap")


class InventoryConfigEnvelope(BaseModel):
    flags: dict[str, Any] = Field(default_factory=dict, description="Effective feature flags")
    config: Phase3ConfigResponse


class CampaignCounts(BaseModel):
    unique_total: int = 0
    available: int = 0
    unallocated_blocked: int = 0
    assigned_unworked_ready: int = 0
    assigned_unworked_blocked: int = 0
    assigned_worked: int = 0
    worked_unowned: int = 0
    needs_review: int = 0
    established_relationships: int = 0
    disqualified: int = 0
    restricted: int = 0


class CampaignSummary(BaseModel):
    id: str
    organization_id: Optional[str] = None
    name: str
    domain: Literal["agent", "buyer", "lead"]
    list_type: str
    campaign_role: str
    source_channel: Optional[str] = None
    market_city: Optional[str] = None
    market_state: Optional[str] = None
    is_directory: bool = False
    is_system: bool = False
    shared_allocation_enabled: bool = True
    archived_at: Optional[str] = None
    deleted_at: Optional[str] = None
    created_at: Optional[str] = None
    counts: CampaignCounts = Field(default_factory=CampaignCounts)


class CampaignListResponse(BaseModel):
    items: list[CampaignSummary] = Field(default_factory=list)
    total: int = 0


class InventoryContactRow(BaseModel):
    id: str
    name: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None
    city: Optional[str] = None
    state: Optional[str] = None
    status: Optional[str] = None
    acquisition_source: Optional[str] = None
    acquisition_method: Optional[str] = None
    owner_operator_id: Optional[str] = None
    owner_username: Optional[str] = None
    owner_name: Optional[str] = None
    original_campaign_list_id: Optional[str] = None
    created_at: Optional[str] = None
    first_outreach_completed_at: Optional[str] = None
    last_completed_outcome: Optional[str] = None
    no_contact_attempt_count: int = 0
    inventory_state: Optional[str] = None
    exclusion_reason: Optional[str] = None


class InventoryContactListResponse(BaseModel):
    campaign: CampaignSummary
    view: str
    items: list[InventoryContactRow] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    per_page: int = 50
    pages: int = 1


class AllocationRequest(BaseModel):
    domain: Literal["agent", "buyer", "lead"]
    campaign_id: str
    count: int = Field(1, ge=1, le=5000, description="Number of contacts to allocate")
    entity_id: Optional[str] = Field(None, description="Single selected contact for Pull & Dial")
    entity_ids: Optional[list[str]] = Field(
        None, max_length=500, description="Selected contacts to allocate as a subset"
    )
    target_operator_id: Optional[str] = Field(None, description="Manager/admin target representative; defaults to self")
    filters: dict[str, Any] = Field(default_factory=dict, description="Optional market/source/method filters")
    idempotency_key: Optional[str] = Field(None, max_length=160)
    cap_override: Optional[int] = Field(None, ge=1, le=5000, description="Manager/admin cap override")
    override_reason: Optional[str] = Field(None, max_length=300)
    continuous: bool = Field(False, description="Explicit bounded continuous-allocation pull for self")
    target_operator_ids: Optional[list[str]] = Field(
        None, description="Manager/admin balanced distribution across multiple representatives"
    )


class AllocationResponse(BaseModel):
    batch_id: str
    domain: str
    campaign_id: str
    requested_count: int
    allocated_count: int
    status: str
    contact_ids: list[str] = Field(default_factory=list)
    remaining_eligible: int = 0
    cap: int = 100
    active_unworked_before: int = 0
    cap_limited: bool = False
    cap_override_applied: bool = False
    idempotent_replay: bool = False


class ReturnUntouchedRequest(BaseModel):
    domain: Literal["agent", "buyer", "lead"]
    entity_ids: list[str] = Field(..., min_length=1, max_length=500)
    reason: Optional[str] = Field(None, max_length=300)


class ReturnUntouchedResponse(BaseModel):
    returned_count: int
    skipped: list[dict[str, str]] = Field(default_factory=list)


class ReviewResolveRequest(BaseModel):
    domain: Literal["agent", "buyer", "lead"]
    entity_ids: list[str] = Field(..., min_length=1, max_length=500)
    action: Literal["assign", "not_inventory"]
    target_operator_id: Optional[str] = None
    reason: Optional[str] = Field(None, max_length=300)


class ReviewResolveResponse(BaseModel):
    resolved_count: int
    skipped: list[dict[str, str]] = Field(default_factory=list)


class ReviewListResponse(BaseModel):
    items: list[InventoryContactRow] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    per_page: int = 50
    pages: int = 1


class CampaignArchiveRequest(BaseModel):
    reason: Optional[str] = Field(None, max_length=300)


class ReassignRequest(BaseModel):
    domain: Literal["agent", "buyer", "lead"]
    entity_ids: list[str] = Field(..., min_length=1, max_length=500)
    target_operator_id: str
    transfer_commitments: bool = True
    reason: Optional[str] = Field(None, max_length=300)


class ReturnForOperatorRequest(BaseModel):
    operator_id: str
    domain: Optional[Literal["agent", "buyer", "lead"]] = None
    reason: Optional[str] = Field(None, max_length=300)


class BalancedAllocationResponse(BaseModel):
    requested_count: int
    allocated_count: int
    batches: list[AllocationResponse] = Field(default_factory=list)
    targets: list[str] = Field(default_factory=list)
