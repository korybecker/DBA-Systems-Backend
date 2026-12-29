"""
backend/inventory/schemas.py

Pydantic schemas for Phase 3 shared inventory, allocation, work queues, needs
review, attribution summaries and feature-gated configuration.

SYSTEM_DESIGN.md §3 (Shared Inventory / Personal Work Queues, Phase 3).
"""

from __future__ import annotations

from typing import Any, Optional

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
