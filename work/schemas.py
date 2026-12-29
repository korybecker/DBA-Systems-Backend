"""
backend/work/schemas.py

Pydantic schemas for Phase 3 personal work queues.
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class WorkSummaryResponse(BaseModel):
    domain: str
    operator_id: str
    operator_name: Optional[str] = None
    labels: dict[str, str] = Field(default_factory=dict)
    dialer_queues: dict[str, str] = Field(default_factory=dict)
    counts: dict[str, Any] = Field(default_factory=dict)
    retry_interval_minutes: int = 240
    attempt_cap: int = 2


class WorkItem(BaseModel):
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
    allocated_at: Optional[str] = None
    last_attempt_at: Optional[str] = None
    manual_call_again_at: Optional[str] = None
    parked_at: Optional[str] = None
    parked_note: Optional[str] = None
    parked_follow_up_at: Optional[str] = None
    queue: str
    queue_label: str
    available_to_dial: bool = False
    dialer_key: Optional[str] = None
    commitment_label: Optional[str] = None
    commitment_type: Optional[str] = None
    commitment_due_at: Optional[str] = None
    commitment_action_url: Optional[str] = None


class WorkListResponse(BaseModel):
    domain: str
    operator_id: str
    queue: str
    queue_label: str
    dialer_queue_key: Optional[str] = None
    items: list[WorkItem] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    per_page: int = 50
    pages: int = 1


class ParkRequest(BaseModel):
    note: Optional[str] = Field(None, max_length=500)
    follow_up_at: Optional[str] = Field(None, max_length=64)
