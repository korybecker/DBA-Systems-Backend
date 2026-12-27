"""
backend/calls/schemas.py

Typed API contracts for the Phase 2B centralized Calls workspace.
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class CallItem(BaseModel):
    id: str
    direction: Literal["inbound", "outbound"]
    created_at: str
    duration: int = 0
    contact_type: Optional[Literal["agent", "buyer", "lead"]] = None
    contact_type_label: str
    contact_id: Optional[str] = None
    contact_name: str
    contact_phone: Optional[str] = None
    contact_phone_key: Optional[str] = None
    is_unknown: bool = False
    relationship_status: Optional[str] = None
    relationship_owner_id: Optional[str] = None
    relationship_owner_name: Optional[str] = None
    employee_id: Optional[str] = None
    employee_name: Optional[str] = None
    initiated_by_operator_id: Optional[str] = None
    answered_by_operator_id: Optional[str] = None
    business_outcome: Optional[str] = None
    business_outcome_label: Optional[str] = None
    business_outcome_source: Optional[str] = None
    outcome_state: str = "not_required"
    outcome_recorded_at: Optional[str] = None
    outcome_recorded_by_operator_id: Optional[str] = None
    outcome_recorded_by_name: Optional[str] = None
    call_context: str = "direct"
    can_record_outcome: bool = False
    can_correct_outcome: bool = False
    result_code: str
    result_label: str
    legacy_disposition: Optional[str] = None
    provider_status: Optional[str] = None
    meaningful_interaction: bool = False
    recording_available: bool = False
    recording_authorized: bool = False
    recording_sid: Optional[str] = None
    contact_context_restricted: bool = False
    open_obligation_id: Optional[str] = None
    open_obligation_state: Optional[str] = None
    is_missed: bool = False


class CallListResponse(BaseModel):
    items: list[CallItem]
    total: int
    page: int
    per_page: int
    pages: int
    outcome_required_count: int = 0


class CallCandidate(BaseModel):
    entity_type: Literal["agent", "buyer", "lead"]
    entity_id: str
    context_key: str
    name: Optional[str] = None
    phone: Optional[str] = None
    match_sources: list[str]
    relationship_status: Optional[str] = None
    owner_operator_id: Optional[str] = None
    do_not_contact: bool = False


class CallContactContext(BaseModel):
    contact_type: Optional[Literal["agent", "buyer", "lead"]] = None
    contact_id: Optional[str] = None
    name: str
    phone: Optional[str] = None
    phone_key: Optional[str] = None
    relationship_status: Optional[str] = None
    relationship_owner_id: Optional[str] = None
    relationship_owner_name: Optional[str] = None
    is_unknown: bool = False
    restricted: bool = False
    resolution: str = "unmatched"
    shared_line: bool = False
    candidates: list[CallCandidate] = Field(default_factory=list)


class CallObligationSummary(BaseModel):
    id: str
    kind: Literal["callback", "message_response"]
    state: str
    origin: str
    phone_key: str
    context_key: str
    contact_type: Optional[str] = None
    contact_id: Optional[str] = None
    source_count: int = 0
    first_source_at: Optional[str] = None
    last_source_at: Optional[str] = None
    first_required_attention_at: str
    last_activity_at: Optional[str] = None
    attempt_count: int = 0
    last_attempt_at: Optional[str] = None
    assigned_operator_id: Optional[str] = None
    assigned_operator_name: Optional[str] = None
    assignment_source: Optional[str] = None
    scheduled_event_id: Optional[str] = None
    scheduled_for: Optional[str] = None
    is_overdue: bool = False
    resolved_at: Optional[str] = None
    resolved_by_operator_id: Optional[str] = None
    resolution_reason: Optional[str] = None
    dismissed_at: Optional[str] = None
    dismissal_reason: Optional[str] = None
    dismissal_notes: Optional[str] = None
    legacy_source_list_id: Optional[str] = None


class CallNoteItem(BaseModel):
    id: str
    body: str
    author_operator_id: Optional[str] = None
    author_name: Optional[str] = None
    created_at: str


class RecentMessageItem(BaseModel):
    id: str
    conversation_id: str
    direction: Literal["inbound", "outbound"]
    body: Optional[str] = None
    created_at: str


class CallDetail(BaseModel):
    call: CallItem
    contact: CallContactContext
    notes: list[CallNoteItem] = Field(default_factory=list)
    obligations: list[CallObligationSummary] = Field(default_factory=list)
    recent_calls: list[CallItem] = Field(default_factory=list)
    recent_messages: list[RecentMessageItem] = Field(default_factory=list)
    associated_context: dict[str, Any] = Field(default_factory=dict)
    linked_actions: dict[str, Any] = Field(default_factory=dict)


class NeedsCallbackItem(BaseModel):
    id: str
    state: str
    origin: str
    phone_key: str
    contact_phone: Optional[str] = None
    contact_type: Optional[Literal["agent", "buyer", "lead"]] = None
    contact_type_label: str
    contact_id: Optional[str] = None
    contact_name: str
    context_key: str
    source_count: int = 0
    first_missed_at: Optional[str] = None
    last_missed_at: Optional[str] = None
    first_required_attention_at: str
    last_activity_at: Optional[str] = None
    attempt_count: int = 0
    last_attempt_at: Optional[str] = None
    assigned_operator_id: Optional[str] = None
    assigned_operator_name: Optional[str] = None
    assignment_source: Optional[str] = None
    relationship_owner_id: Optional[str] = None
    relationship_owner_name: Optional[str] = None
    relationship_status: Optional[str] = None
    scheduled_event_id: Optional[str] = None
    scheduled_for: Optional[str] = None
    is_overdue: bool = False
    legacy_source_list_id: Optional[str] = None


class NeedsCallbackResponse(BaseModel):
    items: list[NeedsCallbackItem]
    total: int
    page: int
    per_page: int
    pages: int


class ObligationDetail(BaseModel):
    obligation: NeedsCallbackItem
    calls: list[CallItem] = Field(default_factory=list)
    notes: list[CallNoteItem] = Field(default_factory=list)


class CallFilterOptions(BaseModel):
    operators: list[dict[str, Any]] = Field(default_factory=list)
    campaigns: list[dict[str, Any]] = Field(default_factory=list)
    markets: list[str] = Field(default_factory=list)
    contact_types: list[dict[str, str]] = Field(default_factory=list)
    outcomes: list[dict[str, str]] = Field(default_factory=list)
    resolution_statuses: list[str] = Field(default_factory=list)
    relationship_statuses: list[str] = Field(default_factory=list)
    directions: list[str] = Field(default_factory=list)
