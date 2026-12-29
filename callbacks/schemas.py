"""
backend/callbacks/schemas.py

Request/response schemas for the Phase 2C callback operations domain
(REQUIREMENTS.md Phase 2C):
claim/assign/release, scheduling, attempts, resolution, dismissal, reopening,
contact association/creation, persistent phone classification, legacy review,
and forwarded-call handling review.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


AssignmentSource = Literal[
    "relationship_owner", "assigned_representative", "manual", "delegated", "queue", "system"
]
DismissalReason = Literal[
    "duplicate", "spam", "wrong_number", "vendor",
    "already_handled", "no_action_required", "other", "do_not_contact",
]
ClassificationValue = Literal["spam", "vendor", "wrong_number", "unrelated"]
ContactType = Literal["agent", "buyer", "lead"]
ResolutionChannel = Literal["call", "sms", "email", "internal", "in_person", "other", "manual"]


class AssignCallbackRequest(BaseModel):
    assigned_operator_id: str = Field(..., min_length=1, description="Target operator id")
    note: Optional[str] = Field(None, max_length=2000, description="Optional assignment note")
    source: Optional[AssignmentSource] = Field(None, description="Assignment source classification")


class ReleaseCallbackRequest(BaseModel):
    note: Optional[str] = Field(None, max_length=2000, description="Reason or handoff note")


class ScheduleCallbackRequest(BaseModel):
    scheduled_for: str = Field(
        ..., description="Timezone-aware ISO-8601 UTC/offset deadline for the callback"
    )
    timezone: str = Field(
        ..., min_length=1, max_length=80,
        description="IANA timezone used for the linked event's local wall-clock display time",
    )
    event_id: Optional[str] = Field(
        None, description="Existing compatible pending non-recurring event to link"
    )
    notes: Optional[str] = Field(None, max_length=4000, description="Follow-up event notes")
    assigned_operator_id: Optional[str] = Field(
        None, description="Optional assignee when scheduling an unassigned callback"
    )
    successful_contact: bool = Field(
        False, description="Employee confirms successful human contact occurred before scheduling next"
    )
    successful_contact_call_sid: Optional[str] = Field(
        None,
        description="Optional supporting call SID/id used to validate successful human contact evidence",
    )

    @field_validator("scheduled_for", "timezone", mode="before")
    @classmethod
    def _strip(cls, value):
        return value.strip() if isinstance(value, str) else value


class RescheduleCallbackRequest(ScheduleCallbackRequest):
    event_id: Optional[str] = None


class AddNoteRequest(BaseModel):
    body: str = Field(..., min_length=1, max_length=4000, description="Internal callback note")
    body_format: Literal["plain"] = "plain"


class ResolveCallbackRequest(BaseModel):
    reason: Optional[str] = Field(None, max_length=1000, description="Resolution summary/reason")
    note: Optional[str] = Field(None, max_length=2000, description="Optional internal note")
    channel: ResolutionChannel = Field("manual", description="Channel used to resolve")
    source_type: Optional[Literal["call_log", "sms_message"]] = Field(
        None, description="Supporting communication source type"
    )
    source_id: Optional[str] = Field(
        None, description="Supporting call log id/call SID or SMS message id"
    )
    successful_contact: bool = Field(
        False, description="Employee confirms a human conversation occurred"
    )

    @model_validator(mode="after")
    def _source_pair(self):
        if bool(self.source_type) != bool(self.source_id):
            raise ValueError("source_type and source_id must be supplied together")
        return self


class DismissCallbackRequest(BaseModel):
    reason: DismissalReason = Field(..., description="Dismissal reason")
    notes: Optional[str] = Field(None, max_length=2000, description="Required when reason is other")

    @model_validator(mode="after")
    def _other_requires_notes(self):
        if self.reason == "other" and not (self.notes or "").strip():
            raise ValueError("notes are required when dismissal reason is 'other'")
        return self


class ReopenCallbackRequest(BaseModel):
    reason: Optional[str] = Field(None, max_length=1000, description="Reason for reopening")
    note: Optional[str] = Field(None, max_length=2000, description="Optional internal note")


class KeepOutstandingRequest(BaseModel):
    call_sid: Optional[str] = Field(None, max_length=128, description="Linked provider call SID")
    successful_contact: bool = Field(
        False, description="Employee confirms successful human contact occurred"
    )
    note: Optional[str] = Field(None, max_length=2000, description="Optional internal note")


class AssociateContactRequest(BaseModel):
    contact_type: ContactType = Field(..., description="Existing contact type")
    contact_id: str = Field(..., min_length=1, description="Existing contact id")
    persist_phone_association: bool = Field(
        False, description="Also save a persistent manual phone-number association for future calls"
    )
    label: Optional[str] = Field(None, max_length=120, description="Label for persistent association")
    confirm_correction: bool = Field(
        False, description="Required when correcting an existing confirmed contact association"
    )
    remove_previous_phone_association: bool = Field(
        False,
        description="When correcting, also remove the previous contact's manual phone association",
    )


class ClassifyPhoneRequest(BaseModel):
    classification: ClassificationValue = Field(..., description="Persistent phone classification")
    notes: Optional[str] = Field(None, max_length=2000, description="Audit notes")
    confirm: bool = Field(False, description="Explicit confirmation for a persistent classification")
    persist: bool = Field(
        True, description="For 'unrelated', whether to persist the classification for future calls"
    )
    dismiss_current: bool = Field(
        False, description="Also dismiss the current callback with the matching dismissal reason"
    )

    @model_validator(mode="after")
    def _requires_confirm(self):
        if self.persist and not self.confirm:
            raise ValueError("Explicit confirmation is required for persistent classification")
        return self


class ClearClassificationRequest(BaseModel):
    classification: ClassificationValue = Field(..., description="Classification to clear")
    notes: Optional[str] = Field(None, max_length=2000, description="Reason for correction")
    contact_type: Optional[ContactType] = Field(None, description="Entity scope when clearing")
    contact_id: Optional[str] = Field(None, description="Entity id when clearing")


class CreateContactFromCallbackRequest(BaseModel):
    contact_type: ContactType = Field(..., description="Type of contact to create")
    full_name: Optional[str] = Field(None, max_length=200, description="Contact name")
    email: Optional[str] = Field(None, max_length=254, description="Optional email")
    # Seller lead fields
    address: Optional[str] = Field(None, max_length=500, description="Property address (lead)")
    lead_source: Optional[str] = Field(None, max_length=80, description="Lead source override")
    # Agent fields
    brokerage: Optional[str] = Field(None, max_length=200, description="Agent brokerage")
    # Buyer fields
    is_nationwide: bool = Field(False, description="Nationwide buyer (no specific market required)")
    markets: list[dict] = Field(default_factory=list, description="Buyer markets")
    confirm_duplicate: bool = Field(
        False, description="Proceed even when another contact already uses this phone"
    )

    @model_validator(mode="after")
    def _required_fields(self):
        if self.contact_type == "lead" and not (self.address or "").strip():
            raise ValueError("address is required to create a seller lead")
        if self.contact_type in ("agent", "buyer") and not (self.full_name or "").strip():
            raise ValueError("full_name is required")
        if self.contact_type == "buyer" and not self.is_nationwide and not self.markets:
            raise ValueError("At least one market is required unless the buyer is nationwide")
        return self


class ForwardedCallReviewRequest(BaseModel):
    action: Literal["confirm_handling", "create_callback"] = Field(
        ..., description="Review action for an unconfirmed forwarded inbound call"
    )
    notes: Optional[str] = Field(None, max_length=2000, description="Review notes")


class LegacyReviewActionRequest(BaseModel):
    action: Literal["convert", "dismiss"] = Field(..., description="Legacy review resolution")
    contact_type: Optional[ContactType] = Field(None, description="Contact type override")
    contact_id: Optional[str] = Field(None, description="Existing contact id to associate")
    notes: Optional[str] = Field(None, max_length=2000, description="Review notes")


class PageEnvelope(BaseModel):
    items: list[dict] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    per_page: int = 25
    pages: int = 0


class CallbackListResponse(PageEnvelope):
    pass


class CallbackSummaryResponse(BaseModel):
    badge: int = 0
    personal: int = 0
    unassigned: int = 0
    scheduled: int = 0
    overdue: int = 0
    restricted: int = 0
    needs_callback: int = 0
    actionable: int = 0
    open_total: int = 0


class CallbackDetailResponse(BaseModel):
    obligation: dict = Field(default_factory=dict)
    calls: list[dict] = Field(default_factory=list)
    notes: list[dict] = Field(default_factory=list)
    candidates: list[dict] = Field(default_factory=list)
    merged: Optional[bool] = None
    merged_from_obligation_id: Optional[str] = None
    merged_into_obligation_id: Optional[str] = None
    reopened_obligation_id: Optional[str] = None
    created_contact: Optional[dict] = None


class TimelineResponse(BaseModel):
    sources: list[dict] = Field(default_factory=list)
    events: list[dict] = Field(default_factory=list)
    notes: list[dict] = Field(default_factory=list)
    merged_obligation_ids: list[str] = Field(default_factory=list)


class NoteResponse(BaseModel):
    note: dict = Field(default_factory=dict)


class PrepareCallResponse(BaseModel):
    obligation: dict = Field(default_factory=dict)
    phone: str = ""
    reservation_id: str = ""
    reservation_expires_at: str = ""
    assigned_operator_id: str = ""
    callback_obligation_id: str = ""


class ReleaseReservationResponse(BaseModel):
    released: bool = True


class ForwardedReviewResponse(BaseModel):
    status: str = ""
    call_id: str = ""
    obligation_id: Optional[str] = None
    created: Optional[bool] = None
    obligation: Optional[dict] = None


class LegacyReviewListResponse(PageEnvelope):
    pass


class LegacyReviewResolutionResponse(BaseModel):
    status: str = ""
    review_id: str = ""
    obligation_id: Optional[str] = None
    action: str = ""
    merged: Optional[bool] = None


class OpenCallbackMatchResponse(BaseModel):
    match: Optional[dict] = None


class ReleaseStaleReservationRequest(BaseModel):
    notes: str = Field(..., min_length=1, max_length=2000, description="Audit reason for releasing a stale reservation")


class ReservationListResponse(BaseModel):
    items: list[dict] = Field(default_factory=list)
    total: int = 0


class ReservationReleaseDetailResponse(BaseModel):
    released: bool = True
    reservation: dict = Field(default_factory=dict)


class CallbackWorkflowConfigResponse(BaseModel):
    enabled: bool = Field(..., description="Effective callback workflow activation state")
    priority_ring_seconds: int = Field(..., description="Stage 1 preferred representative ring timeout")
    pool_ring_seconds: int = Field(..., description="Stage 2 fallback pool ring timeout")
    overdue_grace_minutes: int = Field(..., description="Overdue notification grace period")
    overdue_worker_enabled: bool = Field(..., description="Whether the in-process overdue worker is enabled")

