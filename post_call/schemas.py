"""
backend/post_call/schemas.py

Request/response contracts for the Phase 2D unified post-call workflow:
coordinated outcome submission, explicit next-action payloads, correction
requests, and post-call context data for all call surfaces.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, Optional, Union

from pydantic import BaseModel, Field, field_validator, model_validator

from calls.constants import CALL_OUTCOMES

PostCallOutcome = Literal[
    "no_answer",
    "voicemail",
    "busy",
    "failed",
    "wrong_number",
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
]

EventPurpose = Literal["follow_up", "appointment", "callback"]
CallbackResolutionChoice = Literal[
    "resolve", "keep_outstanding", "schedule_next", "dismiss"
]
PostCallContactType = Literal["agent", "buyer", "lead"]


def _clean(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _validate_iso(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None:
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an ISO-8601 datetime") from exc
    return raw


class ScheduleEventAction(BaseModel):
    type: Literal["schedule_event"] = "schedule_event"
    purpose: EventPurpose = Field(
        "follow_up",
        description="follow_up task, mutually agreed appointment, or callback",
    )
    event_time: str = Field(..., description="ISO-8601 scheduled time")
    assigned_operator_id: Optional[str] = Field(
        None, description="Employee assigned to conduct the follow-up/appointment"
    )
    notes: Optional[str] = Field(None, max_length=4000)

    @field_validator("event_time")
    @classmethod
    def _valid_time(cls, value: str) -> str:
        return _validate_iso(value, "event_time") or ""

    @field_validator("notes", mode="before")
    @classmethod
    def _strip_notes(cls, value):
        return _clean(value)


class RelationshipUpdateAction(BaseModel):
    type: Literal["relationship_update"] = "relationship_update"
    contact_type: Optional[Literal["agent", "buyer"]] = Field(
        None, description="Optional assertion; must match the call's contact type"
    )
    status: str = Field(..., min_length=1, description="Canonical relationship status")
    reason: Optional[str] = Field(None, max_length=200)
    notes: Optional[str] = Field(None, max_length=2000)

    @field_validator("status", "reason", "notes", mode="before")
    @classmethod
    def _strip(cls, value):
        return _clean(value)


class AssignRepresentativeAction(BaseModel):
    type: Literal["assign_representative"] = "assign_representative"
    operator_id: Optional[str] = Field(
        None, description="Target active employee id; null clears assignment when allowed"
    )

    @field_validator("operator_id", mode="before")
    @classmethod
    def _strip_operator(cls, value):
        return _clean(value)


class CallbackResolutionAction(BaseModel):
    type: Literal["callback_resolution"] = "callback_resolution"
    obligation_id: Optional[str] = Field(
        None, description="Outstanding callback obligation; auto-matched when omitted"
    )
    resolution: CallbackResolutionChoice
    scheduled_for: Optional[str] = Field(
        None, description="Required for schedule_next"
    )
    timezone: Optional[str] = Field(None, max_length=80)
    assigned_operator_id: Optional[str] = None
    notes: Optional[str] = Field(None, max_length=4000)
    dismissal_reason: Literal[
        "duplicate", "spam", "wrong_number", "vendor",
        "already_handled", "no_action_required", "other",
    ] = "already_handled"

    @field_validator("scheduled_for")
    @classmethod
    def _valid_schedule(cls, value: Optional[str]) -> Optional[str]:
        return _validate_iso(value, "scheduled_for")

    @model_validator(mode="after")
    def _required_schedule(self) -> "CallbackResolutionAction":
        if self.resolution == "schedule_next" and not self.scheduled_for:
            raise ValueError("scheduled_for is required when scheduling the next callback")
        if self.resolution == "dismiss" and self.dismissal_reason == "other" and not (
            self.notes or ""
        ).strip():
            raise ValueError("notes are required when dismissal reason is 'other'")
        return self


class DoNotContactAction(BaseModel):
    type: Literal["do_not_contact"] = "do_not_contact"
    confirmed: bool = Field(
        False, description="Employee confirmed the suppression consequences"
    )
    reason: Optional[str] = Field(None, max_length=200)

    @model_validator(mode="after")
    def _must_confirm(self) -> "DoNotContactAction":
        if not self.confirmed:
            raise ValueError("Explicit confirmation is required to apply Do Not Contact")
        return self


class AssociateContactAction(BaseModel):
    type: Literal["associate_contact"] = "associate_contact"
    contact_type: PostCallContactType
    contact_id: str = Field(..., min_length=1)


class CreateContactAction(BaseModel):
    type: Literal["create_contact"] = "create_contact"
    contact_type: PostCallContactType
    full_name: Optional[str] = Field(None, max_length=200)
    email: Optional[str] = Field(None, max_length=254)
    address: Optional[str] = Field(None, max_length=500)
    brokerage: Optional[str] = Field(None, max_length=200)
    lead_source: Optional[str] = Field(None, max_length=80)
    is_nationwide: bool = False
    markets: list[dict[str, Any]] = Field(default_factory=list)
    confirm_duplicate: bool = False

    @model_validator(mode="after")
    def _required_fields(self) -> "CreateContactAction":
        if self.contact_type == "lead" and not (self.address or "").strip():
            raise ValueError("address is required to create a seller lead")
        if self.contact_type in ("agent", "buyer") and not (self.full_name or "").strip():
            raise ValueError("full_name is required")
        if self.contact_type == "buyer" and not self.is_nationwide and not self.markets:
            raise ValueError("At least one market is required unless the buyer is nationwide")
        return self


class ClassifyPhoneAction(BaseModel):
    type: Literal["classify_phone"] = "classify_phone"
    classification: Literal["spam", "vendor", "wrong_number", "unrelated"]
    notes: Optional[str] = Field(None, max_length=2000)
    confirmed: bool = Field(
        True, description="Employee confirmed the persistent classification"
    )
    persist: bool = True

    @model_validator(mode="after")
    def _requires_confirm(self) -> "ClassifyPhoneAction":
        if self.persist and not self.confirmed:
            raise ValueError("Explicit confirmation is required for persistent classification")
        return self


PostCallAction = Annotated[
    Union[
        ScheduleEventAction,
        RelationshipUpdateAction,
        AssignRepresentativeAction,
        CallbackResolutionAction,
        DoNotContactAction,
        AssociateContactAction,
        CreateContactAction,
        ClassifyPhoneAction,
    ],
    Field(discriminator="type"),
]


class PostCallOutcomeSubmitRequest(BaseModel):
    call_id: Optional[str] = Field(None, description="call_logs.id when known")
    call_sid: Optional[str] = Field(None, description="Provider/browser call SID when known")
    business_outcome: PostCallOutcome
    meaningful_confirmed: bool = Field(
        False,
        description=(
            "Explicit substantive-conversation confirmation for Requested Callback or "
            "Not Interested outcomes only"
        ),
    )
    note: Optional[str] = Field(None, max_length=4000)
    # Optional scheduling for a newly created Requested Callback obligation
    # (used when no outstanding callback obligation exists yet).
    requested_callback_scheduled_for: Optional[str] = Field(None)
    requested_callback_timezone: Optional[str] = Field(None, max_length=80)
    requested_callback_assignee_id: Optional[str] = Field(None)
    actions: list[PostCallAction] = Field(default_factory=list)

    @field_validator("call_id", "call_sid", "note", mode="before")
    @classmethod
    def _strip(cls, value):
        return _clean(value)

    @field_validator("requested_callback_scheduled_for")
    @classmethod
    def _valid_requested_callback_time(cls, value: Optional[str]) -> Optional[str]:
        return _validate_iso(value, "requested_callback_scheduled_for")

    @field_validator("requested_callback_timezone", "requested_callback_assignee_id", mode="before")
    @classmethod
    def _strip_requested(cls, value):
        return _clean(value)

    @model_validator(mode="after")
    def _identity_and_duplicates(self) -> "PostCallOutcomeSubmitRequest":
        if not self.call_id and not self.call_sid:
            raise ValueError("Either call_id or call_sid is required")
        if self.business_outcome not in CALL_OUTCOMES:
            raise ValueError("Unsupported business outcome")
        seen_dnc = False
        for action in self.actions:
            if isinstance(action, DoNotContactAction):
                if seen_dnc:
                    raise ValueError("Only one do_not_contact action is allowed")
                seen_dnc = True
        return self


class PostCallOutcomeCorrectionRequest(BaseModel):
    business_outcome: PostCallOutcome
    reason: str = Field(..., min_length=1, max_length=1000)
    meaningful_confirmed: Optional[bool] = Field(
        None,
        description=(
            "Optional meaningful flag override; when omitted the correction rules "
            "recompute the default for the new outcome"
        ),
    )
    # Correction side effects reuse the submission action vocabulary where
    # applicable: Do Not Contact requires an explicit confirmed action; the
    # Requested Callback correction accepts optional scheduling/assignee fields.
    actions: list[PostCallAction] = Field(default_factory=list)
    requested_callback_scheduled_for: Optional[str] = Field(None)
    requested_callback_timezone: Optional[str] = Field(None, max_length=80)
    requested_callback_assignee_id: Optional[str] = Field(None)
    note: Optional[str] = Field(None, max_length=4000)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value):
        cleaned = _clean(value if isinstance(value, str) else None)
        if not cleaned:
            raise ValueError("A correction reason is required")
        return cleaned

    @field_validator("requested_callback_scheduled_for")
    @classmethod
    def _valid_correction_callback_time(cls, value: Optional[str]) -> Optional[str]:
        return _validate_iso(value, "requested_callback_scheduled_for")

    @field_validator(
        "requested_callback_timezone", "requested_callback_assignee_id", "note",
        mode="before",
    )
    @classmethod
    def _strip_correction_optional(cls, value):
        return _clean(value)

    @model_validator(mode="after")
    def _validate_correction_side_effects(self) -> "PostCallOutcomeCorrectionRequest":
        dnc_actions = [a for a in self.actions if isinstance(a, DoNotContactAction)]
        other_actions = [a for a in self.actions if not isinstance(a, DoNotContactAction)]
        if other_actions:
            raise ValueError(
                "Corrections only support the Do Not Contact action; existing "
                "obligations cannot be resolved/dismissed through a correction"
            )
        if self.business_outcome == "do_not_contact":
            if len(dnc_actions) != 1:
                raise ValueError(
                    "Explicit Do Not Contact confirmation is required when correcting "
                    "an outcome to Do Not Contact"
                )
        elif dnc_actions:
            raise ValueError(
                "The Do Not Contact action is only valid when correcting the outcome "
                "to Do Not Contact"
            )
        if self.business_outcome != "requested_callback" and any(
            value is not None
            for value in (
                self.requested_callback_scheduled_for,
                self.requested_callback_timezone,
                self.requested_callback_assignee_id,
            )
        ):
            raise ValueError(
                "Requested callback scheduling fields are only valid when correcting "
                "the outcome to Requested Callback"
            )
        return self


class PostCallActionResults(BaseModel):
    note_ids: list[str] = Field(default_factory=list)
    event_ids: list[str] = Field(default_factory=list)
    relationship_change: Optional[dict[str, Any]] = None
    lead_assigned_operator_id: Optional[str] = None
    callback_obligation_id: Optional[str] = None
    callback_obligation_state: Optional[str] = None
    callback_resolution: Optional[str] = None
    callback_event_id: Optional[str] = None
    suppression_id: Optional[str] = None
    dismissed_obligation_ids: list[str] = Field(default_factory=list)
    associated_contact: Optional[dict[str, Any]] = None
    created_contact: Optional[dict[str, Any]] = None
    classification_id: Optional[str] = None


class PostCallOutcomeResponse(BaseModel):
    call_id: str
    call_sid: Optional[str] = None
    previous_outcome: Optional[str] = None
    business_outcome: str
    business_outcome_label: str
    business_outcome_source: str = "employee"
    outcome_state: str = "recorded"
    outcome_recorded_at: Optional[str] = None
    outcome_recorded_by_operator_id: Optional[str] = None
    meaningful_interaction: bool = False
    meaningful_interaction_id: Optional[str] = None
    meaningful_created: bool = False
    idempotent_replay: bool = False
    actions: PostCallActionResults = Field(default_factory=PostCallActionResults)
    warnings: list[str] = Field(default_factory=list)
    correction_reason: Optional[str] = None


class PostCallContextResponse(BaseModel):
    call_id: str
    call_sid: Optional[str] = None
    direction: Literal["inbound", "outbound"]
    call_context: str = "direct"
    contact_type: Optional[Literal["agent", "buyer", "lead"]] = None
    contact_id: Optional[str] = None
    contact_name: str
    contact_phone: Optional[str] = None
    contact_phone_key: Optional[str] = None
    relationship_status: Optional[str] = None
    relationship_owner_id: Optional[str] = None
    relationship_owner_name: Optional[str] = None
    is_unknown: bool = False
    lead_kanban_stage: Optional[str] = None
    lead_assigned_representative_id: Optional[str] = None
    business_outcome: Optional[str] = None
    business_outcome_source: Optional[str] = None
    outcome_state: str = "not_required"
    outcome_recorded_at: Optional[str] = None
    outcome_recorded_by_operator_id: Optional[str] = None
    can_record_outcome: bool = False
    can_correct_outcome: bool = False
    meaningful_interaction: bool = False
    open_obligation: Optional[dict[str, Any]] = None
    candidates: list[dict[str, Any]] = Field(default_factory=list)
    allowed_outcomes: list[dict[str, Any]] = Field(default_factory=list)
    guidance: dict[str, str] = Field(default_factory=dict)


class OutstandingOutcomeItem(BaseModel):
    call_id: str
    call_sid: Optional[str] = None
    direction: Literal["inbound", "outbound"]
    created_at: str
    contact_type: Optional[Literal["agent", "buyer", "lead"]] = None
    contact_id: Optional[str] = None
    contact_name: str
    contact_phone: Optional[str] = None
    call_context: str = "direct"
    employee_name: Optional[str] = None
    open_obligation_id: Optional[str] = None


class OutstandingOutcomesResponse(BaseModel):
    items: list[OutstandingOutcomeItem] = Field(default_factory=list)
    total: int = 0
