"""
backend/admin/schemas.py

Pydantic V2 models for the admin team-management endpoints.
"""

from __future__ import annotations

import re
from typing import Optional

from pydantic import BaseModel, Field, field_validator

from core.models import (
    MAX_FACEBOOK_LEAD_SMS_NUMBERS,
    MAX_VOICEMAIL_TTS_MESSAGE_LENGTH,
)
from core.validation import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    validate_password_strength,
)

# A Meta lead SMS alert number: 10–15 digits after punctuation is stripped, so
# US local, US 1-prefixed, and E.164 international forms are all accepted.
_PHONE_DIGITS_RE = re.compile(r"\D")


def _normalize_sms_numbers(numbers: list[str]) -> list[str]:
    """Trim, validate, and de-duplicate alert numbers (order preserved)."""
    cleaned: list[str] = []
    for raw in numbers:
        number = str(raw).strip()
        if not number:
            continue
        digits = _PHONE_DIGITS_RE.sub("", number)
        if not 10 <= len(digits) <= 15:
            raise ValueError(f"Invalid phone number: {raw}")
        if number not in cleaned:
            cleaned.append(number)
    if len(cleaned) > MAX_FACEBOOK_LEAD_SMS_NUMBERS:
        raise ValueError(
            f"A maximum of {MAX_FACEBOOK_LEAD_SMS_NUMBERS} alert numbers is allowed."
        )
    return cleaned


# Role vocabulary is canonical in core/deps.py (VALID_ROLES mirrors the DB
# CHECK + frontend role types).


class EmployeeCreateRequest(BaseModel):
    """Request body for POST /api/admin/team."""
    first_name: str = Field(..., min_length=1, max_length=100)
    last_name: str = Field(..., min_length=1, max_length=100)
    email: str = Field(..., min_length=3, max_length=320)
    password: str = Field(
        ...,
        min_length=MIN_PASSWORD_LENGTH,
        max_length=MAX_PASSWORD_LENGTH,
        description="8–64 chars, at least one letter and one number",
    )

    @field_validator("password")
    @classmethod
    def _password_strength(cls, v: str) -> str:
        return validate_password_strength(v)
    role: str = Field(default="employee", description="admin, manager, or employee")
    prospect_dialer_access: bool = True
    agent_dialer_access: bool = True
    buyer_dialer_access: bool = Field(
        default=False,
        description=(
            "Independent buyer/disposition scope. New accounts start without "
            "buyer access unless explicitly enabled (Task 0.8)."
        ),
    )
    manager_id: Optional[str] = Field(
        default=None,
        description=(
            "Optional manager for employee accounts: must reference an active "
            "operator with the manager or admin role in the same organization."
        ),
    )
    can_send_draft_offers: bool = Field(
        default=False,
        description="Explicit employee capability to dispatch draft offer emails (external send).",
    )
    can_send_official_offers: bool = Field(
        default=False,
        description="Explicit employee capability to dispatch official Documenso offer envelopes.",
    )
    can_manage_dispositions: bool = Field(default=False)
    can_prepare_buyer_marketing: bool = Field(default=False)
    can_approve_buyer_marketing: bool = Field(default=False)
    can_coordinate_transactions: bool = Field(default=False)
    program_ids: list[str] = Field(
        default_factory=list,
        description=(
            "DBA Academy training programs to enroll the new employee in. "
            "New non-admin employee accounts are always enrolled in mandatory "
            "training; an empty list leaves them awaiting curriculum assignment."
        ),
    )
    # Phase 1 departmental affiliation + operational responsibilities
    # (descriptive metadata; never changes authorization). New operators
    # require a primary department, either directly or via a preset.
    primary_department: Optional[str] = Field(
        default=None,
        description=(
            "Primary department id (acquisitions, dispositions, "
            "transaction_coordination, administration). Required for new "
            "operators unless a responsibility_preset supplies a default."
        ),
    )
    additional_departments: list[str] = Field(
        default_factory=list,
        description="Additional department memberships (multi-department employees).",
    )
    responsibility_preset: Optional[str] = Field(
        default=None,
        description=(
            "Optional built-in preset id expanded into responsibility rows; "
            "explicit responsibilities override the preset expansion."
        ),
    )
    responsibilities: Optional[list[str]] = Field(
        default=None,
        description=(
            "Explicit responsibility ids. Omit to use the preset expansion "
            "(or none when no preset is selected); [] explicitly clears them."
        ),
    )


class EmployeeUpdateRequest(BaseModel):
    """Request body for PATCH /api/admin/team/{employee_id}."""
    is_active: Optional[bool] = None
    return_untouched_allocations: bool = Field(
        default=False,
        description="On deactivation: return genuinely untouched allocations to Shared Inventory",
    )
    role: Optional[str] = None
    prospect_dialer_access: Optional[bool] = None
    agent_dialer_access: Optional[bool] = None
    buyer_dialer_access: Optional[bool] = Field(
        default=None,
        description="Independent buyer/disposition scope (admins bypass).",
    )
    receives_inbound_calls: Optional[bool] = Field(
        default=None,
        description="Whether this operator is rung by inbound calls and counted "
                    "as 'online' for offline call forwarding. Set false for "
                    "accounts (e.g. an app/ops admin) that should not receive "
                    "inbound calls or block the forward.",
    )
    # manager_id follows clear-vs-ignore PATCH semantics: omitted = unchanged,
    # explicit null = clear the assignment (see model_dump(exclude_unset=True)
    # in the router).
    manager_id: Optional[str] = None
    can_send_draft_offers: Optional[bool] = Field(
        default=None,
        description="Explicit employee capability to dispatch draft offer emails.",
    )
    can_send_official_offers: Optional[bool] = Field(
        default=None,
        description="Explicit employee capability to dispatch official offer envelopes.",
    )
    can_manage_dispositions: Optional[bool] = None
    can_prepare_buyer_marketing: Optional[bool] = None
    can_approve_buyer_marketing: Optional[bool] = None
    can_coordinate_transactions: Optional[bool] = None
    program_ids: Optional[list[str]] = Field(
        default=None,
        description=(
            "Optional replacement list of assigned DBA Academy programs. "
            "Omit to leave enrollments untouched."
        ),
    )
    training_required: Optional[bool] = Field(
        default=None,
        description=(
            "Whether mandatory DBA Academy training is required for this account."
        ),
    )
    require_requalification: Optional[bool] = Field(
        default=None,
        description=(
            "When true, deliberately requires requalification (new cycle) while "
            "preserving prior results in history."
        ),
    )
    # Phase 1 departmental affiliation + responsibilities (admin-editable).
    primary_department: Optional[str] = Field(
        default=None,
        description=(
            "Primary department id. Omit to leave unchanged; explicit null "
            "clears the affiliation configuration for the operator."
        ),
    )
    additional_departments: Optional[list[str]] = Field(
        default=None,
        description="Replacement list of additional departments (omit to leave unchanged).",
    )
    responsibility_preset: Optional[str] = Field(
        default=None,
        description=(
            "Apply a built-in preset. Replacing existing customized "
            "responsibilities requires confirm_preset_change=true."
        ),
    )
    responsibilities: Optional[list[str]] = Field(
        default=None,
        description="Replacement responsibility ids (omit to leave unchanged).",
    )
    confirm_preset_change: bool = Field(
        default=False,
        description=(
            "Confirms replacing existing customized responsibilities when "
            "changing a responsibility preset."
        ),
    )


class ClaimedListInfo(BaseModel):
    id: str
    name: str
    list_type: str = "PROSPECT"


class EmployeeResponse(BaseModel):
    """A single team member row for the admin employee table."""
    id: str
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    display_name: str
    email: Optional[str] = None
    username: str
    role: str
    is_active: bool
    prospect_dialer_access: bool
    agent_dialer_access: bool
    buyer_dialer_access: bool = Field(
        default=False,
        description="Independent buyer/disposition scope (admins bypass).",
    )
    receives_inbound_calls: bool = Field(
        default=True,
        description="Whether this operator is rung by inbound calls and counted "
                    "as 'online' for offline call forwarding. Opt an app/ops "
                    "admin out so their presence never blocks the forward.",
    )
    can_send_draft_offers: bool = False
    can_send_official_offers: bool = False
    can_manage_dispositions: bool = False
    can_prepare_buyer_marketing: bool = False
    can_approve_buyer_marketing: bool = False
    can_coordinate_transactions: bool = False
    manager_id: Optional[str] = None
    manager_name: Optional[str] = None
    claimed_lists: list[ClaimedListInfo] = []
    created_at: str
    # DBA Academy qualification + continuing-education compliance summary
    # (Team Management column). Every value is derived from the same
    # AcademyService._compute_status used by Academy Administration.
    training_required: bool = False
    qualification_status: str = "not_required"
    qualification_status_label: str = "Not Required"
    qualification_progress_percent: int = 0
    qualification_lessons_total: int = 0
    qualification_lessons_completed: int = 0
    training_qualified_at: Optional[str] = None
    requalification_required: bool = False
    awaiting_configuration: bool = False
    restricted: bool = False
    compliance_status: str = "not_applicable"
    compliance_status_label: str = "Not Applicable"
    ce_outstanding_lessons: int = 0
    ce_overdue_lessons: int = 0
    training_display_label: str = "Not Required"
    assigned_program_ids: list[str] = []
    # Phase 1 departmental affiliation / operational responsibilities
    primary_department: Optional[str] = None
    primary_department_label: Optional[str] = None
    departments: list[str] = Field(default_factory=list)
    department_labels: list[str] = Field(default_factory=list)
    responsibilities: list[str] = Field(default_factory=list)
    responsibility_labels: list[str] = Field(default_factory=list)


class DeactivationImpactResponse(BaseModel):
    """Impact summary shown before/after deactivating an employee."""
    employee_id: str
    owned_agents: int = 0
    owned_buyers: int = 0
    assigned_leads: int = 0
    assigned_prospects: int = 0
    outstanding_follow_ups: int = 0
    assigned_conversations: int = 0


class DepartmentCatalogResponse(BaseModel):
    """Fixed department/responsibility/preset catalog for the Team page."""
    departments: list[dict] = Field(default_factory=list)
    responsibilities: list[dict] = Field(default_factory=list)
    presets: list[dict] = Field(default_factory=list)


class AuditLogEntry(BaseModel):
    """One administrative access-change audit row (Task 0.8 §13)."""
    id: str
    organization_id: Optional[str] = None
    actor_operator_id: Optional[str] = None
    actor_username: Optional[str] = None
    target_operator_id: Optional[str] = None
    target_username: Optional[str] = None
    action: str
    changes: dict = Field(default_factory=dict)
    created_at: str


class OrgSettingsResponse(BaseModel):
    """Organization telephony settings surfaced on the admin Team page."""
    call_recordings_enabled: bool = Field(
        ...,
        description="Whether Twilio records calls for this organization "
                    "(recording-only switch; calling is unaffected).",
    )
    auto_tts_voicemail_enabled: bool = Field(
        ...,
        description="When true, AMD-detected machines get an automatic TTS "
                    "voicemail drop; when false the operator stays on the "
                    "line and leaves the voicemail manually.",
    )
    voicemail_tts_message: str = Field(
        ...,
        description="Script the automatic voicemail drop speaks.",
    )
    facebook_lead_sms_numbers: list[str] = Field(
        default_factory=list,
        description="Phone numbers that receive Meta/Facebook lead SMS alerts "
                    "(empty disables the alerts).",
    )
    offline_forward_number: str = Field(
        ...,
        description="Phone number that receives inbound calls while no operator "
                    "is online in the CRM (empty disables the overflow).",
    )


class OrgSettingsUpdateRequest(BaseModel):
    """
    Request body for PATCH /api/admin/settings.

    Every field is optional so a single settings control can be persisted
    without restating the others (omitted = unchanged). An empty body is a
    read-only no-op and returns the current settings.
    """
    call_recordings_enabled: Optional[bool] = Field(
        default=None,
        description="Enable (true) or disable (false) Twilio call recording.",
    )
    auto_tts_voicemail_enabled: Optional[bool] = Field(
        default=None,
        description="Enable (true) or disable (false) the automatic TTS "
                    "voicemail drop.",
    )
    voicemail_tts_message: Optional[str] = Field(
        default=None,
        min_length=1,
        max_length=MAX_VOICEMAIL_TTS_MESSAGE_LENGTH,
        description="Script the automatic voicemail drop speaks "
                    "(1–1000 characters).",
    )
    facebook_lead_sms_numbers: Optional[list[str]] = Field(
        default=None,
        description="Replace the organization's Meta/Facebook lead SMS alert "
                    "numbers (up to 20; an empty list clears them). Omit to "
                    "leave the current numbers unchanged.",
    )
    offline_forward_number: Optional[str] = Field(
        default=None,
        max_length=32,
        description="Forward inbound calls to this number while no operator is "
                    "online. An empty string clears the overflow; omit to "
                    "leave the current value unchanged.",
    )

    @field_validator("facebook_lead_sms_numbers")
    @classmethod
    def _validate_sms_numbers(cls, v: Optional[list[str]]) -> Optional[list[str]]:
        if v is None:
            return None
        return _normalize_sms_numbers(v)

    @field_validator("offline_forward_number")
    @classmethod
    def _validate_offline_forward_number(cls, v: Optional[str]) -> Optional[str]:
        # Empty string is a deliberate "clear the overflow"; a non-empty value
        # must be a phone number (same 10–15 digit rule as the SMS alerts).
        if v is None:
            return None
        number = v.strip()
        if number == "":
            return ""
        digits = _PHONE_DIGITS_RE.sub("", number)
        if not 10 <= len(digits) <= 15:
            raise ValueError(f"Invalid phone number: {v}")
        return number
