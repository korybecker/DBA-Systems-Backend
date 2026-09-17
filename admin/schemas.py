"""
backend/admin/schemas.py

Pydantic V2 models for the admin team-management endpoints.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field, field_validator

from core.models import MAX_VOICEMAIL_TTS_MESSAGE_LENGTH
from core.validation import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    validate_password_strength,
)


VALID_ROLES = ("admin", "manager", "employee")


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
    manager_id: Optional[str] = Field(
        default=None,
        description=(
            "Optional manager for employee accounts: must reference an active "
            "operator with the manager or admin role in the same organization."
        ),
    )


class EmployeeUpdateRequest(BaseModel):
    """Request body for PATCH /api/admin/team/{employee_id}."""
    is_active: Optional[bool] = None
    role: Optional[str] = None
    prospect_dialer_access: Optional[bool] = None
    agent_dialer_access: Optional[bool] = None
    # manager_id follows clear-vs-ignore PATCH semantics: omitted = unchanged,
    # explicit null = clear the assignment (see model_dump(exclude_unset=True)
    # in the router).
    manager_id: Optional[str] = None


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
    manager_id: Optional[str] = None
    manager_name: Optional[str] = None
    claimed_lists: list[ClaimedListInfo] = []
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
