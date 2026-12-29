"""
backend/dialer/schemas.py

Pydantic models for the live-call monitoring & coaching endpoints.
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

# Mirrors the coaching-mode vocabulary used by build_coaching_twiml and the
# LiveCallMonitor frontend widget — change all copies together.
VALID_COACHING_MODES = ("listen", "whisper", "barge")


class ActiveCallResponse(BaseModel):
    """A live call visible to a manager/admin on the dialer monitor."""
    call_id: str
    operator_id: str
    operator_name: str
    lead_name: Optional[str] = None
    lead_phone: Optional[str] = None
    lead_type: str = "prospect"      # prospect | agent
    duration_seconds: int


class CoachingJoinRequest(BaseModel):
    """Request body for POST /api/dialer/coaching/join."""
    call_id: str = Field(..., description="Internal call_id of an active session")
    mode: Literal["listen", "whisper", "barge"] = Field(
        ..., description="listen | whisper | barge"
    )


class CoachingJoinResponse(BaseModel):
    """WebRTC connection details for the manager's browser."""
    call_id: str
    mode: str
    conference: str                   # conf_{call_id} — the live Twilio room
    coach_call_sid: Optional[str] = None  # agent's browser leg (whisper target)
    token: str                        # Twilio Voice token for the manager's Device


# ── Contact-level shared dialer queue (migration 089) ──────────────────────

class NextContactRequest(BaseModel):
    """POST /api/dialer/queue/next — atomically reserve the next contact."""

    entity_type: Literal["lead", "agent", "buyer"]
    list_id: Optional[str] = None
    market: Optional[str] = None
    mode: Literal["shared", "mine", "owner"] = "shared"
    owner_operator_id: Optional[str] = None
    exclude_ids: list[str] = Field(default_factory=list)
    ad_hoc: bool = False
    filters: Optional[dict[str, Any]] = None
    ttl_seconds: Optional[int] = Field(None, ge=5, le=3600)


class QueueReservationInfo(BaseModel):
    """The active contact reservation returned with an allocated contact."""

    id: str
    entity_type: str
    entity_id: str
    operator_id: str
    list_id: Optional[str] = None
    acquired_at: str
    expires_at: str


class NextContactResponse(BaseModel):
    """Result of a queue allocation; contact/reservation are null when empty."""

    entity_type: str
    contact: Optional[dict[str, Any]] = None
    reservation: Optional[QueueReservationInfo] = None


class ReleaseReservationRequest(BaseModel):
    """Release by reservation id or by entity identity."""

    reservation_id: Optional[str] = None
    entity_type: Optional[Literal["lead", "agent", "buyer"]] = None
    entity_id: Optional[str] = None
    reason: Optional[str] = Field(None, max_length=64)


class ReservationReleaseResponse(BaseModel):
    """Whether an active reservation was released."""

    released: bool


class RenewReservationResponse(BaseModel):
    """Renewed reservation expiry, if the caller still holds it."""

    renewed: bool
    expires_at: Optional[str] = None


class QueueEligibilityResponse(BaseModel):
    """Backend-derived empty-state counts/explanations for a queue scope."""

    entity_type: str
    mode: str
    list_id: Optional[str] = None
    ad_hoc: bool = False
    scope_total: int
    eligible_count: int
    eligible_available_count: int
    excluded: dict[str, int] = Field(default_factory=dict)
    dominant_reason: Optional[str] = None
    dominant_reason_label: Optional[str] = None
    reason_labels: dict[str, str] = Field(default_factory=dict)


class CampaignDispatchCheckRequest(BaseModel):
    """Preflight check before a Power Dialer campaign/adhoc call."""

    entity_type: Literal["lead", "agent", "buyer"]
    entity_id: str
    dial_mode: Literal["queue", "adhoc", "direct"] = "queue"
    queue_mode: Optional[Literal["shared", "mine", "owner"]] = None
    queue_owner_operator_id: Optional[str] = None
    queue_list_id: Optional[str] = None
    to_number: Optional[str] = None


class CampaignDispatchCheckResponse(BaseModel):
    allowed: bool
    reason: Optional[str] = None
    detail: Optional[str] = None
