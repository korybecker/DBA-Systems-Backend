"""
backend/dialer/schemas.py

Pydantic models for the live-call monitoring & coaching endpoints.
"""

from __future__ import annotations

from typing import Literal, Optional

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
