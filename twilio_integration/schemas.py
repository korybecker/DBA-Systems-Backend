# backend/twilio_integration/schemas.py
"""
Request models and constants for the Twilio integration endpoints.
"""

from __future__ import annotations

from pydantic import BaseModel, Field


# Canonical disposition values — constrained at write time so analytics
# (contact rate, conversation counts) can rely on them.
# ('Dead' was removed — trash replaces it, so leads/agents are soft-deleted
# instead of dispositioned Dead.)
VALID_DISPOSITIONS = frozenset([
    "Answered",
    "No Answer",
    "No Answer (VM Drop)",
    "Follow-up",
    "missed",
    "busy",  # inbound rejected because operator was already on a call
])


class DispositionCleanupRequest(BaseModel):
    call_sid: str
    disposition: str


class AttributeCallRequest(BaseModel):
    """Attach the accepting operator's username to an inbound call_logs row."""
    call_sid: str


class MockCallRequest(BaseModel):
    """Simulated call bootstrap (dev only) - optional lead/agent/buyer attribution."""
    lead_id: str | None = None
    agent_id: str | None = None
    buyer_id: str | None = None
    callback_obligation_id: str | None = None
    to_number: str | None = None
    dial_mode: str = "queue"
    queue_mode: str | None = None
    queue_owner_operator_id: str | None = None
    queue_list_id: str | None = None


class PresenceRequest(BaseModel):
    """
    WebRTC device presence heartbeat (POST /api/twilio/presence).

    The frontend reports `online=True` while its Voice SDK device is
    registered and `online=False` when it unregisters/unloads. Presence drives
    the offline call-forwarding overflow, so a stale heartbeat must expire
    (CallService.PRESENCE_TTL_SECONDS) rather than depend on a clean beacon.
    """
    online: bool = Field(
        ...,
        description="True while this operator's WebRTC device is registered.",
    )

