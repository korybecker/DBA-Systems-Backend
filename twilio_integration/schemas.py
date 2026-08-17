# backend/twilio_integration/schemas.py
"""
Request models and constants for the Twilio integration endpoints.
"""

from __future__ import annotations

from pydantic import BaseModel


class SMSBatchRequest(BaseModel):
    template: str
    leads: list[dict]  # Contains lead_id, phone, first_name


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
    """Simulated call bootstrap (dev only) - optional lead/agent attribution."""
    lead_id: str | None = None
    agent_id: str | None = None

