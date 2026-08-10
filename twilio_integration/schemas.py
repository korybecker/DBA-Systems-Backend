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
VALID_DISPOSITIONS = frozenset([
    "Answered",
    "No Answer",
    "No Answer (VM Drop)",
    "Dead",
    "Follow-up",
    "missed",
    "busy",  # inbound rejected because operator was already on a call
])


class DispositionCleanupRequest(BaseModel):
    call_sid: str
    disposition: str
