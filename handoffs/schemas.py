"""backend/handoffs/schemas.py — Phase 5C handoff request/response schemas."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field, field_validator

VALID_HANDOFF_STATUSES = frozenset(
    {"pending", "accepted", "declined", "withdrawn", "returned", "reassigned"}
)


class HandoffCreateRequest(BaseModel):
    lead_id: str = Field(..., min_length=1)
    to_operator_id: str = Field(..., min_length=1)
    appointment_id: Optional[str] = None
    # Atomic newly booked appointment convenience: creates a lead appointment
    # assigned to the sender while the handoff is pending.
    appointment_event_time: Optional[str] = None
    appointment_notes: Optional[str] = None
    request_note: Optional[str] = Field(None, max_length=2000)
    # None => policy default (True for direct-to-seller, False for agent-linked).
    transfer_relationship: Optional[bool] = None

    @field_validator("request_note")
    @classmethod
    def _clean_note(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class HandoffReasonRequest(BaseModel):
    reason: str = Field(..., min_length=3, max_length=2000)

    @field_validator("reason")
    @classmethod
    def _clean_reason(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 3:
            raise ValueError("A meaningful reason is required.")
        return cleaned


class HandoffWithdrawRequest(BaseModel):
    reason: str = Field(..., min_length=3, max_length=2000)

    @field_validator("reason")
    @classmethod
    def _clean_reason(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 3:
            raise ValueError("A meaningful reason is required.")
        return cleaned


class HandoffReassignRequest(BaseModel):
    to_operator_id: str = Field(..., min_length=1)
    reason: str = Field(..., min_length=3, max_length=2000)

    @field_validator("reason")
    @classmethod
    def _clean_reason(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 3:
            raise ValueError("A meaningful reason is required.")
        return cleaned


class OpportunitySelfAssignRequest(BaseModel):
    note: Optional[str] = Field(None, max_length=2000)


class OpportunityManagerAssignRequest(BaseModel):
    to_operator_id: str = Field(..., min_length=1)
    reason: str = Field(..., min_length=3, max_length=2000)
    transfer_relationship: bool = False

    @field_validator("reason")
    @classmethod
    def _clean_reason(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 3:
            raise ValueError("A meaningful reason is required.")
        return cleaned
