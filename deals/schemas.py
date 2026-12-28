"""
backend/deals/schemas.py

Pydantic v2 request/response schemas for the practical Phase 4 deal and
disposition workflow. Monetary inputs are dollar floats converted to integer
cents for storage; responses expose dollar floats.
"""

from __future__ import annotations

from typing import Any, Optional, Literal

from pydantic import BaseModel, Field, field_validator

from core.money import dollars_to_cents
from deals.constants import DEAL_STAGES, ENGAGEMENT_CHANNELS, ENGAGEMENT_STATUSES

InputStage = Literal[
    "buyer_interest",
    "negotiating",
    "assignment_pending",
    "assignment_signed",
    "pending_closing",
    "closed",
    "fell_through",
]
EngagementStatus = Literal[
    "interested",
    "negotiating",
    "offer_made",
    "offer_rejected",
    "offer_withdrawn",
    "selected",
    "not_selected",
]
EngagementChannel = Literal["call", "sms", "email", "manual", "other"]


def _money_to_cents(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("Money value must be a number or null.")
    if isinstance(value, (int, float)):
        if value < 0:
            raise ValueError("Money value cannot be negative.")
        return dollars_to_cents(float(value))
    return value


class DealUpdateRequest(BaseModel):
    stage: Optional[InputStage] = None
    assignment_buyer_id: Optional[str] = None
    acquisition_purchase_price: Optional[float] = None
    buyer_assignment_price: Optional[float] = None
    expected_assignment_fee: Optional[float] = None
    actual_assignment_fee: Optional[float] = None
    actual_assignment_costs: Optional[float] = None
    funds_received: Optional[float] = None
    funds_received_at: Optional[str] = None
    assignment_signed_at: Optional[str] = None
    closed_at: Optional[str] = None
    fell_through_at: Optional[str] = None
    fell_through_reason: Optional[str] = Field(None, max_length=1000)
    closing_coordinator_operator_id: Optional[str] = None
    closing_target_date: Optional[str] = Field(None, max_length=40)
    financing_structure: Optional[str] = Field(None, max_length=2000)
    notes: Optional[str] = Field(None, max_length=4000)

    @field_validator(
        "acquisition_purchase_price",
        "buyer_assignment_price",
        "expected_assignment_fee",
        "actual_assignment_fee",
        "actual_assignment_costs",
        "funds_received",
        mode="before",
    )
    @classmethod
    def convert_money(cls, v: Any) -> Any:
        return _money_to_cents(v)


class BuyerEngagementCreateRequest(BaseModel):
    buyer_id: str
    status: EngagementStatus = "interested"
    channel: EngagementChannel = "manual"
    offer_amount: Optional[float] = None
    notes: Optional[str] = Field(None, max_length=4000)
    next_follow_up_at: Optional[str] = None

    @field_validator("offer_amount", mode="before")
    @classmethod
    def convert_offer(cls, v: Any) -> Any:
        return _money_to_cents(v)


class BuyerEngagementUpdateRequest(BaseModel):
    status: Optional[EngagementStatus] = None
    channel: Optional[EngagementChannel] = None
    offer_amount: Optional[float] = None
    notes: Optional[str] = Field(None, max_length=4000)
    next_follow_up_at: Optional[str] = None

    @field_validator("offer_amount", mode="before")
    @classmethod
    def convert_offer(cls, v: Any) -> Any:
        return _money_to_cents(v)


class EmailReplyCreateRequest(BaseModel):
    engagement_id: Optional[str] = None
    buyer_id: Optional[str] = None
    from_email: Optional[str] = Field(None, max_length=320)
    subject: Optional[str] = Field(None, max_length=500)
    received_at: Optional[str] = None
    evidence_note: str = Field(..., min_length=3, max_length=2000)

    @field_validator("evidence_note")
    @classmethod
    def require_note(cls, v: str) -> str:
        cleaned = (v or "").strip()
        if len(cleaned) < 3:
            raise ValueError("evidence_note must describe the verified email reply.")
        return cleaned
