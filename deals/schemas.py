"""
backend/deals/schemas.py

Pydantic v2 request/response schemas for the Phase 4 deal/disposition
lifecycle (corrected). Monetary inputs are dollar values (numeric strings
accepted) converted to integer cents via Decimal; never floats/NaN. Invalid
dates/timestamps and negative/non-finite money are rejected. Unknown values
are explicit null.
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation
import math
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator

from core.money import dollars_to_cents
from deals.constants import ENGAGEMENT_CHANNELS, ENGAGEMENT_STATUSES

InputStage = Literal[
    "buyer_interest",
    "negotiating",
    "assignment_pending",
    "assignment_signed",
    "pending_closing",
    "closed",
    "fell_through",
]
TransactionType = Literal["assignment", "double_close", "sub_to", "creative_financing", "other"]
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


def parse_money_to_cents(value: Any, *, allow_zero: bool = True) -> Any:
    """Accepts number or numeric string; rejects bool/NaN/inf/negative."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("Money value must be a number or numeric string, not boolean.")
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        try:
            dec = Decimal(cleaned)
        except InvalidOperation as exc:
            raise ValueError("Money value is not a valid number.") from exc
    elif isinstance(value, (int, float, Decimal)):
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            raise ValueError("Money value must be finite.")
        if isinstance(value, Decimal) and not value.is_finite():
            raise ValueError("Money value must be finite.")
        dec = Decimal(str(value))
    else:
        raise ValueError("Money value must be a number or numeric string.")
    if not dec.is_finite():
        raise ValueError("Money value must be finite.")
    if dec < 0:
        raise ValueError("Money value cannot be negative.")
    if not allow_zero and dec <= 0:
        raise ValueError("Amount must be greater than zero.")
    # Preserve cent precision deterministically; reject sub-cent precision.
    cents_dec = dec * 100
    if cents_dec != cents_dec.to_integral_value():
        raise ValueError("Money values support at most two decimal places.")
    return int(cents_dec)


def normalize_timestamp(value: Any, field_name: str) -> Any:
    """Validate/normalize ISO-8601 date or datetime to UTC ISO string."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be an ISO-8601 date or timestamp string.")
    cleaned = value.strip()
    if not cleaned:
        return None
    try:
        if len(cleaned) == 10:
            d = date.fromisoformat(cleaned)
            dt = datetime.combine(d, time.min, tzinfo=timezone.utc)
        else:
            raw = cleaned.replace("Z", "+00:00")
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            dt = dt.astimezone(timezone.utc)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} is not a valid ISO-8601 date/timestamp.") from exc
    # Round-trip validation also catches impossible calendar dates.
    return dt.isoformat()


def normalize_date_only(value: Any, field_name: str) -> Any:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a YYYY-MM-DD date string.")
    cleaned = value.strip()
    if not cleaned:
        return None
    try:
        d = date.fromisoformat(cleaned[:10])
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid YYYY-MM-DD date.") from exc
    if len(cleaned) != 10:
        raise ValueError(f"{field_name} must be a date (YYYY-MM-DD), not a timestamp.")
    return d.isoformat()


class DealUpdateRequest(BaseModel):
    stage: Optional[InputStage] = None
    transaction_type: Optional[TransactionType] = None
    assignment_buyer_id: Optional[str] = None
    acquisition_purchase_price: Optional[int] = None
    buyer_assignment_price: Optional[int] = None
    expected_assignment_fee: Optional[int] = None
    actual_assignment_fee: Optional[int] = None
    actual_assignment_costs: Optional[int] = None
    # Backward-compatible single-receipt shortcut for the first recorded funds;
    # additional/partial/audited receipts use the deal receipts endpoints.
    funds_received: Optional[int] = None
    funds_received_at: Optional[str] = None
    assignment_signed_at: Optional[str] = None
    closed_at: Optional[str] = None
    fell_through_at: Optional[str] = None
    fell_through_reason: Optional[str] = Field(None, max_length=1000)
    closing_coordinator_operator_id: Optional[str] = None
    closing_target_date: Optional[str] = Field(None, max_length=40)
    financing_structure: Optional[str] = Field(None, max_length=2000)
    notes: Optional[str] = Field(None, max_length=4000)
    performed_by_operator_id: Optional[str] = None
    correction_reason: Optional[str] = Field(None, max_length=1000)
    evidence_reference: Optional[str] = Field(None, max_length=500)

    @field_validator(
        "acquisition_purchase_price", "buyer_assignment_price",
        "expected_assignment_fee", "actual_assignment_fee",
        "actual_assignment_costs", "funds_received", mode="before",
    )
    @classmethod
    def convert_money(cls, v: Any) -> Any:
        return parse_money_to_cents(v)

    @field_validator(
        "funds_received_at", "assignment_signed_at", "closed_at",
        "fell_through_at", mode="before",
    )
    @classmethod
    def validate_timestamps(cls, v: Any, info) -> Any:
        return normalize_timestamp(v, info.field_name)

    @field_validator("closing_target_date", mode="before")
    @classmethod
    def validate_target_date(cls, v: Any) -> Any:
        return normalize_date_only(v, "closing_target_date")

    @field_validator("correction_reason", mode="before")
    @classmethod
    def clean_correction_reason(cls, v: Any) -> Any:
        if v is None:
            return None
        text = str(v).strip()
        return text or None


class BuyerEngagementCreateRequest(BaseModel):
    buyer_id: str
    status: EngagementStatus = "interested"
    channel: EngagementChannel = "manual"
    offer_amount: Optional[int] = None
    notes: Optional[str] = Field(None, max_length=4000)
    next_follow_up_at: Optional[str] = None

    @field_validator("offer_amount", mode="before")
    @classmethod
    def convert_offer(cls, v: Any) -> Any:
        return parse_money_to_cents(v)

    @field_validator("next_follow_up_at", mode="before")
    @classmethod
    def validate_followup(cls, v: Any) -> Any:
        return normalize_timestamp(v, "next_follow_up_at")


class BuyerEngagementUpdateRequest(BaseModel):
    status: Optional[EngagementStatus] = None
    channel: Optional[EngagementChannel] = None
    offer_amount: Optional[int] = None
    notes: Optional[str] = Field(None, max_length=4000)
    next_follow_up_at: Optional[str] = None

    @field_validator("offer_amount", mode="before")
    @classmethod
    def convert_offer(cls, v: Any) -> Any:
        return parse_money_to_cents(v)

    @field_validator("next_follow_up_at", mode="before")
    @classmethod
    def validate_followup(cls, v: Any) -> Any:
        return normalize_timestamp(v, "next_follow_up_at")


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

    @field_validator("received_at", mode="before")
    @classmethod
    def validate_received(cls, v: Any) -> Any:
        return normalize_timestamp(v, "received_at")


class DealReceiptCreateRequest(BaseModel):
    amount: int
    received_at: Optional[str] = None
    evidence_note: Optional[str] = Field(None, max_length=2000)
    evidence_reference: Optional[str] = Field(None, max_length=500)
    performed_by_operator_id: Optional[str] = None
    idempotency_key: Optional[str] = Field(None, max_length=200)

    @field_validator("amount", mode="before")
    @classmethod
    def convert_amount(cls, v: Any) -> Any:
        return parse_money_to_cents(v, allow_zero=False)

    @field_validator("received_at", mode="before")
    @classmethod
    def validate_received_at(cls, v: Any) -> Any:
        return normalize_timestamp(v, "received_at")


class DealReceiptUpdateRequest(BaseModel):
    amount: Optional[int] = None
    received_at: Optional[str] = None
    evidence_note: Optional[str] = Field(None, max_length=2000)
    evidence_reference: Optional[str] = Field(None, max_length=500)
    correction_reason: str = Field(..., min_length=3, max_length=1000)
    idempotency_key: Optional[str] = Field(None, max_length=200)

    @field_validator("amount", mode="before")
    @classmethod
    def convert_amount(cls, v: Any) -> Any:
        return parse_money_to_cents(v, allow_zero=False)

    @field_validator("received_at", mode="before")
    @classmethod
    def validate_received_at(cls, v: Any) -> Any:
        return normalize_timestamp(v, "received_at")

    @field_validator("correction_reason")
    @classmethod
    def require_reason(cls, v: str) -> str:
        cleaned = (v or "").strip()
        if len(cleaned) < 3:
            raise ValueError("correction_reason must explain the audited receipt correction.")
        return cleaned


class DealReceiptVoidRequest(BaseModel):
    correction_reason: str = Field(..., min_length=3, max_length=1000)
    idempotency_key: Optional[str] = Field(None, max_length=200)

    @field_validator("correction_reason")
    @classmethod
    def require_reason(cls, v: str) -> str:
        cleaned = (v or "").strip()
        if len(cleaned) < 3:
            raise ValueError("correction_reason must explain why the receipt is voided.")
        return cleaned


