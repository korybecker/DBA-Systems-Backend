"""
backend/billing/schemas.py

Pydantic v2 schemas for the Billing & Infrastructure Expenses module
(migration 009). Money crosses the wire as dollar floats and is stored as
integer cents — mode='before' validators perform both directions (root
AGENTS.md money rule). Decimal(str(v)) is used instead of v * 100 so
binary-float artifacts (10.46 * 100 == 1045.999...) can never truncate a
cent.

VALID_EXPENSE_CADENCES mirrors the expense_items CHECK constraint in
migration 009 and the EXPENSE_CADENCES constant in the frontend billing
hook — change all three copies together (root AGENTS.md vocabulary rule).
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator

# Mirrors the expense_items.cadence CHECK constraint (migration 009) and
# the frontend EXPENSE_CADENCES constant.
VALID_EXPENSE_CADENCES = ("monthly", "yearly", "one_time")

ExpenseCadence = Literal["monthly", "yearly", "one_time"]


def _dollars_to_cents(v: object) -> object:
    """Dollar float/int/str -> integer cents, half-up, no float math."""
    if v is None:
        return None
    if isinstance(v, bool):
        return v  # bool is an int subclass; leave it for the float coercion to reject
    if isinstance(v, (int, float, str)):
        try:
            return int((Decimal(str(v)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        except InvalidOperation:
            # Pydantic only converts ValueError into a 422; Decimal raises
            # InvalidOperation (an ArithmeticError) for non-numeric strings.
            raise ValueError("amount must be a number") from None
    return v


def _cents_to_dollars(v: object) -> object:
    """Integer cents -> dollar float for API output."""
    if v is None:
        return None
    # float is accepted defensively: a cents value that passed through a
    # float-typed field (or mock) still converts instead of leaking through.
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return v / 100.0
    return v


def _validate_iso_date(v: object) -> object:
    """Enforce YYYY-MM-DD calendar dates (stored as TEXT in the DB)."""
    if v is None:
        return None
    if isinstance(v, str):
        # fromisoformat rejects both malformed strings and impossible dates.
        return date.fromisoformat(v).isoformat()
    return v


# ─────────────────────────────────────────────────────────────────────────────
# EXPENSE ITEMS — static recurring infrastructure costs
# ─────────────────────────────────────────────────────────────────────────────

class ExpenseCreateRequest(BaseModel):
    """
    Request model for POST /api/billing/expenses.

    `amount` arrives as dollar float and leaves the model as integer cents:
    the mode='before' validator runs before type coercion, so the declared
    int type preserves the converted cents instead of re-coercing them back
    to float (1046 -> 1046.0 would defeat the integer-cents storage rule).
    """
    name: str = Field(..., min_length=1, max_length=200, description="Display name, e.g. 'Digital Ocean Droplet'")
    vendor: str = Field(..., min_length=1, max_length=200, description="Vendor, e.g. 'DigitalOcean'")
    amount: int = Field(..., ge=0, description="Cost in dollars per cadence period on the wire; integer cents in the model")
    cadence: ExpenseCadence = Field(..., description="Billing cadence: monthly | yearly | one_time")
    start_date: str = Field(..., description="First day the cost applies (YYYY-MM-DD)")
    end_date: Optional[str] = Field(None, description="Last day the cost applies (YYYY-MM-DD); null = ongoing")
    notes: Optional[str] = Field(None, max_length=2000, description="Free-form notes")

    _amount_cents = field_validator("amount", mode="before")(_dollars_to_cents)
    _start_date = field_validator("start_date", mode="before")(_validate_iso_date)
    _end_date = field_validator("end_date", mode="before")(_validate_iso_date)


class ExpenseUpdateRequest(BaseModel):
    """
    Request model for PATCH /api/billing/expenses/{id}. Every field is
    optional; the service uses model_dump(exclude_unset=True) so an omitted
    field is left untouched while an explicit null clears it.
    """
    name: Optional[str] = Field(None, min_length=1, max_length=200, description="Display name")
    vendor: Optional[str] = Field(None, min_length=1, max_length=200, description="Vendor")
    amount: Optional[int] = Field(None, ge=0, description="Cost in dollars per cadence period on the wire; integer cents in the model")
    cadence: Optional[ExpenseCadence] = Field(None, description="Billing cadence")
    start_date: Optional[str] = Field(None, description="First day the cost applies (YYYY-MM-DD)")
    end_date: Optional[str] = Field(None, description="Last day the cost applies; explicit null = ongoing")
    notes: Optional[str] = Field(None, max_length=2000, description="Free-form notes")

    _amount_cents = field_validator("amount", mode="before")(_dollars_to_cents)
    _start_date = field_validator("start_date", mode="before")(_validate_iso_date)
    _end_date = field_validator("end_date", mode="before")(_validate_iso_date)


class ExpenseResponse(BaseModel):
    """Response model for one expense item (amounts in dollars)."""
    id: str = Field(..., description="Expense item UUID")
    name: str = Field(..., description="Display name")
    vendor: str = Field(..., description="Vendor")
    amount: float = Field(..., description="Cost in dollars per cadence period")
    cadence: str = Field(..., description="Billing cadence")
    start_date: str = Field(..., description="First day the cost applies (YYYY-MM-DD)")
    end_date: Optional[str] = Field(None, description="Last day the cost applies; null = ongoing")
    notes: Optional[str] = Field(None, description="Free-form notes")
    monthly_equivalent: Optional[float] = Field(
        None,
        description="Monthly-equivalent cost in dollars (yearly / 12); null for one_time — "
                    "one-time costs spike MTD actuals but never the run rate",
    )
    created_at: str = Field(..., description="ISO 8601 UTC creation timestamp")
    updated_at: str = Field(..., description="ISO 8601 UTC last-update timestamp")

    _amount_dollars = field_validator("amount", mode="before")(_cents_to_dollars)
    _monthly_dollars = field_validator("monthly_equivalent", mode="before")(_cents_to_dollars)


class ExpenseListResponse(BaseModel):
    """Paginated envelope for GET /api/billing/expenses."""
    items: list[ExpenseResponse] = Field(..., description="Page of expense items")
    total: int = Field(..., description="Total non-deleted expense items in scope")
    page: int = Field(..., description="Current page (1-based)")
    per_page: int = Field(..., description="Page size (clamped 1-100)")
    pages: int = Field(..., description="Total page count")


# ─────────────────────────────────────────────────────────────────────────────
# SUMMARY + TWILIO USAGE
# ─────────────────────────────────────────────────────────────────────────────

class BillingSummaryResponse(BaseModel):
    """Response model for GET /api/billing/summary (amounts in dollars)."""
    monthly_run_rate: float = Field(..., description="Monthly-equivalent cost of active recurring expenses (one_time excluded)")
    mtd_static: float = Field(..., description="Month-to-date static cost, prorated by days active this month")
    mtd_twilio: float = Field(..., description="Month-to-date Twilio usage cost from snapshots")
    mtd_total: float = Field(..., description="mtd_static + mtd_twilio")
    active_expense_count: int = Field(..., description="Recurring expenses active today")
    twilio_configured: bool = Field(..., description="False when Twilio credentials are unset (mock mode)")
    twilio_stale: bool = Field(..., description="True when the last sync failed or data is older than the freshness window")
    twilio_synced_at: Optional[str] = Field(None, description="ISO 8601 UTC of the last successful snapshot sync")

    _run_rate = field_validator("monthly_run_rate", mode="before")(_cents_to_dollars)
    _mtd_static = field_validator("mtd_static", mode="before")(_cents_to_dollars)
    _mtd_twilio = field_validator("mtd_twilio", mode="before")(_cents_to_dollars)
    _mtd_total = field_validator("mtd_total", mode="before")(_cents_to_dollars)


class TwilioUsageCategoryTotal(BaseModel):
    """One category's totals over the queried window."""
    category: str = Field(..., description="Twilio usage category (calls, recordings, recordingstorage, phonenumbers)")
    usage_quantity: Optional[str] = Field(None, description="Total usage as a decimal string (not money; precision preserved)")
    usage_unit: Optional[str] = Field(None, description="Unit for usage_quantity (minutes, messages, ...)")
    amount: float = Field(..., description="Total cost in dollars over the window")

    _amount_dollars = field_validator("amount", mode="before")(_cents_to_dollars)


class TwilioUsageDay(BaseModel):
    """One category's usage on one day."""
    date: str = Field(..., description="Usage date (YYYY-MM-DD, GMT)")
    category: str = Field(..., description="Twilio usage category")
    usage_quantity: Optional[str] = Field(None, description="Usage as a decimal string")
    usage_unit: Optional[str] = Field(None, description="Unit for usage_quantity")
    amount: float = Field(..., description="Cost in dollars for that day")

    _amount_dollars = field_validator("amount", mode="before")(_cents_to_dollars)


class TwilioUsageResponse(BaseModel):
    """Response model for GET /api/billing/twilio-usage."""
    days: int = Field(..., description="Window length in days")
    configured: bool = Field(..., description="False when Twilio credentials are unset (mock mode)")
    stale: bool = Field(..., description="True when the last sync failed or data is older than the freshness window")
    synced_at: Optional[str] = Field(None, description="ISO 8601 UTC of the last successful snapshot sync")
    totals_by_category: list[TwilioUsageCategoryTotal] = Field(..., description="Per-category totals over the window")
    daily: list[TwilioUsageDay] = Field(..., description="Per-day rows, newest first")


class TwilioSyncResponse(BaseModel):
    """Response model for POST /api/billing/twilio-usage/sync."""
    synced: bool = Field(..., description="True when the sync completed")
    records_upserted: int = Field(..., description="Daily usage rows written (idempotent upsert)")
    categories: list[str] = Field(..., description="Categories synced")
    synced_at: str = Field(..., description="ISO 8601 UTC sync timestamp")
