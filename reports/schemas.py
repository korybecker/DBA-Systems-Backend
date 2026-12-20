"""
backend/reports/schemas.py

Pydantic schemas for the email-report subscription system plus the
report-type registry.

The registry mirrors the NOTIFICATION_CATALOG precedent
(notifications/schemas.py): REPORT_CATALOG is the single source of truth
for every report type the platform can dispatch, and new types are added
here (plus a content builder in reports/tasks.py) — no schema migration
required (documents/router.py VALID_TEMPLATE_KEYS precedent; the
report_subscriptions table deliberately has no CHECK constraint).

Vocabulary rule: every report_type dispatched anywhere (cron runner,
manual dispatch) must exist here or ReportsService rejects it.

Refs: AGENTS.md reporting design (per-org admin-configurable recipients,
global-default-shadowed-by-org-overlay rows, Resend delivery).
"""

from __future__ import annotations

import re
from typing import Optional

from pydantic import BaseModel, Field, field_validator

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Schedule vocabulary — validated app-layer (no DB CHECK), mirrors the
# report_subscriptions.schedule column values.
VALID_SCHEDULES = ("daily", "weekly", "monthly")

# Report-type registry: report_type -> {label, description,
# default_schedule, allowed_schedules}. Keep in sync with the content
# builders in reports/tasks.py and the frontend constants in
# frontend/src/hooks/useReportSettings.ts.
REPORT_CATALOG: dict[str, dict[str, object]] = {
    "daily_briefing": {
        # Frequency-neutral name: the delivery schedule is a per-org setting
        # independent of the type name (a briefing can run weekly/monthly).
        "label": "Follow-up Briefings",
        "description": "Today's scheduled follow-ups and agent meetings.",
        "default_schedule": "daily",
        "allowed_schedules": ("daily", "weekly", "monthly"),
    },
    "monthly_financial_summary": {
        "label": "Financial Summary",
        "description": "Month-to-date infrastructure costs, Twilio and Meta ad spend, and deal activity.",
        "default_schedule": "monthly",
        "allowed_schedules": ("monthly",),
    },
    "weekly_team_performance": {
        "label": "Team Performance",
        "description": "Per-operator dials (including buyer-dial breakdown), talk time, leads claimed, and conversions.",
        "default_schedule": "weekly",
        "allowed_schedules": ("weekly", "monthly"),
    },
}


class ReportSubscriptionUpdateRequest(BaseModel):
    """Request body for PATCH /api/admin/report-settings/{report_type}."""
    recipients: list[str] = Field(
        ...,
        min_length=1,
        description="Recipient email addresses for this report (1–50)",
    )
    schedule: str = Field(
        "daily",
        description="Delivery cadence: daily, weekly, or monthly",
    )
    enabled: bool = Field(True, description="Whether dispatch is active")

    @field_validator("recipients")
    @classmethod
    def _validate_recipients(cls, v: list[str]) -> list[str]:
        cleaned: list[str] = []
        for raw in v:
            email = raw.strip().lower()
            if not EMAIL_RE.match(email):
                raise ValueError(f"Invalid email address: {raw}")
            if email not in cleaned:
                cleaned.append(email)
        if len(cleaned) > 50:
            raise ValueError("A report may have at most 50 recipients.")
        return cleaned

    @field_validator("schedule")
    @classmethod
    def _validate_schedule(cls, v: str) -> str:
        if v not in VALID_SCHEDULES:
            raise ValueError(
                f"Invalid schedule '{v}' — must be one of {', '.join(VALID_SCHEDULES)}."
            )
        return v


class ReportSubscriptionResponse(BaseModel):
    """One report-type row: resolved org subscription merged with the global default."""
    report_type: str
    label: str
    description: str
    default_schedule: str
    allowed_schedules: list[str]
    recipients: list[str]
    schedule: str
    enabled: bool
    is_org_override: bool = False
    last_sent_at: Optional[str] = None


class ReportSettingsResponse(BaseModel):
    """Full settings payload for the admin Reports panel."""
    items: list[ReportSubscriptionResponse]
