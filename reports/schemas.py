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

Schedules are fixed per report type (Phase 5F.1B.4): administrators manage
recipients and enable/disable, not cadence. Existing historical rows with a
different stored schedule are reported as incompatible for reconciliation and
are never silently rewritten on read.

Vocabulary rule: every report_type dispatched anywhere (cron runner,
manual dispatch) must exist here or ReportsService rejects it.

Refs: AGENTS.md reporting design (per-org admin-configurable recipients,
explicit per-organization subscriptions, Resend delivery).
"""

from __future__ import annotations

import re
from typing import Optional

from pydantic import BaseModel, Field, field_validator, model_validator

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Fixed schedule vocabulary — validated app-layer (no DB CHECK), mirrors the
# report_subscriptions.schedule column values. Each catalog entry allows
# exactly one fixed schedule.
VALID_SCHEDULES = ("daily", "weekly", "monthly")

# Report-type registry: report_type -> {label, description,
# default_schedule (fixed), allowed_schedules, schedule_description}. Keep in
# sync with the content builders in reports/tasks.py and the frontend report
# settings presenter.
REPORT_CATALOG: dict[str, dict[str, object]] = {
    "daily_briefing": {
        "label": "Follow-up Briefings",
        "description": "Today's scheduled follow-ups and agent meetings.",
        "default_schedule": "daily",
        "allowed_schedules": ("daily",),
        "schedule_description": "Every morning",
    },
    "monthly_financial_summary": {
        "label": "Financial Summary",
        "description": "Previous calendar month's infrastructure costs, Twilio and Meta spend, and deal activity.",
        "default_schedule": "monthly",
        "allowed_schedules": ("monthly",),
        "schedule_description": "First day of each month (covers the previous calendar month)",
    },
    "weekly_team_performance": {
        "label": "Team Performance",
        "description": "Per-operator dials (including buyer-dial breakdown), talk time, leads claimed, and conversions.",
        "default_schedule": "weekly",
        "allowed_schedules": ("weekly",),
        "schedule_description": "Every Monday",
    },
}


class ReportSubscriptionUpdateRequest(BaseModel):
    """Request body for PATCH /api/admin/report-settings/{report_type}."""
    recipients: list[str] = Field(
        ...,
        description="Recipient email addresses for this report (0–50). Empty is allowed only while disabled.",
    )
    schedule: Optional[str] = Field(
        None,
        description="Optional fixed schedule confirmation; must match the report type's fixed schedule.",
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
    def _validate_schedule(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if v not in VALID_SCHEDULES:
            raise ValueError(
                f"Invalid schedule '{v}' — must be one of {', '.join(VALID_SCHEDULES)}."
            )
        return v

    @model_validator(mode="after")
    def _require_recipients_when_enabled(self):
        if self.enabled and not self.recipients:
            raise ValueError(
                "At least one recipient is required when the report is enabled."
            )
        return self


class ReportSubscriptionResponse(BaseModel):
    """One report-type row: the organization's explicit subscription (if any)."""
    report_type: str
    label: str
    description: str
    default_schedule: str
    allowed_schedules: list[str]
    schedule_description: str = ""
    recipients: list[str]
    schedule: str
    stored_schedule: Optional[str] = None
    schedule_incompatible: bool = False
    enabled: bool
    is_org_override: bool = False
    last_sent_at: Optional[str] = None


class ReportSettingsResponse(BaseModel):
    """Full settings payload for the admin Reports panel."""
    items: list[ReportSubscriptionResponse]
