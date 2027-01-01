"""
backend/reports/schedule.py

Fixed delivery schedules for the email report catalog.

Schedules are not administrator-configurable: each report type has one fixed
business schedule. This module resolves the reporting period and delivery
deduplication window in the organization's configured business timezone
(default America/New_York, matching analytics settings and the canonical
reporting periods). All calendar boundaries are computed with ZoneInfo so DST
transitions and the execution machine's local timezone never shift the period.

Schedules:
- daily_briefing: every morning; period = local calendar day.
- weekly_team_performance: every Monday; content covers the trailing 7 days
  ending on the local delivery day (preserved existing report behavior).
- monthly_financial_summary: first day of each month; content covers the
  previous calendar month.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from analytics.periods import resolve_period, safe_timezone

from reports.schemas import REPORT_CATALOG


DEFAULT_BUSINESS_TIMEZONE = "America/New_York"


@dataclass(frozen=True)
class ReportPeriod:
    report_type: str
    schedule: str
    timezone: str
    start_date: str
    end_date: str
    start_utc: str
    end_utc: str
    delivery_window_start_utc: str
    label: str


def fixed_schedule(report_type: str) -> str:
    if report_type not in REPORT_CATALOG:
        raise ValueError(f"Unknown report type '{report_type}'.")
    return str(REPORT_CATALOG[report_type]["default_schedule"])


def _parse_recorded_at(value: object) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def resolve_report_period(
    report_type: str,
    timezone_name: Optional[str] = None,
    *,
    now: Optional[datetime] = None,
) -> ReportPeriod:
    """Resolve the fixed schedule period for a report type.

    `now` is injectable for deterministic boundary tests; it must be an aware
    datetime (naive values are treated as UTC).
    """
    schedule = fixed_schedule(report_type)
    tz_name = safe_timezone(timezone_name or DEFAULT_BUSINESS_TIMEZONE)
    tz = ZoneInfo(tz_name)
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    local_today = current.astimezone(tz).date()

    if schedule == "daily":
        period = resolve_period("today", tz_name, now=current)
        window = resolve_period("today", tz_name, now=current)
        label = local_today.strftime("%B %d, %Y")
        return ReportPeriod(
            report_type=report_type,
            schedule=schedule,
            timezone=tz_name,
            start_date=period.start_date,
            end_date=period.end_date,
            start_utc=period.start,
            end_utc=period.end,
            delivery_window_start_utc=window.start,
            label=label,
        )

    if schedule == "weekly":
        today_period = resolve_period("today", tz_name, now=current)
        end_day = date.fromisoformat(today_period.end_date)
        start_day = end_day - timedelta(days=6)
        start_dt = datetime.combine(start_day, datetime.min.time(), tzinfo=tz).astimezone(timezone.utc)
        end_dt = datetime.combine(end_day + timedelta(days=1), datetime.min.time(), tzinfo=tz).astimezone(timezone.utc)
        week_start = resolve_period("this_week", tz_name, now=current)
        label = f"{start_day.isoformat()} – {end_day.isoformat()}"
        return ReportPeriod(
            report_type=report_type,
            schedule=schedule,
            timezone=tz_name,
            start_date=start_day.isoformat(),
            end_date=end_day.isoformat(),
            start_utc=start_dt.isoformat(),
            end_utc=end_dt.isoformat(),
            delivery_window_start_utc=week_start.start,
            label=label,
        )

    # monthly: content covers the previous calendar month; reruns within the
    # current calendar month are suppressed by last_sent_at.
    period = resolve_period("last_month", tz_name, now=current)
    current_month = resolve_period("this_month", tz_name, now=current)
    label = date.fromisoformat(period.start_date).strftime("%B %Y")
    return ReportPeriod(
        report_type=report_type,
        schedule=schedule,
        timezone=tz_name,
        start_date=period.start_date,
        end_date=period.end_date,
        start_utc=period.start,
        end_utc=period.end,
        delivery_window_start_utc=current_month.start,
        label=label,
    )


def delivery_already_recorded(
    last_sent_at: object,
    report_type: str,
    timezone_name: Optional[str] = None,
    *,
    now: Optional[datetime] = None,
) -> bool:
    """Whether the current reporting period was already delivered.

    Uses the persisted report_subscriptions.last_sent_at timestamp and the
    fixed schedule's delivery window. Unparseable timestamps are treated as
    not delivered so ordinary dispatch can proceed; this is a duplicate
    suppression guard, not an exactly-once guarantee.
    """
    recorded = _parse_recorded_at(last_sent_at)
    if recorded is None:
        return False
    period = resolve_report_period(report_type, timezone_name, now=now)
    window_start = datetime.fromisoformat(period.delivery_window_start_utc)
    return recorded >= window_start
