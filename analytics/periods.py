"""
backend/analytics/periods.py

Timezone-aware reporting periods and business-day cutoffs for Phase 4
analytics. Default organization timezone is America/New_York; weeks start
Monday. All database bounds are ISO-8601 UTC strings while displayed dates are
local calendar dates.
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

PERIOD_KEYS: tuple[str, ...] = (
    "today",
    "this_week",
    "this_month",
    "last_month",
    "quarter",
    "year",
    "custom",
)

PERIOD_ALIASES: dict[str, str] = {
    "daily": "today",
    "weekly": "this_week",
    "monthly": "this_month",
    "yearly": "year",
    "quarterly": "quarter",
}

PERIOD_LABELS: dict[str, str] = {
    "today": "Today",
    "this_week": "This Week",
    "this_month": "This Month",
    "last_month": "Last Month",
    "quarter": "This Quarter",
    "year": "This Year",
    "custom": "Custom Range",
}


def safe_timezone(name: Optional[str]) -> str:
    try:
        ZoneInfo((name or "America/New_York").strip())
        return (name or "America/New_York").strip()
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        return "America/New_York"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def parse_date(value: str) -> date:
    return date.fromisoformat(str(value)[:10])


def _local_midnight_utc(day: date, tz: ZoneInfo) -> datetime:
    return datetime.combine(day, time.min, tzinfo=tz).astimezone(timezone.utc)


@dataclass
class PeriodInfo:
    key: str
    label: str
    timezone: str
    start: str
    end: str
    start_date: str
    end_date: str
    is_complete: bool

    def as_dict(self) -> dict:
        return asdict(self)


def resolve_period(
    period: str = "this_month",
    timezone_name: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    *,
    now: Optional[datetime] = None,
) -> PeriodInfo:
    """Resolve a reporting period to UTC [start, end) bounds."""
    tz_name = safe_timezone(timezone_name)
    tz = ZoneInfo(tz_name)
    key = PERIOD_ALIASES.get(str(period or "this_month").strip().lower(), str(period or "this_month").strip().lower())
    if key not in PERIOD_KEYS:
        raise ValueError(f"Unsupported reporting period '{period}'.")
    current = now or now_utc()
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    local_today = current.astimezone(tz).date()

    if key == "today":
        start_day = local_today
        end_day = local_today + timedelta(days=1)
    elif key == "this_week":
        start_day = local_today - timedelta(days=local_today.weekday())
        end_day = start_day + timedelta(days=7)
    elif key == "this_month":
        start_day = local_today.replace(day=1)
        end_day = (start_day.replace(day=28) + timedelta(days=4)).replace(day=1)
    elif key == "last_month":
        this_month = local_today.replace(day=1)
        end_day = this_month
        start_day = (this_month - timedelta(days=1)).replace(day=1)
    elif key == "quarter":
        quarter_month = ((local_today.month - 1) // 3) * 3 + 1
        start_day = date(local_today.year, quarter_month, 1)
        if quarter_month == 10:
            end_day = date(local_today.year + 1, 1, 1)
        else:
            end_day = date(local_today.year, quarter_month + 3, 1)
    elif key == "year":
        start_day = date(local_today.year, 1, 1)
        end_day = date(local_today.year + 1, 1, 1)
    else:  # custom
        if not start_date or not end_date:
            raise ValueError("Custom period requires start_date and end_date (YYYY-MM-DD).")
        try:
            start_day = parse_date(start_date)
            end_inclusive = parse_date(end_date)
        except ValueError as exc:
            raise ValueError("Invalid custom date range; use YYYY-MM-DD.") from exc
        if end_inclusive < start_day:
            raise ValueError("end_date must be on or after start_date.")
        end_day = end_inclusive + timedelta(days=1)

    start_dt = _local_midnight_utc(start_day, tz)
    end_dt = _local_midnight_utc(end_day, tz)
    return PeriodInfo(
        key=key,
        label=PERIOD_LABELS[key],
        timezone=tz_name,
        start=start_dt.isoformat(),
        end=end_dt.isoformat(),
        start_date=start_day.isoformat(),
        end_date=(end_day - timedelta(days=1)).isoformat(),
        is_complete=current >= end_dt,
    )


def subtract_business_days(
    reference: Optional[datetime] = None,
    business_days: int = 2,
    timezone_name: str = "America/New_York",
) -> str:
    """Return UTC cutoff = reference minus N weekdays (Mon-Fri).

    No holiday calendar is assumed; thresholds are visibility indicators.
    """
    tz = ZoneInfo(safe_timezone(timezone_name))
    ref = reference or now_utc()
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)
    local_ref = ref.astimezone(tz)
    cur = local_ref
    remaining = max(0, int(business_days))
    while remaining > 0:
        cur = cur - timedelta(days=1)
        if cur.weekday() < 5:
            remaining -= 1
    return cur.astimezone(timezone.utc).isoformat()


def business_days_between(start_iso: Optional[str], end_iso: Optional[str]) -> Optional[int]:
    """Count weekdays between two timestamps (inclusive of weekdays crossed)."""
    if not start_iso or not end_iso:
        return None
    try:
        start = datetime.fromisoformat(str(start_iso).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(end_iso).replace("Z", "+00:00"))
    except ValueError:
        return None
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    if end <= start:
        return 0
    days = 0
    cur = start
    while cur < end:
        cur = cur + timedelta(days=1)
        if cur.weekday() < 5:
            days += 1
    return days


def cohort_window(
    period: PeriodInfo,
    window_days: int,
    *,
    now: Optional[datetime] = None,
) -> dict:
    """Observation window metadata for an acquisition cohort."""
    current = now or now_utc()
    end_dt = datetime.fromisoformat(period.end)
    observe_until = end_dt + timedelta(days=int(window_days))
    matured = current >= observe_until
    return {
        "window_days": int(window_days),
        "observe_until": observe_until.isoformat(),
        "matured": matured,
        "elapsed_days": max(0, int((current - end_dt).total_seconds() // 86400)),
        "immature": not matured,
    }


def local_date(iso_value: Optional[str], timezone_name: str) -> Optional[str]:
    if not iso_value:
        return None
    try:
        dt = datetime.fromisoformat(str(iso_value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(ZoneInfo(safe_timezone(timezone_name))).date().isoformat()
    except ValueError:
        return None
