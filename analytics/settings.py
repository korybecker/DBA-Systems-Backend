"""
backend/analytics/settings.py

Per-organization analytics configuration (timezone, ranking minimums, workload
thresholds, cohort windows) with safe defaults for organizations without a
stored row. Used by the canonical performance service and drilldowns.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

DEFAULT_TIMEZONE = "America/New_York"

DEFAULT_RANKING_THRESHOLDS: dict[str, int] = {
    "valid_attempts": 20,
    "human_contacts": 20,
    "meaningful_conversations": 20,
    "eligible_appointments": 10,
    "eligible_offers": 5,
}

DEFAULT_WORKLOAD_THRESHOLDS: dict[str, int] = {
    "unworked_business_days": 2,
    "worked_decision_business_days": 3,
}

DEFAULT_COHORT_WINDOWS: list[int] = [30, 60, 90]

_THRESHOLD_RANGES: dict[str, tuple[int, int]] = {
    "valid_attempts": (1, 10000),
    "human_contacts": (1, 10000),
    "meaningful_conversations": (1, 10000),
    "eligible_appointments": (1, 10000),
    "eligible_offers": (1, 10000),
    "unworked_business_days": (0, 90),
    "worked_decision_business_days": (0, 90),
}


def default_settings(organization_id: Optional[str] = None) -> dict[str, Any]:
    return {
        "organization_id": organization_id,
        "timezone": DEFAULT_TIMEZONE,
        "ranking_thresholds": dict(DEFAULT_RANKING_THRESHOLDS),
        "workload_thresholds": dict(DEFAULT_WORKLOAD_THRESHOLDS),
        "cohort_windows": list(DEFAULT_COHORT_WINDOWS),
        "updated_by_operator_id": None,
        "updated_at": None,
        "source": "default",
    }


def _parse_json(raw: Any, fallback: Any) -> Any:
    import json

    if not raw:
        return fallback
    try:
        parsed = json.loads(raw)
        return parsed if parsed is not None else fallback
    except (TypeError, ValueError):
        return fallback


def _clamp_int(value: Any, minimum: int, maximum: int, fallback: int) -> int:
    try:
        num = int(value)
    except (TypeError, ValueError):
        return fallback
    return max(minimum, min(maximum, num))


def normalize_settings(row: Optional[dict], organization_id: Optional[str] = None) -> dict[str, Any]:
    base = default_settings(organization_id)
    if not row:
        return base

    tz_name = str(row.get("timezone") or DEFAULT_TIMEZONE).strip()
    try:
        ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        tz_name = DEFAULT_TIMEZONE

    raw_rank = _parse_json(row.get("ranking_thresholds_json"), {})
    ranking = dict(DEFAULT_RANKING_THRESHOLDS)
    if isinstance(raw_rank, dict):
        for key, default in DEFAULT_RANKING_THRESHOLDS.items():
            lo, hi = _THRESHOLD_RANGES[key]
            ranking[key] = _clamp_int(raw_rank.get(key), lo, hi, default)

    raw_workload = _parse_json(row.get("workload_thresholds_json"), {})
    workload = dict(DEFAULT_WORKLOAD_THRESHOLDS)
    if isinstance(raw_workload, dict):
        for key, default in DEFAULT_WORKLOAD_THRESHOLDS.items():
            lo, hi = _THRESHOLD_RANGES[key]
            workload[key] = _clamp_int(raw_workload.get(key), lo, hi, default)

    raw_windows = _parse_json(row.get("cohort_windows_json"), DEFAULT_COHORT_WINDOWS)
    windows: list[int] = []
    if isinstance(raw_windows, list):
        for value in raw_windows:
            try:
                num = int(value)
            except (TypeError, ValueError):
                continue
            if 1 <= num <= 365 and num not in windows:
                windows.append(num)
    if not windows:
        windows = list(DEFAULT_COHORT_WINDOWS)
    windows = sorted(windows)

    return {
        "organization_id": row.get("organization_id") or organization_id,
        "timezone": tz_name,
        "ranking_thresholds": ranking,
        "workload_thresholds": workload,
        "cohort_windows": windows,
        "updated_by_operator_id": row.get("updated_by_operator_id"),
        "updated_at": row.get("updated_at"),
        "source": "stored",
    }


async def get_analytics_settings(db: Any, organization_id: Optional[str]) -> dict[str, Any]:
    if not organization_id:
        return default_settings(None)
    row = await db.fetchrow(
        """
        SELECT organization_id, timezone, ranking_thresholds_json,
               workload_thresholds_json, cohort_windows_json,
               updated_by_operator_id, updated_at
        FROM organization_analytics_settings
        WHERE organization_id = $1
        """,
        organization_id,
    )
    return normalize_settings(dict(row) if row else None, organization_id)


def validate_settings_update(payload: dict[str, Any], current: dict[str, Any]) -> dict[str, Any]:
    """Validate a partial settings update; raises ValueError on bad input."""
    import json

    result = {
        "timezone": current.get("timezone", DEFAULT_TIMEZONE),
        "ranking_thresholds": dict(current.get("ranking_thresholds", DEFAULT_RANKING_THRESHOLDS)),
        "workload_thresholds": dict(current.get("workload_thresholds", DEFAULT_WORKLOAD_THRESHOLDS)),
        "cohort_windows": list(current.get("cohort_windows", DEFAULT_COHORT_WINDOWS)),
    }
    if "timezone" in payload and payload["timezone"] is not None:
        tz_name = str(payload["timezone"]).strip()
        try:
            ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError, KeyError) as exc:
            raise ValueError("Unknown timezone; use an IANA timezone such as America/New_York.") from exc
        result["timezone"] = tz_name

    for field_name in ("ranking_thresholds", "workload_thresholds"):
        if field_name in payload and payload[field_name] is not None:
            incoming = payload[field_name]
            if not isinstance(incoming, dict):
                raise ValueError(f"{field_name} must be an object of non-negative integers.")
            for key, value in incoming.items():
                if key not in result[field_name]:
                    raise ValueError(f"Unknown threshold key '{key}'.")
                lo, hi = _THRESHOLD_RANGES[key]
                try:
                    num = int(value)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"Threshold '{key}' must be an integer.") from exc
                if num < lo or num > hi:
                    raise ValueError(f"Threshold '{key}' must be between {lo} and {hi}.")
                result[field_name][key] = num

    if "cohort_windows" in payload and payload["cohort_windows"] is not None:
        incoming = payload["cohort_windows"]
        if not isinstance(incoming, list) or not incoming:
            raise ValueError("cohort_windows must be a non-empty list of day counts.")
        windows: list[int] = []
        for value in incoming:
            try:
                num = int(value)
            except (TypeError, ValueError) as exc:
                raise ValueError("Cohort windows must be integers.") from exc
            if num < 1 or num > 365:
                raise ValueError("Cohort windows must be between 1 and 365 days.")
            if num not in windows:
                windows.append(num)
        result["cohort_windows"] = sorted(windows)
    return result


class AnalyticsSettingsService:
    def __init__(self, db: Any):
        self.db = db

    async def get(self, organization_id: Optional[str]) -> dict[str, Any]:
        return await get_analytics_settings(self.db, organization_id)

    async def update(
        self,
        organization_id: str,
        payload: dict[str, Any],
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        import json

        current = await get_analytics_settings(self.db, organization_id)
        validated = validate_settings_update(payload, current)
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO organization_analytics_settings (
                organization_id, timezone, ranking_thresholds_json,
                workload_thresholds_json, cohort_windows_json,
                updated_by_operator_id, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (organization_id) DO UPDATE SET
                timezone = EXCLUDED.timezone,
                ranking_thresholds_json = EXCLUDED.ranking_thresholds_json,
                workload_thresholds_json = EXCLUDED.workload_thresholds_json,
                cohort_windows_json = EXCLUDED.cohort_windows_json,
                updated_by_operator_id = EXCLUDED.updated_by_operator_id,
                updated_at = EXCLUDED.updated_at
            """,
            organization_id,
            validated["timezone"],
            json.dumps(validated["ranking_thresholds"], sort_keys=True),
            json.dumps(validated["workload_thresholds"], sort_keys=True),
            json.dumps(validated["cohort_windows"]),
            actor_operator_id,
            now,
        )
        return await get_analytics_settings(self.db, organization_id)
