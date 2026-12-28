"""
backend/core/role_history.py

Prospective operator role/responsibility snapshots and event-time role-family
resolution for Phase 4 performance analytics.

Responsibilities determine relevant performance metrics, never permissions.
Snapshots are opened when an operator's affiliations change and closed when a
new snapshot supersedes them. Historical events are grouped only by a snapshot
covering the event timestamp; periods with no snapshot remain explicitly
unspecified instead of being retroactively attributed to current roles.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import uuid
from typing import Any, Optional

from core.departments import (
    DEPARTMENT_ACQUISITIONS,
    DEPARTMENT_ADMINISTRATION,
    DEPARTMENT_DISPOSITIONS,
    DEPARTMENT_TRANSACTION_COORDINATION,
    PRESET_ACQUISITIONS_APPOINTMENT_SETTER,
    PRESET_ADMINISTRATOR,
    PRESET_DISPOSITIONS_REP,
    PRESET_FULL_CYCLE_ACQUISITIONS_REP,
    PRESET_TRANSACTION_COORDINATOR,
)

ROLE_UNSPECIFIED = "unspecified"
ROLE_APPOINTMENT_SETTER = PRESET_ACQUISITIONS_APPOINTMENT_SETTER
ROLE_FULL_CYCLE = PRESET_FULL_CYCLE_ACQUISITIONS_REP
ROLE_DISPOSITIONS = PRESET_DISPOSITIONS_REP
ROLE_TRANSACTION_COORDINATOR = PRESET_TRANSACTION_COORDINATOR
ROLE_ADMINISTRATOR = PRESET_ADMINISTRATOR

ROLE_LABELS: dict[str, str] = {
    ROLE_APPOINTMENT_SETTER: "Acquisitions Appointment Setter",
    ROLE_FULL_CYCLE: "Full-Cycle Acquisitions Representative",
    ROLE_DISPOSITIONS: "Dispositions Representative",
    ROLE_TRANSACTION_COORDINATOR: "Transaction Coordinator",
    ROLE_ADMINISTRATOR: "Administrator",
    ROLE_UNSPECIFIED: "Unspecified role",
}

ROLE_ORDER: tuple[str, ...] = (
    ROLE_APPOINTMENT_SETTER,
    ROLE_FULL_CYCLE,
    ROLE_DISPOSITIONS,
    ROLE_TRANSACTION_COORDINATOR,
    ROLE_ADMINISTRATOR,
)

_FULL_CYCLE_RESPONSIBILITIES = {
    "underwriting",
    "offer_preparation",
    "offer_negotiation",
    "contract_acquisition",
}
_APPOINTMENT_SETTER_RESPONSIBILITIES = {
    "agent_outreach",
    "seller_outreach",
    "relationship_management",
    "preliminary_lead_qualification",
    "appointment_setting",
}
_DISPOSITIONS_RESPONSIBILITIES = {
    "buyer_outreach",
    "buyer_qualification",
    "buyer_relationship_management",
    "deal_marketing",
    "buyer_negotiation",
    "assignment_coordination",
}
_TC_RESPONSIBILITIES = {"transaction_management", "closing_coordination"}
_ADMIN_RESPONSIBILITIES = {"employee_management", "operational_oversight"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_list(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [str(item) for item in parsed]
    except (TypeError, ValueError):
        pass
    return []


def resolve_role_families(
    responsibilities: list[str] | tuple[str, ...] | None,
    department_ids: list[str] | tuple[str, ...] | None = None,
    primary_department: Optional[str] = None,
) -> list[str]:
    """Map recorded responsibilities/departments to comparable role families.

    Multiple responsibilities intentionally produce multiple role families.
    A full-cycle acquisition representative is not double-counted as an
    appointment setter merely because the full-cycle preset includes
    appointment-setting responsibilities; appointment-setter metrics remain a
    role view for employees whose responsibilities are in that family.
    """
    resp = {str(r) for r in (responsibilities or [])}
    depts = {str(d) for d in (department_ids or [])}
    if primary_department:
        depts.add(str(primary_department))

    roles: list[str] = []
    is_full_cycle = bool(resp & _FULL_CYCLE_RESPONSIBILITIES)
    is_setter = bool(resp & _APPOINTMENT_SETTER_RESPONSIBILITIES)
    if is_full_cycle:
        roles.append(ROLE_FULL_CYCLE)
    if is_setter and not is_full_cycle:
        roles.append(ROLE_APPOINTMENT_SETTER)
    if (resp & _DISPOSITIONS_RESPONSIBILITIES) or DEPARTMENT_DISPOSITIONS in depts:
        roles.append(ROLE_DISPOSITIONS)
    if (resp & _TC_RESPONSIBILITIES) or DEPARTMENT_TRANSACTION_COORDINATION in depts:
        roles.append(ROLE_TRANSACTION_COORDINATOR)
    if (resp & _ADMIN_RESPONSIBILITIES) or DEPARTMENT_ADMINISTRATION in depts:
        roles.append(ROLE_ADMINISTRATOR)
    if not roles:
        # A department-only acquisitions affiliation with no responsibility
        # detail is not enough to distinguish setter vs full-cycle.
        if DEPARTMENT_ACQUISITIONS in depts:
            return [ROLE_UNSPECIFIED]
        return [ROLE_UNSPECIFIED]
    return roles


def role_families_for_snapshot(snapshot: dict[str, Any] | None) -> list[str]:
    if not snapshot:
        return [ROLE_UNSPECIFIED]
    responsibilities = _json_list(
        snapshot.get("responsibility_ids_json")
        if "responsibility_ids_json" in snapshot
        else snapshot.get("responsibilities")
    )
    departments = _json_list(
        snapshot.get("department_ids_json")
        if "department_ids_json" in snapshot
        else snapshot.get("departments")
    )
    return resolve_role_families(
        responsibilities,
        departments,
        snapshot.get("primary_department"),
    )


def roles_at_time(
    snapshots: list[dict[str, Any]],
    at_iso: Optional[str],
) -> list[str]:
    """Resolve role families from snapshots covering an event timestamp."""
    if not at_iso:
        return [ROLE_UNSPECIFIED]
    try:
        at_dt = datetime.fromisoformat(str(at_iso).replace("Z", "+00:00"))
        if at_dt.tzinfo is None:
            at_dt = at_dt.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return [ROLE_UNSPECIFIED]

    match: dict[str, Any] | None = None
    for snap in snapshots:
        try:
            start_raw = snap.get("effective_from")
            if not start_raw:
                continue
            start = datetime.fromisoformat(str(start_raw).replace("Z", "+00:00"))
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            end = None
            if snap.get("effective_to"):
                end = datetime.fromisoformat(
                    str(snap["effective_to"]).replace("Z", "+00:00")
                )
                if end.tzinfo is None:
                    end = end.replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            continue
        if start <= at_dt and (end is None or at_dt < end):
            if match is None or start >= datetime.fromisoformat(
                str(match.get("effective_from")).replace("Z", "+00:00")
            ):
                match = snap
    return role_families_for_snapshot(match)


def _normalized_snapshot(
    primary_department: Optional[str],
    departments: list[str],
    responsibilities: list[str],
) -> tuple[Optional[str], list[str], list[str]]:
    return (
        primary_department,
        sorted({str(d) for d in departments if d}),
        sorted({str(r) for r in responsibilities if r}),
    )


async def record_role_snapshot(
    conn: Any,
    *,
    organization_id: Optional[str],
    operator_id: str,
    primary_department: Optional[str],
    departments: list[str],
    responsibilities: list[str],
    changed_by_operator_id: Optional[str] = None,
    change_source: str = "admin_update",
    effective_from: Optional[str] = None,
    force: bool = False,
) -> Optional[str]:
    """Append a role snapshot, closing the prior active snapshot.

    Returns the new snapshot id, or None when the active snapshot already
    matches (idempotent no-op).
    """
    now = _now_iso()
    effective = effective_from or now
    normalized = _normalized_snapshot(primary_department, departments, responsibilities)

    previous = await conn.fetchrow(
        """
        SELECT id, primary_department, department_ids_json,
               responsibility_ids_json, effective_from
        FROM operator_role_history
        WHERE operator_id = $1 AND effective_to IS NULL
        ORDER BY effective_from DESC, created_at DESC
        LIMIT 1
        """,
        operator_id,
    )
    if previous and not force:
        prev_tuple = _normalized_snapshot(
            previous.get("primary_department"),
            _json_list(previous.get("department_ids_json")),
            _json_list(previous.get("responsibility_ids_json")),
        )
        if prev_tuple == normalized:
            return None

    if previous is not None:
        # If we are inserting an explicitly backdated synthetic snapshot, use
        # the caller's effective timestamp as boundary; otherwise close now.
        close_at = effective
        await conn.execute(
            "UPDATE operator_role_history SET effective_to = $1 WHERE id = $2",
            close_at,
            previous["id"],
        )

    snapshot_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO operator_role_history (
            id, organization_id, operator_id, primary_department,
            department_ids_json, responsibility_ids_json, effective_from,
            effective_to, changed_by_operator_id, change_source, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, $9, $10)
        """,
        snapshot_id,
        organization_id,
        operator_id,
        primary_department,
        json.dumps(normalized[1]),
        json.dumps(normalized[2]),
        effective,
        changed_by_operator_id,
        change_source,
        now,
    )
    return snapshot_id


async def load_role_snapshots(
    conn: Any,
    operator_ids: list[str],
    *,
    organization_id: Optional[str] = None,
) -> dict[str, list[dict[str, Any]]]:
    if not operator_ids:
        return {}
    rows = await conn.fetch(
        """
        SELECT id, organization_id, operator_id, primary_department,
               department_ids_json, responsibility_ids_json, effective_from,
               effective_to, changed_by_operator_id, change_source, created_at
        FROM operator_role_history
        WHERE operator_id = ANY($1::text[])
          AND ($2::text IS NULL OR organization_id = $2)
        ORDER BY operator_id, effective_from ASC, created_at ASC
        """,
        operator_ids,
        organization_id,
    )
    grouped: dict[str, list[dict[str, Any]]] = {oid: [] for oid in operator_ids}
    for row in rows:
        r = dict(row)
        grouped.setdefault(r["operator_id"], []).append(r)
    return grouped
