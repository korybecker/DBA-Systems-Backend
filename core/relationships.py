"""
backend/core/relationships.py

Canonical relationship-lifecycle vocabulary, maintenance rules, and audit
helpers for agents and buyers (Phase 1 — Relationship Management,
Ownership and Campaign Foundations).

Relationship status answers "what is DBA's ongoing commercial relationship
with this contact". It is deliberately independent of campaign membership,
operational dialer queues, communication restrictions, buyer qualification,
and purchasing availability.

This module is the single Python source of truth for:
- status identifiers, labels, and definitions
- the temporary legacy input alias ('Active Deals' -> 'Active')
- structured status-change reason vocabularies
- maintenance check-in interval defaults and derivation
- persistence helpers (status history, legacy compatibility writes)
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.ownership import (
    ENTITY_AGENT,
    ENTITY_BUYER,
    auto_assign_ownership_if_unassigned,
)

# ── Status vocabulary ──────────────────────────────────────────────────────
RELATIONSHIP_STATUS_COLD = "Cold"
RELATIONSHIP_STATUS_NURTURE = "Nurture"
RELATIONSHIP_STATUS_ACTIVE = "Active"
RELATIONSHIP_STATUS_DORMANT = "Dormant"
RELATIONSHIP_STATUS_DISQUALIFIED = "Disqualified"

VALID_RELATIONSHIP_STATUSES: tuple[str, ...] = (
    RELATIONSHIP_STATUS_COLD,
    RELATIONSHIP_STATUS_NURTURE,
    RELATIONSHIP_STATUS_ACTIVE,
    RELATIONSHIP_STATUS_DORMANT,
    RELATIONSHIP_STATUS_DISQUALIFIED,
)

# Legacy input alias accepted for one release (migration 092 normalizes the
# stored agent value in place, so there is only one source of truth).
LEGACY_RELATIONSHIP_STATUS_ALIASES = {
    "active deals": RELATIONSHIP_STATUS_ACTIVE,
}

RELATIONSHIP_STATUS_LABELS = {
    RELATIONSHIP_STATUS_COLD: "Cold",
    RELATIONSHIP_STATUS_NURTURE: "Nurture",
    RELATIONSHIP_STATUS_ACTIVE: "Active",
    RELATIONSHIP_STATUS_DORMANT: "Dormant",
    RELATIONSHIP_STATUS_DISQUALIFIED: "Disqualified",
}

RELATIONSHIP_STATUS_DEFINITIONS = {
    RELATIONSHIP_STATUS_COLD: "No established ongoing business relationship exists.",
    RELATIONSHIP_STATUS_NURTURE: (
        "A relationship worth deliberately developing has been identified."
    ),
    RELATIONSHIP_STATUS_ACTIVE: (
        "An established ongoing business relationship exists with meaningful "
        "business potential or activity."
    ),
    RELATIONSHIP_STATUS_DORMANT: (
        "A previously established relationship currently requires less "
        "frequent attention or reactivation."
    ),
    RELATIONSHIP_STATUS_DISQUALIFIED: (
        "DBA has deliberately determined that pursuing this relationship is "
        "inappropriate or commercially unsuitable."
    ),
}

# Statuses that represent an established (or previously established) business
# relationship. Establishing one while unowned auto-assigns ownership to the
# acting representative; Dormant requires an established relationship already.
ESTABLISHED_RELATIONSHIP_STATUSES = frozenset(
    {
        RELATIONSHIP_STATUS_NURTURE,
        RELATIONSHIP_STATUS_ACTIVE,
        RELATIONSHIP_STATUS_DORMANT,
    }
)

# Transition targets that establish a previously unowned relationship.
AUTO_OWNERSHIP_STATUSES = frozenset(
    {RELATIONSHIP_STATUS_NURTURE, RELATIONSHIP_STATUS_ACTIVE}
)

# Maintenance check-in interval defaults (days). None = no recurring
# maintenance. Provisional values — centralized here (and exposed via
# GET /api/relationships/config) so they can be adjusted later.
MAINTENANCE_INTERVAL_DAYS: dict[str, Optional[int]] = {
    RELATIONSHIP_STATUS_COLD: None,
    RELATIONSHIP_STATUS_NURTURE: 45,
    RELATIONSHIP_STATUS_ACTIVE: 21,
    RELATIONSHIP_STATUS_DORMANT: 90,
    RELATIONSHIP_STATUS_DISQUALIFIED: None,
}

# Explicit check-in overrides survive Nurture/Active/Dormant transitions but
# are cleared when the relationship is no longer actively maintained.
MAINTENANCE_OVERRIDE_PRESERVED_STATUSES = frozenset(
    {
        RELATIONSHIP_STATUS_NURTURE,
        RELATIONSHIP_STATUS_ACTIVE,
        RELATIONSHIP_STATUS_DORMANT,
    }
)

# ── Structured reasons ─────────────────────────────────────────────────────
NURTURE_REASONS: tuple[tuple[str, str], ...] = (
    ("potential_future_inventory", "Potential future inventory"),
    ("interested_in_working_with_dba", "Interested in working with DBA"),
    ("requested_future_contact", "Requested future contact"),
    ("potential_investor_relationship", "Potential investor relationship"),
    ("future_purchasing_availability", "Future purchasing availability"),
    ("other", "Other"),
)

DISQUALIFICATION_REASONS: tuple[tuple[str, str], ...] = (
    ("irrelevant_business_activity", "Irrelevant business activity"),
    ("no_applicable_investment_interest", "No applicable investment interest"),
    ("invalid_commercial_fit", "Invalid commercial fit"),
    ("unwilling_to_work_with_dba", "Unwilling to work with DBA"),
    ("other", "Other"),
)

STATUS_REASON_VOCABULARIES: dict[str, list[dict[str, str]]] = {
    RELATIONSHIP_STATUS_NURTURE: [
        {"id": key, "label": label} for key, label in NURTURE_REASONS
    ],
    RELATIONSHIP_STATUS_DISQUALIFIED: [
        {"id": key, "label": label} for key, label in DISQUALIFICATION_REASONS
    ],
}

_VALID_REASON_IDS = {
    reason_id
    for entries in STATUS_REASON_VOCABULARIES.values()
    for reason_id in (entry["id"] for entry in entries)
}

REASON_REQUIRED_STATUSES = frozenset({RELATIONSHIP_STATUS_DISQUALIFIED})

# Entity table/column registry for agent + buyer relationship status.
RELATIONSHIP_ENTITIES = {
    ENTITY_AGENT: {
        "table": "agents",
        "owner_column": "owner_operator_id",
        "status_column": "connection_status",
    },
    ENTITY_BUYER: {
        "table": "buyers",
        "owner_column": "assigned_representative_id",
        "status_column": "relationship_status",
    },
}

# Legacy compatibility list ids derived from a relationship status. The
# relationship service syncs these one-way (status -> legacy list), never
# the reverse. Operational queues and durable campaign memberships are
# untouched by this compatibility mechanism.
STATUS_TO_LEGACY_LIST = {
    ENTITY_AGENT: {
        RELATIONSHIP_STATUS_NURTURE: "agent-nurture-list",
        RELATIONSHIP_STATUS_ACTIVE: "agent-active-deals-list",
    },
    ENTITY_BUYER: {
        RELATIONSHIP_STATUS_NURTURE: "buyer-nurture-list",
        RELATIONSHIP_STATUS_ACTIVE: "buyer-active-deals-list",
    },
}

RELATIONSHIP_LEGACY_LIST_IDS = {
    entity_type: frozenset(mapping.values())
    for entity_type, mapping in STATUS_TO_LEGACY_LIST.items()
}


class RelationshipValidationError(ValueError):
    """Raised when a relationship status change violates a business rule."""


class RelationshipReasonRequiredError(RelationshipValidationError):
    """Raised when Disqualification is requested without a reason."""


def normalize_relationship_status(value: Optional[str]) -> Optional[str]:
    """
    Normalize a relationship status input.

    Accepts canonical identifiers case-insensitively plus the temporary
    legacy alias 'Active Deals' -> 'Active'. Returns None for None/blank and
    raises ValueError for unknown values.
    """
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    lowered = cleaned.lower()
    if lowered in LEGACY_RELATIONSHIP_STATUS_ALIASES:
        return LEGACY_RELATIONSHIP_STATUS_ALIASES[lowered]
    for canonical in VALID_RELATIONSHIP_STATUSES:
        if canonical.lower() == lowered:
            return canonical
    raise ValueError(
        f"Invalid relationship status '{value}'. Expected one of: "
        + ", ".join(VALID_RELATIONSHIP_STATUSES)
    )


def normalize_legacy_status_only(canonical: str) -> str:
    """Return canonical status; helper for read-path normalization."""
    try:
        return normalize_relationship_status(canonical) or RELATIONSHIP_STATUS_COLD
    except ValueError:
        return canonical


def _validate_reason(status: str, reason: Optional[str]) -> Optional[str]:
    """Validate an optional/required structured reason for a status."""
    cleaned = (reason or "").strip() or None
    if status in REASON_REQUIRED_STATUSES and not cleaned:
        raise RelationshipReasonRequiredError(
            "A reason is required when disqualifying a relationship."
        )
    if cleaned is not None:
        if cleaned not in _VALID_REASON_IDS:
            raise RelationshipValidationError(
                f"Unknown relationship status reason '{reason}'."
            )
        vocabulary = STATUS_REASON_VOCABULARIES.get(status)
        if vocabulary and cleaned not in {entry["id"] for entry in vocabulary}:
            raise RelationshipValidationError(
                f"Reason '{reason}' is not valid for status '{status}'."
            )
    return cleaned


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _coerce_iso(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    parsed = _parse_iso(cleaned)
    if parsed is None:
        raise RelationshipValidationError("next_check_in_at must be an ISO 8601 date/time.")
    return parsed.astimezone(timezone.utc).isoformat()


def compute_maintenance_state(
    *,
    status: Optional[str],
    last_meaningful_interaction_at: Optional[str],
    relationship_established_at: Optional[str],
    next_check_in_at: Optional[str],
    next_commitment_at: Optional[str] = None,
    pending_commitment_times: Optional[list[str]] = None,
    now: Optional[datetime] = None,
) -> dict:
    """
    Derive the effective maintenance deadline / overdue state.

    - Explicit `next_check_in_at` overrides the computed default.
    - Otherwise the deadline is baseline + interval, where baseline is the
      most recent meaningful interaction, falling back to the relationship
      establishment date for a newly established relationship.
    - Pending scheduled commitments on the contact are classified into
      overdue vs upcoming. Any pending commitment suppresses a duplicate
      maintenance reminder, but overdue commitments are never reported as
      upcoming (`next_commitment_at` is the earliest UPCOMING commitment;
      overdue commitments are exposed separately).
    """
    now_dt = now or datetime.now(timezone.utc)
    canonical = normalize_legacy_status_only(status or RELATIONSHIP_STATUS_COLD)
    interval = MAINTENANCE_INTERVAL_DAYS.get(canonical)

    effective_due: Optional[datetime] = None
    override_dt = _parse_iso(next_check_in_at)
    if override_dt is not None:
        effective_due = override_dt
    elif interval is not None:
        baseline = _parse_iso(last_meaningful_interaction_at) or _parse_iso(
            relationship_established_at
        )
        if baseline is not None:
            effective_due = baseline + timedelta(days=interval)

    if pending_commitment_times is not None:
        parsed_times = [
            parsed
            for parsed in (_parse_iso(value) for value in pending_commitment_times)
            if parsed is not None
        ]
    else:
        single = _parse_iso(next_commitment_at)
        parsed_times = [single] if single is not None else []

    overdue_times = [t for t in parsed_times if t < now_dt]
    upcoming_times = [t for t in parsed_times if t >= now_dt]
    commitment_pending = bool(parsed_times)
    next_upcoming = min(upcoming_times) if upcoming_times else None
    next_overdue = min(overdue_times) if overdue_times else None
    overdue = bool(
        effective_due is not None
        and effective_due < now_dt
        and not commitment_pending
    )
    return {
        "maintenance_interval_days": interval,
        "maintenance_due_at": effective_due.isoformat() if effective_due else None,
        "maintenance_overdue": overdue,
        # Earliest UPCOMING commitment only — overdue commitments are never
        # mislabeled as upcoming.
        "next_commitment_at": next_upcoming.isoformat() if next_upcoming else None,
        "next_overdue_commitment_at": (
            next_overdue.isoformat() if next_overdue else None
        ),
        "commitment_pending": commitment_pending,
        "commitment_overdue": bool(overdue_times),
        "upcoming_commitment_count": len(upcoming_times),
        "overdue_commitment_count": len(overdue_times),
    }


def compute_derived_indicators(
    *,
    last_contacted_at: Optional[str],
    last_meaningful_interaction_at: Optional[str],
    status: Optional[str],
) -> dict:
    """
    Derive activity indicators that are reliably supported by existing data.

    Only activity-backed indicators are returned; commercial-history
    indicators (repeat opportunity producer, transacting relationship) are
    intentionally not manufactured in Phase 1.
    """
    contacted = bool(last_contacted_at)
    meaningful = bool(last_meaningful_interaction_at)
    return {
        "contact_attempted": contacted,
        "successfully_contacted": meaningful,
        "productive_relationship": meaningful,
        "uncontacted": not contacted,
    }


async def record_relationship_status_history(
    executor,
    *,
    organization_id: Optional[str],
    entity_type: str,
    entity_id: str,
    previous_status: Optional[str],
    new_status: str,
    reason: Optional[str] = None,
    notes: Optional[str] = None,
    changed_by_operator_id: Optional[str] = None,
    trigger_source: Optional[str] = None,
    previous_next_check_in_at: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
    source_call_log_id: Optional[str] = None,
    created_at: Optional[str] = None,
) -> None:
    """Persist one relationship-status transition audit row."""
    await executor.execute(
        """
        INSERT INTO relationship_status_history (
            id, organization_id, entity_type, entity_id,
            previous_status, new_status, reason, notes,
            changed_by_operator_id, trigger_source, metadata,
            previous_next_check_in_at, source_call_log_id, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
        """,
        str(uuid.uuid4()),
        organization_id,
        entity_type,
        entity_id,
        previous_status,
        new_status,
        reason,
        notes,
        changed_by_operator_id,
        trigger_source,
        json.dumps(metadata) if metadata else None,
        previous_next_check_in_at,
        source_call_log_id,
        created_at or datetime.now(timezone.utc).isoformat(),
    )


async def get_relationship_status_history(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str] = None,
    limit: int = 100,
) -> list[dict]:
    """Return relationship-status history newest-first for an entity."""
    org_clause = " AND h.organization_id = $3" if organization_id else ""
    params: list[Any] = [entity_type, entity_id]
    if organization_id:
        params.append(organization_id)
    params.append(max(1, min(int(limit), 200)))
    limit_idx = len(params)
    rows = await executor.fetch(
        f"""
        SELECT h.*,
               TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, ''))
                   AS changed_by_name
        FROM relationship_status_history h
        LEFT JOIN operators op
          ON op.id = h.changed_by_operator_id AND op.deleted_at IS NULL
        WHERE h.entity_type = $1 AND h.entity_id = $2{org_clause}
        ORDER BY h.created_at DESC, h.id DESC
        LIMIT ${limit_idx}
        """,
        *params,
    )
    result = []
    for row in rows:
        entry = dict(row)
        metadata = entry.get("metadata")
        if isinstance(metadata, str) and metadata:
            try:
                entry["metadata"] = json.loads(metadata)
            except (ValueError, TypeError):
                pass
        result.append(entry)
    return result


async def apply_relationship_status_change(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    existing: dict,
    new_status: str,
    actor_operator_id: Optional[str] = None,
    actor_role: Optional[str] = None,
    actor_username: Optional[str] = None,
    reason: Optional[str] = None,
    notes: Optional[str] = None,
    next_check_in_at: Any = "__unset__",
    trigger_source: str = "manual",
    source_call_log_id: Optional[str] = None,
    now: Optional[str] = None,
) -> dict:
    """
    Apply one explicit relationship-status transition with full auditing.

    - Validates canonical vocabulary and reason rules.
    - Establishes the relationship (and auto-assigns ownership atomically when
      unowned and the acting operator is eligible) for Nurture/Active.
    - Preserves the explicit maintenance override across Nurture/Active/
      Dormant and clears it on Cold/Disqualified (history records the old
      value so audit data is never lost).
    - Synchronizes the legacy relationship system list one-way for
      compatibility; operational queues and durable campaign memberships are
      untouched.
    - Writes the unified relationship_status_history row and mirrors the
      legacy agent_status_history row for agents so existing reporting keeps
      working.
    """
    config = RELATIONSHIP_ENTITIES.get(entity_type)
    if config is None:
        raise ValueError(f"Unsupported relationship entity type: {entity_type}")
    table = config["table"]
    status_column = config["status_column"]

    canonical_input = normalize_relationship_status(new_status)
    if canonical_input is None:
        raise RelationshipValidationError("Relationship status is required.")
    previous_raw = existing.get(status_column)
    previous_status = normalize_legacy_status_only(
        previous_raw or RELATIONSHIP_STATUS_COLD
    )

    cleaned_reason = _validate_reason(canonical_input, reason)
    cleaned_notes = (notes or "").strip() or None

    timestamp = now or datetime.now(timezone.utc).isoformat()
    override_provided = next_check_in_at != "__unset__"
    previous_override = existing.get("next_check_in_at")
    current_override = previous_override

    if override_provided:
        current_override = _coerce_iso(next_check_in_at)

    if canonical_input in (RELATIONSHIP_STATUS_COLD, RELATIONSHIP_STATUS_DISQUALIFIED):
        current_override = None

    status_changed = canonical_input != previous_status

    update_parts = [
        f"{status_column} = $1",
        "relationship_status_changed_at = $2",
        "updated_at = $2",
    ]
    params: list[Any] = [canonical_input, timestamp]
    param_idx = 3

    established_at = existing.get("relationship_established_at")
    if canonical_input in ESTABLISHED_RELATIONSHIP_STATUSES and not established_at:
        established_at = timestamp
    update_parts.append(f"relationship_established_at = ${param_idx}")
    params.append(established_at)
    param_idx += 1

    if status_changed or reason is not None or notes is not None:
        update_parts.append(f"relationship_status_reason = ${param_idx}")
        params.append(
            cleaned_reason
            if (status_changed or reason is not None)
            else existing.get("relationship_status_reason")
        )
        param_idx += 1
        update_parts.append(f"relationship_status_notes = ${param_idx}")
        params.append(
            cleaned_notes
            if notes is not None
            else existing.get("relationship_status_notes")
        )
        param_idx += 1

    if override_provided or (
        canonical_input in (RELATIONSHIP_STATUS_COLD, RELATIONSHIP_STATUS_DISQUALIFIED)
        and previous_override
    ):
        update_parts.append(f"next_check_in_at = ${param_idx}")
        params.append(current_override)
        param_idx += 1

    # Legacy one-way compatibility sync (relationship status -> system list).
    # Phase 3 dynamic relationship views replace list-backed placement; stop
    # overwriting the campaign pointer when work queues are enabled.
    from core.feature_flags import work_queues_enabled
    current_list_id = existing.get("list_id")
    legacy_lists = RELATIONSHIP_LEGACY_LIST_IDS.get(entity_type, frozenset())
    target_list = STATUS_TO_LEGACY_LIST.get(entity_type, {}).get(canonical_input)
    if not work_queues_enabled() and target_list and current_list_id != target_list:
        update_parts.append(f"list_id = ${param_idx}")
        params.append(target_list)
        param_idx += 1
    elif (
        not work_queues_enabled()
        and not target_list
        and current_list_id in legacy_lists
    ):
        update_parts.append(f"list_id = ${param_idx}")
        params.append(None)
        param_idx += 1

    params.append(entity_id)
    id_idx = param_idx
    param_idx += 1
    org_clause = ""
    if organization_id:
        org_clause = f" AND organization_id = ${param_idx}"
        params.append(organization_id)

    await executor.execute(
        f"""
        UPDATE {table}
        SET {', '.join(update_parts)}
        WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
        """,
        *params,
    )

    if status_changed:
        await record_relationship_status_history(
            executor,
            organization_id=organization_id,
            entity_type=entity_type,
            entity_id=entity_id,
            previous_status=previous_status,
            new_status=canonical_input,
            reason=cleaned_reason,
            notes=cleaned_notes,
            changed_by_operator_id=actor_operator_id,
            trigger_source=trigger_source,
            previous_next_check_in_at=previous_override,
            source_call_log_id=source_call_log_id,
            created_at=timestamp,
        )
        if entity_type == ENTITY_AGENT:
            # Mirror the legacy funnel-history table for existing reporting
            # compatibility. Centralized here so no other writer can diverge.
            await executor.execute(
                """
                INSERT INTO agent_status_history
                    (id, agent_id, from_status, to_status, operator_id, changed_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                str(uuid.uuid4()),
                entity_id,
                previous_raw,
                canonical_input,
                actor_username,
                timestamp,
            )

    if canonical_input in ESTABLISHED_RELATIONSHIP_STATUSES:
        # Establishing Nurture/Active/Dormant closes any active outreach
        # allocation while ownership remains with the relationship owner.
        try:
            await executor.execute(
                """
                UPDATE work_allocations
                SET state = 'relationship_established', closed_at = $3,
                    closed_by_operator_id = $4, close_reason = 'relationship_established'
                WHERE entity_type = $1 AND entity_id = $2 AND state = 'active'
                """,
                entity_type, entity_id, timestamp, actor_operator_id,
            )
        except Exception:
            pass

    ownership_assigned = False
    if (
        canonical_input in AUTO_OWNERSHIP_STATUSES
        and not existing.get(config["owner_column"])
    ):
        ownership_assigned = await auto_assign_ownership_if_unassigned(
            executor,
            entity_type=entity_type,
            entity_id=entity_id,
            organization_id=organization_id,
            actor_operator_id=actor_operator_id,
            trigger_source=f"relationship_status:{canonical_input}",
        )

    return {
        "changed": status_changed,
        "status": canonical_input,
        "previous_status": previous_status,
        "ownership_assigned": ownership_assigned,
        "next_check_in_at": current_override,
    }


def build_relationship_config() -> dict:
    """Shared contract payload consumed by the frontend for labels/rules."""
    return {
        "statuses": [
            {
                "id": status,
                "label": RELATIONSHIP_STATUS_LABELS[status],
                "definition": RELATIONSHIP_STATUS_DEFINITIONS[status],
                "default_maintenance_interval_days": MAINTENANCE_INTERVAL_DAYS[status],
                "preserves_check_in_override": status
                in MAINTENANCE_OVERRIDE_PRESERVED_STATUSES,
            }
            for status in VALID_RELATIONSHIP_STATUSES
        ],
        "reasons": STATUS_REASON_VOCABULARIES,
        "reason_required_statuses": sorted(REASON_REQUIRED_STATUSES),
        "auto_ownership_statuses": sorted(AUTO_OWNERSHIP_STATUSES),
        "legacy_status_aliases": {"Active Deals": RELATIONSHIP_STATUS_ACTIVE},
        "established_statuses": sorted(ESTABLISHED_RELATIONSHIP_STATUSES),
    }


async def hydrate_relationship_state(
    executor,
    *,
    entity_type: str,
    organization_id: Optional[str],
    rows: list[dict],
    id_key: str = "id",
    now: Optional[datetime] = None,
) -> list[dict]:
    """
    Attach derived maintenance and activity indicators to agent/buyer rows.

    Loads the earliest pending scheduled commitment per contact in one query
    and computes the effective maintenance deadline. Mutates and returns rows
    for convenience.
    """
    if not rows:
        return rows
    entity_key = "agent_id" if entity_type == ENTITY_AGENT else "buyer_id"
    ids = [row.get(id_key) for row in rows if row.get(id_key)]
    commitments_by_entity: dict[str, list[dict]] = {}
    now_dt = now or datetime.now(timezone.utc)
    if ids:
        try:
            event_rows = await executor.fetch(
                f"""
                SELECT ev.id, ev.{entity_key} AS entity_id, ev.event_time,
                       ev.assigned_operator_id,
                       TRIM(COALESCE(assigned.first_name, '') || ' ' || COALESCE(assigned.last_name, ''))
                           AS assigned_operator_name,
                       ev.assigned_by_operator_id,
                       TRIM(COALESCE(assigner.first_name, '') || ' ' || COALESCE(assigner.last_name, ''))
                           AS assigner_name,
                       ev.operator_id AS created_by_username,
                       creator.id AS creator_operator_id,
                       TRIM(COALESCE(creator.first_name, '') || ' ' || COALESCE(creator.last_name, ''))
                           AS creator_name,
                       ev.assigned_at, ev.created_at, ev.outcome_notes AS notes
                FROM events ev
                LEFT JOIN operators assigned
                  ON assigned.id = ev.assigned_operator_id AND assigned.deleted_at IS NULL
                LEFT JOIN operators assigner
                  ON assigner.id = ev.assigned_by_operator_id AND assigner.deleted_at IS NULL
                LEFT JOIN operators creator
                  ON creator.username = ev.operator_id AND creator.deleted_at IS NULL
                WHERE ev.{entity_key} = ANY($1::TEXT[])
                  AND ev.status = 'Pending'
                  AND ev.deleted_at IS NULL
                ORDER BY ev.event_time ASC, ev.id ASC
                """,
                ids,
            )
            for event_row in event_rows:
                entry = dict(event_row)
                event_dt = _parse_iso(entry.get("event_time"))
                assigned_name = (entry.get("assigned_operator_name") or "").strip() or None
                scheduled_by = (
                    (entry.get("assigner_name") or "").strip()
                    or (entry.get("creator_name") or "").strip()
                    or entry.get("created_by_username")
                    or None
                )
                commitment = {
                    "id": entry["id"],
                    "event_time": entry.get("event_time"),
                    "is_overdue": bool(event_dt is not None and event_dt < now_dt),
                    "status": (
                        "overdue"
                        if event_dt is not None and event_dt < now_dt
                        else "upcoming"
                    ),
                    "assigned_operator_id": entry.get("assigned_operator_id"),
                    "assigned_operator_name": assigned_name,
                    "scheduled_by_operator_id": (
                        entry.get("assigned_by_operator_id")
                        or entry.get("creator_operator_id")
                    ),
                    "scheduled_by_name": scheduled_by,
                    "scheduled_at": entry.get("assigned_at") or entry.get("created_at"),
                    "notes": entry.get("notes"),
                }
                commitments_by_entity.setdefault(entry.get("entity_id"), []).append(
                    commitment
                )
        except Exception:
            commitments_by_entity = {}

    config = RELATIONSHIP_ENTITIES[entity_type]
    status_column = config["status_column"]
    for row in rows:
        normalized_status = normalize_legacy_status_only(
            row.get(status_column) or RELATIONSHIP_STATUS_COLD
        )
        if status_column == "connection_status":
            row["connection_status"] = normalized_status
        else:
            row["relationship_status"] = normalized_status
        row["relationship_status"] = normalized_status
        commitments = commitments_by_entity.get(row.get(id_key), [])
        state = compute_maintenance_state(
            status=normalized_status,
            last_meaningful_interaction_at=row.get("last_meaningful_interaction_at"),
            relationship_established_at=row.get("relationship_established_at"),
            next_check_in_at=row.get("next_check_in_at"),
            pending_commitment_times=[
                commitment["event_time"]
                for commitment in commitments
                if commitment.get("event_time")
            ],
            now=now_dt,
        )
        row.update(state)
        row["pending_commitments"] = commitments
        row.update(
            compute_derived_indicators(
                last_contacted_at=row.get("last_contacted_at"),
                last_meaningful_interaction_at=row.get(
                    "last_meaningful_interaction_at"
                ),
                status=normalized_status,
            )
        )
    return rows
