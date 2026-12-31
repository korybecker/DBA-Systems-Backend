"""
backend/commitments/service.py

Phase 5B canonical commitment read model. Aggregates authoritative open
commitments for an operator across agents, buyers and seller prospects:
callbacks, SMS response obligations, SMS conversation commitments, explicit
calendar commitments, parked-contact reviews and derived relationship
check-ins. Responsibility uses actual assignment first (never silently
transfers relationship ownership). Lifecycle uses linked event state as
authoritative for scheduled occurrences so stale SMS commitment rows cannot
produce phantom or stale deadlines. No writes occur here.
"""

from __future__ import annotations

import logging
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics.settings import DEFAULT_TIMEZONE, get_analytics_settings
from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.feature_flags import phase5d_enabled, phase5e_enabled
from core.relationships import compute_maintenance_state
from deals.ownership import acquisition_owner_sql, effective_task_owner_sql, live_department_owner_sql
from deals.permissions import permissions_for_scope, resolve_deal_scope
from inventory.eligibility import ENTITY_CONFIG, normalize_domain
from sms.response import SmsResponseService
from sms.workflow import response_deadline_for

FOLLOW_UP_HORIZON_DAYS = 7
DOMAINS = ("agent", "buyer", "lead")
# Deal-specific commitments are collected from the lead entity's canonical
# Phase 5D projection but are authorized by departmental responsibility or
# explicit task ownership, not by lead-directory access.
DEAL_COMMITMENT_TYPES = frozenset({
    "deal_handoff",
    "transaction_task",
    "assignment_execution",
})
_BUYER_DETAIL_KEYS = frozenset({
    "buyer_id", "buyer_name", "buyer_email", "buyer_phone",
})
logger = logging.getLogger(__name__)


def _strip_buyer_details(value: Any) -> Any:
    """Recursively remove buyer detail keys from commitment evidence/metadata."""
    if isinstance(value, dict):
        return {
            key: _strip_buyer_details(item)
            for key, item in value.items()
            if str(key).lower() not in _BUYER_DETAIL_KEYS
        }
    if isinstance(value, list):
        return [_strip_buyer_details(item) for item in value]
    return value


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        text = str(value).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _zoneinfo(tz_name: Optional[str]) -> tuple[str, ZoneInfo]:
    name = (tz_name or DEFAULT_TIMEZONE or "America/New_York").strip() or DEFAULT_TIMEZONE
    try:
        return name, ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        return DEFAULT_TIMEZONE, ZoneInfo(DEFAULT_TIMEZONE)


async def _organization_timezone(db, organization_id: Optional[str]) -> str:
    settings = await get_analytics_settings(db, organization_id)
    tz_name = settings.get("timezone") or DEFAULT_TIMEZONE
    tz_name, _ = _zoneinfo(tz_name)
    return tz_name


def _local_day_bounds(now_dt: datetime, tz_name: Optional[str]) -> tuple[datetime, datetime]:
    """UTC bounds for the current local calendar day in the organization timezone."""
    _, tz = _zoneinfo(tz_name)
    local_now = now_dt.astimezone(tz)
    local_date = local_now.date()
    next_date = local_date + timedelta(days=1)
    start_local = datetime(local_date.year, local_date.month, local_date.day, tzinfo=tz)
    end_local = datetime(next_date.year, next_date.month, next_date.day, tzinfo=tz)
    return start_local.astimezone(timezone.utc), end_local.astimezone(timezone.utc)


def _sms_kind(entity: str) -> str:
    return "prospect" if entity == "lead" else entity


def _kind_to_entity(kind: str) -> Optional[str]:
    if kind in ("lead", "prospect"):
        return "lead"
    if kind in ("agent", "buyer"):
        return kind
    return None


def _contact_href(entity: str, contact_id: str) -> str:
    if entity == "agent":
        return f"/agents?agent={contact_id}"
    if entity == "buyer":
        return f"/buyers/{contact_id}"
    return f"/leads/{contact_id}"


async def _settings_for(db, org_id: str, cache: dict) -> dict:
    if org_id not in cache:
        cache[org_id] = await SmsResponseService(db).get_settings(org_id)
    return cache[org_id]


def _base_entry(
    *,
    commitment_id: str,
    entity: str,
    contact_id: str,
    canonical_type: str,
    legacy_type: str,
    label: str,
    responsible_operator_id: Optional[str],
    deadline: Optional[datetime],
    created_at: Optional[str],
    source_entity: str,
    source_record_id: str,
    detail_href: str,
    action_url: str,
    status: str,
    immediate: bool = False,
    relationship_owner_id: Optional[str] = None,
    assigning_operator_id: Optional[str] = None,
    scheduled_for: Optional[str] = None,
    business_hours: bool = False,
    timezone_name: str = "UTC",
    evidence: Optional[dict[str, Any]] = None,
    metadata: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    return {
        "commitment_id": commitment_id,
        "type": canonical_type,
        "commitment_type": legacy_type,
        "label": label,
        "status": status,
        "immediate": bool(immediate),
        "contact_type": entity,
        "contact_id": contact_id,
        "assigned_operator_id": responsible_operator_id,
        "assigning_operator_id": assigning_operator_id,
        "relationship_owner_id": relationship_owner_id,
        "created_at": created_at,
        "scheduled_for": scheduled_for,
        "deadline": deadline.isoformat() if deadline else None,
        "source_entity": source_entity,
        "source_record_id": source_record_id,
        "detail_href": detail_href,
        "action_url": action_url,
        "business_hours": business_hours,
        "timezone": timezone_name,
        "evidence": evidence or {},
        "metadata": metadata or {},
    }


async def collect_operator_commitments_set(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_ids: list[str],
    now: Optional[datetime] = None,
    include_beyond_horizon: bool = False,
) -> list[dict[str, Any]]:
    """Set-based canonical open commitments for one or more operators in a domain.

    All queries are constant-count regardless of the number of operators; this
    is the single source for individual My Work/API reads and Phase 4 Analytics
    bulk workload calculations.
    """
    ops = [op for op in dict.fromkeys(operator_ids or []) if op]
    if not ops:
        return []
    entity = normalize_domain(entity)
    cfg = ENTITY_CONFIG[entity]
    table = cfg["table"]
    owner_col = cfg["owner_col"]
    event_col = cfg["event_col"]
    org = organization_id
    now_dt = (now or _now()).astimezone(timezone.utc)
    horizon_dt = now_dt + timedelta(days=FOLLOW_UP_HORIZON_DAYS)
    entries: list[dict[str, Any]] = []

    # ── 1. Open callback obligations ─────────────────────────────────────
    callback_rows = await db.fetch(
        f"""
        SELECT o.id, o.state, o.first_required_attention_at, o.scheduled_for,
               o.scheduled_event_id, o.created_by_operator_id,
               o.scheduled_by_operator_id, o.created_at,
               o.assigned_operator_id AS obligation_assignee,
               COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id, c.{owner_col} AS relationship_owner_id,
               o.organization_id, o.scheduled_for AS obligation_scheduled_for,
               e.event_time AS scheduled_event_time, e.status AS scheduled_event_status
        FROM communication_obligations o
        JOIN {table} c ON c.id = o.contact_id
                       AND c.organization_id = o.organization_id
                       AND c.deleted_at IS NULL
        LEFT JOIN events e ON e.id = o.scheduled_event_id AND e.deleted_at IS NULL
        WHERE o.kind = 'callback'
          AND o.state IN ('needs_callback', 'scheduled')
          AND o.merged_into_obligation_id IS NULL
          AND c.organization_id = $1
          AND COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
        """,
        org, ops,
    )
    for row in callback_rows:
        if row["state"] == "needs_callback":
            deadline = now_dt
            legacy = "callback_now"
            label = "Callback needed"
            immediate = True
            status = "needs_callback"
        else:
            deadline = _parse_dt(row.get("scheduled_for") or row.get("scheduled_event_time"))
            if not deadline:
                continue
            legacy = "callback_scheduled"
            label = "Scheduled callback"
            immediate = False
            status = "scheduled"
        entries.append(_base_entry(
            commitment_id=f"callback:{row['id']}",
            entity=entity,
            contact_id=row["entity_id"],
            canonical_type="callback",
            legacy_type=legacy,
            label=label,
            responsible_operator_id=row.get("responsible"),
            deadline=deadline,
            created_at=row.get("created_at"),
            source_entity="communication_obligation",
            source_record_id=row["id"],
            detail_href=f"/calls?obligation={row['id']}",
            action_url="/calls?view=callbacks",
            status=status,
            immediate=immediate,
            relationship_owner_id=row.get("relationship_owner_id"),
            assigning_operator_id=row.get("scheduled_by_operator_id") or row.get("created_by_operator_id"),
            scheduled_for=(
                (row.get("scheduled_for") or row.get("scheduled_event_time"))
                if row["state"] == "scheduled" else None
            ),
            evidence={
                "scheduled_event_id": row.get("scheduled_event_id"),
                "scheduled_event_status": row.get("scheduled_event_status"),
                "first_required_attention_at": row.get("first_required_attention_at"),
            },
            metadata={
                "obligation_state": row.get("state"),
                "legacy_commitment_type": legacy,
            },
        ))

    # ── 2. SMS response obligations (business-hours SLA) ─────────────────
    sms_kind = _sms_kind(entity)
    settings_cache: dict[str, dict] = {}
    response_rows = await db.fetch(
        f"""
        SELECT o.id, o.conversation_id, o.state, o.created_at,
               COALESCE(o.cycle_started_at, o.first_required_attention_at) AS cycle_start,
               COALESCE(conv.assigned_operator_id, c.{owner_col}) AS responsible,
               conv.assigned_operator_id AS conversation_assignee,
               c.id AS entity_id, c.{owner_col} AS relationship_owner_id,
               o.organization_id
        FROM communication_obligations o
        JOIN sms_conversations conv ON conv.id = o.conversation_id AND conv.deleted_at IS NULL
        LEFT JOIN {table} c ON c.id = conv.entity_id
                           AND c.organization_id = o.organization_id
                           AND c.deleted_at IS NULL
        WHERE o.kind = 'message_response'
          AND o.state = 'needs_response'
          AND o.merged_into_obligation_id IS NULL
          AND conv.entity_kind = $3
          AND o.organization_id = $1
          AND c.id IS NOT NULL
          AND COALESCE(conv.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
        """,
        org, ops, sms_kind,
    )
    for row in response_rows:
        settings = await _settings_for(db, row["organization_id"], settings_cache)
        deadline_iso = response_deadline_for(row["cycle_start"], settings)
        deadline = _parse_dt(deadline_iso)
        if not deadline:
            continue
        sla_meta = {
            "timezone": settings.get("timezone") or "America/New_York",
            "business_days": settings.get("business_days"),
            "business_start_minutes": settings.get("business_start_minutes"),
            "business_end_minutes": settings.get("business_end_minutes"),
            "response_threshold_minutes": settings.get("response_threshold_minutes"),
            "overdue_monitoring_enabled": settings.get("overdue_monitoring_enabled"),
        }
        entries.append(_base_entry(
            commitment_id=f"sms_response:{row['id']}",
            entity=entity,
            contact_id=row["entity_id"],
            canonical_type="sms_response",
            legacy_type="text_response",
            label="Text response due",
            responsible_operator_id=row.get("responsible"),
            deadline=deadline,
            created_at=row.get("created_at"),
            source_entity="communication_obligation",
            source_record_id=row["id"],
            detail_href=f"/messages?conversation={row['conversation_id']}",
            action_url=f"/messages?conversation={row['conversation_id']}",
            status="needs_response",
            relationship_owner_id=row.get("relationship_owner_id"),
            scheduled_for=None,
            business_hours=True,
            timezone_name=sla_meta["timezone"],
            evidence={
                "conversation_id": row.get("conversation_id"),
                "cycle_start": row.get("cycle_start"),
                "business_hours_sla": True,
                "response_deadline": deadline.isoformat(),
                "response_settings": sla_meta,
            },
            metadata={
                "conversation_assignee_id": row.get("conversation_assignee"),
                "organization_id": row.get("organization_id"),
                "business_hours_sla": True,
                "response_deadline": deadline.isoformat(),
                "response_settings": sla_meta,
            },
        ))

    # ── 3. Unlinked SMS conversation commitments (legacy fallback only) ──
    # Linked commitments are represented authoritatively by their linked
    # calendar event in section 4; stale linked rows are never surfaced twice.
    commitment_rows = await db.fetch(
        f"""
        SELECT cm.id, cm.event_id, cm.commitment_type, cm.scheduled_for,
               cm.created_at, cm.created_by_operator_id, cm.assigned_operator_id,
               COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) AS responsible,
               conv.entity_kind, conv.entity_id, conv.id AS conversation_id,
               c.id AS contact_id, c.{owner_col} AS relationship_owner_id,
               cm.organization_id
        FROM sms_conversation_commitments cm
        JOIN sms_conversations conv ON conv.id = cm.conversation_id AND conv.deleted_at IS NULL
        LEFT JOIN {table} c ON c.id = conv.entity_id
                           AND c.organization_id = cm.organization_id
                           AND c.deleted_at IS NULL
        WHERE cm.status = 'pending'
          AND cm.callback_obligation_id IS NULL
          AND cm.obligation_id IS NULL
          AND (cm.event_id IS NULL OR NOT EXISTS (
              SELECT 1 FROM events any_event WHERE any_event.id = cm.event_id
          ))
          AND cm.organization_id = $1
          AND c.id IS NOT NULL
          AND COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
        """,
        org, ops,
    )
    for row in commitment_rows:
        if _kind_to_entity(row["entity_kind"]) != entity:
            continue
        deadline = _parse_dt(row.get("scheduled_for"))
        if not deadline:
            continue
        subtype = row.get("commitment_type") or "follow_up"
        label = f"{str(subtype).replace('_', ' ').title()} from Messages"
        entries.append(_base_entry(
            commitment_id=f"sms_commitment:{row['id']}",
            entity=entity,
            contact_id=row["contact_id"],
            canonical_type="sms_commitment",
            legacy_type=f"sms_{subtype}",
            label=label,
            responsible_operator_id=row.get("responsible"),
            deadline=deadline,
            created_at=row.get("created_at"),
            source_entity="sms_conversation_commitment",
            source_record_id=row["id"],
            detail_href=f"/messages?conversation={row['conversation_id']}",
            action_url=f"/messages?conversation={row['conversation_id']}",
            status="pending",
            relationship_owner_id=row.get("relationship_owner_id"),
            assigning_operator_id=row.get("created_by_operator_id"),
            scheduled_for=row.get("scheduled_for"),
            metadata={
                "subtype": subtype,
                "conversation_id": row.get("conversation_id"),
                "legacy_fallback": True,
                "organization_id": row.get("organization_id"),
            },
        ))

    # ── 4. Direct pending calendar events (authoritative occurrence) ─────
    event_rows = await db.fetch(
        f"""
        SELECT e.id, e.event_time, e.event_purpose, e.assigned_operator_id,
               e.assigned_by_operator_id, e.booked_by_operator_id, e.created_at,
               COALESCE(e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id, c.{owner_col} AS relationship_owner_id,
               linked_cm.id AS sms_commitment_id,
               linked_cm.conversation_id AS sms_conversation_id
        FROM events e
        JOIN {table} c ON c.id = e.{event_col}
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        LEFT JOIN LATERAL (
            SELECT cm.id, cm.conversation_id
            FROM sms_conversation_commitments cm
            WHERE cm.event_id = e.id
            ORDER BY cm.created_at ASC
            LIMIT 1
        ) linked_cm ON TRUE
        WHERE e.deleted_at IS NULL
          AND LOWER(COALESCE(e.status, '')) = 'pending'
          AND COALESCE(e.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
          AND NOT EXISTS (
              SELECT 1 FROM communication_obligations o
              WHERE o.kind = 'callback'
                AND o.scheduled_event_id = e.id
          )
        """,
        org, ops,
    )
    for row in event_rows:
        deadline = _parse_dt(row.get("event_time"))
        if not deadline:
            continue
        purpose = row.get("event_purpose") or "follow_up"
        canonical = {
            "appointment": "appointment",
            "callback": "callback",
            "follow_up": "follow_up",
        }.get(purpose, "follow_up")
        label = f"{purpose.replace('_', ' ').title()} scheduled"
        entries.append(_base_entry(
            commitment_id=f"event:{row['id']}",
            entity=entity,
            contact_id=row["entity_id"],
            canonical_type=canonical,
            legacy_type=purpose,
            label=label,
            responsible_operator_id=row.get("responsible"),
            deadline=deadline,
            created_at=row.get("created_at"),
            source_entity="event",
            source_record_id=row["id"],
            detail_href=f"/calendar?event={row['id']}&date={str(row.get('event_time') or '')[:10]}",
            action_url="/calendar",
            status="pending",
            relationship_owner_id=row.get("relationship_owner_id"),
            assigning_operator_id=row.get("assigned_by_operator_id") or row.get("booked_by_operator_id"),
            scheduled_for=row.get("event_time"),
            evidence={
                "sms_commitment_id": row.get("sms_commitment_id"),
                "sms_conversation_id": row.get("sms_conversation_id"),
            },
            metadata={
                "event_purpose": purpose,
                "event_assignee_id": row.get("assigned_operator_id"),
            },
        ))

    # ── 5. Parked-contact review dates (surface only; never auto-unpark) ─
    parked_rows = await db.fetch(
        f"""
        SELECT c.id AS entity_id, ws.parked_at, ws.parked_follow_up_at,
               c.{owner_col} AS relationship_owner_id
        FROM contact_work_state ws
        JOIN {table} c ON c.id = ws.entity_id
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        WHERE ws.entity_type = $2
          AND ws.parked_at IS NOT NULL
          AND COALESCE(ws.parked_follow_up_at, '') <> ''
          AND (ws.organization_id = $1 OR ws.organization_id IS NULL)
          AND c.{owner_col} = ANY($3::TEXT[])
        """,
        org, entity, ops,
    )
    for row in parked_rows:
        deadline = _parse_dt(row.get("parked_follow_up_at"))
        if not deadline:
            continue
        entries.append(_base_entry(
            commitment_id=f"parked:{entity}:{row['entity_id']}:{row['parked_follow_up_at']}",
            entity=entity,
            contact_id=row["entity_id"],
            canonical_type="parked_review",
            legacy_type="parked_follow_up",
            label="Parked follow-up",
            responsible_operator_id=row.get("relationship_owner_id"),
            deadline=deadline,
            created_at=row.get("parked_at"),
            source_entity="contact_work_state",
            source_record_id=row["entity_id"],
            detail_href=_contact_href(entity, row["entity_id"]),
            action_url=f"/work?domain={entity}&queue=parked",
            status="scheduled",
            relationship_owner_id=row.get("relationship_owner_id"),
            scheduled_for=row.get("parked_follow_up_at"),
            evidence={"read_only": True, "never_auto_unpark": True},
        ))

    # ── 6. Relationship check-ins (canonical maintenance calculator) ─────
    if entity in ("agent", "buyer"):
        status_col = "connection_status" if entity == "agent" else "relationship_status"
        checkin_rows = await db.fetch(
            f"""
            SELECT c.id, c.{owner_col} AS relationship_owner_id,
                   c.{status_col} AS relationship_status,
                   c.last_meaningful_interaction_at,
                   c.relationship_established_at,
                   c.next_check_in_at, c.created_at,
                   ws.parked_at
            FROM {table} c
            LEFT JOIN contact_work_state ws
              ON ws.entity_type = $2 AND ws.entity_id = c.id
              AND (ws.organization_id = $1 OR ws.organization_id IS NULL)
            WHERE c.organization_id = $1 AND c.deleted_at IS NULL
              AND c.{owner_col} = ANY($3::TEXT[])
              AND (
                COALESCE(c.next_check_in_at, '') <> ''
                OR LOWER(COALESCE(c.{status_col}, '')) IN ('nurture', 'active', 'dormant')
              )
            """,
            org, entity, ops,
        )
        pending_by_contact: dict[str, list[str]] = {}
        checkin_ids = [r["id"] for r in checkin_rows]
        if checkin_ids:
            pending_rows = await db.fetch(
                f"""
                SELECT ev.{event_col} AS entity_id, ev.event_time
                FROM events ev
                JOIN {table} c ON c.id = ev.{event_col}
                              AND c.organization_id = $3
                              AND c.deleted_at IS NULL
                WHERE ev.{event_col} = ANY($1::TEXT[])
                  AND ev.organization_id = $3
                  AND ev.deleted_at IS NULL
                  AND LOWER(COALESCE(ev.status, '')) = 'pending'
                  AND LOWER(COALESCE(ev.event_purpose, 'follow_up')) IN ('appointment', 'follow_up', 'callback')
                  AND ev.event_time::timestamptz >= ($2::text)::timestamptz
                  AND (ev.assigned_operator_id IS NULL OR ev.assigned_operator_id = c.{owner_col})
                """,
                checkin_ids, now_dt.isoformat(), org,
            )
            for p in pending_rows:
                if p.get("event_time"):
                    pending_by_contact.setdefault(p["entity_id"], []).append(p["event_time"])
        for row in checkin_rows:
            if row.get("parked_at"):
                continue  # parked reviews use the dedicated read-only commitment
            preliminary = compute_maintenance_state(
                status=row.get("relationship_status"),
                last_meaningful_interaction_at=row.get("last_meaningful_interaction_at"),
                relationship_established_at=row.get("relationship_established_at"),
                next_check_in_at=row.get("next_check_in_at"),
                pending_commitment_times=[],
                now=now_dt,
            )
            window_days = int(preliminary.get("maintenance_interval_days") or 30)
            window_end = now_dt + timedelta(days=window_days)
            qualifying_times = []
            for raw_time in pending_by_contact.get(row["id"], []):
                parsed_time = _parse_dt(raw_time)
                if parsed_time and now_dt <= parsed_time <= window_end:
                    qualifying_times.append(raw_time)
            state = compute_maintenance_state(
                status=row.get("relationship_status"),
                last_meaningful_interaction_at=row.get("last_meaningful_interaction_at"),
                relationship_established_at=row.get("relationship_established_at"),
                next_check_in_at=row.get("next_check_in_at"),
                pending_commitment_times=qualifying_times,
                now=now_dt,
            )
            # A genuine upcoming commitment on the contact suppresses a
            # duplicate maintenance reminder. Stale/overdue/completed/canceled
            # commitments do not suppress it (only future pending times were
            # loaded above).
            if state.get("next_commitment_at"):
                continue
            due = _parse_dt(state.get("maintenance_due_at"))
            if not due:
                continue
            if not include_beyond_horizon and due > horizon_dt:
                continue
            entries.append(_base_entry(
                commitment_id=f"relationship_check_in:{entity}:{row['id']}",
                entity=entity,
                contact_id=row["id"],
                canonical_type="relationship_check_in",
                legacy_type="relationship_check_in",
                label="Relationship check-in due",
                responsible_operator_id=row.get("relationship_owner_id"),
                deadline=due,
                created_at=row.get("relationship_established_at") or row.get("created_at"),
                source_entity=table,
                source_record_id=row["id"],
                detail_href=_contact_href(entity, row["id"]),
                action_url=_contact_href(entity, row["id"]),
                status="overdue" if due < now_dt else "scheduled",
                relationship_owner_id=row.get("relationship_owner_id"),
                scheduled_for=None,
                evidence={
                    "maintenance_overdue": bool(state.get("maintenance_overdue")),
                    "maintenance_interval_days": state.get("maintenance_interval_days"),
                    "explicit_override": bool(row.get("next_check_in_at")),
                    "suppressed_by_upcoming_commitment": False,
                },
                metadata={
                    "last_meaningful_interaction_at": row.get("last_meaningful_interaction_at"),
                    "relationship_established_at": row.get("relationship_established_at"),
                    "next_check_in_at": row.get("next_check_in_at"),
                    "relationship_status": row.get("relationship_status"),
                    "completion_semantics": "meaningful_interaction_or_schedule_change",
                },
            ))

    # ── 7. Pending incoming opportunity handoffs (Phase 5C) ──────────────
    # Actionable handoff request, distinct from a confirmed appointment
    # commitment. Pending handoffs never transfer responsibility; the linked
    # appointment stays a commitment of its current responsible employee
    # (assigned_operator_id) until acceptance, so it is not double-counted.
    if entity == "lead":
        handoff_rows = await db.fetch(
            """
            SELECT h.id, h.lead_id, h.from_operator_id, h.to_operator_id,
                   h.appointment_id, h.request_note, h.created_at,
                   l.assigned_representative_id AS relationship_owner_id,
                   l.address AS lead_address,
                   e.event_time AS appointment_time, e.status AS appointment_status
            FROM opportunity_handoffs h
            JOIN leads l ON l.id = h.lead_id
                        AND l.organization_id = h.organization_id
                        AND l.deleted_at IS NULL
            LEFT JOIN events e ON e.id = h.appointment_id AND e.deleted_at IS NULL
            WHERE h.organization_id = $1
              AND h.status = 'pending'
              AND h.to_operator_id = ANY($2::TEXT[])
            """,
            org, ops,
        )
        for row in handoff_rows:
            entries.append(_base_entry(
                commitment_id=f"handoff:{row['id']}",
                entity=entity,
                contact_id=row["lead_id"],
                canonical_type="handoff",
                legacy_type="opportunity_handoff",
                label="Incoming opportunity handoff",
                responsible_operator_id=row.get("to_operator_id"),
                deadline=now_dt,
                created_at=row.get("created_at"),
                source_entity="opportunity_handoff",
                source_record_id=row["id"],
                detail_href=f"/leads/{row['lead_id']}?handoff={row['id']}",
                action_url=f"/leads/{row['lead_id']}?handoff={row['id']}",
                status="pending",
                immediate=True,
                relationship_owner_id=row.get("relationship_owner_id"),
                assigning_operator_id=row.get("from_operator_id"),
                scheduled_for=row.get("appointment_time"),
                evidence={
                    "handoff_id": row["id"],
                    "appointment_id": row.get("appointment_id"),
                    "appointment_time": row.get("appointment_time"),
                    "appointment_status": row.get("appointment_status"),
                    "from_operator_id": row.get("from_operator_id"),
                    "requires_acceptance": True,
                },
                metadata={
                    "handoff_id": row["id"],
                    "lead_id": row["lead_id"],
                    "from_operator_id": row.get("from_operator_id"),
                    "to_operator_id": row.get("to_operator_id"),
                    "appointment_id": row.get("appointment_id"),
                    "request_note": row.get("request_note"),
                    "address": row.get("lead_address"),
                    "distinct_from_appointment_commitment": True,
                },
            ))

    # ── 8. Phase 5D deal handoffs, transaction tasks, and assignment agreements ──
    # Canonical open commitments for authorized recipients. Stable commitment
    # ids (deal_handoff:*, deal_task:*, assignment_agreement:*) prevent
    # duplicate counters across My Work, Dashboard, Calendar, and Analytics.
    if phase5d_enabled() and entity == "lead" and org and ops:
        # 8a. Directed pending departmental handoffs.
        directed_rows = await db.fetch(
            """
            SELECT h.id, h.deal_id, h.lead_id, h.department, h.queue_offer,
                   h.from_operator_id, h.to_operator_id, h.initiated_by_operator_id,
                   h.request_note, h.created_at,
                   l.assigned_representative_id AS relationship_owner_id,
                   l.address AS lead_address
            FROM deal_handoffs h
            JOIN leads l ON l.id = h.lead_id AND l.organization_id = h.organization_id
                        AND l.deleted_at IS NULL
            WHERE h.organization_id = $1 AND h.status = 'pending'
              AND h.queue_offer = 0 AND h.to_operator_id = ANY($2::TEXT[])
            """,
            org, ops,
        )
        for row in directed_rows:
            dept_label = (
                "Transaction Coordination" if row["department"] == "transaction_coordination"
                else "Dispositions"
            )
            entries.append(_base_entry(
                commitment_id=f"deal_handoff:{row['id']}",
                entity=entity,
                contact_id=row["lead_id"],
                canonical_type="deal_handoff",
                legacy_type="deal_handoff",
                label=f"Incoming {dept_label} responsibility handoff",
                responsible_operator_id=row.get("to_operator_id"),
                deadline=now_dt,
                created_at=row.get("created_at"),
                source_entity="deal_handoff",
                source_record_id=row["id"],
                detail_href=f"/leads/{row['lead_id']}?dealHandoff={row['id']}",
                action_url=f"/leads/{row['lead_id']}?dealHandoff={row['id']}",
                status="pending",
                immediate=True,
                relationship_owner_id=row.get("relationship_owner_id"),
                assigning_operator_id=row.get("initiated_by_operator_id") or row.get("from_operator_id"),
                evidence={
                    "handoff_id": row["id"],
                    "deal_id": row["deal_id"],
                    "department": row["department"],
                    "queue_offer": False,
                    "requires_acceptance": True,
                },
                metadata={
                    "handoff_id": row["id"],
                    "deal_id": row["deal_id"],
                    "department": row["department"],
                    "request_note": row.get("request_note"),
                    "address": row.get("lead_address"),
                    "distinct_from_opportunity_handoff": True,
                    "queue_offer": False,
                },
            ))

        # 8b. Shared queue handoff offers for eligible live operators.
        queue_rows = await db.fetch(
            """
            SELECT h.id, h.deal_id, h.lead_id, h.department, h.from_operator_id,
                   h.initiated_by_operator_id, h.request_note, h.created_at,
                   l.assigned_representative_id AS relationship_owner_id,
                   l.address AS lead_address,
                   op.id AS recipient_operator_id
            FROM deal_handoffs h
            JOIN leads l ON l.id = h.lead_id AND l.organization_id = h.organization_id
                        AND l.deleted_at IS NULL
            CROSS JOIN UNNEST($2::TEXT[]) AS recipient(op_id)
            JOIN operators op ON op.id = recipient.op_id
                             AND op.organization_id = h.organization_id
                             AND op.deleted_at IS NULL AND op.is_active = 1
            WHERE h.organization_id = $1 AND h.status = 'pending'
              AND h.queue_offer = 1 AND h.to_operator_id IS NULL
              AND (
                op.role = 'admin'
                OR op.training_required = 0
                OR (op.training_qualified_at IS NOT NULL
                    AND COALESCE(op.training_requalification_required, 0) = 0)
              )
              AND (
                (h.department = 'dispositions'
                 AND (op.role = 'admin' OR op.can_manage_dispositions = 1))
                OR (h.department = 'transaction_coordination'
                    AND (op.role = 'admin' OR op.can_coordinate_transactions = 1))
              )
            """,
            org, ops,
        )
        for row in queue_rows:
            dept_label = (
                "Transaction Coordination" if row["department"] == "transaction_coordination"
                else "Dispositions"
            )
            entries.append(_base_entry(
                commitment_id=f"deal_handoff:{row['id']}",
                entity=entity,
                contact_id=row["lead_id"],
                canonical_type="deal_handoff",
                legacy_type="deal_handoff_queue_offer",
                label=f"Available {dept_label} handoff in shared queue",
                responsible_operator_id=row.get("recipient_operator_id"),
                deadline=now_dt,
                created_at=row.get("created_at"),
                source_entity="deal_handoff",
                source_record_id=row["id"],
                detail_href=f"/leads/{row['lead_id']}?dealHandoff={row['id']}",
                action_url=f"/leads/{row['lead_id']}?dealHandoff={row['id']}",
                status="pending",
                immediate=True,
                relationship_owner_id=row.get("relationship_owner_id"),
                assigning_operator_id=row.get("initiated_by_operator_id") or row.get("from_operator_id"),
                evidence={
                    "handoff_id": row["id"],
                    "deal_id": row["deal_id"],
                    "department": row["department"],
                    "queue_offer": True,
                    "requires_claim": True,
                },
                metadata={
                    "handoff_id": row["id"],
                    "deal_id": row["deal_id"],
                    "department": row["department"],
                    "request_note": row.get("request_note"),
                    "address": row.get("lead_address"),
                    "distinct_from_opportunity_handoff": True,
                    "queue_offer": True,
                },
            ))

        # 8c. Pending structured transaction tasks assigned to an operator or
        # their accountable department queue (single canonical task id, no N+1).
        task_owner = effective_task_owner_sql("t", "l", "a", "dr", "dr2")
        task_rows = await db.fetch(
            f"""
            SELECT t.id, t.deal_id, t.lead_id, t.task_type, t.title,
                   t.responsible_department, t.responsible_operator_id,
                   t.due_at, t.created_at, t.created_by_operator_id,
                   l.assigned_representative_id AS relationship_owner_id,
                   l.address AS lead_address,
                   ({task_owner}) AS effective_responsible
            FROM deal_tasks t
            JOIN deals d ON d.id = t.deal_id AND d.organization_id = t.organization_id
            JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                        AND l.deleted_at IS NULL
            WHERE t.organization_id = $1 AND t.status = 'pending'
              AND ({task_owner}) = ANY($2::TEXT[])
            """,
            org, ops,
        )
        for row in task_rows:
            due_dt = _parse_dt(row.get("due_at"))
            if not due_dt:
                deadline = now_dt
                immediate = True
            else:
                deadline = due_dt
                immediate = False
                if not include_beyond_horizon and deadline > horizon_dt:
                    continue
            entries.append(_base_entry(
                commitment_id=f"deal_task:{row['id']}",
                entity=entity,
                contact_id=row["lead_id"],
                canonical_type="transaction_task",
                legacy_type=f"transaction_task_{row['task_type']}",
                label=f"Task: {row['title']}",
                responsible_operator_id=row.get("effective_responsible"),
                deadline=deadline,
                created_at=row.get("created_at"),
                source_entity="deal_task",
                source_record_id=row["id"],
                detail_href=f"/leads/{row['lead_id']}?deal={row['deal_id']}&task={row['id']}",
                action_url=f"/leads/{row['lead_id']}?deal={row['deal_id']}&task={row['id']}",
                status="overdue" if (not immediate and deadline < now_dt) else "pending",
                immediate=immediate,
                relationship_owner_id=row.get("relationship_owner_id"),
                assigning_operator_id=row.get("created_by_operator_id"),
                evidence={
                    "task_id": row["id"],
                    "deal_id": row["deal_id"],
                    "task_type": row["task_type"],
                    "responsible_department": row.get("responsible_department"),
                    "responsible_operator_id": row.get("responsible_operator_id"),
                    "effective_responsible_operator_id": row.get("effective_responsible"),
                    "due_at": row.get("due_at"),
                    "completion_requires_evidence": True,
                    "does_not_establish_closing_or_receipt": True,
                },
                metadata={
                    "task_id": row["id"],
                    "deal_id": row["deal_id"],
                    "task_type": row["task_type"],
                    "responsible_department": row.get("responsible_department"),
                    "address": row.get("lead_address"),
                },
            ))

        # 8d. Dispatched/dispatch-uncertain assignment agreements awaiting
        # verified execution in the current marketing cycle/selected buyer.
        # Responsibility follows live departmental eligibility: the current
        # disposition owner while eligible, otherwise an eligible TC owner.
        # Revoked/inactive/gated owners are not handed new work and historical
        # responsibility records are never rewritten.
        disposition_owner_sql = live_department_owner_sql(
            "a", "dispositions", "can_manage_dispositions"
        )
        tc_owner_sql = live_department_owner_sql(
            "a", "transaction_coordination", "can_coordinate_transactions"
        )
        effective_assignment_owner_sql = f"COALESCE({disposition_owner_sql}, {tc_owner_sql})"
        agreement_rows = await db.fetch(
            f"""
            SELECT a.id, a.deal_id, a.lead_id, a.buyer_id, a.status,
                   a.dispatched_at, a.created_at, a.created_by_operator_id,
                   d.active_marketing_cycle_id, d.assignment_buyer_id,
                   l.assigned_representative_id AS relationship_owner_id,
                   l.address AS lead_address,
                   {effective_assignment_owner_sql} AS effective_responsible
            FROM deal_assignment_agreements a
            JOIN deals d ON d.id = a.deal_id AND d.organization_id = a.organization_id
            JOIN leads l ON l.id = a.lead_id AND l.organization_id = a.organization_id
                        AND l.deleted_at IS NULL
            WHERE a.organization_id = $1
              AND a.status IN ('dispatched', 'dispatch_uncertain')
              AND COALESCE(a.execution_ignored_reason, '') = ''
              AND a.buyer_id = d.assignment_buyer_id
              AND d.stage NOT IN ('closed', 'fell_through')
              AND (
                (d.active_marketing_cycle_id IS NULL AND a.marketing_cycle_id IS NULL)
                OR a.marketing_cycle_id = d.active_marketing_cycle_id
              )
              AND {effective_assignment_owner_sql} = ANY($2::TEXT[])
              AND NOT EXISTS (
                SELECT 1 FROM deal_assignment_agreements ea
                WHERE ea.deal_id = d.id AND ea.buyer_id = d.assignment_buyer_id
                  AND ea.status = 'executed' AND ea.execution_applied = 1
                  AND (
                    (d.active_marketing_cycle_id IS NULL AND ea.marketing_cycle_id IS NULL)
                    OR ea.marketing_cycle_id = d.active_marketing_cycle_id
                  )
              )
            """,
            org, ops,
        )
        for row in agreement_rows:
            entries.append(_base_entry(
                commitment_id=f"assignment_agreement:{row['id']}",
                entity=entity,
                contact_id=row["lead_id"],
                canonical_type="assignment_execution",
                legacy_type="assignment_agreement",
                label="Assignment agreement awaiting verified execution",
                responsible_operator_id=row.get("effective_responsible"),
                deadline=now_dt,
                created_at=row.get("dispatched_at") or row.get("created_at"),
                source_entity="deal_assignment_agreement",
                source_record_id=row["id"],
                detail_href=f"/leads/{row['lead_id']}?deal={row['deal_id']}",
                action_url=f"/leads/{row['lead_id']}?deal={row['deal_id']}",
                status="dispatch_uncertain" if row["status"] == "dispatch_uncertain" else "pending",
                immediate=True,
                relationship_owner_id=row.get("relationship_owner_id"),
                assigning_operator_id=row.get("created_by_operator_id"),
                evidence={
                    "agreement_id": row["id"],
                    "deal_id": row["deal_id"],
                    "buyer_id": row.get("buyer_id"),
                    "agreement_status": row["status"],
                    "verified_execution_required": True,
                    "dispatch_is_not_execution": True,
                },
                metadata={
                    "agreement_id": row["id"],
                    "deal_id": row["deal_id"],
                    "buyer_id": row.get("buyer_id"),
                    "address": row.get("lead_address"),
                },
            ))

    return entries


async def collect_operator_commitments(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_id: str,
    now: Optional[datetime] = None,
    include_beyond_horizon: bool = False,
) -> list[dict[str, Any]]:
    """Return canonical open commitments assigned to one operator in a domain."""
    entries = await collect_operator_commitments_set(
        db, entity=entity, organization_id=organization_id, operator_ids=[operator_id],
        now=now, include_beyond_horizon=include_beyond_horizon,
    )
    return [e for e in entries if e.get("assigned_operator_id") == operator_id]


async def collect_commitments_bulk(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_ids: list[str],
    now: Optional[datetime] = None,
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """Set-based canonical commitments per operator for Phase 4 Analytics.

    Returns individual classified canonical commitments (one entry per
    commitment_id) per operator; Analytics counts each overdue commitment and
    builds distinct contact-ID sets for workload avoidance. My Work continues
    to use group_operator_commitments() for unique contact-level rows.
    """
    ops = [op for op in dict.fromkeys(operator_ids or []) if op]
    if not ops:
        return {}
    now_dt = (now or _now()).astimezone(timezone.utc)
    entries = await collect_operator_commitments_set(
        db, entity=entity, organization_id=organization_id, operator_ids=ops,
        now=now_dt, include_beyond_horizon=False,
    )
    by_op: dict[str, list[dict[str, Any]]] = {op: [] for op in ops}
    for entry in entries:
        owner = entry.get("assigned_operator_id")
        if owner in by_op:
            by_op[owner].append(entry)
    return {
        op: classify_operator_commitments(by_op[op], now=now_dt)
        for op in ops
    }


async def collect_relationship_checkins_status_bulk(
    db,
    *,
    organization_id: Optional[str],
    operator_ids: list[str],
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """Canonical maintenance-checkin status per established relationship owner.

    Returns one entry per eligible (non-parked) maintained agent/buyer with
    canonical due date, overdue flag and whether a qualifying upcoming
    commitment currently covers the check-in (suppressed duplicate reminder).
    Used by Analytics relationship adherence/overdue maintenance metrics so
    they share the exact canonical rules without per-employee queries.
    """
    ops = [op for op in dict.fromkeys(operator_ids or []) if op]
    if not ops:
        return []
    now_dt = (now or _now()).astimezone(timezone.utc)
    org = organization_id
    results: list[dict[str, Any]] = []
    for entity, table, status_col, owner_col in (
        ("agent", "agents", "connection_status", "owner_operator_id"),
        ("buyer", "buyers", "relationship_status", "assigned_representative_id"),
    ):
        event_col = "agent_id" if entity == "agent" else "buyer_id"
        rows = await db.fetch(
            f"""
            SELECT c.id, c.{owner_col} AS relationship_owner_id,
                   c.{status_col} AS relationship_status,
                   c.last_meaningful_interaction_at,
                   c.relationship_established_at,
                   c.next_check_in_at, c.created_at,
                   ws.parked_at
            FROM {table} c
            LEFT JOIN contact_work_state ws
              ON ws.entity_type = $2 AND ws.entity_id = c.id
              AND (ws.organization_id = $1 OR ws.organization_id IS NULL)
            WHERE c.organization_id = $1 AND c.deleted_at IS NULL
              AND c.{owner_col} = ANY($3::TEXT[])
              AND (
                COALESCE(c.next_check_in_at, '') <> ''
                OR LOWER(COALESCE(c.{status_col}, '')) IN ('nurture', 'active', 'dormant')
              )
            """,
            org, entity, ops,
        )
        ids = [r["id"] for r in rows]
        pending_by_contact: dict[str, list[str]] = {}
        if ids:
            pending_rows = await db.fetch(
                f"""
                SELECT ev.{event_col} AS entity_id, ev.event_time
                FROM events ev
                JOIN {table} c ON c.id = ev.{event_col}
                              AND c.organization_id = $2
                              AND c.deleted_at IS NULL
                WHERE ev.{event_col} = ANY($1::TEXT[])
                  AND ev.organization_id = $2
                  AND ev.deleted_at IS NULL
                  AND LOWER(COALESCE(ev.status, '')) = 'pending'
                  AND LOWER(COALESCE(ev.event_purpose, 'follow_up')) IN ('appointment', 'follow_up', 'callback')
                  AND ev.event_time::timestamptz >= ($3::text)::timestamptz
                  AND (ev.assigned_operator_id IS NULL OR ev.assigned_operator_id = c.{owner_col})
                """,
                ids, org, now_dt.isoformat(),
            )
            for p in pending_rows:
                if p.get("event_time"):
                    pending_by_contact.setdefault(p["entity_id"], []).append(p["event_time"])
        for row in rows:
            if row.get("parked_at"):
                continue
            preliminary = compute_maintenance_state(
                status=row.get("relationship_status"),
                last_meaningful_interaction_at=row.get("last_meaningful_interaction_at"),
                relationship_established_at=row.get("relationship_established_at"),
                next_check_in_at=row.get("next_check_in_at"),
                pending_commitment_times=[],
                now=now_dt,
            )
            window_days = int(preliminary.get("maintenance_interval_days") or 30)
            window_end = now_dt + timedelta(days=window_days)
            qualifying = []
            for raw_time in pending_by_contact.get(row["id"], []):
                parsed = _parse_dt(raw_time)
                if parsed and now_dt <= parsed <= window_end:
                    qualifying.append(raw_time)
            state = compute_maintenance_state(
                status=row.get("relationship_status"),
                last_meaningful_interaction_at=row.get("last_meaningful_interaction_at"),
                relationship_established_at=row.get("relationship_established_at"),
                next_check_in_at=row.get("next_check_in_at"),
                pending_commitment_times=qualifying,
                now=now_dt,
            )
            due = _parse_dt(state.get("maintenance_due_at"))
            if not due:
                continue
            suppressed = bool(state.get("next_commitment_at"))
            overdue = (not suppressed) and due < now_dt
            on_track = (not suppressed) and due >= now_dt
            results.append({
                "entity_type": entity,
                "entity_id": row["id"],
                "owner_id": row.get("relationship_owner_id"),
                "due_at": due.isoformat(),
                "overdue": overdue,
                "on_track": on_track or suppressed,
                "suppressed": suppressed,
                "interval_days": preliminary.get("maintenance_interval_days"),
                "explicit_override": bool(row.get("next_check_in_at")),
            })
    return results


def classify_operator_commitments(
    commitments: list[dict[str, Any]],
    *,
    now: Optional[datetime] = None,
    horizon_days: int = FOLLOW_UP_HORIZON_DAYS,
) -> dict[str, list[dict[str, Any]]]:
    """Classify individual canonical commitments into due/overdue buckets."""
    now_dt = (now or _now()).astimezone(timezone.utc)
    horizon_dt = now_dt + timedelta(days=horizon_days)
    due: list[dict[str, Any]] = []
    overdue: list[dict[str, Any]] = []
    seen: set[str] = set()
    for c in commitments:
        cid = c.get("commitment_id")
        if cid and cid in seen:
            continue
        if cid:
            seen.add(cid)
        deadline = _parse_dt(c.get("deadline"))
        if not deadline:
            continue
        immediate = bool(c.get("immediate"))
        is_overdue = (not immediate) and deadline < now_dt
        is_due = (not is_overdue) and (immediate or now_dt <= deadline <= horizon_dt)
        if not (is_overdue or is_due):
            continue
        bucket = overdue if is_overdue else due
        bucket.append({
            "entity_id": c["contact_id"],
            "commitment_type": c["commitment_type"],
            "label": c["label"],
            "due_at": deadline,
            "source_id": c["source_record_id"],
            "overdue": is_overdue,
            "action_url": c.get("action_url"),
            "canonical_id": c["commitment_id"],
            "canonical_type": c["type"],
            "assigned_operator_id": c.get("assigned_operator_id"),
            "relationship_owner_id": c.get("relationship_owner_id"),
            "detail_href": c.get("detail_href"),
        })
    due.sort(key=lambda x: (x["due_at"], x["canonical_id"] or ""))
    overdue.sort(key=lambda x: (x["due_at"], x["canonical_id"] or ""))
    return {"due": due, "overdue": overdue}


def group_operator_commitments(
    commitments: list[dict[str, Any]],
    *,
    now: Optional[datetime] = None,
    horizon_days: int = FOLLOW_UP_HORIZON_DAYS,
) -> dict[str, list[dict[str, Any]]]:
    """Group canonical commitments into legacy My Work unique-contact rows."""
    classified = classify_operator_commitments(
        commitments, now=now, horizon_days=horizon_days,
    )
    due_map: dict[str, dict[str, Any]] = {}
    overdue_map: dict[str, dict[str, Any]] = {}
    for entry in classified["due"]:
        current = due_map.get(entry["entity_id"])
        if current is None or (
            entry["due_at"], entry["canonical_id"] or ""
        ) < (current["due_at"], current.get("canonical_id") or ""):
            due_map[entry["entity_id"]] = entry
    for entry in classified["overdue"]:
        current = overdue_map.get(entry["entity_id"])
        if current is None or entry["due_at"] < current["due_at"]:
            overdue_map[entry["entity_id"]] = entry
    return {
        "due": sorted(due_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
        "overdue": sorted(overdue_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
    }


async def collect_contact_commitments(
    db,
    *,
    contact_type: str,
    contact_id: str,
    context: dict[str, Any],
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """Upcoming open commitments for one contact under source-mirroring scope."""
    ctype = normalize_domain(contact_type)
    cfg = ENTITY_CONFIG[ctype]
    table = cfg["table"]
    owner_col = cfg["owner_col"]
    event_col = cfg["event_col"]
    org = context["organization_id"]
    now_dt = (now or _now()).astimezone(timezone.utc)
    items: list[dict[str, Any]] = []
    contact_row = await db.fetchrow(
        f"""
        SELECT c.id, c.{owner_col} AS owner_id, c.created_at,
               COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS owner_name
        FROM {table} c
        LEFT JOIN operators op ON op.id = c.{owner_col}
        WHERE c.id = $1 AND c.organization_id = $2 AND c.deleted_at IS NULL
        """,
        contact_id, org,
    )
    if not contact_row:
        return []
    owner_id = contact_row["owner_id"]
    owner_name = contact_row.get("owner_name")

    # Visible open callback obligations for this contact.
    cb_params: list[Any] = [org, ctype, contact_id]
    cb_vis = "TRUE"
    if not context.get("is_admin"):
        cb_params.append(context.get("team_ids"))
        cb_vis = "(o.assigned_operator_id = ANY($4::TEXT[]) OR o.relationship_owner_id = ANY($4::TEXT[]) OR o.assigned_operator_id IS NULL)"
    cb_rows = await db.fetch(
        f"""
        SELECT o.id, o.state, o.scheduled_for, o.scheduled_event_id, o.created_by_operator_id,
               o.scheduled_by_operator_id, o.created_at,
               COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) AS responsible,
               o.relationship_owner_id, e.event_time AS scheduled_event_time,
               COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS assignee_name
        FROM communication_obligations o
        JOIN {table} c ON c.id = o.contact_id AND c.organization_id = o.organization_id AND c.deleted_at IS NULL
        LEFT JOIN events e ON e.id = o.scheduled_event_id AND e.deleted_at IS NULL
        LEFT JOIN operators op ON op.id = COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col})
        WHERE o.kind = 'callback'
          AND o.state IN ('needs_callback', 'scheduled')
          AND o.merged_into_obligation_id IS NULL
          AND o.organization_id = $1 AND o.contact_type = $2 AND o.contact_id = $3
          AND {cb_vis}
        """,
        *cb_params,
    )
    callback_event_ids = [r["scheduled_event_id"] for r in cb_rows if r.get("scheduled_event_id")]
    for row in cb_rows:
        if row["state"] == "needs_callback":
            deadline = now_dt
            label = "Callback needed"
        else:
            deadline = _parse_dt(row.get("scheduled_for") or row.get("scheduled_event_time"))
            if not deadline:
                continue
            label = "Callback scheduled"
        items.append({
            "commitment_id": f"callback:{row['id']}",
            "commitment_type": "callback",
            "type": "callback",
            "status": row["state"],
            "immediate": row["state"] == "needs_callback",
            "scheduled_for": (
                (row.get("scheduled_for") or row.get("scheduled_event_time"))
                if row["state"] == "scheduled" else None
            ),
            "due_at": deadline.isoformat(),
            "summary": label,
            "assigned_operator": {
                "operator_id": row.get("responsible"),
                "name": row.get("assignee_name") or "Unassigned",
            } if row.get("responsible") or row.get("assignee_name") else None,
            "source_entity": "communication_obligation",
            "source_record_id": row["id"],
            "detail_href": f"/calls?obligation={row['id']}",
            "contact": {"type": ctype, "id": contact_id},
            "relationship_owner_id": row.get("relationship_owner_id") or owner_id,
        })

    # Visible pending calendar events (excluding callback-linked events already
    # represented by visible obligations).
    ev_params: list[Any] = [org, contact_id]
    ev_vis = "TRUE"
    if not context.get("is_admin"):
        ev_params.append(context.get("team_ids"))
        ev_params.append(str(context.get("username") or "").lower())
        ev_vis = (
            "(e.assigned_operator_id IS NULL OR e.assigned_operator_id = ANY($3::TEXT[]) "
            "OR LOWER(COALESCE(e.operator_id, '')) = $4)"
        )
    exclude_clause = ""
    if callback_event_ids:
        ev_params.append(callback_event_ids)
        exclude_clause = f" AND NOT (e.id = ANY(${len(ev_params)}::TEXT[]))"
    ev_rows = await db.fetch(
        f"""
        SELECT e.id, e.event_time, e.event_purpose, e.status, e.assigned_operator_id,
               e.booked_by_operator_id, e.assigned_by_operator_id, e.created_at,
               COALESCE(e.assigned_operator_id, c.{owner_col}) AS responsible,
               COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS assignee_name,
               linked_cm.id AS sms_commitment_id, linked_cm.conversation_id AS sms_conversation_id
        FROM events e
        JOIN {table} c ON c.id = e.{event_col} AND c.organization_id = $1 AND c.deleted_at IS NULL
        LEFT JOIN operators op ON op.id = COALESCE(e.assigned_operator_id, c.{owner_col})
        LEFT JOIN LATERAL (
            SELECT cm.id, cm.conversation_id FROM sms_conversation_commitments cm
            WHERE cm.event_id = e.id ORDER BY cm.created_at ASC LIMIT 1
        ) linked_cm ON TRUE
        WHERE e.organization_id = $1 AND e.deleted_at IS NULL
          AND e.{event_col} = $2
          AND LOWER(COALESCE(e.status, '')) = 'pending'
          AND {ev_vis}
          {exclude_clause}
        ORDER BY e.event_time ASC
        LIMIT 25
        """,
        *ev_params,
    )
    for row in ev_rows:
        purpose = row.get("event_purpose") or "follow_up"
        label = f"{purpose.replace('_', ' ').title()} scheduled"
        items.append({
            "commitment_id": f"event:{row['id']}",
            "commitment_type": purpose,
            "type": purpose,
            "status": "scheduled",
            "scheduled_for": row.get("event_time"),
            "due_at": row.get("event_time"),
            "summary": label,
            "assigned_operator": {
                "operator_id": row.get("responsible"),
                "name": row.get("assignee_name") or "Unassigned",
            } if row.get("responsible") or row.get("assignee_name") else None,
            "source_entity": "event",
            "source_record_id": row["id"],
            "detail_href": f"/calendar?event={row['id']}",
            "contact": {"type": ctype, "id": contact_id},
            "evidence": {
                "sms_commitment_id": row.get("sms_commitment_id"),
                "sms_conversation_id": row.get("sms_conversation_id"),
            },
            "relationship_owner_id": owner_id,
        })

    # Visible SMS response obligations (domain-wide conversation visibility).
    allowed_kinds = context.get("allowed_sms_kinds")
    sms_kind = _sms_kind(ctype)
    if context.get("sms_enabled") and (allowed_kinds is None or sms_kind in (allowed_kinds or [])):
        conv_rows = await db.fetch(
            """
            SELECT id FROM sms_conversations
            WHERE organization_id = $1 AND entity_kind = $2 AND entity_id = $3 AND deleted_at IS NULL
            """,
            org, sms_kind, contact_id,
        )
        conv_ids = [r["id"] for r in conv_rows]
        if conv_ids:
            settings_cache: dict[str, dict] = {}
            sms_rows = await db.fetch(
                """
                SELECT o.id, o.conversation_id, o.state, o.created_at,
                       COALESCE(o.cycle_started_at, o.first_required_attention_at) AS cycle_start,
                       COALESCE(conv.assigned_operator_id, $3) AS responsible,
                       COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS assignee_name
                FROM communication_obligations o
                JOIN sms_conversations conv ON conv.id = o.conversation_id AND conv.deleted_at IS NULL
                LEFT JOIN operators op ON op.id = COALESCE(conv.assigned_operator_id, $3)
                WHERE o.kind = 'message_response' AND o.state = 'needs_response'
                  AND o.merged_into_obligation_id IS NULL
                  AND o.conversation_id = ANY($1::TEXT[]) AND o.organization_id = $2
                ORDER BY COALESCE(o.first_required_attention_at, o.created_at) ASC
                LIMIT 25
                """,
                conv_ids, org, owner_id,
            )
            for row in sms_rows:
                settings = await _settings_for(db, org, settings_cache)
                deadline_iso = response_deadline_for(row["cycle_start"], settings)
                deadline = _parse_dt(deadline_iso)
                if not deadline:
                    continue
                sla_meta = {
                    "timezone": settings.get("timezone") or "America/New_York",
                    "business_days": settings.get("business_days"),
                    "business_start_minutes": settings.get("business_start_minutes"),
                    "business_end_minutes": settings.get("business_end_minutes"),
                    "response_threshold_minutes": settings.get("response_threshold_minutes"),
                    "overdue_monitoring_enabled": settings.get("overdue_monitoring_enabled"),
                }
                items.append({
                    "commitment_id": f"sms_response:{row['id']}",
                    "commitment_type": "sms_response",
                    "type": "sms_response",
                    "status": "needs_response",
                    "scheduled_for": None,
                    "due_at": deadline.isoformat(),
                    "deadline": deadline.isoformat(),
                    "timezone": sla_meta["timezone"],
                    "summary": "SMS response due",
                    "assigned_operator": {
                        "operator_id": row.get("responsible"),
                        "name": row.get("assignee_name") or "Unassigned",
                    } if row.get("responsible") or row.get("assignee_name") else None,
                    "source_entity": "communication_obligation",
                    "source_record_id": row["id"],
                    "detail_href": f"/messages?conversation={row['conversation_id']}",
                    "contact": {"type": ctype, "id": contact_id},
                    "business_hours_sla": True,
                    "relationship_owner_id": owner_id,
                    "evidence": {
                        "conversation_id": row.get("conversation_id"),
                        "cycle_start": row.get("cycle_start"),
                        "business_hours_sla": True,
                        "response_deadline": deadline.isoformat(),
                        "response_settings": sla_meta,
                    },
                    "metadata": {
                        "business_hours_sla": True,
                        "response_deadline": deadline.isoformat(),
                        "response_settings": sla_meta,
                    },
                })
            # Legacy/unlinked SMS conversation commitments (linked events are
            # represented authoritatively in the event section above).
            unlinked_rows = await db.fetch(
                """
                SELECT cm.id, cm.commitment_type, cm.scheduled_for, cm.created_at,
                       cm.created_by_operator_id, cm.conversation_id,
                       COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, $3) AS responsible,
                       COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS assignee_name
                FROM sms_conversation_commitments cm
                JOIN sms_conversations conv ON conv.id = cm.conversation_id AND conv.deleted_at IS NULL
                LEFT JOIN operators op ON op.id = COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, $3)
                WHERE cm.organization_id = $2
                  AND cm.conversation_id = ANY($1::TEXT[])
                  AND cm.status = 'pending'
                  AND cm.callback_obligation_id IS NULL
                  AND cm.obligation_id IS NULL
                  AND (
                    cm.event_id IS NULL
                    OR NOT EXISTS (SELECT 1 FROM events ev WHERE ev.id = cm.event_id)
                  )
                ORDER BY cm.scheduled_for ASC
                LIMIT 25
                """,
                conv_ids, org, owner_id,
            )
            for row in unlinked_rows:
                deadline = _parse_dt(row.get("scheduled_for"))
                if not deadline:
                    continue
                subtype = row.get("commitment_type") or "follow_up"
                items.append({
                    "commitment_id": f"sms_commitment:{row['id']}",
                    "commitment_type": "sms_commitment",
                    "type": "sms_commitment",
                    "status": "pending",
                    "scheduled_for": row.get("scheduled_for"),
                    "due_at": deadline.isoformat(),
                    "summary": f"{str(subtype).replace('_', ' ').title()} from Messages",
                    "assigned_operator": {
                        "operator_id": row.get("responsible"),
                        "name": row.get("assignee_name") or "Unassigned",
                    } if row.get("responsible") or row.get("assignee_name") else None,
                    "source_entity": "sms_conversation_commitment",
                    "source_record_id": row["id"],
                    "detail_href": f"/messages?conversation={row['conversation_id']}",
                    "contact": {"type": ctype, "id": contact_id},
                    "relationship_owner_id": owner_id,
                    "metadata": {"subtype": subtype, "legacy_fallback": True},
                })

    # Parked review date (read-only; personal My Work source visibility:
    # relationship owner or their manager team, or admin).
    parked_allowed = bool(context.get("is_admin")) or (
        owner_id is not None
        and owner_id in (context.get("team_ids") or [])
    )
    parked = await db.fetchrow(
        """
        SELECT parked_at, parked_follow_up_at FROM contact_work_state
        WHERE entity_type = $1 AND entity_id = $2
          AND (organization_id = $3 OR organization_id IS NULL)
          AND parked_at IS NOT NULL
        """,
        ctype, contact_id, org,
    ) if parked_allowed else None
    is_parked = bool(parked and parked.get("parked_at"))
    if parked and parked.get("parked_follow_up_at"):
        items.append({
            "commitment_id": f"parked:{ctype}:{contact_id}:{parked['parked_follow_up_at']}",
            "commitment_type": "parked_review",
            "type": "parked_review",
            "status": "scheduled",
            "scheduled_for": parked["parked_follow_up_at"],
            "due_at": parked["parked_follow_up_at"],
            "summary": "Parked contact review",
            "assigned_operator": {"operator_id": owner_id, "name": owner_name or "Relationship owner"} if owner_id else None,
            "source_entity": "contact_work_state",
            "source_record_id": contact_id,
            "detail_href": _contact_href(ctype, contact_id),
            "contact": {"type": ctype, "id": contact_id},
            "read_only": True,
            "never_auto_unpark": True,
        })

    # Relationship check-in (derived canonical maintenance; not a fake meeting).
    # Source visibility mirrors My Work: relationship owner, team manager/admin.
    checkin_allowed = bool(context.get("is_admin")) or (
        owner_id is not None and owner_id in (context.get("team_ids") or [])
    )
    if ctype in ("agent", "buyer") and checkin_allowed and not is_parked:
        status_col = "connection_status" if ctype == "agent" else "relationship_status"
        rel_row = await db.fetchrow(
            f"""
            SELECT id, {status_col} AS relationship_status, last_meaningful_interaction_at,
                   relationship_established_at, next_check_in_at, created_at
            FROM {table} WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            contact_id, org,
        )
        if rel_row:
            pending_rows = await db.fetch(
                f"""
                SELECT event_time FROM events
                WHERE {event_col} = $1 AND organization_id = $2 AND deleted_at IS NULL
                  AND LOWER(COALESCE(status, '')) = 'pending'
                  AND LOWER(COALESCE(event_purpose, 'follow_up')) IN ('appointment', 'follow_up', 'callback')
                  AND event_time::timestamptz >= ($3::text)::timestamptz
                  AND (assigned_operator_id = $4 OR assigned_operator_id IS NULL)
                """,
                contact_id, org, now_dt.isoformat(), owner_id,
            )
            preliminary = compute_maintenance_state(
                status=rel_row.get("relationship_status"),
                last_meaningful_interaction_at=rel_row.get("last_meaningful_interaction_at"),
                relationship_established_at=rel_row.get("relationship_established_at"),
                next_check_in_at=rel_row.get("next_check_in_at"),
                pending_commitment_times=[],
                now=now_dt,
            )
            window_days = int(preliminary.get("maintenance_interval_days") or 30)
            window_end = now_dt + timedelta(days=window_days)
            qualifying_times = []
            for r in pending_rows:
                raw_time = r.get("event_time")
                parsed_time = _parse_dt(raw_time)
                if parsed_time and now_dt <= parsed_time <= window_end:
                    qualifying_times.append(raw_time)
            state = compute_maintenance_state(
                status=rel_row.get("relationship_status"),
                last_meaningful_interaction_at=rel_row.get("last_meaningful_interaction_at"),
                relationship_established_at=rel_row.get("relationship_established_at"),
                next_check_in_at=rel_row.get("next_check_in_at"),
                pending_commitment_times=qualifying_times,
                now=now_dt,
            )
            if not state.get("next_commitment_at") and state.get("maintenance_due_at"):
                due = _parse_dt(state.get("maintenance_due_at"))
                if due:
                    items.append({
                        "commitment_id": f"relationship_check_in:{ctype}:{contact_id}",
                        "commitment_type": "relationship_check_in",
                        "type": "relationship_check_in",
                        "status": "overdue" if due < now_dt else "scheduled",
                        "scheduled_for": None,
                        "due_at": due.isoformat(),
                        "summary": "Relationship check-in due",
                        "assigned_operator": {"operator_id": owner_id, "name": owner_name or "Relationship owner"} if owner_id else None,
                        "source_entity": table,
                        "source_record_id": contact_id,
                        "detail_href": _contact_href(ctype, contact_id),
                        "contact": {"type": ctype, "id": contact_id},
                        "relationship_owner_id": owner_id,
                        "evidence": {
                            "maintenance_interval_days": state.get("maintenance_interval_days"),
                            "maintenance_overdue": bool(state.get("maintenance_overdue")),
                            "explicit_override": bool(rel_row.get("next_check_in_at")),
                        },
                        "completion_semantics": "meaningful_interaction_or_schedule_change",
                    })

    if ctype == "lead":
        ho_params: list[Any] = [org, contact_id]
        ho_vis = "TRUE"
        if not context.get("is_admin"):
            ho_params.append(context.get("team_ids"))
            ho_vis = "(h.from_operator_id = ANY($3::TEXT[]) OR h.to_operator_id = ANY($3::TEXT[]))"
        ho_rows = await db.fetch(
            f"""
            SELECT h.id, h.from_operator_id, h.to_operator_id, h.appointment_id,
                   h.request_note, h.created_at
            FROM opportunity_handoffs h
            JOIN leads l ON l.id = h.lead_id AND l.organization_id = h.organization_id AND l.deleted_at IS NULL
            WHERE h.organization_id = $1 AND h.lead_id = $2 AND h.status = 'pending'
              AND {ho_vis}
            """,
            *ho_params,
        )
        for ho in ho_rows:
            items.append({
                "commitment_id": f"handoff:{ho['id']}",
                "commitment_type": "opportunity_handoff",
                "type": "handoff",
                "status": "pending",
                "scheduled_for": None,
                "due_at": now_dt.isoformat(),
                "summary": "Incoming opportunity handoff",
                "source_entity": "opportunity_handoff",
                "source_record_id": ho["id"],
                "detail_href": f"/leads/{contact_id}?handoff={ho['id']}",
                "contact": {"type": ctype, "id": contact_id},
                "relationship_owner_id": owner_id,
                "evidence": {
                    "handoff_id": ho["id"],
                    "from_operator_id": ho.get("from_operator_id"),
                    "to_operator_id": ho.get("to_operator_id"),
                    "appointment_id": ho.get("appointment_id"),
                    "request_note": ho.get("request_note"),
                    "requires_acceptance": True,
                },
            })

    items.sort(key=lambda it: (it.get("due_at") or it.get("scheduled_for") or "9999", it.get("commitment_id") or ""))
    return items[:25]


class CommitmentError(Exception):
    pass


class CommitmentForbidden(CommitmentError):
    pass


class CommitmentValidationError(CommitmentError):
    pass


class CommitmentService:
    def __init__(self, db):
        self.db = db

    def _allowed_domains(self, current_user: dict[str, Any]) -> list[str]:
        role = str(current_user.get("role") or "").lower()
        if role not in (ROLE_ADMIN, ROLE_MANAGER, "employee"):
            raise CommitmentForbidden("Commitment access requires an active operator role.")
        if current_user.get("is_training_context"):
            raise CommitmentForbidden("Commitments are not available in training context.")
        if role == ROLE_ADMIN:
            return list(DOMAINS)
        domains = []
        if has_agent_access(current_user):
            domains.append("agent")
        if has_buyer_access(current_user):
            domains.append("buyer")
        if has_prospect_access(current_user):
            domains.append("lead")
        return domains

    async def _resolve_target(self, current_user: dict[str, Any], target_operator_id: Optional[str]) -> str:
        actor_id = current_user.get("operator_id")
        if not actor_id:
            raise CommitmentForbidden("Unknown actor.")
        target = target_operator_id or actor_id
        org = current_user.get("organization_id")
        if not org:
            raise CommitmentForbidden("Organization context is required.")
        if target != actor_id:
            if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
                raise CommitmentForbidden("Only managers or administrators can view another representative's commitments.")
            scoped = await get_scoped_operator_ids(current_user, self.db)
            if scoped is not None and target not in scoped:
                raise CommitmentForbidden("Target representative is outside your team scope.")
        op = await self.db.fetchrow(
            "SELECT id, is_active FROM operators WHERE id = $1 AND organization_id = $2",
            target, org,
        )
        if not op:
            raise CommitmentValidationError("Representative not found.")
        if int(op["is_active"] or 0) != 1:
            raise CommitmentValidationError("Representative is inactive.")
        return target

    async def _contact_names(self, entity: str, ids: set[str]) -> dict[str, dict[str, Any]]:
        if not ids:
            return {}
        cfg = ENTITY_CONFIG[entity]
        table = cfg["table"]
        if entity == "lead":
            rows = await self.db.fetch(
                "SELECT id, COALESCE(owner_name, 'Seller Prospect') AS name, owner_phone AS phone FROM leads WHERE id = ANY($1::TEXT[])",
                list(ids),
            )
        else:
            rows = await self.db.fetch(
                f"SELECT id, COALESCE(full_name, '{entity.title()}') AS name, phone FROM {table} WHERE id = ANY($1::TEXT[])",
                list(ids),
            )
        return {r["id"]: {"name": r["name"], "phone": r.get("phone")} for r in rows}

    def _serialize_item(self, c: dict[str, Any], now_dt: datetime, end_today: datetime) -> dict[str, Any]:
        deadline = _parse_dt(c.get("deadline"))
        immediate = bool(c.get("immediate"))
        overdue = bool(deadline and deadline < now_dt and not immediate)
        due_today = bool(
            immediate
            or (deadline and deadline >= now_dt and deadline < end_today)
        )
        item = dict(c)
        item.update({
            "due_at": c.get("deadline"),
            "deadline": c.get("deadline"),
            "overdue": overdue,
            "due_today": due_today and not overdue,
            "scheduled_for": c.get("scheduled_for"),
            "contact_href": _contact_href(c["contact_type"], c["contact_id"]),
        })
        return item

    async def _gather_sources(
        self,
        *,
        allowed: list[str],
        entities: list[str],
        include_deal_only: bool,
        org: Optional[str],
        target: str,
        now_dt: datetime,
    ) -> tuple[list[tuple[str, list[dict[str, Any]]]], list[dict[str, str]]]:
        """Collect canonical sources with per-source partial-failure reporting."""
        sources: list[tuple[str, list[dict[str, Any]]]] = []
        errors: list[dict[str, str]] = []
        for entity in entities:
            try:
                raw = await collect_operator_commitments(
                    self.db, entity=entity, organization_id=org,
                    operator_id=target, now=now_dt, include_beyond_horizon=True,
                )
            except Exception:
                logger.exception("Failed to collect %s commitments", entity)
                errors.append({
                    "source": entity,
                    "message": f"The {entity} commitments could not be loaded.",
                })
                continue
            sources.append((entity, raw))
        if include_deal_only:
            try:
                raw = await collect_operator_commitments(
                    self.db, entity="lead", organization_id=org,
                    operator_id=target, now=now_dt, include_beyond_horizon=True,
                )
                deal_raw = [
                    c for c in raw
                    if str(c.get("type") or "") in DEAL_COMMITMENT_TYPES
                ]
                sources.append(("deal", deal_raw))
            except Exception:
                logger.exception("Failed to collect deal commitments")
                errors.append({
                    "source": "deal",
                    "message": "Authorized departmental deal commitments could not be loaded.",
                })
        return sources, errors

    async def _viewer_buyer_visible_deal_ids(
        self,
        current_user: dict[str, Any],
        deal_ids: set[str],
    ) -> set[str]:
        """Deal IDs where the viewer may see buyer details under canonical deal permissions.

        Uses one batched context load instead of per-deal queries. Live
        capability reload comes from resolve_deal_scope when Phase 5E is on.
        """
        if not deal_ids:
            return set()
        scope = await resolve_deal_scope(self.db, current_user)
        if scope.get("is_admin") or scope.get("has_buyer"):
            return set(deal_ids)
        actor_id = scope.get("actor_id")
        org = current_user.get("organization_id")
        if not actor_id or not org:
            return set()
        ids = list(deal_ids)
        acquisition_owner = acquisition_owner_sql("l", "a")
        deal_rows = await self.db.fetch(
            f"""
            SELECT d.id, d.lead_id, d.created_by_operator_id,
                   d.updated_by_operator_id, d.closing_coordinator_operator_id,
                   l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner} AS effective_acquisition_owner_id,
                   b.assigned_representative_id AS assignment_buyer_owner_id
            FROM deals d
            JOIN leads l ON l.id = d.lead_id AND l.organization_id = d.organization_id
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
                              AND b.organization_id = d.organization_id
            WHERE d.organization_id = $1 AND d.id = ANY($2::TEXT[])
            """,
            org, ids,
        )
        contexts: dict[str, dict[str, Any]] = {}
        lead_to_deals: dict[str, list[str]] = {}
        for row in deal_rows:
            deal_id = str(row["id"])
            lead_id = str(row["lead_id"])
            lead_to_deals.setdefault(lead_id, []).append(deal_id)
            contexts[deal_id] = {
                "lead_owner_id": row.get("lead_owner_id"),
                "lead_opportunity_owner_id": row.get("lead_opportunity_owner_id"),
                "effective_acquisition_owner_id": row.get("effective_acquisition_owner_id"),
                "created_by_operator_id": row.get("created_by_operator_id"),
                "updated_by_operator_id": row.get("updated_by_operator_id"),
                "closing_coordinator_operator_id": row.get("closing_coordinator_operator_id"),
                "assignment_buyer_owner_id": row.get("assignment_buyer_owner_id"),
                "disposition_owner_id": None,
                "tc_owner_id": None,
                "collaborator_ids": [],
                "contributor_ids": [],
                "engagement_creator_ids": [],
                "assignment_performer_ids": [],
                "task_responsible_ids": [],
            }
        if not contexts:
            return set()
        resp_rows = await self.db.fetch(
            "SELECT deal_id, department, operator_id FROM deal_responsibilities "
            "WHERE deal_id = ANY($1::TEXT[]) AND operator_id IS NOT NULL",
            ids,
        )
        for row in resp_rows:
            ctx = contexts.get(str(row["deal_id"]))
            if not ctx:
                continue
            if row["department"] == "dispositions":
                ctx["disposition_owner_id"] = row["operator_id"]
            elif row["department"] == "transaction_coordination":
                ctx["tc_owner_id"] = row["operator_id"]
        collab_rows = await self.db.fetch(
            "SELECT deal_id, operator_id FROM deal_collaborators "
            "WHERE deal_id = ANY($1::TEXT[]) AND removed_at IS NULL",
            ids,
        )
        for row in collab_rows:
            ctx = contexts.get(str(row["deal_id"]))
            if ctx:
                ctx["collaborator_ids"].append(row["operator_id"])
        contrib_rows = await self.db.fetch(
            """
            SELECT entity_type, entity_id, lead_id
            FROM relationship_contributions
            WHERE organization_id = $1 AND operator_id = $2
              AND (entity_id = ANY($3::TEXT[]) OR lead_id = ANY($4::TEXT[]))
            """,
            org, actor_id, ids, list(lead_to_deals.keys()),
        )
        for row in contrib_rows:
            matched: set[str] = set()
            if row["entity_type"] == "deal" and str(row["entity_id"]) in contexts:
                matched.add(str(row["entity_id"]))
            if row.get("lead_id"):
                matched.update(lead_to_deals.get(str(row["lead_id"]), []))
            for deal_id in matched:
                contexts[deal_id]["contributor_ids"].append(actor_id)
        engagement_rows = await self.db.fetch(
            """
            SELECT DISTINCT deal_id
            FROM deal_buyer_engagements
            WHERE deal_id = ANY($1::TEXT[])
              AND (created_by_operator_id = $2 OR updated_by_operator_id = $2)
            """,
            ids, actor_id,
        )
        for row in engagement_rows:
            ctx = contexts.get(str(row["deal_id"]))
            if ctx:
                ctx["engagement_creator_ids"].append(actor_id)
        performer_rows = await self.db.fetch(
            """
            SELECT DISTINCT deal_id
            FROM deal_events
            WHERE deal_id = ANY($1::TEXT[])
              AND event_type IN ('assignment_signed', 'closed')
              AND COALESCE(performed_by_operator_id, actor_operator_id) = $2
            """,
            ids, actor_id,
        )
        for row in performer_rows:
            ctx = contexts.get(str(row["deal_id"]))
            if ctx:
                ctx["assignment_performer_ids"].append(actor_id)
        if phase5d_enabled():
            task_owner = effective_task_owner_sql("t", "l", "a", "ddr", "tdr")
            task_rows = await self.db.fetch(
                f"""
                SELECT DISTINCT t.deal_id
                FROM deal_tasks t
                JOIN deals d ON d.id = t.deal_id AND d.organization_id = t.organization_id
                JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                            AND l.deleted_at IS NULL
                WHERE t.organization_id = $1 AND t.deal_id = ANY($2::TEXT[])
                  AND ({task_owner}) = $3
                """,
                org, ids, actor_id,
            )
            for row in task_rows:
                ctx = contexts.get(str(row["deal_id"]))
                if ctx:
                    ctx["task_responsible_ids"].append(actor_id)
        visible: set[str] = set()
        for deal_id, context in contexts.items():
            perms = permissions_for_scope(scope, context)
            if perms.can_view_buyer_details:
                visible.add(deal_id)
        return visible

    async def _hydrate_page_items(
        self,
        items: list[dict[str, Any]],
        *,
        allowed: list[str],
        org: Optional[str],
        current_user: dict[str, Any],
    ) -> None:
        # Hydrate contact identity only for domains the caller is authorized to
        # browse. Capability-only deal participants never receive lead
        # contact names/phones through the commitment projection.
        names_by_domain: dict[str, dict[str, dict[str, Any]]] = {}
        for entity in {it["contact_type"] for it in items}:
            if entity not in allowed:
                names_by_domain[entity] = {}
                continue
            ids = {it["contact_id"] for it in items if it["contact_type"] == entity}
            names_by_domain[entity] = await self._contact_names(entity, ids)
        operator_ids: set[str] = set()
        for it in items:
            for key in ("assigned_operator_id", "assigning_operator_id"):
                if it.get(key):
                    operator_ids.add(it[key])
        operator_names: dict[str, str] = {}
        if operator_ids:
            op_rows = await self.db.fetch(
                """
                SELECT id,
                       COALESCE(NULLIF(TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')), ''), username) AS name
                FROM operators
                WHERE id = ANY($1::TEXT[]) AND organization_id = $2
                """,
                list(operator_ids), org,
            )
            operator_names = {r["id"]: r["name"] for r in op_rows}
        deal_ids: set[str] = set()
        for it in items:
            for container in ("evidence", "metadata"):
                value = it.get(container)
                if isinstance(value, dict) and value.get("deal_id"):
                    deal_ids.add(str(value["deal_id"]))
        buyer_visible = await self._viewer_buyer_visible_deal_ids(
            current_user, deal_ids,
        )
        for it in items:
            info = names_by_domain.get(it["contact_type"], {}).get(it["contact_id"], {})
            it["contact_name"] = info.get("name")
            it["contact_phone"] = info.get("phone")
            it["owner_operator_id"] = it.get("relationship_owner_id")
            it["assigned_operator_name"] = operator_names.get(it.get("assigned_operator_id"))
            it["assigning_operator_name"] = operator_names.get(it.get("assigning_operator_id"))
            item_deal_ids = {
                str(container.get("deal_id"))
                for container in (it.get("evidence"), it.get("metadata"))
                if isinstance(container, dict) and container.get("deal_id")
            }
            if item_deal_ids and not item_deal_ids.issubset(buyer_visible):
                for container in ("evidence", "metadata"):
                    if isinstance(it.get(container), (dict, list)):
                        it[container] = _strip_buyer_details(it[container])

    async def list_commitments(
        self,
        current_user: dict[str, Any],
        *,
        domain: Optional[str] = None,
        target_operator_id: Optional[str] = None,
        contact_type: Optional[str] = None,
        contact_id: Optional[str] = None,
        status_filter: Optional[str] = None,
        type_filter: Optional[str] = None,
        page: int = 1,
        per_page: int = 25,
    ) -> dict[str, Any]:
        allowed = self._allowed_domains(current_user)
        target = await self._resolve_target(current_user, target_operator_id)
        if domain:
            d = normalize_domain(domain)
            if d not in allowed:
                raise CommitmentForbidden(f"You do not have access to the {d} domain.")
            entities = [d]
        else:
            entities = allowed
        if contact_type:
            ct = normalize_domain(contact_type)
            if ct not in allowed:
                raise CommitmentForbidden(f"You do not have access to the {ct} contact type.")
            if ct not in entities:
                raise CommitmentValidationError("contact_type does not match the requested domain.")
            entities = [ct]
        org = current_user.get("organization_id")
        now_dt = _now()
        commitment_filter = (type_filter or "").strip().lower()
        status_value = (status_filter or "open").strip().lower()
        if status_value not in ("open", "overdue", "due_today", "upcoming", "all"):
            raise CommitmentValidationError("Unsupported commitment status filter.")
        tz_name = await _organization_timezone(self.db, org)
        _start_today, end_today = _local_day_bounds(now_dt, tz_name)
        include_deal_only = (
            phase5e_enabled()
            and domain is None
            and contact_type is None
            and "lead" not in allowed
        )
        if domain is None and contact_type is None and "lead" in allowed:
            # The full lead source already carries authorized deal commitments.
            include_deal_only = False
        sources, errors = await self._gather_sources(
            allowed=allowed,
            entities=entities,
            include_deal_only=include_deal_only,
            org=org,
            target=target,
            now_dt=now_dt,
        )
        seen: set[str] = set()
        items: list[dict[str, Any]] = []
        for _bucket, raw in sources:
            for c in raw:
                commitment_id = str(c.get("commitment_id") or "")
                if commitment_id in seen:
                    continue
                seen.add(commitment_id)
                if contact_type and c["contact_type"] != normalize_domain(contact_type):
                    continue
                if contact_id and c["contact_id"] != contact_id:
                    continue
                item = self._serialize_item(c, now_dt, end_today)
                deadline = _parse_dt(c.get("deadline"))
                immediate = bool(c.get("immediate"))
                if status_value == "overdue" and not item["overdue"]:
                    continue
                if status_value == "due_today" and not item["due_today"]:
                    continue
                if status_value == "upcoming" and (
                    immediate or not deadline or deadline < now_dt
                ):
                    continue
                if commitment_filter and commitment_filter not in (
                    str(c.get("type") or "").lower(),
                    str(c.get("commitment_type") or "").lower(),
                ):
                    continue
                items.append(item)
        items.sort(key=lambda it: (
            _parse_dt(it.get("deadline")) or datetime.max.replace(tzinfo=timezone.utc),
            it.get("commitment_id") or "",
        ))
        total = len(items)
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 25)), 100)
        pages = max(1, math.ceil(total / per_page)) if total else 0
        start = (page - 1) * per_page
        page_items = items[start:start + per_page]
        await self._hydrate_page_items(
            page_items, allowed=allowed, org=org, current_user=current_user,
        )
        return {
            "items": page_items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": pages,
            "timezone": tz_name,
            "domains": allowed,
            "includes_deal_commitments": include_deal_only or "lead" in allowed,
            "errors": errors,
        }

    async def summary(
        self,
        current_user: dict[str, Any],
        *,
        target_operator_id: Optional[str] = None,
    ) -> dict[str, Any]:
        allowed = self._allowed_domains(current_user)
        target = await self._resolve_target(current_user, target_operator_id)
        org = current_user.get("organization_id")
        now_dt = _now()
        tz_name = await _organization_timezone(self.db, org)
        start_today, end_today = _local_day_bounds(now_dt, tz_name)
        include_deal_only = phase5e_enabled() and "lead" not in allowed
        sources, errors = await self._gather_sources(
            allowed=allowed,
            entities=allowed,
            include_deal_only=include_deal_only,
            org=org,
            target=target,
            now_dt=now_dt,
        )
        seen: set[str] = set()
        due_today = 0
        overdue = 0
        total_open = 0
        by_domain: dict[str, dict[str, int]] = {}
        preview_candidates: list[dict[str, Any]] = []
        for bucket, raw in sources:
            d_due = 0
            d_over = 0
            for c in raw:
                commitment_id = str(c.get("commitment_id") or "")
                if commitment_id in seen:
                    continue
                seen.add(commitment_id)
                total_open += 1
                item = self._serialize_item(c, now_dt, end_today)
                if item["due_today"]:
                    due_today += 1
                    d_due += 1
                    preview_candidates.append(item)
                elif item["overdue"]:
                    overdue += 1
                    d_over += 1
                    preview_candidates.append(item)
            by_domain[bucket] = {"due_today": d_due, "overdue": d_over}
        deadline_key = lambda it: (
            _parse_dt(it.get("deadline")) or datetime.max.replace(tzinfo=timezone.utc),
            it.get("commitment_id") or "",
        )
        overdue_preview = sorted(
            (it for it in preview_candidates if it["overdue"]),
            key=deadline_key,
        )[:4]
        due_today_preview = sorted(
            (it for it in preview_candidates if not it["overdue"]),
            key=deadline_key,
        )[:4]
        preview = overdue_preview + due_today_preview
        await self._hydrate_page_items(
            preview, allowed=allowed, org=org, current_user=current_user,
        )
        return {
            "operator_id": target,
            "generated_at": now_dt.isoformat(),
            "timezone": tz_name,
            "definitions": {
                "due_today": f"Open commitments due later today in the organization timezone ({tz_name}) or immediate unscheduled callbacks needing action now; excludes overdue.",
                "overdue": "Open commitments whose scheduled time/SLA deadline is in the past; immediate unscheduled callbacks are tracked as Due Today instead.",
            },
            "due_today": due_today,
            "overdue": overdue,
            "total_open": total_open,
            "by_domain": by_domain,
            "domains": allowed,
            "includes_deal_commitments": include_deal_only or "lead" in allowed,
            "preview": preview,
            "errors": errors,
        }

_UNSET = object()


async def sync_sms_commitments_for_event(
    executor,
    *,
    event_id: str,
    event_time: Optional[str] = None,
    assigned_operator_id: Any = _UNSET,
    status: Optional[str] = None,
) -> int:
    """Synchronize linked SMS conversation commitments inside the caller's tx.

    The calendar event is authoritative for a scheduled occurrence's time,
    assignment and completion/cancellation state. This repairs stale linked
    rows (previously never updated on reschedule/complete/cancel/reassign)
    without changing any unrelated commitment.
    """
    now_iso = datetime.now(timezone.utc).isoformat()
    sets: list[str] = ["updated_at = $1"]
    params: list[Any] = [now_iso]
    idx = 2
    if event_time is not None:
        sets.append(f"scheduled_for = ${idx}")
        params.append(event_time)
        idx += 1
    if assigned_operator_id is not _UNSET:
        sets.append(f"assigned_operator_id = ${idx}")
        params.append(assigned_operator_id)
        idx += 1
    mapped_status: Optional[str] = None
    if status is not None:
        normalized = str(status).strip().lower()
        if normalized in ("completed",):
            mapped_status = "completed"
        elif normalized in ("canceled", "cancelled", "no show", "no_show"):
            mapped_status = "cancelled"
        elif normalized in ("pending", ""):
            mapped_status = "pending"
        if mapped_status:
            sets.append(f"status = ${idx}")
            params.append(mapped_status)
            idx += 1
            if mapped_status == "pending":
                sets.append("overdue_notified_at = NULL")
    if len(sets) == 1:
        return 0
    params.append(event_id)
    result = await executor.execute(
        f"""
        UPDATE sms_conversation_commitments
        SET {', '.join(sets)}
        WHERE event_id = ${idx}
        """,
        *params,
    )
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0
