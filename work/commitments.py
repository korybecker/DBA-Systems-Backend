"""
backend/work/commitments.py

Authoritative personal commitment queue support (Phase 3 correction pass).

Responsibility follows actual work assignment:
- events: event.assigned_operator_id, else contact owner;
- callbacks: obligation.assigned_operator_id, else linked event assignee, else
  contact owner;
- SMS response obligations: conversation assigned_operator_id, else owner;
- SMS conversation commitments: commitment assignee, conversation assignee,
  else owner.

Deadlines:
- callbacks: needs_callback is actionable now (not overdue); scheduled is
  overdue only after scheduled_for (same as CallbackService);
- SMS response: business-hours deadline via authoritative
  sms.workflow.response_deadline_for + org settings (newly received texts are
  not immediately overdue);
- conversation commitments: pending scheduled_for < now;
- events: pending event_time < now. Events linked to callback obligations or
  conversation commitments are deduplicated by their link.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from inventory.eligibility import ENTITY_CONFIG, normalize_domain
from sms.response import SmsResponseService
from sms.workflow import response_deadline_for

FOLLOW_UP_HORIZON_DAYS = 7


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
    except Exception:
        return None


def _sms_kind(entity: str) -> str:
    return "prospect" if entity == "lead" else entity


def _kind_to_entity(kind: str) -> Optional[str]:
    if kind in ("lead", "prospect"):
        return "lead"
    if kind in ("agent", "buyer"):
        return kind
    return None


async def _settings_for(db, org_id: str, cache: dict) -> dict:
    if org_id not in cache:
        try:
            cache[org_id] = await SmsResponseService(db).get_settings(org_id)
        except Exception:
            cache[org_id] = {}
    return cache[org_id]


async def collect_commitments(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_id: str,
    now: Optional[datetime] = None,
) -> dict[str, list[dict]]:
    """Return {'due': [...], 'overdue': [...]} contact-grouped commitment rows."""
    entity = normalize_domain(entity)
    cfg = ENTITY_CONFIG[entity]
    table = cfg["table"]
    owner_col = cfg["owner_col"]
    event_col = cfg["event_col"]
    org = organization_id
    now_dt = (now or _now()).astimezone(timezone.utc)
    horizon_dt = now_dt + timedelta(days=FOLLOW_UP_HORIZON_DAYS)
    entries: list[dict] = []

    # ── 1. Open callback obligations (dedupes linked event) ────────────────
    callback_rows = await db.fetch(
        f"""
        SELECT o.id, o.state, o.first_required_attention_at, o.scheduled_for,
               o.scheduled_event_id,
               COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id, o.organization_id
        FROM communication_obligations o
        JOIN {table} c ON c.id = o.contact_id
                       AND c.organization_id = o.organization_id
                       AND c.deleted_at IS NULL
        LEFT JOIN events e ON e.id = o.scheduled_event_id AND e.deleted_at IS NULL
        WHERE o.kind = 'callback'
          AND o.state IN ('needs_callback','scheduled')
          AND c.organization_id = $1
          AND COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) = $2
        """,
        org, operator_id,
    )
    represented_event_ids = {
        r["scheduled_event_id"] for r in callback_rows if r.get("scheduled_event_id")
    }
    for row in callback_rows:
        if row["state"] == "needs_callback":
            due = now_dt
            kind = "callback_now"
            label = "Callback needed"
        else:
            due = _parse_dt(row.get("scheduled_for"))
            if not due:
                continue
            kind = "callback_scheduled"
            label = "Scheduled callback"
        entries.append({
            "entity_id": row["entity_id"],
            "commitment_type": kind,
            "label": label,
            "due_at": due,
            "source_id": row["id"],
            "overdue": due < now_dt and kind != "callback_now",
            "action_url": "/calls?view=callbacks",
        })

    # ── 2. SMS response obligations (business-hours deadline) ──────────────
    sms_kind = _sms_kind(entity)
    try:
        response_rows = await db.fetch(
            f"""
            SELECT o.id, o.conversation_id, o.state,
                   COALESCE(o.cycle_started_at, o.first_required_attention_at) AS cycle_start,
                   COALESCE(conv.assigned_operator_id, c.{owner_col}) AS responsible,
                   c.id AS entity_id, o.organization_id
            FROM communication_obligations o
            JOIN sms_conversations conv ON conv.id = o.conversation_id AND conv.deleted_at IS NULL
            LEFT JOIN {table} c ON c.id = conv.entity_id
                               AND c.organization_id = o.organization_id
                               AND c.deleted_at IS NULL
            WHERE o.kind = 'message_response'
              AND o.state = 'needs_response'
              AND conv.entity_kind = $3
              AND o.organization_id = $1
              AND c.id IS NOT NULL
              AND COALESCE(conv.assigned_operator_id, c.{owner_col}) = $2
            """,
            org, operator_id, sms_kind,
        )
    except Exception:
        response_rows = []
    settings_cache: dict[str, dict] = {}
    for row in response_rows:
        settings = await _settings_for(db, row["organization_id"], settings_cache)
        deadline_iso = response_deadline_for(row["cycle_start"], settings)
        deadline = _parse_dt(deadline_iso)
        if not deadline:
            continue
        entries.append({
            "entity_id": row["entity_id"],
            "commitment_type": "text_response",
            "label": "Text response due",
            "due_at": deadline,
            "source_id": row["id"],
            "overdue": deadline < now_dt,
            "action_url": f"/messages?conversation={row['conversation_id']}",
        })

    # ── 3. SMS conversation commitments (dedupes linked obligation/event) ──
    try:
        commitment_rows = await db.fetch(
            f"""
            SELECT cm.id, cm.event_id, cm.commitment_type, cm.scheduled_for,
                   COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) AS responsible,
                   conv.entity_kind, conv.entity_id, c.id AS contact_id,
                   cm.organization_id, conv.id AS conversation_id
            FROM sms_conversation_commitments cm
            JOIN sms_conversations conv ON conv.id = cm.conversation_id AND conv.deleted_at IS NULL
            LEFT JOIN {table} c ON c.id = conv.entity_id
                               AND c.organization_id = cm.organization_id
                               AND c.deleted_at IS NULL
            WHERE cm.status = 'pending'
              AND cm.callback_obligation_id IS NULL
              AND cm.obligation_id IS NULL
              AND cm.organization_id = $1
              AND c.id IS NOT NULL
              AND COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) = $2
            """,
            org, operator_id,
        )
    except Exception:
        commitment_rows = []
    for row in commitment_rows:
        if _kind_to_entity(row["entity_kind"]) != entity:
            continue
        due = _parse_dt(row.get("scheduled_for"))
        if not due:
            continue
        if row.get("event_id"):
            represented_event_ids.add(row["event_id"])
        entries.append({
            "entity_id": row["contact_id"],
            "commitment_type": f"sms_{row['commitment_type']}",
            "label": f"{str(row['commitment_type']).replace('_', ' ').title()} from Messages",
            "due_at": due,
            "source_id": row["id"],
            "overdue": due < now_dt,
            "action_url": f"/messages?conversation={row['conversation_id']}",
        })

    # ── 4. Direct pending events (not represented by callback/commitment) ──
    event_rows = await db.fetch(
        f"""
        SELECT e.id, e.event_time, e.event_purpose, e.assigned_operator_id,
               COALESCE(e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id
        FROM events e
        JOIN {table} c ON c.id = e.{event_col}
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        WHERE e.deleted_at IS NULL
          AND LOWER(COALESCE(e.status, '')) = 'pending'
          AND COALESCE(e.assigned_operator_id, c.{owner_col}) = $2
        """,
        org, operator_id,
    )
    for row in event_rows:
        if row["id"] in represented_event_ids:
            continue
        due = _parse_dt(row.get("event_time"))
        if not due:
            continue
        purpose = (row.get("event_purpose") or "follow_up").replace("_", " ").title()
        entries.append({
            "entity_id": row["entity_id"],
            "commitment_type": row.get("event_purpose") or "follow_up",
            "label": f"{purpose} scheduled",
            "due_at": due,
            "source_id": row["id"],
            "overdue": due < now_dt,
            "action_url": "/calendar",
        })

    # ── 4b. Parked follow-up dates (surface only; never auto-unpark/dial) ──
    parked_rows = await db.fetch(
        f"""
        SELECT c.id AS entity_id, ws.parked_follow_up_at
        FROM contact_work_state ws
        JOIN {table} c ON c.id = ws.entity_id
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        WHERE ws.entity_type = $2
          AND ws.parked_at IS NOT NULL
          AND COALESCE(ws.parked_follow_up_at, '') <> ''
          AND c.{owner_col} = $3
        """,
        org, entity, operator_id,
    )
    for row in parked_rows:
        due = _parse_dt(row.get("parked_follow_up_at"))
        if not due:
            continue
        entries.append({
            "entity_id": row["entity_id"],
            "commitment_type": "parked_follow_up",
            "label": "Parked follow-up",
            "due_at": due,
            "source_id": f"parked:{row['entity_id']}:{row['parked_follow_up_at']}",
            "overdue": due < now_dt,
            "action_url": f"/work?domain={entity}&queue=parked",
        })

    # ── Group by contact for each queue (nearest commitment wins) ──────────
    due_map: dict[str, dict] = {}
    overdue_map: dict[str, dict] = {}
    for entry in entries:
        due = entry["due_at"]
        if entry["overdue"] and due < now_dt:
            current = overdue_map.get(entry["entity_id"])
            if current is None or due < current["due_at"]:
                overdue_map[entry["entity_id"]] = entry
        elif now_dt <= due <= horizon_dt or entry["commitment_type"] == "callback_now":
            current = due_map.get(entry["entity_id"])
            if current is None or due < current["due_at"]:
                due_map[entry["entity_id"]] = entry
    return {
        "due": sorted(due_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
        "overdue": sorted(overdue_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
    }


async def commitment_contact_ids(
    db,
    *,
    entity: str,
    queue: str,
    organization_id: Optional[str],
    operator_id: str,
    now: Optional[datetime] = None,
) -> tuple[list[dict], int]:
    result = await collect_commitments(
        db, entity=entity, organization_id=organization_id,
        operator_id=operator_id, now=now,
    )
    rows = result["overdue"] if queue == "overdue" else result["due"]
    return rows, len(rows)

async def collect_commitments_bulk(
    db,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_ids: list[str],
    now: Optional[datetime] = None,
) -> dict[str, dict[str, list[dict]]]:
    """Set-based bulk version of collect_commitments for analytics.

    Executes a fixed number of queries per domain regardless of employee count,
    preserving the same responsibility, deadline, dedupe and grouping rules as
    collect_commitments. Returns {operator_id: {"due": [...], "overdue": [...]}}.
    """
    if not operator_ids:
        return {}
    entity = normalize_domain(entity)
    cfg = ENTITY_CONFIG[entity]
    table = cfg["table"]
    owner_col = cfg["owner_col"]
    event_col = cfg["event_col"]
    org = organization_id
    now_dt = (now or _now()).astimezone(timezone.utc)
    horizon_dt = now_dt + timedelta(days=FOLLOW_UP_HORIZON_DAYS)
    ops = list(operator_ids)
    entries_by_op: dict[str, list[dict]] = {op: [] for op in ops}
    represented_by_op: dict[str, set[str]] = {op: set() for op in ops}

    callback_rows = await db.fetch(
        f"""
        SELECT o.id, o.state, o.first_required_attention_at, o.scheduled_for,
               o.scheduled_event_id,
               COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id, o.organization_id
        FROM communication_obligations o
        JOIN {table} c ON c.id = o.contact_id
                       AND c.organization_id = o.organization_id
                       AND c.deleted_at IS NULL
        LEFT JOIN events e ON e.id = o.scheduled_event_id AND e.deleted_at IS NULL
        WHERE o.kind = 'callback'
          AND o.state IN ('needs_callback','scheduled')
          AND c.organization_id = $1
          AND COALESCE(o.assigned_operator_id, e.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
        """,
        org, ops,
    )
    for row in callback_rows:
        op = row["responsible"]
        if op not in entries_by_op:
            continue
        if row.get("scheduled_event_id"):
            represented_by_op[op].add(row["scheduled_event_id"])
        if row["state"] == "needs_callback":
            due = now_dt
            kind = "callback_now"
            label = "Callback needed"
        else:
            due = _parse_dt(row.get("scheduled_for"))
            if not due:
                continue
            kind = "callback_scheduled"
            label = "Scheduled callback"
        entries_by_op[op].append({
            "entity_id": row["entity_id"], "commitment_type": kind,
            "label": label, "due_at": due, "source_id": row["id"],
            "overdue": due < now_dt and kind != "callback_now",
        })

    sms_kind = _sms_kind(entity)
    try:
        response_rows = await db.fetch(
            f"""
            SELECT o.id, o.conversation_id, o.state,
                   COALESCE(o.cycle_started_at, o.first_required_attention_at) AS cycle_start,
                   COALESCE(conv.assigned_operator_id, c.{owner_col}) AS responsible,
                   c.id AS entity_id, o.organization_id
            FROM communication_obligations o
            JOIN sms_conversations conv ON conv.id = o.conversation_id AND conv.deleted_at IS NULL
            LEFT JOIN {table} c ON c.id = conv.entity_id
                               AND c.organization_id = o.organization_id
                               AND c.deleted_at IS NULL
            WHERE o.kind = 'message_response'
              AND o.state = 'needs_response'
              AND conv.entity_kind = $3
              AND o.organization_id = $1
              AND c.id IS NOT NULL
              AND COALESCE(conv.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
            """,
            org, ops, sms_kind,
        )
    except Exception:
        response_rows = []
    settings_cache: dict[str, dict] = {}
    for row in response_rows:
        op = row["responsible"]
        if op not in entries_by_op:
            continue
        settings = await _settings_for(db, row["organization_id"], settings_cache)
        deadline = _parse_dt(response_deadline_for(row["cycle_start"], settings))
        if not deadline:
            continue
        entries_by_op[op].append({
            "entity_id": row["entity_id"], "commitment_type": "text_response",
            "label": "Text response due", "due_at": deadline,
            "source_id": row["id"], "overdue": deadline < now_dt,
        })

    try:
        commitment_rows = await db.fetch(
            f"""
            SELECT cm.id, cm.event_id, cm.commitment_type, cm.scheduled_for,
                   COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) AS responsible,
                   conv.entity_kind, conv.entity_id, c.id AS contact_id, cm.organization_id
            FROM sms_conversation_commitments cm
            JOIN sms_conversations conv ON conv.id = cm.conversation_id AND conv.deleted_at IS NULL
            LEFT JOIN {table} c ON c.id = conv.entity_id
                               AND c.organization_id = cm.organization_id
                               AND c.deleted_at IS NULL
            WHERE cm.status = 'pending'
              AND cm.callback_obligation_id IS NULL
              AND cm.obligation_id IS NULL
              AND cm.organization_id = $1
              AND c.id IS NOT NULL
              AND COALESCE(cm.assigned_operator_id, conv.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
            """,
            org, ops,
        )
    except Exception:
        commitment_rows = []
    for row in commitment_rows:
        if _kind_to_entity(row["entity_kind"]) != entity:
            continue
        op = row["responsible"]
        if op not in entries_by_op:
            continue
        due = _parse_dt(row.get("scheduled_for"))
        if not due:
            continue
        if row.get("event_id"):
            represented_by_op[op].add(row["event_id"])
        entries_by_op[op].append({
            "entity_id": row["contact_id"],
            "commitment_type": f"sms_{row['commitment_type']}",
            "label": f"{str(row['commitment_type']).replace('_', ' ').title()} from Messages",
            "due_at": due, "source_id": row["id"], "overdue": due < now_dt,
        })

    event_rows = await db.fetch(
        f"""
        SELECT e.id, e.event_time, e.event_purpose, e.assigned_operator_id,
               COALESCE(e.assigned_operator_id, c.{owner_col}) AS responsible,
               c.id AS entity_id
        FROM events e
        JOIN {table} c ON c.id = e.{event_col}
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        WHERE e.deleted_at IS NULL
          AND LOWER(COALESCE(e.status, '')) = 'pending'
          AND COALESCE(e.assigned_operator_id, c.{owner_col}) = ANY($2::TEXT[])
        """,
        org, ops,
    )
    for row in event_rows:
        op = row["responsible"]
        if op not in entries_by_op or row["id"] in represented_by_op[op]:
            continue
        due = _parse_dt(row.get("event_time"))
        if not due:
            continue
        purpose = (row.get("event_purpose") or "follow_up").replace("_", " ").title()
        entries_by_op[op].append({
            "entity_id": row["entity_id"],
            "commitment_type": row.get("event_purpose") or "follow_up",
            "label": f"{purpose} scheduled", "due_at": due,
            "source_id": row["id"], "overdue": due < now_dt,
        })

    parked_rows = await db.fetch(
        f"""
        SELECT c.id AS entity_id, ws.parked_follow_up_at, c.{owner_col} AS responsible
        FROM contact_work_state ws
        JOIN {table} c ON c.id = ws.entity_id
                       AND c.organization_id = $1
                       AND c.deleted_at IS NULL
        WHERE ws.entity_type = $2
          AND ws.parked_at IS NOT NULL
          AND COALESCE(ws.parked_follow_up_at, '') <> ''
          AND c.{owner_col} = ANY($3::TEXT[])
        """,
        org, entity, ops,
    )
    for row in parked_rows:
        op = row["responsible"]
        if op not in entries_by_op:
            continue
        due = _parse_dt(row.get("parked_follow_up_at"))
        if not due:
            continue
        entries_by_op[op].append({
            "entity_id": row["entity_id"], "commitment_type": "parked_follow_up",
            "label": "Parked follow-up", "due_at": due,
            "source_id": f"parked:{row['entity_id']}:{row['parked_follow_up_at']}",
            "overdue": due < now_dt,
        })

    result: dict[str, dict[str, list[dict]]] = {}
    for op, entries in entries_by_op.items():
        due_map: dict[str, dict] = {}
        overdue_map: dict[str, dict] = {}
        for entry in entries:
            due = entry["due_at"]
            if entry["overdue"] and due < now_dt:
                current = overdue_map.get(entry["entity_id"])
                if current is None or due < current["due_at"]:
                    overdue_map[entry["entity_id"]] = entry
            elif now_dt <= due <= horizon_dt or entry["commitment_type"] == "callback_now":
                current = due_map.get(entry["entity_id"])
                if current is None or due < current["due_at"]:
                    due_map[entry["entity_id"]] = entry
        result[op] = {
            "due": sorted(due_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
            "overdue": sorted(overdue_map.values(), key=lambda x: (x["due_at"], x["entity_id"])),
        }
    return result
