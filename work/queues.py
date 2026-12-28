"""
backend/work/queues.py

Dynamic personal work queue predicates (Phase 3C). Every count, list view,
Power Dialer acquisition and pre-dispatch work-queue validation uses these
builders; no campaign_lists row or scalar list_id is involved.

Primary queue model per domain:
- Work Queue / Blocked (assigned, initial outreach incomplete)
- No Answer (completed no-contact outcome, retry window/cap aware)
- Call Again (manual, retry-exempt)
- Follow-ups Due / Overdue (events + communication obligations)
- Relationships / check-in due / Parked / Needs Follow-up / Not Interested
"""

from __future__ import annotations

from typing import Any, Optional

from dialer.eligibility_policy import (
    RETRY_EXEMPT_DISPOSITIONS_SQL,
    RETRY_EXEMPT_OUTCOMES_SQL,
    get_retry_policy,
)
from inventory.eligibility import (
    ENTITY_CONFIG,
    active_hold_sql,
    available_sql,
    buyer_cold_eligible_sql,
    cold_condition,
    contact_row_sql,
    contactable_phone_sql,
    completed_outreach_sql,
    disqualified_condition,
    established_condition,
    evidence_sql,
    maintenance_ready_sql,
    normalize_domain,
    pending_event_sql,
    ready_core_sql,
    restricted_sql,
)

NO_CONTACT_OUTCOMES = ("no_answer", "voicemail", "busy")
NO_CONTACT_OUTCOMES_SQL = ", ".join(f"'{v}'" for v in NO_CONTACT_OUTCOMES)
NO_CONTACT_ATTEMPT_CAP = 2
FOLLOW_UP_HORIZON_DAYS = 7

WORK_QUEUE_PREFIX = "work:"

QUEUE_LABELS = {
    "work_queue": "My Work Queue",
    "blocked": "Blocked / Waiting",
    "no_answer": "No Answer",
    "call_again": "Call Again",
    "needs_followup": "Needs Follow-up / Decision",
    "parked": "Parked",
    "not_interested": "Not Interested",
    "followups_due": "Follow-ups Due",
    "overdue": "Overdue Work",
    "relationship_nurture": "Nurture",
    "relationship_active": "Active Relationships",
    "relationship_dormant": "Dormant",
    "check_in_due": "Check-in Due",
}

DIALER_QUEUES = frozenset({
    "work_queue", "no_answer", "call_again",
    "relationship_nurture", "relationship_active", "relationship_dormant",
    "check_in_due",
})

RELATIONSHIP_QUEUES = {
    "relationship_nurture": "Nurture",
    "relationship_active": "Active",
    "relationship_dormant": "Dormant",
}


def queue_key(queue: str) -> str:
    """Return synthetic list key used by dialer routes (work:<queue>)."""
    return f"{WORK_QUEUE_PREFIX}{normalize_queue_name(queue)}"


def normalize_queue_name(value: str) -> str:
    from urllib.parse import unquote

    raw = unquote(str(value or "")).strip()
    if raw.lower().startswith("work:"):
        raw = raw[5:]
    cleaned = raw.split(":", 1)[0].strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "my_work": "work_queue",
        "my_work_queue": "work_queue",
        "ready": "work_queue",
        "waiting": "blocked",
        "blocked_waiting": "blocked",
        "noanswer": "no_answer",
        "callagain": "call_again",
        "followups": "followups_due",
        "followups_due": "followups_due",
        "overdue": "overdue",
        "overdue_work": "overdue",
        "nurture": "relationship_nurture",
        "active": "relationship_active",
        "active_relationships": "relationship_active",
        "dormant": "relationship_dormant",
        "checkin_due": "check_in_due",
        "needs_follow_up": "needs_followup",
        "notinterested": "not_interested",
    }
    return aliases.get(cleaned, cleaned)


def encode_work_queue_key(queue: str, filters: Optional[dict] = None) -> str:
    """Encode an optional filter scope into the synthetic queue key so the
    same scope is enforced by selection, eligibility summary and pre-dispatch."""
    import base64
    import json

    q = normalize_queue_name(queue)
    base = f"{WORK_QUEUE_PREFIX}{q}"
    raw_filters = {}
    if isinstance(filters, dict):
        for key, value in filters.items():
            if value is None or value == "" or value == [] or value == {}:
                continue
            if isinstance(value, str):
                value = value.strip()
                if not value:
                    continue
            raw_filters[key] = value
    cleaned = _validate_scope_filters(raw_filters, allow_empty=True)
    if not cleaned:
        return base
    payload = base64.urlsafe_b64encode(
        json.dumps(cleaned, separators=(",", ":"), sort_keys=True).encode("utf-8")
    ).decode("ascii").rstrip("=")
    return f"{base}:{payload}"


class WorkQueueScopeError(ValueError):
    """Raised when an encoded work-queue scope is malformed or truncated."""


_ALLOWED_SCOPE_KEYS = frozenset({
    "search", "market", "campaign_id", "original_campaign_id",
    "source", "method", "status", "outcome", "readiness", "entity_ids",
})


def _validate_scope_filters(value, *, allow_empty: bool = True) -> dict:
    if not isinstance(value, dict):
        raise WorkQueueScopeError(
            "Invalid queue selection scope. Return to My Work and restart the selection."
        )
    if not value:
        if allow_empty:
            return {}
        raise WorkQueueScopeError(
            "Invalid queue selection scope. Return to My Work and restart the selection."
        )
    cleaned: dict = {}
    for key, raw in value.items():
        if key not in _ALLOWED_SCOPE_KEYS:
            raise WorkQueueScopeError(
                "Invalid queue selection scope. Return to My Work and restart the selection."
            )
        if key == "entity_ids":
            if not isinstance(raw, list) or not raw:
                raise WorkQueueScopeError(
                    "Invalid queue selection scope. Return to My Work and restart the selection."
                )
            ids = []
            for item in raw:
                if not isinstance(item, str) or not item.strip():
                    raise WorkQueueScopeError(
                        "Invalid queue selection scope. Return to My Work and restart the selection."
                    )
                ids.append(item.strip())
            cleaned[key] = list(dict.fromkeys(ids))
            continue
        if not isinstance(raw, str) or not raw.strip():
            raise WorkQueueScopeError(
                "Invalid queue selection scope. Return to My Work and restart the selection."
            )
        stripped = raw.strip()
        if key == "readiness" and stripped.lower() not in ("ready", "blocked"):
            raise WorkQueueScopeError(
                "Invalid queue selection scope. Return to My Work and restart the selection."
            )
        cleaned[key] = stripped
    return cleaned


def decode_work_queue_key(value: Optional[str]) -> tuple[str, dict]:
    """Decode `work:<queue>[:<base64url-json-scope>]`.

    An unfiltered key has no payload segment and is valid. Any payload segment
    must be complete, valid base64url JSON containing only supported filter
    keys; malformed or truncated scopes raise instead of silently widening the
    selected/filtered dialing session.
    """
    import base64
    import binascii
    import json
    import re
    from urllib.parse import unquote

    q = normalize_queue_name(value or "")
    if not value:
        return q, {}
    raw = unquote(str(value)).strip()
    if raw.lower().startswith("work:"):
        raw = raw[5:]
    if ":" not in raw:
        return q, {}
    parts = raw.split(":", 1)
    q = normalize_queue_name(parts[0])
    payload = parts[1].strip()
    if not payload or not re.fullmatch(r"[A-Za-z0-9_-]+", payload):
        raise WorkQueueScopeError(
            "Invalid queue selection scope. Return to My Work and restart the selection."
        )
    padded = payload + "=" * (-len(payload) % 4)
    try:
        decoded_bytes = base64.b64decode(
            padded.encode("ascii"), altchars=b"-_", validate=True
        )
        decoded = json.loads(decoded_bytes.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, ValueError, TypeError) as exc:
        raise WorkQueueScopeError(
            "Invalid queue selection scope. Return to My Work and restart the selection."
        ) from exc
    return q, _validate_scope_filters(decoded, allow_empty=False)


def is_work_queue_key(list_id: Optional[str]) -> bool:
    if not list_id:
        return False
    from urllib.parse import unquote

    return unquote(str(list_id)).startswith(WORK_QUEUE_PREFIX)


def _retry_sql(entity: str, cutoff_placeholder: str, alias: str = "c") -> str:
    call_col = ENTITY_CONFIG[entity]["call_col"]
    return f"""
        NOT EXISTS (
            SELECT 1 FROM call_logs cl_retry
            WHERE cl_retry.{call_col} = {alias}.id
              AND cl_retry.direction = 'outbound'
              AND cl_retry.created_at >= {cutoff_placeholder}
              AND COALESCE(cl_retry.disposition, '') NOT IN ({RETRY_EXEMPT_DISPOSITIONS_SQL})
              AND COALESCE(cl_retry.business_outcome, '') NOT IN ({RETRY_EXEMPT_OUTCOMES_SQL})
        )
    """


def _event_col(entity: str) -> str:
    return ENTITY_CONFIG[entity]["event_col"]


def queue_condition_sql(
    entity: str,
    queue: str,
    *,
    ph,
    operator_id: str,
    now_iso: str,
    cutoff_iso: Optional[str] = None,
    horizon_iso: Optional[str] = None,
    ready_only: bool = False,
) -> str:
    """Build boolean SQL for one queue. `ph(value)` appends a parameter.

    Table aliases expected: `c` (contact) and `ws` (LEFT JOIN contact_work_state,
    except global-inventory counts where ws is joined by contact_row_sql only).
    """
    q = normalize_queue_name(queue)
    owner_col = ENTITY_CONFIG[entity]["owner_col"]
    owner = f"c.{owner_col} = {ph(operator_id)}"
    deleted = "c.deleted_at IS NULL"
    cold = cold_condition(entity, "c")
    evidence = evidence_sql(entity, "c")
    ready_cold = ready_core_sql(entity, "c")
    ready_maint = maintenance_ready_sql(entity, "c")

    if q == "work_queue":
        # Parked and manual Call Again contacts leave initial outreach queues.
        core = f"""(
            {deleted} AND {owner} AND {cold} AND NOT {evidence}
            AND ws.parked_at IS NULL AND ws.manual_call_again_at IS NULL
        )"""
        return f"{core} AND {ready_cold}" if ready_only else core

    if q == "blocked":
        # Parked/Call Again are deliberate deferrals, not blocked initial work.
        return f"""(
            {deleted} AND {owner} AND {cold} AND NOT {evidence}
            AND ws.parked_at IS NULL AND ws.manual_call_again_at IS NULL
            AND NOT {ready_cold}
        )"""

    if q == "no_answer":
        core = f"""(
            {deleted} AND {owner} AND {cold}
            AND ws.last_completed_outcome IN ({NO_CONTACT_OUTCOMES_SQL})
            AND COALESCE(ws.no_contact_attempt_count, 0) < {NO_CONTACT_ATTEMPT_CAP}
            AND ws.manual_call_again_at IS NULL
            AND ws.parked_at IS NULL
        )"""
        if ready_only:
            cutoff_ph = ph(cutoff_iso or get_retry_policy().cutoff_iso())
            core += f" AND {ready_cold} AND {_retry_sql(entity, cutoff_ph)}"
        return core

    if q == "call_again":
        core = f"""(
            {deleted} AND {owner} AND {cold}
            AND ws.manual_call_again_at IS NOT NULL
            AND ws.parked_at IS NULL
        )"""
        return f"{core} AND {ready_cold}" if ready_only else core

    if q == "needs_followup":
        return f"""(
            {deleted} AND {owner} AND {cold}
            AND ws.manual_call_again_at IS NULL
            AND ws.parked_at IS NULL
            AND NOT {restricted_sql(entity, 'c')}
            AND NOT {pending_event_sql(entity, 'c')}
            AND {active_hold_sql(entity, 'c')}
            AND NOT EXISTS (
                SELECT 1 FROM communication_obligations co_decision
                WHERE co_decision.contact_type = '{entity}' AND co_decision.contact_id = c.id
                  AND (
                    (co_decision.kind = 'callback' AND co_decision.state IN ('needs_callback','scheduled'))
                    OR (co_decision.kind = 'message_response' AND co_decision.state = 'needs_response')
                  )
            )
            AND (
                (COALESCE(ws.no_contact_attempt_count, 0) >= {NO_CONTACT_ATTEMPT_CAP}
                 AND ws.last_completed_outcome IN ({NO_CONTACT_OUTCOMES_SQL}))
                OR ws.last_completed_outcome IN
                   ('legacy_worked','wrong_number','brief_contact','productive_conversation')
            )
        )"""

    if q == "parked":
        return f"({deleted} AND {owner} AND ws.parked_at IS NOT NULL)"

    if q == "not_interested":
        return f"""(
            {deleted} AND {owner} AND {cold}
            AND ws.last_completed_outcome = 'not_interested'
            AND ws.parked_at IS NULL
            AND ws.manual_call_again_at IS NULL
        )"""

    if q in RELATIONSHIP_QUEUES:
        if entity == "lead":
            return "FALSE"
        status = RELATIONSHIP_QUEUES[q]
        status_col = "relationship_status" if entity == "buyer" else "connection_status"
        core = f"""(
            {deleted} AND {owner}
            AND COALESCE(c.{status_col}, 'Cold') = '{status}'
            AND ws.parked_at IS NULL
        )"""
        if ready_only:
            cutoff_ph = ph(cutoff_iso or get_retry_policy().cutoff_iso())
            core += f" AND {ready_maint} AND {_retry_sql(entity, cutoff_ph)}"
        return core

    if q == "check_in_due":
        if entity == "lead":
            return "FALSE"
        core = f"""(
            {deleted} AND {owner}
            AND {established_condition(entity, 'c')}
            AND ws.parked_at IS NULL
            AND COALESCE(c.next_check_in_at, '') <> ''
            AND c.next_check_in_at <= {ph(now_iso)}
        )"""
        if ready_only:
            cutoff_ph = ph(cutoff_iso or get_retry_policy().cutoff_iso())
            core += f" AND {ready_maint} AND {_retry_sql(entity, cutoff_ph)}"
        return core

    if q == "followups_due":
        now_ph = ph(now_iso)
        horizon_ph = ph(horizon_iso or now_iso)
        event_col = _event_col(entity)
        lead_extra = ""
        if entity == "lead":
            lead_extra = f"""
                OR (COALESCE(c.next_follow_up_at, '') <> ''
                    AND c.next_follow_up_at >= {now_ph} AND c.next_follow_up_at <= {horizon_ph})
            """
        return f"""(
            {deleted} AND {owner}
            AND (
                EXISTS (
                    SELECT 1 FROM events e_due
                    WHERE e_due.{event_col} = c.id AND e_due.deleted_at IS NULL
                      AND e_due.status = 'Pending'
                      AND e_due.event_time >= {now_ph} AND e_due.event_time <= {horizon_ph}
                )
                OR EXISTS (
                    SELECT 1 FROM communication_obligations co_due
                    WHERE co_due.organization_id = c.organization_id
                      AND co_due.kind = 'callback' AND co_due.state = 'scheduled'
                      AND co_due.contact_type = '{entity}' AND co_due.contact_id = c.id
                      AND COALESCE(co_due.scheduled_for, '') >= {now_ph}
                      AND COALESCE(co_due.scheduled_for, '') <= {horizon_ph}
                )
                {lead_extra}
            )
        )"""

    if q == "overdue":
        now_ph = ph(now_iso)
        event_col = _event_col(entity)
        lead_extra = ""
        if entity == "lead":
            lead_extra = f"""
                OR (COALESCE(c.next_follow_up_at, '') <> ''
                    AND c.next_follow_up_at < {now_ph})
            """
        return f"""(
            {deleted} AND {owner}
            AND (
                EXISTS (
                    SELECT 1 FROM events e_over
                    WHERE e_over.{event_col} = c.id AND e_over.deleted_at IS NULL
                      AND e_over.status = 'Pending' AND e_over.event_time < {now_ph}
                )
                OR EXISTS (
                    SELECT 1 FROM communication_obligations co_over
                    WHERE co_over.organization_id = c.organization_id
                      AND co_over.contact_type = '{entity}' AND co_over.contact_id = c.id
                      AND (
                        (co_over.kind = 'callback'
                         AND (co_over.state = 'needs_callback'
                              OR (co_over.state = 'scheduled' AND COALESCE(co_over.scheduled_for, '') < {now_ph})))
                        OR (co_over.kind = 'message_response' AND co_over.state = 'needs_response'
                            AND COALESCE(co_over.first_required_attention_at, '') < {now_ph})
                      )
                )
                {lead_extra}
            )
        )"""

    raise ValueError(f"Unsupported work queue: {queue}")


def queue_from_clause(entity: str) -> str:
    cfg = ENTITY_CONFIG[entity]
    return f"""
        FROM {cfg['table']} c
        LEFT JOIN contact_work_state ws
          ON ws.entity_type = '{entity}' AND ws.entity_id = c.id
        LEFT JOIN work_allocations wa_active
          ON wa_active.entity_type = '{entity}' AND wa_active.entity_id = c.id
         AND wa_active.state = 'active'
    """


async def _filter_ids_with_sql(conn, *, entity: str, ids: list[str], filters: Optional[dict], organization_id: Optional[str]) -> list[str]:
    if not ids:
        return []
    from work.filters import work_filter_sql

    if not filters:
        return ids
    params: list[Any] = [ids]

    def ph(value):
        params.append(value)
        return f"${len(params)}"

    clauses = work_filter_sql(entity, "c", filters, ph)
    if organization_id:
        clauses.append(f"c.organization_id = {ph(organization_id)}")
    if not clauses:
        return ids
    rows = await conn.fetch(
        f"""
        SELECT c.id FROM {ENTITY_CONFIG[entity]['table']} c
        LEFT JOIN contact_work_state ws
          ON ws.entity_type = '{entity}' AND ws.entity_id = c.id
        WHERE c.id = ANY($1::TEXT[]) AND {' AND '.join(clauses)}
        """,
        *params,
    )
    allowed = {r["id"] for r in rows}
    return [cid for cid in ids if cid in allowed]


async def count_queue(
    conn,
    *,
    entity: str,
    queue: str,
    organization_id: Optional[str],
    operator_id: str,
    now_iso: str,
    horizon_iso: str,
    ready_only: bool = False,
    filters: Optional[dict] = None,
) -> int:
    q = normalize_queue_name(queue)
    if q in ("followups_due", "overdue"):
        from work.commitments import collect_commitments
        from datetime import datetime

        result = await collect_commitments(
            conn, entity=entity, organization_id=organization_id,
            operator_id=operator_id, now=datetime.fromisoformat(now_iso),
        )
        rows = result["overdue" if q == "overdue" else "due"]
        ids = [r["entity_id"] for r in rows]
        if filters:
            ids = await _filter_ids_with_sql(conn, entity=entity, ids=ids, filters=filters, organization_id=organization_id)
        return len(ids)
    params: list[Any] = []

    def ph(value):
        params.append(value)
        return f"${len(params)}"

    cond = queue_condition_sql(
        entity, q, ph=ph, operator_id=operator_id,
        now_iso=now_iso, horizon_iso=horizon_iso, ready_only=ready_only,
    )
    if organization_id:
        cond += f" AND c.organization_id = {ph(organization_id)}"
    if filters:
        from work.filters import work_filter_sql

        extra = work_filter_sql(entity, "c", filters, ph)
        if extra:
            cond += " AND " + " AND ".join(extra)
    value = await conn.fetchval(
        f"SELECT COUNT(*) {queue_from_clause(entity)} WHERE {cond}",
        *params,
    )
    return int(value or 0)


async def summary_counts(
    conn,
    *,
    entity: str,
    organization_id: Optional[str],
    operator_id: str,
    now_iso: str,
    horizon_iso: str,
) -> dict:
    queues: dict[str, Any] = {}
    all_queues = [
        "work_queue", "blocked", "no_answer", "call_again", "needs_followup",
        "parked", "not_interested", "followups_due", "overdue", "check_in_due",
    ]
    for q in all_queues:
        if q in ("check_in_due",) and entity == "lead":
            queues[q] = 0
            continue
        queues[q] = await count_queue(
            conn, entity=entity, queue=q, organization_id=organization_id,
            operator_id=operator_id, now_iso=now_iso, horizon_iso=horizon_iso,
            ready_only=(q == "work_queue"),
        )
    relationships = {"nurture": 0, "active": 0, "dormant": 0}
    if entity != "lead":
        for q, name in RELATIONSHIP_QUEUES.items():
            relationships[name.lower()] = await count_queue(
                conn, entity=entity, queue=q, organization_id=organization_id,
                operator_id=operator_id, now_iso=now_iso, horizon_iso=horizon_iso,
            )
    queues["relationships"] = relationships
    queues["unworked_assigned"] = queues["work_queue"] + queues["blocked"]
    queues["work_queue_ready"] = queues["work_queue"]
    queues["no_answer_ready"] = await count_queue(
        conn, entity=entity, queue="no_answer", organization_id=organization_id,
        operator_id=operator_id, now_iso=now_iso, horizon_iso=horizon_iso,
        ready_only=True,
    )
    queues["call_again_ready"] = await count_queue(
        conn, entity=entity, queue="call_again", organization_id=organization_id,
        operator_id=operator_id, now_iso=now_iso, horizon_iso=horizon_iso,
        ready_only=True,
    )
    return queues


async def list_queue_contact_ids(
    conn,
    *,
    entity: str,
    queue: str,
    organization_id: Optional[str],
    operator_id: str,
    now_iso: str,
    horizon_iso: str,
    page: int,
    per_page: int,
    ready_only: bool = False,
    filters: Optional[dict] = None,
) -> tuple[list[str], int]:
    q = normalize_queue_name(queue)
    if q in ("followups_due", "overdue"):
        from work.commitments import collect_commitments
        from datetime import datetime

        result = await collect_commitments(
            conn, entity=entity, organization_id=organization_id,
            operator_id=operator_id, now=datetime.fromisoformat(now_iso),
        )
        rows = result["overdue" if q == "overdue" else "due"]
        ids = [r["entity_id"] for r in rows]
        if filters:
            ids = await _filter_ids_with_sql(conn, entity=entity, ids=ids, filters=filters, organization_id=organization_id)
        start = (page - 1) * per_page
        return ids[start:start + per_page], len(ids)
    params: list[Any] = []

    def ph(value):
        params.append(value)
        return f"${len(params)}"

    cond = queue_condition_sql(
        entity, q, ph=ph, operator_id=operator_id,
        now_iso=now_iso, horizon_iso=horizon_iso, ready_only=ready_only,
    )
    if organization_id:
        cond += f" AND c.organization_id = {ph(organization_id)}"
    if filters:
        from work.filters import work_filter_sql

        extra = work_filter_sql(entity, "c", filters, ph)
        if extra:
            cond += " AND " + " AND ".join(extra)
    total = await conn.fetchval(
        f"SELECT COUNT(*) {queue_from_clause(entity)} WHERE {cond}", *params
    ) or 0
    limit_ph = f"${len(params) + 1}"
    offset_ph = f"${len(params) + 2}"
    rows = await conn.fetch(
        f"""
        SELECT c.id
        {queue_from_clause(entity)}
        WHERE {cond}
        ORDER BY
            CASE WHEN wa_active.allocated_at IS NULL THEN 1 ELSE 0 END,
            wa_active.allocated_at ASC NULLS LAST,
            COALESCE(ws.last_completed_attempt_at, c.created_at) ASC,
            c.id ASC
        LIMIT {limit_ph} OFFSET {offset_ph}
        """,
        *params, per_page, (page - 1) * per_page,
    )
    return [r["id"] for r in rows], int(total)


async def select_next_work_queue_contact(
    conn,
    *,
    queue: str,
    entity: str,
    organization_id: Optional[str],
    operator_id: str,
    exclude_ids: list[str],
    now_iso: str,
    horizon_iso: str,
    filters: Optional[dict] = None,
) -> Optional[dict]:
    q = normalize_queue_name(queue)
    if q not in DIALER_QUEUES:
        raise ValueError("This work queue is not a Power Dialer queue.")
    params: list[Any] = []

    def ph(value):
        params.append(value)
        return f"${len(params)}"

    cond = queue_condition_sql(
        entity, q, ph=ph, operator_id=operator_id,
        now_iso=now_iso, horizon_iso=horizon_iso, ready_only=True,
    )
    if organization_id:
        cond += f" AND c.organization_id = {ph(organization_id)}"
    if exclude_ids:
        cond += f" AND NOT (c.id = ANY({ph([str(x) for x in exclude_ids])}::TEXT[]))"
    if filters:
        from work.filters import work_filter_sql

        extra = work_filter_sql(entity, "c", filters, ph)
        if extra:
            cond += " AND " + " AND ".join(extra)
    row = await conn.fetchrow(
        f"""
        SELECT c.*
        {queue_from_clause(entity)}
        WHERE {cond}
        ORDER BY
            CASE WHEN wa_active.allocated_at IS NULL THEN 1 ELSE 0 END,
            wa_active.allocated_at ASC NULLS LAST,
            COALESCE(ws.last_completed_attempt_at, c.created_at) ASC,
            c.id ASC
        LIMIT 1
        """,
        *params,
    )
    return dict(row) if row else None


async def contact_matches_work_queue(
    conn,
    *,
    queue: str,
    entity: str,
    entity_id: str,
    organization_id: Optional[str],
    operator_id: str,
    now_iso: str,
    horizon_iso: str,
    filters: Optional[dict] = None,
) -> bool:
    q = normalize_queue_name(queue)
    if q not in DIALER_QUEUES:
        return False
    params: list[Any] = []

    def ph(value):
        params.append(value)
        return f"${len(params)}"

    cond = queue_condition_sql(
        entity, q, ph=ph, operator_id=operator_id,
        now_iso=now_iso, horizon_iso=horizon_iso, ready_only=False,
    )
    cond += f" AND c.id = {ph(entity_id)}"
    if organization_id:
        cond += f" AND c.organization_id = {ph(organization_id)}"
    if filters:
        from work.filters import work_filter_sql

        extra = work_filter_sql(entity, "c", filters, ph)
        if extra:
            cond += " AND " + " AND ".join(extra)
    found = await conn.fetchval(
        f"SELECT 1 {queue_from_clause(entity)} WHERE {cond} LIMIT 1",
        *params,
    )
    return bool(found)
