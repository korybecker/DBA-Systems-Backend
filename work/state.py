"""
backend/work/state.py

Canonical contact work-state mutations for Phase 3C:
- completed outreach outcomes (No Answer/Voicemail/Busy/human outcomes) via a
  per-call ledger, idempotent across retries and post-call corrections;
- provider failures update last-attempt only (never consume initial outreach);
- substantive inbound engagement and confirmed individual outbound SMS count
  as work-state completion (bulk/automated/failed messages do not);
- manual Call Again / Parked flags.

The work_state row is derived for call outcomes from work_state_call_events so
correcting an outcome never double-counts attempts or undoes independent manual
actions (Call Again timestamp comparison).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from core.db import transaction

NO_CONTACT_OUTCOMES = ("no_answer", "voicemail", "busy")
COMPLETED_OUTCOMES = (
    "no_answer", "voicemail", "busy", "wrong_number", "brief_contact",
    "productive_conversation", "requested_callback", "not_interested",
    "do_not_contact", "inbound_engagement", "sms_outreach", "legacy_worked",
)
NO_CONTACT_ATTEMPT_CAP = 2


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_entity(value: str) -> str:
    cleaned = (value or "").strip().lower()
    if cleaned in ("prospect", "prospects"):
        return "lead"
    if cleaned not in ("agent", "buyer", "lead"):
        raise ValueError("entity_type must be agent, buyer, or lead")
    return cleaned


async def _ensure_state_row(conn, entity_type: str, entity_id: str, organization_id: Optional[str], now: str) -> None:
    await conn.execute(
        """
        INSERT INTO contact_work_state (
            entity_type, entity_id, organization_id, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $4)
        ON CONFLICT (entity_type, entity_id) DO NOTHING
        """,
        entity_type, entity_id, organization_id, now,
    )


async def _recompute_state_from_ledger(conn, entity_type: str, entity_id: str, now: str) -> dict:
    rows = await conn.fetch(
        """
        SELECT outcome, counted_no_contact, completed_at
        FROM work_state_call_events
        WHERE entity_type = $1 AND entity_id = $2
        ORDER BY completed_at DESC, updated_at DESC, id DESC
        """,
        entity_type, entity_id,
    )
    if not rows:
        return {}
    no_contact_count = sum(1 for r in rows if r["counted_no_contact"])
    first_at = min(r["completed_at"] for r in rows)
    last_row = rows[0]
    await conn.execute(
        """
        UPDATE contact_work_state
        SET first_outreach_completed_at = CASE
                WHEN first_outreach_completed_at IS NULL OR first_outreach_completed_at > $3
                THEN $3 ELSE first_outreach_completed_at END,
            last_completed_attempt_at = CASE
                WHEN last_completed_attempt_at IS NULL OR last_completed_attempt_at < $4
                THEN $4 ELSE last_completed_attempt_at END,
            last_completed_outcome = $5,
            no_contact_attempt_count = $6,
            last_attempt_at = CASE
                WHEN last_attempt_at IS NULL OR last_attempt_at < $4 THEN $4 ELSE last_attempt_at END,
            manual_call_again_at = CASE
                WHEN manual_call_again_at IS NOT NULL AND manual_call_again_at <= $4 THEN NULL
                ELSE manual_call_again_at END,
            updated_at = $2
        WHERE entity_type = $1 AND entity_id = $7
        """,
        entity_type, now, first_at, last_row["completed_at"], last_row["outcome"],
        no_contact_count, entity_id,
    )
    return {
        "first_outreach_completed_at": first_at,
        "last_completed_attempt_at": last_row["completed_at"],
        "last_completed_outcome": last_row["outcome"],
        "no_contact_attempt_count": no_contact_count,
        "capped": no_contact_count >= NO_CONTACT_ATTEMPT_CAP and last_row["outcome"] in NO_CONTACT_OUTCOMES,
    }


async def _record_completed_event(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    outcome: str,
    completed_at: str,
    source_key: str,
    source_call_log_id: Optional[str] = None,
) -> dict:
    now = _now()
    await _ensure_state_row(conn, entity_type, entity_id, organization_id, now)
    await conn.execute(
        """
        INSERT INTO work_state_call_events (
            id, source_key, source_call_log_id, organization_id, entity_type,
            entity_id, outcome, counted_no_contact, completed_at, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
        ON CONFLICT (source_key) DO UPDATE SET
            outcome = EXCLUDED.outcome,
            counted_no_contact = EXCLUDED.counted_no_contact,
            completed_at = EXCLUDED.completed_at,
            updated_at = EXCLUDED.updated_at
        """,
        str(uuid.uuid4()), source_key, source_call_log_id, organization_id,
        entity_type, entity_id, outcome,
        1 if outcome in NO_CONTACT_OUTCOMES else 0,
        completed_at, now,
    )
    return await _recompute_state_from_ledger(conn, entity_type, entity_id, now)


async def record_call_outcome(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    outcome: str,
    source_call_log_id: Optional[str] = None,
    source_key: Optional[str] = None,
    completed_at: Optional[str] = None,
) -> dict:
    """Record a call outcome contribution. `failed` is a provider failure."""
    etype = _normalize_entity(entity_type)
    now = _now()
    if outcome == "failed":
        return await record_provider_failure(
            conn, entity_type=etype, entity_id=entity_id,
            organization_id=organization_id, attempted_at=completed_at or now,
        )
    if outcome not in COMPLETED_OUTCOMES:
        raise ValueError(f"Unsupported work-state outcome: {outcome}")
    key = source_key or (f"call:{source_call_log_id}" if source_call_log_id else f"manual:{uuid.uuid4()}")
    return await _record_completed_event(
        conn,
        entity_type=etype,
        entity_id=str(entity_id),
        organization_id=organization_id,
        outcome=outcome,
        completed_at=completed_at or now,
        source_key=key,
        source_call_log_id=source_call_log_id,
    )


async def record_provider_failure(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    attempted_at: Optional[str] = None,
    source_key: Optional[str] = None,
) -> dict:
    """Technical failure/abandoned initiation: last_attempt_at only."""
    etype = _normalize_entity(entity_type)
    now = _now()
    at = attempted_at or now
    await _ensure_state_row(conn, etype, str(entity_id), organization_id, now)
    await conn.execute(
        """
        UPDATE contact_work_state
        SET last_attempt_at = CASE
                WHEN last_attempt_at IS NULL OR last_attempt_at < $3 THEN $3
                ELSE last_attempt_at END,
            updated_at = $4
        WHERE entity_type = $1 AND entity_id = $2
        """,
        etype, str(entity_id), at, now,
    )
    row = await conn.fetchrow(
        "SELECT * FROM contact_work_state WHERE entity_type = $1 AND entity_id = $2",
        etype, str(entity_id),
    )
    result = dict(row) if row else {}
    result["provider_failure"] = True
    return result


async def record_inbound_engagement(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    source_key: Optional[str] = None,
    occurred_at: Optional[str] = None,
) -> dict:
    """Substantive inbound SMS/missed-call engagement completes initial outreach."""
    etype = _normalize_entity(entity_type)
    if not source_key:
        source_key = f"inbound:{uuid.uuid4()}"
    return await _record_completed_event(
        conn,
        entity_type=etype,
        entity_id=str(entity_id),
        organization_id=organization_id,
        outcome="inbound_engagement",
        completed_at=occurred_at or _now(),
        source_key=source_key,
    )


async def record_individual_sms_outreach(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str],
    source_key: str,
    sent_at: Optional[str] = None,
) -> dict:
    """Confirmed 1:1 outbound SMS completes initial outreach (batch excluded)."""
    etype = _normalize_entity(entity_type)
    return await _record_completed_event(
        conn,
        entity_type=etype,
        entity_id=str(entity_id),
        organization_id=organization_id,
        outcome="sms_outreach",
        completed_at=sent_at or _now(),
        source_key=source_key,
    )


async def set_call_again(
    conn, *, entity_type: str, entity_id: str, organization_id: Optional[str],
    now: Optional[str] = None,
) -> dict:
    etype = _normalize_entity(entity_type)
    ts = now or _now()
    await _ensure_state_row(conn, etype, str(entity_id), organization_id, ts)
    await conn.execute(
        """
        UPDATE contact_work_state
        SET manual_call_again_at = $3, parked_at = NULL, parked_note = NULL,
            parked_follow_up_at = NULL, updated_at = $3
        WHERE entity_type = $1 AND entity_id = $2
        """,
        etype, str(entity_id), ts,
    )
    row = await conn.fetchrow(
        "SELECT * FROM contact_work_state WHERE entity_type = $1 AND entity_id = $2",
        etype, str(entity_id),
    )
    return dict(row) if row else {}


async def set_parked(
    conn, *, entity_type: str, entity_id: str, organization_id: Optional[str],
    note: Optional[str] = None, follow_up_at: Optional[str] = None,
    now: Optional[str] = None,
) -> dict:
    etype = _normalize_entity(entity_type)
    ts = now or _now()
    await _ensure_state_row(conn, etype, str(entity_id), organization_id, ts)
    await conn.execute(
        """
        UPDATE contact_work_state
        SET parked_at = $3, parked_note = $4, parked_follow_up_at = $5,
            manual_call_again_at = NULL, updated_at = $3
        WHERE entity_type = $1 AND entity_id = $2
        """,
        etype, str(entity_id), ts, note, follow_up_at,
    )
    row = await conn.fetchrow(
        "SELECT * FROM contact_work_state WHERE entity_type = $1 AND entity_id = $2",
        etype, str(entity_id),
    )
    return dict(row) if row else {}


async def get_work_state(conn, entity_type: str, entity_id: str) -> Optional[dict]:
    etype = _normalize_entity(entity_type)
    row = await conn.fetchrow(
        "SELECT * FROM contact_work_state WHERE entity_type = $1 AND entity_id = $2",
        etype, str(entity_id),
    )
    return dict(row) if row else None
