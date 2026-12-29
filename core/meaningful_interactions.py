"""
backend/core/meaningful_interactions.py

Durable meaningful-interaction records shared by agents, buyers and leads.
Each record references its originating event when applicable:
- call: originating Twilio call (`source_id` = call_sid)
- sms: originating inbound SMS message id (legacy/per-message)
- sms_episode: one Phase 2E response-cycle exchange (`source_id` =
  obligation:<cycle_started_at> or a conversation fallback key)
- manual_conversation: an explicitly logged conversation

Records are append-only; duplicate records for the same underlying call or SMS
event are prevented by a partial unique index on (source_type, source_id).
Logging a record advances `last_meaningful_interaction_at` (agents/buyers) only
when the record is new and newer than the stored timestamp, so replays and old
call references never reset the maintenance clock.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

SOURCE_CALL = "call"
SOURCE_SMS = "sms"
SOURCE_SMS_EPISODE = "sms_episode"
SOURCE_MANUAL = "manual_conversation"
VALID_SOURCE_TYPES = frozenset({SOURCE_CALL, SOURCE_SMS, SOURCE_SMS_EPISODE, SOURCE_MANUAL})

ENTITY_TABLES = {"agent": "agents", "buyer": "buyers", "lead": "leads"}

SOURCE_LABELS = {
    SOURCE_CALL: "Call",
    SOURCE_SMS: "SMS",
    SOURCE_SMS_EPISODE: "SMS conversation",
    SOURCE_MANUAL: "Manual conversation",
}


class MeaningfulInteractionValidationError(ValueError):
    """Raised when a meaningful-interaction record violates source rules."""


async def _resolve_occurred_at(
    executor,
    source_type: str,
    source_id: Optional[str],
    occurred_at: Optional[str],
) -> str:
    if occurred_at:
        return occurred_at
    if source_type == SOURCE_CALL and source_id:
        try:
            value = await executor.fetchval(
                "SELECT created_at FROM call_logs WHERE call_sid = $1 LIMIT 1",
                source_id,
            )
            if value:
                return value
        except Exception:
            pass
    if source_type == SOURCE_SMS and source_id:
        try:
            value = await executor.fetchval(
                "SELECT created_at FROM sms_messages WHERE id = $1 LIMIT 1",
                source_id,
            )
            if value:
                return value
        except Exception:
            pass
    return datetime.now(timezone.utc).isoformat()


async def record_meaningful_interaction(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str] = None,
    source_type: str = SOURCE_MANUAL,
    source_id: Optional[str] = None,
    notes: Optional[str] = None,
    logged_by_operator_id: Optional[str] = None,
    occurred_at: Optional[str] = None,
) -> dict:
    """
    Persist one meaningful-interaction record idempotently.

    Returns {"inserted": bool, "id": str|None, "source_type": ..., "occurred_at": ...}.
    Duplicate call/SMS source references return inserted=False and do NOT
    modify the contact's maintenance timestamps.
    """
    if entity_type not in ENTITY_TABLES:
        raise MeaningfulInteractionValidationError(
            f"Unsupported entity type: {entity_type}"
        )
    canonical_source = (source_type or SOURCE_MANUAL).strip().lower()
    if canonical_source not in VALID_SOURCE_TYPES:
        raise MeaningfulInteractionValidationError(
            f"Unknown meaningful-interaction source type: {source_type}"
        )
    cleaned_source_id = (source_id or "").strip() or None
    if canonical_source in (SOURCE_CALL, SOURCE_SMS, SOURCE_SMS_EPISODE) and not cleaned_source_id:
        raise MeaningfulInteractionValidationError(
            f"A {canonical_source} meaningful interaction requires a source reference."
        )
    if canonical_source == SOURCE_MANUAL:
        # Manual conversations have no underlying event reference (dedupe key
        # stays NULL so repeated conversations can each be recorded).
        cleaned_source_id = None
    cleaned_notes = (notes or "").strip() or None

    timestamp = await _resolve_occurred_at(
        executor, canonical_source, cleaned_source_id, occurred_at
    )
    record_id = str(uuid.uuid4())
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        inserted_row = await executor.fetchrow(
            """
            INSERT INTO contact_meaningful_interactions (
                id, organization_id, entity_type, entity_id,
                source_type, source_id, notes, logged_by_operator_id,
                occurred_at, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT DO NOTHING
            RETURNING id
            """,
            record_id,
            organization_id,
            entity_type,
            entity_id,
            canonical_source,
            cleaned_source_id,
            cleaned_notes,
            logged_by_operator_id,
            timestamp,
            now_iso,
        )
    except (AssertionError, KeyError, AttributeError):
        # Test-double compatibility; real DB errors propagate.
        return {
            "inserted": False,
            "id": None,
            "source_type": canonical_source,
            "occurred_at": timestamp,
        }

    if inserted_row is None:
        return {
            "inserted": False,
            "id": None,
            "source_type": canonical_source,
            "occurred_at": timestamp,
        }

    if canonical_source == SOURCE_CALL and cleaned_source_id:
        try:
            await executor.execute(
                """
                UPDATE call_logs
                SET meaningful_interaction = 1
                WHERE call_sid = $1
                """,
                cleaned_source_id,
            )
        except Exception:
            pass

    if entity_type in ("agent", "buyer"):
        table = ENTITY_TABLES[entity_type]
        try:
            await executor.execute(
                f"""
                UPDATE {table}
                SET last_meaningful_interaction_at = CASE
                        WHEN last_meaningful_interaction_at IS NULL
                             OR last_meaningful_interaction_at < $1
                        THEN $1
                        ELSE last_meaningful_interaction_at
                    END,
                    last_contacted_at = COALESCE(last_contacted_at, $1),
                    updated_at = CASE
                        WHEN last_meaningful_interaction_at IS NULL
                             OR last_meaningful_interaction_at < $1
                        THEN $1
                        ELSE updated_at
                    END
                WHERE id = $2 AND deleted_at IS NULL
                """,
                timestamp,
                entity_id,
            )
        except Exception:
            pass

    return {
        "inserted": True,
        "id": record_id,
        "source_type": canonical_source,
        "occurred_at": timestamp,
    }


async def list_meaningful_interactions(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    limit: int = 20,
) -> list[dict]:
    """Return recent meaningful-interaction records newest first."""
    try:
        rows = await executor.fetch(
            """
            SELECT mi.id, mi.entity_type, mi.entity_id, mi.source_type,
                   mi.source_id, mi.notes, mi.logged_by_operator_id,
                   mi.occurred_at, mi.created_at,
                   TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, ''))
                       AS logged_by_name
            FROM contact_meaningful_interactions mi
            LEFT JOIN operators op
              ON op.id = mi.logged_by_operator_id AND op.deleted_at IS NULL
            WHERE mi.entity_type = $1 AND mi.entity_id = $2
            ORDER BY mi.occurred_at DESC, mi.created_at DESC, mi.id DESC
            LIMIT $3
            """,
            entity_type,
            entity_id,
            max(1, min(int(limit), 100)),
        )
    except Exception:
        return []
    result = []
    for row in rows:
        entry = dict(row)
        entry["source_label"] = SOURCE_LABELS.get(entry.get("source_type"), "Conversation")
        result.append(entry)
    return result
