"""
backend/sms/meaningful.py

Phase 2E episode-based meaningful SMS interactions.

One record per response cycle (obligation id + cycle_started_at), created when
a substantive human inbound receives a substantive human 1:1 reply, or when an
employee explicitly confirms the exchange. Repeated messages, automated/batch
sends, opt-in/out/help, trivial acknowledgments/reactions, spam, and delivery
notices never qualify. Legacy per-message `sms` records are detected so the new
episode record never double-counts an existing legacy reference.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from core.meaningful_interactions import (
    SOURCE_SMS,
    SOURCE_SMS_EPISODE,
    record_meaningful_interaction,
)
from sms.workflow import classify_inbound_message

NON_SUBSTANTIVE_INBOUND = frozenset({
    "automated", "acknowledgment", "opt_out", "opt_in", "help",
    "spam", "delivery_notification", "reaction",
})
ENTITY_TYPE_BY_KIND = {"prospect": "lead", "lead": "lead", "agent": "agent", "buyer": "buyer"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_substantive_body(body: Optional[str], num_media: int = 0) -> bool:
    text = (body or "").strip()
    if not text:
        return num_media > 0
    result = classify_inbound_message(text, num_media=num_media)
    # For outbound replies, only obvious acknowledgments/reactions are
    # non-substantive; "human"/"unknown" content qualifies.
    return result.get("classification") not in ("acknowledgment", "reaction")


async def record_sms_cycle_meaningful(
    db,
    *,
    conversation_id: str,
    obligation: Optional[dict[str, Any]],
    outbound_message_id: Optional[str] = None,
    actor_operator_id: Optional[str] = None,
    explicit: bool = False,
    notes: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    conv = await db.fetchrow(
        """
        SELECT id, organization_id, entity_kind, entity_id, contact_phone
        FROM sms_conversations
        WHERE id = $1 AND deleted_at IS NULL
        """,
        conversation_id,
    )
    if not conv:
        return None
    conv = dict(conv)
    entity_type = ENTITY_TYPE_BY_KIND.get(str(conv.get("entity_kind") or ""))
    if not entity_type or not conv.get("entity_id"):
        return None
    org = conv["organization_id"]

    cycle_start = None
    if obligation:
        cycle_start = obligation.get("cycle_started_at") or obligation.get("first_required_attention_at")
    cycle_key = (
        f"{obligation['id']}:{cycle_start}"
        if obligation and obligation.get("id")
        else f"conversation:{conversation_id}"
    )

    params: list[Any] = [conversation_id]
    since_clause = ""
    if cycle_start:
        params.append(cycle_start)
        since_clause = " AND created_at >= $2"
    msgs = await db.fetch(
        f"""
        SELECT id, direction, body, created_at, origin, is_batch, operator_id,
               classification, num_media, status
        FROM sms_messages
        WHERE conversation_id = $1{since_clause}
        ORDER BY created_at ASC
        """,
        *params,
    )
    msgs = [dict(m) for m in msgs or []]
    substantive_inbound = [
        m for m in msgs
        if m.get("direction") == "inbound"
        and (m.get("classification") or "human").lower() not in NON_SUBSTANTIVE_INBOUND
        and _is_substantive_body(m.get("body"), int(m.get("num_media") or 0))
    ]
    if not substantive_inbound:
        return None

    if not explicit:
        if not outbound_message_id:
            return None
        out = next((m for m in msgs if m["id"] == outbound_message_id), None)
        if not out or out.get("direction") != "outbound":
            return None
        origin = (out.get("origin") or "manual").lower()
        if origin != "manual" or int(out.get("is_batch") or 0) or not out.get("operator_id"):
            return None
        if not _is_substantive_body(out.get("body"), int(out.get("num_media") or 0)):
            return None

    # Dedupe against an already-recorded episode for this cycle.
    existing_episode = await db.fetchrow(
        """
        SELECT id FROM contact_meaningful_interactions
        WHERE organization_id = $1 AND entity_type = $2 AND entity_id = $3
          AND source_type = $4 AND source_id = $5
        LIMIT 1
        """,
        org, entity_type, conv["entity_id"], SOURCE_SMS_EPISODE, cycle_key,
    )
    if existing_episode:
        return {
            "inserted": False, "id": existing_episode["id"],
            "source_type": SOURCE_SMS_EPISODE, "cycle_key": cycle_key,
            "reason": "already_recorded_episode",
        }
    # Never double-count a legacy per-message SMS meaningful record that
    # belongs to this cycle's substantive inbound evidence.
    inbound_ids = [m["id"] for m in substantive_inbound]
    legacy = await db.fetchrow(
        """
        SELECT id, source_id FROM contact_meaningful_interactions
        WHERE organization_id = $1 AND entity_type = $2 AND entity_id = $3
          AND source_type = $4 AND source_id = ANY($5::text[])
        LIMIT 1
        """,
        org, entity_type, conv["entity_id"], SOURCE_SMS, inbound_ids,
    )
    if legacy:
        return {
            "inserted": False, "id": legacy["id"],
            "source_type": SOURCE_SMS, "cycle_key": cycle_key,
            "reason": "legacy_message_evidence_exists",
        }

    occurred_at = _now()
    if not explicit and outbound_message_id:
        out = next((m for m in msgs if m["id"] == outbound_message_id), None)
        if out and out.get("created_at"):
            occurred_at = out["created_at"]
    result = await record_meaningful_interaction(
        db,
        entity_type=entity_type,
        entity_id=conv["entity_id"],
        organization_id=org,
        source_type=SOURCE_SMS_EPISODE,
        source_id=cycle_key,
        notes=(notes or "").strip() or (
            "SMS conversation episode"
            + (" (employee confirmed)" if explicit else "")
        ),
        logged_by_operator_id=actor_operator_id,
        occurred_at=occurred_at,
    )
    return {**result, "cycle_key": cycle_key, "entity_type": entity_type, "entity_id": conv["entity_id"]}
