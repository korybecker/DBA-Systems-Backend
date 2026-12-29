"""
backend/sms/legacy_backfill.py

Conservative, idempotent Texted Back -> response-obligation migration.

Evidence rules:
- Only create needs_response work where SMS history shows genuine inbound
  message(s) after the last human 1:1 outbound reply.
- Skip already-addressed threads (later human reply or answered/meaningful call).
- Never fabricate responsibility or meaningful interactions.
- Ambiguous/unsupported items go to a read-only review classification.
- Dry-run performs no database writes; apply is idempotent.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from sms.workflow import VALID_CLASSIFICATIONS

LEGACY_LIST_ENTITIES = {
    "prospect-texted-back-list": ("prospect", "leads"),
    "agent-texted-back-list": ("agent", "agents"),
    "buyer-texted-back-list": ("buyer", "buyers"),
}
NON_ACTIONABLE_CLASSIFICATIONS = frozenset({
    "opt_out", "opt_in", "help", "automated", "acknowledgment",
    "reaction", "spam", "delivery_notification",
})
OUTBOUND_MANUAL_ORIGINS = ("manual",)
CALL_COL_BY_KIND = {"prospect": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_human_outbound(msg: dict) -> bool:
    if msg.get("direction") != "outbound" or int(msg.get("is_batch") or 0):
        return False
    origin = (msg.get("origin") or "manual").lower()
    return origin in OUTBOUND_MANUAL_ORIGINS and bool(msg.get("operator_id"))


def _is_actionable_inbound(msg: dict) -> bool:
    if msg.get("direction") != "inbound":
        return False
    classification = (msg.get("classification") or "").lower()
    if classification in NON_ACTIONABLE_CLASSIFICATIONS:
        return False
    if classification and classification not in VALID_CLASSIFICATIONS and classification != "unknown":
        return False
    # Empty body without media cannot establish a human response requirement.
    if not (msg.get("body") or "").strip() and int(msg.get("num_media") or 0) <= 0:
        return False
    return True


async def _entity_owner(conn, kind: str, entity_id: str, org: str) -> Optional[str]:
    if kind == "prospect":
        row = await conn.fetchrow(
            "SELECT l.assigned_representative_id AS owner, o.is_active, o.deleted_at "
            "FROM leads l LEFT JOIN operators o ON o.id=l.assigned_representative_id "
            "WHERE l.id=$1 AND l.organization_id=$2 AND l.deleted_at IS NULL",
            entity_id, org,
        )
    elif kind == "agent":
        row = await conn.fetchrow(
            "SELECT a.owner_operator_id AS owner, o.is_active, o.deleted_at "
            "FROM agents a LEFT JOIN operators o ON o.id=a.owner_operator_id "
            "WHERE a.id=$1 AND a.organization_id=$2 AND a.deleted_at IS NULL",
            entity_id, org,
        )
    else:
        row = await conn.fetchrow(
            "SELECT b.assigned_representative_id AS owner, o.is_active, o.deleted_at "
            "FROM buyers b LEFT JOIN operators o ON o.id=b.assigned_representative_id "
            "WHERE b.id=$1 AND b.organization_id=$2 AND b.deleted_at IS NULL",
            entity_id, org,
        )
    if not row or not row.get("owner"):
        return None
    if row.get("deleted_at") or not int(row.get("is_active") if row.get("is_active") is not None else 0):
        return None
    return str(row["owner"])


async def _record_item(
    db,
    *,
    apply: bool,
    org: Optional[str],
    legacy_list_id: str,
    entity_kind: str,
    entity_id: str,
    phone_key: Optional[str],
    category: str,
    reason: Optional[str] = None,
    conversation_id: Optional[str] = None,
    obligation_id: Optional[str] = None,
    details: Optional[dict] = None,
) -> None:
    if not apply:
        return
    now = _now()
    await db.execute(
        """
        INSERT INTO sms_texted_back_migration_items (
            id, organization_id, legacy_list_id, entity_kind, entity_id,
            phone_key, category, reason, conversation_id, obligation_id,
            details, applied, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13)
        ON CONFLICT (legacy_list_id, entity_kind, entity_id) DO UPDATE SET
            organization_id = EXCLUDED.organization_id,
            phone_key = EXCLUDED.phone_key,
            category = EXCLUDED.category,
            reason = EXCLUDED.reason,
            conversation_id = COALESCE(EXCLUDED.conversation_id, sms_texted_back_migration_items.conversation_id),
            obligation_id = COALESCE(EXCLUDED.obligation_id, sms_texted_back_migration_items.obligation_id),
            details = EXCLUDED.details,
            applied = EXCLUDED.applied,
            updated_at = EXCLUDED.updated_at
        """,
        str(uuid.uuid4()), org, legacy_list_id, entity_kind, entity_id,
        phone_key, category, reason, conversation_id, obligation_id,
        json.dumps(details or {}), 1 if category == "created" else 0, now,
    )


async def migrate_texted_back(
    db,
    *,
    apply: bool = False,
    organization_id: Optional[str] = None,
) -> dict[str, Any]:
    """Evaluate Texted Back list members and optionally create obligations."""
    from communications.obligations import (
        CommunicationObligationService,
        ObligationConflict,
    )

    counts: dict[str, int] = {
        "candidates": 0,
        "created": 0,
        "existing_obligation": 0,
        "already_addressed": 0,
        "review": 0,
        "skipped_applied": 0,
    }
    reasons: dict[str, int] = {}
    samples: list[dict[str, Any]] = []
    obligations = CommunicationObligationService(db)

    for legacy_list_id, (kind, table) in LEGACY_LIST_ENTITIES.items():
        params: list[Any] = [legacy_list_id]
        org_clause = ""
        if organization_id:
            params.append(organization_id)
            org_clause = " AND organization_id = $2"
        candidates = await db.fetch(
            f"SELECT id, organization_id FROM {table} "
            f"WHERE list_id = $1 AND deleted_at IS NULL{org_clause} ORDER BY created_at ASC",
            *params,
        )
        for raw in candidates or []:
            c = dict(raw)
            counts["candidates"] += 1
            entity_id = str(c["id"])
            org = c.get("organization_id")
            if not org:
                category, reason = "review", "missing_organization"
                counts["review"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=apply, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=None,
                    category=category, reason=reason,
                )
                continue

            async with db.acquire() as conn:
                conv = await conn.fetchrow(
                    """
                    SELECT id, contact_phone_key, contact_phone FROM sms_conversations
                    WHERE organization_id=$1 AND entity_kind=$2 AND entity_id=$3
                      AND deleted_at IS NULL
                    ORDER BY created_at ASC LIMIT 1
                    """,
                    org, kind, entity_id,
                )
            if not conv:
                category, reason = "review", "no_conversation"
                counts["review"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=apply, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=None,
                    category=category, reason=reason,
                )
                continue
            conv = dict(conv)
            conv_id = conv["id"]
            pk = conv.get("contact_phone_key")

            applied_row = None
            if apply:
                applied_row = await db.fetchrow(
                    """
                    SELECT obligation_id, applied FROM sms_texted_back_migration_items
                    WHERE legacy_list_id=$1 AND entity_kind=$2 AND entity_id=$3
                      AND applied = 1 AND obligation_id IS NOT NULL
                    """,
                    legacy_list_id, kind, entity_id,
                )
            if applied_row and applied_row.get("obligation_id"):
                exists = await db.fetchrow(
                    "SELECT id FROM communication_obligations WHERE id=$1 AND organization_id=$2",
                    applied_row["obligation_id"], org,
                )
                if exists:
                    counts["skipped_applied"] += 1
                    continue

            msgs = await db.fetch(
                """
                SELECT id, direction, body, created_at, is_batch, operator_id,
                       origin, classification, num_media
                FROM sms_messages
                WHERE conversation_id = $1
                ORDER BY created_at ASC
                """,
                conv_id,
            )
            msgs = [dict(m) for m in msgs or []]
            last_human_idx = -1
            for idx, m in enumerate(msgs):
                if _is_human_outbound(m):
                    last_human_idx = idx
            subsequent = msgs[last_human_idx + 1:] if last_human_idx >= 0 else msgs
            unanswered = [m for m in subsequent if _is_actionable_inbound(m)]
            had_any_inbound = any(m.get("direction") == "inbound" for m in msgs)

            if not unanswered:
                if had_any_inbound:
                    category, reason = "already_addressed", "human_reply_after_inbound"
                else:
                    category, reason = "review", "no_inbound_evidence"
                if category == "already_addressed":
                    counts["already_addressed"] += 1
                else:
                    counts["review"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=apply, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=pk,
                    category=category, reason=reason, conversation_id=conv_id,
                )
                continue

            first_unanswered = unanswered[0]
            first_ts = first_unanswered.get("created_at") or _now()
            call_col = CALL_COL_BY_KIND[kind]
            answered_call = await db.fetchrow(
                f"""
                SELECT id, created_at, answered_at, meaningful_interaction
                FROM call_logs
                WHERE organization_id=$1 AND {call_col}=$2
                  AND created_at > $3
                  AND (
                      answered_at IS NOT NULL
                      OR COALESCE(duration, 0) > 0
                      OR COALESCE(meaningful_interaction, 0) = 1
                  )
                ORDER BY created_at ASC LIMIT 1
                """,
                org, entity_id, first_ts,
            )
            if answered_call:
                category, reason = "already_addressed", "answered_call_after_inbound"
                counts["already_addressed"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=apply, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=pk,
                    category=category, reason=reason, conversation_id=conv_id,
                    details={"call_log_id": answered_call["id"]},
                )
                continue

            open_ob = await db.fetchrow(
                """
                SELECT id FROM communication_obligations
                WHERE organization_id=$1 AND conversation_id=$2
                  AND kind='message_response'
                  AND state IN ('needs_response', 'awaiting_reply')
                LIMIT 1
                """,
                org, conv_id,
            )
            if open_ob:
                category, reason = "existing_obligation", "already_has_open_obligation"
                counts["existing_obligation"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=apply, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=pk,
                    category=category, reason=reason, conversation_id=conv_id,
                    obligation_id=open_ob["id"],
                )
                continue

            if not apply:
                category, reason = "created", "clear_unanswered_inbound_history"
                counts["created"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                if len(samples) < 100:
                    samples.append({
                        "legacy_list_id": legacy_list_id, "entity_kind": kind,
                        "entity_id": entity_id, "conversation_id": conv_id,
                        "first_unanswered_at": first_ts,
                        "unanswered_count": len(unanswered),
                    })
                continue

            owner_id = await _entity_owner(db, kind, entity_id, org)
            obligation = None
            try:
                # Use the first unanswered message to establish the cycle;
                # subsequent messages are linked as supporting evidence.
                obligation = await obligations.record_inbound_message(
                    organization_id=org,
                    conversation_id=conv_id,
                    message_id=first_unanswered["id"],
                    occurred_at=first_ts,
                    relationship_owner_id=owner_id,
                )
                for m in unanswered[1:]:
                    await obligations.record_inbound_message(
                        organization_id=org,
                        conversation_id=conv_id,
                        message_id=m["id"],
                        occurred_at=m.get("created_at"),
                        relationship_owner_id=owner_id,
                    )
                async with db.acquire() as conn:
                    async with conn.transaction():
                        await obligations._add_sources(
                            conn,
                            obligation,
                            [{
                                "source_type": "legacy_list_entry",
                                "source_id": f"{legacy_list_id}:{entity_id}",
                                "source_role": "manual",
                                "occurred_at": first_ts,
                            }],
                            None,
                        )
            except ObligationConflict:
                category, reason = "existing_obligation", "concurrent_open_obligation"
                counts["existing_obligation"] += 1
                reasons[reason] = reasons.get(reason, 0) + 1
                await _record_item(
                    db, apply=True, org=org, legacy_list_id=legacy_list_id,
                    entity_kind=kind, entity_id=entity_id, phone_key=pk,
                    category=category, reason=reason, conversation_id=conv_id,
                )
                continue

            category, reason = "created", "clear_unanswered_inbound_history"
            counts["created"] += 1
            reasons[reason] = reasons.get(reason, 0) + 1
            if len(samples) < 100:
                samples.append({
                    "legacy_list_id": legacy_list_id, "entity_kind": kind,
                    "entity_id": entity_id, "conversation_id": conv_id,
                    "obligation_id": obligation["id"],
                    "first_unanswered_at": first_ts,
                    "unanswered_count": len(unanswered),
                })
            await _record_item(
                db, apply=True, org=org, legacy_list_id=legacy_list_id,
                entity_kind=kind, entity_id=entity_id, phone_key=pk,
                category=category, reason=reason, conversation_id=conv_id,
                obligation_id=obligation["id"],
                details={"unanswered_count": len(unanswered)},
            )

    return {
        "mode": "apply" if apply else "dry_run",
        "counts": counts,
        "reasons": reasons,
        "samples": samples,
    }
