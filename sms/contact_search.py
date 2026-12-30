"""
backend/sms/contact_search.py

Authorized, organization-scoped contact search for the Messages association
workflow. Supports names, brokerage/company, property address, and phone
numbers, and returns phone-matched suggestions for an unknown conversation
without silently associating or merging anything.
"""

from __future__ import annotations

import re
from typing import Any, Optional

from core.deps import ROLE_ADMIN
from core.phone import phone_key
from sms.access import allowed_kinds_for_user
from sms.provenance import (
    add_interval_sql_clause,
    authorized_contact_intervals,
    authorized_intervals_for_conversations,
)


def _digits(value: str) -> str:
    return re.sub(r"\D", "", value or "")


async def search_contacts(
    db,
    actor: dict,
    *,
    q: str = "",
    kind: Optional[str] = None,
    conversation_id: Optional[str] = None,
    limit: int = 20,
) -> dict[str, Any]:
    org = actor.get("organization_id")
    if not org:
        return {"items": [], "total": 0}
    allowed = allowed_kinds_for_user(actor)
    allowed_set = set(allowed) if allowed is not None else {"prospect", "agent", "buyer"}
    allowed_set.discard("unknown")
    kinds = ["prospect", "agent", "buyer"]
    if kind:
        mapped = "prospect" if kind == "lead" else kind
        kinds = [mapped] if mapped in allowed_set else []
    else:
        kinds = [k for k in kinds if k in allowed_set]
    limit = min(max(1, int(limit or 20)), 50)
    text = (q or "").strip()
    digits = _digits(text)
    key = phone_key(text) if len(digits) >= 7 else None

    # Unknown-conversation phone suggestion + existing-identity exclusion.
    suggest_key = None
    exclude_entity: Optional[tuple[str, str]] = None
    if conversation_id:
        conv = await db.fetchrow(
            """
            SELECT entity_kind, entity_id, contact_phone_key, contact_phone
            FROM sms_conversations
            WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
            """,
            conversation_id, org,
        )
        if conv:
            suggest_key = conv.get("contact_phone_key") or phone_key(conv.get("contact_phone"))
            if conv.get("entity_kind") in ("prospect", "agent", "buyer") and conv.get("entity_id"):
                exclude_entity = (conv["entity_kind"], str(conv["entity_id"]))

    # Existing conversations for merge-warning labels.
    conv_rows = await db.fetch(
        """
        SELECT id, entity_kind, entity_id
        FROM sms_conversations
        WHERE organization_id = $1 AND deleted_at IS NULL AND entity_id IS NOT NULL
        """,
        org,
    )
    conv_map: dict[tuple[str, str], str] = {}
    for cr in conv_rows or []:
        conv_map.setdefault((cr["entity_kind"], str(cr["entity_id"])), cr["id"])

    async def fetch_kind(entity_kind: str) -> list[dict]:
        base_limit = limit * 2
        if entity_kind == "prospect":
            params: list[Any] = [org]
            where = ["organization_id = $1", "deleted_at IS NULL"]
            if exclude_entity and exclude_entity[0] == "prospect":
                params.append(exclude_entity[1])
                where.append(f"id <> ${len(params)}")
            match = "TRUE"
            if text:
                params.append(f"%{text}%")
                like_idx = len(params)
                clauses = [f"owner_name ILIKE ${like_idx}", f"address ILIKE ${like_idx}", f"owner_phone ILIKE ${like_idx}"]
                if key:
                    params.append(key)
                    clauses.append(f"owner_phone_key = ${len(params)}")
                clauses.append(f"COALESCE(potential_contacts::text, '') ILIKE ${like_idx}")
                match = "(" + " OR ".join(clauses) + ")"
            elif suggest_key:
                params.append(suggest_key)
                match = f"(owner_phone_key = ${len(params)} OR COALESCE(potential_contacts::text, '') ILIKE '%' || ${len(params)} || '%')"
            suggested_sql = "FALSE"
            if suggest_key:
                params.append(suggest_key)
                suggested_sql = (
                    f"(owner_phone_key = ${len(params)} OR COALESCE(potential_contacts::text, '') "
                    f"ILIKE '%' || ${len(params)} || '%')"
                )
            params.append(base_limit)
            rows = await db.fetch(
                f"""
                SELECT id, owner_name AS name, address, owner_phone AS phone,
                       owner_phone_key AS key, {suggested_sql} AS suggested
                FROM leads
                WHERE {' AND '.join(where)} AND {match}
                ORDER BY suggested DESC, owner_name ASC
                LIMIT ${len(params)}
                """,
                *params,
            )
            return [
                {
                    "entity_kind": "prospect",
                    "entity_id": r["id"],
                    "name": r.get("name") or "Unnamed prospect",
                    "subtitle": r.get("address") or "Seller prospect",
                    "phone": r.get("phone"),
                    "phones": [{"label": "Primary", "phone": r.get("phone")}] if r.get("phone") else [],
                    "suggested": bool(r.get("suggested")),
                }
                for r in rows or []
            ]
        if entity_kind == "agent":
            params = [org]
            where = ["organization_id = $1", "deleted_at IS NULL"]
            if exclude_entity and exclude_entity[0] == "agent":
                params.append(exclude_entity[1])
                where.append(f"id <> ${len(params)}")
            match = "TRUE"
            if text:
                params.append(f"%{text}%")
                like_idx = len(params)
                clauses = [
                    f"full_name ILIKE ${like_idx}", f"brokerage ILIKE ${like_idx}",
                    f"phone ILIKE ${like_idx}", f"email ILIKE ${like_idx}",
                ]
                if key:
                    params.append(key)
                    clauses.append(
                        f"(phone_key = ${len(params)} OR (phone_secondary IS NOT NULL AND "
                        f"RIGHT(REGEXP_REPLACE(phone_secondary, '[^0-9]', '', 'g'), 10) = ${len(params)}))"
                    )
                match = "(" + " OR ".join(clauses) + ")"
            elif suggest_key:
                params.append(suggest_key)
                match = (
                    f"(phone_key = ${len(params)} OR (phone_secondary IS NOT NULL AND "
                    f"RIGHT(REGEXP_REPLACE(phone_secondary, '[^0-9]', '', 'g'), 10) = ${len(params)}))"
                )
            suggested_sql = "FALSE"
            if suggest_key:
                params.append(suggest_key)
                suggested_sql = (
                    f"(phone_key = ${len(params)} OR (phone_secondary IS NOT NULL AND "
                    f"RIGHT(REGEXP_REPLACE(phone_secondary, '[^0-9]', '', 'g'), 10) = ${len(params)}))"
                )
            params.append(base_limit)
            rows = await db.fetch(
                f"""
                SELECT id, full_name AS name, brokerage, phone, phone_secondary,
                       {suggested_sql} AS suggested
                FROM agents
                WHERE {' AND '.join(where)} AND {match}
                ORDER BY suggested DESC, full_name ASC
                LIMIT ${len(params)}
                """,
                *params,
            )
            out = []
            for r in rows or []:
                phones = [{"label": "Primary", "phone": r.get("phone")}] if r.get("phone") else []
                if r.get("phone_secondary"):
                    phones.append({"label": "Alternate", "phone": r.get("phone_secondary")})
                out.append({
                    "entity_kind": "agent",
                    "entity_id": r["id"],
                    "name": r.get("name") or "Unnamed agent",
                    "subtitle": r.get("brokerage") or "Listing agent",
                    "phone": r.get("phone") or r.get("phone_secondary"),
                    "phones": phones,
                    "suggested": bool(r.get("suggested")),
                })
            return out
        if entity_kind == "buyer":
            params = [org]
            where = ["organization_id = $1", "deleted_at IS NULL"]
            if exclude_entity and exclude_entity[0] == "buyer":
                params.append(exclude_entity[1])
                where.append(f"id <> ${len(params)}")
            match = "TRUE"
            if text:
                params.append(f"%{text}%")
                like_idx = len(params)
                clauses = [
                    f"full_name ILIKE ${like_idx}", f"COALESCE(company_name, '') ILIKE ${like_idx}",
                    f"phone ILIKE ${like_idx}", f"COALESCE(email, '') ILIKE ${like_idx}",
                ]
                if key:
                    params.append(key)
                    clauses.append(f"phone_key = ${len(params)}")
                match = "(" + " OR ".join(clauses) + ")"
            elif suggest_key:
                params.append(suggest_key)
                match = f"phone_key = ${len(params)}"
            suggested_sql = "FALSE"
            if suggest_key:
                params.append(suggest_key)
                suggested_sql = f"phone_key = ${len(params)}"
            params.append(base_limit)
            rows = await db.fetch(
                f"""
                SELECT id, full_name AS name, company_name, phone,
                       {suggested_sql} AS suggested
                FROM buyers
                WHERE {' AND '.join(where)} AND {match}
                ORDER BY suggested DESC, full_name ASC
                LIMIT ${len(params)}
                """,
                *params,
            )
            return [
                {
                    "entity_kind": "buyer",
                    "entity_id": r["id"],
                    "name": r.get("name") or "Unnamed buyer",
                    "subtitle": r.get("company_name") or "Cash buyer",
                    "phone": r.get("phone"),
                    "phones": [{"label": "Primary", "phone": r.get("phone")}] if r.get("phone") else [],
                    "suggested": bool(r.get("suggested")),
                }
                for r in rows or []
            ]
        return []

    items: list[dict] = []
    for k in kinds:
        items.extend(await fetch_kind(k))
    for item in items:
        item["existing_conversation_id"] = conv_map.get((item["entity_kind"], str(item["entity_id"])))
    items.sort(key=lambda i: (
        0 if i.get("suggested") else 1,
        0 if not i.get("existing_conversation_id") else 1,
        str(i.get("name") or "").lower(),
    ))
    items = items[:limit]
    return {"items": items, "total": len(items)}


async def list_contact_messages(
    db,
    actor: dict,
    *,
    contact_type: Optional[str] = None,
    contact_id: Optional[str] = None,
    phone_key_value: Optional[str] = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Contact/phone-scoped SMS message evidence for callback resolution.

    Authorization is resolved before ORDER BY/LIMIT so hidden merged history
    never consumes the result window: organization scope is enforced in SQL,
    domain and exact-contact provenance come from sms.provenance (matching the
    Messages workspace and Contact Timeline), and phone-only requests filter
    by the caller's authorized conversation domains.
    """
    org = actor.get("organization_id")
    if not org:
        return []
    norm_kind = "prospect" if contact_type == "lead" else contact_type
    if norm_kind not in ("prospect", "agent", "buyer"):
        norm_kind = None
    has_contact = bool(norm_kind and contact_id)
    pk = phone_key(phone_key_value) if phone_key_value else None
    if not pk and not has_contact:
        return []
    allowed_kinds = allowed_kinds_for_user(actor)
    if has_contact and allowed_kinds is not None and norm_kind not in allowed_kinds:
        return []
    limit_val = min(max(1, int(limit or 20)), 50)

    params: list[Any] = [org]
    where = ["c.organization_id = $1", "c.deleted_at IS NULL"]
    if pk:
        params.append(pk)
        where.append(f"c.contact_phone_key = ${len(params)}")

    intervals_map: Optional[dict[str, list]] = None
    if has_contact:
        intervals_map = await authorized_contact_intervals(
            db,
            organization_id=org,
            contact_kind=norm_kind,
            contact_id=str(contact_id),
            allowed_kinds=allowed_kinds,
        )
    elif allowed_kinds is not None:
        conv_rows = await db.fetch(
            """
            SELECT id, entity_kind
            FROM sms_conversations
            WHERE organization_id = $1 AND deleted_at IS NULL
              AND contact_phone_key = $2
            """,
            org, pk,
        )
        conversations = {
            r["id"]: r["entity_kind"]
            for r in conv_rows or []
            if r["id"] and r["entity_kind"] in ("agent", "buyer", "prospect", "unknown")
        }
        intervals_map = (
            await authorized_intervals_for_conversations(
                db,
                organization_id=org,
                conversations=conversations,
                allowed_kinds=allowed_kinds,
            )
            if conversations
            else {}
        )

    provenance_parts: list[str] = []
    if intervals_map is not None:
        for cid, intervals in intervals_map.items():
            if not intervals:
                continue
            params.append(cid)
            cid_param = len(params)
            iv_clause = add_interval_sql_clause(intervals, "m.created_at", params)
            if iv_clause == "FALSE":
                continue
            if iv_clause:
                provenance_parts.append(
                    f"(m.conversation_id = ${cid_param} AND {iv_clause})"
                )
            else:
                provenance_parts.append(f"(m.conversation_id = ${cid_param})")
        if not provenance_parts:
            return []
        where.append("(" + " OR ".join(provenance_parts) + ")")

    params.append(limit_val)
    rows = await db.fetch(
        f"""
        SELECT m.id, m.conversation_id, m.direction, m.body, m.created_at,
               m.operator_id, m.sender_operator_id, m.status, m.classification,
               m.origin, m.from_phone, m.to_phone, m.company_number,
               COALESCE(
                   NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''),
                   o.username, m.operator_id
               ) AS operator_name,
               c.contact_name, c.contact_phone
        FROM sms_messages m
        JOIN sms_conversations c ON c.id = m.conversation_id
        LEFT JOIN operators o ON o.id = m.sender_operator_id
        WHERE {' AND '.join(where)}
        ORDER BY (m.created_at)::timestamptz DESC, m.id DESC
        LIMIT ${len(params)}
        """,
        *params,
    )
    return [dict(r) for r in rows or []]
