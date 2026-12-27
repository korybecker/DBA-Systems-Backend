"""
backend/communications/identity.py

Phase 2A shared phone identity and organization resolution foundations.

Why:
- Calls, Messages, caller lookup, and eligibility have historically matched
  phone numbers with different rules and fallback orders. That silently picks a
  contact when a number legitimately belongs to multiple records or capacities.
- Unknown inbound communications need an explicit organization resolver and a
  restricted exception path rather than implicit DEFAULT_ORG_ID assignment.

This module provides:
- PhoneIdentityService: org-scoped, candidate-returning resolver over agent
  primary/secondary phones (excluding shared brokerage lines), buyer phones,
  lead owner/potential-contact phones, and explicit manual associations.
- CommunicationOrganizationService: number/messaging-service -> organization
  resolution, single-organization fallback, and idempotent intake exceptions.

It does not change routing or auto-create CRM records in Phase 2A/2B.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from core.phone import PHONE_KEY_SQL_EXPRESSION, phone_key

ENTITY_TYPES = ("agent", "buyer", "lead")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _clean_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _dedupe(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            out.append(value)
    return out


def _potential_contact_matches(raw: Any, key: str) -> list[dict[str, Any]]:
    """Return matching potential contacts from a lead JSON field defensively."""
    if raw is None:
        return []
    data: Any = raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return []
        try:
            data = json.loads(text)
        except (TypeError, ValueError):
            return []
    if isinstance(data, dict):
        entries = data.get("contacts") if isinstance(data.get("contacts"), list) else [data]
    elif isinstance(data, list):
        entries = data
    else:
        return []

    matches: list[dict[str, Any]] = []
    for entry in entries:
        if isinstance(entry, str):
            phones = [entry]
            name = None
        elif isinstance(entry, dict):
            phones_raw = entry.get("phones")
            if isinstance(phones_raw, list):
                phones = [p for p in phones_raw if isinstance(p, str)]
            else:
                phones = []
                for field in ("phone", "phone_number", "phoneNumber", "mobile", "cell"):
                    value = entry.get(field)
                    if isinstance(value, str) and value.strip():
                        phones.append(value)
            name = _clean_text(entry.get("name") or entry.get("contact_name"))
        else:
            continue
        for phone in phones:
            if phone_key(phone) == key:
                matches.append({"name": name, "phone": phone})
    return matches


class PhoneIdentityService:
    """Canonical, organization-aware phone -> contact-candidate resolver."""

    def __init__(self, db):
        self.db = db

    async def resolve(
        self,
        phone: Optional[str],
        organization_id: Optional[str] = None,
        context_entity: Optional[tuple[str, str]] = None,
    ) -> dict[str, Any]:
        key = phone_key(phone) if phone else None
        if not key:
            return {
                "phone": _clean_text(phone),
                "phone_key": None,
                "matches": [],
                "selected": None,
                "resolution": "invalid",
                "unambiguous": False,
                "shared_line": False,
            }

        matches: dict[tuple[str, str], dict[str, Any]] = {}

        def add_candidate(
            entity_type: str,
            row: dict[str, Any],
            entity_id: str,
            name: Optional[str],
            display_phone: Optional[str],
            source: str,
            relationship_status: Optional[str],
            owner_operator_id: Optional[str],
        ) -> None:
            dedupe_id = (entity_type, entity_id)
            existing = matches.get(dedupe_id)
            if existing is None:
                matches[dedupe_id] = {
                    "entity_type": entity_type,
                    "entity_id": entity_id,
                    "name": _clean_text(name),
                    "phone": _clean_text(display_phone),
                    "match_sources": [source],
                    "relationship_status": _clean_text(relationship_status),
                    "owner_operator_id": owner_operator_id,
                    "do_not_contact": bool(row.get("do_not_contact", 0)),
                    "organization_id": row.get("organization_id"),
                }
            else:
                existing["match_sources"] = _dedupe(
                    [*existing["match_sources"], source]
                )

        # ── Agents: primary and secondary, excluding brokerage/shared lines ──
        secondary_key_sql = PHONE_KEY_SQL_EXPRESSION.format(
            column="COALESCE(phone_secondary, '')"
        )
        agent_rows = await self.db.fetch(
            f"""
            SELECT id, full_name, phone, phone_key, phone_secondary, phone_type,
                   organization_id, owner_operator_id, connection_status,
                   do_not_contact
            FROM agents
            WHERE deleted_at IS NULL
              AND COALESCE(phone_type, '') <> 'broker'
              AND ($1::TEXT IS NULL OR organization_id = $1)
              AND (
                phone_key = $2
                OR (phone_secondary IS NOT NULL AND {secondary_key_sql} = $2)
              )
            ORDER BY created_at ASC
            """,
            organization_id,
            key,
        )
        agent_match_count = 0
        for raw_row in agent_rows or []:
            row = dict(raw_row)
            agent_match_count += 1
            if row.get("phone_key") == key:
                add_candidate(
                    "agent",
                    row,
                    str(row["id"]),
                    row.get("full_name"),
                    row.get("phone"),
                    "primary",
                    row.get("connection_status"),
                    row.get("owner_operator_id"),
                )
            if row.get("phone_secondary") and phone_key(row["phone_secondary"]) == key:
                add_candidate(
                    "agent",
                    row,
                    str(row["id"]),
                    row.get("full_name"),
                    row.get("phone_secondary"),
                    "secondary",
                    row.get("connection_status"),
                    row.get("owner_operator_id"),
                )

        # ── Buyers ──────────────────────────────────────────────────────────
        buyer_rows = await self.db.fetch(
            """
            SELECT id, full_name, phone, phone_key, organization_id,
                   assigned_representative_id, relationship_status, do_not_contact
            FROM buyers
            WHERE deleted_at IS NULL
              AND phone_key = $2
              AND ($1::TEXT IS NULL OR organization_id = $1)
            ORDER BY created_at ASC
            """,
            organization_id,
            key,
        )
        for raw_row in buyer_rows or []:
            row = dict(raw_row)
            add_candidate(
                "buyer",
                row,
                str(row["id"]),
                row.get("full_name"),
                row.get("phone"),
                "primary",
                row.get("relationship_status"),
                row.get("assigned_representative_id"),
            )

        # ── Leads: owner phone + potential contacts JSON ────────────────────
        lead_rows = await self.db.fetch(
            """
            SELECT id, owner_name, address, owner_phone, owner_phone_key,
                   potential_contacts, organization_id, assigned_representative_id,
                   agent_id, do_not_contact
            FROM leads
            WHERE deleted_at IS NULL
              AND ($1::TEXT IS NULL OR organization_id = $1)
              AND (
                owner_phone_key = $2
                OR RIGHT(REGEXP_REPLACE(COALESCE(owner_phone, ''), '[^0-9]', '', 'g'), 10) = $2
                OR (potential_contacts IS NOT NULL AND BTRIM(potential_contacts) <> '')
              )
            ORDER BY created_at ASC
            """,
            organization_id,
            key,
        )
        for raw_row in lead_rows or []:
            row = dict(raw_row)
            owner_match = row.get("owner_phone_key") == key or (
                row.get("owner_phone") and phone_key(row["owner_phone"]) == key
            )
            if owner_match:
                add_candidate(
                    "lead",
                    row,
                    str(row["id"]),
                    row.get("owner_name") or row.get("address"),
                    row.get("owner_phone"),
                    "primary",
                    None,
                    row.get("assigned_representative_id"),
                )
            for pc in _potential_contact_matches(row.get("potential_contacts"), key):
                add_candidate(
                    "lead",
                    row,
                    str(row["id"]),
                    pc.get("name") or row.get("owner_name") or row.get("address"),
                    pc.get("phone"),
                    "potential_contact",
                    None,
                    row.get("assigned_representative_id"),
                )

        # ── Explicit manual/confirmed associations ──────────────────────────
        assoc_rows = await self.db.fetch(
            """
            SELECT id, organization_id, phone, phone_key, entity_type,
                   entity_id, label, source
            FROM contact_phone_associations
            WHERE deleted_at IS NULL
              AND phone_key = $2
              AND ($1::TEXT IS NULL OR organization_id = $1)
            ORDER BY created_at ASC
            """,
            organization_id,
            key,
        )
        assoc_by_type: dict[str, list[dict[str, Any]]] = {
            "agent": [],
            "buyer": [],
            "lead": [],
        }
        for raw_row in assoc_rows or []:
            row = dict(raw_row)
            if row.get("entity_type") in assoc_by_type:
                assoc_by_type[row["entity_type"]].append(row)

        for assoc in assoc_by_type["agent"]:
            row = await self._load_association_entity(
                "agent", str(assoc["entity_id"]), organization_id
            )
            if row:
                add_candidate(
                    "agent",
                    row,
                    str(assoc["entity_id"]),
                    row.get("full_name"),
                    assoc.get("phone") or row.get("phone"),
                    "manual_association",
                    row.get("connection_status"),
                    row.get("owner_operator_id"),
                )
        for assoc in assoc_by_type["buyer"]:
            row = await self._load_association_entity(
                "buyer", str(assoc["entity_id"]), organization_id
            )
            if row:
                add_candidate(
                    "buyer",
                    row,
                    str(assoc["entity_id"]),
                    row.get("full_name"),
                    assoc.get("phone") or row.get("phone"),
                    "manual_association",
                    row.get("relationship_status"),
                    row.get("assigned_representative_id"),
                )
        for assoc in assoc_by_type["lead"]:
            row = await self._load_association_entity(
                "lead", str(assoc["entity_id"]), organization_id
            )
            if row:
                add_candidate(
                    "lead",
                    row,
                    str(assoc["entity_id"]),
                    row.get("owner_name") or row.get("address"),
                    assoc.get("phone") or row.get("owner_phone"),
                    "manual_association",
                    None,
                    row.get("assigned_representative_id"),
                )

        # Phase 2C: exclude contact-number associations explicitly classified
        # as wrong numbers for that entity only (a shared number remains valid
        # for every other legitimate contact).
        wrong_number_rows = await self.db.fetch(
            """
            SELECT entity_type, entity_id
            FROM communication_phone_classifications
            WHERE phone_key = $2
              AND classification = 'wrong_number'
              AND cleared_at IS NULL
              AND entity_type IS NOT NULL
              AND entity_id IS NOT NULL
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id,
            key,
        )
        wrong_number_keys = {
            f"{r['entity_type']}:{r['entity_id']}" for r in wrong_number_rows or []
        }
        candidates = [
            c for c in matches.values()
            if f"{c['entity_type']}:{c['entity_id']}" not in wrong_number_keys
        ]
        for candidate in candidates:
            candidate["context_key"] = (
                f"{candidate['entity_type']}:{candidate['entity_id']}"
            )

        shared_line = sum(1 for c in candidates if c["entity_type"] == "agent") > 1
        selected = None
        if context_entity:
            context_key = f"{context_entity[0]}:{context_entity[1]}"
            selected = next(
                (c for c in candidates if c["context_key"] == context_key), None
            )
        if selected is None and len(candidates) == 1 and not shared_line:
            selected = candidates[0]

        if selected is not None:
            resolution = "context" if context_entity else "unique"
        elif shared_line:
            resolution = "shared_line"
        elif len(candidates) > 1:
            resolution = "ambiguous"
        else:
            resolution = "unmatched"

        return {
            "phone": _clean_text(phone),
            "phone_key": key,
            "matches": candidates,
            "selected": selected,
            "resolution": resolution,
            "unambiguous": selected is not None and not shared_line,
            "shared_line": shared_line,
        }

    async def _load_association_entity(
        self,
        entity_type: str,
        entity_id: str,
        organization_id: Optional[str],
    ) -> Optional[dict[str, Any]]:
        if entity_type == "agent":
            row = await self.db.fetchrow(
                """
                SELECT id, full_name, phone, phone_type, organization_id,
                       owner_operator_id, connection_status, do_not_contact
                FROM agents
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                entity_id,
                organization_id,
            )
            if row and str(row.get("phone_type") or "").strip().lower() == "broker":
                return None
            return dict(row) if row else None
        if entity_type == "buyer":
            row = await self.db.fetchrow(
                """
                SELECT id, full_name, phone, organization_id,
                       assigned_representative_id, relationship_status, do_not_contact
                FROM buyers
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                entity_id,
                organization_id,
            )
            return dict(row) if row else None
        if entity_type == "lead":
            row = await self.db.fetchrow(
                """
                SELECT id, owner_name, address, owner_phone, organization_id,
                       assigned_representative_id, agent_id, do_not_contact
                FROM leads
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                entity_id,
                organization_id,
            )
            return dict(row) if row else None
        return None


class CommunicationOrganizationService:
    """Resolve the owning organization for inbound communications."""

    def __init__(self, db):
        self.db = db

    async def resolve_inbound(
        self,
        to_phone: Optional[str] = None,
        messaging_service_sid: Optional[str] = None,
    ) -> Optional[str]:
        """Return organization id from explicit number/service mappings.

        Falls back to the organization only when exactly one approved,
        non-demo, non-training organization exists. Never defaults in a
        genuinely multi-organization environment.
        """
        key = phone_key(to_phone) if to_phone else None
        service_sid = _clean_text(messaging_service_sid)

        mapped_by_service = None
        if service_sid:
            row = await self.db.fetchrow(
                """
                SELECT n.organization_id
                FROM organization_communication_numbers n
                JOIN organizations o ON o.id = n.organization_id
                WHERE n.messaging_service_sid = $1
                  AND n.deleted_at IS NULL
                  AND n.is_active = 1
                  AND COALESCE(o.is_demo, 0) = 0
                  AND o.id NOT LIKE 'training-sandbox-%'
                  AND COALESCE(o.is_approved, 1) = 1
                LIMIT 1
                """,
                service_sid,
            )
            mapped_by_service = row["organization_id"] if row else None

        mapped_by_phone = None
        if key:
            row = await self.db.fetchrow(
                """
                SELECT n.organization_id
                FROM organization_communication_numbers n
                JOIN organizations o ON o.id = n.organization_id
                WHERE n.phone_key = $1
                  AND n.deleted_at IS NULL
                  AND n.is_active = 1
                  AND COALESCE(o.is_demo, 0) = 0
                  AND o.id NOT LIKE 'training-sandbox-%'
                  AND COALESCE(o.is_approved, 1) = 1
                LIMIT 1
                """,
                key,
            )
            mapped_by_phone = row["organization_id"] if row else None

        if mapped_by_service and mapped_by_phone and mapped_by_service != mapped_by_phone:
            return None
        if mapped_by_service or mapped_by_phone:
            return mapped_by_service or mapped_by_phone

        # No explicit mapping. Safe only for a single production organization.
        rows = await self.db.fetch(
            """
            SELECT id FROM organizations
            WHERE COALESCE(is_demo, 0) = 0
              AND id NOT LIKE 'training-sandbox-%'
              AND COALESCE(is_approved, 1) = 1
            """
        )
        if len(rows or []) == 1:
            return rows[0]["id"]
        return None

    async def record_intake_exception(
        self,
        *,
        channel: str,
        reason: str,
        provider_sid: Optional[str] = None,
        from_phone: Optional[str] = None,
        to_phone: Optional[str] = None,
        messaging_service_sid: Optional[str] = None,
        organization_id: Optional[str] = None,
        payload: Optional[str] = None,
    ) -> str:
        """Persist an unresolved intake event; idempotent for provider SID."""
        if provider_sid:
            existing = await self.db.fetchrow(
                """
                SELECT id FROM communication_intake_exceptions
                WHERE channel = $1 AND provider_sid = $2 AND reason = $3
                LIMIT 1
                """,
                channel,
                provider_sid,
                reason,
            )
            if existing:
                return existing["id"]

        exception_id = str(uuid.uuid4())
        now = _now_iso()
        from_text = _clean_text(from_phone)
        to_text = _clean_text(to_phone)
        await self.db.execute(
            """
            INSERT INTO communication_intake_exceptions (
                id, organization_id, channel, provider_sid,
                from_phone, from_phone_key, to_phone, to_phone_key,
                messaging_service_sid, reason, payload, status, created_at
            )
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'pending',$12)
            """,
            exception_id,
            organization_id,
            channel,
            provider_sid,
            from_text,
            phone_key(from_text) if from_text else None,
            to_text,
            phone_key(to_text) if to_text else None,
            _clean_text(messaging_service_sid),
            reason,
            payload,
            now,
        )
        return exception_id
