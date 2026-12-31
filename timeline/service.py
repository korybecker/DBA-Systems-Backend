"""
backend/timeline/service.py

Phase 5A canonical contact timeline read model for agents, buyers and seller
prospects (leads). The projection is computed on demand from authoritative
source tables; it never writes or duplicates business records. Authorization
is source-mirroring: contact access only opens the profile, while each source
category applies the same visibility rules as its canonical workspace.
Pagination is keyset/cursor based with deterministic event identifiers.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics.settings import DEFAULT_TIMEZONE, get_analytics_settings
from calls.service import CALLBACK_ACTIVE_SQL, recording_access_decision
from core.deps import (
    ROLE_ADMIN,
    ROLE_EMPLOYEE,
    ROLE_MANAGER,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.feature_flags import phase4_enabled, phase5d_enabled, phase5e_enabled
from deals.ownership import acquisition_owner_sql, effective_task_owner_sql
from deals.permissions import permissions_for_scope, resolve_deal_scope
from sms.access import allowed_kinds_for_user


CONTACT_TABLES = {"agent": "agents", "buyer": "buyers", "lead": "leads"}
CONTACT_FK = {"agent": "agent_id", "buyer": "buyer_id", "lead": "lead_id"}
SMS_KINDS = {"agent": "agent", "buyer": "buyer", "lead": "prospect"}
VALID_CATEGORIES = (
    "calls",
    "sms",
    "commitments",
    "notes",
    "relationship",
    "property",
    "deal",
    "bulk",
)
EVENT_TYPE_LABELS = {
    "created": "Document created",
    "draft_sent": "Draft sent",
    "sent": "Document sent",
    "viewed": "Document viewed",
    "signed": "Document signed",
    "completed": "Document completed",
    "declined": "Document declined",
    "expired": "Document expired",
    "voided": "Document voided",
}
DEAL_EVENT_LABELS = {
    "created": "Deal created",
    "assignment_signed": "Assignment agreement signed",
    "closed": "Deal closed",
    "fell_through": "Deal fell through",
    "financial_updated": "Deal financials updated",
    "funds_received": "Funds received recorded",
    "buyer_engagement_created": "Buyer engagement recorded",
    "buyer_engagement_updated": "Buyer engagement updated",
    "closing_coordinator_assigned": "Closing coordinator assigned",
    "email_reply_recorded": "Buyer email reply recorded",
    "correction": "Deal record corrected",
    "responsibility_change": "Departmental responsibility changed",
    "released_to_dispositions": "Released to Dispositions",
    "marketing_ready": "Buyer marketing prepared",
    "stalled": "Disposition stalled",
    "stall_cleared": "Disposition stall cleared",
    "marketing_renewed": "Renewed disposition marketing started",
    "assignment_document_previewed": "Assignment agreement previewed",
    "assignment_document_dispatched": "Assignment agreement dispatched",
    "assignment_document_dispatch_failed": "Assignment agreement dispatch failed",
    "assignment_document_dispatch_uncertain": "Assignment agreement dispatch uncertain",
    "assignment_document_recorded": "External assignment agreement recorded",
    "assignment_execution_recorded": "Assignment execution evidence recorded",
    "assignment_execution_ignored": "Stale assignment execution ignored",
    "assignment_failed": "Buyer assignment failed",
    "closing_failed": "Closing failed",
    "closing_delayed": "Closing delayed",
    "buyer_rejected": "Buyer rejected",
    "buyer_withdrawn": "Buyer withdrawn",
    "disposition_follow_up_updated": "Disposition follow-up updated",
    "closing_exception_recorded": "Closing responsibility exception recorded",
    "reopened": "Deal reopened",
}
OWNERSHIP_LABELS = {
    "assigned": "assigned",
    "auto_assigned": "auto-assigned",
    "reassigned": "reassigned",
    "removed": "removed",
}


class TimelineError(Exception):
    """Base timeline domain error."""


class TimelineNotFound(TimelineError):
    """Contact not found in the caller's organization."""


class TimelineForbidden(TimelineError):
    """Caller is not authorized for the requested contact timeline."""


class TimelineValidationError(TimelineError):
    """Invalid filters, cursor or pagination values."""


class _Params:
    def __init__(self, initial: Optional[list[Any]] = None):
        self.values: list[Any] = list(initial or [])

    def add(self, value: Any) -> str:
        self.values.append(value)
        return f"${len(self.values)}"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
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
        fallback = DEFAULT_TIMEZONE
        return fallback, ZoneInfo(fallback)


def _date_bound(value: Optional[str], *, end: bool = False, tz_name: Optional[str] = None) -> Optional[str]:
    if not value:
        return None
    try:
        parsed = date.fromisoformat(str(value).strip())
    except ValueError as exc:
        raise TimelineValidationError("Dates must be YYYY-MM-DD.") from exc
    if end:
        parsed = parsed + timedelta(days=1)
    _, tz = _zoneinfo(tz_name)
    local = datetime(parsed.year, parsed.month, parsed.day, tzinfo=tz)
    return local.astimezone(timezone.utc).isoformat()


def _merge_source_items(items: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """Dedupe/sort bounded source results and keep only the top limit+1."""
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for item in items:
        if not item or not item.get("event_id") or not item.get("occurred_at"):
            continue
        if item["event_id"] in seen:
            continue
        seen.add(item["event_id"])
        unique.append(item)

    def sort_key(it: dict[str, Any]):
        dt = _parse_iso(it.get("occurred_at")) or datetime.min.replace(tzinfo=timezone.utc)
        return (dt, str(it.get("event_id") or ""))

    unique.sort(key=sort_key, reverse=True)
    return unique[: limit + 1]


def _display_name(row: dict[str, Any], *, prefix: str = "") -> Optional[str]:
    if not row:
        return None
    first = row.get(f"{prefix}first_name")
    last = row.get(f"{prefix}last_name")
    composed = " ".join(part.strip() for part in (first or "", last or "") if part and part.strip())
    return composed or row.get(f"{prefix}username") or None


def _operator_ref(operator_id: Optional[str], name: Optional[str], *, legacy: bool = False) -> Optional[dict[str, Any]]:
    if not operator_id and not name:
        return None
    return {
        "operator_id": operator_id,
        "name": name or ("Unknown employee" if operator_id else "Unknown"),
        "legacy": legacy and not operator_id,
    }


def _outcome_label(value: Optional[str]) -> str:
    if not value:
        return "Unknown"
    return str(value).replace("_", " ").strip().title()


def _event_item(
    *,
    event_id: str,
    event_type: str,
    category: str,
    occurred_at: Optional[str],
    summary: str,
    source_entity: str,
    source_record_id: str,
    performed_by: Optional[dict[str, Any]] = None,
    recorded_by: Optional[dict[str, Any]] = None,
    recorded_at: Optional[str] = None,
    status: Optional[str] = None,
    context: Optional[dict[str, Any]] = None,
    evidence: Optional[dict[str, Any]] = None,
    detail_href: Optional[str] = None,
    related_events: Optional[list[dict[str, Any]]] = None,
    metadata: Optional[dict[str, Any]] = None,
    provenance: str = "recorded",
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "category": category,
        "occurred_at": occurred_at,
        "recorded_at": recorded_at if recorded_at and recorded_at != occurred_at else None,
        "performed_by": performed_by,
        "recorded_by": recorded_by,
        "summary": summary,
        "status": status,
        "source": {"entity": source_entity, "record_id": source_record_id},
        "context": context or {},
        "evidence": evidence,
        "detail_href": detail_href,
        "related_events": related_events or [],
        "metadata": metadata or {},
        "provenance": provenance,
    }


def _apply_scope_filters(
    pb: _Params,
    occurred_expr: str,
    id_expr: str,
    *,
    date_from: Optional[str],
    date_to: Optional[str],
    cursor: Optional[dict[str, Any]],
) -> str:
    clauses: list[str] = []
    if date_from:
        p = pb.add(date_from)
        clauses.append(f"({occurred_expr})::timestamptz >= ({p}::text)::timestamptz")
    if date_to:
        p = pb.add(date_to)
        clauses.append(f"({occurred_expr})::timestamptz < ({p}::text)::timestamptz")
    if cursor:
        p_ts = pb.add(cursor["o"])
        p_id = pb.add(cursor["i"])
        clauses.append(
            f"(({occurred_expr})::timestamptz < ({p_ts}::text)::timestamptz "
            f"OR (({occurred_expr})::timestamptz = ({p_ts}::text)::timestamptz AND {id_expr} < {p_id}))"
        )
    return (" AND " + " AND ".join(clauses)) if clauses else ""


def _encode_cursor(item: dict[str, Any], fingerprint: str) -> str:
    payload = {"o": item["occurred_at"], "i": item["event_id"], "f": fingerprint}
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(value: Optional[str], fingerprint: str) -> Optional[dict[str, Any]]:
    if not value:
        return None
    try:
        padded = str(value) + "=" * (-len(str(value)) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if not isinstance(payload, dict) or not payload.get("o") or not payload.get("i"):
            raise ValueError("missing cursor fields")
        if payload.get("f") != fingerprint:
            raise ValueError("cursor does not match filters")
        return {"o": payload["o"], "i": payload["i"]}
    except Exception as exc:
        raise TimelineValidationError("Invalid or expired timeline cursor.") from exc


class ContactTimelineService:
    def __init__(self, db):
        self.db = db

    # ------------------------------------------------------------------
    # Context / contact resolution
    # ------------------------------------------------------------------
    async def _context(self, current_user: dict[str, Any]) -> dict[str, Any]:
        role = str(current_user.get("role") or "").lower()
        if role not in (ROLE_ADMIN, ROLE_MANAGER, ROLE_EMPLOYEE):
            raise TimelineForbidden("Timeline access requires an active operator role.")
        org = current_user.get("organization_id")
        if not org:
            raise TimelineForbidden("Organization context is required.")
        operator_id = current_user.get("operator_id")
        username = current_user.get("username") or current_user.get("sub")
        is_admin = role == ROLE_ADMIN
        is_manager = role == ROLE_MANAGER
        is_training = bool(current_user.get("is_training_context"))
        scoped = None if is_admin else await get_scoped_operator_ids(current_user, self.db)
        team_ids = scoped if scoped is not None else [operator_id]
        team_usernames: list[str] = []
        if team_ids:
            rows = await self.db.fetch(
                "SELECT username FROM operators WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL",
                team_ids,
            )
            team_usernames = [str(r["username"]).lower() for r in rows if r.get("username")]
        if username and str(username).lower() not in team_usernames and (is_admin or is_manager):
            team_usernames.append(str(username).lower())
        allowed_kinds = allowed_kinds_for_user(current_user)
        return {
            "organization_id": org,
            "operator_id": operator_id,
            "username": username,
            "role": role,
            "is_admin": is_admin,
            "is_manager": is_manager,
            "is_training": is_training,
            "team_ids": team_ids,
            "team_usernames": team_usernames,
            "agent_access": has_agent_access(current_user),
            "buyer_access": has_buyer_access(current_user),
            "prospect_access": has_prospect_access(current_user),
            "allowed_sms_kinds": allowed_kinds,
            "inbound_eligible": is_admin or bool(current_user.get("receives_inbound_calls")),
            "calls_enabled": not is_training and (
                is_admin
                or bool(current_user.get("agent_dialer_access"))
                or bool(current_user.get("buyer_dialer_access"))
                or bool(current_user.get("prospect_dialer_access"))
                or bool(current_user.get("receives_inbound_calls"))
            ),
            "sms_enabled": not is_training,
        }

    def _has_domain(self, ctx: dict[str, Any], ctype: str) -> bool:
        if ctype == "agent":
            return ctx["agent_access"]
        if ctype == "buyer":
            return ctx["buyer_access"]
        return ctx["prospect_access"]

    async def _load_contact(
        self, ctx: dict[str, Any], contact_type: str, contact_id: str
    ) -> tuple[str, dict[str, Any]]:
        ctype = str(contact_type or "").strip().lower()
        if ctype == "prospect":
            ctype = "lead"
        if ctype not in CONTACT_TABLES:
            raise TimelineValidationError("contact_type must be agent, buyer or lead.")
        if not contact_id:
            raise TimelineValidationError("contact_id is required.")
        if not self._has_domain(ctx, ctype):
            raise TimelineForbidden("You do not have access to this contact domain.")
        table = CONTACT_TABLES[ctype]
        row = await self.db.fetchrow(
            f"SELECT * FROM {table} WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
            contact_id,
            ctx["organization_id"],
        )
        if not row:
            raise TimelineNotFound("Contact not found.")
        return ctype, dict(row)

    def _contact_payload(
        self, ctx: dict[str, Any], ctype: str, contact: dict[str, Any]
    ) -> dict[str, Any]:
        if ctype == "agent":
            name = contact.get("full_name") or " ".join(
                p for p in (contact.get("first_name"), contact.get("last_name")) if p
            ) or "Agent"
            subtitle = " / ".join(
                p for p in (contact.get("brokerage"), contact.get("licensed_city"), contact.get("licensed_state")) if p
            )
            phone = contact.get("phone")
            href = f"/agents?agent={contact['id']}"
            owner_id = contact.get("owner_operator_id")
        elif ctype == "buyer":
            name = contact.get("full_name") or contact.get("name") or "Buyer"
            subtitle = " / ".join(
                p for p in (contact.get("company_name") or contact.get("company"), contact.get("mailing_city") or contact.get("city"), contact.get("mailing_state") or contact.get("state")) if p
            )
            phone = contact.get("phone")
            href = f"/buyers/{contact['id']}"
            owner_id = contact.get("assigned_representative_id")
        else:
            name = contact.get("owner_name") or "Seller Prospect"
            subtitle = ", ".join(p for p in (contact.get("address"), contact.get("city"), contact.get("state")) if p)
            phone = contact.get("owner_phone")
            href = f"/leads/{contact['id']}"
            owner_id = contact.get("assigned_representative_id")
        return {
            "type": ctype,
            "id": contact["id"],
            "name": name,
            "subtitle": subtitle or None,
            "phone": phone,
            "owner_operator_id": owner_id,
            "href": href,
        }

    async def _operator_names(self, ids: set[str]) -> dict[str, str]:
        ids = {i for i in ids if i}
        if not ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id,
                   COALESCE(NULLIF(TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')), ''), username) AS name
            FROM operators WHERE id = ANY($1::TEXT[])
            """,
            list(ids),
        )
        return {r["id"]: r["name"] for r in rows}

    async def _operator_names_by_username(self, usernames: set[str]) -> dict[str, str]:
        clean = {str(u).strip().lower() for u in usernames if u}
        if not clean:
            return {}
        rows = await self.db.fetch(
            """
            SELECT LOWER(username) AS username,
                   COALESCE(NULLIF(TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')), ''), username) AS name
            FROM operators WHERE LOWER(username) = ANY($1::TEXT[])
            ORDER BY (deleted_at IS NULL) DESC, created_at ASC
            """,
            list(clean),
        )
        out: dict[str, str] = {}
        for r in rows:
            out.setdefault(r["username"], r["name"])
        return out

    # ------------------------------------------------------------------
    # Public entrypoint
    # ------------------------------------------------------------------
    async def get_timeline(
        self,
        contact_type: str,
        contact_id: str,
        current_user: dict[str, Any],
        *,
        category: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        cursor: Optional[str] = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        ctype, contact = await self._load_contact(ctx, contact_type, contact_id)
        try:
            limit = int(limit)
        except (TypeError, ValueError) as exc:
            raise TimelineValidationError("limit must be an integer.") from exc
        if limit < 1 or limit > 100:
            raise TimelineValidationError("limit must be between 1 and 100.")
        categories = self._parse_categories(category)
        analytics_settings = await get_analytics_settings(self.db, ctx["organization_id"])
        tz_name = analytics_settings.get("timezone") or DEFAULT_TIMEZONE
        tz_name, _ = _zoneinfo(tz_name)
        date_from_iso = _date_bound(date_from, tz_name=tz_name)
        date_to_iso = _date_bound(date_to, end=True, tz_name=tz_name)
        fingerprint = hashlib.sha256(
            f"{ctype}:{contact['id']}:{','.join(sorted(categories))}:{date_from_iso}:{date_to_iso}:{tz_name}".encode()
        ).hexdigest()[:16]
        cursor_obj = _decode_cursor(cursor, fingerprint)

        # Callback obligations are needed first so callback-linked events are
        # folded into the obligation item instead of appearing twice.
        callbacks: list[dict[str, Any]] = []
        callback_event_ids: list[str] = []
        if "commitments" in categories:
            callbacks = await self._fetch_callback_obligations(ctx, ctype, contact["id"])
            callback_event_ids = [
                c["scheduled_event_id"] for c in callbacks if c.get("scheduled_event_id")
            ]

        results = []
        results.append(await self._fetch_calls(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_sms(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_notes(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_meaningful(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(
            await self._fetch_events(
                ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit,
                exclude_event_ids=callback_event_ids,
            )
        )
        results.append(await self._fetch_relationship(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_ownership(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_property(ctx, ctype, contact, categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_handoffs(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(await self._fetch_bulk(ctx, ctype, contact["id"], categories, date_from_iso, date_to_iso, cursor_obj, limit))
        results.append(
            await self._fetch_deals(
                ctx, ctype, contact, current_user, categories,
                date_from_iso, date_to_iso, cursor_obj, limit,
            )
        )
        items: list[dict[str, Any]] = []
        for chunk in results:
            items.extend(chunk or [])
        if callbacks:
            items.extend(
                self._callback_items(ctx, callbacks, date_from_iso, date_to_iso, cursor_obj, limit)
            )

        # Stable unique ids and deterministic ordering.
        seen: set[str] = set()
        deduped: list[dict[str, Any]] = []
        for item in items:
            if not item or not item.get("event_id") or not item.get("occurred_at"):
                continue
            if item["event_id"] in seen:
                continue
            seen.add(item["event_id"])
            deduped.append(item)

        def sort_key(it: dict[str, Any]):
            dt = _parse_iso(it.get("occurred_at")) or datetime.min.replace(tzinfo=timezone.utc)
            return (dt, str(it.get("event_id") or ""))

        deduped.sort(key=sort_key, reverse=True)
        has_more = len(deduped) > limit
        page = deduped[:limit]
        next_cursor = _encode_cursor(page[-1], fingerprint) if has_more and page else None

        upcoming = await self._upcoming_commitments(ctx, ctype, contact["id"])

        return {
            "contact": self._contact_payload(ctx, ctype, contact),
            "categories": list(VALID_CATEGORIES),
            "items": page,
            "next_cursor": next_cursor,
            "has_more": has_more,
            "upcoming_commitments": upcoming,
            "timezone": tz_name,
            "generated_at": _now_iso(),
        }

    def _parse_categories(self, category: Optional[str]) -> set[str]:
        if not category:
            return set(VALID_CATEGORIES)
        if isinstance(category, str):
            parts = {p.strip().lower() for p in category.split(",") if p.strip()}
        else:
            parts = {str(p).strip().lower() for p in category if str(p).strip()}
        if not parts:
            return set(VALID_CATEGORIES)
        invalid = parts - set(VALID_CATEGORIES)
        if invalid:
            raise TimelineValidationError(f"Unsupported timeline category: {', '.join(sorted(invalid))}.")
        return parts

    # ------------------------------------------------------------------
    # Calls
    # ------------------------------------------------------------------
    async def _fetch_calls(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "calls" not in categories or not ctx["calls_enabled"]:
            return []
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        org_p, ct_p, cid_p = "$1", "$2", "$3"
        contact_match = (
            f"(({ct_p} = 'lead' AND cl.lead_id = {cid_p}) "
            f"OR ({ct_p} = 'agent' AND cl.agent_id = {cid_p}) "
            f"OR ({ct_p} = 'buyer' AND cl.buyer_id = {cid_p}))"
        )
        visibility = "TRUE"
        if not ctx["is_admin"]:
            op_p = pb.add(ctx["operator_id"])
            un_p = pb.add(str(ctx["username"] or ""))
            team_p = pb.add(ctx["team_ids"])
            team_un_p = pb.add(ctx["team_usernames"])
            own = (
                f"(e.initiated_by_operator_id = {op_p} "
                f"OR e.answered_by_operator_id = {op_p} "
                f"OR LOWER(COALESCE(e.legacy_operator_id, '')) = LOWER({un_p}))"
            )
            association = (
                f"(e.relationship_owner_id = ANY({team_p}::TEXT[]) "
                f"OR EXISTS (SELECT 1 FROM communication_obligation_sources s "
                f"JOIN communication_obligations o ON o.id = s.obligation_id "
                f"WHERE s.source_type = 'call_log' AND s.source_id = e.id "
                f"AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL} "
                f"AND (o.assigned_operator_id = ANY({team_p}::TEXT[]) OR o.assigned_operator_id IS NULL)) "
                f"OR (LOWER(COALESCE(e.legacy_operator_id, '')) = ANY({team_un_p}::TEXT[]) "
                f"OR e.initiated_by_operator_id = ANY({team_p}::TEXT[]) "
                f"OR e.answered_by_operator_id = ANY({team_p}::TEXT[])))"
            )
            visibility = f"({own} OR {association})"
        scope_clause = _apply_scope_filters(
            pb, "e.created_at", "('call:' || e.id)", date_from=date_from, date_to=date_to, cursor=cursor
        )
        lim_p = pb.add(limit + 1)
        sql = f"""
            WITH base AS (
                SELECT
                    cl.id, cl.call_sid, cl.direction, cl.created_at,
                    COALESCE(cl.duration, 0)::INTEGER AS duration,
                    cl.operator_id AS legacy_operator_id,
                    cl.initiated_by_operator_id, cl.answered_by_operator_id,
                    cl.business_outcome, cl.business_outcome_source, cl.outcome_state,
                    cl.outcome_recorded_at, cl.outcome_recorded_by_operator_id,
                    cl.call_context, cl.provider_status,
                    cl.disposition AS legacy_disposition,
                    cl.recording_sid, cl.recording_duration, cl.inbound_handling,
                    cl.meaningful_interaction, cl.lead_id, cl.agent_id, cl.buyer_id,
                    cl.organization_id, cl.contact_phone, cl.contact_phone_key,
                    COALESCE(cl.organization_id, l.organization_id, a.organization_id, b.organization_id)
                        AS effective_organization_id,
                    CASE
                        WHEN cl.lead_id IS NOT NULL THEN 'lead'
                        WHEN cl.agent_id IS NOT NULL THEN 'agent'
                        WHEN cl.buyer_id IS NOT NULL THEN 'buyer'
                    END AS contact_type,
                    CASE
                        WHEN cl.lead_id IS NOT NULL THEN cl.lead_id
                        WHEN cl.agent_id IS NOT NULL THEN cl.agent_id
                        ELSE cl.buyer_id
                    END AS contact_id,
                    CASE
                        WHEN cl.lead_id IS NOT NULL THEN COALESCE(l.assigned_representative_id, l.assigned_caller_id)
                        WHEN cl.agent_id IS NOT NULL THEN a.owner_operator_id
                        ELSE b.assigned_representative_id
                    END AS relationship_owner_id
                FROM call_logs cl
                LEFT JOIN leads l ON l.id = cl.lead_id
                LEFT JOIN agents a ON a.id = cl.agent_id
                LEFT JOIN buyers b ON b.id = cl.buyer_id
                WHERE COALESCE(cl.organization_id, l.organization_id, a.organization_id, b.organization_id) = {org_p}
                  AND {contact_match}
            ),
            call_rows AS (
                SELECT
                    b.*,
                    COALESCE(NULLIF(TRIM(COALESCE(init_op.first_name, '') || ' ' || COALESCE(init_op.last_name, '')), ''), init_op.username) AS init_name,
                    COALESCE(NULLIF(TRIM(COALESCE(ans_op.first_name, '') || ' ' || COALESCE(ans_op.last_name, '')), ''), ans_op.username) AS ans_name,
                    COALESCE(NULLIF(TRIM(COALESCE(out_op.first_name, '') || ' ' || COALESCE(out_op.last_name, '')), ''), out_op.username) AS outcome_name,
                    COALESCE(NULLIF(TRIM(COALESCE(owner_op.first_name, '') || ' ' || COALESCE(owner_op.last_name, '')), ''), owner_op.username) AS owner_name,
                    COALESCE(NULLIF(TRIM(COALESCE(legacy_op.first_name, '') || ' ' || COALESCE(legacy_op.last_name, '')), ''), legacy_op.username) AS legacy_name
                FROM base b
                LEFT JOIN operators init_op ON init_op.id = b.initiated_by_operator_id
                LEFT JOIN operators ans_op ON ans_op.id = b.answered_by_operator_id
                LEFT JOIN operators out_op ON out_op.id = b.outcome_recorded_by_operator_id
                LEFT JOIN operators owner_op ON owner_op.id = b.relationship_owner_id
                LEFT JOIN LATERAL (
                    SELECT o.id, o.username,
                           COALESCE(NULLIF(TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, '')), ''), o.username) AS first_name,
                           ''::TEXT AS last_name
                    FROM operators o
                    WHERE b.legacy_operator_id IS NOT NULL
                      AND LOWER(o.username) = LOWER(b.legacy_operator_id)
                    ORDER BY (o.organization_id = b.effective_organization_id) DESC NULLS LAST, o.created_at ASC
                    LIMIT 1
                ) legacy_op ON TRUE
            )
            SELECT e.*
            FROM call_rows e
            WHERE {visibility}
              {scope_clause}
            ORDER BY (e.created_at)::timestamptz DESC, e.id DESC
            LIMIT {lim_p}
        """
        rows = [dict(r) for r in await self.db.fetch(sql, *pb.values)]
        if not rows:
            return []
        call_ids = [r["id"] for r in rows]
        corrections = await self.db.fetch(
            """
            SELECT s.id, s.call_log_id, s.business_outcome, s.previous_outcome,
                   s.correction_reason, s.actor_operator_id, s.created_at,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM call_outcome_submissions s
            LEFT JOIN operators op ON op.id = s.actor_operator_id
            WHERE s.call_log_id = ANY($1::TEXT[]) AND s.submission_type = 'correction'
            ORDER BY s.created_at ASC
            """,
            call_ids,
        )
        corrections_by_call: dict[str, list[dict[str, Any]]] = {}
        for c in corrections:
            corrections_by_call.setdefault(c["call_log_id"], []).append(dict(c))
        meaningful = await self.db.fetch(
            """
            SELECT mi.id, mi.source_id, mi.notes, mi.logged_by_operator_id, mi.occurred_at, mi.created_at,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM contact_meaningful_interactions mi
            LEFT JOIN operators op ON op.id = mi.logged_by_operator_id
            WHERE mi.organization_id = $1 AND mi.entity_type = $2 AND mi.entity_id = $3
              AND mi.source_type = 'call' AND mi.source_id = ANY($4::TEXT[])
            """,
            ctx["organization_id"], ctype, contact_id, call_ids,
        )
        meaningful_by_call: dict[str, list[dict[str, Any]]] = {}
        for m in meaningful:
            meaningful_by_call.setdefault(m["source_id"], []).append(dict(m))

        items: list[dict[str, Any]] = []
        for row in rows:
            call_id = row["id"]
            direction = row.get("direction") or "outbound"
            recording_allowed = False
            if row.get("recording_sid"):
                recording_allowed = recording_access_decision(
                    row=row,
                    role=ctx["role"],
                    operator_id=ctx["operator_id"],
                    organization_id=ctx["organization_id"],
                    username=ctx["username"],
                    scoped_operator_ids=None if ctx["is_admin"] else ctx["team_ids"],
                    scoped_usernames=ctx["team_usernames"],
                    agent_access=ctx["agent_access"],
                    buyer_access=ctx["buyer_access"],
                    prospect_access=ctx["prospect_access"],
                )
            legacy = (
                not row.get("business_outcome")
                and bool(row.get("legacy_disposition"))
                and not row.get("outcome_recorded_at")
            )
            outcome = row.get("business_outcome") or row.get("legacy_disposition") or row.get("provider_status")
            outcome_state = row.get("outcome_state")
            if row.get("business_outcome"):
                status = _outcome_label(row["business_outcome"])
            elif legacy:
                status = f"Legacy disposition: {row['legacy_disposition']}"
            elif row.get("provider_status"):
                status = _outcome_label(row["provider_status"])
            else:
                status = "Unknown"
            if direction == "inbound":
                performer_id = row.get("answered_by_operator_id") or row.get("legacy_operator_id")
                performer_name = row.get("ans_name") or row.get("legacy_name")
                performed_by = _operator_ref(performer_id, performer_name, legacy=bool(row.get("legacy_operator_id") and not row.get("answered_by_operator_id")))
            else:
                performer_id = row.get("initiated_by_operator_id") or row.get("legacy_operator_id")
                performer_name = row.get("init_name") or row.get("legacy_name")
                performed_by = _operator_ref(performer_id, performer_name, legacy=bool(row.get("legacy_operator_id") and not row.get("initiated_by_operator_id")))
            recorded_by = _operator_ref(
                row.get("outcome_recorded_by_operator_id"), row.get("outcome_name")
            )
            summary_parts = ["Inbound call" if direction == "inbound" else "Outbound call"]
            if row.get("duration"):
                summary_parts.append(f"{row['duration']}s")
            if row.get("business_outcome"):
                summary_parts.append(_outcome_label(row["business_outcome"]))
            elif legacy:
                summary_parts.append(f"legacy disposition {row['legacy_disposition']}")
            elif row.get("provider_status"):
                summary_parts.append(_outcome_label(row["provider_status"]))
            related: list[dict[str, Any]] = []
            if row.get("outcome_recorded_at"):
                outcome_meta = {
                    "business_outcome": row.get("business_outcome"),
                    "outcome_state": outcome_state,
                    "source": row.get("business_outcome_source"),
                    "legacy_disposition": row.get("legacy_disposition") if legacy else None,
                }
                related.append(
                    {
                        "event_id": f"call_outcome:{call_id}",
                        "event_type": "call_outcome_recorded",
                        "occurred_at": row.get("outcome_recorded_at"),
                        "recorded_at": row.get("outcome_recorded_at"),
                        "performed_by": recorded_by,
                        "summary": f"Outcome recorded: {_outcome_label(row.get('business_outcome'))}",
                        "status": outcome_state,
                        "metadata": outcome_meta,
                        "provenance": "legacy" if legacy else "recorded",
                    }
                )
            for corr in corrections_by_call.get(call_id, []):
                corr_actor = _operator_ref(corr.get("actor_operator_id"), corr.get("actor_name"))
                prev = _outcome_label(corr.get("previous_outcome"))
                new = _outcome_label(corr.get("business_outcome"))
                related.append(
                    {
                        "event_id": f"call_correction:{corr['id']}",
                        "event_type": "call_outcome_corrected",
                        "occurred_at": corr.get("created_at"),
                        "recorded_at": corr.get("created_at"),
                        "performed_by": corr_actor,
                        "recorded_by": corr_actor,
                        "summary": f"Outcome corrected: {prev} to {new}",
                        "status": new,
                        "metadata": {
                            "previous_outcome": corr.get("previous_outcome"),
                            "business_outcome": corr.get("business_outcome"),
                            "correction_reason": corr.get("correction_reason"),
                        },
                        "provenance": "recorded",
                    }
                )
            for m in meaningful_by_call.get(call_id, []):
                m_actor = _operator_ref(m.get("logged_by_operator_id"), m.get("actor_name"))
                related.append(
                    {
                        "event_id": f"meaningful:{m['id']}",
                        "event_type": "meaningful_conversation_confirmed",
                        "occurred_at": m.get("occurred_at") or m.get("created_at"),
                        "recorded_at": m.get("created_at"),
                        "performed_by": m_actor,
                        "recorded_by": m_actor,
                        "summary": "Meaningful conversation confirmed",
                        "metadata": {"notes": m.get("notes")},
                        "provenance": "recorded",
                    }
                )
            items.append(
                _event_item(
                    event_id=f"call:{call_id}",
                    event_type="call",
                    category="calls",
                    occurred_at=row.get("created_at"),
                    recorded_at=row.get("outcome_recorded_at") or row.get("created_at"),
                    summary=" — ".join(summary_parts),
                    source_entity="call_log",
                    source_record_id=call_id,
                    performed_by=performed_by,
                    recorded_by=recorded_by,
                    status=status,
                    detail_href=f"/calls?call={call_id}",
                    related_events=related,
                    metadata={
                        "direction": direction,
                        "duration": row.get("duration"),
                        "outcome": outcome,
                        "outcome_state": outcome_state,
                        "business_outcome": row.get("business_outcome"),
                        "provider_status": row.get("provider_status"),
                        "call_context": row.get("call_context"),
                        "inbound_handling": row.get("inbound_handling"),
                        "legacy_disposition": row.get("legacy_disposition") if legacy else None,
                        "has_recording": recording_allowed,  # playback is revalidated by Calls detail
                        "meaningful_interaction": bool(row.get("meaningful_interaction")),
                    },
                    provenance="legacy" if legacy else "recorded",
                )
            )
        return items

    # ------------------------------------------------------------------
    # SMS + identity history
    # ------------------------------------------------------------------
    async def _sms_contact_intervals(
        self, ctx: dict[str, Any], ctype: str, contact_id: str
    ) -> dict[str, dict[str, Any]]:
        kind = SMS_KINDS[ctype]
        allowed = ctx["allowed_sms_kinds"]
        if allowed is not None and kind not in allowed:
            return {}
        org = ctx["organization_id"]
        target = (kind, contact_id)
        known_kinds = ("agent", "buyer", "prospect")

        def _parse_json_meta(raw: Any) -> dict[str, Any]:
            if isinstance(raw, dict):
                return raw
            if not raw:
                return {}
            try:
                parsed = json.loads(raw)
                return parsed if isinstance(parsed, dict) else {}
            except (TypeError, ValueError):
                return {}

        def _norm_kind(value: Any) -> Optional[str]:
            if value == "lead":
                return "prospect"
            return value if value in known_kinds else None

        def _known_state(state: Any) -> Optional[tuple[str, str]]:
            if not state or len(state) != 2:
                return None
            sk = _norm_kind(state[0])
            sid = state[1]
            if sk and sid:
                return (sk, sid)
            return None

        # Load the initial conversations for this contact plus every merged
        # source/target optical node recursively through identity metadata.
        conv_rows = await self.db.fetch(
            """
            SELECT c.id, c.organization_id, c.entity_kind, c.entity_id, c.created_at,
                   c.deleted_at, c.assigned_operator_id
            FROM sms_conversations c
            WHERE c.organization_id = $1
              AND (
                (c.entity_kind = $2 AND c.entity_id = $3)
                OR EXISTS (
                    SELECT 1 FROM sms_conversation_identity_history h
                    WHERE h.conversation_id = c.id AND h.organization_id = $1
                      AND (
                        (h.previous_entity_kind = $2 AND h.previous_entity_id = $3)
                        OR (h.new_entity_kind = $2 AND h.new_entity_id = $3)
                      )
                )
              )
            """,
            org, kind, contact_id,
        )
        convs: dict[str, dict[str, Any]] = {r["id"]: dict(r) for r in conv_rows}
        if not convs:
            return {}
        hist: dict[str, list[dict[str, Any]]] = {}
        hist_loaded: set[str] = set()
        attempted_ids: set[str] = set(convs.keys())
        for _ in range(25):
            to_load = [cid for cid in convs if cid not in hist_loaded]
            if to_load:
                rows = await self.db.fetch(
                    """
                    SELECT * FROM sms_conversation_identity_history
                    WHERE conversation_id = ANY($1::TEXT[])
                    ORDER BY conversation_id ASC, (created_at)::timestamptz ASC, id ASC
                    """,
                    to_load,
                )
                for h in rows:
                    hist.setdefault(h["conversation_id"], []).append(dict(h))
                hist_loaded.update(to_load)
            refs: set[str] = set()
            for cid, events in hist.items():
                for ev in events:
                    meta = _parse_json_meta(ev.get("metadata") or ev.get("metadata_json"))
                    for meta_key in ("merged_conversation_id", "target_conversation_id"):
                        ref = meta.get(meta_key)
                        if ref and ref not in convs and ref not in attempted_ids:
                            refs.add(ref)
            if not refs:
                break
            attempted_ids.update(refs)
            extra = await self.db.fetch(
                """
                SELECT id, organization_id, entity_kind, entity_id, created_at,
                       deleted_at, assigned_operator_id
                FROM sms_conversations
                WHERE organization_id = $1 AND id = ANY($2::TEXT[])
                """,
                org, list(refs),
            )
            if not extra:
                break
            for r in extra:
                convs[r["id"]] = dict(r)

        def _parse_time(value: Any) -> Optional[datetime]:
            return _parse_iso(value)

        # Per-conversation own identity state intervals (excluding the
        # merged_into transfer transition, which terminates the source node).
        nodes: dict[str, dict[str, Any]] = {}
        for cid, conv in convs.items():
            events = hist.get(cid, [])
            intervals: list[tuple[datetime, Optional[datetime], tuple[Any, Any]]] = []
            created_dt = _parse_time(conv.get("created_at"))
            transfer_dt: Optional[datetime] = None
            if events:
                state = (events[0].get("previous_entity_kind"), events[0].get("previous_entity_id"))
                pos = created_dt or _parse_time(events[0].get("created_at"))
            else:
                state = (conv.get("entity_kind"), conv.get("entity_id"))
                pos = created_dt
            for ev in events:
                ev_time = _parse_time(ev.get("created_at"))
                if ev.get("event_type") == "merged_into_conversation":
                    if pos is not None and ev_time is not None:
                        intervals.append((pos, ev_time, state))
                        transfer_dt = ev_time
                    state = None
                    pos = None
                    break
                new_state = (ev.get("new_entity_kind"), ev.get("new_entity_id"))
                if new_state != state:
                    if pos is not None and ev_time is not None:
                        intervals.append((pos, ev_time, state))
                    state = new_state
                    pos = ev_time or pos
            if state is not None and pos is not None:
                intervals.append((pos, None, state))
            ever_known: set[tuple[str, str]] = set()
            for _s, _e, st in intervals:
                known = _known_state(st)
                if known:
                    ever_known.add(known)
            nodes[cid] = {
                "conv": conv,
                "events": events,
                "states": intervals,
                "created": created_dt,
                "deleted": _parse_time(conv.get("deleted_at")),
                "ever_known": ever_known,
                "transfer": transfer_dt,
            }

        # Build merge edges from both sides of the identity history. An edge
        # is confirmed only when both target and source events agree on the
        # merge, reason and identifiers; otherwise provenance stays ambiguous.
        edges: dict[tuple[str, str], dict[str, Any]] = {}
        unknown_merges: list[tuple[str, datetime]] = []
        for cid, node in nodes.items():
            for ev in node["events"]:
                ev_time = _parse_time(ev.get("created_at"))
                ev_type = ev.get("event_type")
                meta = _parse_json_meta(ev.get("metadata") or ev.get("metadata_json"))
                if ev_type == "merged_conversation":
                    src_id = meta.get("merged_conversation_id")
                    if not src_id or src_id not in convs:
                        if ev_time:
                            unknown_merges.append((cid, ev_time))
                        continue
                    src_events = hist.get(src_id, [])
                    src_into = next(
                        (e for e in src_events if e.get("event_type") == "merged_into_conversation"),
                        None,
                    )
                    src_meta = _parse_json_meta(
                        (src_into or {}).get("metadata") or (src_into or {}).get("metadata_json")
                    )
                    target_new = (ev.get("new_entity_kind"), ev.get("new_entity_id"))
                    target_prev = (ev.get("previous_entity_kind"), ev.get("previous_entity_id"))
                    confirmed = bool(
                        ev.get("reason") == "confirmed_merge"
                        and src_into
                        and src_into.get("reason") == "confirmed_merge"
                        and src_meta.get("merged_conversation_id", src_id) == src_id
                        and (not src_meta.get("target_conversation_id") or src_meta.get("target_conversation_id") == cid)
                        and (src_into.get("new_entity_kind"), src_into.get("new_entity_id")) in (target_new, target_prev)
                        and ev_time is not None
                    )
                    target_contact = _known_state(target_prev) or _known_state(target_new)
                    edges[(src_id, cid)] = {
                        "child": src_id,
                        "parent": cid,
                        "merge_time": ev_time or _parse_time((src_into or {}).get("created_at")),
                        "confirmed": confirmed,
                        "target_contact": target_contact,
                    }
                elif ev_type == "merged_into_conversation":
                    parent_id = meta.get("target_conversation_id")
                    if parent_id and parent_id in convs and (cid, parent_id) not in edges:
                        edges[(cid, parent_id)] = {
                            "child": cid,
                            "parent": parent_id,
                            "merge_time": ev_time,
                            "confirmed": False,
                            "target_contact": None,
                        }

        children: dict[str, list[dict[str, Any]]] = {}
        for edge in edges.values():
            if edge.get("merge_time") is None:
                continue
            children.setdefault(edge["parent"], []).append(edge)

        def _state_at(node_id: str, t: datetime, active_end: Optional[datetime]) -> Any:
            node = nodes.get(node_id)
            if not node:
                return None
            created = node.get("created")
            if created is not None and t < created:
                return None
            if active_end is not None and t >= active_end:
                return None
            if node.get("deleted") is not None and not node.get("events"):
                if t >= node["deleted"]:
                    return None
            for st_start, st_end, st_state in node["states"]:
                if t >= st_start and (st_end is None or t < st_end):
                    return st_state
            return None

        result: dict[str, dict[str, Any]] = {}
        for root_id, root_conv in convs.items():
            if root_conv.get("deleted_at") is not None:
                continue
            # Build ancestry tree for this active conversation.
            tree_nodes: list[dict[str, Any]] = [
                {
                    "id": root_id,
                    "parent": None,
                    "active_end": None,
                    "edge": None,
                    "path_confirmed": True,
                    "is_root": True,
                }
            ]
            seen_nodes = {root_id}
            queue = [tree_nodes[0]]
            while queue:
                parent = queue.pop(0)
                for edge in sorted(
                    children.get(parent["id"], []),
                    key=lambda e: e.get("merge_time") or datetime.min.replace(tzinfo=timezone.utc),
                ):
                    cid = edge["child"]
                    if cid in seen_nodes:
                        continue
                    seen_nodes.add(cid)
                    entry = {
                        "id": cid,
                        "parent": parent["id"],
                        "active_end": edge.get("merge_time"),
                        "edge": edge,
                        "path_confirmed": bool(parent["path_confirmed"] and edge.get("confirmed")),
                        "is_root": False,
                    }
                    tree_nodes.append(entry)
                    queue.append(entry)

            # Boundaries where provenance may change.
            boundaries: set[datetime] = set()
            min_start: Optional[datetime] = None
            for tn in tree_nodes:
                node = nodes.get(tn["id"])
                if not node:
                    continue
                conv_created = node.get("created")
                if conv_created:
                    boundaries.add(conv_created)
                    min_start = conv_created if min_start is None else min(min_start, conv_created)
                for st_start, st_end, _st in node["states"]:
                    boundaries.add(st_start)
                    if st_end:
                        boundaries.add(st_end)
                    if min_start is None or st_start < min_start:
                        min_start = st_start
                if tn.get("active_end"):
                    boundaries.add(tn["active_end"])
            for parent_id, merge_time in unknown_merges:
                # Applies only when the merge target is part of this tree.
                if any(tn["id"] == parent_id for tn in tree_nodes):
                    boundaries.add(merge_time)
                    if min_start is None or merge_time < min_start:
                        min_start = merge_time
            if not boundaries or min_start is None:
                continue
            sorted_bounds = sorted(boundaries)
            if sorted_bounds[0] > min_start:
                sorted_bounds.insert(0, min_start)

            safe_edges = [
                tn for tn in tree_nodes
                if not tn["is_root"] and tn.get("edge") and tn.get("path_confirmed")
            ]

            raw_intervals: list[tuple[datetime, Optional[datetime]]] = []
            for idx, seg_start in enumerate(sorted_bounds):
                seg_end = sorted_bounds[idx + 1] if idx + 1 < len(sorted_bounds) else None
                if seg_end is not None and seg_end <= seg_start:
                    continue
                possible_known: set[tuple[str, str]] = set()
                ambiguous = False
                for tn in tree_nodes:
                    node = nodes.get(tn["id"])
                    if not node:
                        continue
                    st = _state_at(tn["id"], seg_start, tn.get("active_end"))
                    if st is None:
                        continue
                    known = _known_state(st)
                    if known:
                        possible_known.add(known)
                    else:
                        # Unknown state from an always-unknown confirmed merge
                        # source is attributed to the target contact at that
                        # merge; every other unknown source is ambiguous.
                        if (
                            not tn["is_root"]
                            and tn["path_confirmed"]
                            and not node["ever_known"]
                            and tn.get("edge")
                            and tn["edge"].get("target_contact")
                        ):
                            possible_known.add(tn["edge"]["target_contact"])
                        else:
                            ambiguous = True
                for parent_id, merge_time in unknown_merges:
                    if any(tn["id"] == parent_id for tn in tree_nodes) and seg_start < merge_time:
                        ambiguous = True
                if ambiguous or possible_known != {target}:
                    continue
                if raw_intervals and raw_intervals[-1][1] == seg_start:
                    raw_intervals[-1] = (raw_intervals[-1][0], seg_end)
                else:
                    raw_intervals.append((seg_start, seg_end))

            if not raw_intervals:
                continue
            intervals: list[tuple[Optional[str], Optional[str]]] = [
                (
                    start_dt.isoformat() if start_dt else None,
                    end_dt.isoformat() if end_dt else None,
                )
                for start_dt, end_dt in raw_intervals
            ]
            result[root_id] = {
                "intervals": intervals,
                "current_entity_kind": root_conv.get("entity_kind"),
                "current_entity_id": root_conv.get("entity_id"),
                "deleted_at": root_conv.get("deleted_at"),
                "assigned_operator_id": root_conv.get("assigned_operator_id"),
                "created_at": root_conv.get("created_at"),
            }
        return result

    def _conversation_link_authorized(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        conv_info: Optional[dict[str, Any]],
    ) -> bool:
        """A history detail link is only shown when the conversation's current
        identity is still this contact (not an unrelated current conversation)."""
        if not conv_info:
            return False
        if conv_info.get("deleted_at") is not None:
            return False
        allowed = ctx.get("allowed_sms_kinds")
        kind = SMS_KINDS[ctype]
        current_kind = conv_info.get("current_entity_kind")
        if current_kind != kind or conv_info.get("current_entity_id") != contact_id:
            return False
        if allowed is not None and kind not in allowed:
            return False
        return True

    def _interval_conditions(
        self,
        pb: _Params,
        conv_map: dict[str, dict[str, Any]],
        occurred_expr: str,
    ) -> str:
        parts: list[str] = []
        for cid, info in conv_map.items():
            cid_p = pb.add(cid)
            for start, end in info["intervals"]:
                piece = f"(conversation_id = {cid_p}"
                if start is not None:
                    sp = pb.add(start)
                    piece += f" AND ({occurred_expr})::timestamptz >= ({sp}::text)::timestamptz"
                if end is not None:
                    ep = pb.add(end)
                    piece += f" AND ({occurred_expr})::timestamptz < ({ep}::text)::timestamptz"
                piece += ")"
                parts.append(piece)
        return "(" + " OR ".join(parts) + ")" if parts else "FALSE"

    async def _fetch_sms(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "sms" not in categories or not ctx["sms_enabled"]:
            return []
        allowed = ctx["allowed_sms_kinds"]
        sms_kind = SMS_KINDS[ctype]
        if allowed is not None and sms_kind not in allowed:
            return []
        conv_map = await self._sms_contact_intervals(ctx, ctype, contact_id)
        items: list[dict[str, Any]] = []

        if conv_map:
            pb = _Params([ctx["organization_id"]])
            interval_clause = self._interval_conditions(pb, conv_map, "m.created_at")
            scope_clause = _apply_scope_filters(
                pb, "m.created_at", "('sms_message:' || m.id)", date_from=date_from, date_to=date_to, cursor=cursor
            )
            lim_p = pb.add(limit + 1)
            rows = await self.db.fetch(
                f"""
                SELECT m.id, m.conversation_id, m.direction, m.body, m.status,
                       m.provider_status, m.error_code, m.status_updated_at,
                       m.operator_id AS legacy_operator_id, m.sender_operator_id,
                       m.origin, m.classification, m.is_batch, m.created_at,
                       m.num_media, m.reply_to_message_id,
                       COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS sender_name
                FROM sms_messages m
                LEFT JOIN operators op ON op.id = m.sender_operator_id
                WHERE m.organization_id = $1
                  AND m.is_batch = 0
                  AND {interval_clause}
                  {scope_clause}
                ORDER BY (m.created_at)::timestamptz DESC, m.id DESC
                LIMIT {lim_p}
                """,
                *pb.values,
            )
            sms_rows = [dict(r) for r in rows]
            if sms_rows:
                msg_ids = [r["id"] for r in sms_rows]
                meaningful_rows = await self.db.fetch(
                    """
                    SELECT mi.id, mi.source_id, mi.notes, mi.logged_by_operator_id, mi.occurred_at, mi.created_at,
                           COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
                    FROM contact_meaningful_interactions mi
                    LEFT JOIN operators op ON op.id = mi.logged_by_operator_id
                    WHERE mi.organization_id = $1 AND mi.entity_type = $2 AND mi.entity_id = $3
                      AND mi.source_type = 'sms' AND mi.source_id = ANY($4::TEXT[])
                    """,
                    ctx["organization_id"], ctype, contact_id, msg_ids,
                )
                meaningful_by_msg: dict[str, list[dict[str, Any]]] = {}
                for m in meaningful_rows:
                    meaningful_by_msg.setdefault(m["source_id"], []).append(dict(m))
                for row in sms_rows:
                    direction = row.get("direction") or "outbound"
                    sender = _operator_ref(row.get("sender_operator_id"), row.get("sender_name"))
                    if direction == "inbound":
                        sender = None
                    related = []
                    for m in meaningful_by_msg.get(row["id"], []):
                        actor = _operator_ref(m.get("logged_by_operator_id"), m.get("actor_name"))
                        related.append(
                            {
                                "event_id": f"meaningful:{m['id']}",
                                "event_type": "meaningful_conversation_confirmed",
                                "occurred_at": m.get("occurred_at") or m.get("created_at"),
                                "recorded_at": m.get("created_at"),
                                "performed_by": actor,
                                "recorded_by": actor,
                                "summary": "Meaningful conversation confirmed",
                                "metadata": {"notes": m.get("notes")},
                            }
                        )
                    status = row.get("status")
                    status_text = _outcome_label(status)
                    conv_info = conv_map.get(row["conversation_id"])
                    msg_link = self._conversation_link_authorized(ctx, ctype, contact_id, conv_info)
                    items.append(
                        _event_item(
                            event_id=f"sms_message:{row['id']}",
                            event_type="sms_inbound" if direction == "inbound" else "sms_outbound",
                            category="sms",
                            occurred_at=row.get("created_at"),
                            summary=f"{'Inbound' if direction == 'inbound' else 'Outbound'} SMS — {status_text}",
                            source_entity="sms_message",
                            source_record_id=row["id"],
                            performed_by=sender if direction == "outbound" else None,
                            recorded_by=sender if direction == "outbound" else None,
                            status=status_text,
                            detail_href=f"/messages?conversation={row['conversation_id']}" if msg_link else None,
                            related_events=related,
                            metadata={
                                "direction": direction,
                                "body": row.get("body"),
                                "status": status,
                                "provider_status": row.get("provider_status"),
                                "error_code": row.get("error_code"),
                                "status_updated_at": row.get("status_updated_at"),
                                "origin": row.get("origin"),
                                "classification": row.get("classification"),
                                "num_media": row.get("num_media"),
                                "reply_to_message_id": row.get("reply_to_message_id"),
                                "operator_id": row.get("sender_operator_id") or row.get("legacy_operator_id"),
                            },
                        )
                    )

        # Identity audit events are independent of whether messages exist in
        # the range and are bounded/filtered in SQL.
        pb2 = _Params([ctx["organization_id"], sms_kind, contact_id])
        scope2 = _apply_scope_filters(
            pb2, "h.created_at", "('sms_identity:' || h.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim2 = pb2.add(limit + 1)
        history = await self.db.fetch(
            f"""
            SELECT h.*, c.entity_kind AS current_entity_kind, c.entity_id AS current_entity_id,
                   c.deleted_at AS current_deleted_at,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM sms_conversation_identity_history h
            JOIN sms_conversations c ON c.id = h.conversation_id AND c.organization_id = $1
            LEFT JOIN operators op ON op.id = h.actor_operator_id
            WHERE h.organization_id = $1
              AND (
                (h.previous_entity_kind = $2 AND h.previous_entity_id = $3)
                OR (h.new_entity_kind = $2 AND h.new_entity_id = $3)
              )
              AND NOT (
                h.event_type = 'merged_into_conversation'
                AND h.new_entity_kind = $2 AND h.new_entity_id = $3
                AND NOT (h.previous_entity_kind = $2 AND h.previous_entity_id = $3)
              )
              {scope2}
            ORDER BY (h.created_at)::timestamptz DESC, h.id DESC
            LIMIT {lim2}
            """,
            *pb2.values,
        )
        for h in history:
            occurred = h.get("created_at")
            if not occurred:
                continue
            ev_type = h.get("event_type") or "identity_changed"
            was_previous = (
                h.get("previous_entity_kind") == sms_kind
                and h.get("previous_entity_id") == contact_id
            )
            is_new = (
                h.get("new_entity_kind") == sms_kind
                and h.get("new_entity_id") == contact_id
            )
            if ev_type in ("created_contact", "promoted_unknown", "associated") and is_new:
                summary = "Conversation associated with this contact"
                event_type = "sms_conversation_associated"
            elif ev_type in ("associated", "detached") and was_previous and not is_new:
                summary = "Conversation unlinked from this contact"
                event_type = "sms_conversation_unlinked"
            elif ev_type in ("merged_conversation", "merged_into_conversation"):
                if was_previous and not is_new:
                    summary = "Conversation merged into another contact"
                    event_type = "sms_conversation_unlinked"
                else:
                    summary = "Conversation merged (confirmed identity change)"
                    event_type = "sms_conversation_merged"
            else:
                summary = "Conversation identity updated"
                event_type = "sms_conversation_identity_changed"
            actor = _operator_ref(h.get("actor_operator_id"), h.get("actor_name"))
            current_kind = h.get("current_entity_kind")
            current_deleted = h.get("current_deleted_at")
            link_authorized = self._conversation_link_authorized(
                ctx, ctype, contact_id,
                {
                    "current_entity_kind": current_kind,
                    "current_entity_id": h.get("current_entity_id"),
                    "deleted_at": current_deleted,
                },
            )
            metadata: dict[str, Any] = {
                "event_type": ev_type,
                "provenance": "audit",
            }
            if ctx["is_admin"] and h.get("reason"):
                metadata["reason"] = h.get("reason")
            items.append(
                _event_item(
                    event_id=f"sms_identity:{h['id']}",
                    event_type=event_type,
                    category="sms",
                    occurred_at=occurred,
                    summary=summary,
                    source_entity="sms_conversation_identity_history",
                    source_record_id=h["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    detail_href=f"/messages?conversation={h['conversation_id']}" if link_authorized else None,
                    metadata=metadata,
                )
            )
        return _merge_source_items(items, limit)

    # ------------------------------------------------------------------
    # Notes and meaningful interactions
    # ------------------------------------------------------------------
    async def _fetch_notes(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "notes" not in categories:
            return []
        conv_map = await self._sms_contact_intervals(ctx, ctype, contact_id) if ctx["sms_enabled"] else {}
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        scope = _apply_scope_filters(
            pb, "n.created_at", "('note:' || n.id)", date_from=date_from, date_to=date_to, cursor=cursor
        )
        conv_clause = "FALSE"
        if conv_map:
            conv_clause = self._interval_conditions(pb, conv_map, "n.created_at")
        call_visibility = "TRUE"
        if not ctx["is_admin"]:
            op_p = pb.add(ctx["operator_id"])
            un_p = pb.add(str(ctx["username"] or ""))
            team_p = pb.add(ctx["team_ids"])
            team_un_p = pb.add(ctx["team_usernames"])
            mgr_p = pb.add(ctx["is_manager"])
            owner_expr = (
                "CASE WHEN cl.lead_id IS NOT NULL THEN COALESCE(lead_owner.assigned_representative_id, lead_owner.assigned_caller_id) "
                "WHEN cl.agent_id IS NOT NULL THEN agent_owner.owner_operator_id "
                "ELSE buyer_owner.assigned_representative_id END"
            )
            call_visibility = f"""(
                cl.initiated_by_operator_id = {op_p}
                OR cl.answered_by_operator_id = {op_p}
                OR LOWER(COALESCE(cl.operator_id, '')) = LOWER({un_p})
                OR {owner_expr} = ANY({team_p}::TEXT[])
                OR EXISTS (
                    SELECT 1 FROM communication_obligation_sources s
                    JOIN communication_obligations o ON o.id = s.obligation_id
                    WHERE s.source_type = 'call_log' AND s.source_id = cl.id
                      AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL}
                      AND (o.assigned_operator_id = ANY({team_p}::TEXT[]) OR o.assigned_operator_id IS NULL)
                )
                OR ({mgr_p} AND (
                    LOWER(COALESCE(cl.operator_id, '')) = ANY({team_un_p}::TEXT[])
                    OR cl.initiated_by_operator_id = ANY({team_p}::TEXT[])
                    OR cl.answered_by_operator_id = ANY({team_p}::TEXT[])
                ))
            )"""
        obligation_visibility = "TRUE"
        if not ctx["is_admin"]:
            cb_team_p = pb.add(ctx["team_ids"])
            obligation_visibility = (
                f"(o.assigned_operator_id IS NULL "
                f"OR o.assigned_operator_id = ANY({cb_team_p}::TEXT[]) "
                f"OR o.relationship_owner_id = ANY({cb_team_p}::TEXT[]))"
            )
        lim_p = pb.add(limit + 1)
        rows = await self.db.fetch(
            f"""
            SELECT n.id, n.author_operator_id, n.body, n.call_log_id, n.conversation_id,
                   n.obligation_id, n.contact_type, n.contact_id, n.created_at,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators op ON op.id = n.author_operator_id
            WHERE n.organization_id = $1
              AND (
                (n.conversation_id IS NULL AND n.call_log_id IS NULL AND n.obligation_id IS NULL
                 AND n.contact_type = $2 AND n.contact_id = $3)
                OR (n.conversation_id IS NOT NULL AND {conv_clause})
                OR (
                    n.call_log_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM call_logs cl
                        LEFT JOIN leads lead_owner ON lead_owner.id = cl.lead_id
                        LEFT JOIN agents agent_owner ON agent_owner.id = cl.agent_id
                        LEFT JOIN buyers buyer_owner ON buyer_owner.id = cl.buyer_id
                        WHERE cl.id = n.call_log_id
                          AND COALESCE(cl.organization_id, lead_owner.organization_id, agent_owner.organization_id, buyer_owner.organization_id) = $1
                          AND (
                            ($2 = 'lead' AND cl.lead_id = $3)
                            OR ($2 = 'agent' AND cl.agent_id = $3)
                            OR ($2 = 'buyer' AND cl.buyer_id = $3)
                          )
                          AND {call_visibility}
                    )
                )
                OR (
                    n.obligation_id IS NOT NULL AND n.conversation_id IS NULL AND n.call_log_id IS NULL
                    AND EXISTS (
                        SELECT 1 FROM communication_obligations o
                        WHERE o.id = n.obligation_id AND o.organization_id = $1
                          AND o.contact_type = $2 AND o.contact_id = $3
                          AND o.kind = 'callback'
                          AND {obligation_visibility}
                    )
                )
              )
              {scope}
            ORDER BY (n.created_at)::timestamptz DESC, n.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        items: list[dict[str, Any]] = []
        for r in rows:
            row = dict(r)
            author = _operator_ref(row.get("author_operator_id"), row.get("author_name"))
            items.append(
                _event_item(
                    event_id=f"note:{row['id']}",
                    event_type="internal_note",
                    category="notes",
                    occurred_at=row.get("created_at"),
                    summary="Internal note",
                    source_entity="communication_note",
                    source_record_id=row["id"],
                    performed_by=author,
                    recorded_by=author,
                    detail_href=self._note_detail_href(
                        ctype, contact_id, row,
                        self._conversation_link_authorized(
                            ctx, ctype, contact_id,
                            conv_map.get(row["conversation_id"]) if row.get("conversation_id") else None,
                        ),
                    ),
                    metadata={
                        "body": row.get("body"),
                        "call_log_id": row.get("call_log_id"),
                        "conversation_id": row.get("conversation_id"),
                        "obligation_id": row.get("obligation_id"),
                    },
                )
            )
        return items[: limit + 1]

    def _note_detail_href(
        self, ctype: str, contact_id: str, row: dict[str, Any],
        conversation_link_ok: bool = False,
    ) -> str:
        if row.get("conversation_id"):
            if conversation_link_ok:
                return f"/messages?conversation={row['conversation_id']}"
            return self._contact_href(ctype, contact_id)
        if row.get("call_log_id"):
            return f"/calls?call={row['call_log_id']}"
        return self._contact_href(ctype, contact_id)

    def _contact_href(self, ctype: str, contact_id: str) -> str:
        if ctype == "agent":
            return f"/agents?agent={contact_id}"
        if ctype == "buyer":
            return f"/buyers/{contact_id}"
        return f"/leads/{contact_id}"

    async def _fetch_meaningful(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "notes" not in categories:
            return []
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        scope = _apply_scope_filters(
            pb, "COALESCE(mi.occurred_at, mi.created_at)", "('meaningful:' || mi.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim_p = pb.add(limit + 1)
        rows = await self.db.fetch(
            f"""
            SELECT mi.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM contact_meaningful_interactions mi
            LEFT JOIN operators op ON op.id = mi.logged_by_operator_id
            WHERE mi.organization_id = $1 AND mi.entity_type = $2 AND mi.entity_id = $3
              AND mi.source_type IN ('manual_conversation', 'sms_episode')
              {scope}
            ORDER BY (COALESCE(mi.occurred_at, mi.created_at))::timestamptz DESC, mi.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        items: list[dict[str, Any]] = []
        for r in rows:
            row = dict(r)
            actor = _operator_ref(row.get("logged_by_operator_id"), row.get("actor_name"))
            source_type = row.get("source_type")
            items.append(
                _event_item(
                    event_id=f"meaningful:{row['id']}",
                    event_type="meaningful_conversation_confirmed",
                    category="notes",
                    occurred_at=row.get("occurred_at") or row.get("created_at"),
                    recorded_at=row.get("created_at"),
                    summary=(
                        "Manual meaningful conversation logged"
                        if source_type == "manual_conversation"
                        else "Meaningful SMS episode confirmed"
                    ),
                    source_entity="contact_meaningful_interaction",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    detail_href=self._contact_href(ctype, contact_id),
                    metadata={
                        "source_type": source_type,
                        "source_id": row.get("source_id"),
                        "notes": row.get("notes"),
                    },
                )
            )
        return items

    # ------------------------------------------------------------------
    # Calendar events (excluding callback-linked events)
    # ------------------------------------------------------------------
    async def _fetch_events(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
        *,
        exclude_event_ids: Optional[list[str]] = None,
    ) -> list[dict[str, Any]]:
        if "commitments" not in categories:
            return []
        if not (ctx["agent_access"] or ctx["buyer_access"] or ctx["prospect_access"]):
            return []
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        contact_p = "$2"
        cid_p = "$3"
        contact_match = (
            f"(({contact_p} = 'lead' AND e.lead_id = {cid_p}) "
            f"OR ({contact_p} = 'agent' AND e.agent_id = {cid_p}) "
            f"OR ({contact_p} = 'buyer' AND e.buyer_id = {cid_p}))"
        )
        visibility = "TRUE"
        if not ctx["is_admin"]:
            team_p = pb.add(ctx["team_ids"])
            un_p = pb.add(str(ctx["username"] or "").lower())
            visibility = (
                f"(e.assigned_operator_id IS NULL "
                f"OR e.assigned_operator_id = ANY({team_p}::TEXT[]) "
                f"OR LOWER(COALESCE(e.operator_id, '')) = {un_p})"
            )
        exclude_clause = ""
        if exclude_event_ids:
            ex_p = pb.add(exclude_event_ids)
            exclude_clause = f" AND NOT (e.id = ANY({ex_p}::TEXT[]))"
        anchor = """CASE
            WHEN e.status = 'Completed' THEN COALESCE(e.completed_at, e.event_time, e.updated_at)
            WHEN e.status = 'No Show' THEN COALESCE(e.no_show_at, e.event_time, e.updated_at)
            WHEN e.status = 'Canceled' THEN COALESCE(e.recurrence_canceled_at, e.updated_at)
            WHEN e.rescheduled_at IS NOT NULL OR e.reschedule_count > 0 THEN COALESCE(e.rescheduled_at, e.updated_at)
            ELSE e.created_at
        END"""
        scope = _apply_scope_filters(
            pb, anchor, "('event:' || e.id)", date_from=date_from, date_to=date_to, cursor=cursor
        )
        lim_p = pb.add(limit + 1)
        rows = await self.db.fetch(
            f"""
            SELECT e.*,
                   creator_op.id AS creator_operator_id,
                   COALESCE(NULLIF(TRIM(COALESCE(creator_op.first_name, '') || ' ' || COALESCE(creator_op.last_name, '')), ''), creator_op.username) AS creator_name,
                   COALESCE(NULLIF(TRIM(COALESCE(assignee.first_name, '') || ' ' || COALESCE(assignee.last_name, '')), ''), assignee.username) AS assignee_name,
                   COALESCE(NULLIF(TRIM(COALESCE(booked.first_name, '') || ' ' || COALESCE(booked.last_name, '')), ''), booked.username) AS booked_name,
                   COALESCE(NULLIF(TRIM(COALESCE(completed.first_name, '') || ' ' || COALESCE(completed.last_name, '')), ''), completed.username) AS completed_name,
                   COALESCE(NULLIF(TRIM(COALESCE(conducted.first_name, '') || ' ' || COALESCE(conducted.last_name, '')), ''), conducted.username) AS conducted_name,
                   COALESCE(NULLIF(TRIM(COALESCE(noshow.first_name, '') || ' ' || COALESCE(noshow.last_name, '')), ''), noshow.username) AS noshow_name
            FROM events e
            LEFT JOIN LATERAL (
                SELECT o.id, o.first_name, o.last_name, o.username
                FROM operators o
                WHERE e.operator_id IS NOT NULL
                  AND (o.id = e.operator_id OR LOWER(o.username) = LOWER(e.operator_id))
                ORDER BY (o.id = e.operator_id) DESC NULLS LAST, o.created_at ASC
                LIMIT 1
            ) creator_op ON TRUE
            LEFT JOIN operators assignee ON assignee.id = e.assigned_operator_id
            LEFT JOIN operators booked ON booked.id = e.booked_by_operator_id
            LEFT JOIN operators completed ON completed.id = e.completed_by_operator_id
            LEFT JOIN operators conducted ON conducted.id = e.conducted_by_operator_id
            LEFT JOIN operators noshow ON noshow.id = e.no_show_by_operator_id
            WHERE e.organization_id = $1
              AND e.deleted_at IS NULL
              AND {contact_match}
              AND {visibility}
              {exclude_clause}
              {scope}
            ORDER BY ({anchor})::timestamptz DESC, e.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        event_rows = [dict(r) for r in rows]
        if not event_rows:
            return []
        event_ids = [r["id"] for r in event_rows]
        resched = await self.db.fetch(
            """
            SELECT h.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM event_reschedule_history h
            LEFT JOIN operators op ON op.id = h.rescheduled_by_operator_id
            WHERE h.event_id = ANY($1::TEXT[])
            ORDER BY h.created_at ASC
            """,
            event_ids,
        )
        assigns = await self.db.fetch(
            """
            SELECT h.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(COALESCE(prev.first_name, '') || ' ' || COALESCE(prev.last_name, '')), ''), prev.username) AS previous_name,
                   COALESCE(NULLIF(TRIM(COALESCE(new.first_name, '') || ' ' || COALESCE(new.last_name, '')), ''), new.username) AS new_name
            FROM event_assignment_history h
            LEFT JOIN operators op ON op.id = h.assigned_by_operator_id
            LEFT JOIN operators prev ON prev.id = h.previous_assignee_operator_id
            LEFT JOIN operators new ON new.id = h.new_assignee_operator_id
            WHERE h.event_id = ANY($1::TEXT[])
            ORDER BY h.assigned_at ASC
            """,
            event_ids,
        )
        resched_by: dict[str, list[dict[str, Any]]] = {}
        for h in resched:
            resched_by.setdefault(h["event_id"], []).append(dict(h))
        assigns_by: dict[str, list[dict[str, Any]]] = {}
        for h in assigns:
            assigns_by.setdefault(h["event_id"], []).append(dict(h))

        items: list[dict[str, Any]] = []
        for row in event_rows:
            purpose = row.get("event_purpose") or "follow_up"
            status = row.get("status") or "Pending"
            purpose_label = {
                "appointment": "Appointment",
                "callback": "Callback",
                "follow_up": "Follow-up",
            }.get(purpose, purpose.replace("_", " ").title())
            status_slug = str(status).lower().replace(" ", "_")
            if status == "Pending" and (row.get("rescheduled_at") or (row.get("reschedule_count") or 0) > 0):
                anchor_ts = row.get("rescheduled_at") or row.get("updated_at") or row.get("created_at")
                event_type = f"{purpose}_rescheduled"
                summary = f"{purpose_label} rescheduled to {row.get('event_time')}"
            else:
                anchor_ts = row.get("created_at")
                if status == "Completed":
                    anchor_ts = row.get("completed_at") or row.get("event_time") or row.get("updated_at")
                    event_type = f"{purpose}_completed"
                    summary = f"{purpose_label} completed"
                elif status == "No Show":
                    anchor_ts = row.get("no_show_at") or row.get("event_time") or row.get("updated_at")
                    event_type = f"{purpose}_no_show"
                    summary = f"{purpose_label} marked no-show"
                elif status == "Canceled":
                    anchor_ts = row.get("recurrence_canceled_at") or row.get("updated_at") or row.get("created_at")
                    event_type = f"{purpose}_canceled"
                    summary = f"{purpose_label} canceled"
                else:
                    event_type = f"{purpose}_scheduled"
                    summary = f"{purpose_label} scheduled for {row.get('event_time')}"
            creator_id = row.get("creator_operator_id")
            if status == "Completed":
                performed = _operator_ref(
                    row.get("conducted_by_operator_id") or row.get("assigned_operator_id") or creator_id,
                    row.get("conducted_name") or row.get("assignee_name") or row.get("creator_name"),
                )
                recorded = _operator_ref(row.get("completed_by_operator_id"), row.get("completed_name"))
            elif status == "No Show":
                performed = _operator_ref(
                    row.get("no_show_by_operator_id") or row.get("assigned_operator_id") or creator_id,
                    row.get("noshow_name") or row.get("assignee_name") or row.get("creator_name"),
                )
                recorded = performed
            else:
                performed = _operator_ref(
                    row.get("booked_by_operator_id") or row.get("assigned_operator_id") or creator_id,
                    row.get("booked_name") or row.get("assignee_name") or row.get("creator_name"),
                )
                recorded = performed
            related: list[dict[str, Any]] = []
            for h in resched_by.get(row["id"], []):
                actor = _operator_ref(h.get("rescheduled_by_operator_id"), h.get("actor_name"))
                related.append(
                    {
                        "event_id": f"event_reschedule:{h['id']}",
                        "event_type": "commitment_rescheduled",
                        "occurred_at": h.get("created_at"),
                        "recorded_at": h.get("created_at"),
                        "performed_by": actor,
                        "recorded_by": actor,
                        "summary": "Rescheduled to a new time",
                        "metadata": {
                            "previous_event_time": h.get("previous_event_time"),
                            "new_event_time": h.get("new_event_time"),
                            "reason": h.get("reason"),
                        },
                    }
                )
            for h in assigns_by.get(row["id"], []):
                actor = _operator_ref(h.get("assigned_by_operator_id"), h.get("actor_name"))
                related.append(
                    {
                        "event_id": f"event_assignment:{h['id']}",
                        "event_type": "commitment_reassigned",
                        "occurred_at": h.get("assigned_at"),
                        "recorded_at": h.get("assigned_at"),
                        "performed_by": actor,
                        "recorded_by": actor,
                        "summary": "Commitment assignee changed",
                        "metadata": {
                            "previous_assignee_operator_id": h.get("previous_assignee_operator_id"),
                            "new_assignee_operator_id": h.get("new_assignee_operator_id"),
                        },
                    }
                )
            context = {}
            if ctype == "lead":
                context["property"] = {
                    "lead_id": contact_id,
                }
            items.append(
                _event_item(
                    event_id=f"event:{row['id']}",
                    event_type=event_type,
                    category="commitments",
                    occurred_at=anchor_ts,
                    recorded_at=row.get("updated_at"),
                    summary=summary,
                    status=status,
                    source_entity="event",
                    source_record_id=row["id"],
                    performed_by=performed,
                    recorded_by=recorded,
                    context=context,
                    detail_href=f"/calendar?event={row['id']}&date={str(row.get('event_time') or '')[:10]}",
                    related_events=related,
                    metadata={
                        "purpose": purpose,
                        "scheduled_for": row.get("event_time"),
                        "assigned_operator_id": row.get("assigned_operator_id"),
                        "booked_by_operator_id": row.get("booked_by_operator_id"),
                        "assigned_by_operator_id": row.get("assigned_by_operator_id"),
                        "completed_by_operator_id": row.get("completed_by_operator_id"),
                        "reschedule_count": row.get("reschedule_count") or 0,
                        "completion_evidence_type": row.get("completion_evidence_type"),
                        "source_call_log_id": row.get("source_call_log_id"),
                        "recurrence_id": row.get("recurrence_id"),
                    },
                )
            )
        return items

    # ------------------------------------------------------------------
    # Callback obligations
    # ------------------------------------------------------------------
    async def _fetch_callback_obligations(
        self, ctx: dict[str, Any], ctype: str, contact_id: str
    ) -> list[dict[str, Any]]:
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        visibility = "TRUE"
        if not ctx["is_admin"]:
            team_p = pb.add(ctx["team_ids"])
            visibility = (
                f"(o.assigned_operator_id = ANY({team_p}::TEXT[]) "
                f"OR o.relationship_owner_id = ANY({team_p}::TEXT[]) "
                f"OR o.assigned_operator_id IS NULL)"
            )
        rows = await self.db.fetch(
            f"""
            SELECT o.*,
                   e.event_time AS scheduled_event_time, e.status AS scheduled_event_status,
                   COALESCE(NULLIF(TRIM(COALESCE(creator.first_name, '') || ' ' || COALESCE(creator.last_name, '')), ''), creator.username) AS creator_name,
                   COALESCE(NULLIF(TRIM(COALESCE(assignee.first_name, '') || ' ' || COALESCE(assignee.last_name, '')), ''), assignee.username) AS assignee_name,
                   COALESCE(NULLIF(TRIM(COALESCE(resolver.first_name, '') || ' ' || COALESCE(resolver.last_name, '')), ''), resolver.username) AS resolver_name,
                   COALESCE(NULLIF(TRIM(COALESCE(owner.first_name, '') || ' ' || COALESCE(owner.last_name, '')), ''), owner.username) AS owner_name
            FROM communication_obligations o
            LEFT JOIN events e ON e.id = o.scheduled_event_id
            LEFT JOIN operators creator ON creator.id = o.created_by_operator_id
            LEFT JOIN operators assignee ON assignee.id = o.assigned_operator_id
            LEFT JOIN operators resolver ON resolver.id = o.resolved_by_operator_id
            LEFT JOIN operators owner ON owner.id = o.relationship_owner_id
            WHERE o.organization_id = $1 AND o.kind = 'callback'
              AND o.contact_type = $2 AND o.contact_id = $3
              AND {visibility}
            ORDER BY o.created_at DESC
            """,
            *pb.values,
        )
        rows = [dict(r) for r in rows]
        if not rows:
            return []
        lifecycle = await self.db.fetch(
            """
            SELECT ev.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM communication_obligation_events ev
            LEFT JOIN operators op ON op.id = ev.actor_operator_id
            WHERE ev.obligation_id = ANY($1::TEXT[])
            ORDER BY ev.created_at ASC, ev.id ASC
            """,
            [r["id"] for r in rows],
        )
        by_obligation: dict[str, list[dict[str, Any]]] = {}
        for ev in lifecycle:
            by_obligation.setdefault(ev["obligation_id"], []).append(dict(ev))
        for row in rows:
            row["_lifecycle"] = by_obligation.get(row["id"], [])
        return rows

    def _callback_items(
        self,
        ctx: dict[str, Any],
        rows: list[dict[str, Any]],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        # Lifecycle events are grouped per obligation; merged rows are hidden
        # from top level (their audit lives on the target obligation).
        merged_targets = {r["merged_into_obligation_id"] for r in rows if r.get("merged_into_obligation_id")}
        items: list[dict[str, Any]] = []
        for row in rows:
            if row.get("merged_into_obligation_id"):
                continue
            state = row.get("state") or "needs_callback"
            if state == "resolved":
                occurred = row.get("resolved_at") or row.get("updated_at") or row.get("created_at")
                event_type = "callback_resolved"
                summary = "Callback resolved"
                status = "resolved"
            elif state == "dismissed":
                occurred = row.get("dismissed_at") or row.get("updated_at") or row.get("created_at")
                event_type = "callback_dismissed"
                summary = "Callback dismissed"
                status = "dismissed"
            elif state == "scheduled":
                occurred = row.get("updated_at") or row.get("created_at")
                event_type = "callback_scheduled"
                summary = f"Callback scheduled for {row.get('scheduled_for') or row.get('scheduled_event_time')}"
                status = "scheduled"
                # If the linked event was already held/canceled, reflect it.
                if row.get("scheduled_event_status") in ("Completed", "No Show", "Canceled"):
                    occurred = row.get("updated_at") or occurred
            else:
                occurred = row.get("updated_at") or row.get("created_at")
                event_type = "callback_requested"
                summary = "Callback needed"
                status = state
            item_dt = _parse_iso(occurred)
            if date_from and item_dt and item_dt < (_parse_iso(date_from) or item_dt):
                continue
            if date_to and item_dt and item_dt >= (_parse_iso(date_to) or item_dt):
                continue
            event_id = f"callback:{row['id']}"
            if cursor:
                cursor_dt = _parse_iso(cursor["o"]) or datetime.min.replace(tzinfo=timezone.utc)
                if item_dt and (item_dt > cursor_dt or (item_dt == cursor_dt and event_id >= cursor["i"])):
                    continue
            performed = _operator_ref(
                row.get("resolved_by_operator_id") or row.get("created_by_operator_id") or row.get("assigned_operator_id"),
                row.get("resolver_name") or row.get("creator_name") or row.get("assignee_name"),
            )
            recorded = _operator_ref(
                row.get("resolved_by_operator_id") or row.get("scheduled_by_operator_id") or row.get("created_by_operator_id"),
                row.get("resolver_name") or row.get("creator_name"),
            )
            related: list[dict[str, Any]] = []
            for ev in row.get("_lifecycle") or []:
                ev_actor = _operator_ref(ev.get("actor_operator_id"), ev.get("actor_name"))
                from_state = ev.get("from_state")
                to_state = ev.get("to_state")
                related.append(
                    {
                        "event_id": f"obligation_event:{ev['id']}",
                        "event_type": f"callback_obligation_{ev.get('event_type') or 'updated'}",
                        "occurred_at": ev.get("created_at"),
                        "recorded_at": ev.get("created_at"),
                        "performed_by": ev_actor,
                        "recorded_by": ev_actor,
                        "summary": (
                            f"Callback {_outcome_label(to_state)}"
                            if to_state
                            else f"Callback {str(ev.get('event_type') or 'updated').replace('_', ' ')}"
                        ),
                        "status": to_state or state,
                        "metadata": {
                            "event_type": ev.get("event_type"),
                            "from_state": from_state,
                            "to_state": to_state,
                            "reason": ev.get("reason"),
                            "source_type": ev.get("source_type"),
                            "source_id": ev.get("source_id"),
                        },
                    }
                )
            if row.get("scheduled_event_id"):
                related.append(
                    {
                        "event_id": f"callback_linked_event:{row['scheduled_event_id']}",
                        "event_type": "commitment_event_linked",
                        "occurred_at": row.get("scheduled_event_time"),
                        "summary": f"Calendar occurrence: {row.get('scheduled_event_status') or 'Pending'}",
                        "status": row.get("scheduled_event_status"),
                        "metadata": {
                            "event_id": row.get("scheduled_event_id"),
                            "scheduled_for": row.get("scheduled_event_time"),
                            "note": "Occurrence completion/cancellation does not resolve the callback obligation.",
                        },
                    }
                )
            items.append(
                _event_item(
                    event_id=event_id,
                    event_type=event_type,
                    category="commitments",
                    occurred_at=occurred,
                    recorded_at=row.get("updated_at"),
                    summary=summary,
                    status=status,
                    source_entity="communication_obligation",
                    source_record_id=row["id"],
                    performed_by=performed,
                    recorded_by=recorded,
                    detail_href=f"/calls?obligation={row['id']}",
                    related_events=related,
                    metadata={
                        "state": state,
                        "scheduled_for": row.get("scheduled_for") or row.get("scheduled_event_time"),
                        "scheduled_event_id": row.get("scheduled_event_id"),
                        "scheduled_event_status": row.get("scheduled_event_status"),
                        "assigned_operator_id": row.get("assigned_operator_id"),
                        "relationship_owner_id": row.get("relationship_owner_id"),
                        "resolution_channel": row.get("resolution_channel"),
                        "resolution_reason": row.get("resolution_reason"),
                        "dismissal_reason": row.get("dismissal_reason"),
                        "source_count": row.get("source_count"),
                        "attempt_count": row.get("attempt_count"),
                        "merged_from_count": sum(
                            1 for r in rows if r.get("merged_into_obligation_id") == row["id"]
                        ),
                    },
                )
            )
        return _merge_source_items(items, limit) if limit is not None else items

    # ------------------------------------------------------------------
    # Relationship, qualification, ownership, acquisition
    # ------------------------------------------------------------------
    async def _fetch_relationship(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "relationship" not in categories or ctype == "lead":
            return []
        items: list[dict[str, Any]] = []
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        scope = _apply_scope_filters(
            pb, "h.created_at", "('relationship_status:' || h.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim_p = pb.add(limit + 1)
        status_rows = await self.db.fetch(
            f"""
            SELECT h.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM relationship_status_history h
            LEFT JOIN operators op ON op.id = h.changed_by_operator_id
            WHERE h.entity_type = $2 AND h.entity_id = $3
              AND (h.organization_id = $1 OR h.organization_id IS NULL)
              {scope}
            ORDER BY (h.created_at)::timestamptz DESC, h.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        for raw in status_rows:
            row = dict(raw)
            actor = _operator_ref(row.get("changed_by_operator_id"), row.get("actor_name"))
            prev = row.get("previous_status")
            new = row.get("new_status")
            summary = f"Relationship status: {_outcome_label(prev)} to {_outcome_label(new)}" if prev else f"Relationship status set to {_outcome_label(new)}"
            items.append(
                _event_item(
                    event_id=f"relationship_status:{row['id']}",
                    event_type="relationship_status_changed",
                    category="relationship",
                    occurred_at=row.get("created_at"),
                    summary=summary,
                    source_entity="relationship_status_history",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    detail_href=self._contact_href(ctype, contact_id),
                    metadata={
                        "previous_status": prev,
                        "new_status": new,
                        "reason": row.get("reason"),
                        "notes": row.get("notes"),
                        "trigger_source": row.get("trigger_source"),
                        "previous_next_check_in_at": row.get("previous_next_check_in_at"),
                        "source_call_log_id": row.get("source_call_log_id"),
                        "provenance": "legacy" if row.get("trigger_source") == "legacy_backfill" else "recorded",
                    },
                    provenance="legacy" if row.get("trigger_source") == "legacy_backfill" else "recorded",
                )
            )
        if ctype == "buyer":
            pb2 = _Params([ctx["organization_id"], contact_id])
            scope2 = _apply_scope_filters(
                pb2, "h.created_at", "('buyer_qualification:' || h.id)",
                date_from=date_from, date_to=date_to, cursor=cursor,
            )
            lim2 = pb2.add(limit + 1)
            qual_rows = await self.db.fetch(
                f"""
                SELECT h.*, COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
                FROM buyer_qualification_history h
                LEFT JOIN operators op ON op.id = h.actor_operator_id
                WHERE h.organization_id = $1 AND h.buyer_id = $2
                  {scope2}
                ORDER BY (h.created_at)::timestamptz DESC, h.id DESC
                LIMIT {lim2}
                """,
                *pb2.values,
            )
            for raw in qual_rows:
                row = dict(raw)
                actor = _operator_ref(row.get("actor_operator_id"), row.get("actor_name"))
                action = row.get("action") or "profile_updated"
                summary = row.get("summary") or {
                    "profile_updated": "Buyer profile updated",
                    "qualification_updated": "Buyer qualification updated",
                    "verification_recorded": "Buyer verification recorded",
                }.get(action, "Buyer record updated")
                items.append(
                    _event_item(
                        event_id=f"buyer_qualification:{row['id']}",
                        event_type=action,
                        category="relationship",
                        occurred_at=row.get("created_at"),
                        summary=summary,
                        source_entity="buyer_qualification_history",
                        source_record_id=row["id"],
                        performed_by=actor,
                        recorded_by=actor,
                        detail_href=f"/buyers/{contact_id}",
                        metadata={
                            "action": action,
                            "note": row.get("note"),
                            "changes": self._safe_json(row.get("changes")),
                        },
                    )
                )
        return _merge_source_items(items, limit)

    async def _fetch_ownership(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "relationship" not in categories:
            return []
        items: list[dict[str, Any]] = []
        pb = _Params([ctx["organization_id"], ctype, contact_id])
        scope = _apply_scope_filters(
            pb, "h.created_at", "('ownership:' || h.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim_p = pb.add(limit + 1)
        rows = await self.db.fetch(
            f"""
            SELECT h.*,
                   COALESCE(NULLIF(TRIM(COALESCE(changer.first_name, '') || ' ' || COALESCE(changer.last_name, '')), ''), changer.username) AS changed_by_name,
                   COALESCE(NULLIF(TRIM(COALESCE(prev.first_name, '') || ' ' || COALESCE(prev.last_name, '')), ''), prev.username) AS previous_name,
                   COALESCE(NULLIF(TRIM(COALESCE(new.first_name, '') || ' ' || COALESCE(new.last_name, '')), ''), new.username) AS new_name
            FROM relationship_ownership_history h
            LEFT JOIN operators changer ON changer.id = h.changed_by_operator_id
            LEFT JOIN operators prev ON prev.id = h.previous_owner_operator_id
            LEFT JOIN operators new ON new.id = h.new_owner_operator_id
            WHERE h.entity_type = $2 AND h.entity_id = $3
              AND (h.organization_id = $1 OR h.organization_id IS NULL)
              {scope}
            ORDER BY (h.created_at)::timestamptz DESC, h.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        for raw in rows:
            row = dict(raw)
            action = row.get("action") or "assigned"
            actor = _operator_ref(row.get("changed_by_operator_id"), row.get("changed_by_name"))
            new_ref = _operator_ref(row.get("new_owner_operator_id"), row.get("new_name"))
            prev_ref = _operator_ref(row.get("previous_owner_operator_id"), row.get("previous_name"))
            if action == "removed":
                summary = "Contact returned / ownership removed"
            elif action == "reassigned":
                summary = "Contact reassigned"
            elif action == "auto_assigned":
                summary = "Contact auto-allocated"
            else:
                summary = "Contact allocated"
            items.append(
                _event_item(
                    event_id=f"ownership:{row['id']}",
                    event_type=f"ownership_{action}",
                    category="relationship",
                    occurred_at=row.get("created_at"),
                    summary=summary,
                    source_entity="relationship_ownership_history",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    detail_href=self._contact_href(ctype, contact_id),
                    metadata={
                        "action": action,
                        "previous_owner": prev_ref,
                        "new_owner": new_ref,
                        "trigger_source": row.get("trigger_source"),
                        "assignment_purpose": row.get("assignment_purpose"),
                        "reason": row.get("reason"),
                        "work_allocation_id": row.get("work_allocation_id"),
                    },
                )
            )
        # Acquisition events (contact creation provenance)
        pb2 = _Params([ctx["organization_id"], ctype, contact_id])
        scope2 = _apply_scope_filters(
            pb2, "COALESCE(a.acquired_at, a.created_at)", "('acquisition:' || a.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim2 = pb2.add(limit + 1)
        acq_rows = await self.db.fetch(
            f"""
            SELECT a.*,
                   COALESCE(NULLIF(TRIM(COALESCE(by_op.first_name, '') || ' ' || COALESCE(by_op.last_name, '')), ''), by_op.username) AS acquired_by_name,
                   COALESCE(NULLIF(TRIM(COALESCE(ref_op.first_name, '') || ' ' || COALESCE(ref_op.last_name, '')), ''), ref_op.username) AS referring_name
            FROM contact_acquisition_events a
            LEFT JOIN operators by_op ON by_op.id = a.acquired_by_operator_id
            LEFT JOIN operators ref_op ON ref_op.id = a.referring_operator_id
            WHERE a.entity_type = $2 AND a.entity_id = $3
              AND (a.organization_id = $1 OR a.organization_id IS NULL)
              {scope2}
            ORDER BY (COALESCE(a.acquired_at, a.created_at))::timestamptz DESC, a.id DESC
            LIMIT {lim2}
            """,
            *pb2.values,
        )
        for raw in acq_rows:
            row = dict(raw)
            actor = _operator_ref(row.get("acquired_by_operator_id"), row.get("acquired_by_name"))
            summary = f"Contact acquired via {row.get('acquisition_method') or 'unknown source'}"
            if row.get("acquisition_source"):
                summary += f" ({row['acquisition_source']})"
            items.append(
                _event_item(
                    event_id=f"acquisition:{row['id']}",
                    event_type="contact_acquired",
                    category="relationship",
                    occurred_at=row.get("acquired_at") or row.get("created_at"),
                    recorded_at=row.get("created_at"),
                    summary=summary,
                    source_entity="contact_acquisition_event",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    detail_href=self._contact_href(ctype, contact_id),
                    metadata={
                        "acquisition_method": row.get("acquisition_method"),
                        "acquisition_source": row.get("acquisition_source"),
                        "referring_external": row.get("referring_external"),
                        "referring_operator_id": row.get("referring_operator_id"),
                    },
                )
            )
        return _merge_source_items(items, limit)

    def _safe_json(self, value: Any) -> Any:
        if not value:
            return None
        if isinstance(value, (dict, list)):
            return value
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, (dict, list)) else None
        except (TypeError, ValueError):
            return None

    # ------------------------------------------------------------------
    # Property / acquisition contract sources (leads, plus agent listings)
    # ------------------------------------------------------------------
    async def _fetch_property(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact: dict[str, Any],
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "property" not in categories:
            return []
        if ctype == "buyer":
            return []
        if ctype == "agent" and not ctx["prospect_access"]:
            return []
        contact_id = contact["id"]
        items: list[dict[str, Any]] = []
        # Lead milestones (only the lead contact itself or associated listings).
        pb = _Params([ctx["organization_id"], contact_id])
        lead_filter = "(l.id = $2)" if ctype == "lead" else "(l.agent_id = $2)"
        milestone_parts = []
        for slug, col in (
            ("draft_sent", "l.draft_sent_at"),
            ("offer_submitted", "l.offer_submitted_at"),
            ("verbal_offer_given", "l.verbal_offer_given_at"),
            ("contract_signed", "l.contract_signed_at"),
        ):
            milestone_parts.append(
                f"SELECT 'lead_milestone:{slug}:' || l.id AS event_id, {col} AS occurred_at, "
                f"'{slug}' AS milestone, l.id AS lead_id, l.address AS address, l.city AS city, l.state AS state "
                f"FROM leads l WHERE l.organization_id = $1 AND {lead_filter} AND l.deleted_at IS NULL AND {col} IS NOT NULL"
            )
        union_sql = " UNION ALL ".join(milestone_parts)
        scope_m = _apply_scope_filters(
            pb, "m.occurred_at", "m.event_id", date_from=date_from, date_to=date_to, cursor=cursor
        )
        lim_m = pb.add(limit + 1)
        milestone_rows = await self.db.fetch(
            f"SELECT * FROM ({union_sql}) m WHERE 1=1 {scope_m} ORDER BY (m.occurred_at)::timestamptz DESC, m.event_id DESC LIMIT {lim_m}",
            *pb.values,
        )
        labels = {
            "draft_sent": "Offer draft sent",
            "offer_submitted": "Offer submitted",
            "verbal_offer_given": "Verbal offer given",
            "contract_signed": "Acquisition contract signed",
        }
        lead_addresses: dict[str, dict[str, Any]] = {}
        for raw in milestone_rows:
            row = dict(raw)
            lid = row["lead_id"]
            lead_addresses[lid] = {"lead_id": lid, "address": row.get("address"), "city": row.get("city"), "state": row.get("state")}
            context = {"property": lead_addresses[lid]}
            if row["milestone"] == "contract_signed":
                context["deal"] = {"lead_id": lid}
            performed = None
            if row["milestone"] == "verbal_offer_given" and ctype == "lead" and contact.get("verbal_offer_given_by"):
                performed = _operator_ref(contact.get("verbal_offer_given_by"), None)
            items.append(
                _event_item(
                    event_id=f"{row['event_id']}",
                    event_type=f"lead_{row['milestone']}",
                    category="property",
                    occurred_at=row.get("occurred_at"),
                    summary=labels.get(row["milestone"], "Lead milestone") + f": {row.get('address') or 'Property'}",
                    source_entity="lead",
                    source_record_id=lid,
                    performed_by=performed,
                    context=context,
                    detail_href=f"/leads/{lid}",
                    metadata={"milestone": row["milestone"]},
                )
            )

        # Lead stage history.
        pb2 = _Params([ctx["organization_id"], contact_id])
        lead_filter2 = "(l.id = $2)" if ctype == "lead" else "(l.agent_id = $2)"
        scope2 = _apply_scope_filters(
            pb2, "h.changed_at", "('lead_stage:' || h.id)", date_from=date_from, date_to=date_to, cursor=cursor
        )
        lim2 = pb2.add(limit + 1)
        stage_rows = await self.db.fetch(
            f"""
            SELECT h.*, l.address, l.city, l.state,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS operator_name
            FROM lead_stage_history h
            JOIN leads l ON l.id = h.lead_id
            LEFT JOIN LATERAL (
                SELECT o.id, o.first_name, o.last_name, o.username
                FROM operators o
                WHERE LOWER(o.username) = LOWER(COALESCE(h.operator_id, ''))
                ORDER BY (o.organization_id = l.organization_id) DESC NULLS LAST, o.created_at ASC
                LIMIT 1
            ) op ON TRUE
            WHERE l.organization_id = $1 AND {lead_filter2} AND l.deleted_at IS NULL
              AND NOT (
                (h.to_stage = 'Draft Sent' AND l.draft_sent_at IS NOT NULL)
                OR (h.to_stage = 'Offer Submitted' AND l.offer_submitted_at IS NOT NULL)
                OR (h.to_stage = 'Under Contract' AND l.contract_signed_at IS NOT NULL)
              )
              {scope2}
            ORDER BY (h.changed_at)::timestamptz DESC, h.id DESC
            LIMIT {lim2}
            """,
            *pb2.values,
        )
        for raw in stage_rows:
            row = dict(raw)
            lid = row["lead_id"]
            lead_addresses.setdefault(lid, {"lead_id": lid, "address": row.get("address"), "city": row.get("city"), "state": row.get("state")})
            legacy_actor = bool(row.get("operator_id") and not row.get("operator_name"))
            actor = _operator_ref(row.get("operator_id") if row.get("operator_name") else None, row.get("operator_name"))
            if actor is None and row.get("operator_id"):
                actor = _operator_ref(None, str(row.get("operator_id")), legacy=True)
            prev = row.get("from_stage")
            new = row.get("to_stage")
            summary = f"Property stage: {prev} to {new}" if prev else f"Entered stage {new}"
            items.append(
                _event_item(
                    event_id=f"lead_stage:{row['id']}",
                    event_type="lead_stage_changed",
                    category="property",
                    occurred_at=row.get("changed_at"),
                    summary=summary,
                    source_entity="lead_stage_history",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    context={"property": lead_addresses[lid]},
                    detail_href=f"/leads/{lid}",
                    metadata={
                        "from_stage": prev,
                        "to_stage": new,
                        "legacy_operator_username": row.get("operator_id") if legacy_actor else None,
                    },
                    provenance="legacy" if legacy_actor else "recorded",
                )
            )

        # Document milestones.
        pb3 = _Params([ctx["organization_id"], contact_id])
        lead_filter3 = "(l.id = $2)" if ctype == "lead" else "(l.agent_id = $2)"
        scope3 = _apply_scope_filters(
            pb3, "ev.created_at", "('document_event:' || ev.id)", date_from=date_from, date_to=date_to, cursor=cursor
        )
        lim3 = pb3.add(limit + 1)
        doc_rows = await self.db.fetch(
            f"""
            SELECT ev.*, d.title, d.kind AS document_kind, d.lead_id, d.status AS document_status,
                   l.address, l.city, l.state,
                   COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS actor_name
            FROM document_events ev
            JOIN documents d ON d.id = ev.document_id
            JOIN leads l ON l.id = d.lead_id
            LEFT JOIN LATERAL (
                SELECT o.id, o.first_name, o.last_name, o.username
                FROM operators o
                WHERE o.organization_id = l.organization_id
                  AND ev.actor IS NOT NULL
                  AND (o.id = ev.actor OR LOWER(o.username) = LOWER(ev.actor))
                ORDER BY (o.id = ev.actor) DESC NULLS LAST, o.created_at ASC
                LIMIT 1
            ) op ON TRUE
            WHERE l.organization_id = $1
              AND {lead_filter3}
              AND l.deleted_at IS NULL
              AND d.deleted_at IS NULL
              AND (d.organization_id = $1 OR d.organization_id IS NULL)
              AND ev.event_type <> 'webhook'
              AND NOT (ev.event_type = 'draft_sent' AND l.draft_sent_at IS NOT NULL)
              AND NOT (ev.event_type = 'signed' AND l.contract_signed_at IS NOT NULL)
              {scope3}
            ORDER BY (ev.created_at)::timestamptz DESC, ev.id DESC
            LIMIT {lim3}
            """,
            *pb3.values,
        )
        for raw in doc_rows:
            row = dict(raw)
            lid = row["lead_id"]
            lead_addresses.setdefault(lid, {"lead_id": lid, "address": row.get("address"), "city": row.get("city"), "state": row.get("state")})
            actor = _operator_ref(row.get("actor") if row.get("actor_name") else None, row.get("actor_name"))
            unlabeled_actor = row.get("actor") if not row.get("actor_name") else None
            ev_type = row.get("event_type")
            items.append(
                _event_item(
                    event_id=f"document_event:{row['id']}",
                    event_type=f"document_{ev_type}",
                    category="property",
                    occurred_at=row.get("created_at"),
                    summary=f"{EVENT_TYPE_LABELS.get(ev_type, 'Document event')}: {row.get('title') or 'Document'}",
                    source_entity="document_event",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    context={"property": lead_addresses[lid]},
                    detail_href="/documents",
                    metadata={
                        "document_id": row.get("document_id"),
                        "document_title": row.get("title"),
                        "document_kind": row.get("document_kind"),
                        "document_status": row.get("document_status"),
                        "event_type": ev_type,
                        "actor_label": unlabeled_actor,
                    },
                    provenance="legacy" if unlabeled_actor else "recorded",
                )
            )
        return _merge_source_items(items, limit)

    # ------------------------------------------------------------------ Phase 5C handoffs
    async def _fetch_handoffs(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "property" not in categories and "relationship" not in categories:
            return []
        if ctype == "buyer":
            return []
        if ctype == "agent" and not ctx["prospect_access"]:
            return []
        pb = _Params([ctx["organization_id"], contact_id])
        contact_filter = "(l.id = $2)" if ctype == "lead" else "(l.agent_id = $2)"
        scope = _apply_scope_filters(
            pb,
            "ev.created_at",
            "('handoff_event:' || ev.id)",
            date_from=date_from,
            date_to=date_to,
            cursor=cursor,
        )
        lim_p = pb.add(limit + 1)
        rows = await self.db.fetch(
            f"""
            SELECT ev.*, h.from_operator_id, h.to_operator_id, h.appointment_id,
                   h.transfer_relationship, h.manager_assignment,
                   l.address, l.city, l.state, l.kanban_stage, l.agent_id,
                   COALESCE(NULLIF(TRIM(COALESCE(actor.first_name, '') || ' ' || COALESCE(actor.last_name, '')), ''), actor.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(COALESCE(fop.first_name, '') || ' ' || COALESCE(fop.last_name, '')), ''), fop.username) AS from_name,
                   COALESCE(NULLIF(TRIM(COALESCE(top.first_name, '') || ' ' || COALESCE(top.last_name, '')), ''), top.username) AS to_name
            FROM opportunity_handoff_events ev
            JOIN opportunity_handoffs h ON h.id = ev.handoff_id
            JOIN leads l ON l.id = h.lead_id
            LEFT JOIN operators actor ON actor.id = ev.actor_operator_id
            LEFT JOIN operators fop ON fop.id = h.from_operator_id
            LEFT JOIN operators top ON top.id = h.to_operator_id
            WHERE l.organization_id = $1 AND l.deleted_at IS NULL
              AND {contact_filter}
              {scope}
            ORDER BY (ev.created_at)::timestamptz DESC, ev.id DESC
            LIMIT {lim_p}
            """,
            *pb.values,
        )
        labels = {
            "created": "Opportunity handoff initiated",
            "accepted": "Opportunity handoff accepted",
            "declined": "Opportunity handoff declined",
            "withdrawn": "Opportunity handoff withdrawn",
            "returned": "Opportunity handoff returned",
            "reassigned": "Opportunity handoff reassigned",
        }
        items: list[dict[str, Any]] = []
        for raw in rows:
            row = dict(raw)
            actor = _operator_ref(row.get("actor_operator_id"), row.get("actor_name"))
            from_ref = _operator_ref(row.get("from_operator_id"), row.get("from_name"))
            to_ref = _operator_ref(row.get("to_operator_id"), row.get("to_name"))
            summary = labels.get(row.get("event_type"), "Opportunity handoff updated")
            if row.get("reason"):
                summary += f": {row['reason']}"
            items.append(
                _event_item(
                    event_id=f"handoff_event:{row['id']}",
                    event_type=f"handoff_{row.get('event_type') or 'updated'}",
                    category="property",
                    occurred_at=row.get("created_at"),
                    summary=summary,
                    source_entity="opportunity_handoff_event",
                    source_record_id=row["id"],
                    performed_by=actor,
                    recorded_by=actor,
                    status=row.get("to_status"),
                    context={
                        "property": {
                            "lead_id": row.get("lead_id"),
                            "address": row.get("address"),
                            "city": row.get("city"),
                            "state": row.get("state"),
                        }
                    },
                    detail_href=f"/leads/{row.get('lead_id')}",
                    metadata={
                        "handoff_id": row.get("handoff_id"),
                        "lead_id": row.get("lead_id"),
                        "event_type": row.get("event_type"),
                        "from_status": row.get("from_status"),
                        "to_status": row.get("to_status"),
                        "from_operator": from_ref,
                        "to_operator": to_ref,
                        "reason": row.get("reason"),
                        "appointment_id": row.get("appointment_id"),
                        "transfer_relationship": bool(row.get("transfer_relationship")),
                        "manager_assignment": bool(row.get("manager_assignment")),
                    },
                )
            )
        return _merge_source_items(items, limit)

    # ------------------------------------------------------------------
    # Deals (authorized through canonical DealPermission batch context)
    # ------------------------------------------------------------------
    async def _fetch_deals(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact: dict[str, Any],
        current_user: dict[str, Any],
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "deal" not in categories or not phase4_enabled() or ctx["is_training"]:
            return []
        if not (ctx["prospect_access"] or ctx["buyer_access"]):
            return []
        if ctype == "agent" and not ctx["prospect_access"]:
            return []
        org = ctx["organization_id"]
        pb = _Params([org, contact["id"]])
        if ctype == "lead":
            deal_cond = "d.lead_id = $2"
        elif ctype == "buyer":
            deal_cond = (
                "(d.assignment_buyer_id = $2 OR EXISTS ("
                "SELECT 1 FROM deal_buyer_engagements e WHERE e.deal_id = d.id AND e.buyer_id = $2))"
            )
        else:
            deal_cond = "l.agent_id = $2 AND l.deleted_at IS NULL"
        deal_rows = await self.db.fetch(
            f"""
            SELECT d.id AS deal_id, d.lead_id, d.stage, d.created_by_operator_id,
                   d.updated_by_operator_id, d.closing_coordinator_operator_id,
                   d.assignment_buyer_id,
                   l.address AS lead_address, l.city AS lead_city, l.state AS lead_state,
                   l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner_sql('l')} AS effective_acquisition_owner_id,
                   b.assigned_representative_id AS assignment_buyer_owner_id
            FROM deals d
            JOIN leads l ON l.id = d.lead_id AND l.organization_id = d.organization_id
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id AND b.organization_id = d.organization_id
            WHERE d.organization_id = $1 AND {deal_cond}
            """,
            *pb.values,
        )
        deals = [dict(r) for r in deal_rows]
        if not deals:
            return []
        deal_ids = [d["deal_id"] for d in deals]
        lead_ids = list({d["lead_id"] for d in deals})
        # Set-based involvement context matching deals/service._deal_context.
        contrib_rows = await self.db.fetch(
            """
            SELECT DISTINCT operator_id, lead_id, entity_type, entity_id
            FROM relationship_contributions
            WHERE organization_id = $1
              AND (lead_id = ANY($2::TEXT[]) OR (entity_type = 'deal' AND entity_id = ANY($3::TEXT[])))
            """,
            org, lead_ids, deal_ids,
        )
        contributors_by_lead: dict[str, set[str]] = {}
        contributors_by_deal: dict[str, set[str]] = {}
        for r in contrib_rows:
            op_id = r.get("operator_id")
            if not op_id:
                continue
            if r.get("lead_id") in lead_ids:
                contributors_by_lead.setdefault(r["lead_id"], set()).add(op_id)
            if r.get("entity_type") == "deal" and r.get("entity_id") in deal_ids:
                contributors_by_deal.setdefault(r["entity_id"], set()).add(op_id)
        eng_rows = await self.db.fetch(
            """
            SELECT DISTINCT deal_id, created_by_operator_id AS op
            FROM deal_buyer_engagements
            WHERE deal_id = ANY($1::TEXT[]) AND created_by_operator_id IS NOT NULL
            UNION
            SELECT DISTINCT deal_id, updated_by_operator_id AS op
            FROM deal_buyer_engagements
            WHERE deal_id = ANY($1::TEXT[]) AND updated_by_operator_id IS NOT NULL
            """,
            deal_ids,
        )
        engagement_by_deal: dict[str, set[str]] = {}
        for r in eng_rows:
            if r.get("op"):
                engagement_by_deal.setdefault(r["deal_id"], set()).add(r["op"])
        perf_rows = await self.db.fetch(
            """
            SELECT DISTINCT deal_id, COALESCE(performed_by_operator_id, actor_operator_id) AS op
            FROM deal_events
            WHERE deal_id = ANY($1::TEXT[])
              AND event_type IN ('assignment_signed', 'closed')
              AND COALESCE(performed_by_operator_id, actor_operator_id) IS NOT NULL
            """,
            deal_ids,
        )
        performer_by_deal: dict[str, set[str]] = {}
        for r in perf_rows:
            if r.get("op"):
                performer_by_deal.setdefault(r["deal_id"], set()).add(r["op"])

        resp_rows = await self.db.fetch(
            """
            SELECT deal_id, department, operator_id
            FROM deal_responsibilities
            WHERE deal_id = ANY($1::TEXT[]) AND operator_id IS NOT NULL
            """,
            deal_ids,
        )
        disposition_owner_by_deal: dict[str, str] = {}
        tc_owner_by_deal: dict[str, str] = {}
        for r in resp_rows:
            if r["department"] == "dispositions":
                disposition_owner_by_deal[r["deal_id"]] = r["operator_id"]
            elif r["department"] == "transaction_coordination":
                tc_owner_by_deal[r["deal_id"]] = r["operator_id"]
        collab_rows = await self.db.fetch(
            """
            SELECT deal_id, operator_id
            FROM deal_collaborators
            WHERE deal_id = ANY($1::TEXT[]) AND removed_at IS NULL
              AND operator_id IS NOT NULL
            """,
            deal_ids,
        )
        collaborators_by_deal: dict[str, set[str]] = {}
        for r in collab_rows:
            collaborators_by_deal.setdefault(r["deal_id"], set()).add(r["operator_id"])
        if phase5e_enabled() and phase5d_enabled():
            task_owner_expr = effective_task_owner_sql("t", "l", "a", "ddr", "tdr")
            task_resp_rows = await self.db.fetch(
                f"""
                SELECT t.deal_id, ({task_owner_expr}) AS responsible_operator_id
                FROM deal_tasks t
                JOIN leads l
                  ON l.id = t.lead_id AND l.organization_id = t.organization_id
                 AND l.deleted_at IS NULL
                WHERE t.deal_id = ANY($1::TEXT[])
                  AND ({task_owner_expr}) IS NOT NULL
                """,
                deal_ids,
            )
        else:
            task_resp_rows = await self.db.fetch(
                """
                SELECT deal_id, responsible_operator_id
                FROM deal_tasks
                WHERE deal_id = ANY($1::TEXT[]) AND responsible_operator_id IS NOT NULL
                """,
                deal_ids,
            )
        task_resp_by_deal: dict[str, set[str]] = {}
        for r in task_resp_rows:
            task_resp_by_deal.setdefault(r["deal_id"], set()).add(r["responsible_operator_id"])

        scope = await resolve_deal_scope(self.db, current_user)
        authorized: dict[str, dict[str, Any]] = {}
        for d in deals:
            context = {
                "lead_owner_id": d.get("lead_owner_id"),
                "lead_opportunity_owner_id": d.get("lead_opportunity_owner_id"),
                "effective_acquisition_owner_id": d.get("effective_acquisition_owner_id"),
                "created_by_operator_id": d.get("created_by_operator_id"),
                "updated_by_operator_id": d.get("updated_by_operator_id"),
                "closing_coordinator_operator_id": d.get("closing_coordinator_operator_id"),
                "assignment_buyer_owner_id": d.get("assignment_buyer_owner_id"),
                "disposition_owner_id": disposition_owner_by_deal.get(d["deal_id"]),
                "tc_owner_id": tc_owner_by_deal.get(d["deal_id"]),
                "collaborator_ids": sorted(collaborators_by_deal.get(d["deal_id"], set())),
                "task_responsible_ids": sorted(task_resp_by_deal.get(d["deal_id"], set())),
                "contributor_ids": sorted(
                    contributors_by_lead.get(d["lead_id"], set())
                    | contributors_by_deal.get(d["deal_id"], set())
                ),
                "engagement_creator_ids": sorted(engagement_by_deal.get(d["deal_id"], set())),
                "assignment_performer_ids": sorted(performer_by_deal.get(d["deal_id"], set())),
            }
            perms = permissions_for_scope(scope, context)
            if perms.can_read:
                authorized[d["deal_id"]] = {"deal": d, "perms": perms}
        if not authorized:
            return []

        pb2 = _Params([org, list(authorized.keys())])
        scope_clause = _apply_scope_filters(
            pb2, "COALESCE(de.occurred_at, de.created_at)", "('deal_event:' || de.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        buyer_detail_deal_ids = [
            did for did, info in authorized.items()
            if info["perms"].can_view_buyer_details
        ]
        buyer_p = pb2.add(buyer_detail_deal_ids)
        lim_p = pb2.add(limit + 1)
        event_rows = await self.db.fetch(
            f"""
            SELECT de.*,
                   COALESCE(NULLIF(TRIM(COALESCE(actor.first_name, '') || ' ' || COALESCE(actor.last_name, '')), ''), actor.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(COALESCE(perf.first_name, '') || ' ' || COALESCE(perf.last_name, '')), ''), perf.username) AS performed_name
            FROM deal_events de
            LEFT JOIN operators actor ON actor.id = de.actor_operator_id
            LEFT JOIN operators perf ON perf.id = de.performed_by_operator_id
            WHERE de.organization_id = $1 AND de.deal_id = ANY($2::TEXT[])
              AND de.event_type NOT LIKE 'task_%'
              AND (de.event_type <> 'email_reply_recorded' OR de.deal_id = ANY({buyer_p}::TEXT[]))
              {scope_clause}
            ORDER BY (COALESCE(de.occurred_at, de.created_at))::timestamptz DESC, de.id DESC
            LIMIT {lim_p}
            """,
            *pb2.values,
        )
        items: list[dict[str, Any]] = []
        for raw in event_rows:
            ev = dict(raw)
            info = authorized.get(ev.get("deal_id"))
            if not info:
                continue
            deal = info["deal"]
            perms = info["perms"]
            can_financial = bool(perms.can_view_disposition_financials)
            can_buyer = bool(perms.can_view_buyer_details)
            ev_type = ev.get("event_type") or "updated"
            if ev_type in ("buyer_engagement_created", "buyer_engagement_updated") and not can_buyer:
                summary = "Deal buyer activity recorded"
            elif ev_type == "stage_changed":
                summary = (
                    f"Deal stage: {_outcome_label(ev.get('from_stage'))} "
                    f"to {_outcome_label(ev.get('to_stage'))}"
                )
            else:
                summary = DEAL_EVENT_LABELS.get(ev_type, "Deal updated")
            if ev_type == "correction":
                summary = "Deal record corrected"
            perf_id = ev.get("performed_by_operator_id") or ev.get("actor_operator_id")
            actor_id = ev.get("actor_operator_id")
            performer = _operator_ref(
                perf_id,
                ev.get("performed_name") if ev.get("performed_by_operator_id") else ev.get("actor_name"),
            ) if perf_id else None
            recorder = _operator_ref(actor_id, ev.get("actor_name")) if actor_id else None
            context = {
                "property": {
                    "lead_id": deal.get("lead_id"),
                    "address": deal.get("lead_address"),
                    "city": deal.get("lead_city"),
                    "state": deal.get("lead_state"),
                },
                "deal": {"deal_id": deal.get("deal_id"), "stage": deal.get("stage")},
            }
            metadata: dict[str, Any] = {
                "deal_id": deal.get("deal_id"),
                "lead_id": deal.get("lead_id"),
                "event_type": ev_type,
                "from_stage": ev.get("from_stage"),
                "to_stage": ev.get("to_stage"),
                "actor_operator_id": actor_id,
                "performed_by_operator_id": ev.get("performed_by_operator_id"),
            }
            if can_buyer and ev.get("buyer_id"):
                metadata["buyer_id"] = ev.get("buyer_id")
            if can_financial:
                if ev.get("notes"):
                    metadata["notes"] = ev.get("notes")
                if ev.get("correction_reason"):
                    metadata["correction_reason"] = ev.get("correction_reason")
            items.append(
                _event_item(
                    event_id=f"deal_event:{ev['id']}",
                    event_type=f"deal_{ev_type}",
                    category="deal",
                    occurred_at=ev.get("occurred_at") or ev.get("created_at"),
                    recorded_at=ev.get("created_at"),
                    summary=summary,
                    status=deal.get("stage"),
                    source_entity="deal_event",
                    source_record_id=ev["id"],
                    performed_by=performer,
                    recorded_by=recorder,
                    context=context,
                    detail_href=f"/deals?lead={deal.get('lead_id')}",
                    metadata=metadata,
                )
            )

        # Canonical structured transaction task events (Phase 5D.5).
        pb_t = _Params([org, list(authorized.keys())])
        task_scope = _apply_scope_filters(
            pb_t, "te.created_at", "('deal_task_event:' || te.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim_t = pb_t.add(limit + 1)
        task_event_rows = await self.db.fetch(
            f"""
            SELECT te.*, t.title AS task_title, t.task_type AS task_type,
                   t.responsible_department AS responsible_department,
                   COALESCE(NULLIF(TRIM(COALESCE(actor.first_name, '') || ' ' || COALESCE(actor.last_name, '')), ''), actor.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(COALESCE(perf.first_name, '') || ' ' || COALESCE(perf.last_name, '')), ''), perf.username) AS performer_name
            FROM deal_task_events te
            JOIN deal_tasks t ON t.id = te.task_id
            LEFT JOIN operators actor ON actor.id = te.actor_operator_id
            LEFT JOIN operators perf ON perf.id = NULLIF((te.metadata_json::jsonb ->> 'performed_by_operator_id'), '')
            WHERE te.organization_id = $1 AND te.deal_id = ANY($2::TEXT[])
              {task_scope}
            ORDER BY te.created_at::timestamptz DESC, te.id DESC
            LIMIT {lim_t}
            """,
            *pb_t.values,
        )
        for raw in task_event_rows:
            te = dict(raw)
            info = authorized.get(te.get("deal_id"))
            if not info:
                continue
            deal = info["deal"]
            perms = info["perms"]
            try:
                meta = json.loads(te.get("metadata_json") or "{}")
            except Exception:
                meta = {}
            performer_id = meta.get("performed_by_operator_id")
            actor_id = te.get("actor_operator_id")
            performer = _operator_ref(
                performer_id,
                te.get("performer_name") if performer_id else te.get("actor_name"),
            ) if performer_id else None
            recorder = _operator_ref(actor_id, te.get("actor_name")) if actor_id else None
            title = te.get("task_title") or "Transaction task"
            ev_type = te.get("event_type") or "updated"
            summary = f"Task {ev_type}: {title}"
            if te.get("from_status") and te.get("to_status") and te["from_status"] != te["to_status"]:
                summary = f"Task {title}: {te['from_status']} to {te['to_status']}"
            context = {
                "property": {
                    "lead_id": deal.get("lead_id"),
                    "address": deal.get("lead_address"),
                    "city": deal.get("lead_city"),
                    "state": deal.get("lead_state"),
                },
                "deal": {"deal_id": deal.get("deal_id"), "stage": deal.get("stage")},
            }
            metadata: dict[str, Any] = {
                "deal_id": deal.get("deal_id"),
                "task_id": te.get("task_id"),
                "task_type": te.get("task_type"),
                "responsible_department": te.get("responsible_department"),
                "event_type": ev_type,
                "from_status": te.get("from_status"),
                "to_status": te.get("to_status"),
                "actor_operator_id": actor_id,
                "performed_by_operator_id": performer_id,
            }
            if perms.can_view_disposition_financials:
                if te.get("reason"):
                    metadata["reason"] = te.get("reason")
                if meta.get("completion_evidence"):
                    metadata["completion_evidence"] = meta.get("completion_evidence")
            task_evidence: dict[str, Any] = {"task_id": te.get("task_id")}
            if perms.can_view_disposition_financials and meta.get("completion_evidence"):
                task_evidence["completion_evidence"] = meta.get("completion_evidence")
            items.append(_event_item(
                event_id=f"deal_task_event:{te['id']}",
                event_type=f"deal_task_{ev_type}",
                category="deal",
                occurred_at=te.get("created_at"),
                summary=summary,
                status=deal.get("stage"),
                source_entity="deal_task_event",
                source_record_id=te["id"],
                performed_by=performer,
                recorded_by=recorder,
                context=context,
                detail_href=f"/leads/{deal.get('lead_id')}?deal={deal.get('deal_id')}&task={te.get('task_id')}",
                metadata=metadata,
                evidence=task_evidence,
            ))

        # Canonical departmental handoff lifecycle events (Phase 5D.1/5D.2).
        pb_h = _Params([org, list(authorized.keys())])
        handoff_scope = _apply_scope_filters(
            pb_h, "he.created_at", "('deal_handoff_event:' || he.id)",
            date_from=date_from, date_to=date_to, cursor=cursor,
        )
        lim_h = pb_h.add(limit + 1)
        handoff_event_rows = await self.db.fetch(
            f"""
            SELECT he.*,
                   COALESCE(NULLIF(TRIM(COALESCE(actor.first_name, '') || ' ' || COALESCE(actor.last_name, '')), ''), actor.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(COALESCE(fop.first_name, '') || ' ' || COALESCE(fop.last_name, '')), ''), fop.username) AS from_name,
                   COALESCE(NULLIF(TRIM(COALESCE(top.first_name, '') || ' ' || COALESCE(top.last_name, '')), ''), top.username) AS to_name
            FROM deal_handoff_events he
            LEFT JOIN operators actor ON actor.id = he.actor_operator_id
            LEFT JOIN operators fop ON fop.id = he.from_operator_id
            LEFT JOIN operators top ON top.id = he.to_operator_id
            WHERE he.organization_id = $1 AND he.deal_id = ANY($2::TEXT[])
              {handoff_scope}
            ORDER BY he.created_at::timestamptz DESC, he.id DESC
            LIMIT {lim_h}
            """,
            *pb_h.values,
        )
        for raw in handoff_event_rows:
            he = dict(raw)
            info = authorized.get(he.get("deal_id"))
            if not info:
                continue
            deal = info["deal"]
            ev_type = he.get("event_type") or "updated"
            context = {
                "property": {
                    "lead_id": deal.get("lead_id"),
                    "address": deal.get("lead_address"),
                    "city": deal.get("lead_city"),
                    "state": deal.get("lead_state"),
                },
                "deal": {"deal_id": deal.get("deal_id"), "stage": deal.get("stage")},
            }
            items.append(_event_item(
                event_id=f"deal_handoff_event:{he['id']}",
                event_type=f"deal_handoff_{ev_type}",
                category="deal",
                occurred_at=he.get("created_at"),
                summary=f"Departmental handoff {ev_type}",
                status=deal.get("stage"),
                source_entity="deal_handoff_event",
                source_record_id=he["id"],
                performed_by=_operator_ref(he.get("actor_operator_id"), he.get("actor_name")) if he.get("actor_operator_id") else None,
                recorded_by=_operator_ref(he.get("actor_operator_id"), he.get("actor_name")) if he.get("actor_operator_id") else None,
                context=context,
                detail_href=f"/leads/{deal.get('lead_id')}?dealHandoff={he.get('handoff_id')}",
                metadata={
                    "deal_id": deal.get("deal_id"),
                    "handoff_id": he.get("handoff_id"),
                    "event_type": ev_type,
                    "from_status": he.get("from_status"),
                    "to_status": he.get("to_status"),
                    "from_operator": _operator_ref(he.get("from_operator_id"), he.get("from_name")) if he.get("from_operator_id") else None,
                    "to_operator": _operator_ref(he.get("to_operator_id"), he.get("to_name")) if he.get("to_operator_id") else None,
                    "reason": he.get("reason"),
                },
            ))

        seen_ids: set[str] = set()
        merged: list[dict[str, Any]] = []
        for item in sorted(
            items,
            key=lambda it: (str(it.get("occurred_at") or ""), str(it.get("event_id") or "")),
            reverse=True,
        ):
            if item.get("event_id") in seen_ids:
                continue
            seen_ids.add(item["event_id"])
            merged.append(item)
        return merged[: limit + 1]

    # ------------------------------------------------------------------
    # Bulk communication recipient summaries
    # ------------------------------------------------------------------
    async def _fetch_bulk(
        self,
        ctx: dict[str, Any],
        ctype: str,
        contact_id: str,
        categories: set[str],
        date_from: Optional[str],
        date_to: Optional[str],
        cursor: Optional[dict[str, Any]],
        limit: int,
    ) -> list[dict[str, Any]]:
        if "bulk" not in categories:
            return []
        items: list[dict[str, Any]] = []
        allowed_kinds = ctx["allowed_sms_kinds"]

        # Bulk SMS summaries require the same SMS permission scope as ordinary
        # individual SMS history (domain flag, allowed kind, non-training).
        sms_authorized = bool(
            ctx["is_admin"]
            or (
                ctx["sms_enabled"]
                and (allowed_kinds is None or SMS_KINDS[ctype] in (allowed_kinds or []))
            )
        )
        if sms_authorized:
            pb = _Params([ctx["organization_id"], SMS_KINDS[ctype], contact_id])
            scope = _apply_scope_filters(
                pb, "COALESCE(m.created_at, CASE WHEN r.status = 'sent' THEN r.updated_at ELSE r.created_at END)",
                "('bulk_sms:' || r.id)", date_from=date_from, date_to=date_to, cursor=cursor,
            )
            lim_p = pb.add(limit + 1)
            sms_rows = await self.db.fetch(
                f"""
                SELECT r.id, r.batch_id, r.status AS recipient_status, r.skip_reason,
                       r.created_at, r.updated_at,
                       b.template_key, b.body_preview, b.status AS batch_status,
                       b.created_by_operator_id,
                       COALESCE(NULLIF(TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')), ''), op.username) AS sender_name,
                       m.id AS message_id, m.status AS message_status, m.provider_status,
                       m.error_code, m.created_at AS message_created_at
                FROM sms_batch_recipients r
                JOIN sms_batches b ON b.id = r.batch_id AND b.organization_id = r.organization_id
                LEFT JOIN sms_messages m ON m.id = r.message_id AND m.organization_id = r.organization_id
                LEFT JOIN operators op ON op.id = b.created_by_operator_id
                WHERE r.organization_id = $1 AND r.entity_kind = $2 AND r.entity_id = $3
                  {scope}
                ORDER BY (COALESCE(m.created_at, CASE WHEN r.status = 'sent' THEN r.updated_at ELSE r.created_at END))::timestamptz DESC, r.id DESC
                LIMIT {lim_p}
                """,
                *pb.values,
            )
            for raw in sms_rows:
                row = dict(raw)
                status = row.get("message_status") or row.get("recipient_status") or "unknown"
                if row.get("recipient_status") == "skipped" and row.get("skip_reason"):
                    if any(tok in str(row["skip_reason"]).lower() for tok in ("suppress", "dnc", "do_not_contact", "opt")):
                        status = "suppressed"
                    else:
                        status = "skipped"
                occurred = row.get("message_created_at") or (
                    row.get("updated_at") if row.get("recipient_status") == "sent" else row.get("created_at")
                )
                sender = _operator_ref(row.get("created_by_operator_id"), row.get("sender_name"))
                items.append(
                    _event_item(
                        event_id=f"bulk_sms:{row['id']}",
                        event_type="bulk_sms",
                        category="bulk",
                        occurred_at=occurred,
                        summary=f"Bulk SMS ({row.get('template_key') or 'campaign'}) — {_outcome_label(status)}",
                        status=_outcome_label(status),
                        source_entity="sms_batch_recipient",
                        source_record_id=row["id"],
                        performed_by=sender,
                        recorded_by=sender,
                        detail_href="/marketing",
                        metadata={
                            "batch_id": row.get("batch_id"),
                            "template_key": row.get("template_key"),
                            "body_preview": row.get("body_preview"),
                            "recipient_status": row.get("recipient_status"),
                            "message_status": row.get("message_status"),
                            "provider_status": row.get("provider_status"),
                            "error_code": row.get("error_code"),
                            "skip_reason": row.get("skip_reason"),
                            "sender_operator_id": row.get("created_by_operator_id"),
                            "bulk": True,
                        },
                        provenance="bulk",
                    )
                )

        # Buyer blast history and marketing campaign sends are ADMIN-only in
        # their canonical source modules; do not broaden access in the timeline.
        if ctx["is_admin"] and ctype == "buyer":
            pb2 = _Params([ctx["organization_id"], contact_id])
            can_property = bool(ctx["prospect_access"])
            scope2 = _apply_scope_filters(
                pb2, "COALESCE(br.sent_at, bq.completed_at, bq.created_at)",
                "('bulk_blast:' || br.id)", date_from=date_from, date_to=date_to, cursor=cursor,
            )
            lim2 = pb2.add(limit + 1)
            blast_rows = await self.db.fetch(
                f"""
                SELECT br.id, br.blast_id, br.buyer_id, br.status, br.error,
                       br.sent_at, br.suppressed_at, br.suppressed_reason,
                       bq.lead_id, bq.status AS blast_status, bq.created_at AS blast_created_at,
                       bq.completed_at,
                       l.address AS lead_address, l.city AS lead_city, l.state AS lead_state
                FROM blast_recipients br
                JOIN blast_queue bq ON bq.id = br.blast_id AND bq.organization_id = $1
                LEFT JOIN leads l ON l.id = bq.lead_id AND l.organization_id = $1 AND l.deleted_at IS NULL
                WHERE bq.organization_id = $1 AND br.buyer_id = $2
                  {scope2}
                ORDER BY (COALESCE(br.sent_at, bq.completed_at, bq.created_at))::timestamptz DESC, br.id DESC
                LIMIT {lim2}
                """,
                *pb2.values,
            )
            for raw in blast_rows:
                row = dict(raw)
                status = row.get("status") or "queued"
                if row.get("status") == "suppressed":
                    status = "suppressed"
                occurred = row.get("sent_at") or row.get("completed_at") or row.get("blast_created_at")
                context: dict[str, Any] = {}
                summary_status = _outcome_label(status)
                if can_property and row.get("lead_id") and row.get("lead_address"):
                    prop = {
                        "lead_id": row.get("lead_id"),
                        "address": row.get("lead_address"),
                        "city": row.get("lead_city"),
                        "state": row.get("lead_state"),
                    }
                    context["property"] = prop
                    summary = f"Property marketing email ({row.get('lead_address')}) — {summary_status}"
                else:
                    summary = f"Property marketing email — {summary_status}"
                items.append(
                    _event_item(
                        event_id=f"bulk_blast:{row['id']}",
                        event_type="bulk_marketing_email",
                        category="bulk",
                        occurred_at=occurred,
                        summary=summary,
                        status=_outcome_label(status),
                        source_entity="blast_recipient",
                        source_record_id=row["id"],
                        context=context,
                        detail_href="/marketing",
                        metadata={
                            "blast_id": row.get("blast_id"),
                            "blast_status": row.get("blast_status"),
                            "sent_at": row.get("sent_at"),
                            "suppressed_at": row.get("suppressed_at"),
                            "suppressed_reason": row.get("suppressed_reason"),
                            "error": row.get("error"),
                            "bulk": True,
                        },
                        provenance="bulk",
                    )
                )

        audience = "buyer" if ctype == "buyer" else "agent" if ctype == "agent" else None
        if ctx["is_admin"] and audience:
            pb3 = _Params([ctx["organization_id"], audience, contact_id])
            contact_col = "ms.buyer_id" if audience == "buyer" else "ms.agent_id"
            public_lead_filter = bool(ctx["prospect_access"])
            scope3 = _apply_scope_filters(
                pb3, "COALESCE(ms.sent_at, ms.created_at)", "('marketing_send:' || ms.id)",
                date_from=date_from, date_to=date_to, cursor=cursor,
            )
            lim3 = pb3.add(limit + 1)
            send_rows = await self.db.fetch(
                f"""
                SELECT ms.id, ms.entry_id, ms.audience, ms.status, ms.error,
                       ms.created_at, ms.sent_at, ms.is_test, ms.suppressed_at, ms.suppressed_reason,
                       me.kind AS entry_kind, me.title AS entry_title, me.lead_id,
                       l.address AS lead_address, l.city AS lead_city, l.state AS lead_state
                FROM marketing_sends ms
                JOIN marketing_entries me ON me.id = ms.entry_id AND me.organization_id = ms.organization_id
                LEFT JOIN leads l ON l.id = me.lead_id AND l.organization_id = $1 AND l.deleted_at IS NULL
                WHERE ms.organization_id = $1 AND ms.is_test = 0 AND ms.audience = $2
                  AND {contact_col} = $3
                  {scope3}
                ORDER BY (COALESCE(ms.sent_at, ms.created_at))::timestamptz DESC, ms.id DESC
                LIMIT {lim3}
                """,
                *pb3.values,
            )
            for raw in send_rows:
                row = dict(raw)
                status = row.get("status") or "queued"
                if status == "skipped" and row.get("suppressed_at"):
                    status = "suppressed"
                occurred = row.get("sent_at") or row.get("created_at")
                context: dict[str, Any] = {}
                if public_lead_filter and row.get("lead_id") and row.get("lead_address"):
                    context["property"] = {
                        "lead_id": row.get("lead_id"),
                        "address": row.get("lead_address"),
                        "city": row.get("lead_city"),
                        "state": row.get("lead_state"),
                    }
                    label = row.get("entry_title") or "Campaign email"
                    label += f" — {row['lead_address']}"
                else:
                    label = f"{'Buyer' if audience == 'buyer' else 'Agent'} campaign email"
                items.append(
                    _event_item(
                        event_id=f"marketing_send:{row['id']}",
                        event_type="bulk_marketing_email",
                        category="bulk",
                        occurred_at=occurred,
                        summary=f"{label} — {_outcome_label(status)}",
                        status=_outcome_label(status),
                        source_entity="marketing_send",
                        source_record_id=row["id"],
                        context=context,
                        detail_href="/marketing",
                        metadata={
                            "entry_id": row.get("entry_id"),
                            "entry_kind": row.get("entry_kind"),
                            "audience": row.get("audience"),
                            "status": row.get("status"),
                            "sent_at": row.get("sent_at"),
                            "suppressed_at": row.get("suppressed_at"),
                            "suppressed_reason": row.get("suppressed_reason"),
                            "error": row.get("error"),
                            "bulk": True,
                        },
                        provenance="bulk",
                    )
                )
        return _merge_source_items(items, limit)

    # ------------------------------------------------------------------
    # Upcoming commitments (Phase 5A baseline; Phase 5B replaces with the
    # canonical commitment projection)
    # ------------------------------------------------------------------
    async def _upcoming_commitments(
        self, ctx: dict[str, Any], ctype: str, contact_id: str
    ) -> list[dict[str, Any]]:
        """Delegate to the Phase 5B canonical commitment projection."""
        from commitments.service import collect_contact_commitments

        return await collect_contact_commitments(
            self.db,
            contact_type=ctype,
            contact_id=contact_id,
            context=ctx,
        )


class _FallbackNames:
    """Placeholder kept for import compatibility."""


async def get_timeline_transaction(db) -> None:
    """Reserved for future read transaction wrapping."""
    return None
