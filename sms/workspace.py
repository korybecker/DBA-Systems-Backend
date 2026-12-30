"""
backend/sms/workspace.py

Phase 2E-2 read model for the Messages workspace: enriched conversation
listing/views/summary counts and conversation context (contact summary,
response obligation, commitments, notes, recent calls). Uses real PostgreSQL
queries and the shared business-hours SLA helpers.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.deps import ROLE_ADMIN, ROLE_MANAGER, get_scoped_operator_ids
from sms.access import allowed_kinds_for_user, can_respond, get_conversation_record
from sms.provenance import (
    apply_authorization_to_conversation_rows,
    authorized_intervals_for_conversations,
    intervals_are_unrestricted,
    timestamp_authorized,
)
from sms.service import _effective_inbox_owner_sql, _relationship_owner_sql
from sms.workflow import (
    response_deadline_for,
    response_workflow_enabled,
    normalize_response_settings,
)

OPERATOR_NAME_SQL = (
    "COALESCE(NULLIF(TRIM(CONCAT_WS(' ', {a}.first_name, {a}.last_name)), ''), {a}.username)"
)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iso_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


class SmsWorkspaceService:
    def __init__(self, db):
        self.db = db

    async def get_settings(self, organization_id: str) -> dict[str, Any]:
        row = None
        try:
            row = await self.db.fetchrow(
                "SELECT * FROM sms_response_settings WHERE organization_id = $1",
                organization_id,
            )
        except Exception:
            row = None
        return normalize_response_settings(dict(row) if row else None)

    async def _load_rows(
        self,
        actor: dict,
        *,
        conversation_id: Optional[str] = None,
        include_hidden: bool = False,
    ) -> list[dict[str, Any]]:
        org = actor.get("organization_id")
        now = _now()
        now_dt = datetime.now(timezone.utc)
        overdue_cutoff = (now_dt - timedelta(minutes=15)).isoformat()
        where = ["c.deleted_at IS NULL", "($3::TEXT IS NULL OR c.id = $3)"]
        if org:
            where.append("c.organization_id = $1")
        else:
            where.append("TRUE")
        if not include_hidden:
            where.append(
                """(
                    EXISTS (SELECT 1 FROM sms_messages vm WHERE vm.conversation_id = c.id AND vm.direction = 'inbound')
                    OR EXISTS (SELECT 1 FROM sms_messages vm WHERE vm.conversation_id = c.id AND vm.direction = 'outbound' AND vm.is_batch = 0)
                    OR (c.entity_kind = 'prospect' AND (l.facebook_lead_id IS NOT NULL OR COALESCE(l.lead_source, '') ILIKE '%facebook%'))
                )"""
            )
        owner_name = OPERATOR_NAME_SQL.format(a="oo")
        rel_name = OPERATOR_NAME_SQL.format(a="ro")
        rel_owner = _relationship_owner_sql("c")
        eff_owner = _effective_inbox_owner_sql("c")
        q = f"""
            SELECT
                c.id, c.organization_id, c.entity_kind, c.entity_id,
                COALESCE(c.contact_name, l.owner_name, a.full_name, b.full_name,
                         c.contact_phone) AS contact_name,
                c.contact_phone, c.status, c.opted_out_at,
                c.last_message_at, c.last_inbound_at, c.last_outbound_at,
                c.last_human_outbound_at, c.created_at,
                c.assigned_operator_id, c.assigned_at, c.assigned_by_operator_id,
                {rel_owner} AS relationship_owner_operator_id,
                {eff_owner} AS effective_owner_operator_id,
                ro_eff.operator_name AS effective_owner_name,
                ro_rel.operator_name AS relationship_owner_name,
                lm.body AS last_message_body,
                lm.direction AS last_message_direction,
                lm.created_at AS last_message_created_at,
                lm.origin AS last_message_origin,
                lm.is_batch AS last_message_is_batch,
                lm.classification AS last_message_classification,
                li.from_phone AS last_inbound_contact_phone,
                li.to_phone AS last_inbound_company_number,
                ob.id AS obligation_id,
                ob.state AS response_state,
                ob.cycle_started_at, ob.first_required_attention_at,
                ob.first_addressed_at, ob.first_addressed_by_operator_id,
                ob.resolved_at, ob.dismissed_at, ob.dismissal_reason,
                ob.resolution_reason, ob.resolution_channel, ob.reopened_count,
                ob.overdue_notified_at,
                (
                    SELECT COUNT(*) FROM sms_messages um
                    LEFT JOIN sms_conversation_reads rr
                      ON rr.conversation_id = um.conversation_id
                     AND rr.operator_id = $4
                    WHERE um.conversation_id = c.id
                      AND um.direction = 'inbound'
                      AND um.created_at > COALESCE(rr.last_read_message_at, '')
                ) AS unread_count,
                next_c.scheduled_for AS next_commitment_at,
                next_c.commitment_type AS next_commitment_type,
                next_c.status AS next_commitment_status,
                next_c.id AS next_commitment_id,
                over_c.scheduled_for AS overdue_commitment_at,
                COALESCE(l.do_not_contact, a.do_not_contact, b.do_not_contact, 0) AS contact_dnc,
                EXISTS (
                    SELECT 1 FROM communication_suppressions s
                    WHERE s.address_key = c.contact_phone_key
                      AND s.channel IN ('all', 'sms')
                      AND s.revoked_at IS NULL
                      AND (s.organization_id IS NULL OR s.organization_id = c.organization_id)
                ) AS has_suppression,
                EXISTS (
                    SELECT 1 FROM communication_phone_classifications pc
                    WHERE pc.organization_id = c.organization_id
                      AND pc.phone_key = c.contact_phone_key
                      AND pc.cleared_at IS NULL
                      AND pc.classification IN ('spam', 'wrong_number', 'vendor', 'unrelated')
                ) AS has_restricting_classification
            FROM sms_conversations c
            LEFT JOIN leads l
              ON c.entity_kind = 'prospect' AND l.id = c.entity_id
             AND l.deleted_at IS NULL
             AND l.organization_id = c.organization_id
            LEFT JOIN agents a
              ON c.entity_kind = 'agent' AND a.id = c.entity_id
             AND a.deleted_at IS NULL
             AND a.organization_id = c.organization_id
            LEFT JOIN buyers b
              ON c.entity_kind = 'buyer' AND b.id = c.entity_id
             AND b.deleted_at IS NULL
             AND b.organization_id = c.organization_id
            LEFT JOIN operators ro ON ro.id = {rel_owner}
            LEFT JOIN operators oo ON oo.id = {eff_owner}
            LEFT JOIN LATERAL (
                SELECT {owner_name} AS operator_name FROM operators oo WHERE oo.id = {eff_owner}
            ) ro_eff ON TRUE
            LEFT JOIN LATERAL (
                SELECT {rel_name} AS operator_name FROM operators ro WHERE ro.id = {rel_owner}
            ) ro_rel ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.body, m.direction, m.created_at, m.origin, m.is_batch, m.classification
                FROM sms_messages m
                WHERE m.conversation_id = c.id
                ORDER BY m.created_at DESC LIMIT 1
            ) lm ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.from_phone, m.to_phone
                FROM sms_messages m
                WHERE m.conversation_id = c.id AND m.direction = 'inbound'
                ORDER BY m.created_at DESC LIMIT 1
            ) li ON TRUE
            LEFT JOIN LATERAL (
                SELECT o.* FROM communication_obligations o
                WHERE o.organization_id = c.organization_id
                  AND o.conversation_id = c.id
                  AND o.kind = 'message_response'
                ORDER BY CASE WHEN o.state IN ('needs_response', 'awaiting_reply') THEN 0 ELSE 1 END,
                         o.created_at DESC
                LIMIT 1
            ) ob ON TRUE
            LEFT JOIN LATERAL (
                SELECT cm.scheduled_for, cm.commitment_type, cm.status, cm.id
                FROM sms_conversation_commitments cm
                WHERE cm.conversation_id = c.id AND cm.status IN ('pending', 'overdue')
                ORDER BY CASE WHEN cm.status = 'overdue' THEN 0 ELSE 1 END,
                         cm.scheduled_for ASC LIMIT 1
            ) next_c ON TRUE
            LEFT JOIN LATERAL (
                SELECT cm.scheduled_for
                FROM sms_conversation_commitments cm
                WHERE cm.conversation_id = c.id
                  AND (
                      cm.status = 'overdue'
                      OR (cm.status = 'pending' AND cm.scheduled_for < $2)
                  )
                ORDER BY cm.scheduled_for ASC LIMIT 1
            ) over_c ON TRUE
            WHERE {' AND '.join(where)}
            ORDER BY c.last_message_at DESC NULLS LAST
        """
        # $5 is the current operator's read cursor key; params[3] was skipped by
        # numbering above — build cleanly as $1 org, $2 now, $3 cutoff, $4 conv?, $5 operator.
        params = [org, overdue_cutoff, conversation_id, actor.get("operator_id")]
        rows = await self.db.fetch(q, *params)
        row_dicts = [dict(r) for r in rows or []]
        allowed = allowed_kinds_for_user(actor)
        if row_dicts and allowed is not None and org:
            row_dicts = await apply_authorization_to_conversation_rows(
                self.db, row_dicts,
                organization_id=org,
                allowed_kinds=allowed,
                operator_id=actor.get("operator_id"),
            )
        return row_dicts

    async def list_workspace(
        self,
        actor: dict,
        *,
        view: str = "needs_response",
        q: Optional[str] = None,
        entity_kind: Optional[str] = None,
        assignee_operator_id: Optional[str] = None,
        relationship_owner_operator_id: Optional[str] = None,
        unread_only: bool = False,
        unknown_only: bool = False,
        restricted_only: bool = False,
        response_state: Optional[str] = None,
        sort: Optional[str] = None,
        page: int = 1,
        per_page: int = 30,
        _conversation_id: Optional[str] = None,
    ) -> dict[str, Any]:
        org = actor.get("organization_id")
        settings = await self.get_settings(org) if org else normalize_response_settings(None)
        now_iso = _now()
        now_dt = datetime.now(timezone.utc)
        rows = await self._load_rows(
            actor,
            conversation_id=_conversation_id,
            include_hidden=bool(_conversation_id),
        )
        allowed = allowed_kinds_for_user(actor)
        allowed_set = set(allowed) if allowed is not None else None
        actor_id = actor.get("operator_id")
        scoped = await get_scoped_operator_ids(actor, self.db)

        enriched: list[dict[str, Any]] = []
        for r in rows:
            kind = r.get("entity_kind")
            if allowed_set is not None and kind not in allowed_set:
                continue
            state = r.get("response_state") or "none"
            restricted = bool(
                r.get("status") == "closed"
                or r.get("opted_out_at")
                or int(r.get("contact_dnc") or 0)
                or r.get("has_suppression")
                or r.get("has_restricting_classification")
            )
            cycle_start = r.get("cycle_started_at") or r.get("first_required_attention_at")
            deadline = None
            if state == "needs_response" and cycle_start:
                deadline = response_deadline_for(cycle_start, settings)
            deadline_dt = _iso_dt(deadline)
            is_overdue_response = bool(
                state == "needs_response"
                and not restricted
                and deadline_dt is not None
                and now_dt > deadline_dt
            )
            next_commitment_at = r.get("next_commitment_at")
            overdue_commitment_at = r.get("overdue_commitment_at")
            next_dt = _iso_dt(next_commitment_at)
            scheduled_upcoming = bool(
                r.get("next_commitment_status") != "overdue"
                and next_dt is not None
                and next_dt >= now_dt - timedelta(minutes=15)
            )
            is_overdue = bool(is_overdue_response or overdue_commitment_at)
            effective = r.get("effective_owner_operator_id")
            explicit_active = bool(
                r.get("assigned_operator_id") and r.get("assigned_operator_id") == effective
            )
            assignment_source = "conversation" if explicit_active else ("relationship" if r.get("relationship_owner_operator_id") else "unassigned")
            item = {
                **r,
                "contact_name": r.get("contact_name") or r.get("contact_phone"),
                "response_state": state,
                "has_open_obligation": state in ("needs_response", "awaiting_reply"),
                "assigned_operator_id": effective,
                "assigned_operator_name": r.get("effective_owner_name"),
                "assignment_source": assignment_source,
                "conversation_assigned_manually": explicit_active,
                "relationship_owner_operator_id": r.get("relationship_owner_operator_id"),
                "relationship_owner_name": r.get("relationship_owner_name"),
                "is_restricted": restricted,
                "is_unknown": kind == "unknown",
                "is_overdue": is_overdue,
                "is_overdue_response": is_overdue_response,
                "has_overdue_commitment": bool(overdue_commitment_at),
                "is_scheduled": bool(scheduled_upcoming and next_commitment_at),
                "next_commitment_at": next_commitment_at,
                "next_commitment_type": r.get("next_commitment_type"),
                "overdue_commitment_at": overdue_commitment_at,
                "due_at": deadline if state == "needs_response" and not restricted else None,
                "last_meaningful_at": max(
                    [v for v in (
                        r.get("last_inbound_at"),
                        r.get("last_human_outbound_at"),
                        r.get("last_message_at"),
                    ) if v] or [r.get("last_message_at") or ""]
                ),
                "latest_outbound_company_number": r.get("last_inbound_company_number"),
                "latest_inbound_contact_phone": r.get("last_inbound_contact_phone"),
                "last_message_body": r.get("last_message_body"),
                "last_message_at": r.get("last_message_created_at") or r.get("last_message_at"),
                "preferred_reply_phone": r.get("last_inbound_contact_phone") or r.get("contact_phone"),
                "preferred_from_number": r.get("last_inbound_company_number"),
                "unread_count": int(r.get("unread_count") or 0),
            }
            enriched.append(item)

        def view_match(item: dict, v: str) -> bool:
            restricted = item["is_restricted"]
            state = item["response_state"]
            eff = item["assigned_operator_id"]
            if v == "restricted":
                return restricted
            if v == "unknown":
                return item["is_unknown"]
            if v == "unread":
                return item["unread_count"] > 0
            if v == "resolved":
                return state == "resolved" and not restricted
            if v == "dismissed":
                return state == "dismissed" and not restricted
            if v == "all":
                return True
            if restricted:
                return False
            if v == "needs_response":
                return state == "needs_response"
            if v == "awaiting":
                return state == "awaiting_reply"
            if v == "mine":
                return eff == actor_id
            if v == "unassigned":
                return eff is None and state in ("needs_response", "awaiting_reply", "none")
            if v == "scheduled":
                return item["is_scheduled"]
            if v == "overdue":
                return item["is_overdue"]
            return state == "needs_response"

        def is_actionable(item: dict) -> bool:
            if item["is_restricted"] or item["response_state"] != "needs_response":
                return False
            eff = item["assigned_operator_id"]
            if eff == actor_id:
                return True
            if eff is None:
                return True
            if actor.get("role") == ROLE_ADMIN:
                return True
            if actor.get("role") == ROLE_MANAGER and scoped is not None and eff in scoped:
                return True
            return False

        # Summary counts (computed before list-specific filters).
        summary_counts = {
            "needs_response": 0, "mine": 0, "unassigned": 0, "awaiting": 0,
            "scheduled": 0, "overdue": 0, "all": 0, "unread": 0,
            "unknown": 0, "resolved": 0, "dismissed": 0, "restricted": 0,
        }
        badge = 0
        unread_messages = 0
        for item in enriched:
            for v in summary_counts:
                if view_match(item, v):
                    summary_counts[v] += 1
            if is_actionable(item):
                badge += 1
            unread_messages += item["unread_count"]

        # List filters.
        def matches(item: dict) -> bool:
            if not view_match(item, view):
                return False
            if entity_kind and item["entity_kind"] != entity_kind and view != "unknown":
                return False
            if unknown_only and not item["is_unknown"]:
                return False
            if restricted_only and not item["is_restricted"]:
                return False
            if unread_only and item["unread_count"] <= 0:
                return False
            if response_state and item["response_state"] != response_state:
                return False
            if assignee_operator_id and item["assigned_operator_id"] != assignee_operator_id:
                return False
            if relationship_owner_operator_id and item["relationship_owner_operator_id"] != relationship_owner_operator_id:
                return False
            if q:
                needle = q.strip().lower()
                hay = " ".join(str(x or "") for x in (
                    item.get("contact_name"), item.get("contact_phone"),
                    item.get("last_message_body"),
                )).lower()
                if needle not in hay:
                    return False
            return True

        filtered = [item for item in enriched if matches(item)]

        if sort == "oldest" or (not sort and view in ("needs_response", "unassigned", "overdue")):
            filtered.sort(key=lambda i: (
                0 if i["is_overdue"] else 1,
                i.get("due_at") or "9999",
                i.get("last_message_at") or "",
            ))
        elif sort == "scheduled" or (not sort and view == "scheduled"):
            filtered.sort(key=lambda i: i.get("next_commitment_at") or "9999")
        else:
            filtered.sort(key=lambda i: i.get("last_message_at") or "", reverse=True)

        total = len(filtered)
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 30)), 100)
        pages = math.ceil(total / per_page) if total else 0
        start = (page - 1) * per_page
        paged = filtered[start:start + per_page]

        return {
            "items": paged,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": pages,
            "counts": {
                **summary_counts,
                "badge": badge,
                "unread_messages": unread_messages,
                "unread_conversations": summary_counts["unread"],
                "overdue_total": sum(1 for i in enriched if i["is_overdue"] and not i["is_restricted"]),
            },
            "settings": settings,
            "workflow_enabled": response_workflow_enabled(),
        }

    async def get_context(self, conversation_id: str, actor: dict) -> Optional[dict[str, Any]]:
        org = actor.get("organization_id")
        if not org:
            return None
        rows = await self._load_rows(actor, conversation_id=conversation_id, include_hidden=True)
        if not rows:
            return None
        row = rows[0]
        allowed = allowed_kinds_for_user(actor)
        if allowed is not None and row.get("entity_kind") not in allowed:
            return None
        # Enrich using the same list logic for just this conversation.
        listed = await self.list_workspace(
            actor, view="all", page=1, per_page=1, _conversation_id=conversation_id
        )
        conversation = next((i for i in listed["items"] if i["id"] == conversation_id), None)
        if conversation is None:
            # Fallback when list() applied hidden visibility; use raw row.
            conversation = dict(row)
            conversation.setdefault("contact_name", row.get("contact_name") or row.get("contact_phone"))
            conversation.setdefault("response_state", row.get("response_state") or "none")
            conversation.setdefault("is_restricted", bool(
                row.get("status") == "closed" or row.get("opted_out_at")
                or int(row.get("contact_dnc") or 0) or row.get("has_suppression")
                or row.get("has_restricting_classification")
            ))
            conversation.setdefault("assigned_operator_id", row.get("effective_owner_operator_id"))
            conversation.setdefault("assigned_operator_name", row.get("effective_owner_name"))
            conversation.setdefault("relationship_owner_operator_id", row.get("relationship_owner_operator_id"))
            conversation.setdefault("relationship_owner_name", row.get("relationship_owner_name"))
            conversation.setdefault("is_unknown", row.get("entity_kind") == "unknown")
            conversation.setdefault("unread_count", int(row.get("unread_count") or 0))

        kind = row.get("entity_kind")
        entity_id = row.get("entity_id")
        contact: dict[str, Any] = {
            "type": kind,
            "id": entity_id,
            "name": conversation.get("contact_name"),
            "phone": conversation.get("contact_phone"),
            "phones": [{"label": "Primary", "phone": conversation.get("contact_phone")}],
            "relationship_status": None,
            "owner_operator_id": conversation.get("relationship_owner_operator_id"),
            "owner_name": conversation.get("relationship_owner_name"),
            "property_address": None,
            "kanban_stage": None,
            "lead_source": None,
            "opportunity_summary": None,
        }
        if kind == "prospect" and entity_id:
            lrow = await self.db.fetchrow(
                """
                SELECT owner_name, owner_phone, potential_contacts, address,
                       kanban_stage, lead_source, buyer_intent, do_not_contact,
                       city, state, assigned_representative_id
                FROM leads WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                """,
                entity_id, org,
            )
            if lrow:
                l = dict(lrow)
                phones = []
                if l.get("owner_phone"):
                    phones.append({"label": "Primary", "phone": l["owner_phone"]})
                try:
                    import json as _json
                    potential = _json.loads(l.get("potential_contacts") or "[]")
                    if isinstance(potential, list):
                        for idx, entry in enumerate(potential):
                            if isinstance(entry, dict) and entry.get("phone"):
                                phones.append({"label": entry.get("label") or entry.get("type") or f"Contact {idx + 1}", "phone": entry["phone"]})
                except Exception:
                    pass
                contact.update({
                    "name": l.get("owner_name") or contact["name"],
                    "phone": l.get("owner_phone") or contact["phone"],
                    "phones": phones or contact["phones"],
                    "property_address": l.get("address"),
                    "kanban_stage": l.get("kanban_stage"),
                    "lead_source": l.get("lead_source"),
                    "relationship_status": l.get("kanban_stage"),
                    "opportunity_summary": (
                        f"{l.get('address') or 'Property'} — {l.get('kanban_stage') or 'Prospect'}"
                    ),
                })
        elif kind == "agent" and entity_id:
            arow = await self.db.fetchrow(
                """
                SELECT full_name, phone, phone_secondary, brokerage,
                       connection_status, owner_operator_id, licensed_city,
                       licensed_state, do_not_contact
                FROM agents WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                """,
                entity_id, org,
            )
            if arow:
                a = dict(arow)
                phones = [{"label": "Primary", "phone": a.get("phone")}]
                if a.get("phone_secondary"):
                    phones.append({"label": "Alternate", "phone": a["phone_secondary"]})
                contact.update({
                    "name": a.get("full_name") or contact["name"],
                    "phone": a.get("phone") or contact["phone"],
                    "phones": phones,
                    "relationship_status": a.get("connection_status"),
                    "brokerage": a.get("brokerage"),
                    "licensed_city": a.get("licensed_city"),
                    "licensed_state": a.get("licensed_state"),
                })
        elif kind == "buyer" and entity_id:
            brow = await self.db.fetchrow(
                """
                SELECT full_name, phone, relationship_status, company_name,
                       qualification_status, assigned_representative_id, do_not_contact
                FROM buyers WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                """,
                entity_id, org,
            )
            if brow:
                b = dict(brow)
                contact.update({
                    "name": b.get("full_name") or contact["name"],
                    "phone": b.get("phone") or contact["phone"],
                    "phones": [{"label": "Primary", "phone": b.get("phone")}],
                    "relationship_status": b.get("relationship_status"),
                    "company_name": b.get("company_name"),
                    "qualification_status": b.get("qualification_status"),
                })

        obligations = []
        try:
            ob_rows = await self.db.fetch(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND conversation_id = $2
                  AND kind = 'message_response'
                ORDER BY created_at DESC LIMIT 10
                """,
                org, conversation_id,
            )
            obligations = [dict(r) for r in ob_rows or []]
        except Exception:
            obligations = []

        commitments = []
        try:
            cm_rows = await self.db.fetch(
                """
                SELECT cm.*, e.status AS event_status, e.event_time
                FROM sms_conversation_commitments cm
                LEFT JOIN events e ON e.id = cm.event_id
                WHERE cm.conversation_id = $1 AND cm.organization_id = $2
                ORDER BY cm.scheduled_for ASC LIMIT 20
                """,
                conversation_id, org,
            )
            grace_cutoff = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
            for r in cm_rows or []:
                c = dict(r)
                c["is_overdue"] = bool(
                    c.get("status") == "pending" and (c.get("scheduled_for") or "") < grace_cutoff
                )
                commitments.append(c)
        except Exception:
            commitments = []

        notes = []
        try:
            from communications.notes import CommunicationNoteService

            notes = await CommunicationNoteService(self.db).list_for_conversation(conversation_id, org)
        except Exception:
            notes = []
        if notes and allowed is not None:
            try:
                intervals_map = await authorized_intervals_for_conversations(
                    self.db, organization_id=org,
                    conversations={conversation_id: kind},
                    allowed_kinds=allowed,
                )
                intervals = intervals_map.get(conversation_id, [(None, None)])
                if not intervals_are_unrestricted(intervals):
                    notes = [
                        n for n in notes
                        if timestamp_authorized(n.get("created_at"), intervals)
                    ]
            except Exception:
                notes = []

        recent_calls = []
        try:
            if kind == "prospect":
                col, val = "lead_id", entity_id
            elif kind == "agent":
                col, val = "agent_id", entity_id
            elif kind == "buyer":
                col, val = "buyer_id", entity_id
            else:
                col, val = None, None
            if col:
                call_rows = await self.db.fetch(
                    f"""
                    SELECT id, direction, disposition, duration, meaningful_interaction,
                           provider_status, created_at, answered_at, ended_at,
                           contact_phone, business_outcome
                    FROM call_logs
                    WHERE {col} = $1 AND organization_id = $2
                    ORDER BY created_at DESC LIMIT 5
                    """,
                    val, org,
                )
                recent_calls = [dict(r) for r in call_rows or []]
        except Exception:
            recent_calls = []

        full_conv = await get_conversation_record(self.db, conversation_id)
        scoped = await get_scoped_operator_ids(actor, self.db)
        can_reply = bool(full_conv and can_respond(full_conv, actor, scoped))
        return {
            "conversation": conversation,
            "contact": contact,
            "obligations": obligations,
            "obligation": obligations[0] if obligations else None,
            "commitments": commitments,
            "notes": notes,
            "recent_calls": recent_calls,
            "permissions": {
                "can_view": True,
                "can_reply": can_reply,
                "can_assign": actor.get("role") in (ROLE_ADMIN, ROLE_MANAGER),
                "can_resolve": can_reply,
                "can_manage_identity": actor.get("role") in (ROLE_ADMIN, ROLE_MANAGER),
            },
        }
