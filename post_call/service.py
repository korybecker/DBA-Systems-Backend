"""
backend/post_call/service.py

Phase 2D unified post-call outcomes service. Owns the coordinated
transactional submission workflow (outcome + note + next actions + callback
resolution/creation + DNC + contact association/creation + meaningful
interaction), corrections with audit, outstanding-outcome reads, and
automatic technical outcomes for reliable provider signals.

This module intentionally composes existing service internals (events,
relationships, callbacks, communications, leads/agents/buyers) instead of
growing the Phase 2C callback or telephony modules further.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import ValidationError as PydanticValidationError

from calls.constants import (
    CALL_CONTEXTS,
    CALL_OUTCOME_LABELS,
    CALL_OUTCOMES,
    HUMAN_OUTCOMES,
    MEANINGFUL_CONFIRMABLE_OUTCOMES,
    OUTCOME_GUIDANCE,
    TECHNICAL_OUTCOMES,
)
from calls.service import CallService, CallsForbidden, CallsNotFound
from callbacks.service import CallbackService
from callbacks.schemas import KeepOutstandingRequest
from communications.eligibility import (
    SCOPE_ALL,
    SUPPRESSION_CHANNEL_ALL,
    CommunicationEligibilityService,
)
from communications.identity import PhoneIdentityService
from communications.notes import CommunicationNoteService
from communications.obligations import (
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
)
from core.db import transaction
from core.deps import get_scoped_operator_ids
from core.meaningful_interactions import record_meaningful_interaction
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipReasonRequiredError,
    OwnershipTargetInvalidError,
)
from core.acquisition import ACQUISITION_INBOUND
from core.phone import format_phone, phone_key
from core.relationships import ENTITY_AGENT, ENTITY_BUYER, apply_relationship_status_change
from db.system_lists import (
    BUYER_NO_ANSWER_LIST_ID,
    FACEBOOK_NO_ANSWER_LIST_ID,
    FACEBOOK_LIST_ID,
    PROSPECT_NO_ANSWER_LIST_ID,
)
from events.schemas import CreateEventRequest
from events.service import EventService
from leads.service import LeadService

logger = logging.getLogger(__name__)

HUMAN_CONTACT_OUTCOMES = (
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
)
CALLBACK_RESOLVING_OUTCOMES = (
    "wrong_number",
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
)
LEGACY_DISPOSITION_MIRROR = {
    "no_answer": "No Answer",
    "voicemail": "No Answer (VM Drop)",
    "busy": "busy",
    "failed": "failed",
    "wrong_number": "Answered",
    "brief_contact": "Answered",
    "productive_conversation": "Answered",
    "requested_callback": "Answered",
    "not_interested": "Answered",
    "do_not_contact": "Answered",
}
QUEUE_OUTCOMES = ("no_answer", "voicemail")
OPEN_OBLIGATION_STATES = ("needs_callback", "scheduled")


class PostCallError(Exception):
    status_code = 400
    slug = "post-call-error"

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class PostCallValidation(PostCallError):
    status_code = 422
    slug = "post-call-validation"


class PostCallForbidden(PostCallError):
    status_code = 403
    slug = "post-call-forbidden"


class PostCallNotFound(PostCallError):
    status_code = 404
    slug = "post-call-not-found"


class PostCallConflict(PostCallError):
    status_code = 409
    slug = "post-call-conflict"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _clean(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def compute_meaningful(outcome: str, meaningful_confirmed: bool) -> bool:
    """Apply the Phase 2D meaningful-interaction rules."""
    if outcome == "productive_conversation":
        return True
    if outcome in MEANINGFUL_CONFIRMABLE_OUTCOMES:
        return bool(meaningful_confirmed)
    return False


class PostCallService:
    def __init__(self, db):
        self.db = db

    # ── Shared helpers ───────────────────────────────────────────────────

    async def _ctx(self, executor, current_user: dict[str, Any]) -> dict[str, Any]:
        return await CallbackService(executor)._ctx(current_user)

    async def _find_call(
        self,
        conn,
        *,
        call_id: Optional[str],
        call_sid: Optional[str],
        for_update: bool = False,
    ) -> dict[str, Any]:
        lock = " FOR UPDATE" if for_update else ""
        row = None
        if call_id:
            row = await conn.fetchrow(
                f"SELECT * FROM call_logs WHERE id = $1{lock}", call_id
            )
        if row is None and call_sid:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM call_logs WHERE call_sid = $1
                ORDER BY created_at DESC LIMIT 1{lock}
                """,
                call_sid,
            )
        if row is None:
            raise PostCallNotFound("Call not found")
        return dict(row)

    def _contact_identity(self, call: dict[str, Any]) -> tuple[Optional[str], Optional[str]]:
        if call.get("buyer_id"):
            return "buyer", call["buyer_id"]
        if call.get("agent_id"):
            return "agent", call["agent_id"]
        if call.get("lead_id"):
            return "lead", call["lead_id"]
        return None, None

    def _is_call_employee(self, call: dict[str, Any], ctx: dict[str, Any]) -> bool:
        operator_id = ctx.get("operator_id")
        if not operator_id:
            return False
        if call.get("initiated_by_operator_id") == operator_id:
            return True
        if call.get("answered_by_operator_id") == operator_id:
            return True
        legacy = call.get("operator_id")
        username = ctx.get("username")
        return bool(
            legacy and username and str(legacy).lower() == str(username).lower()
        )

    def _is_privileged(self, call: dict[str, Any], ctx: dict[str, Any]) -> bool:
        if ctx.get("is_admin"):
            return True
        if not (ctx.get("is_manager") or ctx.get("role") == "manager"):
            return False
        team_ids = set(ctx.get("team_ids") or [])
        if (
            call.get("initiated_by_operator_id") in team_ids
            or call.get("answered_by_operator_id") in team_ids
        ):
            return True
        team_usernames = {str(u).lower() for u in (ctx.get("team_usernames") or []) if u}
        legacy = call.get("operator_id")
        return bool(legacy and str(legacy).lower() in team_usernames)

    async def _authorize_view(
        self, call: dict[str, Any], ctx: dict[str, Any]
    ) -> str:
        org = call.get("organization_id")
        actor_org = ctx.get("organization_id")
        if org and actor_org and org != actor_org and not ctx.get("is_admin"):
            raise PostCallNotFound("Call not found")
        contact_type, _ = self._contact_identity(call)
        if ctx.get("is_admin"):
            return org or actor_org
        if contact_type == "agent" and not ctx.get("agent_scope"):
            raise PostCallForbidden("You do not have access to agent calls")
        if contact_type == "buyer" and not ctx.get("buyer_scope"):
            raise PostCallForbidden("You do not have access to buyer calls")
        if contact_type == "lead" and not ctx.get("prospect_scope"):
            raise PostCallForbidden("You do not have access to seller prospect calls")
        if contact_type is None and not (
            ctx.get("inbound_eligible")
            or ctx.get("prospect_scope")
            or ctx.get("agent_scope")
            or ctx.get("buyer_scope")
        ):
            raise PostCallForbidden("You do not have access to this call")
        return org or actor_org

    async def _load_contact(
        self, conn, call: dict[str, Any]
    ) -> Optional[dict[str, Any]]:
        contact_type, contact_id = self._contact_identity(call)
        if not contact_type or not contact_id:
            return None
        table = {"agent": "agents", "buyer": "buyers", "lead": "leads"}[contact_type]
        row = await conn.fetchrow(
            f"SELECT * FROM {table} WHERE id = $1 AND deleted_at IS NULL",
            contact_id,
        )
        if row is None:
            return None
        data = dict(row)
        data["_contact_type"] = contact_type
        return data

    def _call_contact_name(self, call: dict[str, Any], contact: Optional[dict]) -> str:
        if contact:
            return (
                contact.get("full_name")
                or contact.get("owner_name")
                or call.get("contact_name_snapshot")
                or format_phone(call.get("contact_phone"))
                or "Unknown caller"
            )
        return (
            call.get("contact_name_snapshot")
            or format_phone(call.get("contact_phone"))
            or "Unknown caller"
        )

    async def _find_open_obligation(
        self,
        conn,
        call: dict[str, Any],
        org: Optional[str],
        *,
        obligation_id: Optional[str] = None,
        for_update: bool = False,
    ) -> Optional[dict[str, Any]]:
        if not org:
            return None
        lock = " FOR UPDATE" if for_update else ""
        contact_type, contact_id = self._contact_identity(call)
        pk = call.get("contact_phone_key") or phone_key(call.get("contact_phone") or "")
        if obligation_id:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM communication_obligations
                WHERE id = $1 AND organization_id = $2{lock}
                """,
                obligation_id, org,
            )
            if row is None:
                raise PostCallValidation("Callback obligation not found for this call")
            data = dict(row)
            if not await self._obligation_matches_call(conn, data, call):
                raise PostCallValidation(
                    "The selected callback obligation does not belong to this call or contact"
                )
            return data
        rows = await conn.fetch(
            f"""
            SELECT o.*
            FROM communication_obligations o
            WHERE o.organization_id = $1
              AND o.kind = 'callback'
              AND o.state = ANY($2::TEXT[])
              AND (
                EXISTS (
                    SELECT 1 FROM communication_obligation_sources s
                    WHERE s.obligation_id = o.id
                      AND s.source_type = 'call_log'
                      AND s.source_id = ANY($3::TEXT[])
                )
                OR ($4::TEXT IS NOT NULL AND o.phone_key = $4)
                OR ($5::TEXT IS NOT NULL AND o.contact_type = $5
                    AND o.contact_id = $6)
              )
            ORDER BY
              CASE WHEN o.state = 'scheduled' THEN 0 ELSE 1 END,
              o.updated_at DESC NULLS LAST,
              o.created_at DESC
            LIMIT 1
            {lock}
            """,
            org,
            list(OPEN_OBLIGATION_STATES),
            [call.get("id"), call.get("call_sid") or ""],
            pk,
            contact_type,
            contact_id,
        )
        return dict(rows[0]) if rows else None

    async def _obligation_matches_call(
        self, conn, obligation: dict[str, Any], call: dict[str, Any]
    ) -> bool:
        call_pk = call.get("contact_phone_key") or phone_key(
            call.get("contact_phone") or ""
        )
        if call_pk and obligation.get("phone_key") == call_pk:
            return True
        ctype, cid = self._contact_identity(call)
        if ctype and cid and obligation.get("contact_type") == ctype and obligation.get(
            "contact_id"
        ) == cid:
            return True
        source = await conn.fetchrow(
            """
            SELECT 1 FROM communication_obligation_sources
            WHERE obligation_id = $1 AND source_type = 'call_log'
              AND source_id = ANY($2::TEXT[])
            LIMIT 1
            """,
            obligation.get("id"),
            [call.get("id"), call.get("call_sid") or ""],
        )
        return source is not None

    # ── Context read ─────────────────────────────────────────────────────

    async def get_context(
        self,
        current_user: dict[str, Any],
        *,
        call_id: Optional[str] = None,
        call_sid: Optional[str] = None,
    ) -> dict[str, Any]:
        if not call_id and not call_sid:
            raise PostCallValidation("Either call_id or call_sid is required")
        async with transaction(self.db) as conn:
            ctx = await self._ctx(conn, current_user)
            if not call_id and call_sid:
                found = await conn.fetchrow(
                    """
                    SELECT id FROM call_logs WHERE call_sid = $1
                    ORDER BY created_at DESC LIMIT 1
                    """,
                    call_sid,
                )
                if found is None:
                    raise PostCallNotFound("Call not found")
                call_id = found["id"]
            try:
                detail = await CallService(conn).get_call_detail(call_id, current_user)
            except CallsNotFound as exc:
                raise PostCallNotFound(str(exc)) from exc
            except CallsForbidden as exc:
                raise PostCallForbidden(str(exc)) from exc
            call = detail["call"]
            contact = detail.get("contact") or {}
            obligations = detail.get("obligations") or []
            open_obligation = next(
                (
                    ob
                    for ob in obligations
                    if ob.get("state") in OPEN_OBLIGATION_STATES
                ),
                None,
            )
            contact_row = await self._load_contact(conn, {
                "buyer_id": call.get("contact_id") if call.get("contact_type") == "buyer" else None,
                "agent_id": call.get("contact_id") if call.get("contact_type") == "agent" else None,
                "lead_id": call.get("contact_id") if call.get("contact_type") == "lead" else None,
            })
            lead_stage = None
            lead_assigned = None
            if call.get("contact_type") == "lead" and contact_row:
                lead_stage = contact_row.get("kanban_stage")
                lead_assigned = contact_row.get("assigned_representative_id")
            allowed = self._allowed_outcomes(call.get("contact_type"))
            return {
                "call_id": call["id"],
                "call_sid": call.get("call_sid"),
                "direction": call.get("direction") or "outbound",
                "call_context": call.get("call_context") or "direct",
                "contact_type": call.get("contact_type"),
                "contact_id": call.get("contact_id"),
                "contact_name": call.get("contact_name") or "Unknown caller",
                "contact_phone": call.get("contact_phone"),
                "contact_phone_key": call.get("contact_phone_key"),
                "relationship_status": call.get("relationship_status"),
                "relationship_owner_id": call.get("relationship_owner_id"),
                "relationship_owner_name": call.get("relationship_owner_name"),
                "is_unknown": bool(call.get("is_unknown")),
                "lead_kanban_stage": lead_stage,
                "lead_assigned_representative_id": lead_assigned,
                "business_outcome": call.get("business_outcome"),
                "business_outcome_source": call.get("business_outcome_source"),
                "outcome_state": call.get("outcome_state") or "not_required",
                "outcome_recorded_at": call.get("outcome_recorded_at"),
                "outcome_recorded_by_operator_id": call.get("outcome_recorded_by_operator_id"),
                "can_record_outcome": bool(call.get("can_record_outcome")),
                "can_correct_outcome": bool(call.get("can_correct_outcome")),
                "meaningful_interaction": bool(call.get("meaningful_interaction")),
                "open_obligation": open_obligation,
                "candidates": (
                    contact.get("candidates")
                    if isinstance(contact.get("candidates"), list)
                    else []
                ),
                "allowed_outcomes": allowed,
                "guidance": dict(OUTCOME_GUIDANCE),
            }

    def _allowed_outcomes(self, contact_type: Optional[str]) -> list[dict[str, Any]]:
        if contact_type == "lead":
            order = [
                "no_answer", "voicemail", "busy", "failed",
                "brief_contact", "productive_conversation", "requested_callback",
                "not_interested", "do_not_contact", "wrong_number",
            ]
        elif contact_type == "buyer":
            order = [
                "no_answer", "voicemail", "busy", "failed",
                "brief_contact", "productive_conversation", "requested_callback",
                "not_interested", "do_not_contact", "wrong_number",
            ]
        else:
            order = [
                "brief_contact", "productive_conversation", "requested_callback",
                "requested_callback", "not_interested", "wrong_number",
                "do_not_contact", "no_answer", "voicemail", "busy", "failed",
            ]
        seen: list[str] = []
        for outcome in order:
            if outcome in CALL_OUTCOMES and outcome not in seen:
                seen.append(outcome)
        for outcome in CALL_OUTCOMES:
            if outcome not in seen:
                seen.append(outcome)
        return [
            {
                "id": outcome,
                "label": CALL_OUTCOME_LABELS[outcome],
                "kind": "technical" if outcome in TECHNICAL_OUTCOMES else "human",
                "meaningful_default": outcome == "productive_conversation",
                "meaningful_confirmable": outcome in MEANINGFUL_CONFIRMABLE_OUTCOMES,
                "guidance": OUTCOME_GUIDANCE.get(outcome),
            }
            for outcome in seen
        ]

    # ── Outstanding outcomes read ────────────────────────────────────────

    async def list_outstanding(
        self, current_user: dict[str, Any], *, limit: int = 25
    ) -> dict[str, Any]:
        async with transaction(self.db) as conn:
            ctx = await self._ctx(conn, current_user)
            rows = await conn.fetch(
                """
                SELECT id, call_sid, direction, created_at, call_context,
                       lead_id, agent_id, buyer_id,
                       contact_name_snapshot, contact_phone, contact_phone_key,
                       operator_id, initiated_by_operator_id, answered_by_operator_id,
                       organization_id
                FROM call_logs
                WHERE outcome_state = 'required'
                  AND business_outcome IS NULL
                  AND ($1::TEXT IS NULL OR organization_id = $1)
                ORDER BY created_at DESC
                LIMIT $2
                """,
                ctx.get("organization_id"),
                max(1, min(limit, 100)),
            )
            items = []
            for row in rows or []:
                data = dict(row)
                contact_type, contact_id = self._contact_identity(data)
                if not ctx.get("is_admin"):
                    if contact_type == "agent" and not ctx.get("agent_scope"):
                        continue
                    if contact_type == "buyer" and not ctx.get("buyer_scope"):
                        continue
                    if contact_type == "lead" and not ctx.get("prospect_scope"):
                        continue
                    if contact_type is None and not (
                        ctx.get("inbound_eligible") or ctx.get("prospect_scope")
                        or ctx.get("agent_scope") or ctx.get("buyer_scope")
                    ):
                        continue
                contact = await self._load_contact(conn, data)
                name = self._call_contact_name(data, contact)
                employee_name = None
                emp_id = data.get("answered_by_operator_id") or data.get("initiated_by_operator_id")
                if emp_id:
                    emp = await conn.fetchrow(
                        "SELECT first_name, last_name, username FROM operators WHERE id = $1",
                        emp_id,
                    )
                    if emp:
                        employee_name = (
                            " ".join(p for p in (emp.get("first_name"), emp.get("last_name")) if p).strip()
                            or emp.get("username")
                        )
                elif data.get("operator_id"):
                    employee_name = data.get("operator_id")
                ob = await self._find_open_obligation(
                    conn, data, data.get("organization_id") or ctx.get("organization_id")
                )
                items.append({
                    "call_id": data["id"],
                    "call_sid": data.get("call_sid"),
                    "direction": data.get("direction") or "outbound",
                    "created_at": data["created_at"],
                    "contact_type": contact_type,
                    "contact_id": contact_id,
                    "contact_name": name,
                    "contact_phone": data.get("contact_phone"),
                    "call_context": data.get("call_context") or "direct",
                    "employee_name": employee_name,
                    "open_obligation_id": ob.get("id") if ob else None,
                })
            return {"items": items, "total": len(items)}

    # ── Submission ───────────────────────────────────────────────────────

    async def submit_outcome(
        self,
        current_user: dict[str, Any],
        req,
        *,
        idempotency_key: Optional[str] = None,
    ) -> dict[str, Any]:
        key = _clean(idempotency_key) or _clean(getattr(req, "submission_id", None)) or str(uuid.uuid4())
        async with transaction(self.db) as conn:
            ctx = await self._ctx(conn, current_user)
            actor_id = ctx["operator_id"]
            call = await self._find_call(
                conn, call_id=req.call_id, call_sid=req.call_sid, for_update=True
            )
            org = await self._authorize_view(call, ctx)
            call_id = call["id"]

            existing = await conn.fetchrow(
                """
                SELECT * FROM call_outcome_submissions
                WHERE COALESCE(organization_id, '') = COALESCE($1, '')
                  AND idempotency_key = $2
                LIMIT 1
                """,
                org, key,
            )
            if existing:
                if existing.get("call_log_id") != call_id:
                    raise PostCallConflict("Idempotency key was already used for a different call")
                stored = json.loads(existing["result_json"])
                stored["idempotent_replay"] = True
                return stored

            previous = call.get("business_outcome")
            previous_source = call.get("business_outcome_source")
            if previous and previous_source == "employee" and not getattr(req, "correction", False):
                raise PostCallConflict(
                    "An outcome has already been recorded for this call; submit a correction instead"
                )
            if not (self._is_call_employee(call, ctx) or self._is_privileged(call, ctx)):
                raise PostCallForbidden("You are not authorized to record this call outcome")

            outcome = req.business_outcome
            meaningful = self._validate_outcome_rules(req)

            final_contact = await self._load_contact(conn, call)
            final_call = dict(call)
            open_ob = await self._find_open_obligation(
                conn, final_call, org, for_update=True
            )
            actions = list(req.actions or [])
            self._validate_actions(req, actions, final_call, final_contact, open_ob)

            now = _now_iso()
            results: dict[str, Any] = {
                "note_ids": [],
                "event_ids": [],
                "dismissed_obligation_ids": [],
            }
            warnings: list[str] = []

            # 1) Contact association/creation before meaningful/interaction actions.
            for action in actions:
                action_type = getattr(action, "type", "")
                if action_type == "associate_contact":
                    final_contact, final_call = await self._apply_associate_contact(
                        conn, final_call, final_contact, action, ctx, org
                    )
                    results["associated_contact"] = {
                        "contact_type": action.contact_type,
                        "contact_id": action.contact_id,
                    }
                elif action_type == "create_contact":
                    final_contact, final_call = await self._apply_create_contact(
                        conn, final_call, final_contact, action, ctx, org, now
                    )
                    results["created_contact"] = {
                        "contact_type": action.contact_type,
                        "contact_id": final_contact["id"],
                    }
                    results["associated_contact"] = results["created_contact"]

            contact_type = (final_contact or {}).get("_contact_type") or self._contact_identity(final_call)[0]
            contact_id = (final_contact or {}).get("id") or self._contact_identity(final_call)[1]

            # 2) Phone classification.
            for action in actions:
                if getattr(action, "type", "") == "classify_phone":
                    results["classification_id"] = await self._apply_classification(
                        conn, final_call, final_contact, action, ctx, org, now
                    )

            # 3) Outcome on call_logs (authoritative) + compatibility mirror.
            await conn.execute(
                """
                UPDATE call_logs
                SET business_outcome = $2,
                    business_outcome_source = 'employee',
                    outcome_state = 'recorded',
                    outcome_recorded_at = $3,
                    outcome_recorded_by_operator_id = $4,
                    disposition = $5
                WHERE id = $1
                """,
                call_id, outcome, now, actor_id,
                LEGACY_DISPOSITION_MIRROR.get(outcome),
            )

            # 3b) Derive Phase 3 work state (initial outreach, retry count,
            # last outcome). Ledger-based reconciliation keeps corrections
            # idempotent; provider failure (`failed`) never consumes outreach.
            if contact_type and contact_id:
                from work.state import record_call_outcome

                await record_call_outcome(
                    conn,
                    entity_type=contact_type,
                    entity_id=str(contact_id),
                    organization_id=org,
                    outcome=outcome,
                    source_call_log_id=str(call_id),
                    source_key=f"call:{call_id}",
                    completed_at=final_call.get("created_at") or now,
                )

            # 4) Append-only communication note linked to call (+ obligation).
            note_body = _clean(req.note)
            if note_body:
                note = await CommunicationNoteService(conn).create_note(
                    organization_id=org,
                    author_operator_id=actor_id,
                    body=note_body,
                    call_log_id=call_id,
                    obligation_id=(open_ob or {}).get("id"),
                    contact_type=contact_type,
                    contact_id=contact_id,
                )
                results["note_ids"].append(note["id"])

            # 5) Callback resolution / requested callback obligation.
            cb_obligation_id = (open_ob or {}).get("id")
            cb_state = (open_ob or {}).get("state")
            for action in actions:
                if getattr(action, "type", "") == "callback_resolution":
                    ob, resolved_choice, event_id = await self._apply_callback_resolution(
                        conn, final_call, current_user, action, outcome, meaningful
                    )
                    cb_obligation_id = ob.get("id")
                    cb_state = ob.get("state")
                    results["callback_obligation_id"] = cb_obligation_id
                    results["callback_obligation_state"] = cb_state
                    results["callback_resolution"] = resolved_choice
                    if event_id:
                        results["callback_event_id"] = event_id

            if outcome == "requested_callback" and not any(
                getattr(a, "type", "") == "callback_resolution" for a in actions
            ):
                ob, event_id = await self._apply_requested_callback(
                    conn, final_call, final_contact, current_user, req, meaningful, org
                )
                cb_obligation_id = ob.get("id")
                cb_state = ob.get("state")
                results["callback_obligation_id"] = cb_obligation_id
                results["callback_obligation_state"] = cb_state
                if event_id:
                    results["callback_event_id"] = event_id
                    results["callback_resolution"] = "schedule_next"
                else:
                    results["callback_resolution"] = "keep_outstanding"

            # 6) Do Not Contact (suppression + entity flag + obligation dismissal).
            for action in actions:
                if getattr(action, "type", "") == "do_not_contact":
                    suppression_id, dismissed = await self._apply_dnc(
                        conn, final_call, final_contact, current_user, action, org, now
                    )
                    results["suppression_id"] = suppression_id
                    results["dismissed_obligation_ids"] = dismissed
                    if cb_obligation_id in dismissed:
                        results["callback_obligation_id"] = cb_obligation_id
                        results["callback_obligation_state"] = "dismissed"
                        results["callback_resolution"] = "dismiss"

            # 7) Relationship updates / lead assignment.
            for action in actions:
                action_type = getattr(action, "type", "")
                if action_type == "relationship_update":
                    results["relationship_change"] = await self._apply_relationship_update(
                        conn, final_call, final_contact, action, ctx, org, now
                    )
                elif action_type == "assign_representative":
                    try:
                        results["lead_assigned_operator_id"] = await self._apply_lead_assignment(
                            conn, final_call, final_contact, action, ctx, org, current_user
                        )
                    except OwnershipForbiddenError as exc:
                        raise PostCallForbidden(str(exc)) from exc
                    except (OwnershipReasonRequiredError, OwnershipTargetInvalidError) as exc:
                        raise PostCallValidation(str(exc)) from exc

            # 8) Scheduled follow-ups / appointments.
            for action in actions:
                if getattr(action, "type", "") == "schedule_event":
                    event = await self._apply_schedule_event(
                        conn, final_call, action, ctx, org, now
                    )
                    results["event_ids"].append(event["id"])

            # 9) Meaningful interaction (exactly one source-linked record per call).
            meaningful_created = False
            meaningful_id = None
            meaningful_effective = bool(meaningful and contact_type and contact_id)
            if meaningful and not (contact_type and contact_id):
                warnings.append(
                    "Meaningful conversation was not recorded because the caller is not associated with a contact."
                )
            if meaningful_effective:
                record = await record_meaningful_interaction(
                    conn,
                    entity_type=contact_type,
                    entity_id=contact_id,
                    organization_id=org,
                    source_type="call",
                    source_id=final_call.get("call_sid") or call_id,
                    notes=note_body,
                    logged_by_operator_id=actor_id,
                    occurred_at=final_call.get("created_at"),
                )
                meaningful_id = record.get("id")
                meaningful_created = bool(record.get("inserted"))
                if not meaningful_created and meaningful_id is None:
                    existing_mi = await conn.fetchrow(
                        """
                        SELECT id FROM contact_meaningful_interactions
                        WHERE source_type = 'call' AND source_id = ANY($1::TEXT[])
                        LIMIT 1
                        """,
                        [final_call.get("call_sid") or call_id, call_id],
                    )
                    meaningful_id = existing_mi["id"] if existing_mi else None

            response = {
                "call_id": call_id,
                "call_sid": final_call.get("call_sid"),
                "previous_outcome": previous,
                "business_outcome": outcome,
                "business_outcome_label": CALL_OUTCOME_LABELS[outcome],
                "business_outcome_source": "employee",
                "outcome_state": "recorded",
                "outcome_recorded_at": now,
                "outcome_recorded_by_operator_id": actor_id,
                "meaningful_interaction": meaningful_effective,
                "meaningful_interaction_id": meaningful_id,
                "meaningful_created": meaningful_created,
                "idempotent_replay": False,
                "actions": results,
                "warnings": warnings,
            }

            submission_id = str(uuid.uuid4())
            payload_json = req.model_dump(mode="json")
            await conn.execute(
                """
                INSERT INTO call_outcome_submissions (
                    id, organization_id, call_log_id, call_sid, idempotency_key,
                    submission_type, actor_operator_id, business_outcome,
                    previous_outcome, previous_outcome_source, correction_reason,
                    meaningful_confirmed, payload_json, result_json, created_at
                )
                VALUES ($1,$2,$3,$4,$5,'submission',$6,$7,$8,$9,NULL,$10,$11,$12,$13)
                """,
                submission_id, org, call_id, final_call.get("call_sid"), key,
                actor_id, outcome, previous, previous_source,
                1 if meaningful else 0,
                json.dumps(payload_json), json.dumps(response), now,
            )
            return response

    def _validate_outcome_rules(self, req) -> bool:
        outcome = req.business_outcome
        if outcome not in CALL_OUTCOMES:
            raise PostCallValidation("Unsupported business outcome")
        confirmed = bool(getattr(req, "meaningful_confirmed", False))
        if confirmed and outcome not in MEANINGFUL_CONFIRMABLE_OUTCOMES:
            raise PostCallValidation(
                "Explicit meaningful confirmation is only supported for Requested Callback and Not Interested"
            )
        return compute_meaningful(outcome, confirmed)

    def _validate_actions(
        self,
        req,
        actions: list[Any],
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        open_ob: Optional[dict[str, Any]],
    ) -> None:
        outcome = req.business_outcome
        contact_type, _ = self._contact_identity(call)
        if contact is None and contact_type is None:
            contact_type = None
        singular_types = {
            "relationship_update", "assign_representative", "callback_resolution",
            "do_not_contact", "associate_contact", "create_contact", "classify_phone",
        }
        seen_counts: dict[str, int] = {}
        dnc_actions = []
        resolution_actions = []
        for action in actions:
            action_type = getattr(action, "type", "")
            seen_counts[action_type] = seen_counts.get(action_type, 0) + 1
            if action_type in singular_types and seen_counts[action_type] > 1:
                raise PostCallValidation(f"Only one {action_type} action is allowed")
            if action_type == "do_not_contact":
                dnc_actions.append(action)
            elif action_type == "callback_resolution":
                resolution_actions.append(action)
            elif action_type == "relationship_update":
                if contact_type not in ("agent", "buyer"):
                    raise PostCallValidation(
                        "Relationship status updates apply only to agents and buyers"
                    )
                if action.contact_type and action.contact_type != contact_type:
                    raise PostCallValidation(
                        "Relationship update contact type does not match this call"
                    )
            elif action_type == "assign_representative":
                if contact_type != "lead":
                    raise PostCallValidation(
                        "Assigned representative updates apply only to seller prospect leads"
                    )
            elif action_type == "schedule_event":
                if getattr(action, "purpose", "follow_up") == "callback":
                    raise PostCallValidation(
                        "Use callback resolution or Requested Callback to schedule callback obligations"
                    )
            elif action_type in ("associate_contact", "create_contact"):
                if contact_type:
                    raise PostCallValidation(
                        "Contact association is only available for unknown callers"
                    )
                if action.contact_type and action.contact_type not in ("lead", "agent", "buyer"):
                    raise PostCallValidation("Unsupported contact type")
            elif action_type == "classify_phone":
                # Manager/admin enforcement for spam/vendor happens in the
                # applier with the actor context.
                pass

        if outcome == "do_not_contact":
            if not dnc_actions:
                raise PostCallValidation(
                    "Explicit Do Not Contact confirmation is required with this outcome"
                )
            if resolution_actions:
                raise PostCallValidation(
                    "Do Not Contact automatically dismisses applicable callbacks; do not also choose a callback resolution"
                )
        elif dnc_actions:
            raise PostCallValidation(
                "The Do Not Contact action is only valid with the Do Not Contact outcome"
            )

        if open_ob is not None:
            if outcome in CALLBACK_RESOLVING_OUTCOMES and not resolution_actions:
                raise PostCallValidation(
                    "An explicit callback resolution choice is required for this connected callback call"
                )
            if outcome not in CALLBACK_RESOLVING_OUTCOMES and resolution_actions:
                raise PostCallValidation(
                    "Callback resolution is not applicable to this outcome"
                )
        elif resolution_actions:
            raise PostCallValidation("No outstanding callback obligation was found for this call")

        for action in resolution_actions:
            if outcome == "requested_callback" and action.resolution == "resolve":
                raise PostCallValidation(
                    "Requested Callback requires Schedule Next or Keep Outstanding, not Resolve"
                )
            if outcome == "requested_callback" and action.resolution == "dismiss":
                raise PostCallValidation(
                    "Requested Callback requires Schedule Next or Keep Outstanding, not Dismiss"
                )

    # ── Action appliers ──────────────────────────────────────────────────

    async def _apply_associate_contact(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        if contact is not None:
            raise PostCallConflict("This call is already associated with a contact")
        table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[action.contact_type]
        entity = await conn.fetchrow(
            f"""
            SELECT * FROM {table}
            WHERE id = $1 AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            action.contact_id, org,
        )
        if entity is None:
            raise PostCallValidation("Selected contact was not found in this organization")
        if ctx.get("is_admin") is False:
            if action.contact_type == "lead" and not ctx.get("prospect_scope"):
                raise PostCallForbidden("You do not have access to seller prospects")
            if action.contact_type == "agent" and not ctx.get("agent_scope"):
                raise PostCallForbidden("You do not have access to agents")
            if action.contact_type == "buyer" and not ctx.get("buyer_scope"):
                raise PostCallForbidden("You do not have access to buyers")
        data = dict(entity)
        data["_contact_type"] = action.contact_type
        name = (
            data.get("full_name") or data.get("owner_name")
            or call.get("contact_name_snapshot") or "Unknown caller"
        )
        contact_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[
            action.contact_type
        ]
        clear_sql = ", ".join(
            f"{c} = NULL" for c in ("lead_id", "agent_id", "buyer_id") if c != contact_col
        )
        await conn.execute(
            f"""
            UPDATE call_logs
            SET {clear_sql}, {contact_col} = $2,
                organization_id = COALESCE(organization_id, $3),
                contact_name_snapshot = COALESCE(contact_name_snapshot, $4)
            WHERE id = $1
            """,
            call["id"], action.contact_id, org, name,
        )
        call["lead_id"] = action.contact_id if action.contact_type == "lead" else None
        call["agent_id"] = action.contact_id if action.contact_type == "agent" else None
        call["buyer_id"] = action.contact_id if action.contact_type == "buyer" else None
        call["organization_id"] = call.get("organization_id") or org
        call["contact_name_snapshot"] = call.get("contact_name_snapshot") or name
        return data, call

    async def _apply_create_contact(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
        now: str,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        if contact is not None:
            raise PostCallConflict("This call is already associated with a contact")
        if ctx.get("is_admin") is False:
            if action.contact_type == "lead" and not ctx.get("prospect_scope"):
                raise PostCallForbidden("You do not have permission to create seller prospects")
            if action.contact_type == "agent" and not ctx.get("agent_scope"):
                raise PostCallForbidden("You do not have permission to create agents")
            if action.contact_type == "buyer" and not ctx.get("buyer_scope"):
                raise PostCallForbidden("You do not have permission to create buyers")
        raw_phone = call.get("contact_phone") or call.get("contact_phone_key")
        formatted_phone = format_phone(raw_phone) or raw_phone
        if not phone_key(raw_phone or ""):
            raise PostCallValidation("A phone number is required to create a contact from this call")
        resolved = await PhoneIdentityService(conn).resolve(
            raw_phone, organization_id=org
        )
        matches = resolved.get("matches") or []
        if matches and not action.confirm_duplicate:
            raise PostCallConflict(
                "A contact already uses this phone number. Associate the existing contact or confirm duplicate creation."
            )
        actor_id = ctx["operator_id"]
        acquisition = {
            "acquisition_method": ACQUISITION_INBOUND,
            "acquisition_source": "Phone",
            "acquired_by_operator_id": actor_id,
            "acquisition_evidence_key": f"call_outcome:{call['id']}",
        }
        new_contact_id = None
        if action.contact_type == "lead":
            lead_data = {
                "owner_name": action.full_name or formatted_phone,
                "owner_phone": formatted_phone,
                "address": action.address,
                "lead_source": action.lead_source or "Other",
            }
            try:
                new_contact_id, _created = await LeadService(conn).create_lead(
                    lead_data,
                    organization_id=org,
                    acquisition_metadata={"phone": formatted_phone, "call_log_id": call["id"]},
                    **acquisition,
                )
            except ValueError as exc:
                raise PostCallValidation(str(exc)) from exc
        elif action.contact_type == "agent":
            from agents.service import AgentService

            agent_data = {
                "full_name": action.full_name,
                "phone": formatted_phone,
                "email": action.email,
                "brokerage": action.brokerage,
                "source": "manual",
            }
            try:
                new_contact_id = await AgentService(conn).create_agent(
                    agent_data,
                    organization_id=org,
                    acquisition_metadata={"phone": formatted_phone, "call_log_id": call["id"]},
                    **acquisition,
                )
            except Exception as exc:
                raise PostCallValidation(str(exc) or "Unable to create agent") from exc
        else:
            from buyers.service import BuyerService

            try:
                buyer = await BuyerService(conn).create_buyer(
                    full_name=action.full_name,
                    phone=formatted_phone,
                    email=action.email,
                    markets=action.markets,
                    source="manual",
                    is_nationwide=action.is_nationwide,
                    organization_id=org,
                    acquisition_metadata={"phone": formatted_phone, "call_log_id": call["id"]},
                    **acquisition,
                )
            except ValueError as exc:
                raise PostCallValidation(str(exc)) from exc
            if not buyer:
                raise PostCallValidation("Unable to create buyer")
            new_contact_id = buyer["id"]
        table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[action.contact_type]
        row = await conn.fetchrow(f"SELECT * FROM {table} WHERE id = $1", new_contact_id)
        data = dict(row)
        data["_contact_type"] = action.contact_type
        contact_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[
            action.contact_type
        ]
        clear_sql = ", ".join(
            f"{c} = NULL" for c in ("lead_id", "agent_id", "buyer_id") if c != contact_col
        )
        await conn.execute(
            f"""
            UPDATE call_logs
            SET {clear_sql}, {contact_col} = $2,
                organization_id = COALESCE(organization_id, $3)
            WHERE id = $1
            """,
            call["id"], new_contact_id, org,
        )
        call["lead_id"] = new_contact_id if action.contact_type == "lead" else None
        call["agent_id"] = new_contact_id if action.contact_type == "agent" else None
        call["buyer_id"] = new_contact_id if action.contact_type == "buyer" else None
        call["organization_id"] = call.get("organization_id") or org
        call["contact_name_snapshot"] = (
            data.get("full_name") or data.get("owner_name")
            or call.get("contact_name_snapshot")
        )
        return data, call

    async def _apply_classification(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
        now: str,
    ) -> Optional[str]:
        if action.classification in ("spam", "vendor") and not (
            ctx.get("is_admin") or ctx.get("is_manager") or ctx.get("role") == "manager"
        ):
            raise PostCallForbidden("Managers or administrators must apply spam/vendor classifications")
        pk = call.get("contact_phone_key") or phone_key(call.get("contact_phone") or "")
        if not pk:
            raise PostCallValidation("A phone number is required to classify this call")
        if not org:
            raise PostCallValidation("Organization is required to classify this phone number")
        target_type = None
        target_id = None
        if action.classification == "wrong_number":
            contact_type, contact_id = self._contact_identity(call)
            if not (contact_type and contact_id):
                raise PostCallValidation(
                    "Associate the caller with a contact before classifying a wrong-number association"
                )
            target_type, target_id = contact_type, contact_id
        existing = await conn.fetchrow(
            """
            SELECT * FROM communication_phone_classifications
            WHERE organization_id = $1 AND phone_key = $2
              AND classification = $3 AND cleared_at IS NULL
              AND COALESCE(entity_type, '') = COALESCE($4, '')
              AND COALESCE(entity_id, '') = COALESCE($5, '')
            LIMIT 1
            """,
            org, pk, action.classification, target_type, target_id,
        )
        if existing:
            await conn.execute(
                """
                UPDATE communication_phone_classifications
                SET notes = COALESCE($2, notes), updated_at = $3
                WHERE id = $1
                """,
                existing["id"], action.notes, now,
            )
            return existing["id"]
        classification_id = str(uuid.uuid4())
        await conn.execute(
            """
            INSERT INTO communication_phone_classifications (
                id, organization_id, phone_key, classification,
                entity_type, entity_id, notes, created_by_operator_id,
                created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
            """,
            classification_id, org, pk, action.classification,
            target_type, target_id, action.notes, ctx["operator_id"], now,
        )
        return classification_id

    async def _apply_callback_resolution(
        self,
        conn,
        call: dict[str, Any],
        current_user: dict[str, Any],
        action,
        outcome: str,
        meaningful: bool,
    ) -> tuple[dict[str, Any], str, Optional[str]]:
        service = CallbackService(conn)
        org = call.get("organization_id")
        obligation = await self._find_open_obligation(
            conn,
            call,
            org,
            obligation_id=action.obligation_id,
            for_update=True,
        )
        if obligation is None:
            raise PostCallValidation("No outstanding callback obligation was found for this call")
        obligation_id = obligation["id"]
        successful_contact = outcome != "wrong_number"
        resolution = action.resolution
        if resolution == "resolve":
            await service.resolve(
                obligation_id,
                current_user,
                reason=action.notes or f"Call outcome: {CALL_OUTCOME_LABELS.get(outcome, outcome)}",
                note=action.notes,
                channel="call",
                source_type="call_log",
                source_id=call["id"],
                successful_contact=successful_contact,
            )
        elif resolution == "keep_outstanding":
            await service.keep_outstanding(
                obligation_id,
                current_user,
                KeepOutstandingRequest(
                    call_sid=call.get("call_sid"),
                    successful_contact=successful_contact,
                    note=action.notes,
                ),
            )
        elif resolution == "schedule_next":
            await service.schedule_callback(
                obligation_id,
                current_user,
                scheduled_for=action.scheduled_for,
                timezone_name=action.timezone or "UTC",
                notes=action.notes,
                assigned_operator_id=action.assigned_operator_id,
                successful_contact=successful_contact,
                successful_contact_call_sid=call.get("call_sid") or call["id"],
                reschedule=obligation.get("state") == "scheduled",
            )
        elif resolution == "dismiss":
            await service.dismiss(
                obligation_id,
                current_user,
                reason=action.dismissal_reason,
                notes=action.notes,
            )
        fresh = await conn.fetchrow(
            "SELECT * FROM communication_obligations WHERE id = $1", obligation_id
        )
        ob = dict(fresh) if fresh else obligation
        return ob, resolution, ob.get("scheduled_event_id")

    async def _apply_requested_callback(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        current_user: dict[str, Any],
        req,
        meaningful: bool,
        org: Optional[str],
        *,
        successful_contact: bool = True,
    ) -> tuple[dict[str, Any], Optional[str]]:
        raw_phone = call.get("contact_phone") or call.get("contact_phone_key") or (
            contact.get("phone") or contact.get("owner_phone") if contact else None
        )
        if not raw_phone or not phone_key(raw_phone):
            raise PostCallValidation("A phone number is required to create a callback obligation")
        if not org:
            raise PostCallValidation("Organization is required to create a callback obligation")
        contact_type, contact_id = self._contact_identity(call)
        scheduled_for = _clean(getattr(req, "requested_callback_scheduled_for", None))
        timezone_name = _clean(getattr(req, "requested_callback_timezone", None)) or "UTC"
        requested_assignee = _clean(getattr(req, "requested_callback_assignee_id", None))
        notes = _clean(getattr(req, "note", None))
        service = CallbackService(conn)

        # Reuse an existing open callback obligation for this phone/contact/call
        # instead of creating a duplicate (important for corrections and retried
        # submissions).
        existing_ob = await self._find_open_obligation(
            conn, call, org, for_update=True
        )
        if existing_ob is not None:
            obligation_id = existing_ob["id"]
            await service._link_source(
                conn,
                existing_ob,
                source_type="call_log",
                source_id=call["id"],
                source_role="requested_callback",
                occurred_at=call.get("created_at"),
                actor_id=current_user.get("operator_id"),
            )
        else:
            owner_id = call.get("relationship_owner_operator_id_at_call")
            if contact:
                owner_id = owner_id or contact.get("owner_operator_id") or contact.get(
                    "assigned_representative_id"
                )
            assignment_source = "relationship_owner" if owner_id else "manual"
            if not owner_id:
                owner_id = current_user.get("operator_id")
            result = await service._create_or_merge_callback_on_conn(
                conn,
                organization_id=org,
                phone=raw_phone,
                contact_type=contact_type,
                contact_id=contact_id,
                context_key=f"{contact_type}:{contact_id}" if contact_type and contact_id else "",
                owner_operator_id=owner_id,
                assignment_source=assignment_source,
                source_type="call_log",
                source_id=call["id"],
                source_role="requested_callback",
                occurred_at=call.get("created_at"),
                origin="requested_callback",
                actor_id=current_user.get("operator_id"),
                metadata={
                    "call_sid": call.get("call_sid"),
                    "requested_from_outcome": True,
                },
            )
            obligation_id = result.get("obligation_id")
            if not obligation_id:
                if result.get("skip_reason"):
                    raise PostCallValidation(
                        "A callback obligation could not be created because this phone is classified as non-actionable"
                    )
                raise PostCallValidation("Unable to create the callback obligation")
            fresh = await conn.fetchrow(
                "SELECT * FROM communication_obligations WHERE id = $1 FOR UPDATE",
                obligation_id,
            )
            existing_ob = (
                dict(fresh)
                if fresh
                else {"id": obligation_id, "state": "needs_callback"}
            )

        if scheduled_for:
            try:
                await service.schedule_callback(
                    obligation_id,
                    current_user,
                    scheduled_for=scheduled_for,
                    timezone_name=timezone_name,
                    notes=notes,
                    assigned_operator_id=requested_assignee,
                    successful_contact=successful_contact,
                    successful_contact_call_sid=call.get("call_sid") or call["id"],
                    reschedule=existing_ob.get("state") == "scheduled",
                )
            except ObligationConflict as exc:
                raise PostCallConflict(str(exc) or "Callback scheduling conflict") from exc
            except ObligationForbidden as exc:
                raise PostCallForbidden(str(exc) or "Callback scheduling is not authorized") from exc
            except ObligationInvalid as exc:
                raise PostCallValidation(str(exc) or "Callback scheduling is invalid") from exc
        elif requested_assignee:
            existing_ob = await self._assign_obligation_on_conn(
                conn, existing_ob, requested_assignee, current_user, org
            )

        fresh = await conn.fetchrow(
            "SELECT * FROM communication_obligations WHERE id = $1", obligation_id
        )
        ob = dict(fresh) if fresh else existing_ob
        event_id = ob.get("scheduled_event_id")
        return ob, event_id

    async def _validate_requested_assignee(
        self,
        conn,
        assignee_id: str,
        org: Optional[str],
        contact_type: Optional[str],
    ) -> None:
        service = CallbackService(conn)
        try:
            await service._validate_assignee(
                conn,
                assignee_id,
                org,
                {"contact_type": contact_type, "organization_id": org},
            )
        except ObligationInvalid as exc:
            raise PostCallValidation(str(exc)) from exc

    async def _assign_obligation_on_conn(
        self,
        conn,
        ob: dict[str, Any],
        assignee_id: str,
        current_user: dict[str, Any],
        org: Optional[str],
    ) -> dict[str, Any]:
        previous_assignee = ob.get("assigned_operator_id")
        if not assignee_id or assignee_id == previous_assignee:
            return ob
        service = CallbackService(conn)
        ctx = await service._ctx(current_user)
        organizational_id = ob.get("organization_id") or org
        try:
            await service._validate_assignee(
                conn, assignee_id, organizational_id, ob
            )
        except ObligationInvalid as exc:
            raise PostCallValidation(str(exc)) from exc
        if not service._can_manage_assignment(ctx, ob):
            raise PostCallForbidden("You are not authorized to change the callback's assignee")
        actor_id = current_user.get("operator_id")
        if (
            previous_assignee is None
            and not ctx.get("is_admin")
            and not ctx.get("is_manager")
            and assignee_id != actor_id
        ):
            raise PostCallForbidden("Employees must claim an unassigned callback themselves")
        source = (
            "queue"
            if previous_assignee is None
            else ("delegated" if previous_assignee == actor_id else "manual")
        )
        now = _now_iso()
        await conn.execute(
            """
            UPDATE communication_obligations
            SET assigned_operator_id = $2,
                assignment_source = $3,
                assigned_at = $4,
                assigned_by_operator_id = $5
            WHERE id = $1
            """,
            ob["id"], assignee_id, source, now, actor_id,
        )
        await service._event(
            conn,
            ob,
            "assigned" if previous_assignee is None else "reassigned",
            actor_id,
            from_state=ob.get("state"),
            to_state=ob.get("state"),
            previous_assignee_operator_id=previous_assignee,
            new_assignee_operator_id=assignee_id,
            reason=source,
            metadata={"via": "outcome_correction"},
        )
        updated = dict(ob)
        updated["assigned_operator_id"] = assignee_id
        updated["assignment_source"] = source
        return updated

    async def _apply_dnc(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        current_user: dict[str, Any],
        action,
        org: Optional[str],
        now: str,
    ) -> tuple[Optional[str], list[str]]:
        role = str(current_user.get("role") or "").lower()
        if role not in ("admin", "manager"):
            # Authorized employees within call scope may record DNC; no
            # generalized suppression administration permission is granted.
            pass
        raw_phone = call.get("contact_phone") or call.get("contact_phone_key") or (
            contact.get("phone") or contact.get("owner_phone") if contact else None
        )
        if not raw_phone or not phone_key(raw_phone):
            raise PostCallValidation("A phone number is required to apply Do Not Contact")
        if not org:
            raise PostCallValidation("Organization is required to apply Do Not Contact")
        actor_id = current_user.get("operator_id")
        reason_text = _clean(action.reason) or "Contact requested no further communication"
        suppression = await CommunicationEligibilityService(conn).record_suppression(
            channel=SUPPRESSION_CHANNEL_ALL,
            address=raw_phone,
            reason="do_not_contact",
            source="phase2d_call_outcome",
            scope=SCOPE_ALL,
            organization_id=org,
            entity_type="call_log",
            entity_id=call["id"],
            created_by=actor_id,
        )
        suppression_id = (suppression or {}).get("id")
        contact_type, contact_id = self._contact_identity(call)
        if contact_type and contact_id:
            table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[contact_type]
            await conn.execute(
                f"""
                UPDATE {table}
                SET do_not_contact = 1, updated_at = $3
                WHERE id = $1 AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                contact_id, org, now,
            )
        # Dismiss applicable outstanding callback obligations for this phone/contact.
        pk = call.get("contact_phone_key") or phone_key(raw_phone)
        rows = await conn.fetch(
            """
            SELECT * FROM communication_obligations
            WHERE organization_id = $1
              AND kind = 'callback'
              AND state = ANY($2::TEXT[])
              AND (
                phone_key = $3
                OR ($4::TEXT IS NOT NULL AND contact_type = $4 AND contact_id = $5)
              )
            ORDER BY id
            FOR UPDATE
            """,
            org, list(OPEN_OBLIGATION_STATES), pk, contact_type, contact_id,
        )
        service = CallbackService(conn)
        dismissed: list[str] = []
        for row in rows or []:
            ob = dict(row)
            await service._dismiss_on_conn(
                conn,
                ob,
                actor_id=actor_id,
                reason="do_not_contact",
                notes=reason_text,
                now=now,
                source="do_not_contact",
            )
            dismissed.append(ob["id"])
        return suppression_id, dismissed

    async def _apply_relationship_update(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
        now: str,
    ) -> dict[str, Any]:
        contact_type, contact_id = self._contact_identity(call)
        if contact_type not in ("agent", "buyer") or not contact_id:
            raise PostCallValidation("Relationship updates require an agent or buyer contact")
        table = "agents" if contact_type == "agent" else "buyers"
        existing = await conn.fetchrow(
            f"SELECT * FROM {table} WHERE id = $1 AND deleted_at IS NULL",
            contact_id,
        )
        if existing is None:
            raise PostCallValidation("Contact was not found")
        try:
            result = await apply_relationship_status_change(
                conn,
                entity_type=ENTITY_AGENT if contact_type == "agent" else ENTITY_BUYER,
                entity_id=contact_id,
                organization_id=org,
                existing=dict(existing),
                new_status=action.status,
                actor_operator_id=ctx["operator_id"],
                actor_role=ctx.get("role"),
                actor_username=ctx.get("username"),
                reason=action.reason,
                notes=action.notes,
                trigger_source="call_outcome",
                source_call_log_id=call["id"],
                now=now,
            )
        except ValueError as exc:
            raise PostCallValidation(str(exc)) from exc
        return {
            "entity_type": contact_type,
            "entity_id": contact_id,
            "previous_status": result.get("previous_status"),
            "new_status": result.get("status"),
            "changed": bool(result.get("changed")),
            "ownership_assigned": bool(result.get("ownership_assigned")),
        }

    async def _apply_lead_assignment(
        self,
        conn,
        call: dict[str, Any],
        contact: Optional[dict[str, Any]],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
        current_user: dict[str, Any],
    ) -> Optional[str]:
        contact_type, lead_id = self._contact_identity(call)
        if contact_type != "lead" or not lead_id:
            raise PostCallValidation("Assigned representative updates require a seller prospect lead")
        if action.operator_id:
            assignee = await conn.fetchrow(
                """
                SELECT id FROM operators
                WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                action.operator_id, org,
            )
            if assignee is None:
                raise PostCallValidation("Assignee must be an active employee in this organization")
        scoped_ids = await get_scoped_operator_ids(current_user, conn)
        await LeadService(conn).update_lead_assignment(
                lead_id,
                action.operator_id,
                actor_operator_id=ctx.get("operator_id"),
                actor_role=ctx.get("role"),
                organization_id=org,
                scoped_operator_ids=scoped_ids,
                trigger_source="call_outcome",
                reason="Assigned from call outcome",
            )
        return action.operator_id

    async def _apply_schedule_event(
        self,
        conn,
        call: dict[str, Any],
        action,
        ctx: dict[str, Any],
        org: Optional[str],
        now: str,
    ) -> dict[str, Any]:
        contact_type, contact_id = self._contact_identity(call)
        if not contact_type or not contact_id:
            raise PostCallValidation(
                "Associate or create a contact before scheduling a follow-up or appointment"
            )
        if action.assigned_operator_id:
            assignee = await conn.fetchrow(
                """
                SELECT id FROM operators
                WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                action.assigned_operator_id, org,
            )
            if assignee is None:
                raise PostCallValidation("Assignee must be an active employee in this organization")
        data = CreateEventRequest(
            lead_id=contact_id if contact_type == "lead" else None,
            agent_id=contact_id if contact_type == "agent" else None,
            buyer_id=contact_id if contact_type == "buyer" else None,
            event_time=action.event_time,
            notes=action.notes,
            event_purpose=action.purpose,
            source_call_log_id=call["id"],
        )
        try:
            event = await EventService(conn).create_event(
                data,
                operator_id=ctx.get("username"),
                organization_id=org,
                actor_operator_id=ctx.get("operator_id"),
                assigned_operator_id=action.assigned_operator_id,
            )
        except ValueError as exc:
            raise PostCallValidation(str(exc)) from exc
        return event

    # ── Corrections ──────────────────────────────────────────────────────

    async def correct_outcome(
        self,
        current_user: dict[str, Any],
        *,
        call_id: Optional[str] = None,
        call_sid: Optional[str] = None,
        req,
        idempotency_key: Optional[str] = None,
    ) -> dict[str, Any]:
        key = _clean(idempotency_key) or str(uuid.uuid4())
        async with transaction(self.db) as conn:
            ctx = await self._ctx(conn, current_user)
            actor_id = ctx["operator_id"]
            call = await self._find_call(
                conn, call_id=call_id, call_sid=call_sid, for_update=True
            )
            org = await self._authorize_view(call, ctx)
            call_id = call["id"]

            existing = await conn.fetchrow(
                """
                SELECT * FROM call_outcome_submissions
                WHERE COALESCE(organization_id, '') = COALESCE($1, '')
                  AND idempotency_key = $2
                LIMIT 1
                """,
                org, key,
            )
            if existing:
                if existing.get("call_log_id") != call_id:
                    raise PostCallConflict("Idempotency key was already used for a different call")
                stored = json.loads(existing["result_json"])
                stored["idempotent_replay"] = True
                return stored

            previous = call.get("business_outcome")
            previous_source = call.get("business_outcome_source")
            if not previous:
                raise PostCallValidation("This call has no recorded outcome to correct")
            is_recorder = call.get("outcome_recorded_by_operator_id") == actor_id
            is_privileged = self._is_privileged(call, ctx)
            is_call_employee = self._is_call_employee(call, ctx)
            allowed = bool(
                is_recorder
                or is_privileged
                or (is_call_employee and previous_source != "employee")
            )
            if not allowed:
                raise PostCallForbidden("You are not authorized to correct this call outcome")

            outcome = req.business_outcome
            if outcome not in CALL_OUTCOMES:
                raise PostCallValidation("Unsupported business outcome")
            confirmed = getattr(req, "meaningful_confirmed", False)
            if confirmed and outcome not in MEANINGFUL_CONFIRMABLE_OUTCOMES:
                raise PostCallValidation(
                    "Explicit meaningful confirmation is only supported for Requested Callback and Not Interested"
                )
            if outcome == previous and req.meaningful_confirmed is None:
                raise PostCallConflict("The corrected outcome matches the current outcome")
            meaningful = (
                compute_meaningful(outcome, bool(confirmed))
                if req.meaningful_confirmed is not None or outcome != previous
                else compute_meaningful(previous, bool(confirmed))
            )
            now = _now_iso()
            contact = await self._load_contact(conn, call)
            contact_type = (contact or {}).get("_contact_type") or self._contact_identity(call)[0]
            contact_id = (contact or {}).get("id") or self._contact_identity(call)[1]

            # ── Correction side effects (DNC / Requested Callback) ────────
            # Reuse the submission appliers inside this same transaction so
            # suppression, entity flags, callback dismissal, obligation
            # creation/linking, scheduling, and audit commit or roll back
            # atomically. Independent actions are never reversed here.
            correction_actions = list(getattr(req, "actions", []) or [])
            dnc_actions = [
                a for a in correction_actions if getattr(a, "type", "") == "do_not_contact"
            ]
            other_actions = [
                a for a in correction_actions if getattr(a, "type", "") != "do_not_contact"
            ]
            if other_actions:
                raise PostCallValidation(
                    "Corrections only support explicit Do Not Contact confirmation"
                )
            if outcome == "do_not_contact":
                if len(dnc_actions) != 1:
                    raise PostCallValidation(
                        "Explicit Do Not Contact confirmation is required with this correction"
                    )
            elif dnc_actions:
                raise PostCallValidation(
                    "The Do Not Contact action is only valid when correcting to Do Not Contact"
                )
            requested_callback_fields_set = any(
                getattr(req, field, None) is not None
                for field in (
                    "requested_callback_scheduled_for",
                    "requested_callback_timezone",
                    "requested_callback_assignee_id",
                )
            )
            if outcome != "requested_callback" and requested_callback_fields_set:
                raise PostCallValidation(
                    "Requested callback scheduling fields are only valid when correcting "
                    "the outcome to Requested Callback"
                )

            actions_result: dict[str, Any] = {}
            if outcome == "do_not_contact":
                suppression_id, dismissed_ids = await self._apply_dnc(
                    conn, call, contact, current_user, dnc_actions[0], org, now
                )
                actions_result["suppression_id"] = suppression_id
                actions_result["dismissed_obligation_ids"] = dismissed_ids
            elif outcome == "requested_callback":
                req_call_ob, callback_event_id = await self._apply_requested_callback(
                    conn,
                    call,
                    contact,
                    current_user,
                    req,
                    meaningful,
                    org,
                    successful_contact=False,
                )
                requested_scheduled = _clean(
                    getattr(req, "requested_callback_scheduled_for", None)
                )
                actions_result["callback_obligation_id"] = req_call_ob.get("id")
                actions_result["callback_obligation_state"] = req_call_ob.get("state")
                actions_result["callback_event_id"] = callback_event_id
                actions_result["callback_resolution"] = (
                    "schedule_next" if requested_scheduled else "keep_outstanding"
                )

            await conn.execute(
                """
                UPDATE call_logs
                SET business_outcome = $2,
                    business_outcome_source = 'employee',
                    outcome_state = 'recorded',
                    outcome_recorded_at = $3,
                    outcome_recorded_by_operator_id = $4,
                    disposition = $5
                WHERE id = $1
                """,
                call_id, outcome, now, actor_id, LEGACY_DISPOSITION_MIRROR.get(outcome),
            )
            # Phase 3 correction: reconcile the canonical call ledger so
            # corrected outcomes update last outcome/retry counts chronologically.
            if contact_type and contact_id:
                from work.state import record_call_outcome

                await record_call_outcome(
                    conn,
                    entity_type=contact_type,
                    entity_id=str(contact_id),
                    organization_id=org,
                    outcome=outcome,
                    source_call_log_id=str(call_id),
                    source_key=f"call:{call_id}",
                    completed_at=call.get("created_at") or now,
                )

            meaningful_id = None
            meaningful_created = False
            if meaningful and contact_type and contact_id:
                record = await record_meaningful_interaction(
                    conn,
                    entity_type=contact_type,
                    entity_id=contact_id,
                    organization_id=org,
                    source_type="call",
                    source_id=call.get("call_sid") or call_id,
                    occurred_at=call.get("created_at"),
                    logged_by_operator_id=actor_id,
                )
                meaningful_id = record.get("id")
                meaningful_created = bool(record.get("inserted"))
                if not meaningful_created and meaningful_id is None:
                    existing_mi = await conn.fetchrow(
                        """
                        SELECT id FROM contact_meaningful_interactions
                        WHERE source_type = 'call' AND source_id = ANY($1::TEXT[])
                        LIMIT 1
                        """,
                        [call.get("call_sid") or call_id, call_id],
                    )
                    meaningful_id = existing_mi["id"] if existing_mi else None
            elif not meaningful and contact_type and contact_id:
                # Correct derived meaningful attribution without touching
                # independent appointments, relationship changes, or suppressions.
                deleted = await conn.execute(
                    """
                    DELETE FROM contact_meaningful_interactions
                    WHERE source_type = 'call' AND source_id = ANY($1::TEXT[])
                    """,
                    [call.get("call_sid") or call_id, call_id],
                )
                if deleted and not deleted.endswith(" 0"):
                    await conn.execute(
                        """
                        UPDATE call_logs SET meaningful_interaction = 0
                        WHERE id = $1
                        """,
                        call_id,
                    )
                    if contact_type in ("agent", "buyer"):
                        table = "agents" if contact_type == "agent" else "buyers"
                        await conn.execute(
                            f"""
                            UPDATE {table}
                            SET last_meaningful_interaction_at = (
                                SELECT MAX(occurred_at)
                                FROM contact_meaningful_interactions
                                WHERE entity_type = $2 AND entity_id = $1
                            ),
                            updated_at = $3
                            WHERE id = $1 AND deleted_at IS NULL
                            """,
                            contact_id, contact_type, now,
                        )

            response = {
                "call_id": call_id,
                "call_sid": call.get("call_sid"),
                "previous_outcome": previous,
                "business_outcome": outcome,
                "business_outcome_label": CALL_OUTCOME_LABELS[outcome],
                "business_outcome_source": "employee",
                "outcome_state": "recorded",
                "outcome_recorded_at": now,
                "outcome_recorded_by_operator_id": actor_id,
                "meaningful_interaction": bool(meaningful and contact_type and contact_id),
                "meaningful_interaction_id": meaningful_id,
                "meaningful_created": meaningful_created,
                "idempotent_replay": False,
                "actions": actions_result,
                "warnings": [],
                "correction_reason": req.reason,
            }
            await conn.execute(
                """
                INSERT INTO call_outcome_submissions (
                    id, organization_id, call_log_id, call_sid, idempotency_key,
                    submission_type, actor_operator_id, business_outcome,
                    previous_outcome, previous_outcome_source, correction_reason,
                    meaningful_confirmed, payload_json, result_json, created_at
                )
                VALUES ($1,$2,$3,$4,$5,'correction',$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """,
                str(uuid.uuid4()), org, call_id, call.get("call_sid"), key,
                actor_id, outcome, previous, previous_source, req.reason,
                1 if meaningful else 0,
                json.dumps(req.model_dump(mode="json")), json.dumps(response), now,
            )
            return response

    # ── Automatic technical outcomes ─────────────────────────────────────

    async def record_automatic_technical_outcome(
        self,
        call_sid: str,
        outcome: str,
        *,
        source: str = "provider",
        apply_queue_mechanics: bool = True,
    ) -> dict[str, Any]:
        """Record a reliable technical outcome exactly once.

        Never overwrites an employee-confirmed outcome. Queue mechanics only
        run for queue-context calls (never ad-hoc/direct/callback/inbound).
        """
        if outcome not in TECHNICAL_OUTCOMES:
            raise PostCallValidation("Automatic technical outcome is not supported")
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT * FROM call_logs WHERE call_sid = $1 FOR UPDATE",
                call_sid,
            )
            if row is None:
                return {"status": "not_found", "call_sid": call_sid}
            call = dict(row)
            if call.get("business_outcome_source") == "employee" and call.get("business_outcome"):
                return {
                    "status": "skipped_employee_outcome",
                    "call_id": call["id"],
                    "business_outcome": call.get("business_outcome"),
                }
            if call.get("business_outcome"):
                # Heal work state for automatic outcomes recorded before the
                # canonical ledger existed; idempotent by call_logs id.
                if call.get("business_outcome_source") != "employee":
                    existing_ct = (
                        "lead" if call.get("lead_id") else
                        "agent" if call.get("agent_id") else
                        "buyer" if call.get("buyer_id") else None
                    )
                    existing_cid = call.get("lead_id") or call.get("agent_id") or call.get("buyer_id")
                    if existing_ct and existing_cid and call.get("business_outcome") in TECHNICAL_OUTCOMES:
                        from work.state import record_call_outcome
                        await record_call_outcome(
                            conn,
                            entity_type=existing_ct,
                            entity_id=str(existing_cid),
                            organization_id=call.get("organization_id"),
                            outcome=call["business_outcome"],
                            source_call_log_id=str(call["id"]),
                            source_key=f"call:{call['id']}",
                            completed_at=call.get("created_at"),
                        )
                return {
                    "status": "already_recorded",
                    "call_id": call["id"],
                    "business_outcome": call.get("business_outcome"),
                    "business_outcome_source": call.get("business_outcome_source"),
                }
            now = _now_iso()
            await conn.execute(
                """
                UPDATE call_logs
                SET business_outcome = $2,
                    business_outcome_source = $3,
                    outcome_state = 'recorded',
                    outcome_recorded_at = $4,
                    outcome_recorded_by_operator_id = NULL,
                    disposition = $5
                WHERE id = $1
                """,
                call["id"], outcome, source, now, LEGACY_DISPOSITION_MIRROR.get(outcome),
            )
            # Phase 3 correction: all automatic technical outcomes (including
            # busy/voicemail/no_answer/failed) feed the canonical call-ledger
            # work state exactly once using the call_logs id as source key.
            contact_type = (
                "lead" if call.get("lead_id") else
                "agent" if call.get("agent_id") else
                "buyer" if call.get("buyer_id") else None
            )
            contact_id = (
                call.get("lead_id") or call.get("agent_id") or call.get("buyer_id")
            )
            if contact_type and contact_id:
                from work.state import record_call_outcome

                await record_call_outcome(
                    conn,
                    entity_type=contact_type,
                    entity_id=str(contact_id),
                    organization_id=call.get("organization_id"),
                    outcome=outcome,
                    source_call_log_id=str(call["id"]),
                    source_key=f"call:{call['id']}",
                    completed_at=call.get("created_at") or now,
                )

            mechanics_applied = False
            call_context = call.get("call_context") or "direct"
            valid_context = call_context if call_context in CALL_CONTEXTS else "direct"
            from core.feature_flags import work_queues_enabled
            if (
                apply_queue_mechanics
                and not work_queues_enabled()
                and valid_context == "queue"
                and outcome in QUEUE_OUTCOMES
            ):
                await self._apply_technical_queue_mechanics(conn, call, outcome, now)
                mechanics_applied = True
            return {
                "status": "recorded",
                "call_id": call["id"],
                "business_outcome": outcome,
                "business_outcome_source": source,
                "queue_mechanics_applied": mechanics_applied,
            }

    async def _apply_technical_queue_mechanics(
        self, conn, call: dict[str, Any], outcome: str, now: str
    ) -> None:
        """Mirror the legacy No Answer / AMD Voicemail Drop queue behavior once."""
        org = call.get("organization_id")
        actor_id = call.get("initiated_by_operator_id")
        if call.get("lead_id"):
            lead = await conn.fetchrow(
                "SELECT id, list_id FROM leads WHERE id = $1 AND deleted_at IS NULL",
                call["lead_id"],
            )
            if lead is not None:
                current_list = lead.get("list_id")
                if current_list == FACEBOOK_LIST_ID or current_list == FACEBOOK_NO_ANSWER_LIST_ID:
                    target = FACEBOOK_NO_ANSWER_LIST_ID
                else:
                    target = PROSPECT_NO_ANSWER_LIST_ID
                await conn.execute(
                    """
                    UPDATE leads
                    SET list_id = $2, updated_at = $3
                    WHERE id = $1 AND deleted_at IS NULL
                    """,
                    lead["id"], target, now,
                )
        elif call.get("agent_id"):
            agent_id = call["agent_id"]
            if outcome == "no_answer":
                from agents.service import AgentService

                await AgentService(conn).record_no_answer(
                    agent_id, organization_id=org
                )
            else:
                agent = await conn.fetchrow(
                    "SELECT id, list_id FROM agents WHERE id = $1 AND deleted_at IS NULL",
                    agent_id,
                )
                if agent is not None:
                    prev_list = agent.get("list_id")
                    await conn.execute(
                        """
                        UPDATE agents
                        SET list_id = $2, last_contacted_at = $3, updated_at = $3
                        WHERE id = $1 AND deleted_at IS NULL
                        """,
                        agent_id, "agent-no-answer-list", now,
                    )
                    if prev_list and prev_list != "agent-no-answer-list":
                        try:
                            from agents.service import prune_empty_auto_list

                            await prune_empty_auto_list(conn, prev_list)
                        except Exception:
                            logger.debug("auto list prune skipped", exc_info=True)
        elif call.get("buyer_id"):
            buyer_id = call["buyer_id"]
            if outcome == "no_answer":
                from buyers.service import BuyerService

                await BuyerService(conn).record_no_answer(
                    buyer_id, organization_id=org
                )
            else:
                await conn.execute(
                    """
                    UPDATE buyers
                    SET list_id = $2,
                        no_answer_count = no_answer_count + 1,
                        last_contacted_at = $3,
                        updated_at = $3
                    WHERE id = $1 AND deleted_at IS NULL
                    """,
                    buyer_id, BUYER_NO_ANSWER_LIST_ID, now,
                )
