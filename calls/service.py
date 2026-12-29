"""
backend/calls/service.py

Phase 2B centralized Calls read service.

Why:
- The legacy call-logs endpoint is entity-bound, uses mixed legacy attribution,
  and restricts non-admins to rows whose operator_id is their own username.
  That hides unassigned missed calls, relationship-owned calls handled by a
  teammate, and inbound-only coverage work.
- This service owns organization-scoped pagination, visibility, search/filters,
  call details, grouped outstanding callback reads, and recording
  authorization for the Calls workspace.

Phase boundaries:
- Phase 2B is read-only for obligations. It never creates, assigns, resolves,
  or dismisses callback work.
- Legacy dispositions are mapped to display result codes without fabricating
  historical business outcomes.
"""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Optional

from calls.constants import (
    CALL_OUTCOME_LABELS,
    CALL_OUTCOMES,
    CALL_RESPONSIBILITY_FILTERS,
    CALL_VIEWS,
    CONTACT_TYPE_LABELS,
    CONTACT_TYPES,
    DIRECTIONS,
    OUTCOME_STATE_FILTERS,
    RELATIONSHIP_STATUSES,
    RESOLUTION_STATUS_FILTERS,
)
from communications.identity import PhoneIdentityService
from communications.notes import CommunicationNoteService
from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_scoped_operator_ids,
)
from core.phone import phone_key
from markets.geography import parse_market_text

CALLBACK_ACTIVE_SQL = "('needs_callback', 'scheduled')"


class CallsForbidden(Exception):
    pass


class CallsNotFound(Exception):
    pass


class CallQueryInvalid(Exception):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _operator_name(alias: str) -> str:
    return (
        f"COALESCE(NULLIF(TRIM(CONCAT_WS(' ', {alias}.first_name, {alias}.last_name)), ''), "
        f"{alias}.username)"
    )


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _parse_bound(value: Optional[str], *, end: bool) -> Optional[str]:
    if not value:
        return None
    text = value.strip()
    if not text:
        return None
    try:
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            d = date.fromisoformat(text)
            dt = datetime.combine(
                d, time.max if end else time.min, tzinfo=timezone.utc
            )
            return dt.isoformat()
        normalized = text.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError as exc:
        raise CallQueryInvalid(f"Invalid date value: {value}") from exc


def _bool(value: Any) -> bool:
    return bool(value)


def recording_access_decision(
    *,
    row: dict[str, Any],
    role: str,
    operator_id: Optional[str],
    organization_id: Optional[str],
    username: Optional[str],
    scoped_operator_ids: Optional[list[str]],
    scoped_usernames: Optional[list[str]],
    agent_access: bool,
    buyer_access: bool,
    prospect_access: bool,
) -> bool:
    """Shared recording authorization for detail responses and audio route.

    Preserves organization, domain, and operator/team scoping. Assignment alone
    never grants recording access, and unlinked/unknown recordings are admin
    only (unless a dedicated review permission is introduced later).
    """
    contact_type = row.get("contact_type")
    if not contact_type:
        if row.get("agent_id"):
            contact_type = "agent"
        elif row.get("buyer_id"):
            contact_type = "buyer"
        elif row.get("lead_id"):
            contact_type = "lead"
    effective_org = row.get("effective_organization_id") or row.get("organization_id")

    if role == ROLE_ADMIN:
        if organization_id:
            return bool(effective_org) and effective_org == organization_id
        return True

    if not contact_type:
        return False
    if organization_id:
        if not effective_org or effective_org != organization_id:
            return False
    if contact_type == "agent" and not agent_access:
        return False
    if contact_type == "buyer" and not buyer_access:
        return False
    if contact_type == "lead" and not prospect_access:
        return False

    ids = set(scoped_operator_ids or [])
    usernames = {str(u).lower() for u in (scoped_usernames or []) if u}
    if username:
        usernames.add(str(username).lower())
    if operator_id:
        ids.add(operator_id)

    if row.get("initiated_by_operator_id") in ids:
        return True
    if row.get("answered_by_operator_id") in ids:
        return True
    legacy = row.get("legacy_operator_id", row.get("operator_id"))
    if legacy and str(legacy).lower() in usernames:
        return True
    return False


class CallService:
    def __init__(self, db):
        self.db = db

    # ── Access context ───────────────────────────────────────────────────

    async def _context(self, current_user: dict[str, Any]) -> dict[str, Any]:
        role = str(current_user.get("role") or "").lower()
        if role not in (ROLE_ADMIN, ROLE_MANAGER, "employee"):
            raise CallsForbidden("Calls access requires an active operator role")

        operator_id = current_user.get("operator_id")
        organization_id = current_user.get("organization_id")
        username = current_user.get("username") or current_user.get("sub")
        agent_scope = role == ROLE_ADMIN or bool(current_user.get("agent_dialer_access"))
        buyer_scope = role == ROLE_ADMIN or bool(current_user.get("buyer_dialer_access"))
        prospect_scope = (
            role == ROLE_ADMIN or bool(current_user.get("prospect_dialer_access"))
        )
        inbound_eligible = role == ROLE_ADMIN or bool(
            current_user.get("receives_inbound_calls")
        )
        if not (agent_scope or buyer_scope or prospect_scope or inbound_eligible):
            raise CallsForbidden(
                "You do not have access to the Calls workspace. Contact your administrator."
            )

        scoped_ids = (
            None
            if role == ROLE_ADMIN
            else await get_scoped_operator_ids(current_user, self.db)
        )
        if role == ROLE_ADMIN:
            team_ids: list[str] = []
        else:
            team_ids = list(scoped_ids or ([operator_id] if operator_id else []))
            if operator_id and operator_id not in team_ids:
                team_ids.append(operator_id)

        team_usernames: list[str] = []
        if team_ids:
            rows = await self.db.fetch(
                "SELECT id, username FROM operators WHERE id = ANY($1::TEXT[])",
                team_ids,
            )
            team_usernames = [
                str(r["username"]) for r in rows or [] if r.get("username")
            ]
        if username and str(username) not in team_usernames:
            team_usernames.append(str(username))

        allowed_contact_types = set()
        if agent_scope:
            allowed_contact_types.add("agent")
        if buyer_scope:
            allowed_contact_types.add("buyer")
        if prospect_scope:
            allowed_contact_types.add("lead")

        return {
            "role": role,
            "is_admin": role == ROLE_ADMIN,
            "is_manager": role == ROLE_MANAGER,
            "operator_id": operator_id,
            "organization_id": organization_id,
            "username": username,
            "agent_scope": agent_scope,
            "buyer_scope": buyer_scope,
            "prospect_scope": prospect_scope,
            "inbound_eligible": inbound_eligible,
            "allowed_contact_types": allowed_contact_types,
            "team_ids": team_ids,
            "team_usernames": team_usernames,
        }

    def _can_view_contact_domain(self, contact_type: Optional[str], ctx: dict) -> bool:
        if ctx["is_admin"]:
            return True
        if contact_type is None:
            return ctx["inbound_eligible"]
        return contact_type in ctx["allowed_contact_types"]

    def _contact_context_restricted(self, row: dict, ctx: dict) -> bool:
        if ctx["is_admin"]:
            return False
        contact_type = row.get("contact_type")
        if contact_type is None:
            return False
        return contact_type not in ctx["allowed_contact_types"]

    # ── SQL builders ─────────────────────────────────────────────────────

    def _actual_call_cte(self) -> str:
        rel_owner_expr = """
            CASE
                WHEN cl.agent_id IS NOT NULL THEN a.owner_operator_id
                WHEN cl.buyer_id IS NOT NULL THEN b.assigned_representative_id
                WHEN cl.lead_id IS NOT NULL THEN COALESCE(
                    NULLIF(l.assigned_representative_id, ''), la.owner_operator_id
                )
                ELSE NULL
            END
        """
        contact_type_expr = """
            CASE
                WHEN cl.agent_id IS NOT NULL THEN 'agent'
                WHEN cl.buyer_id IS NOT NULL THEN 'buyer'
                WHEN cl.lead_id IS NOT NULL THEN 'lead'
                ELSE NULL
            END
        """
        contact_name_expr = """
            CASE
                WHEN cl.agent_id IS NOT NULL THEN
                    COALESCE(NULLIF(cl.contact_name_snapshot, ''), NULLIF(a.full_name, ''), 'Agent')
                WHEN cl.buyer_id IS NOT NULL THEN
                    COALESCE(NULLIF(cl.contact_name_snapshot, ''), NULLIF(b.full_name, ''), 'Buyer')
                WHEN cl.lead_id IS NOT NULL THEN
                    COALESCE(NULLIF(cl.contact_name_snapshot, ''), NULLIF(l.owner_name, ''), NULLIF(l.address, ''), 'Seller prospect')
                ELSE 'Unknown caller'
            END
        """
        relationship_status_expr = """
            CASE
                WHEN cl.agent_id IS NOT NULL THEN a.connection_status
                WHEN cl.buyer_id IS NOT NULL THEN b.relationship_status
                ELSE NULL
            END
        """
        result_code_expr = """
            CASE
                WHEN cl.inbound_handling = 'forwarded_unconfirmed' THEN 'forwarded_unconfirmed'
                WHEN cl.inbound_handling = 'forwarded_confirmed' THEN 'forwarded_confirmed'
                WHEN cl.business_outcome IS NOT NULL THEN cl.business_outcome
                WHEN cl.disposition = 'No Answer (VM Drop)' THEN 'voicemail'
                WHEN cl.disposition IN ('Answered', 'Follow-up') THEN 'answered'
                WHEN cl.disposition = 'No Answer' THEN 'no_answer'
                WHEN cl.disposition = 'missed' THEN 'missed'
                WHEN cl.disposition = 'busy' THEN 'busy'
                WHEN cl.provider_status = 'missed' THEN 'missed'
                WHEN cl.provider_status = 'busy' THEN 'busy'
                WHEN cl.provider_status = 'no_answer' THEN 'no_answer'
                WHEN cl.provider_status = 'failed' THEN 'failed'
                WHEN cl.provider_status = 'canceled' THEN 'canceled'
                WHEN cl.provider_status IN ('initiated', 'ringing', 'in_progress') THEN 'in_progress'
                WHEN COALESCE(cl.duration, 0) > 0 THEN 'answered'
                WHEN cl.answered_at IS NOT NULL OR cl.answered_by_operator_id IS NOT NULL THEN 'answered'
                ELSE 'unknown'
            END
        """
        is_answered_expr = """
            COALESCE((
                COALESCE(cl.inbound_handling, '') NOT IN (
                    'forwarded_unconfirmed', 'forwarded_confirmed', 'voicemail'
                )
                AND (
                    cl.answered_at IS NOT NULL
                    OR cl.answered_by_operator_id IS NOT NULL
                    OR COALESCE(cl.duration, 0) > 0
                    OR COALESCE(cl.disposition, '') IN ('Answered', 'Follow-up')
                    OR COALESCE(cl.business_outcome, '') IN (
                        'brief_contact', 'productive_conversation', 'requested_callback',
                        'not_interested', 'do_not_contact', 'wrong_number'
                    )
                )
            ), FALSE)
        """
        return f"""
        WITH base AS (
            SELECT
                cl.id,
                cl.call_sid,
                cl.direction,
                cl.created_at,
                COALESCE(cl.duration, 0)::INTEGER AS duration,
                cl.operator_id AS legacy_operator_id,
                cl.initiated_by_operator_id,
                cl.answered_by_operator_id,
                cl.business_outcome,
                cl.business_outcome_source,
                cl.outcome_state,
                cl.outcome_recorded_at,
                cl.outcome_recorded_by_operator_id,
                cl.call_context,
                cl.provider_status,
                cl.disposition AS legacy_disposition,
                cl.recording_sid,
                cl.recording_duration,
                cl.inbound_handling,
                cl.forward_reviewed_at,
                cl.forward_reviewed_by_operator_id,
                cl.runtime_routing_stage,
                cl.meaningful_interaction,
                cl.contact_name_snapshot,
                cl.context_list_id,
                cl.lead_id,
                cl.agent_id,
                cl.buyer_id,
                COALESCE(cl.organization_id, l.organization_id, a.organization_id, b.organization_id)
                    AS effective_organization_id,
                COALESCE(cl.contact_phone, a.phone, b.phone, l.owner_phone) AS contact_phone,
                COALESCE(cl.contact_phone_key, a.phone_key, b.phone_key, l.owner_phone_key)
                    AS contact_phone_key,
                ({contact_type_expr}) AS contact_type,
                ({contact_name_expr}) AS contact_name,
                ({relationship_status_expr}) AS relationship_status,
                ({rel_owner_expr}) AS relationship_owner_id,
                ({result_code_expr}) AS result_code,
                ({is_answered_expr}) AS is_answered,
                l.address AS lead_address,
                l.city AS lead_city,
                l.state AS lead_state,
                l.kanban_stage AS lead_stage,
                l.lead_source AS lead_source,
                l.owner_name AS lead_owner_name,
                a.brokerage AS agent_brokerage,
                a.licensed_city AS agent_city,
                a.licensed_state AS agent_state
            FROM call_logs cl
            LEFT JOIN leads l ON l.id = cl.lead_id
            LEFT JOIN agents a ON a.id = cl.agent_id
            LEFT JOIN buyers b ON b.id = cl.buyer_id
            LEFT JOIN agents la ON la.id = l.agent_id
            WHERE ($1::TEXT IS NULL OR COALESCE(
                cl.organization_id, l.organization_id, a.organization_id, b.organization_id
            ) = $1)
        ),
        call_rows AS (
            SELECT
                b.*,
                {_operator_name('rel_owner')} AS relationship_owner_name,
                {_operator_name('outcome_op')} AS outcome_recorded_by_name,
                COALESCE(init_op.id, ans_op.id, legacy_op.id) AS employee_id,
                COALESCE(
                    {_operator_name('init_op')},
                    {_operator_name('ans_op')},
                    legacy_op.name
                ) AS employee_name,
                (
                    SELECT o.id
                    FROM communication_obligation_sources s
                    JOIN communication_obligations o ON o.id = s.obligation_id
                    WHERE s.source_type = 'call_log'
                      AND s.source_id = b.id
                      AND o.kind = 'callback'
                      AND o.state IN ('needs_callback', 'scheduled')
                    ORDER BY o.created_at ASC
                    LIMIT 1
                ) AS open_obligation_id,
                (
                    SELECT o.state
                    FROM communication_obligation_sources s
                    JOIN communication_obligations o ON o.id = s.obligation_id
                    WHERE s.source_type = 'call_log'
                      AND s.source_id = b.id
                      AND o.kind = 'callback'
                      AND o.state IN ('needs_callback', 'scheduled')
                    ORDER BY o.created_at ASC
                    LIMIT 1
                ) AS open_obligation_state
            FROM base b
            LEFT JOIN operators rel_owner ON rel_owner.id = b.relationship_owner_id
            LEFT JOIN operators outcome_op ON outcome_op.id = b.outcome_recorded_by_operator_id
            LEFT JOIN operators init_op ON init_op.id = b.initiated_by_operator_id
            LEFT JOIN operators ans_op ON ans_op.id = b.answered_by_operator_id
            LEFT JOIN LATERAL (
                SELECT o.id, {_operator_name('o')} AS name
                FROM operators o
                WHERE b.legacy_operator_id IS NOT NULL
                  AND LOWER(o.username) = LOWER(b.legacy_operator_id)
                ORDER BY (o.organization_id = b.effective_organization_id) DESC NULLS LAST,
                         o.created_at ASC
                LIMIT 1
            ) legacy_op ON TRUE
        ),
        enriched AS (
            SELECT
                cr.*,
                CASE
                    WHEN cr.direction = 'inbound'
                     AND NOT cr.is_answered
                     AND (
                        cr.result_code IN ('missed', 'busy', 'no_answer')
                        OR cr.provider_status IN ('missed', 'busy', 'no_answer')
                        OR cr.legacy_disposition IN ('missed', 'busy', 'No Answer')
                     )
                    THEN TRUE
                    ELSE FALSE
                END AS is_missed
            FROM call_rows cr
        )
        """

    class _Params:
        def __init__(self, initial: list[Any]):
            self.values = list(initial)

        def add(self, value: Any) -> str:
            self.values.append(value)
            return f"${len(self.values)}"

    def _visibility_clause(self, pb: "_Params", ctx: dict) -> str:
        if ctx["is_admin"]:
            return "TRUE"
        op = pb.add(ctx["operator_id"])
        username = pb.add(ctx["username"] or "")
        inbound = pb.add(ctx["inbound_eligible"])
        agent_scope = pb.add(ctx["agent_scope"])
        buyer_scope = pb.add(ctx["buyer_scope"])
        prospect_scope = pb.add(ctx["prospect_scope"])
        team_ids = pb.add(ctx["team_ids"])
        team_usernames = pb.add(ctx["team_usernames"])
        is_manager = pb.add(ctx["is_manager"])

        own = f"""(
            e.initiated_by_operator_id = {op}
            OR e.answered_by_operator_id = {op}
            OR LOWER(COALESCE(e.legacy_operator_id, '')) = LOWER({username})
        )"""
        unknown_inbound = f"(e.contact_type IS NULL AND {inbound})"
        domain = f"""(
            (e.contact_type = 'agent' AND {agent_scope})
            OR (e.contact_type = 'buyer' AND {buyer_scope})
            OR (e.contact_type = 'lead' AND {prospect_scope})
        )"""
        association = f"""(
            e.relationship_owner_id = ANY({team_ids}::TEXT[])
            OR EXISTS (
                SELECT 1
                FROM communication_obligation_sources s
                JOIN communication_obligations o ON o.id = s.obligation_id
                WHERE s.source_type = 'call_log' AND s.source_id = e.id
                  AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL}
                  AND (
                    o.assigned_operator_id = ANY({team_ids}::TEXT[])
                    OR o.assigned_operator_id IS NULL
                  )
            )
            OR (
                {is_manager} AND (
                    LOWER(COALESCE(e.legacy_operator_id, '')) = ANY({team_usernames}::TEXT[])
                    OR e.initiated_by_operator_id = ANY({team_ids}::TEXT[])
                    OR e.answered_by_operator_id = ANY({team_ids}::TEXT[])
                )
            )
        )"""
        return f"({own} OR {unknown_inbound} OR ({domain} AND {association}))"

    def _append_call_filters(
        self,
        pb: "_Params",
        ctx: dict,
        *,
        view: Optional[str] = None,
        responsibility: Optional[str] = None,
        operator_id: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        contact_type: Optional[str] = None,
        direction: Optional[str] = None,
        outcome: Optional[str] = None,
        outcome_state: Optional[str] = None,
        resolution_status: Optional[str] = None,
        campaign: Optional[str] = None,
        market: Optional[str] = None,
        relationship_status: Optional[str] = None,
        q: Optional[str] = None,
    ) -> list[str]:
        clauses: list[str] = []

        if view and view != "all":
            if view not in CALL_VIEWS:
                raise CallQueryInvalid("Unsupported call view")
            if view == "missed":
                clauses.append("e.is_missed = TRUE")
            elif view in ("inbound", "outbound"):
                p = pb.add(view)
                clauses.append(f"e.direction = {p}")
            elif view == "unknown":
                clauses.append("e.contact_type IS NULL")

        if responsibility and responsibility != "all":
            if responsibility not in CALL_RESPONSIBILITY_FILTERS:
                raise CallQueryInvalid("Unsupported responsibility filter")
            if responsibility == "employee" and not operator_id:
                raise CallQueryInvalid("operator_id is required for employee filtering")

            if responsibility in ("team", "employee"):
                target_id = operator_id if responsibility == "employee" else None
                if responsibility == "employee":
                    ids = [target_id] if target_id else []
                else:
                    ids = list(ctx["team_ids"])
                if not ctx["is_admin"] and any(
                    i not in set(ctx["team_ids"]) for i in ids
                ):
                    raise CallsForbidden(
                        "Selected employee is outside your authorized scope"
                    )

            if responsibility == "my_calls":
                op = pb.add(ctx["operator_id"])
                username = pb.add(ctx["username"] or "")
                clauses.append(
                    f"(e.initiated_by_operator_id = {op} OR e.answered_by_operator_id = {op} "
                    f"OR LOWER(COALESCE(e.legacy_operator_id, '')) = LOWER({username}))"
                )
            elif responsibility == "my_relationships":
                op = pb.add(ctx["operator_id"])
                clauses.append(f"e.relationship_owner_id = {op}")
            elif responsibility == "assigned_to_me":
                op = pb.add(ctx["operator_id"])
                clauses.append(
                    f"""EXISTS (
                        SELECT 1 FROM communication_obligation_sources s
                        JOIN communication_obligations o ON o.id = s.obligation_id
                        WHERE s.source_type = 'call_log' AND s.source_id = e.id
                          AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL}
                          AND o.assigned_operator_id = {op}
                    )"""
                )
            elif responsibility == "unassigned":
                clauses.append(
                    f"""EXISTS (
                        SELECT 1 FROM communication_obligation_sources s
                        JOIN communication_obligations o ON o.id = s.obligation_id
                        WHERE s.source_type = 'call_log' AND s.source_id = e.id
                          AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL}
                          AND o.assigned_operator_id IS NULL
                    )"""
                )
            elif responsibility in ("team", "employee"):
                if responsibility == "team":
                    ids_param = pb.add(list(ctx["team_ids"]))
                    names_param = pb.add(list(ctx["team_usernames"]))
                    clauses.append(
                        f"""(
                            e.initiated_by_operator_id = ANY({ids_param}::TEXT[])
                            OR e.answered_by_operator_id = ANY({ids_param}::TEXT[])
                            OR LOWER(COALESCE(e.legacy_operator_id, '')) = ANY({names_param}::TEXT[])
                            OR e.relationship_owner_id = ANY({ids_param}::TEXT[])
                            OR EXISTS (
                                SELECT 1 FROM communication_obligation_sources s
                                JOIN communication_obligations o ON o.id = s.obligation_id
                                WHERE s.source_type = 'call_log' AND s.source_id = e.id
                                  AND o.kind = 'callback' AND o.state IN {CALLBACK_ACTIVE_SQL}
                                  AND o.assigned_operator_id = ANY({ids_param}::TEXT[])
                            )
                        )"""
                    )
                else:
                    target = pb.add(operator_id)
                    clauses.append(
                        f"""(
                            e.initiated_by_operator_id = {target}
                            OR e.answered_by_operator_id = {target}
                            OR e.relationship_owner_id = {target}
                            OR LOWER(COALESCE(e.legacy_operator_id, '')) = LOWER(COALESCE((
                                SELECT username FROM operators WHERE id = {target}
                            ), ''))
                            OR EXISTS (
                                SELECT 1 FROM communication_obligation_sources s
                                JOIN communication_obligations o ON o.id = s.obligation_id
                                WHERE s.source_type = 'call_log' AND s.source_id = e.id
                                  AND o.kind = 'callback'
                                  AND o.state IN {CALLBACK_ACTIVE_SQL}
                                  AND o.assigned_operator_id = {target}
                            )
                        )"""
                    )

        if date_from:
            p = pb.add(_parse_bound(date_from, end=False))
            clauses.append(f"e.created_at >= {p}")
        if date_to:
            p = pb.add(_parse_bound(date_to, end=True))
            clauses.append(f"e.created_at <= {p}")

        if contact_type:
            if contact_type not in (*CONTACT_TYPES, "unknown"):
                raise CallQueryInvalid("Unsupported contact type")
            if contact_type == "unknown":
                clauses.append("e.contact_type IS NULL")
            else:
                if not self._can_view_contact_domain(contact_type, ctx):
                    raise CallsForbidden(
                        f"You do not have access to {contact_type} call history"
                    )
                p = pb.add(contact_type)
                clauses.append(f"e.contact_type = {p}")

        if direction:
            if direction not in DIRECTIONS:
                raise CallQueryInvalid("Unsupported direction")
            p = pb.add(direction)
            clauses.append(f"e.direction = {p}")

        if outcome:
            if outcome not in CALL_OUTCOMES:
                raise CallQueryInvalid("Unsupported business outcome")
            p = pb.add(outcome)
            clauses.append(f"e.business_outcome = {p}")

        if outcome_state:
            if outcome_state not in OUTCOME_STATE_FILTERS:
                raise CallQueryInvalid("Unsupported outcome state")
            p = pb.add(outcome_state)
            clauses.append(f"e.outcome_state = {p}")

        if resolution_status:
            if resolution_status not in RESOLUTION_STATUS_FILTERS:
                raise CallQueryInvalid("Unsupported resolution status")
            if resolution_status == "none":
                clauses.append(
                    """NOT EXISTS (
                        SELECT 1 FROM communication_obligation_sources s
                        JOIN communication_obligations o ON o.id = s.obligation_id
                        WHERE s.source_type = 'call_log' AND s.source_id = e.id
                    )"""
                )
            else:
                p = pb.add(resolution_status)
                clauses.append(
                    f"""EXISTS (
                        SELECT 1 FROM communication_obligation_sources s
                        JOIN communication_obligations o ON o.id = s.obligation_id
                        WHERE s.source_type = 'call_log' AND s.source_id = e.id
                          AND o.kind = 'callback' AND o.state = {p}
                    )"""
                )

        if campaign:
            p = pb.add(campaign)
            clauses.append(
                f"""(
                    e.context_list_id = {p}
                    OR (
                        e.contact_type IS NOT NULL AND (
                            EXISTS (
                                SELECT 1 FROM campaign_memberships cm
                                WHERE cm.entity_type = e.contact_type
                                  AND cm.entity_id = COALESCE(e.agent_id, e.buyer_id, e.lead_id)
                                  AND cm.campaign_list_id = {p}
                                  AND cm.removed_at IS NULL
                            )
                            OR EXISTS (
                                SELECT 1 FROM campaign_lists cml
                                WHERE cml.id = {p}
                                AND (
                                    (e.contact_type = 'agent' AND EXISTS (SELECT 1 FROM agents x WHERE x.id = e.agent_id AND x.list_id = {p}))
                                    OR (e.contact_type = 'buyer' AND EXISTS (SELECT 1 FROM buyers x WHERE x.id = e.buyer_id AND x.list_id = {p}))
                                    OR (e.contact_type = 'lead' AND EXISTS (SELECT 1 FROM leads x WHERE x.id = e.lead_id AND x.list_id = {p}))
                                )
                            )
                        )
                    )
                )"""
            )

        if market:
            parsed = parse_market_text(market)
            if not parsed:
                raise CallQueryInvalid("Invalid market. Use 'City, ST' or 'ST'.")
            city, state = parsed
            st = pb.add(state)
            city_p = pb.add(city)
            clauses.append(
                f"""(
                    (e.contact_type = 'lead' AND e.lead_state = {st}
                        AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(e.lead_city, '')) = LOWER({city_p})))
                    OR (e.contact_type = 'agent' AND e.agent_state = {st}
                        AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(e.agent_city, '')) = LOWER({city_p})))
                    OR (e.contact_type = 'buyer' AND EXISTS (
                        SELECT 1 FROM buyer_markets bm
                        WHERE bm.buyer_id = e.buyer_id AND bm.state = {st}
                          AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(bm.city, '')) = LOWER({city_p}))
                    ))
                )"""
            )

        if relationship_status:
            if relationship_status not in RELATIONSHIP_STATUSES:
                raise CallQueryInvalid("Unsupported relationship status")
            p = pb.add(relationship_status)
            clauses.append(f"e.relationship_status = {p}")

        if q and q.strip():
            text = q.strip()
            p = pb.add(f"%{_escape_like(text)}%")
            key = phone_key(text)
            if key:
                pk = pb.add(key)
                clauses.append(
                    f"(e.contact_name ILIKE {p} OR COALESCE(e.contact_phone, '') ILIKE {p} "
                    f"OR e.contact_phone_key = {pk})"
                )
            else:
                clauses.append(
                    f"(e.contact_name ILIKE {p} OR COALESCE(e.contact_phone, '') ILIKE {p})"
                )

        return clauses

    async def _validate_operator_filter(
        self, ctx: dict, responsibility: Optional[str], operator_id: Optional[str]
    ) -> None:
        if not operator_id:
            return
        if ctx["is_admin"]:
            row = await self.db.fetchrow(
                "SELECT id FROM operators WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)",
                operator_id,
                ctx["organization_id"],
            )
            if row is None:
                raise CallQueryInvalid("Selected employee was not found")
            return
        if operator_id not in set(ctx["team_ids"]):
            raise CallsForbidden("Selected employee is outside your authorized scope")

    # ── Public list endpoint ─────────────────────────────────────────────

    async def list_calls(
        self,
        current_user: dict[str, Any],
        *,
        page: int = 1,
        per_page: int = 25,
        view: str = "all",
        responsibility: str = "all",
        operator_id: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        contact_type: Optional[str] = None,
        direction: Optional[str] = None,
        outcome: Optional[str] = None,
        outcome_state: Optional[str] = None,
        resolution_status: Optional[str] = None,
        campaign: Optional[str] = None,
        market: Optional[str] = None,
        relationship_status: Optional[str] = None,
        q: Optional[str] = None,
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        await self._validate_operator_filter(ctx, responsibility, operator_id)

        if not date_from and not date_to:
            date_from = (
                datetime.now(timezone.utc) - timedelta(days=30)
            ).isoformat()

        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))

        pb = self._Params([ctx["organization_id"]])
        clauses = [
            self._visibility_clause(pb, ctx),
            *self._append_call_filters(
                pb,
                ctx,
                view=view,
                responsibility=responsibility,
                operator_id=operator_id,
                date_from=date_from,
                date_to=date_to,
                contact_type=contact_type,
                direction=direction,
                outcome=outcome,
                outcome_state=outcome_state,
                resolution_status=resolution_status,
                campaign=campaign,
                market=market,
                relationship_status=relationship_status,
                q=q,
            ),
        ]
        where_sql = " AND ".join(f"({c})" for c in clauses if c)
        cte_sql = self._actual_call_cte()

        count_row = await self.db.fetchrow(
            f"{cte_sql} SELECT COUNT(*)::INTEGER AS total FROM enriched e WHERE {where_sql}",
            *pb.values,
        )
        total = int((count_row or {}).get("total") or 0)

        required_pb = self._Params([ctx["organization_id"]])
        required_visibility = self._visibility_clause(required_pb, ctx)
        required_count_row = await self.db.fetchrow(
            f"{cte_sql} SELECT COUNT(*)::INTEGER AS total FROM enriched e "
            f"WHERE ({required_visibility}) AND e.outcome_state = 'required'",
            *required_pb.values,
        )
        outcome_required_count = int((required_count_row or {}).get("total") or 0)

        limit_p = pb.add(per_page)
        offset_p = pb.add((page - 1) * per_page)
        rows = await self.db.fetch(
            f"""
            {cte_sql}
            SELECT e.*
            FROM enriched e
            WHERE {where_sql}
            ORDER BY e.created_at DESC, e.id DESC
            LIMIT {limit_p} OFFSET {offset_p}
            """,
            *pb.values,
        )
        items = [self._row_to_call_item(dict(r), ctx) for r in rows or []]
        pages = math.ceil(total / per_page) if total else 0
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": pages,
            "outcome_required_count": outcome_required_count,
        }

    # ── Calls detail ─────────────────────────────────────────────────────

    async def get_call_detail(
        self, call_id: str, current_user: dict[str, Any]
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        pb = self._Params([ctx["organization_id"]])
        visibility = self._visibility_clause(pb, ctx)
        id_p = pb.add(call_id)
        cte = self._actual_call_cte()
        row = await self.db.fetchrow(
            f"""
            {cte}
            SELECT e.* FROM enriched e
            WHERE e.id = {id_p} AND {visibility}
            LIMIT 1
            """,
            *pb.values,
        )
        if row is None:
            exists = await self.db.fetchrow(
                """
                SELECT cl.id
                FROM call_logs cl
                LEFT JOIN leads l ON l.id = cl.lead_id
                LEFT JOIN agents a ON a.id = cl.agent_id
                LEFT JOIN buyers b ON b.id = cl.buyer_id
                WHERE cl.id = $1
                  AND ($2::TEXT IS NULL OR COALESCE(
                    cl.organization_id, l.organization_id, a.organization_id, b.organization_id
                  ) = $2)
                """,
                call_id,
                ctx["organization_id"],
            )
            if exists is None:
                raise CallsNotFound("Call not found")
            raise CallsForbidden("You are not authorized to view this call")

        row_dict = dict(row)
        call_item = self._row_to_call_item(row_dict, ctx)

        obligations = await self._call_obligations(call_id, ctx)
        notes = await CommunicationNoteService(self.db).list_for_call(
            call_id, ctx["organization_id"]
        )

        restricted = call_item["contact_context_restricted"]
        contact = await self._build_contact_context(row_dict, ctx, restricted)
        associated = {} if restricted else self._associated_context(row_dict)

        recent_calls: list[dict[str, Any]] = []
        recent_messages: list[dict[str, Any]] = []
        if not restricted:
            recent_calls = await self._recent_calls_for_row(row_dict, ctx)
            recent_messages = await self._recent_messages_for_row(row_dict, ctx)

        linked_actions = await self._call_linked_actions(
            call_id, row_dict.get("call_sid"), ctx
        )

        return {
            "call": call_item,
            "contact": contact,
            "notes": notes,
            "obligations": obligations,
            "recent_calls": recent_calls,
            "recent_messages": recent_messages,
            "associated_context": associated,
            "linked_actions": linked_actions,
        }

    async def _call_linked_actions(
        self, call_id: str, call_sid: Optional[str], ctx: dict
    ) -> dict[str, Any]:
        """Outcome-linked actions for the Calls detail timeline (Phase 2D)."""
        org = ctx.get("organization_id")

        async def _fetch(sql: str, *args: Any):
            try:
                return await self.db.fetch(sql, *args)
            except (NotImplementedError, AssertionError, AttributeError):
                return []

        events = await _fetch(
            """
            SELECT e.id, e.event_time, e.event_purpose, e.status, e.outcome_notes AS notes,
                   e.assigned_operator_id,
                   TRIM(COALESCE(ass_op.first_name, '') || ' ' || COALESCE(ass_op.last_name, ''))
                       AS assigned_operator_name,
                   e.booked_by_operator_id,
                   TRIM(COALESCE(book_op.first_name, '') || ' ' || COALESCE(book_op.last_name, ''))
                       AS booked_by_operator_name,
                   e.completed_by_operator_id, e.completed_at, e.no_show_at,
                   e.rescheduled_at, e.reschedule_count, e.created_at
            FROM events e
            LEFT JOIN operators ass_op ON ass_op.id = e.assigned_operator_id
            LEFT JOIN operators book_op ON book_op.id = e.booked_by_operator_id
            WHERE e.source_call_log_id = $1 AND e.deleted_at IS NULL
              AND ($2::TEXT IS NULL OR e.organization_id = $2)
            ORDER BY e.event_time ASC
            """,
            call_id, org,
        )
        relationship_changes = await _fetch(
            """
            SELECT h.id, h.entity_type, h.entity_id, h.previous_status, h.new_status,
                   h.reason, h.notes, h.changed_by_operator_id, h.created_at,
                   TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, ''))
                       AS changed_by_name
            FROM relationship_status_history h
            LEFT JOIN operators op ON op.id = h.changed_by_operator_id
            WHERE h.source_call_log_id = $1
              AND ($2::TEXT IS NULL OR h.organization_id = $2)
            ORDER BY h.created_at ASC
            """,
            call_id, org,
        )
        suppressions = await _fetch(
            """
            SELECT id, channel, scope, reason, created_at
            FROM communication_suppressions
            WHERE source_entity_type = 'call_log' AND source_entity_id = $1
              AND ($2::TEXT IS NULL OR organization_id = $2)
            ORDER BY created_at ASC
            """,
            call_id, org,
        )
        submissions = await _fetch(
            """
            SELECT s.id, s.submission_type, s.business_outcome, s.previous_outcome,
                   s.previous_outcome_source, s.correction_reason, s.actor_operator_id,
                   TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, ''))
                       AS actor_name,
                   s.created_at
            FROM call_outcome_submissions s
            LEFT JOIN operators op ON op.id = s.actor_operator_id
            WHERE s.call_log_id = $1
              AND ($2::TEXT IS NULL OR s.organization_id = $2)
            ORDER BY s.created_at ASC
            """,
            call_id, org,
        )
        meaningful_rows = await _fetch(
            """
            SELECT id, entity_type, entity_id, notes, logged_by_operator_id,
                   occurred_at, created_at
            FROM contact_meaningful_interactions
            WHERE source_type = 'call' AND source_id = ANY($1::TEXT[])
              AND ($2::TEXT IS NULL OR organization_id = $2)
            ORDER BY created_at ASC
            LIMIT 1
            """,
            [call_id, call_sid or call_id], org,
        )
        meaningful = dict(meaningful_rows[0]) if meaningful_rows else None

        def _rows(rows: Any) -> list[dict[str, Any]]:
            return [dict(r) for r in (rows or [])]

        return {
            "events": _rows(events),
            "relationship_changes": _rows(relationship_changes),
            "suppressions": _rows(suppressions),
            "outcome_submissions": _rows(submissions),
            "meaningful_interaction": meaningful,
        }

    # ── Needs callback grouped list (read-only) ──────────────────────────

    def _obligation_cte(self, *, include_terminal: bool = False) -> str:
        rel_owner_expr = """
            CASE
                WHEN o.contact_type = 'agent' THEN a.owner_operator_id
                WHEN o.contact_type = 'buyer' THEN b.assigned_representative_id
                WHEN o.contact_type = 'lead' THEN COALESCE(
                    NULLIF(l.assigned_representative_id, ''), la.owner_operator_id
                )
                ELSE NULL
            END
        """
        return f"""
        WITH items AS (
            SELECT
                o.*,
                COALESCE(
                    NULLIF(l.owner_name, ''), NULLIF(l.address, ''),
                    NULLIF(a.full_name, ''), NULLIF(b.full_name, ''), 'Unknown caller'
                ) AS contact_name,
                COALESCE(l.owner_phone, a.phone, b.phone) AS contact_phone,
                CASE
                    WHEN o.contact_type = 'agent' THEN a.connection_status
                    WHEN o.contact_type = 'buyer' THEN b.relationship_status
                    ELSE NULL
                END AS relationship_status,
                l.city AS lead_city,
                l.state AS lead_state,
                a.licensed_city AS agent_city,
                a.licensed_state AS agent_state,
                COALESCE(l.list_id, a.list_id, b.list_id) AS contact_list_id,
                t_assigned.username AS assigned_username
            FROM communication_obligations o
            LEFT JOIN leads l ON o.contact_type = 'lead' AND l.id = o.contact_id
            LEFT JOIN agents a ON o.contact_type = 'agent' AND a.id = o.contact_id
            LEFT JOIN buyers b ON o.contact_type = 'buyer' AND b.id = o.contact_id
            LEFT JOIN agents la ON la.id = l.agent_id
            LEFT JOIN operators t_assigned ON t_assigned.id = o.assigned_operator_id
            WHERE o.kind = 'callback'
              {"AND o.state IN ('needs_callback', 'scheduled')" if not include_terminal else "AND o.state IN ('needs_callback', 'scheduled', 'resolved', 'dismissed')"}
              AND ($1::TEXT IS NULL OR o.organization_id = $1)
        ),
        obligation_rows AS (
            SELECT
                i.*,
                {_operator_name('assigned_op')} AS assigned_operator_name,
                {_operator_name('rel_owner_op')} AS relationship_owner_name,
                CASE
                    WHEN i.scheduled_for IS NOT NULL AND i.scheduled_for < $2 THEN TRUE
                    ELSE FALSE
                END AS is_overdue
            FROM items i
            LEFT JOIN operators assigned_op ON assigned_op.id = i.assigned_operator_id
            LEFT JOIN operators rel_owner_op ON rel_owner_op.id = i.relationship_owner_id
        )
        """

    def _obligation_visibility_clause(
        self, pb: "_Params", ctx: dict, alias: str = "o"
    ) -> str:
        if ctx["is_admin"]:
            return "TRUE"
        inbound = pb.add(ctx["inbound_eligible"])
        agent_scope = pb.add(ctx["agent_scope"])
        buyer_scope = pb.add(ctx["buyer_scope"])
        prospect_scope = pb.add(ctx["prospect_scope"])
        team_ids = pb.add(ctx["team_ids"])
        return f"""(
            ({alias}.contact_type IS NULL AND {inbound})
            OR {alias}.assigned_operator_id = ANY({team_ids}::TEXT[])
            OR (
                {alias}.relationship_owner_id = ANY({team_ids}::TEXT[])
                AND (
                    ({alias}.contact_type = 'agent' AND {agent_scope})
                    OR ({alias}.contact_type = 'buyer' AND {buyer_scope})
                    OR ({alias}.contact_type = 'lead' AND {prospect_scope})
                )
            )
            OR (
                (
                    ({alias}.contact_type = 'agent' AND {agent_scope})
                    OR ({alias}.contact_type = 'buyer' AND {buyer_scope})
                    OR ({alias}.contact_type = 'lead' AND {prospect_scope})
                )
                AND {alias}.assigned_operator_id IS NULL
            )
        )"""

    def _append_obligation_filters(
        self,
        pb: "_Params",
        ctx: dict,
        *,
        responsibility: str = "all",
        operator_id: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        contact_type: Optional[str] = None,
        campaign: Optional[str] = None,
        market: Optional[str] = None,
        relationship_status: Optional[str] = None,
        q: Optional[str] = None,
    ) -> list[str]:
        clauses: list[str] = []
        if responsibility and responsibility != "all":
            if responsibility not in CALL_RESPONSIBILITY_FILTERS:
                raise CallQueryInvalid("Unsupported responsibility filter")
            if responsibility == "employee" and not operator_id:
                raise CallQueryInvalid("operator_id is required for employee filtering")
            if responsibility == "assigned_to_me":
                p = pb.add(ctx["operator_id"])
                clauses.append(f"o.assigned_operator_id = {p}")
            elif responsibility == "unassigned":
                clauses.append("o.assigned_operator_id IS NULL")
            elif responsibility == "team":
                p = pb.add(ctx["team_ids"])
                clauses.append(f"o.assigned_operator_id = ANY({p}::TEXT[])")
            elif responsibility == "my_relationships":
                p = pb.add(ctx["operator_id"])
                clauses.append(f"o.relationship_owner_id = {p}")
            elif responsibility == "my_calls":
                op = pb.add(ctx["operator_id"])
                username = pb.add(ctx["username"] or "")
                clauses.append(
                    f"""EXISTS (
                        SELECT 1 FROM communication_obligation_sources s
                        JOIN call_logs cl ON cl.id = s.source_id
                        WHERE s.obligation_id = o.id AND s.source_type = 'call_log'
                          AND (cl.initiated_by_operator_id = {op}
                               OR cl.answered_by_operator_id = {op}
                               OR LOWER(COALESCE(cl.operator_id, '')) = LOWER({username}))
                    )"""
                )
            elif responsibility == "employee":
                target = pb.add(operator_id)
                clauses.append(
                    f"""(o.assigned_operator_id = {target}
                         OR o.relationship_owner_id = {target}
                         OR EXISTS (
                            SELECT 1 FROM communication_obligation_sources s
                            JOIN call_logs cl ON cl.id = s.source_id
                            WHERE s.obligation_id = o.id AND s.source_type = 'call_log'
                              AND (cl.initiated_by_operator_id = {target}
                                   OR cl.answered_by_operator_id = {target})
                         ))"""
                )

        if date_from:
            p = pb.add(_parse_bound(date_from, end=False))
            clauses.append(
                f"COALESCE(o.last_source_at, o.last_activity_at, o.first_required_attention_at) >= {p}"
            )
        if date_to:
            p = pb.add(_parse_bound(date_to, end=True))
            clauses.append(
                f"COALESCE(o.last_source_at, o.last_activity_at, o.first_required_attention_at) <= {p}"
            )
        if contact_type:
            if contact_type not in (*CONTACT_TYPES, "unknown"):
                raise CallQueryInvalid("Unsupported contact type")
            if contact_type == "unknown":
                clauses.append("o.contact_type IS NULL")
            else:
                if not self._can_view_contact_domain(contact_type, ctx):
                    raise CallsForbidden(
                        f"You do not have access to {contact_type} callback work"
                    )
                p = pb.add(contact_type)
                clauses.append(f"o.contact_type = {p}")
        if campaign:
            p = pb.add(campaign)
            clauses.append(
                f"""(
                    o.legacy_source_list_id = {p}
                    OR (
                        o.contact_type IS NOT NULL AND (
                            EXISTS (
                                SELECT 1 FROM campaign_memberships cm
                                WHERE cm.entity_type = o.contact_type
                                  AND cm.entity_id = o.contact_id
                                  AND cm.campaign_list_id = {p}
                                  AND cm.removed_at IS NULL
                            )
                            OR o.contact_list_id = {p}
                        )
                    )
                )"""
            )
        if market:
            parsed = parse_market_text(market)
            if not parsed:
                raise CallQueryInvalid("Invalid market. Use 'City, ST' or 'ST'.")
            city, state = parsed
            st = pb.add(state)
            city_p = pb.add(city)
            clauses.append(
                f"""(
                    (o.contact_type = 'lead' AND o.lead_state = {st}
                        AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(o.lead_city, '')) = LOWER({city_p})))
                    OR (o.contact_type = 'agent' AND o.agent_state = {st}
                        AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(o.agent_city, '')) = LOWER({city_p})))
                    OR (o.contact_type = 'buyer' AND EXISTS (
                        SELECT 1 FROM buyer_markets bm
                        WHERE bm.buyer_id = o.contact_id AND bm.state = {st}
                          AND ({city_p}::TEXT IS NULL OR LOWER(COALESCE(bm.city, '')) = LOWER({city_p}))
                    ))
                )"""
            )
        if relationship_status:
            if relationship_status not in RELATIONSHIP_STATUSES:
                raise CallQueryInvalid("Unsupported relationship status")
            p = pb.add(relationship_status)
            clauses.append(f"o.relationship_status = {p}")
        if q and q.strip():
            text = q.strip()
            p = pb.add(f"%{_escape_like(text)}%")
            key = phone_key(text)
            if key:
                pk = pb.add(key)
                clauses.append(
                    f"(o.contact_name ILIKE {p} OR COALESCE(o.contact_phone, '') ILIKE {p} "
                    f"OR o.phone_key = {pk})"
                )
            else:
                clauses.append(
                    f"(o.contact_name ILIKE {p} OR COALESCE(o.contact_phone, '') ILIKE {p})"
                )
        return clauses

    async def list_needs_callback(
        self,
        current_user: dict[str, Any],
        *,
        page: int = 1,
        per_page: int = 25,
        responsibility: str = "all",
        operator_id: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        contact_type: Optional[str] = None,
        campaign: Optional[str] = None,
        market: Optional[str] = None,
        relationship_status: Optional[str] = None,
        q: Optional[str] = None,
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        await self._validate_operator_filter(ctx, responsibility, operator_id)
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))

        pb = self._Params([ctx["organization_id"], _now_iso()])
        visibility = self._obligation_visibility_clause(pb, ctx, "o")
        clauses = [
            visibility,
            *self._append_obligation_filters(
                pb,
                ctx,
                responsibility=responsibility,
                operator_id=operator_id,
                date_from=date_from,
                date_to=date_to,
                contact_type=contact_type,
                campaign=campaign,
                market=market,
                relationship_status=relationship_status,
                q=q,
            ),
        ]
        where_sql = " AND ".join(f"({c})" for c in clauses if c)
        cte = self._obligation_cte()
        count_row = await self.db.fetchrow(
            f"{cte} SELECT COUNT(*)::INTEGER AS total FROM obligation_rows o WHERE {where_sql}",
            *pb.values,
        )
        total = int((count_row or {}).get("total") or 0)
        limit_p = pb.add(per_page)
        offset_p = pb.add((page - 1) * per_page)
        rows = await self.db.fetch(
            f"""
            {cte}
            SELECT o.* FROM obligation_rows o
            WHERE {where_sql}
            ORDER BY o.first_required_attention_at ASC, o.id ASC
            LIMIT {limit_p} OFFSET {offset_p}
            """,
            *pb.values,
        )
        items = [self._row_to_obligation_item(dict(r), ctx) for r in rows or []]
        pages = math.ceil(total / per_page) if total else 0
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": pages,
        }

    async def get_obligation_detail(
        self, obligation_id: str, current_user: dict[str, Any]
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        pb = self._Params([ctx["organization_id"], _now_iso()])
        visibility = self._obligation_visibility_clause(pb, ctx, "o")
        id_p = pb.add(obligation_id)
        cte = self._obligation_cte(include_terminal=True)
        row = await self.db.fetchrow(
            f"""
            {cte}
            SELECT o.* FROM obligation_rows o
            WHERE o.id = {id_p} AND {visibility}
            LIMIT 1
            """,
            *pb.values,
        )
        if row is None:
            exists = await self.db.fetchrow(
                """
                SELECT id FROM communication_obligations
                WHERE id = $1 AND kind = 'callback'
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                obligation_id,
                ctx["organization_id"],
            )
            if exists is None:
                raise CallsNotFound("Callback obligation not found")
            raise CallsForbidden("You are not authorized to view this callback obligation")
        item = self._row_to_obligation_item(dict(row), ctx)

        source_rows = await self.db.fetch(
            """
            SELECT source_id
            FROM communication_obligation_sources
            WHERE obligation_id = $1 AND source_type = 'call_log'
            ORDER BY occurred_at ASC
            """,
            obligation_id,
        )
        call_ids = [str(r["source_id"]) for r in source_rows or []]
        calls: list[dict[str, Any]] = []
        for cid in call_ids:
            try:
                detail = await self.get_call_detail(cid, current_user)
                calls.append(detail["call"])
            except (CallsNotFound, CallsForbidden):
                continue
        notes = await CommunicationNoteService(self.db).list_for_obligation(
            obligation_id, ctx["organization_id"]
        )
        return {"obligation": item, "calls": calls, "notes": notes}

    # ── Filter options ───────────────────────────────────────────────────

    async def get_filter_options(
        self, current_user: dict[str, Any]
    ) -> dict[str, Any]:
        ctx = await self._context(current_user)
        org = ctx["organization_id"]
        operator_rows = await self.db.fetch(
            """
            SELECT id, username, first_name, last_name, role
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND ($1::TEXT IS NULL OR organization_id = $1)
            ORDER BY COALESCE(NULLIF(TRIM(CONCAT_WS(' ', first_name, last_name)), ''), username)
            """,
            org,
        )
        operators = []
        allowed_ids = None if ctx["is_admin"] else set(ctx["team_ids"])
        for raw in operator_rows or []:
            row = dict(raw)
            if allowed_ids is not None and row["id"] not in allowed_ids:
                continue
            operators.append(
                {
                    "id": row["id"],
                    "name": (
                        " ".join(
                            p for p in (row.get("first_name"), row.get("last_name")) if p
                        ).strip()
                        or row.get("username")
                    ),
                    "role": row.get("role"),
                }
            )

        campaign_rows = await self.db.fetch(
            """
            SELECT id, name FROM campaign_lists
            WHERE deleted_at IS NULL
              AND ($1::TEXT IS NULL OR organization_id = $1 OR organization_id IS NULL)
            ORDER BY name
            """,
            org,
        )
        campaigns = [
            {"id": r["id"], "name": r["name"]} for r in campaign_rows or []
        ]

        markets: set[str] = set()
        lead_rows = await self.db.fetch(
            """
            SELECT DISTINCT LOWER(TRIM(city)) AS city, UPPER(TRIM(state)) AS state
            FROM leads
            WHERE deleted_at IS NULL
              AND ($1::TEXT IS NULL OR organization_id = $1)
              AND state IS NOT NULL AND BTRIM(state) <> ''
            """,
            org,
        )
        for r in lead_rows or []:
            city = (r.get("city") or "").strip()
            state = (r.get("state") or "").strip()
            if state:
                markets.add(f"{city.title()}, {state}" if city else state)
        agent_rows = await self.db.fetch(
            """
            SELECT DISTINCT LOWER(TRIM(licensed_city)) AS city,
                   UPPER(TRIM(licensed_state)) AS state
            FROM agents
            WHERE deleted_at IS NULL
              AND ($1::TEXT IS NULL OR organization_id = $1)
              AND licensed_state IS NOT NULL AND BTRIM(licensed_state) <> ''
            """,
            org,
        )
        for r in agent_rows or []:
            city = (r.get("city") or "").strip()
            state = (r.get("state") or "").strip()
            if state:
                markets.add(f"{city.title()}, {state}" if city else state)
        buyer_rows = await self.db.fetch(
            """
            SELECT DISTINCT LOWER(TRIM(bm.city)) AS city, UPPER(TRIM(bm.state)) AS state
            FROM buyer_markets bm
            JOIN buyers b ON b.id = bm.buyer_id
            WHERE b.deleted_at IS NULL
              AND ($1::TEXT IS NULL OR b.organization_id = $1)
            """,
            org,
        )
        for r in buyer_rows or []:
            city = (r.get("city") or "").strip()
            state = (r.get("state") or "").strip()
            if state:
                markets.add(f"{city.title()}, {state}" if city else state)

        contact_types = [
            {"value": t, "label": CONTACT_TYPE_LABELS[t]}
            for t in CONTACT_TYPES
            if ctx["is_admin"] or t in ctx["allowed_contact_types"]
        ]
        contact_types.append({"value": "unknown", "label": "Unknown caller"})

        return {
            "operators": operators,
            "campaigns": campaigns,
            "markets": sorted(markets)[:250],
            "contact_types": contact_types,
            "outcomes": [
                {"value": slug, "label": CALL_OUTCOME_LABELS[slug]}
                for slug in CALL_OUTCOMES
            ],
            "resolution_statuses": list(RESOLUTION_STATUS_FILTERS),
            "relationship_statuses": list(RELATIONSHIP_STATUSES),
            "directions": list(DIRECTIONS),
        }

    # ── Row mapping / context helpers ────────────────────────────────────

    def _recording_allowed(self, row: dict, ctx: dict) -> bool:
        return recording_access_decision(
            row=row,
            role=ctx["role"],
            operator_id=ctx["operator_id"],
            organization_id=ctx["organization_id"],
            username=ctx["username"],
            scoped_operator_ids=ctx["team_ids"],
            scoped_usernames=ctx["team_usernames"],
            agent_access=ctx["agent_scope"],
            buyer_access=ctx["buyer_scope"],
            prospect_access=ctx["prospect_scope"],
        )

    def _outcome_permissions(self, row: dict, ctx: dict) -> dict[str, bool]:
        """Who may record or correct this call's outcome (Phase 2D)."""
        operator_id = ctx.get("operator_id")
        is_admin = bool(ctx.get("is_admin"))
        is_call_employee = bool(
            operator_id
            and (
                row.get("initiated_by_operator_id") == operator_id
                or row.get("answered_by_operator_id") == operator_id
                or (
                    row.get("legacy_operator_id")
                    and str(row.get("legacy_operator_id")).lower()
                    == str(ctx.get("username") or "").lower()
                )
            )
        )
        team_ids = set(ctx.get("team_ids") or [])
        team_usernames = {
            str(u).lower() for u in (ctx.get("team_usernames") or []) if u
        }
        manager_covers = bool(
            ctx.get("is_manager")
            and (
                row.get("initiated_by_operator_id") in team_ids
                or row.get("answered_by_operator_id") in team_ids
                or (
                    row.get("legacy_operator_id")
                    and str(row.get("legacy_operator_id")).lower() in team_usernames
                )
            )
        )
        privileged = is_admin or manager_covers
        source = row.get("business_outcome_source")
        has_employee_outcome = bool(row.get("business_outcome")) and source == "employee"
        can_correct = bool(row.get("business_outcome")) and (
            privileged
            or row.get("outcome_recorded_by_operator_id") == operator_id
            or (not has_employee_outcome and is_call_employee)
        )
        can_record = (not has_employee_outcome) and (privileged or is_call_employee)
        return {
            "can_record_outcome": can_record,
            "can_correct_outcome": can_correct,
        }

    def _row_to_call_item(self, row: dict, ctx: dict) -> dict[str, Any]:
        contact_type = row.get("contact_type")
        result_code = row.get("result_code") or "unknown"
        business_outcome = row.get("business_outcome")
        recording_available = bool(row.get("recording_sid"))
        recording_authorized = recording_available and self._recording_allowed(
            row, ctx
        )
        inbound_handling = row.get("inbound_handling")
        if result_code == "forwarded_unconfirmed":
            result_label = "Forwarded — Handling Unconfirmed"
        elif result_code == "forwarded_confirmed":
            result_label = "Forwarded — Handling Confirmed"
        else:
            result_label = CALL_OUTCOME_LABELS.get(
                result_code, result_code.replace("_", " ").title()
            )
        return {
            "id": row["id"],
            "direction": row.get("direction") or "outbound",
            "created_at": row["created_at"],
            "duration": int(row.get("duration") or 0),
            "contact_type": contact_type,
            "contact_type_label": (
                CONTACT_TYPE_LABELS.get(contact_type, "Unknown caller")
                if contact_type else "Unknown caller"
            ),
            "contact_id": row.get("agent_id") or row.get("buyer_id") or row.get("lead_id"),
            "contact_name": row.get("contact_name") or "Unknown caller",
            "contact_phone": row.get("contact_phone"),
            "contact_phone_key": row.get("contact_phone_key"),
            "is_unknown": contact_type is None,
            "relationship_status": row.get("relationship_status"),
            "relationship_owner_id": row.get("relationship_owner_id"),
            "relationship_owner_name": row.get("relationship_owner_name"),
            "employee_id": row.get("employee_id"),
            "employee_name": row.get("employee_name"),
            "initiated_by_operator_id": row.get("initiated_by_operator_id"),
            "answered_by_operator_id": row.get("answered_by_operator_id"),
            "business_outcome": business_outcome,
            "business_outcome_label": (
                CALL_OUTCOME_LABELS.get(business_outcome) if business_outcome else None
            ),
            "business_outcome_source": row.get("business_outcome_source"),
            "outcome_state": row.get("outcome_state") or "not_required",
            "outcome_recorded_at": row.get("outcome_recorded_at"),
            "outcome_recorded_by_operator_id": row.get("outcome_recorded_by_operator_id"),
            "outcome_recorded_by_name": row.get("outcome_recorded_by_name"),
            "call_context": row.get("call_context") or "direct",
            **self._outcome_permissions(row, ctx),
            "result_code": result_code,
            "result_label": result_label,
            "legacy_disposition": row.get("legacy_disposition"),
            "provider_status": row.get("provider_status"),
            "inbound_handling": inbound_handling,
            "forward_reviewed_at": row.get("forward_reviewed_at"),
            "forward_reviewed_by_operator_id": row.get("forward_reviewed_by_operator_id"),
            "runtime_routing_stage": row.get("runtime_routing_stage"),
            "recording_duration": int(row.get("recording_duration") or 0),
            "meaningful_interaction": bool(
                _bool(row.get("meaningful_interaction"))
                and inbound_handling not in ("forwarded_unconfirmed", "forwarded_confirmed", "voicemail")
            ),
            "recording_available": recording_available,
            "recording_authorized": recording_authorized,
            "recording_sid": row.get("recording_sid") if recording_authorized else None,
            "contact_context_restricted": self._contact_context_restricted(row, ctx),
            "open_obligation_id": row.get("open_obligation_id"),
            "open_obligation_state": row.get("open_obligation_state"),
            "is_missed": _bool(row.get("is_missed")),
        }

    def _row_to_obligation_item(self, row: dict, ctx: dict) -> dict[str, Any]:
        contact_type = row.get("contact_type")
        return {
            "id": row["id"],
            "state": row["state"],
            "origin": row["origin"],
            "phone_key": row["phone_key"],
            "contact_phone": row.get("contact_phone"),
            "contact_type": contact_type,
            "contact_type_label": (
                CONTACT_TYPE_LABELS.get(contact_type, "Unknown caller")
                if contact_type else "Unknown caller"
            ),
            "contact_id": row.get("contact_id"),
            "contact_name": row.get("contact_name") or "Unknown caller",
            "context_key": row.get("context_key") or "",
            "source_count": int(row.get("source_count") or 0),
            "first_missed_at": row.get("first_source_at") or row.get("first_required_attention_at"),
            "last_missed_at": row.get("last_source_at") or row.get("last_activity_at"),
            "first_required_attention_at": row["first_required_attention_at"],
            "last_activity_at": row.get("last_activity_at"),
            "attempt_count": int(row.get("attempt_count") or 0),
            "last_attempt_at": row.get("last_attempt_at"),
            "assigned_operator_id": row.get("assigned_operator_id"),
            "assigned_operator_name": row.get("assigned_operator_name"),
            "assignment_source": row.get("assignment_source"),
            "relationship_owner_id": row.get("relationship_owner_id"),
            "relationship_owner_name": row.get("relationship_owner_name"),
            "relationship_status": row.get("relationship_status"),
            "scheduled_event_id": row.get("scheduled_event_id"),
            "scheduled_for": row.get("scheduled_for"),
            "is_overdue": _bool(row.get("is_overdue")),
            "legacy_source_list_id": row.get("legacy_source_list_id"),
        }

    async def _build_contact_context(
        self, row: dict, ctx: dict, restricted: bool
    ) -> dict[str, Any]:
        contact_type = row.get("contact_type")
        contact_id = row.get("agent_id") or row.get("buyer_id") or row.get("lead_id")
        contact = {
            "contact_type": contact_type,
            "contact_id": contact_id,
            "name": row.get("contact_name") or "Unknown caller",
            "phone": row.get("contact_phone"),
            "phone_key": row.get("contact_phone_key"),
            "relationship_status": row.get("relationship_status"),
            "relationship_owner_id": row.get("relationship_owner_id"),
            "relationship_owner_name": row.get("relationship_owner_name"),
            "is_unknown": contact_type is None,
            "restricted": restricted,
            "resolution": "restricted" if restricted else "unmatched",
            "shared_line": False,
            "candidates": [],
        }
        if restricted:
            return contact

        phone = row.get("contact_phone")
        if not phone and row.get("contact_phone_key"):
            phone = row.get("contact_phone_key")
        if not phone:
            return contact

        context_entity = (contact_type, contact_id) if contact_type and contact_id else None
        resolved = await PhoneIdentityService(self.db).resolve(
            phone,
            organization_id=ctx["organization_id"],
            context_entity=context_entity,
        )
        candidates = resolved.get("matches") or []
        contact["candidates"] = candidates
        contact["resolution"] = (
            "context" if context_entity and candidates else resolved.get("resolution") or "unmatched"
        )
        contact["shared_line"] = bool(resolved.get("shared_line"))
        if contact_type:
            selected = next(
                (
                    c
                    for c in candidates
                    if c["entity_type"] == contact_type and c["entity_id"] == contact_id
                ),
                None,
            )
        else:
            selected = resolved.get("selected")
        if selected:
            contact["name"] = selected.get("name") or contact["name"]
            contact["phone"] = selected.get("phone") or contact["phone"]
            contact["relationship_status"] = (
                selected.get("relationship_status") or contact["relationship_status"]
            )
            contact["relationship_owner_id"] = (
                selected.get("owner_operator_id") or contact["relationship_owner_id"]
            )
        return contact

    def _associated_context(self, row: dict) -> dict[str, Any]:
        contact_type = row.get("contact_type")
        if contact_type == "lead":
            return {
                "property_address": row.get("lead_address"),
                "city": row.get("lead_city"),
                "state": row.get("lead_state"),
                "kanban_stage": row.get("lead_stage"),
                "lead_source": row.get("lead_source"),
                "owner_name": row.get("lead_owner_name"),
            }
        if contact_type == "agent":
            return {
                "brokerage": row.get("agent_brokerage"),
                "licensed_city": row.get("agent_city"),
                "licensed_state": row.get("agent_state"),
            }
        return {}

    async def _recent_calls_for_row(
        self, row: dict, ctx: dict
    ) -> list[dict[str, Any]]:
        pb = self._Params([ctx["organization_id"]])
        visibility = self._visibility_clause(pb, ctx)
        exclude = pb.add(row["id"])
        contact_type = row.get("contact_type")
        clauses = [visibility, f"e.id <> {exclude}"]
        if contact_type:
            p_type = pb.add(contact_type)
            p_id = pb.add(row.get("agent_id") or row.get("buyer_id") or row.get("lead_id"))
            clauses.append(f"(e.contact_type = {p_type} AND COALESCE(e.agent_id, e.buyer_id, e.lead_id) = {p_id})")
        elif row.get("contact_phone_key"):
            p_key = pb.add(row["contact_phone_key"])
            clauses.append(f"e.contact_phone_key = {p_key}")
        else:
            return []
        where_sql = " AND ".join(f"({c})" for c in clauses)
        rows = await self.db.fetch(
            f"""
            {self._actual_call_cte()}
            SELECT e.* FROM enriched e
            WHERE {where_sql}
            ORDER BY e.created_at DESC, e.id DESC
            LIMIT 10
            """,
            *pb.values,
        )
        return [self._row_to_call_item(dict(r), ctx) for r in rows or []]

    async def _recent_messages_for_row(
        self, row: dict, ctx: dict
    ) -> list[dict[str, Any]]:
        org = ctx["organization_id"]
        if not org:
            return []
        contact_type = row.get("contact_type")
        contact_id = row.get("agent_id") or row.get("buyer_id") or row.get("lead_id")
        key = row.get("contact_phone_key")
        if not (contact_type and contact_id) and not key:
            return []
        rows = await self.db.fetch(
            """
            SELECT m.id, m.conversation_id, m.direction, m.body, m.created_at
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            WHERE c.organization_id = $1
              AND (
                ($2::TEXT IS NOT NULL AND $3::TEXT IS NOT NULL
                 AND c.entity_kind = CASE WHEN $2::TEXT = 'lead' THEN 'prospect' ELSE $2::TEXT END
                 AND c.entity_id = $3)
                OR ($4::TEXT IS NOT NULL AND c.contact_phone_key = $4)
              )
            ORDER BY m.created_at DESC
            LIMIT 5
            """,
            org,
            contact_type,
            contact_id,
            key,
        )
        return [dict(r) for r in rows or []]

    async def _call_obligations(
        self, call_id: str, ctx: dict
    ) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            f"""
            SELECT o.*,
                   {_operator_name('assigned_op')} AS assigned_operator_name
            FROM communication_obligation_sources s
            JOIN communication_obligations o ON o.id = s.obligation_id
            LEFT JOIN operators assigned_op ON assigned_op.id = o.assigned_operator_id
            WHERE s.source_type = 'call_log' AND s.source_id = $1
              AND ($2::TEXT IS NULL OR o.organization_id = $2)
            ORDER BY o.created_at DESC
            """,
            call_id,
            ctx["organization_id"],
        )
        now = _now_iso()
        out: list[dict[str, Any]] = []
        for raw in rows or []:
            row = dict(raw)
            out.append(
                {
                    "id": row["id"],
                    "kind": row["kind"],
                    "state": row["state"],
                    "origin": row["origin"],
                    "phone_key": row["phone_key"],
                    "context_key": row.get("context_key") or "",
                    "contact_type": row.get("contact_type"),
                    "contact_id": row.get("contact_id"),
                    "source_count": int(row.get("source_count") or 0),
                    "first_source_at": row.get("first_source_at"),
                    "last_source_at": row.get("last_source_at"),
                    "first_required_attention_at": row["first_required_attention_at"],
                    "last_activity_at": row.get("last_activity_at"),
                    "attempt_count": int(row.get("attempt_count") or 0),
                    "last_attempt_at": row.get("last_attempt_at"),
                    "assigned_operator_id": row.get("assigned_operator_id"),
                    "assigned_operator_name": row.get("assigned_operator_name"),
                    "assignment_source": row.get("assignment_source"),
                    "scheduled_event_id": row.get("scheduled_event_id"),
                    "scheduled_for": row.get("scheduled_for"),
                    "is_overdue": bool(
                        row.get("scheduled_for") and row["scheduled_for"] < now
                    ),
                    "resolved_at": row.get("resolved_at"),
                    "resolved_by_operator_id": row.get("resolved_by_operator_id"),
                    "resolution_reason": row.get("resolution_reason"),
                    "dismissed_at": row.get("dismissed_at"),
                    "dismissal_reason": row.get("dismissal_reason"),
                    "dismissal_notes": row.get("dismissal_notes"),
                    "legacy_source_list_id": row.get("legacy_source_list_id"),
                }
            )
        return out

    async def authorize_recording(
        self, recording_sid: str, identity: dict[str, Any]
    ) -> Optional[dict[str, Any]]:
        """Return the call row when recording access is authorized."""
        row = await self.db.fetchrow(
            """
            SELECT cl.id, cl.lead_id, cl.agent_id, cl.buyer_id, cl.direction,
                   cl.operator_id AS legacy_operator_id,
                   cl.organization_id, cl.initiated_by_operator_id,
                   cl.answered_by_operator_id,
                   COALESCE(cl.organization_id, l.organization_id, a.organization_id, b.organization_id)
                       AS effective_organization_id
            FROM call_logs cl
            LEFT JOIN leads l ON l.id = cl.lead_id
            LEFT JOIN agents a ON a.id = cl.agent_id
            LEFT JOIN buyers b ON b.id = cl.buyer_id
            WHERE cl.recording_sid = $1
            LIMIT 1
            """,
            recording_sid,
        )
        if row is None:
            return None
        row_dict = dict(row)
        role = str(identity.get("role") or "").lower()
        scoped_ids = (
            None
            if role == ROLE_ADMIN
            else await get_scoped_operator_ids(identity, self.db)
        )
        usernames: list[str] = []
        if scoped_ids:
            name_rows = await self.db.fetch(
                "SELECT username FROM operators WHERE id = ANY($1::TEXT[])",
                scoped_ids,
            )
            usernames = [
                str(r["username"]) for r in name_rows or [] if r.get("username")
            ]
        if identity.get("username"):
            usernames.append(str(identity["username"]))
        authorized = recording_access_decision(
            row=row_dict,
            role=role,
            operator_id=identity.get("operator_id"),
            organization_id=identity.get("organization_id"),
            username=identity.get("username"),
            scoped_operator_ids=scoped_ids,
            scoped_usernames=usernames,
            agent_access=bool(identity.get("agent_dialer_access")),
            buyer_access=bool(identity.get("buyer_dialer_access")),
            prospect_access=bool(identity.get("prospect_dialer_access")),
        )
        return row_dict if authorized else {}
