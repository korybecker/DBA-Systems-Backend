"""
backend/dialer/service.py

Service layer for the manager-facing dialer surfaces: live-call monitoring
and coaching joins. All session persistence and TwiML construction live in
the telephony domain (twilio_integration/service.py CallService) — this
service delegates there and adds the coaching join response assembly.
"""

from __future__ import annotations

from typing import Optional

import asyncpg

from twilio_integration.service import CallService, get_twilio_service


class DialerService:
    """Service class for live-call monitoring and coaching operations."""

    def __init__(self, db: asyncpg.Connection, twilio=None):
        self.db = db
        # `twilio` is injectable for tests; production uses the shared
        # singleton (WebRTC token generation needs the Twilio credentials).
        self.twilio = twilio or get_twilio_service()
        self.calls = CallService(db, twilio=self.twilio)

    async def list_active_calls(
        self,
        operator_ids: Optional[list[str]],
        organization_id: Optional[str],
    ) -> list[dict]:
        """Active sessions for the scoped operator ids (None = admin)."""
        return await self.calls.list_active_calls(operator_ids, organization_id)

    async def get_active_call(self, call_id: str) -> Optional[dict]:
        """Fetch a currently-active session by its internal call_id."""
        return await self.calls.get_active_call(call_id)

    def join_coaching(self, session: dict, mode: str, manager: dict) -> dict:
        """
        Assemble the WebRTC join payload for the manager's browser: a fresh
        Voice token bound to the manager's identity plus the conference name
        and the agent leg to whisper to. The browser connects with these and
        /voice/outbound returns the mode-specific coaching TwiML.
        """
        return {
            "call_id": session["id"],
            "mode": mode,
            "conference": f"conf_{session['id']}",
            "coach_call_sid": session.get("agent_call_sid"),
            "token": self.twilio.generate_voice_token(
                identity=manager.get("username") or manager.get("sub") or "manager"
            ),
        }


import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.db import transaction
from core.demo import DEMO_ORG_ID, shared_org_visibility_sql
from core.ownership import ENTITY_AGENT, ENTITY_BUYER
from db.system_lists import (
    BUYER_CALL_AGAIN_LIST_ID,
    PROSPECT_CALL_AGAIN_LIST_ID,
)
from lists.memberships import membership_queue_condition

DEFAULT_RESERVATION_TTL_SECONDS = 180
MAX_RESERVATION_TTL_SECONDS = 3600
ACTIVE_CALL_EXPIRY_SECONDS = 4 * 60 * 60
DEFAULT_RETRY_INTERVAL_MINUTES = 30

ENTITY_TYPE_LEAD = "lead"
ENTITY_TYPE_AGENT = "agent"
ENTITY_TYPE_BUYER = "buyer"
VALID_ENTITY_TYPES = (ENTITY_TYPE_LEAD, ENTITY_TYPE_AGENT, ENTITY_TYPE_BUYER)

QUEUE_MODE_SHARED = "shared"
QUEUE_MODE_MINE = "mine"
QUEUE_MODE_COVERAGE = "owner"
VALID_MODES = (QUEUE_MODE_SHARED, QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE)

# Recent call dispositions that must not block a legitimate redial. Anything
# else (No Answer, Voicemail, busy/missed, NULL = in-flight) is treated as an
# unsuccessful attempt for the retry window.
_RETRY_EXEMPT_DISPOSITIONS = ("Answered", "Call Again", "Nurture", "Active Deals")
# Phase 2D structured-outcome mirror of the retry exemption / answered count.
_RETRY_EXEMPT_OUTCOMES = (
    "brief_contact", "productive_conversation", "requested_callback",
    "not_interested", "do_not_contact", "wrong_number",
)
_ANSWERED_OUTCOME_SQL = (
    "(COALESCE(business_outcome, '') IN "
    "('brief_contact','productive_conversation','requested_callback',"
    "'not_interested','do_not_contact') "
    "OR (business_outcome IS NULL AND disposition = 'Answered'))"
)
_EXEMPT_RETRY_LIST_IDS = frozenset({
    PROSPECT_CALL_AGAIN_LIST_ID,
    BUYER_CALL_AGAIN_LIST_ID,
    "agent-call-again-list",
})

_FACEBOOK_DIAL_LISTS = frozenset({
    "prospect-facebook-list",
    "prospect-facebook-no-answer-list",
})


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_entity_type(value: str) -> str:
    cleaned = (value or "").strip().lower()
    if cleaned == "prospect":
        return ENTITY_TYPE_LEAD
    if cleaned not in VALID_ENTITY_TYPES:
        raise ValueError("entity_type must be lead, agent, or buyer")
    return cleaned


def _clamp_retry_minutes(value: Optional[int]) -> int:
    return max(1, min(int(value or DEFAULT_RETRY_INTERVAL_MINUTES), 24 * 60))


def _callback_hold_clause(alias: str, entity_type: str, phone_expr: str) -> str:
    """Phase 2C: exclude contacts/phones with outstanding callback obligations.

    Applies across every queue mode (shared/mine/coverage) and to future
    scheduled callbacks as well as pending Needs Callback work. Deliberate
    returns happen through the Calls workspace, not automated campaign queues.
    """
    return f"""
        NOT EXISTS (
            SELECT 1 FROM communication_obligations co
            WHERE co.kind = 'callback'
              AND co.state IN ('needs_callback', 'scheduled')
              AND (
                    co.organization_id IS NULL
                    OR {alias}.organization_id IS NULL
                    OR co.organization_id = {alias}.organization_id
              )
              AND (
                    (co.contact_type = '{entity_type}' AND co.contact_id = {alias}.id)
                    OR (
                        co.phone_key IS NOT NULL AND co.phone_key <> ''
                        AND co.phone_key = {phone_expr}
                    )
              )
        )
    """


def _message_response_hold_clause(alias: str, entity_type: str, phone_expr: str) -> str:
    """Phase 2E: hold ordinary campaign dialing for open Needs Response texts.

    Only `needs_response` is held; Awaiting Customer does not block calling.
    Deliberate calls from Messages/Calls/callback workflows bypass this queue
    clause while still obeying reservation, DNC, and eligibility protections.
    The clause is inert unless the coordinated response workflow is enabled.
    """
    try:
        from sms.workflow import response_workflow_enabled

        if not response_workflow_enabled():
            return "TRUE"
    except Exception:
        return "TRUE"
    return f"""
        NOT EXISTS (
            SELECT 1 FROM communication_obligations co_msg
            WHERE co_msg.kind = 'message_response'
              AND co_msg.state = 'needs_response'
              AND (
                    co_msg.organization_id IS NULL
                    OR {alias}.organization_id IS NULL
                    OR co_msg.organization_id = {alias}.organization_id
              )
              AND (
                    (co_msg.contact_type = '{entity_type}' AND co_msg.contact_id = {alias}.id)
                    OR (
                        co_msg.phone_key IS NOT NULL AND co_msg.phone_key <> ''
                        AND co_msg.phone_key = {phone_expr}
                    )
              )
        )
    """


def _phone_reservation_clause(alias: str, phone_expr: str) -> str:
    """Block dialing a phone already held by any callback/inbound/campaign lock."""
    return f"""
        NOT EXISTS (
            SELECT 1 FROM contact_reservations cr_phone
            WHERE cr_phone.status = 'active'
              AND cr_phone.phone_key IS NOT NULL AND cr_phone.phone_key <> ''
              AND cr_phone.phone_key = {phone_expr}
              AND (
                    cr_phone.organization_id IS NULL
                    OR {alias}.organization_id IS NULL
                    OR cr_phone.organization_id = {alias}.organization_id
              )
        )
    """


def _is_legacy_callback_list(list_id: Optional[str]) -> bool:
    if not list_id:
        return False
    try:
        from callbacks.service import LEGACY_CALLBACK_LIST_IDS

        return list_id in LEGACY_CALLBACK_LIST_IDS
    except Exception:
        return list_id in {
            "agent-callbacks-list",
            "buyer-callbacks-list",
            "prospect-callbacks-list",
            "prospect-callbacks-unknown-list",
        }


class DialerQueueService:
    """Atomic shared-queue allocation and reservation lifecycle."""

    def __init__(self, db):
        self.db = db

    # ── Reservation helpers ────────────────────────────────────────────────
    async def _expire_stale_reservations(self, conn, now_iso: str) -> None:
        """
        Reclaim abandoned/expired reservations, except those whose contact is
        still in an active call session. The NOT EXISTS guard is what makes an
        expired reservation safe: the original call keeps the contact
        protected until the session actually ends.
        """
        await conn.execute(
            """
            WITH candidates AS (
                SELECT cr.id,
                       cr.confirmed_at,
                       cl.id AS call_log_id,
                       cl.outbound_dispatch_state AS dispatch_state
                FROM contact_reservations cr
                LEFT JOIN call_logs cl
                  ON cl.outbound_dispatch_reservation_id = cr.id
                  OR (
                      cl.outbound_dispatch_reservation_id IS NULL
                      AND cr.initiation_call_sid IS NOT NULL
                      AND cl.call_sid = cr.initiation_call_sid
                  )
                WHERE cr.status = 'active'
                  AND cr.expires_at <= $1
                  AND NOT EXISTS (
                      SELECT 1 FROM active_call_sessions acs
                      WHERE acs.status = 'active'
                        AND acs.deleted_at IS NULL
                        AND (
                            (cr.entity_type = 'lead' AND acs.lead_id = cr.entity_id)
                            OR (cr.entity_type = 'agent' AND acs.agent_id = cr.entity_id)
                            OR (cr.entity_type = 'buyer' AND acs.buyer_id = cr.entity_id)
                            OR (cr.call_sid IS NOT NULL AND acs.agent_call_sid = cr.call_sid)
                            OR (
                                cr.initiation_call_sid IS NOT NULL
                                AND acs.agent_call_sid = cr.initiation_call_sid
                            )
                        )
                  )
            ),
            transitioned AS (
                UPDATE call_logs cl
                SET outbound_dispatch_state = 'interrupted',
                    outbound_dispatch_interrupted_at = COALESCE(cl.outbound_dispatch_interrupted_at, $1),
                    outbound_dispatch_failure_reason = 'interrupted_dispatch'
                FROM candidates c
                WHERE cl.id = c.call_log_id
                  AND cl.outbound_dispatch_state = 'dispatching'
                RETURNING cl.id
            ),
            expired AS (
                UPDATE contact_reservations cr
                SET status = 'expired', released_at = $1, release_reason = 'expired',
                    initiation_call_sid = NULL, initiation_started_at = NULL
                WHERE cr.id IN (
                    SELECT c.id
                    FROM candidates c
                    WHERE c.confirmed_at IS NOT NULL
                       OR c.call_log_id IS NULL
                       OR c.dispatch_state IS NULL
                       OR c.dispatch_state IN ('failed', 'initiating')
                )
                RETURNING cr.id
            )
            UPDATE call_logs cl
            SET outbound_dispatch_state = 'failed',
                outbound_dispatch_failed_at = $1,
                outbound_dispatch_failure_reason = 'expired_before_dispatch'
            FROM candidates c
            WHERE cl.id = c.call_log_id
              AND cl.outbound_dispatch_state = 'initiating'
              AND c.id IN (SELECT id FROM expired)
            """,
            now_iso,
        )

    async def _insert_reservation(
        self,
        conn,
        *,
        organization_id: Optional[str],
        entity_type: str,
        entity_id: str,
        list_id: Optional[str],
        operator_id: str,
        now_iso: str,
        expires_at: str,
        phone_key: Optional[str] = None,
    ) -> Optional[str]:
        reservation_id = str(uuid.uuid4())
        try:
            await conn.execute(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, list_id,
                    operator_id, status, acquired_at, expires_at, phone_key,
                    purpose
                )
                VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8, $9, 'campaign')
                """,
                reservation_id,
                organization_id,
                entity_type,
                entity_id,
                list_id,
                operator_id,
                now_iso,
                expires_at,
                phone_key,
            )
        except Exception as exc:
            # Unique partial index uq_contact_reservations_active: another
            # transaction won the race for this contact (e.g. shared buyer
            # pool across orgs). Treat as "not available" rather than 500.
            if "unique" in str(exc).lower() or "duplicate" in str(exc).lower():
                return None
            raise
        return reservation_id

    # ── Candidate queries ──────────────────────────────────────────────────
    async def _select_lead(
        self,
        conn,
        *,
        organization_id: Optional[str],
        list_id: Optional[str],
        market: Optional[str],
        ad_hoc: bool,
        exclude_ids: list[str],
        cutoff_iso: str,
        mode: str = "shared",
        target_owner_id: Optional[str] = None,
    ) -> Optional[dict]:
        where = ["l.deleted_at IS NULL", "COALESCE(l.do_not_contact, 0) = 0"]
        params: list[Any] = []
        idx = 1

        if not ad_hoc:
            if list_id:
                # Durable campaign membership OR legacy list_id pointer; the
                # contact-level reservation below prevents double dialing
                # through different campaigns.
                where.append(
                    membership_queue_condition("l", "lead", f"${idx}")
                )
                params.append(list_id)
                idx += 1
            if list_id not in _FACEBOOK_DIAL_LISTS:
                where.append("l.kanban_stage = 'Prospect'")
        else:
            where.append("l.kanban_stage = 'Prospect'")
        where.append("l.buyer_intent = 0")

        # Ownership-aware queue eligibility for seller prospects (Phase 1).
        if mode == "shared":
            where.append("l.assigned_representative_id IS NULL")
            # A pending scheduled commitment (follow-up/callback assigned to
            # anyone) suppresses ordinary shared dialing in the interim.
            where.append(
                """
                NOT EXISTS (
                    SELECT 1 FROM events ev
                    WHERE ev.lead_id = l.id AND ev.status = 'Pending'
                      AND ev.deleted_at IS NULL
                )
                """
            )
        elif mode in ("mine", "owner"):
            where.append(f"l.assigned_representative_id = ${idx}")
            params.append(target_owner_id)
            idx += 1

        if market:
            city, sep, state = market.rpartition(",")
            city = city.strip()
            state = state.strip().upper()
            if not sep or not city or len(state) != 2 or not state.isalpha():
                where.append("1 = 0")
            else:
                where.append(
                    f"(lower(l.city) = lower(${idx}) AND upper(l.state) = ${idx + 1})"
                )
                params.extend([city, state])
                idx += 2

        if organization_id:
            where.append(f"l.organization_id = ${idx}")
            params.append(organization_id)
            idx += 1

        # Contact-level reservation + active call protection + retry window.
        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM contact_reservations cr
                WHERE cr.entity_type = 'lead' AND cr.entity_id = l.id
                  AND cr.status = 'active'
            )
            """
        )
        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM active_call_sessions acs
                WHERE acs.status = 'active' AND acs.deleted_at IS NULL
                  AND acs.lead_id = l.id
            )
            """
        )
        where.append(_callback_hold_clause("l", "lead", "l.owner_phone_key"))
        where.append(_message_response_hold_clause("l", "lead", "l.owner_phone_key"))
        where.append(_phone_reservation_clause("l", "l.owner_phone_key"))
        if list_id not in _EXEMPT_RETRY_LIST_IDS:
            where.append(
                f"""
                NOT EXISTS (
                    SELECT 1 FROM call_logs cl
                    WHERE cl.lead_id = l.id
                      AND cl.direction = 'outbound'
                      AND cl.created_at >= ${idx}
                      AND COALESCE(cl.disposition, '') NOT IN
                          ('Answered', 'Call Again', 'Nurture', 'Active Deals', 'Active')
                      AND COALESCE(cl.business_outcome, '') NOT IN
                          ('brief_contact', 'productive_conversation', 'requested_callback',
                           'not_interested', 'do_not_contact', 'wrong_number')
                )
                """
            )
            params.append(cutoff_iso)
            idx += 1

        if exclude_ids:
            where.append(f"NOT (l.id = ANY(${idx}::TEXT[]))")
            params.append(list(exclude_ids))
            idx += 1

        if list_id == "prospect-no-answer-list" or list_id == "prospect-facebook-no-answer-list":
            order = "l.updated_at ASC NULLS LAST, l.created_at ASC, l.id ASC"
        else:
            order = "l.created_at DESC, l.id ASC"

        row = await conn.fetchrow(
            f"""
            WITH call_stats AS (
                SELECT lead_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND {_ANSWERED_OUTCOME_SQL}
                       ) AS answered_count
                FROM call_logs
                WHERE lead_id IS NOT NULL
                GROUP BY lead_id
            )
            SELECT l.*, cs.last_inbound_call_at,
                   COALESCE(cs.call_count, 0) AS call_count,
                   COALESCE(cs.answered_count, 0) AS answered_count
            FROM leads l
            LEFT JOIN call_stats cs ON cs.lead_id = l.id
            WHERE {' AND '.join(where)}
            ORDER BY {order}
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

    async def _select_agent(
        self,
        conn,
        *,
        organization_id: Optional[str],
        list_id: Optional[str],
        market: Optional[str],
        ad_hoc: bool,
        mode: str,
        target_owner_id: Optional[str],
        exclude_ids: list[str],
        cutoff_iso: str,
    ) -> Optional[dict]:
        where = [
            "a.deleted_at IS NULL",
            "COALESCE(a.do_not_contact, 0) = 0",
            # Relationship-disqualified contacts are excluded from proactive
            # dialing across every queue, campaign membership and mode; only
            # an explicit reactivation (status change) restores eligibility.
            "COALESCE(a.connection_status, 'Cold') <> 'Disqualified'",
        ]
        params: list[Any] = []
        idx = 1

        if not ad_hoc:
            if list_id:
                # Durable membership or legacy list_id pointer (operational and
                # relationship system lists only ever use list_id).
                where.append(
                    membership_queue_condition("a", "agent", f"${idx}")
                )
                params.append(list_id)
                idx += 1
                # Preserve the existing agent dialer rule: only Cold agents
                # from non-system lists unless the list is a system queue.
                if not list_id.startswith("agent-"):
                    where.append("a.connection_status = 'Cold'")
        else:
            where.append(
                "NOT EXISTS ("
                "SELECT 1 FROM campaign_lists cl "
                "WHERE cl.id = a.list_id "
                "AND cl.list_type = 'AGENT' AND cl.auto_prune = 1)"
            )

        if mode == QUEUE_MODE_SHARED:
            where.append("a.owner_operator_id IS NULL")
            # Only Cold unassigned agents are eligible for ordinary shared cold
            # prospecting. Unassigned Nurture/Active/Dormant relationships stay
            # discoverable and assignable (mine/coverage/reassignment) but are
            # excluded from shared cold outreach.
            where.append("COALESCE(a.connection_status, 'Cold') = 'Cold'")
            # Scheduled commitments (any assignee) suppress ordinary shared
            # dialing in the interim.
            where.append(
                """
                NOT EXISTS (
                    SELECT 1 FROM events ev
                    WHERE ev.agent_id = a.id AND ev.status = 'Pending'
                      AND ev.deleted_at IS NULL
                )
                """
            )
        elif mode in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE):
            where.append(f"a.owner_operator_id = ${idx}")
            params.append(target_owner_id)
            idx += 1
        # mode == 'all' is deliberately not exposed for shared dialing.

        if market:
            city, sep, state = market.rpartition(",")
            city = city.strip()
            state = state.strip().upper()
            if not sep or not city or len(state) != 2 or not state.isalpha():
                where.append("1 = 0")
            else:
                where.append(
                    f"""
                    EXISTS (
                        SELECT 1 FROM (
                            SELECT l.address FROM leads l
                            WHERE l.agent_id = a.id AND l.deleted_at IS NULL
                            ORDER BY l.created_at DESC LIMIT 1
                        ) latest
                        WHERE latest.address IS NOT NULL
                          AND array_length(string_to_array(latest.address, ','), 1) >= 3
                          AND lower(btrim(split_part(latest.address, ',',
                              array_length(string_to_array(latest.address, ','), 1) - 1))) = lower(${idx})
                          AND upper(split_part(btrim(split_part(latest.address, ',',
                              array_length(string_to_array(latest.address, ','), 1))), ' ', 1)) = ${idx + 1}
                    )
                    """
                )
                params.extend([city, state])
                idx += 2

        if organization_id:
            where.append(f"a.organization_id = ${idx}")
            params.append(organization_id)
            idx += 1

        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM contact_reservations cr
                WHERE cr.entity_type = 'agent' AND cr.entity_id = a.id
                  AND cr.status = 'active'
            )
            """
        )
        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM active_call_sessions acs
                WHERE acs.status = 'active' AND acs.deleted_at IS NULL
                  AND acs.agent_id = a.id
            )
            """
        )
        where.append(_callback_hold_clause("a", "agent", "a.phone_key"))
        where.append(_message_response_hold_clause("a", "agent", "a.phone_key"))
        where.append(_phone_reservation_clause("a", "a.phone_key"))
        if list_id != "agent-call-again-list":
            where.append(
                f"""
                NOT EXISTS (
                    SELECT 1 FROM call_logs cl
                    WHERE cl.agent_id = a.id
                      AND cl.direction = 'outbound'
                      AND cl.created_at >= ${idx}
                      AND COALESCE(cl.disposition, '') NOT IN
                          ('Answered', 'Call Again', 'Nurture', 'Active Deals', 'Active')
                      AND COALESCE(cl.business_outcome, '') NOT IN
                          ('brief_contact', 'productive_conversation', 'requested_callback',
                           'not_interested', 'do_not_contact', 'wrong_number')
                )
                """
            )
            params.append(cutoff_iso)
            idx += 1
        if exclude_ids:
            where.append(f"NOT (a.id = ANY(${idx}::TEXT[]))")
            params.append(list(exclude_ids))
            idx += 1

        # The No-Answer min-count floor is applied AFTER all eligibility
        # filters (below) via the eligible_agents CTE, so an ineligible
        # contact with a lower counter can never starve otherwise eligible ones.
        no_answer_floor = list_id == "agent-no-answer-list"

        if list_id == "agent-no-answer-list":
            order = "a.last_contacted_at ASC NULLS LAST, a.id ASC"
        else:
            order = "a.last_contacted_at DESC NULLS LAST, a.id ASC"

        row = await conn.fetchrow(
            f"""
            WITH eligible_agents AS MATERIALIZED (
                SELECT a.id, a.no_answer_count
                FROM agents a
                WHERE {' AND '.join(where)}
            ),
            call_stats AS (
                SELECT agent_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND {_ANSWERED_OUTCOME_SQL}
                       ) AS answered_count
                FROM call_logs
                WHERE agent_id IS NOT NULL
                GROUP BY agent_id
            )
            SELECT a.*,
                   l.address AS property_address,
                   l.listed_price AS property_price,
                   l.source_url AS property_source_url,
                   cs.last_inbound_call_at,
                   COALESCE(cs.call_count, 0) AS call_count,
                   COALESCE(cs.answered_count, 0) AS answered_count,
                   TRIM(COALESCE(owner_op.first_name, '') || ' ' || COALESCE(owner_op.last_name, ''))
                       AS owner_name,
                   TRIM(COALESCE(notes_op.first_name, '') || ' ' || COALESCE(notes_op.last_name, ''))
                       AS notes_updated_by_name
            FROM agents a
            JOIN eligible_agents ea ON ea.id = a.id
            LEFT JOIN operators owner_op
              ON owner_op.id = a.owner_operator_id AND owner_op.deleted_at IS NULL
            LEFT JOIN operators notes_op
              ON notes_op.id = a.notes_updated_by_operator_id AND notes_op.deleted_at IS NULL
            LEFT JOIN LATERAL (
                SELECT address, listed_price, source_url
                FROM leads
                WHERE agent_id = a.id AND deleted_at IS NULL
                ORDER BY created_at DESC LIMIT 1
            ) l ON TRUE
            LEFT JOIN call_stats cs ON cs.agent_id = a.id
            WHERE {("a.no_answer_count = (SELECT MIN(no_answer_count) FROM eligible_agents)" if no_answer_floor else "TRUE")}
            ORDER BY {order}
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

    async def _select_buyer(
        self,
        conn,
        *,
        organization_id: Optional[str],
        list_id: Optional[str],
        market: Optional[str],
        ad_hoc: bool,
        mode: str,
        target_owner_id: Optional[str],
        exclude_ids: list[str],
        cutoff_iso: str,
        filters: Optional[dict] = None,
    ) -> Optional[dict]:
        from core.money import dollars_to_cents
        from markets.geography import (
            buyer_market_exists_condition,
            parse_market_text,
        )

        where = [
            "b.deleted_at IS NULL",
            "COALESCE(b.do_not_contact, 0) = 0",
            # Relationship-disqualified buyers are excluded from proactive
            # dialing regardless of campaign membership or queue.
            "COALESCE(b.relationship_status, 'Cold') <> 'Disqualified'",
        ]
        params: list[Any] = []
        idx = 1
        list_param_idx: Optional[int] = None
        org_param_idx: Optional[int] = None
        market_city_idx: Optional[int] = None
        market_state_idx: Optional[int] = None
        f = filters or {}

        if list_id:
            where.append(
                membership_queue_condition("b", "buyer", f"${idx}")
            )
            list_param_idx = idx
            params.append(list_id)
            idx += 1

        if mode == QUEUE_MODE_SHARED:
            where.append("b.assigned_representative_id IS NULL")
            # Only Cold unassigned buyers are eligible for ordinary shared cold
            # prospecting; unassigned established relationships stay
            # discoverable/assignable but out of shared cold outreach.
            where.append("COALESCE(b.relationship_status, 'Cold') = 'Cold'")
            where.append(
                """
                NOT EXISTS (
                    SELECT 1 FROM events ev
                    WHERE ev.buyer_id = b.id AND ev.status = 'Pending'
                      AND ev.deleted_at IS NULL
                )
                """
            )
        elif mode in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE):
            where.append(f"b.assigned_representative_id = ${idx}")
            params.append(target_owner_id)
            idx += 1

        if market:
            parsed = parse_market_text(market)
            if not parsed or not parsed[0]:
                where.append("1 = 0")
            else:
                city, state = parsed
                market_city_idx = idx
                market_state_idx = idx + 1
                where.append(
                    buyer_market_exists_condition(
                        buyer_table="b",
                        market_alias="bm",
                        state_param=f"${market_state_idx}",
                        city_param=f"${market_city_idx}",
                    )
                )
                params.append(city)
                params.append(state)
                idx += 2

        if organization_id:
            where.append(shared_org_visibility_sql(f"${idx}", "b.organization_id"))
            org_param_idx = idx
            params.append(organization_id)
            idx += 1

        if ad_hoc and f:
            search = f.get("search")
            if search:
                where.append(
                    f"(b.full_name ILIKE ${idx} OR b.phone ILIKE ${idx} OR b.email ILIKE ${idx})"
                )
                params.append(f"%{search}%")
                idx += 1
            for col, key, lower in (
                ("buyer_type", "buyer_type", False),
                ("source", "source", False),
                ("qualification_status", "qualification_status", True),
                ("purchasing_availability", "purchasing_availability", True),
            ):
                value = f.get(key)
                if value:
                    where.append(f"b.{col} = ${idx}")
                    params.append(str(value).strip().lower() if lower else value)
                    idx += 1
            if f.get("investment_strategy"):
                where.append(
                    "EXISTS (SELECT 1 FROM buyer_investment_strategies bis "
                    "WHERE bis.buyer_id = b.id AND bis.deleted_at IS NULL "
                    f"AND bis.strategy = ${idx})"
                )
                params.append(str(f["investment_strategy"]).strip().lower())
                idx += 1
            if f.get("funding_method"):
                where.append(
                    "EXISTS (SELECT 1 FROM buyer_funding_methods bfm "
                    "WHERE bfm.buyer_id = b.id AND bfm.deleted_at IS NULL "
                    f"AND bfm.method = ${idx})"
                )
                params.append(str(f["funding_method"]).strip().lower())
                idx += 1

        # Investment-intelligence bounds / sorting against the buyer's latest
        # vendor observation (mirrors BuyerService.list_buyers).
        intel_join = False
        for key in (
            "min_transactions", "max_transactions",
            "min_properties_owned", "max_properties_owned",
            "min_avg_sale_price", "max_avg_sale_price",
        ):
            if f.get(key) is not None:
                intel_join = True
        sort_column = None
        sort_by = f.get("sort_by")
        if sort_by in ("total_transactions", "properties_owned", "avg_sale_price"):
            intel_join = True
            sort_column = {
                "total_transactions": "li.total_transactions",
                "properties_owned": "li.properties_owned",
                "avg_sale_price": "li.avg_sale_price_cents",
            }[sort_by]

        intel_bounds = (
            ("min_transactions", "li.total_transactions >=", int, lambda v: int(v)),
            ("max_transactions", "li.total_transactions <=", int, lambda v: int(v)),
            ("min_properties_owned", "li.properties_owned >=", int, lambda v: int(v)),
            ("max_properties_owned", "li.properties_owned <=", int, lambda v: int(v)),
            (
                "min_avg_sale_price",
                "li.avg_sale_price_cents >=",
                int,
                lambda v: int(round(dollars_to_cents(v))),
            ),
            (
                "max_avg_sale_price",
                "li.avg_sale_price_cents <=",
                int,
                lambda v: int(round(dollars_to_cents(v))),
            ),
        )
        for key, sql, _, conv in intel_bounds:
            value = f.get(key)
            if value is not None and value != "":
                try:
                    where.append(f"{sql} ${idx}")
                    params.append(conv(value))
                    idx += 1
                except (TypeError, ValueError):
                    where.append("1 = 0")

        # Buyer No-Answer floor is applied AFTER every eligibility predicate
        # (reservations, holds, retry window, ownership, exclude_ids) in the
        # eligible_buyers CTE below; calculating it beforehand let an
        # ineligible lower-count buyer starve the queue.
        no_answer_floor = list_id == "buyer-no-answer-list"

        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM contact_reservations cr
                WHERE cr.entity_type = 'buyer' AND cr.entity_id = b.id
                  AND cr.status = 'active'
            )
            """
        )
        where.append(
            """
            NOT EXISTS (
                SELECT 1 FROM active_call_sessions acs
                WHERE acs.status = 'active' AND acs.deleted_at IS NULL
                  AND acs.buyer_id = b.id
            )
            """
        )
        where.append(_callback_hold_clause("b", "buyer", "b.phone_key"))
        where.append(_message_response_hold_clause("b", "buyer", "b.phone_key"))
        where.append(_phone_reservation_clause("b", "b.phone_key"))
        if list_id != BUYER_CALL_AGAIN_LIST_ID:
            where.append(
                f"""
                NOT EXISTS (
                    SELECT 1 FROM call_logs cl
                    WHERE cl.buyer_id = b.id
                      AND cl.direction = 'outbound'
                      AND cl.created_at >= ${idx}
                      AND COALESCE(cl.disposition, '') NOT IN
                          ('Answered', 'Call Again', 'Nurture', 'Active Deals', 'Active')
                      AND COALESCE(cl.business_outcome, '') NOT IN
                          ('brief_contact', 'productive_conversation', 'requested_callback',
                           'not_interested', 'do_not_contact', 'wrong_number')
                )
                """
            )
            params.append(cutoff_iso)
            idx += 1
        if exclude_ids:
            where.append(f"NOT (b.id = ANY(${idx}::TEXT[]))")
            params.append(list(exclude_ids))
            idx += 1

        if sort_column:
            direction = "ASC" if str(f.get("sort_dir") or "").lower() == "asc" else "DESC"
            order = f"{sort_column} {direction} NULLS LAST, b.created_at DESC, b.id ASC"
        elif list_id == "buyer-no-answer-list":
            order = "b.last_contacted_at ASC NULLS LAST, b.id ASC"
        else:
            order = "b.last_contacted_at DESC NULLS LAST, b.created_at DESC, b.id ASC"

        from_sql = "FROM buyers b"
        if intel_join:
            from_sql += (
                " LEFT JOIN LATERAL ("
                "SELECT total_transactions, avg_sale_price_cents, properties_owned, "
                "last_imported_at FROM buyer_intelligence bi "
                "WHERE bi.buyer_id = b.id AND bi.deleted_at IS NULL "
                "ORDER BY bi.last_imported_at DESC, bi.id DESC LIMIT 1"
                ") li ON TRUE"
            )

        row = await conn.fetchrow(
            f"""
            WITH eligible_buyers AS MATERIALIZED (
                SELECT b.id, b.no_answer_count
                FROM buyers b
                {(
                    " LEFT JOIN LATERAL ("
                    "SELECT total_transactions, avg_sale_price_cents, properties_owned, "
                    "last_imported_at FROM buyer_intelligence bi "
                    "WHERE bi.buyer_id = b.id AND bi.deleted_at IS NULL "
                    "ORDER BY bi.last_imported_at DESC, bi.id DESC LIMIT 1"
                    ") li ON TRUE"
                    if intel_join else ""
                )}
                WHERE {' AND '.join(where)}
            )
            SELECT b.*
            {from_sql.replace("FROM buyers b", "FROM buyers b JOIN eligible_buyers eb ON eb.id = b.id")}
            WHERE {("b.no_answer_count = (SELECT MIN(no_answer_count) FROM eligible_buyers)" if no_answer_floor else "TRUE")}
            ORDER BY {order}
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

    # ── Public API ─────────────────────────────────────────────────────────
    async def acquire_next(
        self,
        *,
        current_user: dict,
        entity_type: str,
        list_id: Optional[str] = None,
        market: Optional[str] = None,
        mode: str = QUEUE_MODE_SHARED,
        owner_operator_id: Optional[str] = None,
        exclude_ids: Optional[list[str]] = None,
        ad_hoc: bool = False,
        filters: Optional[dict] = None,
        ttl_seconds: Optional[int] = None,
    ) -> Optional[dict]:
        """Atomically reserve and return the next eligible contact, or None."""
        etype = _normalize_entity_type(entity_type)
        mode_norm = (mode or QUEUE_MODE_SHARED).strip().lower()
        if mode_norm == "coverage":
            mode_norm = QUEUE_MODE_COVERAGE
        if mode_norm not in VALID_MODES:
            raise ValueError("mode must be shared, mine, or owner")
        if not ad_hoc and not list_id:
            raise ValueError("list_id is required for list-based shared queues")
        if not ad_hoc and _is_legacy_callback_list(list_id):
            try:
                from callbacks.service import callback_workflow_enabled

                if callback_workflow_enabled():
                    raise ValueError(
                        "Legacy callback lists are read-only; manage callbacks in the Calls workspace"
                    )
            except ImportError:
                raise ValueError(
                    "Legacy callback lists are read-only; manage callbacks in the Calls workspace"
                )

        organization_id = current_user.get("organization_id")
        operator_id = current_user.get("operator_id")
        if not operator_id:
            return None

        target_owner_id: Optional[str] = None
        if mode_norm == QUEUE_MODE_MINE:
            target_owner_id = operator_id
        elif mode_norm == QUEUE_MODE_COVERAGE:
            target_owner_id = owner_operator_id or operator_id

        # Seller prospects now participate in ownership-aware queues; shared
        # = unassigned eligible prospects, mine/coverage = assigned rep.
        ttl = int(ttl_seconds or DEFAULT_RESERVATION_TTL_SECONDS)
        ttl = max(5, min(ttl, MAX_RESERVATION_TTL_SECONDS))
        retry_minutes = _clamp_retry_minutes(
            int(os.getenv("DIALER_RETRY_INTERVAL_MINUTES", DEFAULT_RETRY_INTERVAL_MINUTES))
        )

        now = _now()
        now_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=ttl)).isoformat()
        cutoff_iso = (now - timedelta(minutes=retry_minutes)).isoformat()
        exclude = [str(x) for x in (exclude_ids or []) if x]

        async with transaction(self.db) as conn:
            # Serialize allocation for this entity family. Allocation is a
            # short DB-only transaction, so a global-per-type advisory lock is
            # proportional and eliminates candidate race loops across
            # overlapping lists and shared-org buyer pools.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                f"dialer-alloc:{etype}",
            )
            await self._expire_stale_reservations(conn, now_iso)

            if etype == ENTITY_TYPE_LEAD:
                contact = await self._select_lead(
                    conn,
                    organization_id=organization_id,
                    list_id=list_id,
                    market=market,
                    ad_hoc=ad_hoc,
                    exclude_ids=exclude,
                    cutoff_iso=cutoff_iso,
                    mode=mode_norm,
                    target_owner_id=target_owner_id,
                )
            elif etype == ENTITY_TYPE_AGENT:
                contact = await self._select_agent(
                    conn,
                    organization_id=organization_id,
                    list_id=list_id,
                    market=market,
                    ad_hoc=ad_hoc,
                    mode=mode_norm,
                    target_owner_id=target_owner_id,
                    exclude_ids=exclude,
                    cutoff_iso=cutoff_iso,
                )
            else:
                contact = await self._select_buyer(
                    conn,
                    organization_id=organization_id,
                    list_id=list_id,
                    market=market,
                    ad_hoc=ad_hoc,
                    mode=mode_norm,
                    target_owner_id=target_owner_id,
                    exclude_ids=exclude,
                    cutoff_iso=cutoff_iso,
                    filters=filters,
                )

            if contact is None:
                return None

            phone_key_value = (
                contact.get("owner_phone_key")
                if etype == ENTITY_TYPE_LEAD
                else contact.get("phone_key")
            )
            reservation_id = await self._insert_reservation(
                conn,
                organization_id=organization_id,
                entity_type=etype,
                entity_id=str(contact["id"]),
                list_id=list_id,
                operator_id=operator_id,
                now_iso=now_iso,
                expires_at=expires_iso,
                phone_key=phone_key_value,
            )
            if reservation_id is None:
                return None
            return {
                "entity_type": etype,
                "contact": contact,
                "reservation": {
                    "id": reservation_id,
                    "entity_type": etype,
                    "entity_id": str(contact["id"]),
                    "operator_id": operator_id,
                    "list_id": list_id,
                    "phone_key": phone_key_value,
                    "acquired_at": now_iso,
                    "expires_at": expires_iso,
                },
            }

    async def release_reservation(
        self,
        reservation_id: str,
        *,
        operator_id: Optional[str],
        is_admin: bool = False,
        reason: str = "released",
    ) -> bool:
        """Release one reservation held by the caller (admins may release any)."""
        now_iso = _now().isoformat()
        if is_admin:
            result = await self.db.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2,
                    released_by_operator_id = $4
                WHERE id = $3 AND status = 'active'
                  AND confirmed_at IS NULL AND call_sid IS NULL
                  AND initiation_call_sid IS NULL
                """,
                now_iso, reason, reservation_id, operator_id,
            )
        else:
            result = await self.db.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2,
                    released_by_operator_id = $4
                WHERE id = $3 AND operator_id = $4 AND status = 'active'
                  AND confirmed_at IS NULL AND call_sid IS NULL
                  AND initiation_call_sid IS NULL
                """,
                now_iso, reason, reservation_id, operator_id,
            )
        try:
            return int(str(result).split()[-1]) > 0
        except (ValueError, IndexError):
            return False

    async def release_active_for_entity(
        self,
        entity_type: str,
        entity_id: str,
        *,
        operator_id: Optional[str],
        is_admin: bool = False,
        reason: str = "released",
    ) -> bool:
        """Release the active reservation for a contact (skip / disposition)."""
        etype = _normalize_entity_type(entity_type)
        now_iso = _now().isoformat()
        if is_admin:
            result = await self.db.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2,
                    released_by_operator_id = $5
                WHERE entity_type = $3 AND entity_id = $4 AND status = 'active'
                  AND confirmed_at IS NULL AND call_sid IS NULL
                  AND initiation_call_sid IS NULL
                """,
                now_iso, reason, etype, entity_id, operator_id,
            )
        else:
            result = await self.db.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $1, release_reason = $2,
                    released_by_operator_id = $5
                WHERE entity_type = $3 AND entity_id = $4
                  AND operator_id = $5 AND status = 'active'
                  AND confirmed_at IS NULL AND call_sid IS NULL
                  AND initiation_call_sid IS NULL
                """,
                now_iso, reason, etype, entity_id, operator_id,
            )
        try:
            return int(str(result).split()[-1]) > 0
        except (ValueError, IndexError):
            return False

    async def renew_reservation(
        self,
        reservation_id: str,
        *,
        operator_id: Optional[str],
        ttl_seconds: Optional[int] = None,
    ) -> Optional[dict]:
        """Extend a live reservation (e.g. while the operator reviews a contact)."""
        ttl = max(5, min(int(ttl_seconds or DEFAULT_RESERVATION_TTL_SECONDS), MAX_RESERVATION_TTL_SECONDS))
        now = _now()
        expires_iso = (now + timedelta(seconds=ttl)).isoformat()
        row = await self.db.fetchrow(
            """
            UPDATE contact_reservations
            SET expires_at = $1
            WHERE id = $2 AND operator_id = $3 AND status = 'active'
            RETURNING id, entity_type, entity_id, operator_id, list_id,
                      acquired_at, expires_at
            """,
            expires_iso, reservation_id, operator_id,
        )
        return dict(row) if row else None

    async def attach_active_call(
        self,
        *,
        entity_type: str,
        entity_id: str,
        operator_id: str,
        call_sid: str,
        organization_id: Optional[str] = None,
        list_id: Optional[str] = None,
    ) -> None:
        """
        Protect the reservation while the call is live: link the call_sid and
        extend expiry past any normal abandonment window. If the operator is
        dialing outside the shared queue (ad-hoc), create an active reservation
        if the contact is unreserved so queue allocation still cannot hand the
        same contact to another representative during the call.
        """
        etype = _normalize_entity_type(entity_type)
        now = _now()
        now_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=ACTIVE_CALL_EXPIRY_SECONDS)).isoformat()
        result = await self.db.execute(
            """
            UPDATE contact_reservations
            SET call_sid = COALESCE(call_sid, $1),
                confirmed_at = COALESCE(confirmed_at, $6),
                expires_at = $2
            WHERE entity_type = $3 AND entity_id = $4
              AND operator_id = $5 AND status = 'active'
            """,
            call_sid, expires_iso, etype, entity_id, operator_id, now_iso,
        )
        try:
            updated = int(str(result).split()[-1])
        except (ValueError, IndexError):
            updated = 0
        if updated > 0:
            return
        try:
            await self.db.execute(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, list_id,
                    operator_id, status, call_sid, acquired_at, expires_at,
                    confirmed_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8, $9, $8)
                ON CONFLICT DO NOTHING
                """,
                str(uuid.uuid4()), organization_id, etype, entity_id, list_id,
                operator_id, call_sid, now_iso, expires_iso,
            )
        except Exception:
            # Reservation protection is best-effort for direct dials; the
            # candidate query's active_call_sessions guard remains authoritative.
            pass

    async def release_for_call_sid(self, call_sid: Optional[str], reason: str = "call_ended") -> None:
        """Release the reservation attached to a call when the call ends."""
        if not call_sid:
            return
        now_iso = _now().isoformat()
        await self.db.execute(
            """
            UPDATE contact_reservations
            SET status = 'released', released_at = $1, release_reason = $2,
                initiation_call_sid = NULL, initiation_started_at = NULL
            WHERE (call_sid = $3 OR initiation_call_sid = $3) AND status = 'active'
            """,
            now_iso, reason, call_sid,
        )
        await self.db.execute(
            "DELETE FROM operator_call_occupancy WHERE call_sid = $1", call_sid
        )
        await self.db.execute(
            """
            UPDATE call_logs
            SET outbound_dispatch_state = CASE
                    WHEN outbound_dispatch_state = 'initiating' THEN 'failed'
                    ELSE 'initiated'
                END,
                outbound_dispatch_failed_at = CASE
                    WHEN outbound_dispatch_state = 'initiating' THEN $1
                    ELSE outbound_dispatch_failed_at
                END,
                outbound_dispatch_failure_reason = CASE
                    WHEN outbound_dispatch_state = 'initiating' THEN $2
                    ELSE NULL
                END,
                outbound_dispatch_initiated_at = CASE
                    WHEN outbound_dispatch_state = 'initiating' THEN outbound_dispatch_initiated_at
                    ELSE COALESCE(outbound_dispatch_initiated_at, $1)
                END,
                outbound_dispatch_reconciled_at = $1,
                outbound_dispatch_reconciliation_source = 'call_termination_webhook'
            WHERE call_sid = $3
              AND outbound_dispatch_state IN (
                  'initiating', 'dispatching', 'uncertain', 'interrupted'
              )
            """,
            now_iso, reason, call_sid,
        )

    async def list_active_reservations(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """Diagnostics: active reservations for an organization."""
        if organization_id:
            rows = await self.db.fetch(
                """
                SELECT * FROM contact_reservations
                WHERE status = 'active' AND organization_id = $1
                ORDER BY acquired_at DESC
                """,
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                "SELECT * FROM contact_reservations WHERE status = 'active' ORDER BY acquired_at DESC"
            )
        return [dict(r) for r in rows]
