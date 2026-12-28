"""
backend/analytics/service.py

Analytics aggregation queries. All queries are read-only and run against
the existing operational tables plus the audit tables introduced in
migration 002 (lead_stage_history, agent_status_history, message_logs).

Timestamp columns are stored as ISO-8601 TEXT throughout the schema, so
range filters use string bounds ('YYYY-MM-DDTHH:MM:SSZ') which compare
correctly lexicographically. Median computations cast to timestamptz
inside the query.

Legacy rows occasionally hold '' instead of NULL in timestamp columns;
NULLIF(x, '') guards every cast so one dirty row cannot 500 the whole
endpoint (invalid input syntax for type timestamp with time zone: "").
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

import asyncpg

from core.demo import DEMO_ORG_ID
from leads.constants import PIPELINE_LANES, PIPELINE_SKIP_EDGES, STAGE_ORDER

Period = Literal["daily", "weekly", "monthly", "yearly", "all"]

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"

# 'All Time' is an unbounded lower bound rather than a magic number sprinkled
# through the queries; every timestamp column is ISO TEXT and sorts correctly
# against this value.
ALL_TIME_START = "1970-01-01T00:00:00Z"

# Phase 2D dual-era conversation classification:
# - New records with a structured outcome are authoritative: only human
#   outcomes count (Wrong Number/technical outcomes never count; duration is
#   never used to infer a conversation).
# - Historical rows without a structured outcome keep the legacy duration /
#   disposition heuristic so history is preserved without fabricated outcomes.
_DUAL_ERA_HUMAN_OUTCOMES = (
    "'brief_contact','productive_conversation','requested_callback',"
    "'not_interested','do_not_contact'"
)
_DUAL_ERA_NEGATIVE = (
    "'No Answer','No Answer (VM Drop)','missed','busy','failed'"
)
_DUAL_ERA_CONVERSATION = (
    "(CASE WHEN business_outcome IS NOT NULL "
    f"THEN business_outcome IN ({_DUAL_ERA_HUMAN_OUTCOMES}) "
    "ELSE (COALESCE(duration, 0) > 30 "
    f"AND COALESCE(disposition, '') NOT IN ({_DUAL_ERA_NEGATIVE})) END)"
)
_DUAL_ERA_INBOUND_ANSWERED = (
    "(CASE WHEN business_outcome IS NOT NULL "
    f"THEN business_outcome IN ({_DUAL_ERA_HUMAN_OUTCOMES}) "
    "ELSE (COALESCE(duration, 0) > 0 "
    f"AND COALESCE(disposition, '') NOT IN ({_DUAL_ERA_NEGATIVE})) END)"
)


def _display_name(row: dict) -> str:
    """Operator display name: 'First Last', falling back to the username."""
    full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
    return full or row.get("username") or "Unknown"


def period_bounds(period: Period) -> tuple[str, str]:
    """Return (start, end) ISO strings for the requested period (UTC)."""
    now = datetime.now(timezone.utc)
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    if period == "daily":
        start = day_start
    elif period == "weekly":
        start = day_start - timedelta(days=day_start.weekday())  # Monday
    elif period == "monthly":
        start = day_start.replace(day=1)
    elif period == "yearly":
        start = day_start.replace(month=1, day=1)
    else:  # all — before any row can exist
        start = datetime(1970, 1, 1, tzinfo=timezone.utc)

    end = now
    return start.strftime(_TS_FMT), end.strftime(_TS_FMT)


def since(days: int) -> str:
    """Return the ISO bound for `days` ago (UTC)."""
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime(_TS_FMT)


class AnalyticsService:
    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ==========================================================================
    # Period/days-based entry points used by the router
    # ==========================================================================

    async def get_activity_by_period(self, period: Period, organization_id: Optional[str] = None) -> dict:
        """Activity metrics plus the resolved period bounds."""
        start, end = period_bounds(period)
        data = await self.get_activity(start, end, organization_id=organization_id)
        return {"period_start": start, "period_end": end, **data}

    async def get_funnel_by_period(self, period: Period, organization_id: Optional[str] = None) -> dict:
        """Pipeline funnel for the leads acquired in `period`."""
        start, end = period_bounds(period)
        data = await self.get_funnel(start, end, organization_id=organization_id)
        return {"period": period, "period_start": start, "period_end": end, **data}

    async def get_sources_by_period(self, period: Period, organization_id: Optional[str] = None) -> dict:
        """Source performance for the leads/agents/buyers acquired in `period`."""
        start, end = period_bounds(period)
        data = await self.get_sources(start, end, organization_id=organization_id)
        return {"period": period, "period_start": start, "period_end": end, **data}

    async def get_operators_by_period(
        self,
        period: Period,
        organization_id: Optional[str] = None,
        operator_usernames: Optional[list[str]] = None,
    ) -> dict:
        """Per-operator leaderboard plus the resolved period bounds."""
        start, end = period_bounds(period)
        operators = await self.get_operators(
            start, end, organization_id=organization_id,
            operator_usernames=operator_usernames,
        )
        return {"period_start": start, "period_end": end, "operators": operators}

    # ==========================================================================
    # Team performance leaderboard (admin/manager only — scoped by team)
    # ==========================================================================

    async def get_team_last_days(
        self,
        days: int,
        organization_id: Optional[str] = None,
        operator_ids: Optional[list[str]] = None,
    ) -> dict:
        """
        Team-performance stats over the last `days` days.

        operator_ids is the scoped operators.id list from
        core.deps.get_scoped_operator_ids: None (admin) means every operator
        in the organization; a list (manager) means self + direct reports.
        """
        start = since(days)
        end = datetime.now(timezone.utc).strftime(_TS_FMT)
        operators = await self.get_team_stats(
            start, end, organization_id=organization_id, operator_ids=operator_ids
        )
        return {"period_start": start, "period_end": end, "operators": operators}

    async def get_team_stats(
        self,
        start: str,
        end: str,
        organization_id: Optional[str] = None,
        operator_ids: Optional[list[str]] = None,
    ) -> list[dict]:
        """
        Per-operator dials, talk time, leads claimed, and leads converted for
        [start, end). Rows are only produced for operators in the scoped set
        (or every active org operator when operator_ids is None).
        """
        # Resolve the scoped operator set (ids + usernames + display names).
        # call_logs / lead_stage_history store the JWT `sub` (username), while
        # campaign_lists.claimed_by_user_id stores operators.id — both joins
        # below need their matching key.
        if operator_ids is None:
            rows = await self.db.fetch(
                """
                SELECT id, username, first_name, last_name
                FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND ($1::TEXT IS NULL OR organization_id = $1)
                """,
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id, username, first_name, last_name
                FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND id = ANY($1)
                """,
                list(operator_ids),
            )
        ops = [dict(r) for r in rows]
        if not ops:
            return []
        usernames = [o["username"] for o in ops]
        op_ids = [o["id"] for o in ops]

        # Dials + talk time (outbound calls only) and buyer dial breakdown.
        call_rows = await self.db.fetch(
            """
            SELECT operator_id,
                   COUNT(*) AS dials_count,
                   COUNT(*) FILTER (WHERE buyer_id IS NOT NULL) AS buyer_dials_count,
                   COALESCE(SUM(COALESCE(duration, 0)), 0) AS talk_time_seconds
            FROM call_logs
            WHERE direction = 'outbound'
              AND operator_id IS NOT NULL
              AND created_at >= $1 AND created_at < $2
              AND operator_id = ANY($3)
            GROUP BY operator_id
            """,
            start, end, usernames,
        )

        # Conversions: distinct leads moved to 'Under Contract' by the
        # operator inside the window.
        conversion_rows = await self.db.fetch(
            """
            SELECT operator_id, COUNT(DISTINCT lead_id) AS leads_converted
            FROM lead_stage_history
            WHERE to_stage = 'Under Contract'
              AND operator_id IS NOT NULL
              AND changed_at >= $1 AND changed_at < $2
              AND operator_id = ANY($3)
            GROUP BY operator_id
            """,
            start, end, usernames,
        )

        # Leads claimed: leads in lists the operator claimed inside the window
        # (claim = list-level; claimed_at is the current claim's timestamp).
        # Phase 3: when shared inventory allocation is enabled, claims are
        # retired and the legacy `leads_claimed` metric is sourced from the
        # allocation ledger (lead allocations in the period).
        from core.feature_flags import inventory_allocation_enabled
        if inventory_allocation_enabled():
            claim_rows = await self.db.fetch(
                """
                SELECT wa.allocated_to_operator_id AS operator_id,
                       COUNT(DISTINCT wa.entity_id) AS leads_claimed
                FROM work_allocations wa
                WHERE wa.entity_type = 'lead'
                  AND wa.allocated_to_operator_id = ANY($1)
                  AND wa.allocated_at >= $2 AND wa.allocated_at < $3
                GROUP BY wa.allocated_to_operator_id
                """,
                op_ids, start, end,
            )
        else:
            claim_rows = await self.db.fetch(
                """
                SELECT cl.claimed_by_user_id AS operator_id,
                       COUNT(DISTINCT l.id) AS leads_claimed
                FROM campaign_lists cl
                JOIN leads l ON l.list_id = cl.id AND l.deleted_at IS NULL
                WHERE cl.claimed_by_user_id = ANY($1)
                  AND cl.deleted_at IS NULL
                  AND cl.claimed_at >= $2 AND cl.claimed_at < $3
                GROUP BY cl.claimed_by_user_id
                """,
                op_ids, start, end,
            )

        calls_by_username = {r["operator_id"]: r for r in call_rows}
        conv_by_username = {r["operator_id"]: r["leads_converted"] for r in conversion_rows}
        claimed_by_id = {r["operator_id"]: r["leads_claimed"] for r in claim_rows}

        stats = []
        for op in ops:
            dials = calls_by_username.get(op["username"])
            stats.append({
                "operator_id": op["id"],
                "operator_name": _display_name(op),
                "dials_count": dials["dials_count"] if dials else 0,
                "buyer_dials_count": (dials.get("buyer_dials_count") or 0) if dials else 0,
                "talk_time_seconds": dials["talk_time_seconds"] if dials else 0,
                "leads_claimed": claimed_by_id.get(op["id"], 0),
                "leads_converted": conv_by_username.get(op["username"], 0),
            })
        stats.sort(key=lambda s: (-s["dials_count"], s["operator_name"]))
        return stats

    # ==========================================================================
    # Activity
    # ==========================================================================

    async def get_activity(self, start: str, end: str, organization_id: Optional[str] = None) -> dict:
        # P1-5: tenant scope. call_logs/message_logs rows are attributed via
        # their operator/lead/agent links; rows with NO attribution at all
        # (e.g. inbound calls from unknown numbers) carry no tenant signal and
        # remain visible to every org.
        # NOTE: operator_id stores the JWT `sub` (username), not operators.id —
        # the org subquery must compare against operators.username.
        calls_org = ""
        calls_params: list = [start, end]
        if organization_id:
            # The read-only demo tenant must never ingest unattributed rows
            # from the live tenant; real orgs keep the legacy shared-inbound
            # visibility.
            unattributed = (
                " OR (operator_id IS NULL AND lead_id IS NULL AND agent_id IS NULL AND buyer_id IS NULL)"
                if organization_id != DEMO_ORG_ID
                else ""
            )
            calls_org = f"""
              AND (
                    operator_id IN (SELECT username FROM operators WHERE organization_id = $3)
                 OR lead_id IN (SELECT id FROM leads WHERE organization_id = $3)
                 OR agent_id IN (SELECT id FROM agents WHERE organization_id = $3)
                 OR buyer_id IN (SELECT id FROM buyers WHERE organization_id = $3){unattributed}
              )"""
            calls_params.append(organization_id)

        # A conversation is any call that reached a human, regardless of
        # direction: an answered inbound call (the caller dialed us and the
        # operator picked up) is just as much a conversation as an answered
        # outbound dial. Excluding inbound calls undercounted Conversations
        # and skewed the average length (e.g. one outbound + one inbound
        # conversation reported as a single conversation).
        calls = await self.db.fetchrow(
            f"""
            SELECT
                -- Outbound categories are mutually exclusive and sum to
                -- total_dials: buyer takes precedence over agent, then prospect.
                COUNT(*) FILTER (
                    WHERE direction = 'outbound' AND buyer_id IS NULL AND agent_id IS NULL
                ) AS prospect_dials,
                COUNT(*) FILTER (
                    WHERE direction = 'outbound' AND buyer_id IS NULL AND agent_id IS NOT NULL
                ) AS agent_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound' AND buyer_id IS NOT NULL) AS buyer_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound') AS total_dials,
                COUNT(*) FILTER (
                    WHERE direction = 'outbound'
                      AND {_DUAL_ERA_CONVERSATION}
                ) AS outbound_conversations,
                COUNT(*) FILTER (
                    WHERE direction = 'inbound'
                      AND {_DUAL_ERA_CONVERSATION}
                ) AS inbound_conversations,
                COUNT(*) FILTER (
                    WHERE direction IN ('outbound', 'inbound')
                      AND {_DUAL_ERA_CONVERSATION}
                ) AS conversations,
                COUNT(*) FILTER (
                    WHERE direction = 'inbound'
                      AND {_DUAL_ERA_INBOUND_ANSWERED}
                ) AS inbound_answered,
                COALESCE(AVG(duration) FILTER (
                    WHERE direction IN ('outbound', 'inbound')
                      AND {_DUAL_ERA_CONVERSATION}
                ), 0) AS avg_conversation_seconds,
                COUNT(*) FILTER (WHERE direction = 'inbound') AS inbound_calls,
                COUNT(*) FILTER (WHERE direction = 'inbound' AND disposition IN ('missed', 'busy')) AS missed_inbound,
                COUNT(*) FILTER (
                    WHERE disposition = 'No Answer (VM Drop)'
                       OR business_outcome = 'voicemail'
                ) AS vm_drops
            FROM call_logs
            WHERE created_at >= $1 AND created_at < $2{calls_org}
            """,
            *calls_params,
        )

        offers_org = ""
        offers_params: list = [start, end]
        if organization_id:
            offers_org = " AND organization_id = $3"
            offers_params.append(organization_id)

        offers = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE draft_sent_at >= $1 AND draft_sent_at < $2) AS drafts_sent,
                COUNT(*) FILTER (WHERE offer_sent_at >= $1 AND offer_sent_at < $2) AS offers_sent,
                COUNT(*) FILTER (WHERE offer_submitted_at >= $1 AND offer_submitted_at < $2) AS offers_submitted,
                COUNT(*) FILTER (WHERE contract_signed_at >= $1 AND contract_signed_at < $2) AS contracts_signed,
                COUNT(*) FILTER (WHERE verbal_offer_given_at >= $1 AND verbal_offer_given_at < $2) AS verbal_offers_given
            FROM leads
            WHERE deleted_at IS NULL{offers_org}
            """,
            *offers_params,
        )

        sched_org = ""
        sched_params: list = [start, end, end]
        if organization_id:
            sched_org = " AND organization_id = $4"
            sched_params.append(organization_id)

        scheduling = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE created_at >= $1 AND created_at < $2) AS followups_scheduled,
                COUNT(*) FILTER (WHERE status = 'Completed' AND updated_at >= $1 AND updated_at < $2) AS followups_completed,
                COUNT(*) FILTER (WHERE status = 'Canceled' AND updated_at >= $1 AND updated_at < $2) AS followups_canceled,
                -- Overdue is scoped to the period (event_time >= start): an
                -- unbounded `event_time < now` also counted every past
                -- instance of a recurring series (materialized up to 90 days
                -- ahead and never auto-advanced), inflating it forever.
                COUNT(*) FILTER (WHERE status = 'Pending' AND event_time >= $1 AND event_time < $3) AS followups_overdue
            FROM events
            WHERE deleted_at IS NULL{sched_org}
            """,
            *sched_params,
        )

        agents_org = ""
        sourcing_params: list = [start, end]
        if organization_id:
            agents_org = " AND organization_id = $3"
            sourcing_params.append(organization_id)

        sourcing_agents = await self.db.fetchval(
            f"SELECT COUNT(*) FROM agents WHERE created_at >= $1 AND created_at < $2{agents_org}",
            *sourcing_params,
        )

        prospects_org = ""
        prospects_params: list = [start, end]
        if organization_id:
            prospects_org = " AND organization_id = $3"
            prospects_params.append(organization_id)

        sourcing_prospects = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM leads
            WHERE kanban_stage = 'Prospect' AND deleted_at IS NULL
              AND created_at >= $1 AND created_at < $2{prospects_org}
            """,
            *prospects_params,
        )

        # Phase 2E org-scoping fix: SMS rows are scoped through their
        # conversation's organization instead of message_logs.lead_id (agent
        # and buyer messages have lead_id NULL, which previously leaked across
        # organizations and inflated/missed counts depending on the caller).
        sms_org = ""
        sms_params: list = [start, end]
        if organization_id:
            sms_org = " AND c.organization_id = $3"
            sms_params.append(organization_id)

        # 'delivered'/'accepted' are successful sends; terminal failed and
        # undelivered count against deliverability.
        sms = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE m.status IN ('sent', 'delivered', 'accepted')) AS sms_sent,
                COUNT(*) FILTER (WHERE m.status IN ('failed', 'undelivered')) AS sms_failed
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            WHERE m.created_at >= $1 AND m.created_at < $2
              AND m.direction = 'outbound'{sms_org}
            """,
            *sms_params,
        )

        total_dials = calls["total_dials"] or 0
        conversations = calls["conversations"] or 0
        inbound_calls = calls["inbound_calls"] or 0
        combined_calls = total_dials + inbound_calls
        outbound_conversations = calls.get("outbound_conversations") or 0
        inbound_conversations = calls.get("inbound_conversations") or 0
        inbound_answered = calls.get("inbound_answered") or 0
        combined_conversation_rate = (
            (conversations / combined_calls) if combined_calls else 0.0
        )

        return {
            "calls": {
                "prospect_dials": calls["prospect_dials"] or 0,
                "agent_dials": calls["agent_dials"] or 0,
                "buyer_dials": calls.get("buyer_dials") or 0,
                "total_dials": total_dials,
                "total_outbound_dials": total_dials,
                "inbound_calls": inbound_calls,
                "combined_calls": combined_calls,
                "outbound_conversations": outbound_conversations,
                "inbound_conversations": inbound_conversations,
                "conversations": conversations,
                "inbound_answered": inbound_answered,
                # Legacy combined rate: share of ALL calls (outbound dials +
                # inbound) that became a qualifying conversation. Kept for API
                # compatibility; new callers should read the explicit rates.
                "contact_rate": combined_conversation_rate,
                "outbound_contact_rate": (
                    outbound_conversations / total_dials if total_dials else 0.0
                ),
                "inbound_answer_rate": (
                    inbound_answered / inbound_calls if inbound_calls else 0.0
                ),
                "combined_conversation_rate": combined_conversation_rate,
                "avg_conversation_seconds": float(calls["avg_conversation_seconds"] or 0),
                # Call duration is recorded by Twilio callbacks; the >30s +
                # disposition rule is a labelled estimate, not a human-confirmed
                # conversation flag.
                "conversation_metric_basis": "duration_and_disposition_estimate",
                "missed_inbound": calls["missed_inbound"] or 0,
                "vm_drops": calls["vm_drops"] or 0,
            },
            "offers": {
                "drafts_sent": offers["drafts_sent"] or 0,
                "offers_sent": offers["offers_sent"] or 0,
                "offers_submitted": offers["offers_submitted"] or 0,
                "contracts_signed": offers["contracts_signed"] or 0,
                "verbal_offers_given": offers["verbal_offers_given"] or 0,
            },
            "scheduling": {
                "followups_scheduled": scheduling["followups_scheduled"] or 0,
                "followups_completed": scheduling["followups_completed"] or 0,
                "followups_canceled": scheduling["followups_canceled"] or 0,
                "followups_overdue": scheduling["followups_overdue"] or 0,
            },
            "sourcing": {
                "agents_scraped": sourcing_agents or 0,
                "prospects_imported": sourcing_prospects or 0,
                "sms_sent": sms["sms_sent"] or 0,
                "sms_failed": sms["sms_failed"] or 0,
            },
        }

    # ==========================================================================
    # Funnel
    # ==========================================================================

    async def get_funnel(self, start: str, end: str, organization_id: Optional[str] = None) -> dict:
        # ── Acquisition cohort ──────────────────────────────────────────────
        # Every funnel number is computed for the leads CREATED in the window
        # (transitions may happen later), so "This Month" answers "of the leads
        # I acquired this month, how many moved on" and never produces a rate
        # above 100% by mixing an in-window numerator with an out-of-window
        # denominator. Trashed leads stay in the cohort: they were still
        # acquired (decision: acquisition cost must not disappear).
        cohort_org = ""
        cohort_params: list = [start, end]
        if organization_id:
            cohort_org = " AND organization_id = $3"
            cohort_params.append(organization_id)

        cohort = await self.db.fetch(
            f"""
            SELECT id FROM leads
            WHERE created_at >= $1 AND created_at < $2{cohort_org}
            """,
            *cohort_params,
        )
        cohort_ids = [r["id"] for r in cohort]

        if cohort_ids:
            # P1-5: history tables carry no org column, so they are scoped
            # through their parent lead row (already applied by the cohort).
            stage_rows = await self.db.fetch(
                """
                SELECT to_stage,
                       COUNT(*) AS entries,
                       COUNT(DISTINCT lead_id) AS unique_leads
                FROM lead_stage_history
                WHERE lead_id = ANY($1::text[])
                GROUP BY to_stage
                """,
                cohort_ids,
            )
        else:
            stage_rows = []

        current_org = ""
        current_params: list = []
        if organization_id:
            current_org = " AND organization_id = $1"
            current_params.append(organization_id)

        current_rows = await self.db.fetch(
            f"""
            SELECT kanban_stage, COUNT(*) AS current_count
            FROM leads
            WHERE deleted_at IS NULL{current_org}
            GROUP BY kanban_stage
            """,
            *current_params,
        )

        history_by_stage = {r["to_stage"]: r for r in stage_rows}
        current_by_stage = {r["kanban_stage"]: r["current_count"] for r in current_rows}

        # 'Offer Generated' was removed (migration 010) — offers move straight
        # to 'Offer Submitted' when sent, so the funnel skips it entirely.
        # 'Dead' was removed (migration 018) — trash replaces it. 'Sent to
        # Buyers' (migration 019) is the buyer-blaster automation stage: a
        # lead advances here after its Under Contract deal is emailed to the
        # buyers in the lead's market, so the funnel ends there. 'Draft Sent'
        # (migration 054) sits between 'Ingested' and 'Offer Submitted': the
        # Marketing page emails a draft contract to the listing agent and
        # advances each covered lead here. The 'Verbal Offer Submitted' stage
        # (migration 044) was retired in 054 — a verbal offer is now a marker,
        # not a funnel step.
        # Stages documented in the canonical leads/constants.py STAGE_ORDER;
        # imported so the funnel can never diverge from the board/ratchet
        # vocabulary.
        stage_order = list(STAGE_ORDER)
        lead_funnel = []
        for stage in stage_order:
            hist = history_by_stage.get(stage)
            lead_funnel.append({
                "stage": stage,
                "entries": (hist["entries"] if hist else 0),
                "unique_leads": (hist["unique_leads"] if hist else 0),
                "current_count": current_by_stage.get(stage, 0),
            })

        # ── Stage-to-stage conversion (two-lane DAG) ────────────────────────
        # Only the edges in PIPELINE_EDGES count. A backward drag or a retired
        # stage therefore contributes nothing, and the lanes stay readable
        # instead of pretending the pipeline is one linear chain. The
        # direct Prospect→Offer Submitted edge is surfaced as a 'skip' so a
        # motivated agent is visible without looking like a normal step.
        lead_transitions = []
        for lane_name, lane_edges in PIPELINE_LANES:
            for from_stage, to_stage in lane_edges:
                if cohort_ids:
                    row = await self.db.fetchrow(
                        """
                        SELECT
                            COUNT(DISTINCT lead_id) FILTER (WHERE to_stage = $2) AS base,
                            COUNT(DISTINCT lead_id) FILTER (
                                WHERE from_stage = $2 AND to_stage = $3
                            ) AS converted
                        FROM lead_stage_history
                        WHERE lead_id = ANY($1::text[])
                          AND (to_stage = $2 OR from_stage = $2)
                        """,
                        cohort_ids, from_stage, to_stage,
                    )
                else:
                    row = {"base": 0, "converted": 0}
                base = row["base"] or 0
                converted = row["converted"] or 0
                lead_transitions.append({
                    "lane": lane_name,
                    "from_stage": from_stage,
                    "to_stage": to_stage,
                    "base": base,
                    "converted": converted,
                    "rate": (converted / base) if base else 0.0,
                    "skips_stage": (from_stage, to_stage) in PIPELINE_SKIP_EDGES,
                })

        # Agent pipeline funnel
        agent_current_org = ""
        agent_current_params: list = []
        if organization_id:
            agent_current_org = " AND organization_id = $1"
            agent_current_params.append(organization_id)

        agent_current = await self.db.fetch(
            f"""
            SELECT connection_status, COUNT(*) AS current_count
            FROM agents WHERE deleted_at IS NULL{agent_current_org}
            GROUP BY connection_status
            """,
            *agent_current_params,
        )

        agent_trans_org = ""
        agent_trans_params: list = [start, end]
        if organization_id:
            agent_trans_org = " AND agent_id IN (SELECT id FROM agents WHERE organization_id = $3)"
            agent_trans_params.append(organization_id)

        agent_transitions = await self.db.fetch(
            f"""
            SELECT to_status, COUNT(*) AS transitions_in
            FROM agent_status_history
            WHERE changed_at >= $1 AND changed_at < $2{agent_trans_org}
            GROUP BY to_status
            """,
            *agent_trans_params,
        )
        # Canonicalize the legacy 'Active Deals' label to 'Active' in Python
        # (historical agent_status_history rows are preserved verbatim).
        agent_current_map: dict[str, int] = {}
        for r in agent_current:
            key = "Active" if r["connection_status"] == "Active Deals" else r["connection_status"]
            agent_current_map[key] = agent_current_map.get(key, 0) + (r["current_count"] or 0)
        agent_trans_map: dict[str, int] = {}
        for r in agent_transitions:
            key = "Active" if r["to_status"] == "Active Deals" else r["to_status"]
            agent_trans_map[key] = agent_trans_map.get(key, 0) + (r["transitions_in"] or 0)
        agent_funnel = [
            {
                "status": status,
                "current_count": agent_current_map.get(status, 0),
                "transitions_in": agent_trans_map.get(status, 0),
            }
            for status in ("Cold", "Nurture", "Active")
        ]

        pocket_org = ""
        pocket_params: list = []
        if organization_id:
            pocket_org = " AND a.organization_id = $1"
            pocket_params.append(organization_id)

        pocket = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE l.kanban_stage = 'Agent Listing' AND a.connection_status IN ('Active', 'Active Deals')) AS pocket_listings,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status IN ('Active', 'Active Deals')) AS active_agents
            FROM agents a
            LEFT JOIN leads l ON l.agent_id = a.id AND l.deleted_at IS NULL
            WHERE a.deleted_at IS NULL{pocket_org}
            """,
            *pocket_params,
        )
        active_agents = pocket["active_agents"] or 0
        pocket_per_agent = (pocket["pocket_listings"] / active_agents) if active_agents else 0.0

        # Speed metrics (timestamps stored as ISO TEXT — cast for math).
        # Same acquisition cohort as the rest of the funnel: a lead's speed to
        # draft/offer is measured whenever it happened, even after the window.
        speed_org = ""
        speed_params: list = [start, end]
        if organization_id:
            speed_org = " AND l.organization_id = $3"
            speed_params.append(organization_id)

        speed_first_call = await self.db.fetchval(
            f"""
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hours), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    MIN(NULLIF(c.created_at, '')::timestamptz) - NULLIF(l.created_at, '')::timestamptz
                )) / 3600.0 AS hours
                FROM leads l
                JOIN call_logs c ON c.lead_id = l.id
                WHERE l.created_at >= $1 AND l.created_at < $2
                  -- A call attributed to the lead before the lead existed
                  -- would yield a negative "hours to first call" and skew the
                  -- median; only count calls at/after lead creation.
                  AND c.created_at >= l.created_at{speed_org}
                GROUP BY l.id
            ) t
            """,
            *speed_params,
        )

        # One row per cohort lead, then conditional medians. The draft
        # timestamp prefers the FIRST transition into 'Draft Sent' (history is
        # immutable) and only falls back to draft_sent_at, which is overwritten
        # on every re-send — using it alone measured the LATEST draft.
        speed_row = await self.db.fetchrow(
            f"""
            WITH cohort AS (
                SELECT
                    l.created_at,
                    COALESCE(
                        (
                            SELECT MIN(NULLIF(h.changed_at, ''))
                            FROM lead_stage_history h
                            WHERE h.lead_id = l.id AND h.to_stage = 'Draft Sent'
                        ),
                        NULLIF(l.draft_sent_at, '')
                    ) AS draft_at,
                    NULLIF(l.offer_submitted_at, '') AS offer_at,
                    NULLIF(l.contract_signed_at, '') AS contract_at
                FROM leads l
                WHERE l.created_at >= $1 AND l.created_at < $2{speed_org}
            )
            SELECT
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
                    EXTRACT(EPOCH FROM (draft_at::timestamptz - created_at::timestamptz)) / 86400.0
                ) FILTER (WHERE draft_at IS NOT NULL) AS days_to_draft,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
                    EXTRACT(EPOCH FROM (offer_at::timestamptz - draft_at::timestamptz)) / 86400.0
                ) FILTER (WHERE draft_at IS NOT NULL AND offer_at IS NOT NULL) AS days_draft_to_offer,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
                    EXTRACT(EPOCH FROM (offer_at::timestamptz - created_at::timestamptz)) / 86400.0
                ) FILTER (WHERE offer_at IS NOT NULL) AS days_to_offer,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
                    EXTRACT(EPOCH FROM (contract_at::timestamptz - offer_at::timestamptz)) / 86400.0
                ) FILTER (WHERE offer_at IS NOT NULL AND contract_at IS NOT NULL) AS days_offer_to_contract
            FROM cohort
            """,
            *speed_params,
        )

        return {
            "lead_funnel": lead_funnel,
            "lead_transitions": lead_transitions,
            "agent_funnel": agent_funnel,
            "pocket_listings_per_active_agent": float(pocket_per_agent),
            "speed": {
                "median_hours_to_first_call": float(speed_first_call) if speed_first_call is not None else None,
                "median_days_to_draft": (
                    float(speed_row["days_to_draft"])
                    if speed_row and speed_row["days_to_draft"] is not None else None
                ),
                "median_days_draft_to_offer": (
                    float(speed_row["days_draft_to_offer"])
                    if speed_row and speed_row["days_draft_to_offer"] is not None else None
                ),
                "median_days_to_offer": (
                    float(speed_row["days_to_offer"])
                    if speed_row and speed_row["days_to_offer"] is not None else None
                ),
                "median_days_offer_to_contract": (
                    float(speed_row["days_offer_to_contract"])
                    if speed_row and speed_row["days_offer_to_contract"] is not None else None
                ),
            },
        }

    # ==========================================================================
    # Sources
    # ==========================================================================

    async def get_sources(self, start: str, end: str, organization_id: Optional[str] = None) -> dict:
        # Acquisition cohorts: rows counted are entities CREATED in the window;
        # dials/conversations are bounded to the window, while drafts/offers/
        # contracts follow the cohort whenever they happened (same semantics as
        # the funnel). Trashed leads are included — acquisition cost must not
        # disappear because the record was later trashed.
        #
        # Populations are mutually exclusive and evaluated in this order:
        #   buyer    — a buyer-intent lead (never sent seller offers)
        #   listing  — an agent pocket listing / on-market property
        #   seller   — everything else (off-market, inbound and prospect)
        # AGENT-type lists (sourcing destination=agent) are not any of the
        # three: they hold sourced agent contacts, not acquisition leads.
        # buyer_intent is the durable signal; the list flag remains a fallback
        # for rows that predate migration 067's backfill.
        # Buyer-intent leads / buyer lists are NOT reported from `leads`:
        # buyers are first-class rows in `buyers` (migration 073). Migrated
        # buyer-intent leads have a soft-deleted lead row plus a buyer row, so
        # excluding them here (and using the dedicated buyer queries below)
        # prevents double-counting. Buyers are reported in their own cohort.
        population_sql = """
            CASE
                WHEN COALESCE(cl.list_type, '') = 'AGENT' THEN 'excluded'
                WHEN COALESCE(l.buyer_intent, 0) = 1
                  OR COALESCE(cl.is_buyer_list, 0) = 1 THEN 'excluded'
                WHEN l.kanban_stage = 'Agent Listing'
                  OR l.lead_source IN ('Zillow', 'Agent Listing')
                  OR l.agent_id IS NOT NULL THEN 'listing'
                ELSE 'seller'
            END
        """

        src_org = ""
        src_params: list = [start, end]
        if organization_id:
            src_org = " AND l.organization_id = $3"
            src_params.append(organization_id)

        rows = await self.db.fetch(
            f"""
            SELECT
                {population_sql} AS population,
                -- `Unknown` is not a source. A blank attribution is reported with a
                -- population-appropriate bucket below ('Prospects' for sellers,
                -- 'Agent Listing' for listings, 'Buyers' for buyer lists).
                COALESCE(NULLIF(l.lead_source, ''), '') AS lead_source,
                COUNT(DISTINCT l.id) AS leads,
                COUNT(DISTINCT l.id) FILTER (
                    WHERE NULLIF(l.draft_sent_at, '') IS NOT NULL
                ) AS drafts,
                COUNT(DISTINCT l.id) FILTER (
                    WHERE NULLIF(l.draft_sent_at, '') IS NOT NULL
                      AND NULLIF(l.offer_submitted_at, '') IS NOT NULL
                ) AS drafts_converted,
                COUNT(DISTINCT l.id) FILTER (
                    WHERE NULLIF(l.offer_submitted_at, '') IS NOT NULL
                ) AS offers,
                COUNT(DISTINCT l.id) FILTER (
                    WHERE NULLIF(l.contract_signed_at, '') IS NOT NULL
                ) AS contracts,
                AVG(EXTRACT(EPOCH FROM (
                    NULLIF(l.offer_submitted_at, '')::timestamptz - NULLIF(l.created_at, '')::timestamptz
                )) / 86400.0) FILTER (WHERE NULLIF(l.offer_submitted_at, '') IS NOT NULL) AS avg_days_to_offer,
                AVG(EXTRACT(EPOCH FROM (
                    NULLIF(l.draft_sent_at, '')::timestamptz - NULLIF(l.created_at, '')::timestamptz
                )) / 86400.0) FILTER (WHERE NULLIF(l.draft_sent_at, '') IS NOT NULL) AS avg_days_listing_to_draft,
                AVG(EXTRACT(EPOCH FROM (
                    NULLIF(l.offer_submitted_at, '')::timestamptz - NULLIF(l.draft_sent_at, '')::timestamptz
                )) / 86400.0) FILTER (
                    WHERE NULLIF(l.draft_sent_at, '') IS NOT NULL
                      AND NULLIF(l.offer_submitted_at, '') IS NOT NULL
                ) AS avg_days_draft_to_offer,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (WHERE c.direction = 'inbound') AS inbound_calls,
                COUNT(c.id) FILTER (
                    WHERE c.direction IN ('outbound', 'inbound')
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations
            FROM leads l
            LEFT JOIN campaign_lists cl ON cl.id = l.list_id
            LEFT JOIN call_logs c
                ON c.lead_id = l.id
               AND c.created_at >= $1 AND c.created_at < $2
            WHERE l.created_at >= $1 AND l.created_at < $2{src_org}
            GROUP BY population, COALESCE(NULLIF(l.lead_source, ''), '')
            ORDER BY leads DESC
            """,
            *src_params,
        )

        seller_sources: list[dict] = []
        listing_sources: list[dict] = []

        for r in rows:
            population = r["population"]
            # Legacy rows predate required attribution. Report them with a
            # bucket that names the population instead of a meaningless
            # "Unknown": a list-less seller is a sourced prospect and a pocket
            # listing is an agent listing.
            fallback_source = {
                "seller": "Prospects",
                "listing": "Agent Listing",
            }.get(population, "Prospects")
            source = r["lead_source"] or fallback_source
            leads = r["leads"] or 0
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            inbound_calls = r["inbound_calls"] or 0
            total_calls = dials + inbound_calls
            drafts = r["drafts"] or 0
            drafts_converted = r["drafts_converted"] or 0
            offers = r["offers"] or 0
            contracts = r["contracts"] or 0

            if population == "seller":
                seller_sources.append({
                    "lead_source": source,
                    "leads": leads,
                    "dials": dials,
                    "inbound_calls": inbound_calls,
                    "conversations": conversations,
                    # Both-direction contact rate, mirroring the activity card.
                    "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                    "drafts": drafts,
                    "offers": offers,
                    "offer_rate": (offers / leads) if leads else 0.0,
                    "contracts": contracts,
                    "contract_rate": (contracts / leads) if leads else 0.0,
                    "avg_days_to_offer": (
                        float(r["avg_days_to_offer"])
                        if r["avg_days_to_offer"] is not None else None
                    ),
                })
            elif population == "listing":
                # No dials column by design: pocket listings are dialed through
                # the AGENTS dialer and logged against agent_id, not lead_id, so
                # a lead-level dial count is structurally 0 and misleading.
                listing_sources.append({
                    "lead_source": source,
                    "listings": leads,
                    "drafts": drafts,
                    "draft_rate": (drafts / leads) if leads else 0.0,
                    "offers": offers,
                    "draft_to_offer_rate": (
                        (drafts_converted / drafts) if drafts else 0.0
                    ),
                    "contracts": contracts,
                    "contract_rate": (contracts / leads) if leads else 0.0,
                    "avg_days_listing_to_draft": (
                        float(r["avg_days_listing_to_draft"])
                        if r["avg_days_listing_to_draft"] is not None else None
                    ),
                    "avg_days_draft_to_offer": (
                        float(r["avg_days_draft_to_offer"])
                        if r["avg_days_draft_to_offer"] is not None else None
                    ),
                })
            # 'buyer' rows are no longer produced from leads (handled below).

        # ── Buyer acquisition sources ───────────────────────────────────────
        # Direct buyer CSV imports, migrated historical buyer-intent leads,
        # prospect→buyer conversions, website registrations, manual adds and
        # Facebook adds all live in `buyers`. Source bucket prefers the
        # originating lead/vendor source (origin_lead_source) so imported
        # vendor lists and conversions keep their acquisition attribution;
        # otherwise the buyer source itself labels the bucket.
        buyer_org = ""
        buyer_params: list = [start, end]
        if organization_id:
            buyer_org = " AND b.organization_id = $3"
            buyer_params.append(organization_id)

        buyer_source_expr = """
            COALESCE(
                NULLIF(BTRIM(b.origin_lead_source), ''),
                CASE b.source
                    WHEN 'public_form' THEN 'Website Signup'
                    WHEN 'manual' THEN 'Manual'
                    WHEN 'facebook' THEN 'Facebook'
                    WHEN 'dialer' THEN 'Prospect Conversion'
                    WHEN 'import' THEN 'Buyer Import'
                    ELSE 'Other'
                END
            )
        """

        buyer_cohort_rows = await self.db.fetch(
            f"""
            SELECT
                b.source_bucket AS lead_source,
                COUNT(DISTINCT b.id) AS buyer_contacts,
                COUNT(DISTINCT b.id) FILTER (
                    WHERE NULLIF(b.qualified_at, '') IS NOT NULL
                ) AS qualified_buyers,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (WHERE c.direction = 'inbound') AS inbound_calls,
                COUNT(c.id) FILTER (
                    WHERE c.direction IN ('outbound', 'inbound')
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations
            FROM (
                SELECT b.*,
                       {buyer_source_expr} AS source_bucket
                FROM buyers b
                WHERE b.created_at >= $1 AND b.created_at < $2{buyer_org}
            ) b
            LEFT JOIN call_logs c
                ON c.buyer_id = b.id
               AND c.created_at >= $1 AND c.created_at < $2
            GROUP BY b.source_bucket
            """,
            *buyer_params,
        )

        # Unmigrated buyer-intent leads (created post-073 or not yet converted):
        # contacts only, never qualified until they become a buyer. Excludes any
        # lead already linked to a buyer row so migration 073 records are never
        # counted twice.
        buyer_lead_rows = await self.db.fetch(
            f"""
            SELECT
                COALESCE(NULLIF(BTRIM(l.lead_source), ''), 'Buyers') AS lead_source,
                COUNT(DISTINCT l.id) AS buyer_contacts,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (WHERE c.direction = 'inbound') AS inbound_calls,
                COUNT(c.id) FILTER (
                    WHERE c.direction IN ('outbound', 'inbound')
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations
            FROM leads l
            LEFT JOIN campaign_lists cl ON cl.id = l.list_id
            LEFT JOIN call_logs c
                ON c.lead_id = l.id
               AND c.created_at >= $1 AND c.created_at < $2
            WHERE l.created_at >= $1 AND l.created_at < $2
              AND l.deleted_at IS NULL
              AND (
                  COALESCE(l.buyer_intent, 0) = 1
                  OR COALESCE(cl.is_buyer_list, 0) = 1
              )
              AND NOT EXISTS (
                  SELECT 1 FROM buyers bx WHERE bx.origin_lead_id = l.id
              ){buyer_org.replace('b.organization_id', 'l.organization_id')}
            GROUP BY COALESCE(NULLIF(BTRIM(l.lead_source), ''), 'Buyers')
            """,
            *buyer_params,
        )

        # Qualification events occurring in the selected period, regardless of
        # when the buyer was acquired (events-of-period vs cohort status).
        qualified_in_period_rows = await self.db.fetch(
            f"""
            SELECT
                {buyer_source_expr} AS lead_source,
                COUNT(DISTINCT b.id) AS qualified_in_period
            FROM buyers b
            WHERE b.qualified_at >= $1 AND b.qualified_at < $2{buyer_org}
            GROUP BY 1
            """,
            *buyer_params,
        )

        buyer_map: dict[str, dict] = {}

        def _buyer_bucket(source: str) -> dict:
            return buyer_map.setdefault(source, {
                "lead_source": source,
                "buyer_contacts": 0,
                "dials": 0,
                "inbound_calls": 0,
                "conversations": 0,
                "qualified_buyers": 0,
                "qualified_in_period": 0,
            })

        for r in buyer_cohort_rows:
            bucket = _buyer_bucket(r["lead_source"])
            bucket["buyer_contacts"] += r["buyer_contacts"] or 0
            bucket["qualified_buyers"] += r["qualified_buyers"] or 0
            bucket["dials"] += r["dials"] or 0
            bucket["inbound_calls"] += r["inbound_calls"] or 0
            bucket["conversations"] += r["conversations"] or 0

        for r in buyer_lead_rows:
            bucket = _buyer_bucket(r["lead_source"])
            bucket["buyer_contacts"] += r["buyer_contacts"] or 0
            bucket["dials"] += r["dials"] or 0
            bucket["inbound_calls"] += r["inbound_calls"] or 0
            bucket["conversations"] += r["conversations"] or 0

        for r in qualified_in_period_rows:
            bucket = _buyer_bucket(r["lead_source"])
            bucket["qualified_in_period"] += r["qualified_in_period"] or 0

        buyer_sources = []
        for bucket in buyer_map.values():
            contacts = bucket["buyer_contacts"]
            dials = bucket["dials"]
            inbound_calls = bucket["inbound_calls"]
            conversations = bucket["conversations"]
            total_calls = dials + inbound_calls
            qualified = bucket["qualified_buyers"]
            buyer_sources.append({
                "lead_source": bucket["lead_source"],
                "buyer_contacts": contacts,
                "dials": dials,
                "inbound_calls": inbound_calls,
                "conversations": conversations,
                "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                "qualified_buyers": qualified,
                "qualified_in_period": bucket["qualified_in_period"],
                "qualification_rate": (qualified / contacts) if contacts else 0.0,
            })
        buyer_sources.sort(key=lambda r: (-r["buyer_contacts"], r["lead_source"]))

        # Current pipeline inventory vs qualification events in the period.
        pipeline_org = ""
        pipeline_params: list = [start, end]
        if organization_id:
            pipeline_org = " AND organization_id = $3"
            pipeline_params.append(organization_id)
        pipeline_row = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE deleted_at IS NULL) AS total_buyers,
                COUNT(*) FILTER (
                    WHERE deleted_at IS NULL AND NULLIF(qualified_at, '') IS NOT NULL
                ) AS qualified_buyers,
                COUNT(*) FILTER (
                    WHERE NULLIF(qualified_at, '') IS NOT NULL
                      AND qualified_at >= $1 AND qualified_at < $2
                ) AS qualified_in_period
            FROM buyers
            WHERE 1 = 1{pipeline_org}
            """,
            *pipeline_params,
        )
        total_buyers = pipeline_row["total_buyers"] or 0
        qualified_inventory = pipeline_row["qualified_buyers"] or 0
        buyer_pipeline = {
            "total_buyers": total_buyers,
            "qualified_buyers": qualified_inventory,
            "unqualified_buyers": max(total_buyers - qualified_inventory, 0),
            "qualified_in_period": pipeline_row["qualified_in_period"] or 0,
        }

        # Agent branch: agents.source (migration 004) mirrors leads.lead_source;
        # dials/conversations attribute via call_logs.agent_id.
        agent_org = ""
        agent_params: list = [start, end]
        if organization_id:
            agent_org = " AND a.organization_id = $3"
            agent_params.append(organization_id)

        agent_rows = await self.db.fetch(
            f"""
            SELECT
                COALESCE(a.source, 'Unknown') AS source,
                COUNT(DISTINCT a.id) AS agents,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status = 'Nurture') AS nurtured,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status IN ('Active', 'Active Deals')) AS active_deals,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (WHERE c.direction = 'inbound') AS inbound_calls,
                COUNT(c.id) FILTER (
                    WHERE c.direction IN ('outbound', 'inbound')
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations
            FROM agents a
            LEFT JOIN call_logs c
                ON c.agent_id = a.id
               AND c.created_at >= $1 AND c.created_at < $2
            WHERE a.deleted_at IS NULL AND a.created_at >= $1 AND a.created_at < $2{agent_org}
            GROUP BY COALESCE(a.source, 'Unknown')
            ORDER BY agents DESC
            """,
            *agent_params,
        )

        agent_sources = []
        for r in agent_rows:
            agents = r["agents"] or 0
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            inbound_calls = r["inbound_calls"] or 0
            total_calls = dials + inbound_calls
            active_deals = r["active_deals"] or 0
            agent_sources.append({
                "source": r["source"],
                "agents": agents,
                "dials": dials,
                "conversations": conversations,
                "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                "nurtured": r["nurtured"] or 0,
                "active_deals": active_deals,
                "conversion_rate": (active_deals / agents) if agents else 0.0,
            })
        return {
            "seller_sources": seller_sources,
            "listing_sources": listing_sources,
            "buyer_sources": buyer_sources,
            "agent_sources": agent_sources,
            "buyer_pipeline": buyer_pipeline,
        }

    # ==========================================================================
    # Operators
    # ==========================================================================

    async def get_operators(
        self,
        start: str,
        end: str,
        organization_id: Optional[str] = None,
        operator_usernames: Optional[list[str]] = None,
    ) -> list[dict]:
        # P1-5: only the organization's own operators appear on the leaderboard.
        # operator_id stores the JWT `sub` (username) — match operators.username,
        # not operators.id, or the scoped leaderboard is always empty.
        ops_org = ""
        followup_org = ""
        ops_params: list = [start, end]
        if organization_id:
            ops_org = " AND operator_id IN (SELECT username FROM operators WHERE organization_id = $3)"
            # Appointment attribution: followups count toward the assignee
            # (operators.id -> username), falling back to the creator username
            # on legacy/unassigned rows (migration 086).
            followup_org = (
                " AND COALESCE(ao.username, e.operator_id) IN "
                "(SELECT username FROM operators WHERE organization_id = $3)"
            )
            ops_params.append(organization_id)
        if operator_usernames is not None:
            ops_params.append(list(operator_usernames))
            idx = len(ops_params)
            ops_org += f" AND operator_id = ANY(${idx}::TEXT[])"
            followup_org += f" AND COALESCE(ao.username, e.operator_id) = ANY(${idx}::TEXT[])"

        rows = await self.db.fetch(
            f"""
            WITH call_stats AS (
                SELECT
                    operator_id,
                    COUNT(*) FILTER (
                        WHERE direction = 'outbound' AND buyer_id IS NULL AND agent_id IS NULL
                    ) AS prospect_dials,
                    COUNT(*) FILTER (
                        WHERE direction = 'outbound' AND buyer_id IS NULL AND agent_id IS NOT NULL
                    ) AS agent_dials,
                    COUNT(*) FILTER (
                        WHERE direction = 'outbound' AND buyer_id IS NOT NULL
                    ) AS buyer_dials,
                    COUNT(*) FILTER (WHERE direction = 'outbound') AS dials,
                    COUNT(*) FILTER (WHERE direction = 'inbound') AS inbound_calls,
                    COUNT(*) FILTER (
                        WHERE direction = 'outbound'
                          AND {_DUAL_ERA_CONVERSATION}
                    ) AS outbound_conversations,
                    COUNT(*) FILTER (
                        WHERE direction = 'inbound'
                          AND {_DUAL_ERA_CONVERSATION}
                    ) AS inbound_conversations,
                    COUNT(*) FILTER (
                        WHERE direction IN ('outbound', 'inbound')
                          AND {_DUAL_ERA_CONVERSATION}
                    ) AS conversations,
                    COUNT(*) FILTER (
                        WHERE direction = 'inbound'
                          AND {_DUAL_ERA_INBOUND_ANSWERED}
                    ) AS inbound_answered,
                    COALESCE(AVG(duration) FILTER (
                        WHERE direction IN ('outbound', 'inbound')
                          AND {_DUAL_ERA_CONVERSATION}
                    ), 0) AS avg_conversation_seconds
                FROM call_logs
                WHERE operator_id IS NOT NULL AND created_at >= $1 AND created_at < $2{ops_org}
                GROUP BY operator_id
            ),
            followup_stats AS (
                SELECT COALESCE(ao.username, e.operator_id) AS operator_id,
                       COUNT(*) AS followups_scheduled
                FROM events e
                LEFT JOIN operators ao ON ao.id = e.assigned_operator_id
                WHERE e.deleted_at IS NULL
                  AND COALESCE(ao.username, e.operator_id) IS NOT NULL
                  AND e.created_at >= $1 AND e.created_at < $2{followup_org}
                GROUP BY COALESCE(ao.username, e.operator_id)
            ),
            offer_stats AS (
                SELECT operator_id,
                    COUNT(DISTINCT lead_id) FILTER (WHERE to_stage = 'Offer Submitted') AS offers_submitted,
                    COUNT(DISTINCT lead_id) FILTER (WHERE to_stage = 'Under Contract') AS contracts_signed
                FROM lead_stage_history
                WHERE operator_id IS NOT NULL AND changed_at >= $1 AND changed_at < $2{ops_org}
                GROUP BY operator_id
            )
            SELECT
                COALESCE(c.operator_id, f.operator_id, o.operator_id) AS operator_id,
                COALESCE(c.prospect_dials, 0) AS prospect_dials,
                COALESCE(c.agent_dials, 0) AS agent_dials,
                COALESCE(c.buyer_dials, 0) AS buyer_dials,
                COALESCE(c.dials, 0) AS dials,
                COALESCE(c.inbound_calls, 0) AS inbound_calls,
                COALESCE(c.outbound_conversations, 0) AS outbound_conversations,
                COALESCE(c.inbound_conversations, 0) AS inbound_conversations,
                COALESCE(c.conversations, 0) AS conversations,
                COALESCE(c.inbound_answered, 0) AS inbound_answered,
                COALESCE(c.avg_conversation_seconds, 0) AS avg_conversation_seconds,
                COALESCE(f.followups_scheduled, 0) AS followups_scheduled,
                COALESCE(o.offers_submitted, 0) AS offers_submitted,
                COALESCE(o.contracts_signed, 0) AS contracts_signed
            FROM call_stats c
            FULL OUTER JOIN followup_stats f ON f.operator_id = c.operator_id
            FULL OUTER JOIN offer_stats o ON o.operator_id = COALESCE(c.operator_id, f.operator_id)
            ORDER BY dials DESC
            """,
            *ops_params,
        )

        operators = []
        for r in rows:
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            inbound_calls = r["inbound_calls"] or 0
            outbound_conversations = r.get("outbound_conversations") or 0
            inbound_conversations = r.get("inbound_conversations") or 0
            inbound_answered = r.get("inbound_answered") or 0
            total_calls = dials + inbound_calls
            combined_rate = (conversations / total_calls) if total_calls else 0.0
            operators.append({
                "operator_id": r["operator_id"],
                "dials": dials,
                "prospect_dials": r.get("prospect_dials") or 0,
                "agent_dials": r.get("agent_dials") or 0,
                "buyer_dials": r.get("buyer_dials") or 0,
                "inbound_calls": inbound_calls,
                "conversations": conversations,
                "outbound_conversations": outbound_conversations,
                "inbound_conversations": inbound_conversations,
                # Same both-direction contact-rate definition as the activity
                # card: combined conversations over dials + inbound calls (0-1).
                "contact_rate": combined_rate,
                "outbound_contact_rate": (
                    outbound_conversations / dials if dials else 0.0
                ),
                "inbound_answer_rate": (
                    inbound_answered / inbound_calls if inbound_calls else 0.0
                ),
                "combined_conversation_rate": combined_rate,
                "avg_conversation_seconds": float(r["avg_conversation_seconds"] or 0),
                "followups_scheduled": r["followups_scheduled"] or 0,
                "offers_submitted": r["offers_submitted"] or 0,
                "contracts_signed": r["contracts_signed"] or 0,
            })
        return operators
