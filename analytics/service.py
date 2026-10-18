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

from leads.constants import STAGE_ORDER

Period = Literal["daily", "weekly", "monthly", "yearly"]

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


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
    else:  # yearly
        start = day_start.replace(month=1, day=1)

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

    async def get_funnel_last_days(self, days: int, organization_id: Optional[str] = None) -> dict:
        """Pipeline funnel over the last `days` days."""
        return await self.get_funnel(since(days), organization_id=organization_id)

    async def get_sources_last_days(self, days: int, organization_id: Optional[str] = None) -> dict:
        """Source ROI over the last `days` days (prospects and agents)."""
        return await self.get_sources(since(days), organization_id=organization_id)

    async def get_operators_by_period(self, period: Period, organization_id: Optional[str] = None) -> dict:
        """Per-operator leaderboard plus the resolved period bounds."""
        start, end = period_bounds(period)
        operators = await self.get_operators(start, end, organization_id=organization_id)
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

        # Dials + talk time (outbound calls only).
        call_rows = await self.db.fetch(
            """
            SELECT operator_id,
                   COUNT(*) AS dials_count,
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
            calls_org = """
              AND (
                    operator_id IN (SELECT username FROM operators WHERE organization_id = $3)
                 OR lead_id IN (SELECT id FROM leads WHERE organization_id = $3)
                 OR agent_id IN (SELECT id FROM agents WHERE organization_id = $3)
                 OR (operator_id IS NULL AND lead_id IS NULL AND agent_id IS NULL)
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
                COUNT(*) FILTER (WHERE direction = 'outbound' AND agent_id IS NULL) AS prospect_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound' AND agent_id IS NOT NULL) AS agent_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound') AS total_dials,
                COUNT(*) FILTER (
                    WHERE direction IN ('outbound', 'inbound')
                      AND COALESCE(duration, 0) > 30
                      AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations,
                COALESCE(AVG(duration) FILTER (
                    WHERE direction IN ('outbound', 'inbound')
                      AND COALESCE(duration, 0) > 30
                      AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ), 0) AS avg_conversation_seconds,
                COUNT(*) FILTER (WHERE direction = 'inbound') AS inbound_calls,
                COUNT(*) FILTER (WHERE direction = 'inbound' AND disposition IN ('missed', 'busy')) AS missed_inbound,
                COUNT(*) FILTER (WHERE disposition = 'No Answer (VM Drop)') AS vm_drops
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

        sms_org = ""
        sms_params: list = [start, end]
        if organization_id:
            sms_org = " AND (lead_id IN (SELECT id FROM leads WHERE organization_id = $3) OR lead_id IS NULL)"
            sms_params.append(organization_id)

        # 'delivered' is still a successful send; only the terminal 'failed'
        # bucket counts against deliverability. (message_logs status is mirrored
        # from the Twilio status callback in SmsService.update_message_status.)
        sms = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE status IN ('sent', 'delivered')) AS sms_sent,
                COUNT(*) FILTER (WHERE status = 'failed') AS sms_failed
            FROM message_logs
            WHERE created_at >= $1 AND created_at < $2{sms_org}
            """,
            *sms_params,
        )

        total_dials = calls["total_dials"] or 0
        conversations = calls["conversations"] or 0
        inbound_calls = calls["inbound_calls"] or 0
        total_calls = total_dials + inbound_calls

        return {
            "calls": {
                "prospect_dials": calls["prospect_dials"] or 0,
                "agent_dials": calls["agent_dials"] or 0,
                "total_dials": total_dials,
                "conversations": conversations,
                # Share of ALL calls (outbound dials + inbound) that became a
                # conversation. Inbound conversations sit in the numerator, so
                # the denominator must include inbound calls or the rate could
                # exceed 100%.
                "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                "avg_conversation_seconds": float(calls["avg_conversation_seconds"] or 0),
                "inbound_calls": inbound_calls,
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

    async def get_funnel(self, since: str, organization_id: Optional[str] = None) -> dict:
        # P1-5: history tables carry no org column, so they are scoped through
        # their parent lead/agent row.
        stage_org = ""
        stage_params: list = [since]
        if organization_id:
            stage_org = " AND lead_id IN (SELECT id FROM leads WHERE organization_id = $2)"
            stage_params.append(organization_id)

        stage_rows = await self.db.fetch(
            f"""
            SELECT to_stage, COUNT(*) AS entries, COUNT(DISTINCT lead_id) AS unique_leads
            FROM lead_stage_history
            WHERE changed_at >= $1{stage_org}
            GROUP BY to_stage
            """,
            *stage_params,
        )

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

        # Stage-to-stage conversion: unique leads that ever reached each stage
        # pair (within the window), as a ratio of the earlier stage's uniques.
        lead_conversions = []
        funnel_pairs = [
            ("Prospect", "Ingested"),
            ("Ingested", "Draft Sent"),
            ("Draft Sent", "Offer Submitted"),
            ("Offer Submitted", "Under Contract"),
            ("Under Contract", "Sent to Buyers"),
        ]
        for from_stage, to_stage in funnel_pairs:
            conv_org = ""
            conv_params: list = [from_stage, to_stage, since]
            if organization_id:
                conv_org = " AND lead_id IN (SELECT id FROM leads WHERE organization_id = $4)"
                conv_params.append(organization_id)

            row = await self.db.fetchrow(
                f"""
                SELECT
                    COUNT(DISTINCT lead_id)
                        FILTER (WHERE to_stage = $2 AND reached_from) AS converted,
                    COUNT(DISTINCT lead_id)
                        FILTER (WHERE to_stage = $1) AS base
                FROM (
                    -- reached_from marks every lead that entered from_stage in
                    -- the window, so `converted` only counts leads that passed
                    -- THROUGH from_stage before reaching to_stage. Without it a
                    -- lead created directly at to_stage (or one that skipped
                    -- from_stage) inflated `converted` above `base` (rate>100%).
                    SELECT lead_id, to_stage,
                           BOOL_OR(to_stage = $1) OVER (PARTITION BY lead_id) AS reached_from
                    FROM lead_stage_history
                    WHERE changed_at >= $3 AND to_stage IN ($1, $2){conv_org}
                ) t
                """,
                *conv_params,
            )
            base = row["base"] or 0
            converted = row["converted"] or 0
            lead_conversions.append({
                "from_stage": from_stage,
                "to_stage": to_stage,
                "converted": converted,
                "rate": (converted / base) if base else 0.0,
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
        agent_trans_params: list = [since]
        if organization_id:
            agent_trans_org = " AND agent_id IN (SELECT id FROM agents WHERE organization_id = $2)"
            agent_trans_params.append(organization_id)

        agent_transitions = await self.db.fetch(
            f"""
            SELECT to_status, COUNT(*) AS transitions_in
            FROM agent_status_history
            WHERE changed_at >= $1{agent_trans_org}
            GROUP BY to_status
            """,
            *agent_trans_params,
        )
        agent_current_map = {r["connection_status"]: r["current_count"] for r in agent_current}
        agent_trans_map = {r["to_status"]: r["transitions_in"] for r in agent_transitions}
        agent_funnel = [
            {
                "status": status,
                "current_count": agent_current_map.get(status, 0),
                "transitions_in": agent_trans_map.get(status, 0),
            }
            for status in ("Cold", "Nurture", "Active Deals")
        ]

        pocket_org = ""
        pocket_params: list = []
        if organization_id:
            pocket_org = " AND a.organization_id = $1"
            pocket_params.append(organization_id)

        pocket = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE l.kanban_stage = 'Agent Listing' AND a.connection_status = 'Active Deals') AS pocket_listings,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status = 'Active Deals') AS active_agents
            FROM agents a
            LEFT JOIN leads l ON l.agent_id = a.id AND l.deleted_at IS NULL
            WHERE a.deleted_at IS NULL{pocket_org}
            """,
            *pocket_params,
        )
        active_agents = pocket["active_agents"] or 0
        pocket_per_agent = (pocket["pocket_listings"] / active_agents) if active_agents else 0.0

        # Speed metrics (timestamps stored as ISO TEXT — cast for math)
        speed_org = ""
        speed_params: list = [since]
        if organization_id:
            speed_org = " AND l.organization_id = $2"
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
                WHERE l.deleted_at IS NULL AND l.created_at >= $1
                  -- A call attributed to the lead before the lead existed
                  -- would yield a negative "hours to first call" and skew the
                  -- median; only count calls at/after lead creation.
                  AND c.created_at >= l.created_at{speed_org}
                GROUP BY l.id
            ) t
            """,
            *speed_params,
        )

        speed2_org = ""
        speed2_params: list = [since]
        if organization_id:
            speed2_org = " AND organization_id = $2"
            speed2_params.append(organization_id)

        speed_to_offer = await self.db.fetchval(
            f"""
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    NULLIF(offer_submitted_at, '')::timestamptz - NULLIF(created_at, '')::timestamptz
                )) / 86400.0 AS days
                FROM leads
                WHERE deleted_at IS NULL AND offer_submitted_at IS NOT NULL
                  AND created_at >= $1{speed2_org}
            ) t
            """,
            *speed2_params,
        )
        speed_offer_to_contract = await self.db.fetchval(
            f"""
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    NULLIF(contract_signed_at, '')::timestamptz - NULLIF(offer_submitted_at, '')::timestamptz
                )) / 86400.0 AS days
                FROM leads
                WHERE deleted_at IS NULL
                  AND offer_submitted_at IS NOT NULL
                  AND contract_signed_at IS NOT NULL
                  AND contract_signed_at >= $1{speed2_org}
            ) t
            """,
            *speed2_params,
        )

        return {
            "lead_funnel": lead_funnel,
            "lead_conversions": lead_conversions,
            "agent_funnel": agent_funnel,
            "pocket_listings_per_active_agent": float(pocket_per_agent),
            "speed": {
                "median_hours_to_first_call": float(speed_first_call) if speed_first_call is not None else None,
                "median_days_to_offer": float(speed_to_offer) if speed_to_offer is not None else None,
                "median_days_offer_to_contract": float(speed_offer_to_contract) if speed_offer_to_contract is not None else None,
            },
        }

    # ==========================================================================
    # Sources
    # ==========================================================================

    async def get_sources(self, since: str, organization_id: Optional[str] = None) -> dict:
        # Window is [since, now]. The explicit upper bound keeps the call_logs
        # join predicate symmetric with the entity created_at filters — without
        # it the dials/conversations columns were all-time counts under a
        # "Last N Days" heading.
        end = datetime.now(timezone.utc).strftime(_TS_FMT)

        src_org = ""
        src_params: list = [since, end]
        if organization_id:
            src_org = " AND l.organization_id = $3"
            src_params.append(organization_id)

        rows = await self.db.fetch(
            f"""
            SELECT
                COALESCE(l.lead_source, 'Unknown') AS lead_source,
                COUNT(DISTINCT l.id) AS leads,
                COUNT(DISTINCT l.id) FILTER (WHERE l.offer_submitted_at IS NOT NULL) AS offers,
                COUNT(DISTINCT l.id) FILTER (WHERE l.contract_signed_at IS NOT NULL) AS contracts,
                AVG(EXTRACT(EPOCH FROM (
                    NULLIF(l.offer_submitted_at, '')::timestamptz - NULLIF(l.created_at, '')::timestamptz
                )) / 86400.0) FILTER (WHERE l.offer_submitted_at IS NOT NULL) AS avg_days_to_offer,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (WHERE c.direction = 'inbound') AS inbound_calls,
                COUNT(c.id) FILTER (
                    WHERE c.direction IN ('outbound', 'inbound')
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                ) AS conversations
            FROM leads l
            LEFT JOIN call_logs c
                ON c.lead_id = l.id
               AND c.created_at >= $1 AND c.created_at < $2
            WHERE l.deleted_at IS NULL AND l.created_at >= $1 AND l.created_at < $2{src_org}
            GROUP BY COALESCE(l.lead_source, 'Unknown')
            ORDER BY leads DESC
            """,
            *src_params,
        )

        sources = []
        for r in rows:
            leads = r["leads"] or 0
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            inbound_calls = r["inbound_calls"] or 0
            total_calls = dials + inbound_calls
            offers = r["offers"] or 0
            contracts = r["contracts"] or 0
            sources.append({
                "lead_source": r["lead_source"],
                "leads": leads,
                "dials": dials,
                "conversations": conversations,
                # Both-direction contact rate, mirroring the activity card:
                # conversations over dials + inbound calls for this source.
                "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                "offers": offers,
                "contracts": contracts,
                "offer_rate": (offers / leads) if leads else 0.0,
                "contract_rate": (contracts / leads) if leads else 0.0,
                "avg_days_to_offer": float(r["avg_days_to_offer"]) if r["avg_days_to_offer"] is not None else None,
            })

        # Agent branch: agents.source (migration 004) mirrors leads.lead_source;
        # dials/conversations attribute via call_logs.agent_id.
        agent_org = ""
        agent_params: list = [since, end]
        if organization_id:
            agent_org = " AND a.organization_id = $3"
            agent_params.append(organization_id)

        agent_rows = await self.db.fetch(
            f"""
            SELECT
                COALESCE(a.source, 'Unknown') AS source,
                COUNT(DISTINCT a.id) AS agents,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status = 'Nurture') AS nurtured,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status = 'Active Deals') AS active_deals,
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

        return {"sources": sources, "agent_sources": agent_sources}

    # ==========================================================================
    # Operators
    # ==========================================================================

    async def get_operators(self, start: str, end: str, organization_id: Optional[str] = None) -> list[dict]:
        # P1-5: only the organization's own operators appear on the leaderboard.
        # operator_id stores the JWT `sub` (username) — match operators.username,
        # not operators.id, or the scoped leaderboard is always empty.
        ops_org = ""
        ops_params: list = [start, end]
        if organization_id:
            ops_org = " AND operator_id IN (SELECT username FROM operators WHERE organization_id = $3)"
            ops_params.append(organization_id)

        rows = await self.db.fetch(
            f"""
            WITH call_stats AS (
                SELECT
                    operator_id,
                    COUNT(*) FILTER (WHERE direction = 'outbound') AS dials,
                    COUNT(*) FILTER (WHERE direction = 'inbound') AS inbound_calls,
                    COUNT(*) FILTER (
                        WHERE direction IN ('outbound', 'inbound')
                          AND COALESCE(duration, 0) > 30
                          AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                    ) AS conversations,
                    COALESCE(AVG(duration) FILTER (
                        WHERE direction IN ('outbound', 'inbound')
                          AND COALESCE(duration, 0) > 30
                          AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed', 'busy')
                    ), 0) AS avg_conversation_seconds
                FROM call_logs
                WHERE operator_id IS NOT NULL AND created_at >= $1 AND created_at < $2{ops_org}
                GROUP BY operator_id
            ),
            followup_stats AS (
                SELECT operator_id, COUNT(*) AS followups_scheduled
                FROM events
                WHERE operator_id IS NOT NULL AND deleted_at IS NULL
                  AND created_at >= $1 AND created_at < $2{ops_org}
                GROUP BY operator_id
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
                COALESCE(c.dials, 0) AS dials,
                COALESCE(c.inbound_calls, 0) AS inbound_calls,
                COALESCE(c.conversations, 0) AS conversations,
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
            total_calls = dials + inbound_calls
            operators.append({
                "operator_id": r["operator_id"],
                "dials": dials,
                "conversations": conversations,
                # Same both-direction contact-rate definition as the activity
                # card: conversations over dials + inbound calls (0-1).
                "contact_rate": (conversations / total_calls) if total_calls else 0.0,
                "avg_conversation_seconds": float(r["avg_conversation_seconds"] or 0),
                "followups_scheduled": r["followups_scheduled"] or 0,
                "offers_submitted": r["offers_submitted"] or 0,
                "contracts_signed": r["contracts_signed"] or 0,
            })
        return operators
