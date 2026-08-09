"""
backend/analytics/service.py

Analytics aggregation queries. All queries are read-only and run against
the existing operational tables plus the audit tables introduced in
migration 002 (lead_stage_history, agent_status_history, message_logs).

Timestamp columns are stored as ISO-8601 TEXT throughout the schema, so
range filters use string bounds ('YYYY-MM-DDTHH:MM:SSZ') which compare
correctly lexicographically. Median computations cast to timestamptz
inside the query.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

import asyncpg

Period = Literal["daily", "weekly", "monthly"]

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def period_bounds(period: Period) -> tuple[str, str]:
    """Return (start, end) ISO strings for the requested period (UTC)."""
    now = datetime.now(timezone.utc)
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    if period == "daily":
        start = day_start
    elif period == "weekly":
        start = day_start - timedelta(days=day_start.weekday())  # Monday
    else:  # monthly
        start = day_start.replace(day=1)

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

    async def get_activity_by_period(self, period: Period) -> dict:
        """Activity metrics plus the resolved period bounds."""
        start, end = period_bounds(period)
        data = await self.get_activity(start, end)
        return {"period_start": start, "period_end": end, **data}

    async def get_funnel_last_days(self, days: int) -> dict:
        """Pipeline funnel over the last `days` days."""
        return await self.get_funnel(since(days))

    async def get_sources_last_days(self, days: int) -> list[dict]:
        """Source ROI over the last `days` days."""
        return await self.get_sources(since(days))

    async def get_operators_by_period(self, period: Period) -> dict:
        """Per-operator leaderboard plus the resolved period bounds."""
        start, end = period_bounds(period)
        operators = await self.get_operators(start, end)
        return {"period_start": start, "period_end": end, "operators": operators}

    # ==========================================================================
    # Activity
    # ==========================================================================

    async def get_activity(self, start: str, end: str) -> dict:
        calls = await self.db.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE direction = 'outbound' AND agent_id IS NULL) AS prospect_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound' AND agent_id IS NOT NULL) AS agent_dials,
                COUNT(*) FILTER (WHERE direction = 'outbound') AS total_dials,
                COUNT(*) FILTER (
                    WHERE direction = 'outbound'
                      AND COALESCE(duration, 0) > 30
                      AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed')
                ) AS conversations,
                COALESCE(AVG(duration) FILTER (
                    WHERE direction = 'outbound' AND COALESCE(duration, 0) > 30
                ), 0) AS avg_conversation_seconds,
                COUNT(*) FILTER (WHERE direction = 'inbound') AS inbound_calls,
                COUNT(*) FILTER (WHERE disposition = 'missed') AS missed_inbound,
                COUNT(*) FILTER (WHERE disposition = 'No Answer (VM Drop)') AS vm_drops
            FROM call_logs
            WHERE created_at >= $1 AND created_at < $2
            """,
            start, end,
        )

        offers = await self.db.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE draft_sent_at >= $1 AND draft_sent_at < $2) AS drafts_sent,
                COUNT(*) FILTER (WHERE offer_sent_at >= $1 AND offer_sent_at < $2) AS offers_sent,
                COUNT(*) FILTER (WHERE offer_submitted_at >= $1 AND offer_submitted_at < $2) AS offers_submitted,
                COUNT(*) FILTER (WHERE contract_signed_at >= $1 AND contract_signed_at < $2) AS contracts_signed
            FROM leads
            WHERE deleted_at IS NULL
            """,
            start, end,
        )

        scheduling = await self.db.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE created_at >= $1 AND created_at < $2) AS followups_scheduled,
                COUNT(*) FILTER (WHERE status = 'Completed' AND updated_at >= $1 AND updated_at < $2) AS followups_completed,
                COUNT(*) FILTER (WHERE status = 'Canceled' AND updated_at >= $1 AND updated_at < $2) AS followups_canceled,
                COUNT(*) FILTER (WHERE status = 'Pending' AND event_time < $3) AS followups_overdue
            FROM events
            WHERE deleted_at IS NULL
            """,
            start, end, end,
        )

        sourcing_agents = await self.db.fetchval(
            "SELECT COUNT(*) FROM agents WHERE created_at >= $1 AND created_at < $2",
            start, end,
        )
        sourcing_prospects = await self.db.fetchval(
            """
            SELECT COUNT(*) FROM leads
            WHERE kanban_stage = 'Prospect' AND deleted_at IS NULL
              AND created_at >= $1 AND created_at < $2
            """,
            start, end,
        )
        sms = await self.db.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE status = 'sent') AS sms_sent,
                COUNT(*) FILTER (WHERE status = 'failed') AS sms_failed
            FROM message_logs
            WHERE created_at >= $1 AND created_at < $2
            """,
            start, end,
        )

        total_dials = calls["total_dials"] or 0
        conversations = calls["conversations"] or 0

        return {
            "calls": {
                "prospect_dials": calls["prospect_dials"] or 0,
                "agent_dials": calls["agent_dials"] or 0,
                "total_dials": total_dials,
                "conversations": conversations,
                "contact_rate": (conversations / total_dials) if total_dials else 0.0,
                "avg_conversation_seconds": float(calls["avg_conversation_seconds"] or 0),
                "inbound_calls": calls["inbound_calls"] or 0,
                "missed_inbound": calls["missed_inbound"] or 0,
                "vm_drops": calls["vm_drops"] or 0,
            },
            "offers": {
                "drafts_sent": offers["drafts_sent"] or 0,
                "offers_sent": offers["offers_sent"] or 0,
                "offers_submitted": offers["offers_submitted"] or 0,
                "contracts_signed": offers["contracts_signed"] or 0,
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

    async def get_funnel(self, since: str) -> dict:
        stage_rows = await self.db.fetch(
            """
            SELECT to_stage, COUNT(*) AS entries, COUNT(DISTINCT lead_id) AS unique_leads
            FROM lead_stage_history
            WHERE changed_at >= $1
            GROUP BY to_stage
            """,
            since,
        )
        current_rows = await self.db.fetch(
            """
            SELECT kanban_stage, COUNT(*) AS current_count
            FROM leads
            WHERE deleted_at IS NULL
            GROUP BY kanban_stage
            """,
        )

        history_by_stage = {r["to_stage"]: r for r in stage_rows}
        current_by_stage = {r["kanban_stage"]: r["current_count"] for r in current_rows}

        stage_order = [
            "Prospect", "Agent Listing", "Ingested", "Underwriting",
            "Offer Generated", "Offer Submitted", "Under Contract", "Dead",
        ]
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
            ("Ingested", "Underwriting"),
            ("Underwriting", "Offer Generated"),
            ("Offer Generated", "Offer Submitted"),
            ("Offer Submitted", "Under Contract"),
        ]
        for from_stage, to_stage in funnel_pairs:
            row = await self.db.fetchrow(
                """
                SELECT
                    COUNT(DISTINCT CASE WHEN to_stage = $2 THEN lead_id END) AS converted,
                    COUNT(DISTINCT CASE WHEN to_stage = $1 THEN lead_id END) AS base
                FROM lead_stage_history
                WHERE changed_at >= $3 AND to_stage IN ($1, $2)
                """,
                from_stage, to_stage, since,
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
        agent_current = await self.db.fetch(
            """
            SELECT connection_status, COUNT(*) AS current_count
            FROM agents WHERE deleted_at IS NULL
            GROUP BY connection_status
            """,
        )
        agent_transitions = await self.db.fetch(
            """
            SELECT to_status, COUNT(*) AS transitions_in
            FROM agent_status_history
            WHERE changed_at >= $1
            GROUP BY to_status
            """,
            since,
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

        pocket = await self.db.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE l.kanban_stage = 'Agent Listing') AS pocket_listings,
                COUNT(DISTINCT a.id) FILTER (WHERE a.connection_status = 'Active Deals') AS active_agents
            FROM agents a
            LEFT JOIN leads l ON l.agent_id = a.id AND l.deleted_at IS NULL
            WHERE a.deleted_at IS NULL
            """,
        )
        active_agents = pocket["active_agents"] or 0
        pocket_per_agent = (pocket["pocket_listings"] / active_agents) if active_agents else 0.0

        # Speed metrics (timestamps stored as ISO TEXT — cast for math)
        speed_first_call = await self.db.fetchval(
            """
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hours), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    MIN(c.created_at::timestamptz) - l.created_at::timestamptz
                )) / 3600.0 AS hours
                FROM leads l
                JOIN call_logs c ON c.lead_id = l.id
                WHERE l.deleted_at IS NULL AND l.created_at >= $1
                GROUP BY l.id
            ) t
            """,
            since,
        )
        speed_to_offer = await self.db.fetchval(
            """
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    offer_submitted_at::timestamptz - created_at::timestamptz
                )) / 86400.0 AS days
                FROM leads
                WHERE deleted_at IS NULL AND offer_submitted_at IS NOT NULL
                  AND created_at >= $1
            ) t
            """,
            since,
        )
        speed_offer_to_contract = await self.db.fetchval(
            """
            SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days), NULL)
            FROM (
                SELECT EXTRACT(EPOCH FROM (
                    contract_signed_at::timestamptz - offer_submitted_at::timestamptz
                )) / 86400.0 AS days
                FROM leads
                WHERE deleted_at IS NULL
                  AND offer_submitted_at IS NOT NULL
                  AND contract_signed_at IS NOT NULL
                  AND contract_signed_at >= $1
            ) t
            """,
            since,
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

    async def get_sources(self, since: str) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT
                COALESCE(l.lead_source, 'Unknown') AS lead_source,
                COUNT(DISTINCT l.id) AS leads,
                COUNT(DISTINCT l.id) FILTER (WHERE l.offer_submitted_at IS NOT NULL) AS offers,
                COUNT(DISTINCT l.id) FILTER (WHERE l.contract_signed_at IS NOT NULL) AS contracts,
                AVG(EXTRACT(EPOCH FROM (
                    l.offer_submitted_at::timestamptz - l.created_at::timestamptz
                )) / 86400.0) FILTER (WHERE l.offer_submitted_at IS NOT NULL) AS avg_days_to_offer,
                COUNT(c.id) FILTER (WHERE c.direction = 'outbound') AS dials,
                COUNT(c.id) FILTER (
                    WHERE c.direction = 'outbound'
                      AND COALESCE(c.duration, 0) > 30
                      AND COALESCE(c.disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed')
                ) AS conversations
            FROM leads l
            LEFT JOIN call_logs c ON c.lead_id = l.id
            WHERE l.deleted_at IS NULL AND l.created_at >= $1
            GROUP BY COALESCE(l.lead_source, 'Unknown')
            ORDER BY leads DESC
            """,
            since,
        )

        sources = []
        for r in rows:
            leads = r["leads"] or 0
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            offers = r["offers"] or 0
            contracts = r["contracts"] or 0
            sources.append({
                "lead_source": r["lead_source"],
                "leads": leads,
                "dials": dials,
                "conversations": conversations,
                "contact_rate": (conversations / dials) if dials else 0.0,
                "offers": offers,
                "contracts": contracts,
                "offer_rate": (offers / leads) if leads else 0.0,
                "contract_rate": (contracts / leads) if leads else 0.0,
                "avg_days_to_offer": float(r["avg_days_to_offer"]) if r["avg_days_to_offer"] is not None else None,
            })
        return sources

    # ==========================================================================
    # Operators
    # ==========================================================================

    async def get_operators(self, start: str, end: str) -> list[dict]:
        rows = await self.db.fetch(
            """
            WITH call_stats AS (
                SELECT
                    operator_id,
                    COUNT(*) FILTER (WHERE direction = 'outbound') AS dials,
                    COUNT(*) FILTER (
                        WHERE direction = 'outbound'
                          AND COALESCE(duration, 0) > 30
                          AND COALESCE(disposition, '') NOT IN ('No Answer', 'No Answer (VM Drop)', 'missed')
                    ) AS conversations,
                    COALESCE(AVG(duration) FILTER (
                        WHERE direction = 'outbound' AND COALESCE(duration, 0) > 30
                    ), 0) AS avg_conversation_seconds
                FROM call_logs
                WHERE operator_id IS NOT NULL AND created_at >= $1 AND created_at < $2
                GROUP BY operator_id
            ),
            followup_stats AS (
                SELECT operator_id, COUNT(*) AS followups_scheduled
                FROM events
                WHERE operator_id IS NOT NULL AND deleted_at IS NULL
                  AND created_at >= $1 AND created_at < $2
                GROUP BY operator_id
            ),
            offer_stats AS (
                SELECT operator_id,
                    COUNT(*) FILTER (WHERE to_stage = 'Offer Submitted') AS offers_submitted,
                    COUNT(*) FILTER (WHERE to_stage = 'Under Contract') AS contracts_signed
                FROM lead_stage_history
                WHERE operator_id IS NOT NULL AND changed_at >= $1 AND changed_at < $2
                GROUP BY operator_id
            )
            SELECT
                COALESCE(c.operator_id, f.operator_id, o.operator_id) AS operator_id,
                COALESCE(c.dials, 0) AS dials,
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
            start, end,
        )

        operators = []
        for r in rows:
            dials = r["dials"] or 0
            conversations = r["conversations"] or 0
            operators.append({
                "operator_id": r["operator_id"],
                "dials": dials,
                "conversations": conversations,
                "contact_rate": (conversations / dials) if dials else 0.0,
                "avg_conversation_seconds": float(r["avg_conversation_seconds"] or 0),
                "followups_scheduled": r["followups_scheduled"] or 0,
                "offers_submitted": r["offers_submitted"] or 0,
                "contracts_signed": r["contracts_signed"] or 0,
            })
        return operators
