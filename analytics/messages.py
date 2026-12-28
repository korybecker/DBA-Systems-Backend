"""
backend/analytics/messages.py

Phase 2E foundational messaging metrics (no dashboard redesign).

Metric definitions & denominators are returned in the response and documented
in backend/docs/PHASE2E_MESSAGING_ANALYTICS.md. All activity/responsiveness
queries are scoped to the caller's organization and the requested period
boundaries. Historical rows without company-number/origin/delivery evidence are
never fabricated: they appear only where durable columns exist.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Any, Optional

from analytics.service import period_bounds
from sms.response import SmsResponseService
from sms.workflow import response_deadline_for

HUMAN = ("human", "unknown", None, "")
NON_HUMAN_CLASSIFICATIONS = (
    "automated", "acknowledgment", "opt_out", "opt_in", "help",
    "spam", "delivery_notification", "reaction",
)

METRIC_DEFINITIONS = {
    "human_outbound_messages": "Outbound 1:1 manual messages (origin='manual', not batch, attributed sender) in the period; grouped by sender employee.",
    "batch_outbound_messages": "Outbound messages originating from a batch/campaign (origin='batch' or is_batch=1). Never credited to an individual employee's human activity.",
    "automated_outbound_messages": "System/automated compliance or auto-reply messages (origin automated/system).",
    "inbound_messages": "All inbound SMS/MMS rows stored in the period; human_inbound excludes automated/ack/opt-in/out/help/spam/delivery notices.",
    "unique_contacts_messaged": "Distinct known contact relationships (kind:id) that received at least one outbound message in the period.",
    "unique_conversations": "Distinct conversations with at least one message (inbound or outbound) in the period.",
    "delivery_rate": "delivered / terminal outbound (delivered + failed), where failed includes provider failed/undelivered. Pending/sent-only messages are excluded from the denominator.",
    "failure_rate": "failed (provider failed + undelivered) / terminal outbound.",
    "response_cycles_created": "Message-response obligation rows created in the period plus new cycles opened by inbound after a prior response (problem state transition event), counted once per cycle.",
    "response_cycles_addressed": "Needs-response cycles with first_addressed_at in the period (human reply accepted or explicit resolution/mark-addressed).",
    "outstanding_responses": "Current needs_response obligations in the org, excluding restricted/opted-out/DNC conversations.",
    "overdue_responses": "Current non-restricted needs_response cycles past their business-hours deadline using org settings.",
    "first_response_seconds": "Elapsed seconds from cycle_started_at to first_addressed_at for cycles addressed in the period; mean/median over measured cycles.",
    "employee_response_seconds": "First-response elapsed seconds grouped by the operator who addressed the cycle (not the relationship owner); includes measured cycle count.",
    "meaningful_sms_interactions": "contact_meaningful_interactions rows with source_type sms/sms_episode occurring in the period; legacy per-message rows are retained but not duplicated by episode records.",
    "appointments_from_messages": "sms_conversation_commitments of type appointment created in the period, with linked event completion status.",
    "cross_channel_resolutions": "Resolved obligations whose resolution channel/reason is not SMS (call, in_person, callback, meeting, appointment, email, etc.).",
    "opt_outs": "Inbound messages classified opt_out in the period plus newly recorded SMS/all suppressions created in the period (disjoint evidence categories).",
    "campaign_reply_rate": "Per batch created in the period: distinct batch conversations with any inbound message within 7 days of batch creation / distinct conversations with a delivered (or accepted/sent) batch message. Window is fixed at 7 days from batch creation.",
}


def _dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


def _rate(num: int, den: int) -> float:
    return round(num / den, 4) if den else 0.0


class MessageMetricsService:
    def __init__(self, db):
        self.db = db

    async def get_messages_metrics(
        self,
        period: str,
        organization_id: Optional[str],
    ) -> dict[str, Any]:
        start, end = period_bounds(period)
        org_clause = " AND c.organization_id = $3" if organization_id else ""
        org_params: list[Any] = [organization_id] if organization_id else []

        # ── Outbound + unique counts ─────────────────────────────────────
        out = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND COALESCE(m.origin, 'manual') = 'manual'
                      AND COALESCE(m.is_batch, 0) = 0
                      AND COALESCE(m.sender_operator_id, m.operator_id) IS NOT NULL
                ) AS human_outbound,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND (COALESCE(m.origin, '') = 'batch' OR COALESCE(m.is_batch, 0) = 1)
                ) AS batch_outbound,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND COALESCE(m.origin, '') IN ('automated', 'system')
                ) AS automated_outbound,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND m.status IN ('delivered')
                ) AS delivered,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND (m.status IN ('failed', 'undelivered') OR m.provider_status IN ('failed', 'undelivered'))
                ) AS failed,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND m.provider_status = 'undelivered'
                ) AS undelivered,
                COUNT(*) FILTER (
                    WHERE m.direction = 'outbound'
                      AND m.status IN ('delivered', 'failed', 'undelivered')
                ) AS terminal_outbound,
                COUNT(*) FILTER (WHERE m.direction = 'outbound') AS total_outbound,
                COUNT(*) FILTER (WHERE m.direction = 'inbound') AS inbound_messages,
                COUNT(*) FILTER (
                    WHERE m.direction = 'inbound'
                      AND COALESCE(LOWER(m.classification), 'human') NOT IN {NON_HUMAN_CLASSIFICATIONS!r}
                      AND COALESCE(LOWER(m.classification), 'human') <> 'unknown'
                ) AS human_inbound,
                COUNT(*) FILTER (
                    WHERE m.direction = 'inbound' AND LOWER(COALESCE(m.classification, '')) = 'opt_out'
                ) AS opt_out_messages,
                COUNT(DISTINCT c.id) AS unique_conversations,
                COUNT(DISTINCT CASE
                    WHEN m.direction = 'outbound' AND c.entity_id IS NOT NULL
                    THEN c.entity_kind || ':' || c.entity_id
                    ELSE NULL
                END) AS unique_contacts_messaged
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            WHERE m.created_at >= $1 AND m.created_at < $2{org_clause}
            """,
            start, end, *org_params,
        )
        out = dict(out or {})

        # Human outbound by employee (human 1:1 only; batch/automated never).
        by_emp_rows = await self.db.fetch(
            f"""
            SELECT
                COALESCE(m.sender_operator_id, m.operator_id, 'unknown') AS employee_key,
                COALESCE(
                    NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''),
                    o.username,
                    m.operator_id,
                    'Unknown employee'
                ) AS employee_name,
                COUNT(*) AS human_outbound
            FROM sms_messages m
            JOIN sms_conversations c ON c.id = m.conversation_id
            LEFT JOIN operators o ON o.id = m.sender_operator_id
            WHERE m.created_at >= $1 AND m.created_at < $2
              AND m.direction = 'outbound'
              AND COALESCE(m.origin, 'manual') = 'manual'
              AND COALESCE(m.is_batch, 0) = 0
              AND COALESCE(m.sender_operator_id, m.operator_id) IS NOT NULL{org_clause}
            GROUP BY COALESCE(m.sender_operator_id, m.operator_id, 'unknown'),
                     COALESCE(
                         NULLIF(TRIM(CONCAT_WS(' ', o.first_name, o.last_name)), ''),
                         o.username,
                         m.operator_id,
                         'Unknown employee'
                     )
            ORDER BY human_outbound DESC
            """,
            start, end, *org_params,
        )
        human_by_employee = [
            {
                "operator_id": r.get("employee_key"),
                "operator_name": r.get("employee_name"),
                "human_outbound": int(r.get("human_outbound") or 0),
            }
            for r in by_emp_rows or []
        ]

        # ── Obligations / response metrics ───────────────────────────────
        ob_org = " AND organization_id = $3" if organization_id else ""
        ob_agg = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE created_at >= $1 AND created_at < $2) AS created_in_period,
                COUNT(*) FILTER (WHERE first_addressed_at >= $1 AND first_addressed_at < $2) AS addressed_in_period,
                COUNT(*) FILTER (WHERE resolved_at >= $1 AND resolved_at < $2) AS resolved_in_period,
                COUNT(*) FILTER (
                    WHERE (resolved_at >= $1 AND resolved_at < $2)
                      AND (
                          COALESCE(resolution_channel, '') NOT IN ('', 'sms', 'manual')
                          OR COALESCE(resolution_reason, '') IN ('phone_call', 'appointment_booked', 'callback_resolved', 'meeting')
                      )
                ) AS cross_channel_resolutions
            FROM communication_obligations
            WHERE kind = 'message_response'{ob_org}
            """,
            start, end, *org_params,
        )
        ob_agg = dict(ob_agg or {})
        reopened_cycles = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM communication_obligation_events
            WHERE event_type = 'state_changed'
              AND reason = 'inbound_message_after_response'
              AND created_at >= $1 AND created_at < $2
              {(" AND organization_id = $3" if organization_id else "")}
            """,
            start, end, *org_params,
        )
        cycles_created = int(ob_agg.get("created_in_period") or 0) + int(reopened_cycles or 0)

        # First-response times + employee response times (current-cycle basis).
        resp_rows = await self.db.fetch(
            f"""
            SELECT o.id, o.cycle_started_at, o.first_addressed_at,
                   o.first_addressed_by_operator_id,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', op.first_name, op.last_name)), ''), op.username) AS operator_name
            FROM communication_obligations o
            LEFT JOIN operators op ON op.id = o.first_addressed_by_operator_id
            WHERE o.kind = 'message_response'
              AND o.first_addressed_at >= $1 AND o.first_addressed_at < $2
              {(" AND o.organization_id = $3" if organization_id else "")}
            """,
            start, end, *org_params,
        )
        all_seconds: list[float] = []
        per_employee: dict[str, dict[str, Any]] = {}
        for r in resp_rows or []:
            started = _dt(r.get("cycle_started_at"))
            addressed = _dt(r.get("first_addressed_at"))
            if not started or not addressed or addressed < started:
                continue
            seconds = (addressed - started).total_seconds()
            all_seconds.append(seconds)
            key = str(r.get("first_addressed_by_operator_id") or "unknown")
            bucket = per_employee.setdefault(key, {
                "operator_id": r.get("first_addressed_by_operator_id"),
                "operator_name": r.get("operator_name") or "Unknown employee",
                "measured_cycles": 0,
                "_seconds": [],
            })
            bucket["measured_cycles"] += 1
            bucket["_seconds"].append(seconds)
        employee_response = []
        for bucket in per_employee.values():
            secs = bucket.pop("_seconds")
            bucket["avg_seconds"] = round(sum(secs) / len(secs), 1)
            bucket["median_seconds"] = round(median(secs), 1)
            employee_response.append(bucket)
        employee_response.sort(key=lambda x: x["avg_seconds"])

        # Current outstanding / overdue using org settings + restriction checks.
        settings = None
        if organization_id:
            settings = await SmsResponseService(self.db).get_settings(organization_id)
            settings = {**settings, "organization_id": organization_id}
        open_rows = await self.db.fetch(
            f"""
            SELECT o.id, o.conversation_id, o.cycle_started_at,
                   o.first_required_attention_at, c.contact_phone, c.contact_phone_key,
                   c.status AS conversation_status, c.opted_out_at,
                   COALESCE(l.do_not_contact, a.do_not_contact, b.do_not_contact, 0) AS contact_dnc,
                   EXISTS (
                       SELECT 1 FROM communication_suppressions s
                       WHERE s.address_key = c.contact_phone_key
                         AND s.channel IN ('all', 'sms')
                         AND s.revoked_at IS NULL
                         AND (s.organization_id IS NULL OR s.organization_id = c.organization_id)
                   ) AS suppressed,
                   EXISTS (
                       SELECT 1 FROM communication_phone_classifications pc
                       WHERE pc.organization_id = c.organization_id
                         AND pc.phone_key = c.contact_phone_key
                         AND pc.cleared_at IS NULL
                         AND pc.classification IN ('spam','wrong_number','vendor','unrelated')
                   ) AS classified_restricted
            FROM communication_obligations o
            JOIN sms_conversations c ON c.id = o.conversation_id
            LEFT JOIN leads l ON c.entity_kind='prospect' AND l.id=c.entity_id AND l.organization_id=c.organization_id AND l.deleted_at IS NULL
            LEFT JOIN agents a ON c.entity_kind='agent' AND a.id=c.entity_id AND a.organization_id=c.organization_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON c.entity_kind='buyer' AND b.id=c.entity_id AND b.organization_id=c.organization_id AND b.deleted_at IS NULL
            WHERE o.kind = 'message_response' AND o.state = 'needs_response'
              AND c.deleted_at IS NULL
              {(" AND o.organization_id = $1" if organization_id else "")}
            """,
            *([organization_id] if organization_id else []),
        )
        now_dt = datetime.now(timezone.utc)
        outstanding = 0
        overdue = 0
        for r in open_rows or []:
            restricted = bool(
                r.get("conversation_status") == "closed" or r.get("opted_out_at")
                or int(r.get("contact_dnc") or 0) or r.get("suppressed")
                or r.get("classified_restricted")
            )
            if restricted:
                continue
            outstanding += 1
            cycle = r.get("cycle_started_at") or r.get("first_required_attention_at")
            if settings:
                deadline = response_deadline_for(cycle, settings) if cycle else None
                if deadline and now_dt > _dt(deadline):
                    overdue += 1
        awaiting_count = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM communication_obligations
            WHERE kind='message_response' AND state='awaiting_reply'
              {(" AND organization_id = $1" if organization_id else "")}
            """,
            *([organization_id] if organization_id else []),
        )

        # ── Meaningful SMS interactions ─────────────────────────────────
        meaningful_row = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) AS total,
                COUNT(DISTINCT entity_type || ':' || entity_id) AS unique_contacts,
                COUNT(*) FILTER (WHERE source_type = 'sms_episode') AS episode_records,
                COUNT(*) FILTER (WHERE source_type = 'sms') AS legacy_message_records
            FROM contact_meaningful_interactions
            WHERE occurred_at >= $1 AND occurred_at < $2
              AND source_type IN ('sms', 'sms_episode')
              {(" AND organization_id = $3" if organization_id else "")}
            """,
            start, end, *org_params,
        )
        meaningful = dict(meaningful_row or {})

        # ── Appointments originating from Messages ──────────────────────
        appt_row = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) AS scheduled,
                COUNT(*) FILTER (WHERE LOWER(COALESCE(e.status, '')) IN ('completed', 'complete')) AS completed,
                COUNT(*) FILTER (WHERE LOWER(COALESCE(e.status, '')) IN ('canceled', 'cancelled')) AS cancelled
            FROM sms_conversation_commitments cm
            LEFT JOIN events e ON e.id = cm.event_id AND e.deleted_at IS NULL
            WHERE cm.commitment_type = 'appointment'
              AND cm.created_at >= $1 AND cm.created_at < $2
              {(" AND cm.organization_id = $3" if organization_id else "")}
            """,
            start, end, *org_params,
        )

        # ── Opt-outs / DNC activity ─────────────────────────────────────
        supp_row = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE channel IN ('all', 'sms')) AS sms_suppressions_created,
                COUNT(*) FILTER (WHERE reason IN ('do_not_contact') OR source = 'manual_dnc') AS manual_dnc_created,
                COUNT(*) FILTER (WHERE reason IN ('unsubscribed', 'stop_keyword') OR source ILIKE '%opt%') AS opt_out_suppressions
            FROM communication_suppressions
            WHERE created_at >= $1 AND created_at < $2{(" AND organization_id = $3" if organization_id else "")}
            """,
            start, end, *org_params,
        )
        supp = dict(supp_row or {})

        # ── Campaign/batch response rates ───────────────────────────────
        batches = await self.db.fetch(
            f"""
            SELECT b.id, b.template_key, b.created_by_username,
                   b.queued_count, b.created_at
            FROM sms_batches b
            WHERE b.created_at >= $1 AND b.created_at < $2{(" AND b.organization_id = $3" if organization_id else "")}
            ORDER BY b.created_at DESC LIMIT 200
            """,
            start, end, *org_params,
        )
        campaign_metrics = []
        for b in batches or []:
            b = dict(b)
            sent_stats = await self.db.fetchrow(
                """
                SELECT
                    COUNT(*) AS sent_messages,
                    COUNT(*) FILTER (WHERE status='delivered') AS delivered_messages,
                    COUNT(*) FILTER (WHERE status IN ('failed','undelivered')) AS failed_messages,
                    COUNT(DISTINCT conversation_id) AS recipient_conversations,
                    COUNT(DISTINCT conversation_id) FILTER (WHERE status IN ('delivered','sent','accepted')) AS reachable_conversations
                FROM sms_messages
                WHERE batch_id = $1 AND direction = 'outbound'
                """,
                b["id"],
            )
            sent_stats = dict(sent_stats or {})
            batch_start = _dt(b.get("created_at")) or now_dt
            window_end = batch_start + timedelta(days=7)
            reply_stats = await self.db.fetchrow(
                """
                WITH recipients AS (
                    SELECT DISTINCT conversation_id FROM sms_messages WHERE batch_id = $1
                )
                SELECT
                    COUNT(DISTINCT m.conversation_id) AS replied_conversations,
                    COUNT(*) AS reply_messages,
                    COUNT(*) FILTER (WHERE LOWER(COALESCE(m.classification, '')) = 'opt_out') AS opt_out_replies
                FROM sms_messages m
                JOIN recipients r ON r.conversation_id = m.conversation_id
                WHERE m.direction = 'inbound'
                  AND m.created_at >= $2 AND m.created_at <= $3
                """,
                b["id"], b["created_at"], window_end.isoformat(),
            )
            reply_stats = dict(reply_stats or {})
            replied = int(reply_stats.get("replied_conversations") or 0)
            denom = int(sent_stats.get("reachable_conversations") or 0)
            campaign_metrics.append({
                "batch_id": b["id"],
                "created_at": b["created_at"],
                "template_key": b.get("template_key"),
                "launcher": b.get("created_by_username"),
                "queued_count": int(b.get("queued_count") or 0),
                "sent_messages": int(sent_stats.get("sent_messages") or 0),
                "delivered_messages": int(sent_stats.get("delivered_messages") or 0),
                "failed_messages": int(sent_stats.get("failed_messages") or 0),
                "reachable_conversations": denom,
                "replied_conversations": replied,
                "reply_messages": int(reply_stats.get("reply_messages") or 0),
                "opt_out_replies": int(reply_stats.get("opt_out_replies") or 0),
                "reply_rate": _rate(replied, denom),
                "reply_rate_denominator": "distinct conversations with an accepted/delivered/sent batch message within 7 days of batch creation",
            })

        terminal = int(out.get("terminal_outbound") or 0)
        delivered = int(out.get("delivered") or 0)
        failed = int(out.get("failed") or 0)
        return {
            "period": period,
            "period_start": start,
            "period_end": end,
            "activity": {
                "human_outbound_messages": int(out.get("human_outbound") or 0),
                "batch_outbound_messages": int(out.get("batch_outbound") or 0),
                "automated_outbound_messages": int(out.get("automated_outbound") or 0),
                "total_outbound_messages": int(out.get("total_outbound") or 0),
                "inbound_messages": int(out.get("inbound_messages") or 0),
                "human_inbound_messages": int(out.get("human_inbound") or 0),
                "unique_contacts_messaged": int(out.get("unique_contacts_messaged") or 0),
                "unique_conversations": int(out.get("unique_conversations") or 0),
                "human_outbound_by_employee": human_by_employee,
            },
            "delivery": {
                "delivered": delivered,
                "failed": failed,
                "undelivered": int(out.get("undelivered") or 0),
                "terminal_outbound": terminal,
                "delivery_rate": _rate(delivered, terminal),
                "failure_rate": _rate(failed, terminal),
                "denominator": "delivered + failed/undelivered terminal outbound",
            },
            "responses": {
                "cycles_created": cycles_created,
                "obligations_created": int(ob_agg.get("created_in_period") or 0),
                "cycles_reopened_by_new_inbound": int(reopened_cycles or 0),
                "cycles_addressed": int(ob_agg.get("addressed_in_period") or 0),
                "cycles_resolved": int(ob_agg.get("resolved_in_period") or 0),
                "outstanding_needs_response": outstanding,
                "awaiting_customer": int(awaiting_count or 0),
                "overdue_current": overdue,
                "first_response_seconds": {
                    "measured_cycles": len(all_seconds),
                    "avg_seconds": round(sum(all_seconds) / len(all_seconds), 1) if all_seconds else None,
                    "median_seconds": round(median(all_seconds), 1) if all_seconds else None,
                    "basis": "current cycle_started_at to first_addressed_at for cycles addressed in period",
                },
                "employee_response_seconds": employee_response,
                "cross_channel_resolutions": int(ob_agg.get("cross_channel_resolutions") or 0),
            },
            "relationship": {
                "meaningful_sms_interactions": int(meaningful.get("total") or 0),
                "unique_contacts_with_meaningful_sms": int(meaningful.get("unique_contacts") or 0),
                "episode_records": int(meaningful.get("episode_records") or 0),
                "legacy_message_records": int(meaningful.get("legacy_message_records") or 0),
            },
            "business_results": {
                "appointments_originating_from_messages": int((appt_row or {}).get("scheduled") or 0),
                "appointments_completed": int((appt_row or {}).get("completed") or 0),
                "appointments_cancelled": int((appt_row or {}).get("cancelled") or 0),
            },
            "safety": {
                "opt_out_messages": int(out.get("opt_out_messages") or 0),
                "sms_suppressions_created": int(supp.get("sms_suppressions_created") or 0),
                "manual_dnc_applied": int(supp.get("manual_dnc_created") or 0),
                "opt_out_suppressions": int(supp.get("opt_out_suppressions") or 0),
            },
            "campaigns": campaign_metrics,
            "definitions": METRIC_DEFINITIONS,
            "historical_notes": [
                "Company number/from-to snapshots, delivery events, batch IDs, and episode meaningful records start with Phase 2E; earlier rows report only durable legacy fields and are not fabricated.",
                "Employee response time uses the operator who first addressed each cycle, not the relationship owner.",
                "Batch and automated sends are excluded from individual human outbound counts.",
            ],
        }
