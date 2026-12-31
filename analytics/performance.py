"""
backend/analytics/performance.py

Canonical Phase 4 performance analytics service.

Builds scoped, evidence-backed performance views from existing Phase 1-3
tables plus Phase 4 deal/contribution foundations. Every ratio uses aggregated
numerators/denominators and configured minimum sample thresholds. Activity is
attributed to the employee who performed it at event time (role history
lookups use snapshots covering the event timestamp); ownership and current
roles are never substituted for missing attribution.

Governing sections: discovery report Phase 4 + business decisions 1, 6-9,
12-14.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
from typing import Any, Optional

ASSIGNMENT_DEAL_TYPES = {"assignment"}

from analytics.periods import (
    PeriodInfo,
    cohort_window,
    resolve_period,
    safe_timezone,
    subtract_business_days,
)
from analytics.registry import (
    ASSISTED_METRIC_METADATA,
    CATEGORY_ACTIVITY,
    CATEGORY_CONVERSION,
    CATEGORY_DATA_QUALITY,
    CATEGORY_DISPOSITIONS,
    CATEGORY_PRODUCTIVITY,
    CATEGORY_RELATIONSHIPS,
    CATEGORY_RESULTS,
    CATEGORY_WORKLOAD,
    METRICS,
    ROLE_METRIC_KEYS,
    count_metric,
    metric_metadata,
    metric_object,
    rate_metric,
)
from analytics.settings import get_analytics_settings
from core.feature_flags import phase5d_enabled
from core.money import cents_to_dollars
from deals.ownership import acquisition_owner_sql
from core.role_history import (
    ROLE_ADMINISTRATOR,
    ROLE_APPOINTMENT_SETTER,
    ROLE_DISPOSITIONS,
    ROLE_FULL_CYCLE,
    ROLE_LABELS,
    ROLE_ORDER,
    ROLE_TRANSACTION_COORDINATOR,
    ROLE_UNSPECIFIED,
    load_role_snapshots,
    roles_at_time,
    role_families_for_snapshot,
)

HUMAN_OUTCOMES = (
    "brief_contact",
    "productive_conversation",
    "requested_callback",
    "not_interested",
    "do_not_contact",
)
NON_CONTACT_OUTCOMES = (
    "no_answer",
    "voicemail",
    "wrong_number",
    "busy",
    "gatekeeper",
)
APPOINTMENT_PURPOSE = "appointment"

COUNT_KEYS: tuple[str, ...] = (
    "valid_attempts",
    "finalized_attempts",
    "pending_outcomes",
    "technical_failures",
    "pending_dispatches",
    "inbound_calls_answered",
    "talk_time_seconds",
    "sms_1to1_sent",
    "human_contacts",
    "meaningful_human_contacts",
    "buyer_human_contacts",
    "completed_outreach",
    "meaningful_conversations",
    "call_meaningful_conversations",
    "legacy_attempts",
    "legacy_human_contacts_estimate",
    "structured_attempts",
    "contacts_worked",
    "appointments_booked",
    "appointments_conducted",
    "appointments_completed",
    "appointments_no_show",
    "appointments_canceled",
    "appointments_pending",
    "appointments_rescheduled",
    "eligible_appointments",
    "drafts_sent",
    "offers_submitted",
    "contracts_signed",
    "acquisition_contract_value_cents",
    "buyer_qualifications",
    "buyer_engagements",
    "buyer_offers_made",
    "email_replies",
    "marketing_drafts_created",
    "distributions_created",
    "marketing_approvals",
    "automated_emails_sent",
    "email_delivery_failed",
    "email_suppressed",
    "assignments_secured",
    "deals_closed",
    "deal_fell_through",
    "closings_coordinated",
    "on_time_closings",
    "late_closings",
    "unknown_target_closings",
    "buyer_assignment_price_cents",
    "expected_assignment_fee_cents",
    "actual_assignment_fee_cents",
    "funds_received_cents",
    "outstanding_receivables_cents",
    "deal_gross_profit_cents",
    "actual_fee_known_count",
    "actual_fee_unknown_count",
    "funds_received_known_count",
    "funds_receipts_unknown_deals",
    "gross_profit_known_count",
    "gross_profit_unknown_count",
    "outstanding_known_count",
    "outstanding_unknown_count",
    "days_contract_to_assignment_sum",
    "days_contract_to_assignment_count",
    "days_contract_to_close_sum",
    "days_contract_to_close_count",
    "handoffs_originated",
    "handoffs_accepted",
    "handoffs_accepted_outcome",
    "handoffs_declined",
    "handoffs_withdrawn",
    "handoffs_returned",
    "assisted_contracts_signed",
    "assisted_assignments_secured",
    "relationships_established_new",
    "relationships_progressed",
    "relationships_reactivated",
    "relationship_meaningful_interactions",
    "relationships_recent_meaningful",
    "relationships_on_track",
    "relationships_on_track_or_overdue",
    "active_assigned_contacts",
    "unworked_overdue_count",
    "worked_needs_decision_count",
    "overdue_commitments_total",
    "pending_transaction_tasks",
    "overdue_transaction_tasks",
    "tc_coordinated_active_deals",
    "active_disposition_responsibilities",
    "historical_disposition_responsibilities",
    "overdue_events",
    "overdue_sms_responses",
    "overdue_sms_commitments",
    "parked_due_count",
    "overdue_relationship_maintenance",
    "oldest_unworked_business_days",
    "calls_missing_outcome",
    "unattributed_calls",
    "legacy_calls",
    "contacts_missing_source",
    "deals_missing_financials",
    "operators_without_role_history",
)


def _empty_counts() -> dict[str, int]:
    return {key: 0 for key in COUNT_KEYS}


ALL_PERFORMANCE_SECTIONS = frozenset(
    {"scorecards", "workload", "relationships", "data_quality"}
)
SCORECARD_METRIC_GROUPS = frozenset(
    {"activity", "productivity", "conversion", "results", "dispositions"}
)


def _metric_groups_for_sections(sections: Optional[set[str]]) -> set[str]:
    """Return only metric groups backed by the requested computation sections.

    Skipped sections are omitted instead of serialized as calculated zeros so a
    consumer can distinguish "not requested" from a legitimate zero.
    """
    active = set(ALL_PERFORMANCE_SECTIONS if sections is None else sections)
    groups: set[str] = set()
    if "scorecards" in active:
        groups.update(SCORECARD_METRIC_GROUPS)
    if "relationships" in active:
        groups.add("relationships")
        groups.add("workload_overdue")
    if "workload" in active:
        groups.discard("workload_overdue")
        groups.add("workload")
    if "data_quality" in active:
        groups.add("data_quality")
    return groups


COMPACT_TEAM_PERSON_METRIC_KEYS: dict[str, tuple[str, ...]] = {
    "activity": (
        "valid_attempts", "human_contacts", "meaningful_conversations",
        "appointments_booked", "appointments_completed",
        "handoffs_originated", "handoffs_accepted",
    ),
    "results": (
        "contracts_signed", "assignments_secured", "deals_closed",
        "actual_assignment_fee_cents",
    ),
    "workload": (
        "overdue_commitments_total", "pending_transaction_tasks",
        "overdue_transaction_tasks", "tc_coordinated_active_deals",
        "active_disposition_responsibilities",
        "historical_disposition_responsibilities",
    ),
}


def _strip_metric_descriptions(metrics: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """Descriptions live in /api/analytics/registry; omit repeated strings from
    large per-person performance responses to keep payloads small."""
    if not metrics:
        return metrics
    for group in metrics.values():
        if isinstance(group, dict):
            for metric in group.values():
                if isinstance(metric, dict):
                    metric.pop("description", None)
    return metrics


def _compact_person_metrics(metrics: dict[str, Any], sections: set[str]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for group_key, keys in COMPACT_TEAM_PERSON_METRIC_KEYS.items():
        if group_key not in metrics:
            continue
        compact_group = {
            key: metrics[group_key][key]
            for key in keys
            if key in metrics[group_key]
        }
        if not compact_group and group_key != "workload":
            continue
        if compact_group:
            result[group_key] = compact_group
    if "relationships" in sections and "relationships" in metrics:
        result["relationships"] = metrics["relationships"]
    if "workload" in metrics:
        if "workload" in sections:
            result["workload"] = metrics["workload"]
        elif "overdue_relationship_maintenance" in metrics["workload"]:
            result.setdefault("workload", {})["overdue_relationship_maintenance"] = (
                metrics["workload"]["overdue_relationship_maintenance"]
            )
    if "data_quality" in sections and "data_quality" in metrics:
        result["data_quality"] = metrics["data_quality"]
    return result


def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _in_range(value: Any, start: datetime, end: datetime) -> bool:
    dt = _parse_dt(value)
    return bool(dt and start <= dt < end)


def _display_name(row: dict[str, Any]) -> str:
    name = " ".join(
        part for part in [row.get("first_name"), row.get("last_name")] if part
    ).strip()
    return name or row.get("username") or "Unknown employee"


def _days_between(start: Any, end: Any) -> Optional[float]:
    a = _parse_dt(start)
    b = _parse_dt(end)
    if not a or not b or b < a:
        return None
    return round((b - a).total_seconds() / 86400.0, 2)


def _business_age_days(start: Any, now: datetime) -> Optional[float]:
    start_dt = _parse_dt(start)
    if not start_dt:
        return None
    if start_dt >= now:
        return 0.0
    return round(max(0.0, (now - start_dt).total_seconds() / 86400.0), 1)


class PerformanceAnalyticsService:
    def __init__(self, db: Any):
        self.db = db

    # â”€â”€ Scope resolution â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    async def _resolve_people(
        self,
        organization_id: Optional[str],
        visible_operator_ids: Optional[list[str]],
        selected_operator_id: Optional[str],
    ) -> tuple[list[dict[str, Any]], list[str]]:
        if not organization_id:
            return [], []
        params: list[Any] = [organization_id]
        where = "organization_id = $1 AND deleted_at IS NULL"
        ids = visible_operator_ids
        if ids is not None:
            if not ids:
                return [], []
            if selected_operator_id:
                if selected_operator_id not in ids:
                    raise PermissionError("Requested employee is outside your performance scope.")
                ids = [selected_operator_id]
            params.append(ids)
            where += f" AND id = ANY(${len(params)}::text[])"
        elif selected_operator_id:
            params.append(selected_operator_id)
            where += f" AND id = ${len(params)}"

        rows = await self.db.fetch(
            f"""
            SELECT id, username, first_name, last_name, email, role, is_active,
                   manager_id, primary_department, organization_id
            FROM operators
            WHERE {where}
            ORDER BY is_active DESC, first_name NULLS LAST, last_name NULLS LAST, username
            """,
            *params,
        )
        people = [dict(r) for r in rows]
        return people, [p["id"] for p in people]

    async def _all_org_username_map(self, organization_id: Optional[str]) -> dict[str, str]:
        if not organization_id:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id, username FROM operators
            WHERE organization_id = $1 AND deleted_at IS NULL
            ORDER BY is_active DESC, created_at ASC
            """,
            organization_id,
        )
        result: dict[str, str] = {}
        for row in rows:
            key = str(row.get("username") or "").strip().lower()
            if key and key not in result:
                result[key] = row["id"]
        return result

    async def _fetch_without_jit(self, sql: str, *args: Any) -> list[Any]:
        """Run a read-only heavy analytics query with PostgreSQL JIT disabled.

        High-cost inventory-state predicates cause PostgreSQL to spend seconds
        JIT-compiling a query that runs in tens of milliseconds. SET LOCAL
        inside a transaction scopes the setting to this single statement and
        works for both a pool (acquire) and a direct connection (tests/scripts).
        """
        db = self.db
        if hasattr(db, "acquire"):
            async with db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("SET LOCAL jit = off")
                    return await conn.fetch(sql, *args)
        if hasattr(db, "transaction"):
            async with db.transaction():
                await db.execute("SET LOCAL jit = off")
                return await db.fetch(sql, *args)
        return await db.fetch(sql, *args)

    async def _collect_acquisition_milestones(
        self,
        organization_id: str,
        period: Any,
        username_map: dict[str, str],
    ) -> list[dict[str, Any]]:
        """Resolve one canonical event per lead+stage across the lead lifetime,
        then return only events whose canonical timestamp falls in the period.

        Canonical precedence matches the original full-history collector:
        1. earliest stage-history row (even when outside the period);
        2. otherwise the lead's milestone timestamp column;
        3. otherwise the earliest resolved contribution for the stage.
        This keeps an existing out-of-period milestone from being recreated by
        a later repeated contribution or timestamp fallback.
        """
        start = _parse_dt(period.start)
        end = _parse_dt(period.end)
        assert start is not None and end is not None
        stage_map = {
            "Draft Sent": "drafts_sent",
            "Offer Submitted": "offers_submitted",
            "Under Contract": "contracts_signed",
        }

        # Earliest stage evidence is selected in SQL over the lifetime, then
        # period-filtered; timestamp fallbacks retain the "no prior evidence"
        # guard across the full lifetime as well.
        milestone_rows = await self.db.fetch(
            """
            WITH earliest_stage AS (
              SELECT DISTINCT ON (lsh.lead_id, lsh.to_stage)
                     lsh.id, lsh.lead_id, lsh.to_stage, lsh.operator_id,
                     lsh.changed_at, l.offer_price
              FROM lead_stage_history lsh
              JOIN leads l ON l.id = lsh.lead_id
              WHERE l.organization_id = $1
                AND lsh.to_stage IN ('Draft Sent', 'Offer Submitted', 'Under Contract')
              ORDER BY lsh.lead_id, lsh.to_stage,
                       CAST(lsh.changed_at AS TIMESTAMPTZ) ASC, lsh.id ASC
            ),
            stage_period AS (
              SELECT 'stage'::text AS row_kind, es.id AS source_id,
                     es.lead_id, es.to_stage, es.operator_id,
                     es.changed_at, CAST(COALESCE(es.offer_price, 0) AS BIGINT) AS offer_price
              FROM earliest_stage es
              WHERE CAST(es.changed_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                AND CAST(es.changed_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            ),
            timestamp_period AS (
              SELECT 'timestamp'::text AS row_kind, l.id AS source_id,
                     l.id AS lead_id, 'Draft Sent'::text AS to_stage,
                     NULL::text AS operator_id, l.draft_sent_at AS changed_at,
                     CAST(COALESCE(l.offer_price, 0) AS BIGINT) AS offer_price
              FROM leads l
              WHERE l.organization_id = $1 AND l.draft_sent_at IS NOT NULL
                AND CAST(l.draft_sent_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                AND CAST(l.draft_sent_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                AND NOT EXISTS (
                  SELECT 1 FROM lead_stage_history h
                  WHERE h.lead_id = l.id AND h.to_stage = 'Draft Sent'
                )
              UNION ALL
              SELECT 'timestamp'::text, l.id, l.id, 'Offer Submitted'::text,
                     NULL::text, l.offer_submitted_at,
                     CAST(COALESCE(l.offer_price, 0) AS BIGINT)
              FROM leads l
              WHERE l.organization_id = $1 AND l.offer_submitted_at IS NOT NULL
                AND CAST(l.offer_submitted_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                AND CAST(l.offer_submitted_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                AND NOT EXISTS (
                  SELECT 1 FROM lead_stage_history h
                  WHERE h.lead_id = l.id AND h.to_stage = 'Offer Submitted'
                )
              UNION ALL
              SELECT 'timestamp'::text, l.id, l.id, 'Under Contract'::text,
                     NULL::text, l.contract_signed_at,
                     CAST(COALESCE(l.offer_price, 0) AS BIGINT)
              FROM leads l
              WHERE l.organization_id = $1 AND l.contract_signed_at IS NOT NULL
                AND CAST(l.contract_signed_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                AND CAST(l.contract_signed_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                AND NOT EXISTS (
                  SELECT 1 FROM lead_stage_history h
                  WHERE h.lead_id = l.id AND h.to_stage = 'Under Contract'
                )
            )
            SELECT * FROM stage_period
            UNION ALL SELECT * FROM timestamp_period
            ORDER BY changed_at ASC
            """,
            organization_id,
            period.start,
            period.end,
        )
        candidate_lead_ids = sorted({
            row["lead_id"] for row in milestone_rows if row.get("lead_id")
        })
        all_org_operator_ids = set(username_map.values())

        def resolve_actor_global(raw_ref: Any) -> Optional[str]:
            if not raw_ref:
                return None
            ref = str(raw_ref)
            if ref in all_org_operator_ids:
                return ref
            return username_map.get(str(ref).strip().lower())

        # Contributions resolve attribution for period events (all-time earliest
        # resolved contribution per lead+type) AND provide contribution-only
        # fallback events when no stage/timestamp evidence ever existed for that
        # lead+stage. fallback_eligible enforces the lifetime guard in SQL.
        all_contribs = await self.db.fetch(
            """
            WITH username_map AS (
              SELECT DISTINCT ON (LOWER(BTRIM(username)))
                     LOWER(BTRIM(username)) AS uname, id
              FROM operators
              WHERE organization_id = $1
                AND deleted_at IS NULL
                AND BTRIM(COALESCE(username, '')) <> ''
              ORDER BY LOWER(BTRIM(username)), is_active DESC, created_at ASC
            ),
            all_org_ids AS (SELECT id FROM username_map),
            resolved AS (
              SELECT rc.id, rc.lead_id, rc.entity_id, rc.operator_id,
                     rc.contribution_type, rc.occurred_at, rc.source_type,
                     rc.source_id, rc.attribution_basis,
                     COALESCE(
                       CASE WHEN EXISTS (
                         SELECT 1 FROM all_org_ids a WHERE a.id = rc.operator_id
                       ) THEN rc.operator_id END,
                       (SELECT um.id FROM username_map um
                        WHERE um.uname = LOWER(BTRIM(COALESCE(rc.operator_id, ''))))
                     ) AS resolved_operator_id,
                     CASE
                       WHEN rc.contribution_type IN ('draft_sent', 'offer_submitted') THEN (
                         NOT EXISTS (
                           SELECT 1 FROM lead_stage_history h
                           WHERE h.lead_id = COALESCE(rc.lead_id, rc.entity_id)
                             AND h.to_stage = CASE rc.contribution_type
                               WHEN 'draft_sent' THEN 'Draft Sent' ELSE 'Offer Submitted' END
                         )
                         AND NOT EXISTS (
                           SELECT 1 FROM leads l
                           WHERE l.id = COALESCE(rc.lead_id, rc.entity_id)
                             AND (CASE rc.contribution_type
                               WHEN 'draft_sent' THEN l.draft_sent_at IS NOT NULL
                               ELSE l.offer_submitted_at IS NOT NULL END)
                         )
                       )
                       ELSE FALSE
                     END AS fallback_eligible
              FROM relationship_contributions rc
              WHERE rc.organization_id = $1
                AND rc.contribution_type IN (
                  'acquisition_contract_secured', 'draft_sent', 'offer_submitted'
                )
                AND (
                  rc.lead_id = ANY($2::text[])
                  OR rc.entity_id = ANY($2::text[])
                  OR (
                    rc.contribution_type IN ('draft_sent', 'offer_submitted')
                    AND NOT EXISTS (
                      SELECT 1 FROM lead_stage_history h
                      WHERE h.lead_id = COALESCE(rc.lead_id, rc.entity_id)
                        AND h.to_stage = CASE rc.contribution_type
                          WHEN 'draft_sent' THEN 'Draft Sent' ELSE 'Offer Submitted' END
                    )
                    AND NOT EXISTS (
                      SELECT 1 FROM leads l
                      WHERE l.id = COALESCE(rc.lead_id, rc.entity_id)
                        AND (CASE rc.contribution_type
                          WHEN 'draft_sent' THEN l.draft_sent_at IS NOT NULL
                          ELSE l.offer_submitted_at IS NOT NULL END)
                    )
                  )
                )
            ),
            earliest AS (
              SELECT DISTINCT ON (COALESCE(lead_id, entity_id), contribution_type)
                     *
              FROM resolved
              WHERE resolved_operator_id IS NOT NULL
              ORDER BY COALESCE(lead_id, entity_id), contribution_type,
                       CAST(occurred_at AS TIMESTAMPTZ) ASC, id ASC
            )
            SELECT * FROM earliest
            WHERE (COALESCE(lead_id, entity_id) = ANY($2::text[]))
               OR (
                 fallback_eligible
                 AND contribution_type IN ('draft_sent', 'offer_submitted')
                 AND CAST(occurred_at AS TIMESTAMPTZ) >= CAST($3::text AS TIMESTAMPTZ)
                 AND CAST(occurred_at AS TIMESTAMPTZ) < CAST($4::text AS TIMESTAMPTZ)
               )
            ORDER BY CAST(occurred_at AS TIMESTAMPTZ) ASC, id ASC
            """,
            organization_id,
            candidate_lead_ids,
            period.start,
            period.end,
        )
        contrib_by_lead_stage: dict[tuple[str, str], dict[str, Any]] = {}
        for raw in all_contribs:
            row = dict(raw)
            resolved = row.get("resolved_operator_id")
            if not resolved:
                continue
            row["_resolved_operator_id"] = resolved
            key = (row.get("lead_id") or row.get("entity_id"), row["contribution_type"])
            if key not in contrib_by_lead_stage:
                contrib_by_lead_stage[key] = row

        events_by_lead_stage: dict[tuple[str, str], dict[str, Any]] = {}
        for raw in milestone_rows:
            row = dict(raw)
            stage = row["to_stage"]
            key = (row["lead_id"], stage)
            row_kind = row.get("row_kind")
            actor = resolve_actor_global(row.get("operator_id"))
            basis = "recorded" if actor else "unattributed"
            if stage == "Under Contract":
                contrib = contrib_by_lead_stage.get((row["lead_id"], "acquisition_contract_secured"))
                if contrib:
                    actor = contrib["_resolved_operator_id"]
                    basis = contrib.get("attribution_basis") or "recorded"
            elif actor is None:
                ctype = "draft_sent" if stage == "Draft Sent" else "offer_submitted"
                contrib = contrib_by_lead_stage.get((row["lead_id"], ctype))
                if contrib:
                    actor = contrib["_resolved_operator_id"]
                    basis = contrib.get("attribution_basis") or "recorded"
            events_by_lead_stage[key] = {
                "lead_id": row["lead_id"],
                "stage": stage,
                "metric": stage_map[stage],
                "occurred_at": row.get("changed_at"),
                "actor_id": actor,
                "basis": basis,
                "offer_price": int(row.get("offer_price") or 0),
                "source_id": row.get("source_id"),
                "source_type": "lead_stage_history" if row_kind == "stage" else "lead_timestamp",
            }

        # Contribution-only fallback: only when no stage history OR timestamp
        # ever existed for that lead+stage, using the earliest resolved
        # contribution; period filter is applied after lifetime resolution.
        for (lead_id, ctype), contrib in contrib_by_lead_stage.items():
            stage = {"draft_sent": "Draft Sent", "offer_submitted": "Offer Submitted"}.get(ctype)
            if not stage or not contrib.get("fallback_eligible"):
                continue
            if (lead_id, stage) in events_by_lead_stage:
                continue
            occurred_at = contrib.get("occurred_at")
            if not _in_range(occurred_at, start, end):
                continue
            events_by_lead_stage[(lead_id, stage)] = {
                "lead_id": lead_id, "stage": stage, "metric": stage_map[stage],
                "occurred_at": occurred_at,
                "actor_id": contrib["_resolved_operator_id"],
                "basis": contrib.get("attribution_basis") or "recorded",
                "offer_price": 0, "source_id": contrib["source_id"],
                "source_type": "contribution",
            }

        return list(events_by_lead_stage.values())

    # â”€â”€ Fact collection â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    async def _collect(
        self,
        *,
        organization_id: str,
        people: list[dict[str, Any]],
        snapshots: dict[str, list[dict[str, Any]]],
        period: PeriodInfo,
        settings: dict[str, Any],
        username_map: dict[str, str],
        whole_org: bool = False,
        sections: Optional[set[str]] = None,
        include_evidence: bool = False,
        view: str = "full",
    ) -> dict[str, Any]:
        people_ids = [p["id"] for p in people]
        people_set = set(people_ids)
        scope_usernames = sorted({
            username for username, operator_id in username_map.items()
            if operator_id in people_set
        })
        start = _parse_dt(period.start)
        end = _parse_dt(period.end)
        assert start is not None and end is not None
        now = datetime.now(timezone.utc)
        tz_name = safe_timezone(settings.get("timezone"))
        thresholds = settings.get("ranking_thresholds", {})
        workload_thresholds = settings.get("workload_thresholds", {})
        unworked_days = int(workload_thresholds.get("unworked_business_days", 2))
        decision_days = int(workload_thresholds.get("worked_decision_business_days", 3))
        unworked_cutoff = subtract_business_days(now, unworked_days, tz_name)
        decision_cutoff = subtract_business_days(now, decision_days, tz_name)

        overall: dict[str, dict[str, int]] = {oid: _empty_counts() for oid in people_ids}
        role_counts: dict[str, dict[str, dict[str, int]]] = {oid: {} for oid in people_ids}
        role_seen: dict[str, set[str]] = {oid: set() for oid in people_ids}
        evidence: dict[str, list[dict[str, Any]]] = {}
        unattributed = {
            "calls": 0,
            "contracts": 0,
            "appointments_completed": 0,
            "relationships": 0,
        }

        def add_evidence(metric_key: str, row: dict[str, Any]) -> None:
            if not include_evidence:
                return
            evidence.setdefault(metric_key, []).append(row)

        def actor_roles(actor_id: Optional[str], at_iso: Optional[str]) -> list[str]:
            if not actor_id:
                return []
            return roles_at_time(snapshots.get(actor_id, []), at_iso)

        def apply(
            actor_id: Optional[str],
            at_iso: Optional[str],
            key: str,
            amount: int = 1,
            *,
            skip_roles: Optional[set[str]] = None,
        ) -> None:
            if not actor_id or actor_id not in people_set:
                return
            overall[actor_id][key] = overall[actor_id].get(key, 0) + amount
            for role in actor_roles(actor_id, at_iso):
                if skip_roles and role in skip_roles:
                    continue
                role_seen[actor_id].add(role)
                bucket = role_counts[actor_id].setdefault(role, _empty_counts())
                bucket[key] = bucket.get(key, 0) + amount

        def apply_role(actor_id: Optional[str], role: str, key: str, amount: int = 1) -> None:
            if not actor_id or actor_id not in people_set:
                return
            role_seen[actor_id].add(role)
            bucket = role_counts[actor_id].setdefault(role, _empty_counts())
            bucket[key] = bucket.get(key, 0) + amount

        active_sections = set(sections) if sections is not None else {
            "scorecards", "workload", "relationships", "data_quality"
        }
        human_call_ids: dict[str, set[str]] = {oid: set() for oid in people_ids}
        dedup_counts: Optional[dict[str, int]] = None
        org_milestone_counts: dict[str, int] = {}
        assisted_bookers = None
        workload_counts: dict[str, dict[str, int]] = {oid: _empty_counts() for oid in people_ids}
        scope_ops_counts: dict[str, int] = {}

        if "scorecards" in active_sections:
            # ── Calls ──────────────────────────────────────────────────
            call_scope_params: list[Any] = [organization_id, period.start, period.end]
            call_scope_sql = ""
            if not whole_org:
                call_scope_params.extend([people_ids, scope_usernames])
                call_scope_sql = """
                  AND (
                    (direction = 'inbound' AND (
                       (answered_by_operator_id IS NOT NULL AND answered_by_operator_id = ANY($4::text[]))
                       OR (answered_by_operator_id IS NULL
                           AND LOWER(BTRIM(COALESCE(operator_id, ''))) = ANY($5::text[]))
                    ))
                    OR (direction = 'outbound' AND (
                       (initiated_by_operator_id IS NOT NULL
                        AND initiated_by_operator_id = ANY($4::text[]))
                       OR (initiated_by_operator_id IS NULL
                           AND answered_by_operator_id IS NOT NULL
                           AND answered_by_operator_id = ANY($4::text[]))
                       OR (initiated_by_operator_id IS NULL
                           AND answered_by_operator_id IS NULL
                           AND LOWER(BTRIM(COALESCE(operator_id, ''))) = ANY($5::text[]))
                    ))
                  )"""
            call_rows = await self.db.fetch(
                f"""
                SELECT id, call_sid, created_at, direction, duration, disposition,
                       business_outcome, outcome_state, outbound_dispatch_state,
                       provider_status, initiated_by_operator_id,
                       answered_by_operator_id, operator_id AS legacy_operator_id,
                       lead_id, agent_id, buyer_id
                FROM call_logs
                WHERE organization_id = $1
                  AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {call_scope_sql}
                """,
                *call_scope_params,
            )
            attempted_contacts: dict[str, set[str]] = {oid: set() for oid in people_ids}

            def call_actor(row: dict[str, Any]) -> Optional[str]:
                if str(row.get("direction") or "").lower() == "inbound":
                    structured = row.get("answered_by_operator_id")
                else:
                    structured = row.get("initiated_by_operator_id")
                    if structured is None:
                        structured = row.get("answered_by_operator_id")
                # Structured actor columns are authoritative when present. A
                # structured actor outside the visible scope must NOT fall back to
                # the legacy username column (which could resolve to another
                # person or become scope-dependent).
                if structured is not None:
                    return structured if structured in people_set else None
                legacy = str(row.get("legacy_operator_id") or "").strip().lower()
                if legacy:
                    mapped = username_map.get(legacy)
                    if mapped in people_set:
                        return mapped
                return None

            def call_entity(row: dict[str, Any]) -> tuple[Optional[str], Optional[str]]:
                if row.get("lead_id"):
                    return "lead", row["lead_id"]
                if row.get("agent_id"):
                    return "agent", row["agent_id"]
                if row.get("buyer_id"):
                    return "buyer", row["buyer_id"]
                return None, None

            now_dt = now
            cutoff_7d = (now - timedelta(days=7)).isoformat()
            human_call_ids: dict[str, set[str]] = {oid: set() for oid in people_ids}
            for raw in call_rows:
                row = dict(raw)
                actor = call_actor(row)
                at = row.get("created_at")
                direction = str(row.get("direction") or "").lower()
                outcome = str(row.get("business_outcome") or "").strip().lower()
                outcome_state = str(row.get("outcome_state") or "").strip().lower()
                dispatch = str(row.get("outbound_dispatch_state") or "").strip().lower()
                provider = str(row.get("provider_status") or "").strip().lower()
                duration = int(row.get("duration") or 0)

                if direction == "inbound":
                    if not actor:
                        continue
                    is_answered = provider not in ("missed", "failed", "canceled", "no_answer", "busy")
                    if is_answered and provider != "missed":
                        apply(actor, at, "inbound_calls_answered")
                        if duration > 0:
                            apply(actor, at, "talk_time_seconds", duration)
                        add_evidence("inbound_calls_answered", {
                            "operator_id": actor, "occurred_at": at, "entity_type": "call",
                            "entity_id": row["id"], "label": f"Inbound call handled ({duration}s)",
                            "source_type": "call_log", "source_id": row["id"],
                        })
                    continue

                if direction != "outbound":
                    continue

                technical = (
                    dispatch == "failed"
                    or provider in ("failed", "canceled")
                    or outcome == "failed"
                )
                pending = (
                    dispatch in ("initiating", "dispatching", "uncertain", "interrupted")
                    or provider in ("queued", "initiated", "ringing", "in_progress", "accepted")
                )
                if technical:
                    if actor:
                        apply(actor, at, "technical_failures")
                        add_evidence("technical_failures", {
                            "operator_id": actor, "occurred_at": at, "entity_type": "call",
                            "entity_id": row["id"], "label": "Technical provider failure",
                            "source_type": "call_log", "source_id": row["id"],
                        })
                    continue
                if pending:
                    if actor:
                        apply(actor, at, "pending_dispatches")
                        add_evidence("pending_dispatches", {
                            "operator_id": actor, "occurred_at": at, "entity_type": "call",
                            "entity_id": row["id"], "label": f"Pending/uncertain dispatch ({dispatch or provider})",
                            "source_type": "call_log", "source_id": row["id"],
                        })
                    continue

                if not actor:
                    if whole_org:
                        unattributed["calls"] += 1
                    continue
                apply(actor, at, "valid_attempts")
                entity_type, entity_id = call_entity(row)
                if entity_id:
                    attempted_contacts[actor].add(f"{entity_type}:{entity_id}")
                if duration > 0:
                    apply(actor, at, "talk_time_seconds", duration)
                add_evidence("valid_attempts", {
                    "operator_id": actor, "occurred_at": at, "entity_type": entity_type or "call",
                    "entity_id": entity_id or row["id"],
                    "label": f"Outbound attempt ({outcome or 'outcome pending'})",
                    "source_type": "call_log", "source_id": row["id"],
                })

                legacy_era = outcome_state == "not_required" and not outcome
                if legacy_era:
                    apply(actor, at, "legacy_attempts")
                    apply(actor, at, "legacy_calls")
                    disposition_text = str(row.get("disposition") or "").strip().lower()
                    negative_tokens = (
                        "no answer", "no_answer", "noanswer", "voicemail",
                        "left message", "busy", "wrong", "disconnected",
                        "failed", "machine", "hung up", "not answered",
                    )
                    human_dispositions = (
                        "answered", "spoke", "interested", "not interested",
                        "callback", "do not call", "hot lead", "warm lead",
                    )
                    if any(tok in disposition_text for tok in negative_tokens):
                        legacy_human = False
                    else:
                        legacy_human = (
                            duration > 30
                            or any(tok in disposition_text for tok in human_dispositions)
                        )
                    if legacy_human:
                        apply(actor, at, "legacy_human_contacts_estimate")
                    continue

                if outcome_state == "required" and not outcome:
                    # Pending post-call outcome: attempted call but not a
                    # finalized outcome and not successful contact.
                    apply(actor, at, "pending_outcomes")
                    apply(actor, at, "calls_missing_outcome")
                    continue

                if outcome_state not in ("recorded", "") and not outcome:
                    apply(actor, at, "pending_outcomes")
                    continue

                apply(actor, at, "finalized_attempts")
                apply(actor, at, "structured_attempts")
                if outcome and outcome not in ("failed",):
                    apply(actor, at, "completed_outreach")
                    add_evidence("completed_outreach", {
                        "operator_id": actor, "occurred_at": at,
                        "entity_type": entity_type or "call", "entity_id": entity_id or row["id"],
                        "label": f"Outcome: {outcome.replace('_', ' ')}",
                        "source_type": "call_log", "source_id": row["id"],
                    })
                if outcome in HUMAN_OUTCOMES:
                    apply(actor, at, "human_contacts")
                    human_call_ids[actor].add(str(row["id"]))
                    if entity_type == "buyer":
                        apply(actor, at, "buyer_human_contacts")
                    add_evidence("human_contacts", {
                        "operator_id": actor, "occurred_at": at,
                        "entity_type": entity_type or "call", "entity_id": entity_id or row["id"],
                        "label": f"Live contact: {outcome.replace('_', ' ')}",
                        "source_type": "call_log", "source_id": row["id"],
                    })

            for oid, contacts in attempted_contacts.items():
                overall[oid]["contacts_worked"] = len(contacts)
                for role in role_seen[oid] or {ROLE_UNSPECIFIED}:
                    bucket = role_counts[oid].setdefault(role, _empty_counts())
                    bucket["contacts_worked"] = len(contacts)

        if "scorecards" in active_sections:
            # ── 1:1 SMS ────────────────────────────────────────────────
            sms_scope_sql = ""
            sms_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                sms_params.append(people_ids)
                sms_scope_sql = " AND sender_operator_id = ANY($4::text[])"
            sms_rows = await self.db.fetch(
                f"""
                SELECT id, created_at, sender_operator_id, origin, is_batch,
                       batch_id, conversation_id
                FROM sms_messages
                WHERE organization_id = $1
                  AND direction = 'outbound'
                  AND COALESCE(is_batch, 0) = 0
                  AND COALESCE(origin, 'manual') NOT IN ('automated', 'workflow', 'system')
                  AND COALESCE(status, '') IN ('sent', 'delivered')
                  AND COALESCE(provider_status, '') NOT IN ('failed', 'undelivered')
                  AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {sms_scope_sql}
                """,
                *sms_params,
            )
            for raw in sms_rows:
                row = dict(raw)
                actor = row.get("sender_operator_id")
                if actor in people_set:
                    apply(actor, row.get("created_at"), "sms_1to1_sent")

        if "scorecards" in active_sections or "relationships" in active_sections:
            # ── Meaningful conversations ─────────────────────────────
            mi_scope_sql = ""
            mi_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                mi_params.extend([people_ids, scope_usernames])
                mi_scope_sql = """
                  AND (
                    (mi.source_type = 'call' AND cl.id IS NOT NULL AND (
                       (cl.direction = 'inbound' AND (
                          (cl.answered_by_operator_id IS NOT NULL
                           AND cl.answered_by_operator_id = ANY($4::text[]))
                          OR (cl.answered_by_operator_id IS NULL
                              AND LOWER(BTRIM(COALESCE(cl.operator_id, ''))) = ANY($5::text[]))
                       ))
                       OR (cl.direction <> 'inbound' AND (
                          (cl.initiated_by_operator_id IS NOT NULL
                           AND cl.initiated_by_operator_id = ANY($4::text[]))
                          OR (cl.initiated_by_operator_id IS NULL
                              AND cl.answered_by_operator_id IS NOT NULL
                              AND cl.answered_by_operator_id = ANY($4::text[]))
                          OR (cl.initiated_by_operator_id IS NULL
                              AND cl.answered_by_operator_id IS NULL
                              AND LOWER(BTRIM(COALESCE(cl.operator_id, ''))) = ANY($5::text[]))
                       ))
                    ))
                    OR (mi.source_type <> 'call'
                        AND mi.logged_by_operator_id = ANY($4::text[]))
                  )"""
            mi_rows = await self.db.fetch(
                f"""
                SELECT mi.id, mi.entity_type, mi.entity_id, mi.source_type,
                       mi.source_id, mi.logged_by_operator_id, mi.occurred_at,
                       cl.direction AS call_direction,
                       cl.initiated_by_operator_id, cl.answered_by_operator_id,
                       cl.operator_id AS legacy_operator_id, cl.lead_id,
                       cl.agent_id, cl.buyer_id
                FROM contact_meaningful_interactions mi
                LEFT JOIN call_logs cl
                  ON mi.source_type = 'call' AND cl.id = mi.source_id
                WHERE mi.organization_id = $1
                  AND CAST(mi.occurred_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(mi.occurred_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {mi_scope_sql}
                """,
                *mi_params,
            )
            meaningful_human_seen: set[tuple[str, str]] = set()
            for raw in mi_rows:
                row = dict(raw)
                actor = None
                basis = "recorded"
                if row.get("source_type") == "call":
                    if str(row.get("call_direction") or "").lower() == "inbound":
                        structured = row.get("answered_by_operator_id")
                    else:
                        structured = row.get("initiated_by_operator_id")
                        if structured is None:
                            structured = row.get("answered_by_operator_id")
                    if structured is not None:
                        actor = structured
                    else:
                        legacy = str(row.get("legacy_operator_id") or "").strip().lower()
                        actor = username_map.get(legacy) if legacy else None
                        if actor:
                            basis = "derived_legacy"
                    # Never credit the outcome logger for a call whose participant
                    # actor is missing; call performance belongs to the call actor.
                else:
                    actor = row.get("logged_by_operator_id")
                if actor not in people_set:
                    continue
                apply(actor, row.get("occurred_at"), "meaningful_conversations")
                metric_key = "meaningful_conversations"
                if row.get("source_type") == "call":
                    apply(actor, row.get("occurred_at"), "call_meaningful_conversations")
                    metric_key = "call_meaningful_conversations"
                    source_call_id = str(row.get("source_id") or "")
                    if source_call_id and source_call_id in human_call_ids.get(actor, set()):
                        key = (actor, source_call_id)
                        if key not in meaningful_human_seen:
                            meaningful_human_seen.add(key)
                            apply(actor, row.get("occurred_at"), "meaningful_human_contacts")
                if row.get("entity_type") in ("agent", "buyer"):
                    apply(actor, row.get("occurred_at"), "relationship_meaningful_interactions")
                add_evidence("meaningful_conversations", {
                    "operator_id": actor, "occurred_at": row.get("occurred_at"),
                    "entity_type": row.get("entity_type"), "entity_id": row.get("entity_id"),
                    "label": f"Meaningful interaction ({row.get('source_type')})",
                    "source_type": "meaningful_interaction", "source_id": row["id"],
                    "basis": basis,
                })
                if metric_key != "meaningful_conversations":
                    add_evidence("call_meaningful_conversations", {
                        "operator_id": actor, "occurred_at": row.get("occurred_at"),
                        "entity_type": row.get("entity_type"), "entity_id": row.get("entity_id"),
                        "label": "Meaningful call conversation",
                        "source_type": "meaningful_interaction", "source_id": row["id"],
                        "basis": basis,
                    })

        if "data_quality" in active_sections and "scorecards" not in active_sections:
            # Data-quality-only requests must not skip call attribution: compute
            # the three call-quality counts with one set-based aggregate instead
            # of fetching every call row.
            quality_rows = await self.db.fetch(
                """
                WITH resolved AS (
                  SELECT
                    CASE
                      WHEN LOWER(BTRIM(COALESCE(direction, ''))) = 'inbound'
                           AND answered_by_operator_id IS NOT NULL
                        THEN answered_by_operator_id
                      WHEN LOWER(BTRIM(COALESCE(direction, ''))) <> 'inbound'
                           AND initiated_by_operator_id IS NOT NULL
                        THEN initiated_by_operator_id
                      WHEN LOWER(BTRIM(COALESCE(direction, ''))) <> 'inbound'
                           AND answered_by_operator_id IS NOT NULL
                        THEN answered_by_operator_id
                      ELSE (
                        SELECT o.id FROM operators o
                        WHERE o.organization_id = $1 AND o.deleted_at IS NULL
                          AND LOWER(BTRIM(o.username)) = LOWER(BTRIM(COALESCE(call_logs.operator_id, '')))
                        ORDER BY o.is_active DESC, o.created_at ASC
                        LIMIT 1
                      )
                    END AS actor_id,
                    LOWER(BTRIM(COALESCE(direction, ''))) AS direction,
                    LOWER(BTRIM(COALESCE(outbound_dispatch_state, ''))) AS dispatch,
                    LOWER(BTRIM(COALESCE(provider_status, ''))) AS provider,
                    LOWER(BTRIM(COALESCE(business_outcome, ''))) AS outcome,
                    LOWER(BTRIM(COALESCE(outcome_state, ''))) AS outcome_state
                  FROM call_logs
                  WHERE organization_id = $1
                    AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                    AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                ),
                evaluated AS (
                  SELECT actor_id, outcome, outcome_state,
                         (direction = 'outbound'
                          AND NOT (dispatch = 'failed'
                                   OR provider IN ('failed', 'canceled')
                                   OR outcome = 'failed')
                          AND NOT (dispatch IN ('initiating', 'dispatching', 'uncertain', 'interrupted')
                                   OR provider IN ('queued', 'initiated', 'ringing', 'in_progress', 'accepted'))
                         ) AS valid_outbound
                  FROM resolved
                )
                SELECT
                  CASE WHEN actor_id = ANY($4::text[]) THEN actor_id ELSE NULL END AS operator_id,
                  COUNT(*) FILTER (
                    WHERE valid_outbound AND outcome_state = 'required' AND outcome = ''
                      AND actor_id = ANY($4::text[])
                  ) AS calls_missing_outcome,
                  COUNT(*) FILTER (
                    WHERE valid_outbound AND outcome_state = 'not_required' AND outcome = ''
                      AND actor_id = ANY($4::text[])
                  ) AS legacy_calls,
                  COUNT(*) FILTER (
                    WHERE valid_outbound
                      AND (actor_id IS NULL OR NOT (actor_id = ANY($4::text[])))
                  ) AS unattributed_calls
                FROM evaluated
                GROUP BY 1
                """,
                organization_id,
                period.start,
                period.end,
                people_ids,
            )
            for raw in quality_rows:
                row = dict(raw)
                actor_id = row.get("operator_id")
                if actor_id in people_set:
                    overall[actor_id]["calls_missing_outcome"] = int(row.get("calls_missing_outcome") or 0)
                    overall[actor_id]["legacy_calls"] = int(row.get("legacy_calls") or 0)
                elif whole_org and actor_id is None:
                    unattributed["calls"] = int(row.get("unattributed_calls") or 0)

        if "scorecards" in active_sections:
            # ── Appointments and reschedules ───────────────────────────
            event_scope_sql = ""
            event_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                event_params.extend([people_ids, scope_usernames])
                event_scope_sql = """
                  AND (
                    (CASE WHEN booked_by_operator_id IS NULL OR booked_by_operator_id = ''
                          THEN operator_id ELSE booked_by_operator_id END) = ANY($4::text[])
                    OR LOWER(BTRIM(COALESCE(
                         CASE WHEN booked_by_operator_id IS NULL OR booked_by_operator_id = ''
                              THEN operator_id ELSE booked_by_operator_id END, ''))) = ANY($5::text[])
                    OR (assigned_operator_id IS NOT NULL AND (
                         assigned_operator_id = ANY($4::text[])
                         OR LOWER(BTRIM(assigned_operator_id)) = ANY($5::text[])))
                    OR (completed_by_operator_id IS NOT NULL AND (
                         completed_by_operator_id = ANY($4::text[])
                         OR LOWER(BTRIM(completed_by_operator_id)) = ANY($5::text[])))
                    OR (conducted_by_operator_id IS NOT NULL AND (
                         conducted_by_operator_id = ANY($4::text[])
                         OR LOWER(BTRIM(conducted_by_operator_id)) = ANY($5::text[])))
                  )"""
            event_rows = await self.db.fetch(
                f"""
                SELECT id, event_time, created_at, booked_at, status, event_purpose,
                       booked_by_operator_id, assigned_operator_id,
                       completed_by_operator_id, conducted_by_operator_id,
                       no_show_at, completed_at, rescheduled_at, reschedule_count,
                       operator_id AS legacy_operator_id, lead_id, agent_id, buyer_id
                FROM events
                WHERE organization_id = $1
                  AND deleted_at IS NULL
                  AND LOWER(COALESCE(event_purpose, 'follow_up')) = 'appointment'
                  AND (
                        (CAST(COALESCE(booked_at, created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                         AND CAST(COALESCE(booked_at, created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ))
                     OR (CAST(event_time AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                         AND CAST(event_time AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ))
                  )
                  {event_scope_sql}
                """,
                *event_params,
            )
            booking_bookers: dict[str, dict[str, Any]] = {}
            event_bookers: dict[str, dict[str, Any]] = {}
            for raw in event_rows:
                row = dict(raw)
                booker = row.get("booked_by_operator_id") or row.get("legacy_operator_id")
                if booker and booker not in people_set:
                    mapped = username_map.get(str(booker).strip().lower())
                    booker = mapped if mapped in people_set else None
                booked_at = row.get("booked_at") or row.get("created_at")
                event_id = row["id"]
                entity_type = "lead" if row.get("lead_id") else ("agent" if row.get("agent_id") else ("buyer" if row.get("buyer_id") else "event"))
                entity_id = row.get("lead_id") or row.get("agent_id") or row.get("buyer_id") or event_id
                if booker in people_set:
                    booking_roles = actor_roles(booker, booked_at)
                    event_bookers[event_id] = {
                        "booker": booker,
                        "booked_at": booked_at,
                        "is_setter": ROLE_APPOINTMENT_SETTER in booking_roles,
                    }
                if _in_range(booked_at, start, end) and booker in people_set:
                    booking_bookers[event_id] = event_bookers[event_id]
                    apply(booker, booked_at, "appointments_booked")
                    add_evidence("appointments_booked", {
                        "operator_id": booker, "occurred_at": booked_at,
                        "entity_type": entity_type, "entity_id": entity_id,
                        "label": f"Appointment booked for {str(row.get('event_time') or '')[:16].replace('T', ' ')} (UTC)",
                        "source_type": "event", "source_id": event_id,
                    })

                status = str(row.get("status") or "").strip().lower()
                if not _in_range(row.get("event_time"), start, end):
                    continue
                assigned = row.get("assigned_operator_id")
                if assigned and assigned not in people_set:
                    mapped = username_map.get(str(assigned).strip().lower())
                    assigned = mapped if mapped in people_set else None
                conductor = row.get("conducted_by_operator_id") or row.get("completed_by_operator_id") or assigned
                if conductor and conductor not in people_set:
                    mapped = username_map.get(str(conductor).strip().lower())
                    conductor = mapped if mapped in people_set else None
                attendance_actor = conductor if status == "completed" else (assigned or conductor)
                recorded_booker = event_bookers.get(event_id)

                if status == "completed":
                    if attendance_actor:
                        apply(attendance_actor, row.get("event_time"), "appointments_completed", skip_roles={ROLE_APPOINTMENT_SETTER})
                        apply(attendance_actor, row.get("event_time"), "appointments_conducted", skip_roles={ROLE_APPOINTMENT_SETTER})
                        apply(attendance_actor, row.get("event_time"), "eligible_appointments", skip_roles={ROLE_APPOINTMENT_SETTER})
                        add_evidence("appointments_completed", {
                            "operator_id": attendance_actor, "occurred_at": row.get("event_time"),
                            "entity_type": entity_type, "entity_id": entity_id,
                            "label": "Appointment completed",
                            "source_type": "event", "source_id": event_id,
                            "conducted_by_operator_id": row.get("conducted_by_operator_id"),
                            "completed_by_operator_id": row.get("completed_by_operator_id"),
                        })
                    if recorded_booker and recorded_booker.get("is_setter"):
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "appointments_completed")
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "eligible_appointments")
                elif status in ("no show", "no_show", "noshow"):
                    if attendance_actor:
                        apply(attendance_actor, row.get("event_time"), "appointments_no_show", skip_roles={ROLE_APPOINTMENT_SETTER})
                        apply(attendance_actor, row.get("event_time"), "eligible_appointments", skip_roles={ROLE_APPOINTMENT_SETTER})
                        add_evidence("appointments_no_show", {
                            "operator_id": attendance_actor, "occurred_at": row.get("event_time"),
                            "entity_type": entity_type, "entity_id": entity_id,
                            "label": "Appointment no-show",
                            "source_type": "event", "source_id": event_id,
                        })
                    if recorded_booker and recorded_booker.get("is_setter"):
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "appointments_no_show")
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "eligible_appointments")
                elif status == "canceled":
                    if attendance_actor:
                        apply(attendance_actor, row.get("event_time"), "appointments_canceled", skip_roles={ROLE_APPOINTMENT_SETTER})
                        add_evidence("appointments_canceled", {
                            "operator_id": attendance_actor, "occurred_at": row.get("event_time"),
                            "entity_type": entity_type, "entity_id": entity_id,
                            "label": "Appointment canceled",
                            "source_type": "event", "source_id": event_id,
                        })
                    if recorded_booker and recorded_booker.get("is_setter"):
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "appointments_canceled")
                else:
                    if attendance_actor:
                        apply(attendance_actor, row.get("event_time"), "appointments_pending", skip_roles={ROLE_APPOINTMENT_SETTER})
                    if recorded_booker and recorded_booker.get("is_setter"):
                        apply_role(recorded_booker["booker"], ROLE_APPOINTMENT_SETTER, "appointments_pending")

            # Reschedule history (never counted as new bookings)
            resched_scope_sql = ""
            resched_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                resched_params.extend([people_ids, scope_usernames])
                resched_scope_sql = """
                  AND (e.booked_by_operator_id = ANY($4::text[])
                       OR LOWER(BTRIM(COALESCE(e.booked_by_operator_id, ''))) = ANY($5::text[]))"""
            resched_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.event_id, h.created_at, h.previous_event_time,
                       h.new_event_time, h.rescheduled_by_operator_id,
                       e.booked_by_operator_id, e.operator_id AS legacy_operator_id,
                       e.lead_id, e.agent_id, e.buyer_id
                FROM event_reschedule_history h
                JOIN events e ON e.id = h.event_id AND e.deleted_at IS NULL
                WHERE h.organization_id = $1
                  AND LOWER(COALESCE(e.event_purpose, 'follow_up')) = 'appointment'
                  AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {resched_scope_sql}
                """,
                *resched_params,
            )
            for raw in resched_rows:
                row = dict(raw)
                booker = row.get("booked_by_operator_id")
                if booker and booker not in people_set:
                    booker = username_map.get(str(booker).strip().lower(), booker)
                if booker in people_set:
                    apply(booker, row.get("created_at"), "appointments_rescheduled")
                    booking = {
                        "operator_id": booker, "occurred_at": row.get("created_at"),
                        "entity_type": "lead" if row.get("lead_id") else "event",
                        "entity_id": row.get("lead_id") or row.get("event_id"),
                        "label": f"Rescheduled to {str(row.get('new_event_time') or '')[:16].replace('T', ' ')} (UTC)",
                        "source_type": "event_reschedule", "source_id": row["id"],
                    }
                    add_evidence("appointments_rescheduled", booking)

            # â”€â”€ Acquisition milestones (draft / offer / contract) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        if "scorecards" in active_sections:
            # â”€â”€ Acquisition milestones (earliest evidence per lead/stage) â”€â”€â”€â”€â”€
            # Milestones are deduplicated across periods, corrections, repeated
            # transitions and multiple contributors: only the earliest recorded
            # achievement per lead + stage counts, in the period it occurred.
            milestone_events = await self._collect_acquisition_milestones(
                organization_id, period, username_map,
            )

            org_milestone_counts = {
                "drafts_sent": 0, "offers_submitted": 0, "contracts_signed": 0,
                "acquisition_contract_value_cents": 0,
            }
            contract_events_period: list[dict[str, Any]] = []
            for ev in milestone_events:
                lead_id = ev["lead_id"]
                stage = ev["stage"]
                occurred_at = ev.get("occurred_at")
                if not _in_range(occurred_at, start, end):
                    continue
                metric = ev["metric"]
                actor = ev["actor_id"]
                org_milestone_counts[metric] += 1
                if metric == "contracts_signed":
                    org_milestone_counts["acquisition_contract_value_cents"] += int(ev.get("offer_price") or 0)
                    contract_events_period.append({"lead_id": lead_id, "occurred_at": occurred_at})
                if actor in people_set:
                    apply(actor, occurred_at, metric)
                    add_evidence(metric, {
                        "operator_id": actor, "occurred_at": occurred_at,
                        "entity_type": "lead", "entity_id": lead_id,
                        "label": f"{stage} milestone",
                        "source_type": ev.get("source_type"), "source_id": ev["source_id"],
                        "basis": ev["basis"],
                    })
                    if metric == "contracts_signed":
                        value = int(ev.get("offer_price") or 0)
                        if value:
                            apply(actor, occurred_at, "acquisition_contract_value_cents", value)
                else:
                    if metric == "contracts_signed" and whole_org:
                        unattributed["contracts"] += 1
                    if whole_org:
                        unattributed.setdefault(metric, 0)
                        unattributed[metric] += 1
                        add_evidence(metric, {
                            "operator_id": None, "occurred_at": occurred_at,
                            "entity_type": "lead", "entity_id": lead_id,
                            "label": f"Unattributed {stage} milestone",
                            "source_type": ev.get("source_type"), "source_id": ev["source_id"],
                            "basis": "unattributed",
                        })

            # Phase 5C handoff activity and outcomes. Admission/outcome metrics
            # are distinct from the receiver's accepted-handoff workload and
            # are attributed by the actual lifecycle event timestamp.
            handoff_origin_expr = "COALESCE(h.previous_responsible_operator_id, h.from_operator_id)"
            handoff_scope: list[Any] = [organization_id, period.start, period.end]
            handoff_orig_scope = ""
            handoff_recv_scope = ""
            if not whole_org:
                handoff_scope.append(people_ids)
                handoff_orig_scope = f" AND {handoff_origin_expr} = ANY($4::text[])"
                handoff_recv_scope = " AND to_operator_id = ANY($4::text[])"
            orig_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.lead_id, {handoff_origin_expr} AS originator_id, h.created_at,
                       (SELECT ev.id FROM opportunity_handoff_events ev
                         WHERE ev.handoff_id = h.id AND ev.event_type = 'created'
                         ORDER BY (ev.created_at)::timestamptz ASC, ev.id ASC LIMIT 1) AS created_event_id
                FROM opportunity_handoffs h
                WHERE h.organization_id = $1
                  AND h.retargeted_from_handoff_id IS NULL
                  AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {handoff_orig_scope}
                """,
                *handoff_scope,
            )
            for raw in orig_rows:
                row = dict(raw)
                actor = row.get("originator_id")
                if actor in people_set:
                    apply(actor, row.get("created_at"), "handoffs_originated")
                    add_evidence("handoffs_originated", {
                        "operator_id": actor, "occurred_at": row.get("created_at"),
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": "Opportunity handoff originated",
                        "source_type": "opportunity_handoff_event" if row.get("created_event_id") else "opportunity_handoff",
                        "source_id": row.get("created_event_id") or row["id"],
                    })
            accepted_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.lead_id, {handoff_origin_expr} AS originator_id,
                       h.to_operator_id, h.created_at, h.accepted_at,
                       (SELECT ev.id FROM opportunity_handoff_events ev
                         WHERE ev.handoff_id = h.id AND ev.event_type = 'accepted'
                         ORDER BY (ev.created_at)::timestamptz ASC, ev.id ASC LIMIT 1) AS accepted_event_id
                FROM opportunity_handoffs h
                WHERE h.organization_id = $1
                  AND h.accepted_at IS NOT NULL
                  AND CAST(h.accepted_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(h.accepted_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  AND (
                      h.to_operator_id = ANY($4::text[])
                      OR {handoff_origin_expr} = ANY($4::text[])
                  )
                """,
                organization_id, period.start, period.end, people_ids,
            )
            for raw in accepted_rows:
                row = dict(raw)
                receiver = row.get("to_operator_id")
                originator = row.get("originator_id")
                when = row.get("accepted_at")
                evt_source_id = row.get("accepted_event_id") or row["id"]
                evt_source_type = "opportunity_handoff_event" if row.get("accepted_event_id") else "opportunity_handoff"
                if receiver in people_set:
                    apply(receiver, when, "handoffs_accepted")
                    add_evidence("handoffs_accepted", {
                        "operator_id": receiver, "occurred_at": when,
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": "Opportunity handoff accepted",
                        "source_type": evt_source_type, "source_id": evt_source_id,
                    })
                if originator in people_set:
                    apply(originator, when, "handoffs_accepted_outcome")
                    add_evidence("handoffs_accepted_outcome", {
                        "operator_id": originator, "occurred_at": when,
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": "Originated handoff accepted by recipient",
                        "source_type": evt_source_type, "source_id": evt_source_id,
                    })
            outcome_origin_expr = "COALESCE(h.previous_responsible_operator_id, h.from_operator_id)"
            outcome_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.lead_id, {outcome_origin_expr} AS originator_id, ev.event_type, ev.created_at
                FROM opportunity_handoff_events ev
                JOIN opportunity_handoffs h ON h.id = ev.handoff_id
                WHERE h.organization_id = $1
                  AND ev.event_type IN ('declined','withdrawn','returned')
                  AND CAST(ev.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(ev.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {handoff_orig_scope}
                """,
                *handoff_scope,
            )
            for raw in outcome_rows:
                row = dict(raw)
                actor = row.get("originator_id")
                metric = f"handoffs_{row['event_type']}"
                if actor in people_set:
                    apply(actor, row.get("created_at"), metric)
                    add_evidence(metric, {
                        "operator_id": actor, "occurred_at": row.get("created_at"),
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": f"Opportunity handoff {row['event_type']}",
                        "source_type": "opportunity_handoff_event", "source_id": row["id"],
                    })

            # Assisted downstream results require temporally valid completed
            # appointments (booked and occurred on/before the downstream milestone)
            # OR an accepted handoff whose acceptance precedes the milestone.
            async def assisted_bookers(lead_cutoffs: dict[str, datetime]) -> dict[str, set[str]]:
                if not lead_cutoffs:
                    return {}
                rows = await self.db.fetch(
                    """
                    SELECT e.lead_id, e.booked_by_operator_id, e.booked_at, e.created_at,
                           e.event_time, e.completed_at, e.status
                    FROM events e
                    WHERE e.organization_id = $1 AND e.deleted_at IS NULL
                      AND LOWER(COALESCE(e.event_purpose,'')) = 'appointment'
                      AND e.status = 'Completed'
                      AND e.lead_id = ANY($2::text[])
                      AND e.booked_by_operator_id IS NOT NULL
                    """,
                    organization_id, list(lead_cutoffs.keys()),
                )
                result: dict[str, set[str]] = {}
                for raw in rows:
                    row = dict(raw)
                    booker = row.get("booked_by_operator_id")
                    if booker not in people_set:
                        continue
                    cutoff = lead_cutoffs[row["lead_id"]]
                    booked_dt = _parse_dt(row.get("booked_at") or row.get("created_at"))
                    occurred_dt = _parse_dt(row.get("completed_at") or row.get("event_time"))
                    if not booked_dt or not occurred_dt:
                        continue
                    if booked_dt > cutoff or occurred_dt > cutoff:
                        continue
                    if ROLE_APPOINTMENT_SETTER not in actor_roles(booker, row.get("booked_at") or row.get("created_at")):
                        continue
                    result.setdefault(row["lead_id"], set()).add(booker)
                handoff_rows = await self.db.fetch(
                    """
                    SELECT h.lead_id,
                           COALESCE(h.previous_responsible_operator_id, h.from_operator_id) AS from_operator_id,
                           h.created_at, h.accepted_at
                    FROM opportunity_handoffs h
                    WHERE h.organization_id = $1
                      AND h.lead_id = ANY($2::text[])
                      AND h.accepted_at IS NOT NULL
                      AND COALESCE(h.previous_responsible_operator_id, h.from_operator_id) = ANY($3::text[])
                    """,
                    organization_id, list(lead_cutoffs.keys()), people_ids,
                )
                for raw in handoff_rows:
                    row = dict(raw)
                    originator = row.get("from_operator_id")
                    cutoff = lead_cutoffs[row["lead_id"]]
                    accepted_dt = _parse_dt(row.get("accepted_at"))
                    created_dt = _parse_dt(row.get("created_at"))
                    if not accepted_dt or not created_dt:
                        continue
                    if accepted_dt > cutoff or created_dt > cutoff:
                        continue
                    # Only accepted handoffs count; role-at-origination evidence
                    # mirrors the setter-role rule used for appointment evidence.
                    if ROLE_APPOINTMENT_SETTER not in actor_roles(originator, row.get("created_at")):
                        continue
                    result.setdefault(row["lead_id"], set()).add(originator)
                return result

            if contract_events_period:
                cutoffs = {
                    ev["lead_id"]: _parse_dt(ev["occurred_at"])
                    for ev in contract_events_period if _parse_dt(ev["occurred_at"])
                }
                bookers_by_lead = await assisted_bookers(cutoffs)
                for lead_id, bookers in bookers_by_lead.items():
                    for booker in bookers:
                        overall[booker]["assisted_contracts_signed"] += 1
                        apply_role(booker, ROLE_APPOINTMENT_SETTER, "assisted_contracts_signed")
                        add_evidence("assisted_contracts_signed", {
                            "operator_id": booker, "occurred_at": cutoffs[lead_id].isoformat(),
                            "entity_type": "lead", "entity_id": lead_id,
                            "label": "Assisted contract from prior appointment/handoff evidence",
                            "source_type": "event", "source_id": lead_id,
                        })

        if "scorecards" in active_sections or "data_quality" in active_sections:
            # ── Deal lifecycle + disposition contributions ─────────────
            # Milestones are resolved from current deal state + performer evidence
            # (not the recorder alone), deduplicated per deal/engagement across
            # corrections, repeated transitions and multiple contributors.
            deal_contrib_scope_sql = ""
            deal_contrib_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                deal_contrib_params.append(people_ids)
                deal_contrib_scope_sql = " AND rc.operator_id = ANY($4::text[])"
            deal_contribs = await self.db.fetch(
                f"""
                SELECT rc.id, rc.lead_id, rc.operator_id, rc.contribution_type,
                       rc.source_type, rc.source_id, rc.occurred_at,
                       rc.attribution_basis, rc.metadata_json
                FROM relationship_contributions rc
                WHERE rc.organization_id = $1
                  AND CAST(rc.occurred_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(rc.occurred_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  AND rc.contribution_type IN (
                      'buyer_engagement','buyer_negotiation','buyer_offer_made',
                      'buyer_engagement_selected','buyer_engagement_lost'
                  )
                  {deal_contrib_scope_sql}
                ORDER BY CAST(rc.occurred_at AS TIMESTAMPTZ) ASC, rc.id ASC
                """,
                *deal_contrib_params,
            )
            seen_contrib: set[tuple[str, str]] = set()
            for raw in deal_contribs:
                row = dict(raw)
                actor = row.get("operator_id")
                key = (row.get("contribution_type") or "", row.get("source_id") or "")
                if key in seen_contrib:
                    continue
                seen_contrib.add(key)
                if actor not in people_set:
                    continue
                ctype = row["contribution_type"]
                at = row.get("occurred_at")
                if ctype == "buyer_engagement":
                    apply(actor, at, "buyer_engagements")
                    add_evidence("buyer_engagements", {
                        "operator_id": actor, "occurred_at": at, "entity_type": "deal",
                        "entity_id": row.get("lead_id"),
                        "label": "Buyer engagement recorded",
                        "source_type": row.get("source_type"), "source_id": row.get("source_id"),
                        "basis": row.get("attribution_basis"),
                    })
                elif ctype == "buyer_offer_made":
                    apply(actor, at, "buyer_offers_made")
                    add_evidence("buyer_offers_made", {
                        "operator_id": actor, "occurred_at": at, "entity_type": "deal",
                        "entity_id": row.get("lead_id"),
                        "label": "Buyer offer/negotiation recorded",
                        "source_type": row.get("source_type"), "source_id": row.get("source_id"),
                        "basis": row.get("attribution_basis"),
                    })

            deal_scope_sql = ""
            deal_params: list[Any] = [organization_id]
            if not whole_org:
                deal_params.append(people_ids)
                deal_scope_sql = """
                  AND (
                    d.closing_coordinator_operator_id = ANY($2::text[])
                    OR EXISTS (
                      SELECT 1 FROM deal_events de
                      WHERE de.deal_id = d.id
                        AND de.event_type IN ('assignment_signed','closed','fell_through')
                        AND COALESCE(de.performed_by_operator_id, de.actor_operator_id) = ANY($2::text[])
                    )
                    OR EXISTS (
                      SELECT 1 FROM relationship_contributions rc
                      WHERE rc.lead_id = d.lead_id
                        AND rc.organization_id = d.organization_id
                        AND rc.contribution_type IN ('assignment_secured','deal_closed','deal_fell_through','closing_coordinated')
                        AND rc.operator_id = ANY($2::text[])
                    )
                  )"""
            all_deals_rows = await self.db.fetch(
                f"""
                SELECT d.id, d.lead_id, d.organization_id, d.transaction_type, d.stage,
                       d.assignment_buyer_id, d.acquisition_purchase_price_cents,
                       d.buyer_assignment_price_cents, d.expected_assignment_fee_cents,
                       d.actual_assignment_fee_cents, d.actual_assignment_costs_cents,
                       d.assignment_signed_at, d.closed_at, d.fell_through_at,
                       d.fell_through_reason,
                       d.closing_coordinator_operator_id, d.closing_target_date,
                       l.offer_price, l.contract_signed_at
                FROM deals d
                JOIN leads l ON l.id = d.lead_id
                WHERE d.organization_id = $1
                  {deal_scope_sql}
                """
                ,
                *deal_params,
            )
            all_deals = [dict(r) for r in all_deals_rows]
            deal_ids = [d["id"] for d in all_deals]
            closing_coord_map: dict[str, str] = {}
            if deal_ids:
                cc_rows = await self.db.fetch(
                    """
                    SELECT DISTINCT ON (entity_id) entity_id, operator_id
                    FROM relationship_contributions
                    WHERE organization_id = $1 AND entity_type = 'deal'
                      AND contribution_type = 'closing_coordinated'
                      AND entity_id = ANY($2::text[])
                    ORDER BY entity_id, CAST(occurred_at AS TIMESTAMPTZ) DESC, created_at DESC
                    """,
                    organization_id, deal_ids,
                )
                for row in cc_rows:
                    if row.get("operator_id"):
                        closing_coord_map[row["entity_id"]] = row["operator_id"]
            deal_lead_ids = sorted({d["lead_id"] for d in all_deals if d.get("lead_id")})
            deals_by_lead = {d["lead_id"]: d for d in all_deals}
            deals_by_id = {d["id"]: d for d in all_deals}

            # Current milestone performer evidence from audited deal events.
            if deal_ids:
                deal_event_rows = await self.db.fetch(
                    """
                    SELECT de.deal_id, de.lead_id, de.event_type, de.occurred_at,
                           COALESCE(de.performed_by_operator_id, de.actor_operator_id) AS performer_id,
                           de.actor_operator_id
                    FROM deal_events de
                    JOIN deals d ON d.id = de.deal_id
                    WHERE d.organization_id = $1
                      AND de.deal_id = ANY($2::text[])
                      AND de.event_type IN ('assignment_signed','closed','fell_through')
                    ORDER BY CAST(de.occurred_at AS TIMESTAMPTZ) ASC, de.created_at ASC
                    """,
                    organization_id,
                    deal_ids,
                )
            else:
                deal_event_rows = []
            assignment_events: dict[str, list[dict[str, Any]]] = {}
            closed_events: dict[str, list[dict[str, Any]]] = {}
            fell_events: dict[str, list[dict[str, Any]]] = {}
            for raw in deal_event_rows:
                ev = dict(raw)
                if not ev.get("performer_id"):
                    continue
                if ev["event_type"] == "assignment_signed":
                    assignment_events.setdefault(ev["lead_id"], []).append(ev)
                elif ev["event_type"] == "closed":
                    closed_events.setdefault(ev["lead_id"], []).append(ev)
                elif ev["event_type"] == "fell_through":
                    fell_events.setdefault(ev["lead_id"], []).append(ev)
            # Fallback evidence for legacy rows created before performed_by existed.
            if deal_lead_ids:
                fallback_contrib_rows = await self.db.fetch(
                    """
                    SELECT lead_id, operator_id, contribution_type, occurred_at
                    FROM relationship_contributions
                    WHERE organization_id = $1
                      AND lead_id = ANY($2::text[])
                      AND contribution_type IN ('assignment_secured','deal_closed','deal_fell_through')
                    ORDER BY CAST(occurred_at AS TIMESTAMPTZ) ASC
                    """,
                    organization_id,
                    deal_lead_ids,
                )
            else:
                fallback_contrib_rows = []
            fallback_assignment: dict[str, list[dict[str, Any]]] = {}
            fallback_closed: dict[str, list[dict[str, Any]]] = {}
            fallback_fell: dict[str, list[dict[str, Any]]] = {}
            for raw in fallback_contrib_rows:
                fc = dict(raw)
                if not fc.get("lead_id") or not fc.get("operator_id"):
                    continue
                if fc["contribution_type"] == "assignment_secured":
                    fallback_assignment.setdefault(fc["lead_id"], []).append(fc)
                elif fc["contribution_type"] == "deal_closed":
                    fallback_closed.setdefault(fc["lead_id"], []).append(fc)
                else:
                    fallback_fell.setdefault(fc["lead_id"], []).append(fc)

            def _events_up_to(events: list[dict[str, Any]], cutoff: Optional[datetime]) -> set[str]:
                if not events:
                    return set()
                parsed: list[tuple[dict[str, Any], datetime]] = []
                for event in events:
                    occurred = _parse_dt(event.get("occurred_at"))
                    if not occurred:
                        continue
                    if cutoff is not None and occurred > cutoff:
                        continue
                    parsed.append((event, occurred))
                if not parsed:
                    return set()
                latest = max(occurred for _, occurred in parsed)
                return {
                    str(event.get("performer_id") or event.get("operator_id"))
                    for event, occurred in parsed
                    if occurred == latest
                    and (event.get("performer_id") or event.get("operator_id"))
                }

            def assignment_credit_actors(lead_id: str, deal: Optional[dict[str, Any]]) -> set[str]:
                cutoff = _parse_dt((deal or {}).get("assignment_signed_at")) if deal else None
                events = assignment_events.get(lead_id, [])
                actors = _events_up_to(events, cutoff) if cutoff else _events_up_to(events, None)
                if actors:
                    return actors
                f_events = fallback_assignment.get(lead_id, [])
                return _events_up_to(f_events, cutoff) if cutoff else _events_up_to(f_events, None)

            def disposition_credit_actors(lead_id: str, deal: Optional[dict[str, Any]]) -> set[str]:
                actors = assignment_credit_actors(lead_id, deal)
                if actors:
                    return actors
                cutoff = _parse_dt((deal or {}).get("closed_at")) if deal else None
                events = closed_events.get(lead_id, [])
                actors = _events_up_to(events, cutoff) if cutoff else _events_up_to(events, None)
                if actors:
                    return actors
                f_events = fallback_closed.get(lead_id, [])
                return _events_up_to(f_events, cutoff) if cutoff else _events_up_to(f_events, None)

            if deal_ids:
                receipt_rows = await self.db.fetch(
                    """
                    SELECT r.id, r.deal_id, r.lead_id, r.amount_cents, r.received_at
                    FROM deal_receipts r
                    JOIN deals d ON d.id = r.deal_id
                    WHERE d.organization_id = $1
                      AND r.deal_id = ANY($2::text[])
                      AND r.status = 'active'
                    ORDER BY CAST(r.received_at AS TIMESTAMPTZ) ASC
                    """,
                    organization_id,
                    deal_ids,
                )
            else:
                receipt_rows = []
            all_receipts = [dict(r) for r in receipt_rows]
            receipts_by_deal: dict[str, list[dict[str, Any]]] = {}
            for receipt in all_receipts:
                receipts_by_deal.setdefault(receipt["deal_id"], []).append(receipt)

            dedup_counts = {
                "assignments_secured": 0,
                "deals_closed": 0,
                "deal_fell_through": 0,
                "closings_coordinated": 0,
                "on_time_closings": 0,
                "late_closings": 0,
                "unknown_target_closings": 0,
                "buyer_assignment_price_cents": 0,
                "expected_assignment_fee_cents": 0,
                "actual_assignment_fee_cents": 0,
                "funds_received_cents": 0,
                "outstanding_receivables_cents": 0,
                "deal_gross_profit_cents": 0,
                "days_contract_to_assignment_sum": 0,
                "days_contract_to_assignment_count": 0,
                "days_contract_to_close_sum": 0,
                "days_contract_to_close_count": 0,
                "buyer_engagements": 0,
                "buyer_offers_made": 0,
                "actual_fee_known_count": 0,
                "actual_fee_unknown_count": 0,
                "gross_profit_known_count": 0,
                "gross_profit_unknown_count": 0,
                "outstanding_known_count": 0,
                "outstanding_unknown_count": 0,
                "funds_received_known_count": 0,
                "funds_receipts_unknown_deals": 0,
                "deals_missing_financials": 0,
            }
            dedup_engagements = {
                row.get("source_id") for row in deal_contribs
                if row.get("contribution_type") == "buyer_engagement"
                and (whole_org or row.get("operator_id") in people_set)
            }
            dedup_offers = {
                row.get("source_id") for row in deal_contribs
                if row.get("contribution_type") == "buyer_offer_made"
                and (whole_org or row.get("operator_id") in people_set)
            }
            dedup_counts["buyer_engagements"] = len(dedup_engagements)
            dedup_counts["buyer_offers_made"] = len(dedup_offers)

            assigned_cutoffs: dict[str, datetime] = {}
            period_end_dt = end
            for deal in all_deals:
                lead_id = deal["lead_id"]
                if (
                    deal.get("assignment_signed_at")
                    and deal.get("transaction_type", "assignment") in ASSIGNMENT_DEAL_TYPES
                    and _in_range(deal.get("assignment_signed_at"), start, end)
                ):
                    signed_at = deal["assignment_signed_at"]
                    signed_dt = _parse_dt(signed_at)
                    assigned_cutoffs[lead_id] = signed_dt
                    actors = assignment_credit_actors(lead_id, deal)
                    visible_actors = actors & people_set
                    if visible_actors:
                        for actor in visible_actors:
                            apply(actor, signed_at, "assignments_secured")
                            if deal.get("buyer_assignment_price_cents") is not None:
                                apply(actor, signed_at, "buyer_assignment_price_cents", int(deal["buyer_assignment_price_cents"]))
                            if deal.get("expected_assignment_fee_cents") is not None:
                                apply(actor, signed_at, "expected_assignment_fee_cents", int(deal["expected_assignment_fee_cents"]))
                            days = _days_between(deal.get("contract_signed_at"), signed_at)
                            if days is not None:
                                apply(actor, signed_at, "days_contract_to_assignment_sum", int(round(days * 100)))
                                apply(actor, signed_at, "days_contract_to_assignment_count")
                            add_evidence("assignments_secured", {
                                "operator_id": actor, "occurred_at": signed_at,
                                "entity_type": "deal", "entity_id": lead_id,
                                "label": "Assignment agreement signed",
                                "source_type": "deal", "source_id": deal["id"],
                            })
                    if visible_actors or whole_org:
                        dedup_counts["assignments_secured"] += 1
                        if deal.get("buyer_assignment_price_cents") is not None:
                            dedup_counts["buyer_assignment_price_cents"] += int(deal["buyer_assignment_price_cents"])
                        if deal.get("expected_assignment_fee_cents") is not None:
                            dedup_counts["expected_assignment_fee_cents"] += int(deal["expected_assignment_fee_cents"])
                        days = _days_between(deal.get("contract_signed_at"), signed_at)
                        if days is not None:
                            dedup_counts["days_contract_to_assignment_sum"] += int(round(days * 100))
                            dedup_counts["days_contract_to_assignment_count"] += 1

                if deal.get("closed_at") and _in_range(deal.get("closed_at"), start, end):
                    closed_at = deal["closed_at"]
                    closed_dt = _parse_dt(closed_at)
                    actors = disposition_credit_actors(lead_id, deal)
                    visible_actors = actors & people_set
                    coordinator = (
                        deal.get("closing_coordinator_operator_id")
                        or closing_coord_map.get(deal["id"])
                    )
                    days_contract_to_close = _days_between(deal.get("contract_signed_at"), closed_at)
                    actual_fee = deal.get("actual_assignment_fee_cents")
                    costs = deal.get("actual_assignment_costs_cents")
                    gross = int(actual_fee) - int(costs) if actual_fee is not None and costs is not None else None
                    closed_receipts = [
                        r for r in receipts_by_deal.get(deal["id"], [])
                        if _parse_dt(r.get("received_at")) and _parse_dt(r.get("received_at")) <= closed_dt
                    ]
                    missing_financials = (
                        actual_fee is None
                        or costs is None
                        or not receipts_by_deal.get(deal["id"])
                    )
                    if missing_financials and visible_actors:
                        for actor in visible_actors:
                            apply(actor, closed_at, "deals_missing_financials")
                            add_evidence("deals_missing_financials", {
                                "operator_id": actor, "occurred_at": closed_at,
                                "entity_type": "deal", "entity_id": lead_id,
                                "label": "Closed deal missing actual fee, costs, or receipts",
                                "source_type": "deal", "source_id": deal["id"],
                            })
                    if missing_financials and (visible_actors or whole_org):
                        dedup_counts["deals_missing_financials"] += 1
                    # Records/evidence for the closing (no financial duplication
                    # across repeated submissions/corrections).
                    if visible_actors:
                        for actor in visible_actors:
                            apply(actor, closed_at, "deals_closed")
                            if actual_fee is not None:
                                apply(actor, closed_at, "actual_assignment_fee_cents", int(actual_fee))
                                apply(actor, closed_at, "actual_fee_known_count")
                            else:
                                apply(actor, closed_at, "actual_fee_unknown_count")
                            if gross is not None:
                                apply(actor, closed_at, "deal_gross_profit_cents", gross)
                                apply(actor, closed_at, "gross_profit_known_count")
                            else:
                                apply(actor, closed_at, "gross_profit_unknown_count")
                            if days_contract_to_close is not None:
                                apply(actor, closed_at, "days_contract_to_close_sum", int(round(days_contract_to_close * 100)))
                                apply(actor, closed_at, "days_contract_to_close_count")
                            add_evidence("deals_closed", {
                                "operator_id": actor, "occurred_at": closed_at,
                                "entity_type": "deal", "entity_id": lead_id,
                                "label": "Closing completed",
                                "source_type": "deal", "source_id": deal["id"],
                            })
                    if visible_actors or whole_org:
                        dedup_counts["deals_closed"] += 1
                        if actual_fee is not None:
                            dedup_counts["actual_assignment_fee_cents"] += int(actual_fee)
                            dedup_counts["actual_fee_known_count"] += 1
                        else:
                            dedup_counts["actual_fee_unknown_count"] += 1
                        if gross is not None:
                            dedup_counts["deal_gross_profit_cents"] += gross
                            dedup_counts["gross_profit_known_count"] += 1
                        else:
                            dedup_counts["gross_profit_unknown_count"] += 1
                        if not closed_receipts:
                            dedup_counts["funds_receipts_unknown_deals"] += 1
                    coordinator_visible = bool(coordinator and coordinator in people_set)
                    if days_contract_to_close is not None and (
                        visible_actors or coordinator_visible or whole_org
                    ):
                        dedup_counts["days_contract_to_close_sum"] += int(round(days_contract_to_close * 100))
                        dedup_counts["days_contract_to_close_count"] += 1
                    # Transaction coordinator closing coordination (current deal
                    # state, deduped per deal; coordinator timing is distinct from
                    # disposition credit but counted once in company totals).
                    if coordinator_visible:
                        apply(coordinator, closed_at, "closings_coordinated")
                        if days_contract_to_close is not None and coordinator not in visible_actors:
                            apply(coordinator, closed_at, "days_contract_to_close_sum", int(round(days_contract_to_close * 100)))
                            apply(coordinator, closed_at, "days_contract_to_close_count")
                        dedup_counts["closings_coordinated"] += 1
                        target = deal.get("closing_target_date")
                        timely: Optional[bool] = None
                        if target and closed_dt:
                            try:
                                timely = date.fromisoformat(str(target)[:10]).isoformat() >= closed_dt.date().isoformat()
                            except ValueError:
                                timely = None
                        if timely is True:
                            apply(coordinator, closed_at, "on_time_closings")
                            dedup_counts["on_time_closings"] += 1
                        elif timely is False:
                            apply(coordinator, closed_at, "late_closings")
                            dedup_counts["late_closings"] += 1
                        else:
                            apply(coordinator, closed_at, "unknown_target_closings")
                            dedup_counts["unknown_target_closings"] += 1
                        add_evidence("closings_coordinated", {
                            "operator_id": coordinator, "occurred_at": closed_at,
                            "entity_type": "deal", "entity_id": lead_id,
                            "label": (
                                "Closing coordinated (on time)" if timely is True
                                else "Closing coordinated (late)" if timely is False
                                else "Closing coordinated (unknown target)"
                            ),
                            "source_type": "deal", "source_id": deal["id"],
                        })

                # Fell-through deals: only the current canonical fell_through
                # deal milestone in the period counts (reopened/corrected deals
                # no longer fell through). Buyer pursuit rejection is never
                # treated as deal fell-through.
                if (
                    deal.get("stage") == "fell_through"
                    and deal.get("fell_through_at")
                    and _in_range(deal.get("fell_through_at"), start, end)
                ):
                    fell_at = deal["fell_through_at"]
                    fell_dt = _parse_dt(fell_at)
                    actors = assignment_credit_actors(lead_id, deal) or set()
                    if not actors:
                        actors = _events_up_to(fell_events.get(lead_id, []), fell_dt) if fell_dt else _events_up_to(fell_events.get(lead_id, []), None)
                    if not actors:
                        actors = _events_up_to(fallback_fell.get(lead_id, []), fell_dt) if fell_dt else _events_up_to(fallback_fell.get(lead_id, []), None)
                    visible_actors = actors & people_set
                    if visible_actors:
                        for actor in visible_actors:
                            apply(actor, fell_at, "deal_fell_through")
                            add_evidence("deal_fell_through", {
                                "operator_id": actor, "occurred_at": fell_at,
                                "entity_type": "deal", "entity_id": lead_id,
                                "label": f"Deal fell through: {deal.get('fell_through_reason') or 'recorded'}",
                                "source_type": "deal", "source_id": deal["id"],
                            })
                    if visible_actors or whole_org:
                        dedup_counts["deal_fell_through"] += 1

            # Actual receipts are reported by receipt date, separate from closing
            # and assignment execution. Multiple partial receipts sum without
            # duplicating; corrections/voids are reflected in the active ledger.
            for receipt in all_receipts:
                received_at = receipt.get("received_at")
                if not _in_range(received_at, start, end):
                    continue
                deal = deals_by_id.get(receipt["deal_id"])
                lead_id = receipt["lead_id"]
                credited = disposition_credit_actors(lead_id, deal)
                visible_actors = credited & people_set
                amount = int(receipt.get("amount_cents") or 0)
                if visible_actors:
                    for actor in visible_actors:
                        apply(actor, received_at, "funds_received_cents", amount)
                        apply(actor, received_at, "funds_received_known_count")
                        add_evidence("funds_received_cents", {
                            "operator_id": actor, "occurred_at": received_at,
                            "entity_type": "deal", "entity_id": lead_id,
                            "label": f"Receipt recorded: {amount / 100:.2f}",
                            "source_type": "deal_receipt", "source_id": receipt["id"],
                        })
                if visible_actors or whole_org:
                    dedup_counts["funds_received_cents"] += amount
                    dedup_counts["funds_received_known_count"] += 1

            # Outstanding receivables snapshot as of period end for deals closed on
            # or before period end (actual fee minus active receipts received by
            # period end). Unknown actual fee stays unknown.
            for deal in all_deals:
                closed_at = deal.get("closed_at")
                if not closed_at:
                    continue
                closed_dt = _parse_dt(closed_at)
                if not closed_dt or closed_dt >= period_end_dt:
                    continue
                actors = disposition_credit_actors(deal["lead_id"], deal)
                visible_actors = actors & people_set
                actual_fee = deal.get("actual_assignment_fee_cents")
                if actual_fee is None:
                    if visible_actors:
                        for actor in visible_actors:
                            apply(actor, end.isoformat(), "outstanding_unknown_count")
                    if visible_actors or whole_org:
                        dedup_counts["outstanding_unknown_count"] += 1
                    continue
                receipts_to_end = sum(
                    int(r.get("amount_cents") or 0)
                    for r in receipts_by_deal.get(deal["id"], [])
                    if _parse_dt(r.get("received_at"))
                    and _parse_dt(r.get("received_at")) < period_end_dt
                )
                outstanding = int(actual_fee) - receipts_to_end
                if visible_actors:
                    for actor in visible_actors:
                        apply(actor, end.isoformat(), "outstanding_receivables_cents", outstanding)
                        apply(actor, end.isoformat(), "outstanding_known_count")
                if visible_actors or whole_org:
                    dedup_counts["outstanding_receivables_cents"] += outstanding
                    dedup_counts["outstanding_known_count"] += 1

            if assigned_cutoffs and assisted_bookers is not None:
                bookers_by_lead = await assisted_bookers(assigned_cutoffs)
                for lead_id, bookers in bookers_by_lead.items():
                    for booker in bookers:
                        overall[booker]["assisted_assignments_secured"] += 1
                        apply_role(booker, ROLE_APPOINTMENT_SETTER, "assisted_assignments_secured")
                        add_evidence("assisted_assignments_secured", {
                            "operator_id": booker, "occurred_at": assigned_cutoffs[lead_id].isoformat(),
                            "entity_type": "lead", "entity_id": lead_id,
                            "label": "Assisted assignment from prior appointment/handoff evidence",
                            "source_type": "event", "source_id": lead_id,
                        })

        if "scorecards" in active_sections:
            # Buyer qualifications from qualification history
            qual_scope_sql = ""
            qual_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                qual_params.append(people_ids)
                qual_scope_sql = " AND h.actor_operator_id = ANY($4::text[])"
            qual_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.buyer_id, h.actor_operator_id, h.action,
                       h.changes, h.summary, h.created_at
                FROM buyer_qualification_history h
                WHERE h.organization_id = $1
                  AND h.actor_operator_id IS NOT NULL
                  AND h.action = 'qualification_updated'
                  AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {qual_scope_sql}
                ORDER BY h.created_at ASC
                """,
                *qual_params,
            )
            seen_qual: set[tuple[str, str]] = set()
            for raw in qual_rows:
                row = dict(raw)
                actor = row.get("actor_operator_id")
                if actor not in people_set:
                    continue
                try:
                    changes = json.loads(row.get("changes") or "{}")
                except (TypeError, ValueError):
                    changes = {}
                qualified = False
                if isinstance(changes, dict):
                    if "qualified_at" in changes and changes.get("qualified_at"):
                        qualified = True
                    qstatus = str(changes.get("qualification_status") or "").lower()
                    if qstatus in ("qualified", "verified", "approved"):
                        qualified = True
                    if "purchasing_availability" in changes:
                        qualified = True
                if not qualified:
                    continue
                key = (row["buyer_id"], actor)
                if key in seen_qual:
                    continue
                seen_qual.add(key)
                apply(actor, row.get("created_at"), "buyer_qualifications")
                add_evidence("buyer_qualifications", {
                    "operator_id": actor, "occurred_at": row.get("created_at"),
                    "entity_type": "buyer", "entity_id": row["buyer_id"],
                    "label": "Buyer qualification updated",
                    "source_type": "buyer_qualification_history", "source_id": row["id"],
                })

        if "scorecards" in active_sections:
            # Email replies
            reply_scope_sql = ""
            reply_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                reply_params.append(people_ids)
                reply_scope_sql = " AND recorded_by_operator_id = ANY($4::text[])"
            reply_rows = await self.db.fetch(
                f"""
                SELECT id, deal_id, lead_id, buyer_id, from_email, subject,
                       received_at, recorded_by_operator_id
                FROM email_reply_events
                WHERE organization_id = $1
                  AND recorded_by_operator_id IS NOT NULL
                  AND CAST(received_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(received_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {reply_scope_sql}
                """,
                *reply_params,
            )
            for raw in reply_rows:
                row = dict(raw)
                actor = row.get("recorded_by_operator_id")
                if actor in people_set:
                    apply(actor, row.get("received_at"), "email_replies")
                    add_evidence("email_replies", {
                        "operator_id": actor, "occurred_at": row.get("received_at"),
                        "entity_type": "buyer", "entity_id": row.get("buyer_id") or row.get("lead_id"),
                        "label": f"Email reply: {row.get('subject') or row.get('from_email') or 'buyer'}",
                        "source_type": "email_reply", "source_id": row["id"],
                    })

        if "scorecards" in active_sections or "relationships" in active_sections or "workload" in active_sections:
            # ── Relationship development ───────────────────────────────
            rel_scope_sql = ""
            rel_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                rel_params.append(people_ids)
                rel_scope_sql = " AND h.changed_by_operator_id = ANY($4::text[])"
            rel_rows = await self.db.fetch(
                f"""
                SELECT h.id, h.entity_type, h.entity_id, h.previous_status,
                       h.new_status, h.changed_by_operator_id, h.created_at,
                       EXISTS (
                           SELECT 1 FROM relationship_status_history ph
                           WHERE ph.entity_type = h.entity_type
                             AND ph.entity_id = h.entity_id
                             AND ph.new_status IN ('Nurture','Active')
                             AND CAST(ph.created_at AS TIMESTAMPTZ) < CAST(h.created_at AS TIMESTAMPTZ)
                       ) AS had_prior_established
                FROM relationship_status_history h
                WHERE h.organization_id = $1
                  AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {rel_scope_sql}
                ORDER BY h.created_at ASC
                """,
                *rel_params,
            )
            for raw in rel_rows:
                row = dict(raw)
                actor = row.get("changed_by_operator_id")
                if actor not in people_set:
                    continue
                prev = str(row.get("previous_status") or "").strip()
                new = str(row.get("new_status") or "").strip()
                if not new or prev.lower() == new.lower():
                    continue
                if new in ("Nurture", "Active"):
                    if prev == "Dormant":
                        apply(actor, row.get("created_at"), "relationships_reactivated")
                        add_evidence("relationships_reactivated", {
                            "operator_id": actor, "occurred_at": row.get("created_at"),
                            "entity_type": row["entity_type"], "entity_id": row["entity_id"],
                            "label": f"Relationship reactivated ({prev} -> {new})",
                            "source_type": "relationship_status_history", "source_id": row["id"],
                        })
                    elif prev == "Nurture" and new == "Active":
                        apply(actor, row.get("created_at"), "relationships_progressed")
                        add_evidence("relationships_progressed", {
                            "operator_id": actor, "occurred_at": row.get("created_at"),
                            "entity_type": row["entity_type"], "entity_id": row["entity_id"],
                            "label": "Relationship progressed Nurture -> Active",
                            "source_type": "relationship_status_history", "source_id": row["id"],
                        })
                    elif prev in ("", "Cold", "Disqualified") and not row.get("had_prior_established"):
                        apply(actor, row.get("created_at"), "relationships_established_new")
                        add_evidence("relationships_established_new", {
                            "operator_id": actor, "occurred_at": row.get("created_at"),
                            "entity_type": row["entity_type"], "entity_id": row["entity_id"],
                            "label": f"Relationship established ({prev or 'New'} -> {new})",
                            "source_type": "relationship_status_history", "source_id": row["id"],
                        })

            # Current relationship maintenance is canonical Phase 5 operational
            # owner context: overdue/on-track counts derive from the same
            # check-in eligibility/suppression rules as My Work and timelines.
            from commitments.service import collect_relationship_checkins_status_bulk

            maintenance_rows = await collect_relationship_checkins_status_bulk(
                self.db,
                organization_id=organization_id,
                operator_ids=people_ids,
                now=now,
            ) if people_ids else []
            for row in maintenance_rows:
                owner = row.get("owner_id")
                if owner not in people_set:
                    continue
                if row.get("overdue"):
                    apply(owner, now.isoformat(), "overdue_relationship_maintenance")
                    apply(owner, now.isoformat(), "relationships_on_track_or_overdue")
                    add_evidence("overdue_relationship_maintenance", {
                        "operator_id": owner,
                        "occurred_at": row.get("due_at"),
                        "entity_type": row.get("entity_type"),
                        "entity_id": row.get("entity_id"),
                        "label": "Relationship check-in overdue",
                        "source_type": "relationship_checkin",
                        "source_id": row.get("entity_id"),
                    })
                elif row.get("on_track"):
                    apply(owner, now.isoformat(), "relationships_on_track")
                    apply(owner, now.isoformat(), "relationships_on_track_or_overdue")
            rel_owner_rows = await self.db.fetch(
                """
                SELECT 'agent' AS entity_type, a.id, a.owner_operator_id AS owner_id,
                       a.last_meaningful_interaction_at
                FROM agents a
                WHERE a.organization_id = $1 AND a.deleted_at IS NULL
                  AND a.owner_operator_id = ANY($2::text[])
                  AND a.connection_status IN ('Nurture','Active')
                UNION ALL
                SELECT 'buyer' AS entity_type, b.id, b.assigned_representative_id AS owner_id,
                       b.last_meaningful_interaction_at
                FROM buyers b
                WHERE b.organization_id = $1 AND b.deleted_at IS NULL
                  AND b.assigned_representative_id = ANY($2::text[])
                  AND b.relationship_status IN ('Nurture','Active')
                """,
                organization_id, people_ids,
            ) if people_ids else []
            recent_cutoff = now - timedelta(days=30)
            for raw in rel_owner_rows:
                row = dict(raw)
                owner = row.get("owner_id")
                if owner not in people_set:
                    continue
                last_mi = _parse_dt(row.get("last_meaningful_interaction_at"))
                if last_mi and last_mi >= recent_cutoff:
                    apply(owner, now.isoformat(), "relationships_recent_meaningful")

        if "scorecards" in active_sections:
            # ── Marketing / distribution / automated delivery ─────────
            marketing_scope_sql = ""
            marketing_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                marketing_params.extend([people_ids, scope_usernames])
                marketing_scope_sql = """
                  AND (created_by = ANY($4::text[])
                       OR LOWER(BTRIM(COALESCE(created_by, ''))) = ANY($5::text[]))"""
            blast_scope_sql = ""
            blast_params: list[Any] = [organization_id, period.start, period.end]
            if not whole_org:
                blast_params.extend([people_ids, scope_usernames])
                blast_scope_sql = """
                  AND (bq.approved_by = ANY($4::text[])
                       OR LOWER(BTRIM(COALESCE(bq.approved_by, ''))) = ANY($5::text[]))"""
            marketing_rows = await self.db.fetch(
                f"""
                SELECT id, created_by, created_at, kind AS entry_type
                FROM marketing_entries
                WHERE organization_id = $1
                  AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {marketing_scope_sql}
                """,
                *marketing_params,
            )
            username_to_ids = {p.get("username", "").lower(): p["id"] for p in people if p.get("username")}
            for raw in marketing_rows:
                row = dict(raw)
                actor = username_to_id_for(row.get("created_by"), username_to_ids, people_set, username_map)
                if actor:
                    apply(actor, row.get("created_at"), "marketing_drafts_created")
                    add_evidence("marketing_drafts_created", {
                        "operator_id": actor, "occurred_at": row.get("created_at"),
                        "entity_type": "marketing", "entity_id": row["id"],
                        "label": "Marketing entry created",
                        "source_type": "marketing_entry", "source_id": row["id"],
                    })

            dist_rows = await self.db.fetch(
                f"""
                SELECT id, lead_id, created_by, created_at
                FROM buyer_distributions
                WHERE organization_id = $1
                  AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {marketing_scope_sql}
                """,
                *marketing_params,
            )
            for raw in dist_rows:
                row = dict(raw)
                actor = username_to_id_for(row.get("created_by"), username_to_ids, people_set, username_map)
                if actor:
                    apply(actor, row.get("created_at"), "distributions_created")
                    add_evidence("distributions_created", {
                        "operator_id": actor, "occurred_at": row.get("created_at"),
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": "Buyer distribution created",
                        "source_type": "buyer_distribution", "source_id": row["id"],
                    })

            blast_rows = await self.db.fetch(
                f"""
                SELECT bq.id, bq.lead_id, bq.approved_by, bq.approved_at,
                       bq.status, bq.recipient_count, bq.sent_count,
                       bq.suppressed_count, bq.failed_count
                FROM blast_queue bq
                WHERE bq.organization_id = $1
                  AND bq.approved_by IS NOT NULL
                  AND bq.approved_at IS NOT NULL
                  AND CAST(bq.approved_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(bq.approved_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                  {blast_scope_sql}
                """,
                *blast_params,
            )
            for raw in blast_rows:
                row = dict(raw)
                actor = username_to_id_for(row.get("approved_by"), username_to_ids, people_set, username_map)
                if actor:
                    apply(actor, row.get("approved_at"), "marketing_approvals")
                    add_evidence("marketing_approvals", {
                        "operator_id": actor, "occurred_at": row.get("approved_at"),
                        "entity_type": "lead", "entity_id": row.get("lead_id"),
                        "label": "Buyer blast approved",
                        "source_type": "blast_queue", "source_id": row["id"],
                    })

            # Automated email delivery is org-level campaign operations, not
            # employee credit. Only organization-wide admin aggregates may include
            # these counts; personal/team aggregates must not leak them.
            scope_ops_counts: dict[str, int] = {}
            if whole_org:
                delivery_metrics = await self.db.fetchrow(
                """
                SELECT
                  (SELECT COUNT(*) FROM marketing_sends
                   WHERE organization_id = $1 AND status = 'sent'
                     AND CAST(COALESCE(sent_at, created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(sent_at, created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS marketing_sent,
                  (SELECT COUNT(*) FROM marketing_sends
                   WHERE organization_id = $1 AND status = 'failed'
                     AND CAST(COALESCE(sent_at, created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(sent_at, created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS marketing_failed,
                  (SELECT COUNT(*) FROM marketing_sends
                   WHERE organization_id = $1 AND status = 'skipped'
                     AND CAST(COALESCE(suppressed_at, created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(suppressed_at, created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS marketing_suppressed,
                  (SELECT COUNT(*) FROM blast_recipients br
                   JOIN blast_queue bq ON bq.id = br.blast_id
                   WHERE bq.organization_id = $1 AND br.status = 'sent'
                     AND CAST(COALESCE(br.sent_at, bq.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(br.sent_at, bq.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS blast_sent,
                  (SELECT COUNT(*) FROM blast_recipients br
                   JOIN blast_queue bq ON bq.id = br.blast_id
                   WHERE bq.organization_id = $1 AND br.status = 'failed'
                     AND CAST(COALESCE(br.sent_at, bq.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(br.sent_at, bq.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS blast_failed,
                  (SELECT COUNT(*) FROM blast_recipients br
                   JOIN blast_queue bq ON bq.id = br.blast_id
                   WHERE bq.organization_id = $1 AND br.status IN ('suppressed','skipped')
                     AND CAST(COALESCE(br.suppressed_at, br.sent_at, bq.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                     AND CAST(COALESCE(br.suppressed_at, br.sent_at, bq.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS blast_suppressed
                """,
                organization_id, period.start, period.end,
            )
                delivery = dict(delivery_metrics) if delivery_metrics else {}
                scope_ops_counts = {
                    "automated_emails_sent": int(delivery.get("marketing_sent") or 0) + int(delivery.get("blast_sent") or 0),
                    "email_delivery_failed": int(delivery.get("marketing_failed") or 0) + int(delivery.get("blast_failed") or 0),
                    "email_suppressed": int(delivery.get("marketing_suppressed") or 0) + int(delivery.get("blast_suppressed") or 0),
                }

        if "data_quality" in active_sections:
            # â”€â”€ Data quality: contacts missing source â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
            # Org-wide data-quality inventory counts are only computed for the
            # whole-organization admin aggregate; personal/team scopes must not
            # leak organization totals.
            if whole_org:
                missing_source = await self.db.fetchrow(
                    """
                    SELECT
                      (SELECT COUNT(*) FROM leads c
                       WHERE c.organization_id = $1
                         AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                         AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                         AND COALESCE(c.original_campaign_list_id, '') = ''
                         AND COALESCE(c.acquisition_source, '') = '')
                      + (SELECT COUNT(*) FROM agents c
                         WHERE c.organization_id = $1
                           AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                           AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                           AND COALESCE(c.original_campaign_list_id, '') = ''
                           AND COALESCE(c.acquisition_source, '') = '')
                      + (SELECT COUNT(*) FROM buyers c
                         WHERE c.organization_id = $1
                           AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                           AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                           AND COALESCE(c.original_campaign_list_id, '') = ''
                           AND COALESCE(c.acquisition_source, '') = '') AS count
                    """,
                    organization_id, period.start, period.end,
                )
                unattributed.setdefault("contacts_missing_source", 0)
                unattributed["contacts_missing_source"] += int((missing_source or {}).get("count") or 0)
            else:
                unattributed["contacts_missing_source"] = 0

        if "workload" in active_sections:
            # â”€â”€ Workload health (authoritative Phase 3 services) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
            from inventory.eligibility import (
                restricted_sql,
                worked_sql,
                inventory_state_sql,
                parked_sql,
                ready_core_sql,
                active_hold_sql,
                pending_event_sql,
                manual_call_again_sql,
                buyer_cold_eligible_sql,
                disqualified_condition,
            )
            from work.commitments import collect_commitments_bulk

            workload_counts: dict[str, dict[str, int]] = {oid: _empty_counts() for oid in people_ids}
            try:
                from inventory.eligibility import ENTITY_CONFIG
            except Exception:  # pragma: no cover
                ENTITY_CONFIG = {}

            for domain, table in (("lead", "leads"), ("agent", "agents"), ("buyer", "buyers")):
                owner_col = ENTITY_CONFIG[domain]["owner_col"]
                state_sql = inventory_state_sql(domain, "c")
                assigned_query = f"""
                    SELECT sub.owner_id, sub.state, COUNT(*) AS count
                    FROM (
                        SELECT c.{owner_col} AS owner_id,
                               {state_sql} AS state,
                               c.id AS entity_id
                        FROM {table} c
                        WHERE c.organization_id = $1 AND c.deleted_at IS NULL
                          AND c.{owner_col} = ANY($2::text[])
                    ) sub
                    GROUP BY sub.owner_id, sub.state
                    """
                # The inventory-state predicate is intentionally exhaustive and
                # carries a high planner cost; PostgreSQL's JIT compiler can
                # spend seconds compiling it on larger inventories for a query
                # that executes in tens of milliseconds. Disable JIT for this
                # single read-only statement inside a local transaction.
                assigned_rows = (
                    await self._fetch_without_jit(
                        assigned_query, organization_id, people_ids,
                    )
                    if people_ids else []
                )
                for row in assigned_rows:
                    owner = row.get("owner_id")
                    if owner in workload_counts and str(row.get("state")) in (
                        "assigned_unworked_ready", "assigned_unworked_blocked", "assigned_worked"
                    ):
                        workload_counts[owner]["active_assigned_contacts"] += int(row.get("count") or 0)

                # Unworked overdue allocations (exclude legacy estimated timestamps)
                unworked_rows = await self.db.fetch(
                    f"""
                    SELECT wa.allocated_to_operator_id AS owner_id, wa.allocated_at, c.id AS entity_id
                    FROM work_allocations wa
                    JOIN {table} c ON c.id = wa.entity_id
                    WHERE wa.entity_type = $1 AND wa.state = 'active'
                      AND wa.method <> 'legacy_migration'
                      AND wa.organization_id = $2
                      AND wa.allocated_to_operator_id = ANY($3::text[])
                      AND c.deleted_at IS NULL AND c.organization_id = $2
                      AND c.{owner_col} = wa.allocated_to_operator_id
                      AND CAST(wa.allocated_at AS TIMESTAMPTZ) < CAST($4::text AS TIMESTAMPTZ)
                      AND NOT {worked_sql(domain, 'c')}
                      AND {ready_core_sql(domain, 'c')}
                    """,
                    domain, organization_id, people_ids, unworked_cutoff,
                ) if people_ids else []
                for raw in unworked_rows:
                    row = dict(raw)
                    owner = row.get("owner_id")
                    if owner not in workload_counts:
                        continue
                    workload_counts[owner]["unworked_overdue_count"] += 1
                    age = _business_age_days(row.get("allocated_at"), now)
                    if age is not None:
                        workload_counts[owner]["oldest_unworked_business_days"] = max(
                            workload_counts[owner]["oldest_unworked_business_days"], int(round(age))
                        )
                    add_evidence("unworked_overdue_count", {
                        "operator_id": owner, "occurred_at": row.get("allocated_at"),
                        "entity_type": domain, "entity_id": row.get("entity_id"),
                        "label": f"Allocated {age or 0} days ago without completed first outreach",
                        "source_type": "work_allocation", "source_id": row.get("entity_id"),
                    })

                # Worked contacts needing next action + authoritative commitments
                # Batched set-based: one commitments call and one worked-contact
                # query per domain for all visible employees (no employee loops).
                commitments_by_op = await collect_commitments_bulk(
                    self.db, entity=domain, organization_id=organization_id,
                    operator_ids=people_ids, now=now,
                )
                due_ids_by_op: dict[str, set[str]] = {}
                overdue_ids_by_op: dict[str, set[str]] = {}
                for oid in people_ids:
                    commitments = commitments_by_op.get(oid, {"due": [], "overdue": []})
                    due_ids = {r["entity_id"] for r in commitments.get("due", [])}
                    overdue_rows = commitments.get("overdue", [])
                    overdue_ids = {r["entity_id"] for r in overdue_rows}
                    due_ids_by_op[oid] = due_ids
                    overdue_ids_by_op[oid] = overdue_ids
                    for item in overdue_rows:
                        ctype = str(item.get("commitment_type") or "")
                        if ctype == "parked_follow_up":
                            workload_counts[oid]["parked_due_count"] += 1
                            continue
                        if ctype == "relationship_check_in":
                            # Counted once in canonical overdue_relationship_maintenance
                            # above; contact remains in overdue_ids for workload avoidance.
                            continue
                        workload_counts[oid]["overdue_commitments_total"] += 1
                        if ctype == "text_response":
                            workload_counts[oid]["overdue_sms_responses"] += 1
                        elif ctype.startswith("sms_"):
                            workload_counts[oid]["overdue_sms_commitments"] += 1
                        else:
                            workload_counts[oid]["overdue_events"] += 1
                        add_evidence("overdue_commitments_total", {
                            "operator_id": oid, "occurred_at": item.get("due_at"),
                            "entity_type": domain, "entity_id": item.get("entity_id"),
                            "label": item.get("label") or ctype or "Overdue commitment",
                            "source_type": "commitment", "source_id": item.get("source_id"),
                        })
                buyer_guard = (
                    f" AND NOT {disqualified_condition(domain, 'c')}"
                    f" AND {buyer_cold_eligible_sql('c')}"
                    if domain == "buyer" else ""
                )
                worked_rows = await self.db.fetch(
                    f"""
                    SELECT c.id AS entity_id, c.{owner_col} AS owner_id
                    FROM {table} c
                    JOIN contact_work_state ws
                      ON ws.entity_type = $1 AND ws.entity_id = c.id
                    WHERE c.organization_id = $2 AND c.deleted_at IS NULL
                      AND c.{owner_col} = ANY($3::TEXT[])
                      AND ws.first_outreach_completed_at IS NOT NULL
                      AND ws.last_completed_attempt_at IS NOT NULL
                      AND CAST(ws.last_completed_attempt_at AS TIMESTAMPTZ) < CAST($4::text AS TIMESTAMPTZ)
                      AND ws.parked_at IS NULL
                      AND NOT {restricted_sql(domain, 'c')}
                      AND NOT {parked_sql(domain, 'c')}
                      AND {active_hold_sql(domain, 'c')}
                      AND NOT {pending_event_sql(domain, 'c')}
                      AND NOT {manual_call_again_sql(domain, 'c')}
                      AND NOT {disqualified_condition(domain, 'c')}
                      {buyer_guard}
                    LIMIT 5000
                    """,
                    domain, organization_id, people_ids, decision_cutoff,
                ) if people_ids else []
                for row in worked_rows:
                    oid = row.get("owner_id")
                    eid = row.get("entity_id")
                    if oid not in workload_counts:
                        continue
                    if eid in due_ids_by_op.get(oid, set()) or eid in overdue_ids_by_op.get(oid, set()):
                        continue
                    workload_counts[oid]["worked_needs_decision_count"] += 1
                    add_evidence("worked_needs_decision_count", {
                        "operator_id": oid, "occurred_at": decision_cutoff,
                        "entity_type": domain, "entity_id": eid,
                        "label": "Worked contact with no due or scheduled next action",
                        "source_type": "work_state", "source_id": eid,
                    })

        # ── Phase 5D departmental accountability workload ──────────────
        # Reconciles with canonical commitment/responsibility eligibility:
        # active/org/training-live operators, live department capabilities,
        # non-deleted leads, effective department ownership, and evidence
        # referencing actual supporting deals/tasks/history rows.
        if "workload" in active_sections and people_ids and phase5d_enabled():
            phase5d_now = datetime.now(timezone.utc).isoformat()
            acquisition_owner = acquisition_owner_sql("l", "a")
            task_wl_rows = await self.db.fetch(
                f"""
                WITH task_effective AS (
                  SELECT t.id, t.deal_id, t.lead_id, t.title, t.due_at, t.task_type,
                         COALESCE(
                           t.responsible_operator_id,
                           CASE t.responsible_department
                             WHEN 'acquisitions' THEN {acquisition_owner}
                             ELSE dr.operator_id
                           END
                         ) AS operator_id,
                         t.responsible_department,
                         dr.operator_id AS dept_operator_id,
                         drop.role AS dept_role,
                         drop.can_manage_dispositions AS dept_can_manage_dispositions,
                         drop.can_coordinate_transactions AS dept_can_coordinate,
                         drop.is_active AS dept_active,
                         drop.deleted_at AS dept_deleted_at,
                         drop.organization_id AS dept_org,
                         drop.training_required AS dept_training_required,
                         drop.training_qualified_at AS dept_training_qualified_at,
                         drop.training_requalification_required AS dept_training_requalification_required
                  FROM deal_tasks t
                  JOIN deals d ON d.id = t.deal_id AND d.organization_id = t.organization_id
                  JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                              AND l.deleted_at IS NULL
                  LEFT JOIN deal_responsibilities dr
                    ON dr.deal_id = t.deal_id AND dr.department = t.responsible_department
                  LEFT JOIN operators drop
                    ON drop.id = dr.operator_id
                  WHERE t.organization_id = $1 AND t.status = 'pending'
                    AND t.responsible_operator_id IS NULL
                    AND NOT (
                      t.responsible_department = 'dispositions'
                      AND (dr.operator_id IS NULL
                           OR drop.deleted_at IS NOT NULL OR drop.is_active <> 1
                           OR drop.organization_id <> t.organization_id
                           OR NOT (drop.role = 'admin' OR drop.can_manage_dispositions = 1)
                           OR (drop.role <> 'admin' AND drop.training_required = 1
                               AND (drop.training_qualified_at IS NULL
                                    OR COALESCE(drop.training_requalification_required, 0) = 1)))
                    )
                    AND NOT (
                      t.responsible_department = 'transaction_coordination'
                      AND (dr.operator_id IS NULL
                           OR drop.deleted_at IS NOT NULL OR drop.is_active <> 1
                           OR drop.organization_id <> t.organization_id
                           OR NOT (drop.role = 'admin' OR drop.can_coordinate_transactions = 1)
                           OR (drop.role <> 'admin' AND drop.training_required = 1
                               AND (drop.training_qualified_at IS NULL
                                    OR COALESCE(drop.training_requalification_required, 0) = 1)))
                    )
                  UNION ALL
                  SELECT t.id, t.deal_id, t.lead_id, t.title, t.due_at, t.task_type,
                         t.responsible_operator_id AS operator_id,
                         t.responsible_department,
                         NULL::TEXT, NULL::TEXT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
                  FROM deal_tasks t
                  JOIN deals d ON d.id = t.deal_id AND d.organization_id = t.organization_id
                  JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                              AND l.deleted_at IS NULL
                  WHERE t.organization_id = $1 AND t.status = 'pending'
                    AND t.responsible_operator_id IS NOT NULL
                )
                SELECT te.id AS task_id, te.deal_id, te.lead_id, te.title, te.task_type,
                       te.due_at, te.operator_id,
                       (te.due_at IS NOT NULL
                        AND CAST(te.due_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)) AS is_overdue
                FROM task_effective te
                JOIN operators op ON op.id = te.operator_id
                                  AND op.deleted_at IS NULL AND op.is_active = 1
                                  AND op.organization_id = $1
                                  AND (op.role = 'admin' OR op.training_required = 0
                                       OR (op.training_qualified_at IS NOT NULL
                                           AND COALESCE(op.training_requalification_required, 0) = 0))
                WHERE te.operator_id = ANY($2::TEXT[])
                """,
                organization_id, people_ids, phase5d_now,
            )
            for row in task_wl_rows:
                owner = row.get("operator_id")
                if owner not in workload_counts:
                    continue
                workload_counts[owner]["pending_transaction_tasks"] += 1
                if row.get("is_overdue"):
                    workload_counts[owner]["overdue_transaction_tasks"] += 1
                add_evidence("pending_transaction_tasks", {
                    "operator_id": owner,
                    "occurred_at": row.get("due_at") or phase5d_now,
                    "entity_type": "deal", "entity_id": row.get("deal_id"),
                    "label": f"Pending task: {row.get('title') or row.get('task_type')}",
                    "source_type": "deal_task", "source_id": row.get("task_id"),
                    "lead_id": row.get("lead_id"),
                })
                if row.get("is_overdue"):
                    add_evidence("overdue_transaction_tasks", {
                        "operator_id": owner,
                        "occurred_at": row.get("due_at") or phase5d_now,
                        "entity_type": "deal", "entity_id": row.get("deal_id"),
                        "label": f"Overdue task: {row.get('title') or row.get('task_type')}",
                        "source_type": "deal_task", "source_id": row.get("task_id"),
                        "lead_id": row.get("lead_id"),
                    })
            resp_wl_rows = await self.db.fetch(
                """
                SELECT r.deal_id, r.department, r.operator_id, r.assigned_at
                FROM deal_responsibilities r
                JOIN deals d ON d.id = r.deal_id AND d.organization_id = r.organization_id
                JOIN leads l ON l.id = d.lead_id AND l.organization_id = r.organization_id
                            AND l.deleted_at IS NULL
                JOIN operators op ON op.id = r.operator_id
                                  AND op.deleted_at IS NULL AND op.is_active = 1
                                  AND op.organization_id = r.organization_id
                                  AND (op.role = 'admin' OR op.training_required = 0
                                       OR (op.training_qualified_at IS NOT NULL
                                           AND COALESCE(op.training_requalification_required, 0) = 0))
                WHERE r.organization_id = $1 AND r.operator_id = ANY($2::TEXT[])
                  AND d.stage NOT IN ('closed', 'fell_through')
                  AND (
                    (r.department = 'transaction_coordination'
                     AND (r.accepted_at IS NOT NULL OR r.assignment_source = 'manager_assignment')
                     AND (op.role = 'admin' OR op.can_coordinate_transactions = 1))
                    OR (r.department = 'dispositions'
                        AND (op.role = 'admin' OR op.can_manage_dispositions = 1))
                  )
                """,
                organization_id, people_ids,
            )
            for row in resp_wl_rows:
                owner = row.get("operator_id")
                if owner not in workload_counts:
                    continue
                if row["department"] == "transaction_coordination":
                    workload_counts[owner]["tc_coordinated_active_deals"] += 1
                    add_evidence("tc_coordinated_active_deals", {
                        "operator_id": owner, "occurred_at": row.get("assigned_at") or phase5d_now,
                        "entity_type": "deal", "entity_id": row.get("deal_id"),
                        "label": "Active Transaction Coordination responsibility",
                        "source_type": "deal_responsibility", "source_id": row.get("deal_id"),
                    })
                elif row["department"] == "dispositions":
                    workload_counts[owner]["active_disposition_responsibilities"] += 1
                    add_evidence("active_disposition_responsibilities", {
                        "operator_id": owner, "occurred_at": row.get("assigned_at") or phase5d_now,
                        "entity_type": "deal", "entity_id": row.get("deal_id"),
                        "label": "Active Dispositions responsibility",
                        "source_type": "deal_responsibility", "source_id": row.get("deal_id"),
                    })
            hist_wl_rows = await self.db.fetch(
                """
                SELECT DISTINCT ON (h.new_operator_id, h.deal_id)
                       h.id AS history_id, h.deal_id, h.new_operator_id AS operator_id,
                       h.created_at, h.action
                FROM deal_responsibility_history h
                JOIN deals d ON d.id = h.deal_id AND d.organization_id = h.organization_id
                JOIN leads l ON l.id = d.lead_id AND l.organization_id = h.organization_id
                            AND l.deleted_at IS NULL
                JOIN operators op ON op.id = h.new_operator_id
                                  AND op.organization_id = h.organization_id
                WHERE h.organization_id = $1 AND h.department = 'dispositions'
                  AND h.new_operator_id = ANY($2::TEXT[])
                  AND NOT EXISTS (
                    SELECT 1 FROM deal_responsibilities r
                    WHERE r.deal_id = h.deal_id AND r.department = 'dispositions'
                      AND r.operator_id = h.new_operator_id
                  )
                ORDER BY h.new_operator_id, h.deal_id,
                         CAST(h.created_at AS TIMESTAMPTZ) DESC, h.id DESC
                """,
                organization_id, people_ids,
            )
            for row in hist_wl_rows:
                owner = row.get("operator_id")
                if owner in workload_counts:
                    # Metric unit is DISTINCT historical deals per operator;
                    # repeated transfer rows for the same employee/deal do not
                    # inflate the count. Inactive/departed employee history is
                    # preserved (no is_active filter); drilldown evidence is one
                    # row per supported deal with the latest history source id.
                    workload_counts[owner]["historical_disposition_responsibilities"] += 1
                    add_evidence("historical_disposition_responsibilities", {
                        "operator_id": owner, "occurred_at": row.get("created_at") or phase5d_now,
                        "entity_type": "deal", "entity_id": row.get("deal_id"),
                        "label": "Historical Dispositions responsibility preserved for attribution",
                        "source_type": "deal_responsibility_history", "source_id": row.get("history_id"),
                    })

        # â”€â”€ Data quality attachments / per-person role coverage â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        for oid in people_ids:
            o_snaps = snapshots.get(oid) or []
            if not o_snaps:
                overall[oid]["operators_without_role_history"] = 1
            else:
                # count if all snapshots start after event period and there are events? simple: no snapshot overlapping period start
                covered = any(
                    _snapshot_covers(s, period.start) for s in o_snaps
                )
                if not covered:
                    overall[oid]["operators_without_role_history"] = 1

        # Attach workload counts to overall metrics only. Role scorecards are
        # strictly event-time activity and never inherit current workload.
        for oid in people_ids:
            wl = workload_counts[oid]
            for key in COUNT_KEYS:
                if key in wl and wl[key]:
                    overall[oid][key] += wl[key]

        # Data quality scope counts
        if dedup_counts is None:
            dedup_counts = {}

        if not whole_org:
            unattributed["calls"] = 0
            unattributed["contacts_missing_source"] = 0
        return {
            "overall": overall,
            "role_counts": role_counts,
            "role_seen": role_seen,
            "evidence": evidence,
            "unattributed": unattributed,
            "workload_counts": workload_counts,
            "scope_ops_counts": scope_ops_counts,
            "dedup_counts": dedup_counts,
            "org_milestone_counts": org_milestone_counts,
        }

    # â”€â”€ Response builders â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    def _person_metrics(
        self,
        counts: dict[str, int],
        thresholds: dict[str, int],
        *,
        role: Optional[str] = None,
        groups: Optional[set[str]] = None,
    ) -> dict[str, Any]:
        wanted = set(groups) if groups is not None else {
            "activity", "productivity", "conversion", "results",
            "dispositions", "workload", "relationships", "data_quality",
        }

        def rate(key: str, num_key: str, den_key: str, threshold_key: str) -> dict[str, Any]:
            numerator = int(counts.get(num_key, 0))
            denominator = int(counts.get(den_key, 0))
            threshold = int(thresholds.get(threshold_key, 0) or 0)
            return rate_metric(
                key, numerator, denominator,
                threshold=threshold, threshold_key=threshold_key,
            )

        def count(key: str) -> dict[str, Any]:
            raw_value = int(counts.get(key, 0))
            if key.endswith("_cents"):
                # Integer cents in storage, dollar floats on the metric wire.
                completeness_map = {
                    "actual_assignment_fee_cents": ("actual_fee_known_count", "actual_fee_unknown_count"),
                    "deal_gross_profit_cents": ("gross_profit_known_count", "gross_profit_unknown_count"),
                    "outstanding_receivables_cents": ("outstanding_known_count", "outstanding_unknown_count"),
                    "funds_received_cents": ("funds_received_known_count", "funds_receipts_unknown_deals"),
                }
                if key in completeness_map:
                    known_key, unknown_key = completeness_map[key]
                    known = int(counts.get(known_key, 0))
                    unknown = int(counts.get(unknown_key, 0))
                    if known == 0 and unknown > 0:
                        completeness = "unknown"
                        value = None
                        available = False
                        note = "Unknown: no recorded actual value for eligible deals in this scope/period."
                    elif known == 0 and unknown == 0:
                        completeness = "not_applicable"
                        value = 0.0
                        available = True
                        note = None
                    else:
                        completeness = "partial" if unknown > 0 else "complete"
                        value = cents_to_dollars(raw_value)
                        available = True
                        note = f"{known} known, {unknown} unknown eligible record(s)." if unknown else None
                    obj = metric_object(
                        key,
                        value=value,
                        sample_size=known if known else None,
                        available=available,
                        note=note,
                        extra={
                            "known_count": known,
                            "unknown_count": unknown,
                            "completeness": completeness,
                        },
                    )
                    return obj
                return count_metric(key, cents_to_dollars(raw_value))
            return count_metric(key, raw_value)

        out: dict[str, Any] = {}
        if "activity" in wanted:
            out["activity"] = {
                key: count(key)
                for key in (
                    "valid_attempts", "finalized_attempts", "pending_outcomes",
                    "technical_failures", "pending_dispatches",
                    "inbound_calls_answered", "talk_time_seconds", "sms_1to1_sent",
                    "human_contacts", "meaningful_human_contacts", "completed_outreach",
                    "meaningful_conversations",
                    "call_meaningful_conversations", "legacy_attempts",
                    "legacy_human_contacts_estimate", "appointments_booked",
                    "appointments_conducted", "appointments_completed",
                    "appointments_no_show", "appointments_canceled",
                    "appointments_pending", "appointments_rescheduled",
                    "drafts_sent", "offers_submitted", "contracts_signed",
                    "handoffs_originated", "handoffs_accepted",
                )
            }
        if "productivity" in wanted:
            out["productivity"] = {
                "contacts_worked": count("contacts_worked"),
                "attempts_per_worked_contact": rate(
                    "attempts_per_worked_contact", "valid_attempts", "contacts_worked",
                    "valid_attempts",
                ),
            }
        if "conversion" in wanted:
            conversion = {
                "contact_rate": rate("contact_rate", "human_contacts", "finalized_attempts", "valid_attempts"),
                "legacy_contact_rate_estimate": rate(
                    "legacy_contact_rate_estimate", "legacy_human_contacts_estimate",
                    "legacy_attempts", "valid_attempts",
                ),
                "meaningful_conversation_rate": rate(
                    "meaningful_conversation_rate", "meaningful_human_contacts",
                    "human_contacts", "human_contacts",
                ),
                "appointment_booking_rate": rate(
                    "appointment_booking_rate", "appointments_booked",
                    "meaningful_conversations", "meaningful_conversations",
                ),
                "appointment_show_rate": rate(
                    "appointment_show_rate", "appointments_completed",
                    "eligible_appointments", "eligible_appointments",
                ),
                "appointment_no_show_rate": rate(
                    "appointment_no_show_rate", "appointments_no_show",
                    "eligible_appointments", "eligible_appointments",
                ),
                "draft_to_offer_rate": rate(
                    "draft_to_offer_rate", "offers_submitted", "drafts_sent",
                    "eligible_offers",
                ),
                "offer_to_contract_rate": rate(
                    "offer_to_contract_rate", "contracts_signed", "offers_submitted",
                    "eligible_offers",
                ),
                "buyer_qualification_rate": rate(
                    "buyer_qualification_rate", "buyer_qualifications",
                    "buyer_human_contacts", "human_contacts",
                ),
            }
            # Setter role uses booked-appointment perspective for attendance.
            if role == ROLE_APPOINTMENT_SETTER:
                conversion["appointment_show_rate"] = rate(
                    "appointment_show_rate", "appointments_completed",
                    "eligible_appointments", "eligible_appointments",
                )
            out["conversion"] = conversion
        if "results" in wanted:
            results = {
                key: count(key)
                for key in (
                    "contracts_signed", "acquisition_contract_value_cents",
                    "appointments_booked", "appointments_completed", "appointments_no_show",
                    "appointments_canceled", "assisted_contracts_signed",
                    "assisted_assignments_secured", "assignments_secured",
                    "handoffs_originated", "handoffs_accepted",
                    "handoffs_accepted_outcome", "handoffs_declined",
                    "handoffs_withdrawn", "handoffs_returned",
                    "deals_closed", "closings_coordinated", "on_time_closings",
                    "late_closings", "unknown_target_closings",
                    "buyer_assignment_price_cents",
                    "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                    "funds_received_cents", "outstanding_receivables_cents",
                    "deal_gross_profit_cents",
                )
            }
            avg_assign = None
            if counts.get("days_contract_to_assignment_count", 0):
                avg_assign = round(
                    counts.get("days_contract_to_assignment_sum", 0)
                    / 100.0
                    / counts["days_contract_to_assignment_count"],
                    2,
                )
            avg_close = None
            if counts.get("days_contract_to_close_count", 0):
                avg_close = round(
                    counts.get("days_contract_to_close_sum", 0)
                    / 100.0
                    / counts["days_contract_to_close_count"],
                    2,
                )
            results["avg_days_contract_to_assignment"] = metric_object(
                "avg_days_contract_to_assignment",
                value=avg_assign,
                sample_size=counts.get("days_contract_to_assignment_count", 0),
                available=avg_assign is not None,
                note=None if avg_assign is not None else "No eligible assignment-signed deals with recorded chronology.",
                extra={"average_basis": "recorded deal milestones"},
            )
            results["avg_days_contract_to_close"] = metric_object(
                "avg_days_contract_to_close",
                value=avg_close,
                sample_size=counts.get("days_contract_to_close_count", 0),
                available=avg_close is not None,
                note=None if avg_close is not None else "No eligible closed deals with recorded chronology.",
            )
            out["results"] = results
        if "dispositions" in wanted:
            out["dispositions"] = {
                key: count(key)
                for key in (
                    "buyer_qualifications", "buyer_human_contacts", "buyer_engagements",
                    "buyer_offers_made", "email_replies",
                    "marketing_drafts_created", "distributions_created",
                    "marketing_approvals", "automated_emails_sent",
                    "email_delivery_failed", "email_suppressed",
                    "assignments_secured", "deals_closed", "deal_fell_through",
                    "closings_coordinated", "on_time_closings",
                    "late_closings", "unknown_target_closings",
                )
            }
        if "workload" in wanted:
            out["workload"] = {
                key: count(key)
                for key in (
                    "active_assigned_contacts", "unworked_overdue_count",
                    "worked_needs_decision_count", "overdue_commitments_total",
                    "pending_transaction_tasks", "overdue_transaction_tasks",
                    "tc_coordinated_active_deals",
                    "active_disposition_responsibilities",
                    "historical_disposition_responsibilities",
                    "overdue_events", "overdue_sms_responses",
                    "overdue_sms_commitments", "parked_due_count",
                    "overdue_relationship_maintenance",
                    "oldest_unworked_business_days",
                )
            }
        elif "workload_overdue" in wanted:
            out["workload"] = {
                "overdue_relationship_maintenance": count("overdue_relationship_maintenance")
            }
        if "relationships" in wanted:
            relationships = {
                key: count(key)
                for key in (
                    "relationships_established_new", "relationships_progressed",
                    "relationships_reactivated", "relationship_meaningful_interactions",
                    "relationships_recent_meaningful",
                )
            }
            relationships["relationship_checkin_adherence_rate"] = rate(
                "relationship_checkin_adherence_rate", "relationships_on_track",
                "relationships_on_track_or_overdue", "eligible_appointments",
            )
            out["relationships"] = relationships
        if "data_quality" in wanted:
            out["data_quality"] = {
                key: count(key)
                for key in (
                    "calls_missing_outcome", "unattributed_calls", "legacy_calls",
                    "contacts_missing_source", "deals_missing_financials",
                    "operators_without_role_history",
                )
            }
        return out

    def _role_scorecards(
        self,
        oid: str,
        role_counts: dict[str, dict[str, int]],
        overall_counts: dict[str, int],
        role_seen: set[str],
        snapshots: list[dict[str, Any]],
        thresholds: dict[str, int],
    ) -> dict[str, Any]:
        current_roles = _current_roles(snapshots)
        active_roles = [r for r in ROLE_ORDER if r in role_seen or r in current_roles]
        if not active_roles:
            active_roles = [ROLE_UNSPECIFIED]
        scorecards: dict[str, Any] = {}
        for role in active_roles:
            counts = role_counts.get(role)
            if counts is None:
                counts = _empty_counts()
                if role == ROLE_UNSPECIFIED:
                    counts = dict(overall_counts)
            key_map = {
                k: v for k, v in ROLE_METRIC_KEYS.get(role, {}).items()
                if k != "workload"
            }
            needed_groups = set(key_map.keys())
            if role == ROLE_APPOINTMENT_SETTER:
                needed_groups.add("conversion")
            groups = self._person_metrics(
                counts, thresholds, role=role, groups=needed_groups,
            )
            selected: dict[str, Any] = {}
            for group_name, keys in key_map.items():
                source_group = groups.get(group_name, {})
                selected[group_name] = {
                    key: source_group.get(key)
                    for key in keys
                    if source_group.get(key) is not None
                }
                for extra in ("assisted_contracts_signed", "assisted_assignments_secured"):
                    if extra in source_group and extra in keys:
                        selected[group_name][extra] = source_group[extra]
            if role == ROLE_APPOINTMENT_SETTER:
                selected.setdefault("conversion", {})["appointment_show_rate"] = groups["conversion"]["appointment_show_rate"]
                selected.setdefault("conversion", {})["appointment_no_show_rate"] = groups["conversion"]["appointment_no_show_rate"]
            role_all_metrics = {
                group_name: groups[group_name]
                for group_name in key_map
                if group_name in groups
            }
            scorecards[role] = {
                "role": role,
                "label": ROLE_LABELS.get(role, role),
                "is_current": role in current_roles,
                "metric_groups": selected,
                "all_metrics": role_all_metrics,
                "thresholds": thresholds,
            }
        return scorecards

    async def get_performance(
        self,
        *,
        organization_id: Optional[str],
        visible_operator_ids: Optional[list[str]],
        selected_operator_id: Optional[str] = None,
        is_admin: bool = False,
        is_manager: bool = False,
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        sections: Optional[set[str]] = None,
        view: str = "full",
    ) -> dict[str, Any]:
        if not organization_id:
            raise PermissionError("Organization context is required.")
        view = (view or "full").strip().lower()
        if view not in ("full", "detail", "team", "company"):
            raise ValueError("view must be one of full, detail, team, company.")
        if view == "company" and not is_admin:
            raise PermissionError("Company view is restricted to administrators.")
        if view == "company" and selected_operator_id:
            raise ValueError("Company view cannot be combined with an operator filter.")
        sections = set(sections) if sections is not None else None
        settings = await get_analytics_settings(self.db, organization_id)
        period_info = resolve_period(
            period, settings.get("timezone"),
            start_date=start_date, end_date=end_date,
        )
        people, people_ids = await self._resolve_people(
            organization_id, visible_operator_ids, selected_operator_id,
        )
        snapshots = await load_role_snapshots(self.db, people_ids, organization_id=organization_id)
        username_map = await self._all_org_username_map(organization_id)
        whole_org_scope = bool(is_admin and not selected_operator_id and visible_operator_ids is None)
        collected = await self._collect(
            organization_id=organization_id,
            people=people,
            snapshots=snapshots,
            period=period_info,
            settings=settings,
            username_map=username_map,
            whole_org=whole_org_scope,
            sections=sections,
            include_evidence=False,
            view=view,
        )
        thresholds = settings["ranking_thresholds"]
        active_sections = set(sections) if sections is not None else set(ALL_PERFORMANCE_SECTIONS)
        metric_groups = _metric_groups_for_sections(active_sections)
        overall = collected["overall"]
        role_counts = collected["role_counts"]
        role_seen = collected["role_seen"]
        include_role_cards = view in ("full", "detail")
        include_all_metrics = view == "full"
        include_metrics = view != "company"
        people_rows: list[dict[str, Any]] = []
        for person in people:
            oid = person["id"]
            counts = overall[oid]
            snapshots_for_person = snapshots.get(oid, [])
            current_roles = _current_roles(snapshots_for_person)
            base_row: dict[str, Any] = {
                "operator_id": oid,
                "username": person.get("username"),
                "name": _display_name(person),
                "role": person.get("role"),
                "is_active": bool(int(person.get("is_active") or 0)),
                "manager_id": person.get("manager_id"),
                "current_roles": current_roles,
                "current_role_labels": [ROLE_LABELS.get(r, r) for r in current_roles] or [ROLE_LABELS[ROLE_UNSPECIFIED]],
                "role_history_coverage": bool(snapshots_for_person),
            }
            if view == "company":
                people_rows.append(base_row)
                continue
            role_scorecards = self._role_scorecards(
                oid, role_counts[oid], counts, role_seen[oid], snapshots_for_person, thresholds,
            )
            if not include_role_cards or not include_all_metrics:
                role_scorecards = {
                    role: {
                        "role": card["role"],
                        "label": card["label"],
                        "is_current": card["is_current"],
                        "metric_groups": card["metric_groups"],
                    }
                    for role, card in role_scorecards.items()
                }
            display_counts = counts
            if (
                ROLE_APPOINTMENT_SETTER in current_roles
                and not any(
                    r in current_roles
                    for r in (ROLE_FULL_CYCLE, ROLE_DISPOSITIONS, ROLE_TRANSACTION_COORDINATOR)
                )
            ):
                setter_counts = role_counts[oid].get(ROLE_APPOINTMENT_SETTER, {})
                if setter_counts:
                    display_counts = dict(counts)
                    for key in (
                        "appointments_completed", "appointments_no_show",
                        "appointments_canceled", "appointments_pending",
                        "eligible_appointments",
                    ):
                        display_counts[key] = int(setter_counts.get(key, counts.get(key, 0)))
            if role_scorecards:
                for card in role_scorecards.values():
                    if isinstance(card, dict):
                        _strip_metric_descriptions(card.get("metric_groups"))
                        _strip_metric_descriptions(card.get("all_metrics"))
            person_metrics = (
                self._person_metrics(display_counts, thresholds, groups=metric_groups)
                if include_metrics else None
            )
            if view == "team" and person_metrics is not None:
                person_metrics = _compact_person_metrics(person_metrics, active_sections)
            if person_metrics is not None:
                _strip_metric_descriptions(person_metrics)
            base_row.update({
                "role_scorecards": role_scorecards,
                "metrics": person_metrics,
                "raw_counts": {k: int(counts.get(k, 0)) for k in COUNT_KEYS} if (include_metrics and view == "full") else None,
            })
            people_rows.append(base_row)

        # Aggregates (sum of numerators/denominators across visible selected people)
        aggregate_counts = _empty_counts()
        for oid in people_ids:
            for key, value in overall[oid].items():
                aggregate_counts[key] = aggregate_counts.get(key, 0) + int(value or 0)
        if whole_org_scope:
            for key, value in collected.get("scope_ops_counts", {}).items():
                aggregate_counts[key] = aggregate_counts.get(key, 0) + int(value or 0)
            for key, value in collected.get("org_milestone_counts", {}).items():
                aggregate_counts[key] = int(value or 0)
            aggregate_counts["unattributed_calls"] = collected["unattributed"].get("calls", 0)
            aggregate_counts["contacts_missing_source"] = collected["unattributed"].get("contacts_missing_source", 0)
        for key, value in collected.get("dedup_counts", {}).items():
            aggregate_counts[key] = int(value or 0)

        top = people_rows[0] if len(people_rows) == 1 else None
        aggregate_metrics = _strip_metric_descriptions(
            self._person_metrics(aggregate_counts, thresholds, groups=metric_groups)
        )
        response: dict[str, Any] = {
            "phase4": True,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "view": view,
            "sections": sorted(active_sections),
            "period": period_info.as_dict(),
            "settings": {
                "timezone": settings["timezone"],
                "ranking_thresholds": thresholds,
                "workload_thresholds": settings["workload_thresholds"],
                "cohort_windows": settings["cohort_windows"],
            },
            "scope": {
                "is_admin": is_admin,
                "is_manager": is_manager,
                "selected_operator_id": selected_operator_id,
                "visible_operator_ids": people_ids,
                "person_count": len(people_rows),
            },
            "people": people_rows if (is_admin or is_manager) else ([people_rows[0]] if people_rows else []),
            "my_scorecard": people_rows[0] if len(people_rows) == 1 else None,
            "single_person": top,
            "aggregate": {
                "metrics": aggregate_metrics,
                "raw_counts": {k: int(aggregate_counts.get(k, 0)) for k in COUNT_KEYS},
            },
            "team": {
                "people_count": len(people_rows),
                "metrics": aggregate_metrics,
            } if ((is_admin or is_manager) and view in ("full", "team")) else None,
            "company": {
                "people_count": len(people_rows),
                "metrics": aggregate_metrics,
            } if (is_admin and not selected_operator_id and view in ("full", "company")) else None,
            "unattributed": collected["unattributed"],
            "data_quality": {
                "notes": [
                    "Structured outcomes and recorded actors are used first; legacy estimates are labelled separately.",
                    "Historical events before documented eras are not retroactively reclassified.",
                    "Inactive employees with recorded activity remain in historical reporting.",
                ],
                "metrics": aggregate_metrics.get("data_quality"),
            },
        }
        return response

    async def drilldown(
        self,
        *,
        organization_id: Optional[str],
        visible_operator_ids: Optional[list[str]],
        selected_operator_id: Optional[str],
        metric: str,
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        if not organization_id:
            raise PermissionError("Organization context is required.")
        from deals.schemas import DealUpdateRequest  # noqa: F401 (ensures shared validation import)

        settings = await get_analytics_settings(self.db, organization_id)
        period_info = resolve_period(
            period, settings.get("timezone"),
            start_date=start_date, end_date=end_date,
        )
        people, people_ids = await self._resolve_people(
            organization_id, visible_operator_ids, selected_operator_id,
        )
        people_set = set(people_ids)
        people_names = {p["id"]: _display_name(p) for p in people}
        username_map = await self._all_org_username_map(organization_id)
        username_for = {p["id"]: (p.get("username") or "").lower() for p in people}
        whole_org = bool(visible_operator_ids is None and not selected_operator_id)
        period_start = _parse_dt(period_info.start)
        period_end = _parse_dt(period_info.end)
        assert period_start and period_end
        rows: Optional[list[dict[str, Any]]] = None

        def in_scope(actor: Optional[str]) -> bool:
            if actor is None:
                return whole_org
            return actor in people_set

        call_metrics = {
            "valid_attempts", "finalized_attempts", "pending_outcomes",
            "technical_failures", "pending_dispatches", "inbound_calls_answered",
            "human_contacts", "completed_outreach", "legacy_attempts",
            "legacy_human_contacts_estimate", "calls_missing_outcome",
            "unattributed_calls",
        }
        if metric in call_metrics:
            call_rows = await self.db.fetch(
                """
                SELECT id, created_at, direction, duration, disposition,
                       business_outcome, outcome_state, outbound_dispatch_state,
                       provider_status, initiated_by_operator_id,
                       answered_by_operator_id, operator_id AS legacy_operator_id,
                       lead_id, agent_id, buyer_id
                FROM call_logs
                WHERE organization_id = $1
                  AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                ORDER BY CAST(created_at AS TIMESTAMPTZ) DESC
                """,
                organization_id, period_info.start, period_info.end,
            )
            rows = []

            def resolve_call_actor(row: dict[str, Any]) -> Optional[str]:
                if str(row.get("direction") or "").lower() == "inbound":
                    structured = row.get("answered_by_operator_id")
                else:
                    structured = row.get("initiated_by_operator_id")
                    if structured is None:
                        structured = row.get("answered_by_operator_id")
                if structured is not None:
                    return structured
                legacy = str(row.get("legacy_operator_id") or "").strip().lower()
                return username_map.get(legacy) if legacy else None

            for raw in call_rows:
                row = dict(raw)
                actor = resolve_call_actor(row)
                if actor is not None and actor not in people_set:
                    continue
                direction = str(row.get("direction") or "").lower()
                outcome = str(row.get("business_outcome") or "").strip().lower()
                outcome_state = str(row.get("outcome_state") or "").strip().lower()
                dispatch = str(row.get("outbound_dispatch_state") or "").strip().lower()
                provider = str(row.get("provider_status") or "").strip().lower()
                duration = int(row.get("duration") or 0)
                technical = dispatch == "failed" or provider in ("failed", "canceled") or outcome == "failed"
                pending_dispatch = (
                    dispatch in ("initiating", "dispatching", "uncertain", "interrupted")
                    or provider in ("queued", "initiated", "ringing", "in_progress", "accepted")
                )
                matched = False
                label = ""
                if metric == "unattributed_calls":
                    matched = direction == "outbound" and actor is None and not technical and not pending_dispatch
                    label = "Unattributed outbound call"
                elif metric == "technical_failures":
                    matched = direction == "outbound" and technical
                    label = "Technical provider failure"
                elif metric == "pending_dispatches":
                    matched = direction == "outbound" and not technical and pending_dispatch
                    label = "Pending/uncertain dispatch"
                elif direction == "inbound":
                    if metric == "inbound_calls_answered":
                        matched = provider not in ("missed", "failed", "canceled", "no_answer", "busy")
                        label = f"Inbound call handled ({duration}s)"
                else:
                    valid = direction == "outbound" and not technical and not pending_dispatch
                    legacy_era = valid and outcome_state == "not_required" and not outcome
                    finalized = valid and not legacy_era and outcome_state != "required" and bool(outcome)
                    if metric == "valid_attempts":
                        matched = valid
                        label = f"Outbound attempt ({outcome or 'outcome pending'})"
                    elif metric == "legacy_attempts":
                        matched = legacy_era
                        label = "Legacy outbound attempt"
                    elif metric == "legacy_human_contacts_estimate":
                        disposition_text = str(row.get("disposition") or "").strip().lower()
                        neg = ("no answer", "no_answer", "noanswer", "voicemail", "left message", "busy", "wrong", "disconnected", "failed", "machine", "hung up", "not answered")
                        hum = ("answered", "spoke", "interested", "not interested", "callback", "do not call", "hot lead", "warm lead")
                        if legacy_era and not any(t in disposition_text for t in neg):
                            matched = duration > 30 or any(t in disposition_text for t in hum)
                        label = "Legacy live-contact estimate"
                    elif metric == "pending_outcomes":
                        matched = valid and outcome_state == "required" and not outcome
                        label = "Outbound call pending required outcome"
                    elif metric == "calls_missing_outcome":
                        matched = valid and outcome_state == "required" and not outcome
                        label = "Missing required post-call outcome"
                    elif metric == "finalized_attempts":
                        matched = finalized
                        label = f"Finalized outcome: {outcome.replace('_', ' ')}"
                    elif metric == "completed_outreach":
                        matched = finalized and outcome != "failed" and bool(outcome)
                        label = f"Completed outreach: {outcome.replace('_', ' ')}"
                    elif metric == "human_contacts":
                        matched = finalized and outcome in HUMAN_OUTCOMES
                        label = f"Live contact: {outcome.replace('_', ' ')}"
                if matched:
                    rows.append({
                        "operator_id": actor,
                        "employee_name": people_names.get(actor, "Unattributed / unknown") if actor else "Unattributed / unknown",
                        "occurred_at": row.get("created_at"),
                        "entity_type": "lead" if row.get("lead_id") else ("agent" if row.get("agent_id") else ("buyer" if row.get("buyer_id") else "call")),
                        "entity_id": row.get("lead_id") or row.get("agent_id") or row.get("buyer_id") or row["id"],
                        "label": label,
                        "source_type": "call_log", "source_id": row["id"],
                        "basis": "recorded",
                    })

        if metric in ("meaningful_conversations", "call_meaningful_conversations", "meaningful_human_contacts"):
            mi_rows = await self.db.fetch(
                """
                SELECT mi.id, mi.entity_type, mi.entity_id, mi.source_type,
                       mi.source_id, mi.logged_by_operator_id, mi.occurred_at,
                       cl.direction AS call_direction,
                       cl.initiated_by_operator_id, cl.answered_by_operator_id,
                       cl.operator_id AS legacy_operator_id
                FROM contact_meaningful_interactions mi
                LEFT JOIN call_logs cl ON mi.source_type = 'call' AND cl.id = mi.source_id
                WHERE mi.organization_id = $1
                  AND CAST(mi.occurred_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(mi.occurred_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                ORDER BY CAST(mi.occurred_at AS TIMESTAMPTZ) DESC
                """,
                organization_id, period_info.start, period_info.end,
            )
            human_call_set: set[tuple[str, str]] = set()
            if metric == "meaningful_human_contacts":
                hc_rows = await self.db.fetch(
                    """
                    SELECT id, initiated_by_operator_id, answered_by_operator_id,
                           operator_id AS legacy_operator_id, direction, business_outcome,
                           outcome_state, outbound_dispatch_state, provider_status
                    FROM call_logs
                    WHERE organization_id = $1
                      AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                    """,
                    organization_id, period_info.start, period_info.end,
                )
                for r in hc_rows:
                    direction = str(r.get("direction") or "").lower()
                    outcome = str(r.get("business_outcome") or "").strip().lower()
                    if direction != "outbound" or outcome not in HUMAN_OUTCOMES:
                        continue
                    structured = r.get("initiated_by_operator_id") or r.get("answered_by_operator_id")
                    actor = structured if structured is not None else username_map.get(str(r.get("legacy_operator_id") or "").strip().lower())
                    if actor:
                        human_call_set.add((str(actor), str(r["id"])))
            rows = []
            seen: set[tuple[str, str]] = set()
            for raw in mi_rows:
                row = dict(raw)
                actor = None
                if row.get("source_type") == "call":
                    if str(row.get("call_direction") or "").lower() == "inbound":
                        structured = row.get("answered_by_operator_id")
                    else:
                        structured = row.get("initiated_by_operator_id")
                        if structured is None:
                            structured = row.get("answered_by_operator_id")
                    actor = structured if structured is not None else username_map.get(str(row.get("legacy_operator_id") or "").strip().lower())
                else:
                    actor = row.get("logged_by_operator_id")
                if not in_scope(actor):
                    continue
                if metric == "call_meaningful_conversations" and row.get("source_type") != "call":
                    continue
                if metric == "meaningful_human_contacts":
                    if row.get("source_type") != "call" or (str(actor), str(row.get("source_id") or "")) not in human_call_set:
                        continue
                    dedupe_key = (str(actor), str(row.get("source_id") or ""))
                    if dedupe_key in seen:
                        continue
                    seen.add(dedupe_key)
                rows.append({
                    "operator_id": actor,
                    "employee_name": people_names.get(actor, "Unattributed / unknown") if actor else "Unattributed / unknown",
                    "occurred_at": row.get("occurred_at"),
                    "entity_type": row.get("entity_type"),
                    "entity_id": row.get("entity_id"),
                    "label": f"Meaningful interaction ({row.get('source_type')})",
                    "source_type": "meaningful_interaction", "source_id": row["id"],
                    "basis": "recorded",
                })

        if metric in ("drafts_sent", "offers_submitted", "contracts_signed"):
            stage_target = {"drafts_sent": "Draft Sent", "offers_submitted": "Offer Submitted", "contracts_signed": "Under Contract"}[metric]
            milestone_events = await self._collect_acquisition_milestones(
                organization_id, period_info, username_map,
            )
            rows = []
            for ev in milestone_events:
                if ev["metric"] != metric:
                    continue
                actor = ev.get("actor_id")
                if not in_scope(actor):
                    continue
                rows.append({
                    "operator_id": actor,
                    "employee_name": people_names.get(actor, "Unattributed / unknown") if actor else "Unattributed / unknown",
                    "occurred_at": ev.get("occurred_at"),
                    "entity_type": "lead",
                    "entity_id": ev["lead_id"],
                    "label": (f"Unattributed {stage_target} milestone" if actor is None else f"{stage_target} milestone"),
                    "source_type": ev.get("source_type"),
                    "source_id": ev.get("source_id"),
                    "basis": ev.get("basis") or ("recorded" if actor else "unattributed"),
                })

        if metric in ("assignments_secured", "deals_closed", "deal_fell_through", "closings_coordinated",
                      "on_time_closings", "late_closings", "unknown_target_closings", "funds_received_cents",
                      "deals_missing_financials"):
            deal_rows_all = await self.db.fetch(
                """
                SELECT d.id, d.lead_id, d.stage, d.assignment_signed_at, d.closed_at,
                       d.fell_through_at, d.fell_through_reason,
                       d.closing_coordinator_operator_id, d.closing_target_date,
                       d.actual_assignment_fee_cents, d.actual_assignment_costs_cents,
                       d.transaction_type
                FROM deals d WHERE d.organization_id = $1
                """,
                organization_id,
            )
            event_rows = await self.db.fetch(
                """
                SELECT de.deal_id, de.lead_id, de.event_type, de.occurred_at,
                       COALESCE(de.performed_by_operator_id, de.actor_operator_id) AS performer_id
                FROM deal_events de JOIN deals d ON d.id = de.deal_id
                WHERE d.organization_id = $1 AND de.event_type IN ('assignment_signed','closed','fell_through')
                ORDER BY CAST(de.occurred_at AS TIMESTAMPTZ) ASC, de.created_at ASC
                """,
                organization_id,
            )
            by_lead: dict[str, list[dict[str, Any]]] = {}
            for ev in event_rows:
                by_lead.setdefault(ev["lead_id"], []).append(dict(ev))
            receipt_rows = await self.db.fetch(
                """
                SELECT r.id, r.deal_id, r.lead_id, r.amount_cents, r.received_at
                FROM deal_receipts r JOIN deals d ON d.id = r.deal_id
                WHERE d.organization_id = $1 AND r.status = 'active'
                  AND CAST(r.received_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(r.received_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                ORDER BY CAST(r.received_at AS TIMESTAMPTZ) DESC
                """,
                organization_id, period_info.start, period_info.end,
            )
            receipts_by_deal: dict[str, list[dict[str, Any]]] = {}
            for rr in await self.db.fetch(
                "SELECT r.id, r.deal_id, r.amount_cents, r.received_at FROM deal_receipts r JOIN deals d ON d.id=r.deal_id WHERE d.organization_id=$1 AND r.status='active'",
                organization_id,
            ):
                receipts_by_deal.setdefault(rr["deal_id"], []).append(dict(rr))

            def performer_for(lead_id: str, event_type: str, cutoff_iso: Optional[str]) -> Optional[str]:
                events = [e for e in by_lead.get(lead_id, []) if e["event_type"] == event_type and e.get("performer_id")]
                cutoff = _parse_dt(cutoff_iso) if cutoff_iso else None
                if cutoff:
                    events = [e for e in events if _parse_dt(e.get("occurred_at")) and _parse_dt(e.get("occurred_at")) <= cutoff]
                if not events:
                    return None
                latest = max(_parse_dt(e["occurred_at"]) for e in events)
                for e in events:
                    if _parse_dt(e["occurred_at"]) == latest:
                        return e["performer_id"]
                return None

            rows = []
            for raw in deal_rows_all:
                deal = dict(raw)
                lead_id = deal["lead_id"]
                if metric == "assignments_secured":
                    at = deal.get("assignment_signed_at")
                    if at and _in_range(at, period_start, period_end) and deal.get("transaction_type", "assignment") == "assignment":
                        actor = performer_for(lead_id, "assignment_signed", at)
                        if in_scope(actor):
                            rows.append({"operator_id": actor, "occurred_at": at, "entity_type": "deal", "entity_id": lead_id, "label": "Assignment agreement signed", "source_type": "deal", "source_id": deal["id"], "basis": "recorded" if actor else "unattributed"})
                elif metric in ("deals_closed", "closings_coordinated", "on_time_closings", "late_closings", "unknown_target_closings", "deals_missing_financials"):
                    at = deal.get("closed_at")
                    if at and _in_range(at, period_start, period_end):
                        closed_dt = _parse_dt(at)
                        if metric == "closings_coordinated" or metric in ("on_time_closings", "late_closings", "unknown_target_closings"):
                            coordinator = deal.get("closing_coordinator_operator_id")
                            target = deal.get("closing_target_date")
                            timely: Optional[bool] = None
                            if target and closed_dt:
                                try:
                                    timely = date.fromisoformat(str(target)[:10]).isoformat() >= closed_dt.date().isoformat()
                                except ValueError:
                                    timely = None
                            match = (
                                (metric == "closings_coordinated" and bool(coordinator))
                                or (metric == "on_time_closings" and bool(coordinator) and timely is True)
                                or (metric == "late_closings" and bool(coordinator) and timely is False)
                                or (metric == "unknown_target_closings" and bool(coordinator) and timely is None)
                            )
                            if match and in_scope(coordinator):
                                rows.append({"operator_id": coordinator, "occurred_at": at, "entity_type": "deal", "entity_id": lead_id, "label": f"Closing coordinated ({'on time' if timely is True else 'late' if timely is False else 'unknown target'})", "source_type": "deal", "source_id": deal["id"], "basis": "recorded"})
                        elif metric == "deals_missing_financials":
                            missing = (
                                deal.get("actual_assignment_fee_cents") is None
                                or deal.get("actual_assignment_costs_cents") is None
                                or not receipts_by_deal.get(deal["id"])
                            )
                            actor = performer_for(lead_id, "assignment_signed", at) or performer_for(lead_id, "closed", at)
                            if missing and in_scope(actor):
                                rows.append({"operator_id": actor, "occurred_at": at, "entity_type": "deal", "entity_id": lead_id, "label": "Closed deal missing actual fee, costs, or receipts", "source_type": "deal", "source_id": deal["id"], "basis": "recorded"})
                        else:
                            actor = performer_for(lead_id, "assignment_signed", at) or performer_for(lead_id, "closed", at)
                            if in_scope(actor):
                                rows.append({"operator_id": actor, "occurred_at": at, "entity_type": "deal", "entity_id": lead_id, "label": "Closing completed", "source_type": "deal", "source_id": deal["id"], "basis": "recorded" if actor else "unattributed"})
                elif metric == "deal_fell_through":
                    at = deal.get("fell_through_at")
                    if deal.get("stage") == "fell_through" and at and _in_range(at, period_start, period_end):
                        actor = performer_for(lead_id, "assignment_signed", at) or performer_for(lead_id, "fell_through", at)
                        if in_scope(actor):
                            rows.append({"operator_id": actor, "occurred_at": at, "entity_type": "deal", "entity_id": lead_id, "label": f"Deal fell through: {deal.get('fell_through_reason') or 'recorded'}", "source_type": "deal", "source_id": deal["id"], "basis": "recorded" if actor else "unattributed"})
            if metric == "funds_received_cents":
                rows = []
                for rr in receipt_rows:
                    deal = next((d for d in deal_rows_all if d["id"] == rr["deal_id"]), None)
                    if not deal:
                        continue
                    actor = performer_for(rr["lead_id"], "assignment_signed", deal.get("assignment_signed_at")) or performer_for(rr["lead_id"], "closed", deal.get("closed_at"))
                    if not in_scope(actor):
                        continue
                    rows.append({
                        "operator_id": actor,
                        "occurred_at": rr.get("received_at"), "entity_type": "deal",
                        "entity_id": rr["lead_id"],
                        "label": f"Receipt recorded: {int(rr.get('amount_cents') or 0) / 100:.2f}",
                        "source_type": "deal_receipt", "source_id": rr["id"],
                        "basis": "recorded",
                    })

        if rows is None and metric in (
            "buyer_engagements", "buyer_offers_made", "buyer_qualifications",
            "email_replies", "relationships_established_new",
            "relationships_progressed", "relationships_reactivated",
            "relationship_meaningful_interactions",
        ):
            rows = []
            if metric in ("buyer_engagements", "buyer_offers_made"):
                ctype = "buyer_engagement" if metric == "buyer_engagements" else "buyer_offer_made"
                crows = await self.db.fetch(
                    """
                    SELECT DISTINCT ON (source_id) id, lead_id, operator_id, contribution_type,
                           source_type, source_id, occurred_at
                    FROM relationship_contributions
                    WHERE organization_id = $1 AND contribution_type = $2
                      AND CAST(occurred_at AS TIMESTAMPTZ) >= CAST($3::text AS TIMESTAMPTZ)
                      AND CAST(occurred_at AS TIMESTAMPTZ) < CAST($4::text AS TIMESTAMPTZ)
                    ORDER BY source_id, CAST(occurred_at AS TIMESTAMPTZ) ASC
                    """,
                    organization_id, ctype, period_info.start, period_info.end,
                )
                for r in crows:
                    if not in_scope(r["operator_id"]):
                        continue
                    rows.append({"operator_id": r["operator_id"], "occurred_at": r["occurred_at"], "entity_type": "deal", "entity_id": r["lead_id"], "label": "Buyer engagement recorded" if metric == "buyer_engagements" else "Buyer offer/negotiation recorded", "source_type": r["source_type"], "source_id": r["source_id"], "basis": "recorded"})
            elif metric == "buyer_qualifications":
                qrows = await self.db.fetch(
                    """
                    SELECT id, buyer_id, actor_operator_id, changes, created_at
                    FROM buyer_qualification_history
                    WHERE organization_id = $1 AND actor_operator_id IS NOT NULL AND action = 'qualification_updated'
                      AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                    ORDER BY CAST(created_at AS TIMESTAMPTZ) DESC
                    """,
                    organization_id, period_info.start, period_info.end,
                )
                seen_q: set[tuple[str, str]] = set()
                for raw in qrows:
                    r = dict(raw)
                    actor = r["actor_operator_id"]
                    if not in_scope(actor) or (r["buyer_id"], actor) in seen_q:
                        continue
                    try:
                        changes = json.loads(r.get("changes") or "{}")
                    except (TypeError, ValueError):
                        changes = {}
                    qualified = isinstance(changes, dict) and (
                        bool(changes.get("qualified_at"))
                        or str(changes.get("qualification_status") or "").lower() in ("qualified", "verified", "approved")
                        or "purchasing_availability" in changes
                    )
                    if not qualified:
                        continue
                    seen_q.add((r["buyer_id"], actor))
                    rows.append({"operator_id": actor, "occurred_at": r["created_at"], "entity_type": "buyer", "entity_id": r["buyer_id"], "label": "Buyer qualification updated", "source_type": "buyer_qualification_history", "source_id": r["id"], "basis": "recorded"})
            elif metric == "email_replies":
                erows = await self.db.fetch(
                    """
                    SELECT id, lead_id, buyer_id, subject, from_email, received_at, recorded_by_operator_id
                    FROM email_reply_events
                    WHERE organization_id = $1
                      AND CAST(received_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(received_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                    ORDER BY CAST(received_at AS TIMESTAMPTZ) DESC
                    """,
                    organization_id, period_info.start, period_info.end,
                )
                for r in erows:
                    if not in_scope(r["recorded_by_operator_id"]):
                        continue
                    rows.append({"operator_id": r["recorded_by_operator_id"], "occurred_at": r["received_at"], "entity_type": "buyer", "entity_id": r.get("buyer_id") or r.get("lead_id"), "label": f"Email reply: {r.get('subject') or r.get('from_email') or 'buyer'}", "source_type": "email_reply", "source_id": r["id"], "basis": "recorded"})
            elif metric == "relationship_meaningful_interactions":
                mirows = await self.db.fetch(
                    """
                    SELECT id, entity_type, entity_id, source_type, logged_by_operator_id, occurred_at
                    FROM contact_meaningful_interactions
                    WHERE organization_id = $1 AND entity_type IN ('agent','buyer')
                      AND CAST(occurred_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(occurred_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                    ORDER BY CAST(occurred_at AS TIMESTAMPTZ) DESC
                    """,
                    organization_id, period_info.start, period_info.end,
                )
                for raw in mirows:
                    r = dict(raw)
                    actor = r["logged_by_operator_id"]
                    if not in_scope(actor):
                        continue
                    rows.append({"operator_id": actor, "occurred_at": r["occurred_at"], "entity_type": r["entity_type"], "entity_id": r["entity_id"], "label": f"Relationship meaningful interaction ({r['source_type']})", "source_type": "meaningful_interaction", "source_id": r["id"], "basis": "recorded"})
            else:
                rrows = await self.db.fetch(
                    """
                    SELECT h.id, h.entity_type, h.entity_id, h.previous_status, h.new_status,
                           h.changed_by_operator_id, h.created_at,
                           EXISTS (SELECT 1 FROM relationship_status_history ph
                                   WHERE ph.entity_type = h.entity_type AND ph.entity_id = h.entity_id
                                     AND ph.new_status IN ('Nurture','Active')
                                     AND CAST(ph.created_at AS TIMESTAMPTZ) < CAST(h.created_at AS TIMESTAMPTZ)) AS had_prior
                    FROM relationship_status_history h
                    WHERE h.organization_id = $1
                      AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                    ORDER BY CAST(h.created_at AS TIMESTAMPTZ) DESC
                    """,
                    organization_id, period_info.start, period_info.end,
                )
                for raw in rrows:
                    r = dict(raw)
                    actor = r["changed_by_operator_id"]
                    if not in_scope(actor):
                        continue
                    prev = str(r.get("previous_status") or "")
                    new = str(r.get("new_status") or "")
                    if prev.lower() == new.lower() or new not in ("Nurture", "Active"):
                        continue
                    kind = None
                    if metric == "relationships_reactivated" and prev == "Dormant":
                        kind = "Relationship reactivated"
                    elif metric == "relationships_progressed" and prev == "Nurture" and new == "Active":
                        kind = "Relationship progressed Nurture -> Active"
                    elif metric == "relationships_established_new" and prev in ("", "Cold", "Disqualified") and not r.get("had_prior"):
                        kind = "Relationship established"
                    if not kind:
                        continue
                    rows.append({"operator_id": actor, "occurred_at": r["created_at"], "entity_type": r["entity_type"], "entity_id": r["entity_id"], "label": kind, "source_type": "relationship_status_history", "source_id": r["id"], "basis": "recorded"})

        if rows is None:
            # Small fallback for less common metrics using only the required
            # collector sections (never the entire collector for workload/
            # relationship/drilldown-only metrics).
            if metric in (
                "unworked_overdue_count", "worked_needs_decision_count", "overdue_commitments_total",
                "overdue_events", "overdue_sms_responses", "overdue_sms_commitments",
                "parked_due_count", "overdue_relationship_maintenance",
                "active_assigned_contacts", "oldest_unworked_business_days",
                "pending_transaction_tasks", "overdue_transaction_tasks",
                "tc_coordinated_active_deals",
                "active_disposition_responsibilities",
                "historical_disposition_responsibilities",
            ):
                fallback_sections = {"workload", "relationships"}
            elif metric.startswith("relationship") or metric in ("relationships_recent_meaningful", "relationship_checkin_adherence_rate"):
                fallback_sections = {"relationships"}
            elif metric in ("calls_missing_outcome", "unattributed_calls", "legacy_calls", "contacts_missing_source", "operators_without_role_history"):
                # Calls/data-quality metrics are handled above; contacts_missing_source fallback minimal.
                fallback_sections = {"data_quality"}
            else:
                fallback_sections = {"scorecards"}
            snapshots = await load_role_snapshots(self.db, people_ids, organization_id=organization_id)
            collected = await self._collect(
                organization_id=organization_id,
                people=people,
                snapshots=snapshots,
                period=period_info,
                settings=settings,
                username_map=username_map,
                whole_org=whole_org,
                sections=fallback_sections,
                include_evidence=True,
                view="full",
            )
            rows = collected["evidence"].get(metric, [])

        rows = [dict(r) for r in rows]
        for row in rows:
            if not row.get("employee_name"):
                row["employee_name"] = people_names.get(row.get("operator_id"), "Unattributed / unknown") if row.get("operator_id") else "Unattributed / unknown"
        rows.sort(key=lambda r: str(r.get("occurred_at") or ""), reverse=True)
        total = len(rows)
        limited = rows[offset: offset + limit]
        meta = metric_metadata(metric)
        return {
            "metric": metric,
            "label": meta.get("label", metric),
            "description": meta.get("description", ""),
            "basis": meta.get("basis", "recorded"),
            "period": period_info.as_dict(),
            "items": limited,
            "total": total,
            "limit": limit,
            "offset": offset,
            "people": [
                {"operator_id": p["id"], "name": _display_name(p)} for p in people
            ] if (visible_operator_ids is None or len(visible_operator_ids) > 1) else [],
        }

    async def get_relationships(
        self,
        *,
        organization_id: Optional[str],
        visible_operator_ids: Optional[list[str]],
        selected_operator_id: Optional[str],
        is_admin: bool,
        is_manager: bool,
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> dict[str, Any]:
        perf = await self.get_performance(
            organization_id=organization_id,
            visible_operator_ids=visible_operator_ids,
            selected_operator_id=selected_operator_id,
            is_admin=is_admin,
            is_manager=is_manager,
            period=period,
            start_date=start_date,
            end_date=end_date,
            sections={"relationships"},
            view="team",
        )
        return {
            "phase4": True,
            "period": perf["period"],
            "scope": perf["scope"],
            "people": [
                {
                    "operator_id": p["operator_id"],
                    "name": p["name"],
                    "is_active": p["is_active"],
                    "current_role_labels": p["current_role_labels"],
                    "metrics": p["metrics"]["relationships"],
                    "workload_metrics": {
                        k: p["metrics"]["workload"].get(k)
                        for k in ("overdue_relationship_maintenance",)
                    },
                }
                for p in perf["people"]
            ],
            "aggregate": {
                "metrics": perf["aggregate"]["metrics"]["relationships"],
                "workload_metrics": {
                    k: perf["aggregate"]["metrics"]["workload"].get(k)
                    for k in ("overdue_relationship_maintenance",)
                },
            },
        }

    # â”€â”€ Workload health summary endpoint â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    async def get_workload_health(
        self,
        *,
        organization_id: Optional[str],
        visible_operator_ids: Optional[list[str]],
        selected_operator_id: Optional[str],
        is_admin: bool,
        is_manager: bool,
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> dict[str, Any]:
        perf = await self.get_performance(
            organization_id=organization_id,
            visible_operator_ids=visible_operator_ids,
            selected_operator_id=selected_operator_id,
            is_admin=is_admin,
            is_manager=is_manager,
            period=period,
            start_date=start_date,
            end_date=end_date,
            sections={"workload", "relationships"},
            view="team",
        )
        return {
            "phase4": True,
            "period": perf["period"],
            "scope": perf["scope"],
            "settings": perf["settings"],
            "people": [
                {
                    "operator_id": p["operator_id"],
                    "name": p["name"],
                    "is_active": p["is_active"],
                    "current_role_labels": p["current_role_labels"],
                    "metrics": p["metrics"]["workload"],
                }
                for p in perf["people"]
            ],
            "aggregate": {
                "metrics": perf["aggregate"]["metrics"]["workload"],
            },
            "notes": [
                "Workload indicators are visibility indicators for management; they never trigger automatic reassignment.",
                "Legacy allocation dates are excluded from unworked allocation SLA aging.",
                "Parked follow-ups are reported separately from overdue commitments and are not treated as negligence.",
            ],
        }

    # â”€â”€ Campaign / source / market effectiveness (4E) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    async def get_campaigns(
        self,
        *,
        organization_id: Optional[str],
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        domain: Optional[str] = None,
    ) -> dict[str, Any]:
        if not organization_id:
            raise PermissionError("Organization context is required.")
        settings = await get_analytics_settings(self.db, organization_id)
        period_info = resolve_period(
            period, settings.get("timezone"),
            start_date=start_date, end_date=end_date,
        )
        domain_filter = (domain or "all").strip().lower()
        if domain_filter not in ("all", "lead", "agent", "buyer"):
            raise ValueError("domain must be one of all, lead, agent, buyer.")

        from inventory.eligibility import restricted_sql, worked_sql

        domains = ["lead", "agent", "buyer"] if domain_filter == "all" else [domain_filter]
        # Multi-domain cohorts must not double count the same deal/financials in
        # both lead and buyer rows. Prefer lead-domain deal facts when present.
        deal_domain = "lead" if "lead" in domains else ("buyer" if "buyer" in domains else None)
        cohort_entities: list[dict[str, Any]] = []
        campaign_lists = {
            str(r["id"]): dict(r)
            for r in await self.db.fetch(
                """
                SELECT id, name, list_type, market_city, market_state,
                       campaign_role, source_channel, organization_id, deleted_at, archived_at
                FROM campaign_lists
                WHERE organization_id = $1
                """,
                organization_id,
            )
        }

        entity_domain_users: dict[str, Any] = {}
        for dm in domains:
            table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[dm]
            extra_cols = {
                "lead": "c.lead_source AS legacy_source, c.offer_price, c.offer_submitted_at, c.contract_signed_at, c.kanban_stage, c.city, c.state, NULL AS relationship_established_at, NULL AS relationship_status",
                "agent": "c.source AS legacy_source, c.licensed_city AS city, c.licensed_state AS state, c.relationship_established_at, c.connection_status AS relationship_status",
                "buyer": "COALESCE(c.origin_lead_source, c.source) AS legacy_source, c.qualified_at, c.source AS original_source, c.mailing_city AS mailing_city, c.mailing_state AS mailing_state, c.relationship_established_at, c.relationship_status",
            }[dm]
            rows = await self.db.fetch(
                f"""
                SELECT c.id, c.organization_id, c.original_campaign_list_id,
                       c.acquisition_source, c.acquisition_method,
                       COALESCE(c.acquired_at, c.created_at) AS acquired_ts,
                       c.created_at, c.deleted_at,
                       {extra_cols},
                       ws.first_outreach_completed_at,
                       {worked_sql(dm, 'c')} AS worked,
                       {restricted_sql(dm, 'c')} AS restricted,
                       EXISTS (
                           SELECT 1 FROM work_allocations wa
                           WHERE wa.entity_type = '{dm}' AND wa.entity_id = c.id
                       ) AS allocated
                FROM {table} c
                LEFT JOIN contact_work_state ws
                  ON ws.entity_type = '{dm}' AND ws.entity_id = c.id
                WHERE c.organization_id = $1
                  AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                """,
                organization_id, period_info.start, period_info.end,
            )
            for raw in rows:
                row = dict(raw)
                row["domain"] = dm
                cohort_entities.append(row)

        # Milestone flags for cohort contacts (to-date evidence).
        ids_by_domain = {
            dm: [r["id"] for r in cohort_entities if r["domain"] == dm]
            for dm in domains
        }
        human_ids: dict[str, set[str]] = {dm: set() for dm in domains}
        meaningful_ids: dict[str, set[str]] = {dm: set() for dm in domains}
        appointment_ids: dict[str, set[str]] = {dm: set() for dm in domains}
        buyer_market_rows: dict[str, list[dict[str, Any]]] = {}

        for dm in domains:
            ids = ids_by_domain.get(dm) or []
            if not ids:
                continue
            col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[dm]
            rows = await self.db.fetch(
                f"""
                SELECT DISTINCT {col} AS entity_id
                FROM call_logs
                WHERE organization_id = $1 AND {col} = ANY($2::text[])
                  AND business_outcome = ANY($3::text[])
                """,
                organization_id, ids,
                list(HUMAN_OUTCOMES),
            )
            human_ids[dm] = {r["entity_id"] for r in rows}
            mi_rows = await self.db.fetch(
                """
                SELECT DISTINCT entity_id
                FROM contact_meaningful_interactions
                WHERE organization_id = $1 AND entity_type = $2
                  AND entity_id = ANY($3::text[])
                """,
                organization_id, dm, ids,
            )
            meaningful_ids[dm] = {r["entity_id"] for r in mi_rows}
            ev_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[dm]
            ev_rows = await self.db.fetch(
                f"""
                SELECT DISTINCT {ev_col} AS entity_id
                FROM events
                WHERE organization_id = $1 AND deleted_at IS NULL
                  AND LOWER(COALESCE(event_purpose,'')) = 'appointment'
                  AND {ev_col} = ANY($2::text[])
                """,
                organization_id, ids,
            )
            appointment_ids[dm] = {r["entity_id"] for r in ev_rows}

        if "buyer" in domains and ids_by_domain.get("buyer"):
            bm_rows = await self.db.fetch(
                """
                SELECT buyer_id, city, state
                FROM buyer_markets
                WHERE buyer_id = ANY($1::text[])
                """,
                ids_by_domain["buyer"],
            )
            for raw in bm_rows:
                r = dict(raw)
                buyer_market_rows.setdefault(r["buyer_id"], []).append(r)

        lead_ids = ids_by_domain.get("lead") or []
        buyer_ids = ids_by_domain.get("buyer") or []
        deal_by_lead: dict[str, dict[str, Any]] = {}
        deal_by_buyer: dict[str, list[dict[str, Any]]] = {}
        if lead_ids or buyer_ids:
            conditions = []
            params: list[Any] = [organization_id]
            if lead_ids:
                params.append(lead_ids)
                conditions.append(f"d.lead_id = ANY(${len(params)}::text[])")
            if buyer_ids:
                params.append(buyer_ids)
                conditions.append(f"d.assignment_buyer_id = ANY(${len(params)}::text[])")
            deal_rows = await self.db.fetch(
                f"""
                SELECT d.id, d.lead_id, d.assignment_buyer_id, d.stage,
                       d.assignment_signed_at, d.closed_at, d.fell_through_at,
                       d.acquisition_purchase_price_cents,
                       d.buyer_assignment_price_cents,
                       d.expected_assignment_fee_cents,
                       d.actual_assignment_fee_cents,
                       d.actual_assignment_costs_cents,
                       COALESCE((SELECT SUM(r.amount_cents) FROM deal_receipts r
                                 WHERE r.deal_id = d.id AND r.status = 'active'), 0) AS funds_received_cents,
                       (SELECT COUNT(*) FROM deal_receipts r
                        WHERE r.deal_id = d.id AND r.status = 'active') AS receipts_count,
                       l.offer_price, l.contract_signed_at
                FROM deals d
                JOIN leads l ON l.id = d.lead_id
                WHERE d.organization_id = $1 AND ({' OR '.join(conditions)})
                """,
                *params,
            )
            for raw in deal_rows:
                r = dict(raw)
                deal_by_lead[r["lead_id"]] = r
                if r.get("assignment_buyer_id"):
                    deal_by_buyer.setdefault(r["assignment_buyer_id"], []).append(r)

        def source_info(row: dict[str, Any]) -> tuple[str, bool, str]:
            raw = (
                row.get("acquisition_source")
                or row.get("legacy_source")
                or row.get("original_source")
                or ""
            )
            canonical, normalized = _normalize_source(raw)
            return canonical, normalized, str(raw or "").strip()

        for row in cohort_entities:
            canonical, normalized, raw_label = source_info(row)
            row["source_canonical"] = canonical
            row["source_raw"] = raw_label
            row["source_normalized"] = normalized
            cid = row.get("original_campaign_list_id")
            row["campaign"] = campaign_lists.get(str(cid)) if cid else None
            if row["domain"] == "lead":
                row["human_contact"] = row["id"] in human_ids["lead"]
                row["meaningful"] = row["id"] in meaningful_ids["lead"]
                row["appointment_booked"] = row["id"] in appointment_ids["lead"]
                row["offer"] = bool(row.get("offer_submitted_at"))
                row["contract"] = bool(row.get("contract_signed_at"))
                deal = deal_by_lead.get(row["id"])
                row["assignment"] = bool(deal and deal.get("assignment_signed_at"))
                row["closed"] = bool(deal and deal.get("closed_at"))
                row["deal"] = deal
            elif row["domain"] == "agent":
                row["human_contact"] = row["id"] in human_ids["agent"]
                row["meaningful"] = row["id"] in meaningful_ids["agent"]
                row["appointment_booked"] = row["id"] in appointment_ids["agent"]
                row["relationship"] = bool(
                    row.get("relationship_established_at")
                    or str(row.get("relationship_status") or "") in ("Nurture", "Active")
                )
            else:
                row["human_contact"] = row["id"] in human_ids["buyer"]
                row["meaningful"] = row["id"] in meaningful_ids["buyer"]
                row["appointment_booked"] = row["id"] in appointment_ids["buyer"]
                row["qualified"] = bool(row.get("qualified_at"))
                row["relationship"] = bool(
                    row.get("relationship_established_at")
                    or str(row.get("relationship_status") or "") in ("Nurture", "Active")
                )
                deals = deal_by_buyer.get(row["id"]) or []
                row["assignment"] = any(d.get("assignment_signed_at") for d in deals)
                row["closed"] = any(d.get("closed_at") for d in deals)
                row["deal"] = deals[0] if deals else None

        # Import batch counts (row-level, not unique contacts)
        batch_rows = await self.db.fetch(
            """
            SELECT campaign_list_id, entity_type,
                   SUM(rows_received) AS rows_received,
                   SUM(created_count) AS created_count,
                   SUM(matched_existing_count) AS matched_existing_count,
                   SUM(duplicate_count) AS duplicate_count,
                   SUM(invalid_count) AS invalid_count
            FROM campaign_import_batches
            WHERE organization_id = $1
              AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
              AND ($4::text = 'all' OR entity_type = $4::text)
            GROUP BY campaign_list_id, entity_type
            """,
            organization_id, period_info.start, period_info.end, domain_filter,
        )
        batches_by_campaign: dict[str, dict[str, int]] = {}
        batch_totals = {"rows_received": 0, "created_count": 0, "matched_existing_count": 0, "duplicate_count": 0, "invalid_count": 0}
        for raw in batch_rows:
            r = dict(raw)
            cid = r["campaign_list_id"]
            bucket = batches_by_campaign.setdefault(cid, {k: 0 for k in batch_totals})
            for k in batch_totals:
                val = int(r.get(k) or 0)
                bucket[k] += val
                batch_totals[k] += val

        exposures_rows = await self.db.fetch(
            """
            SELECT campaign_list_id, COUNT(*) AS count
            FROM campaign_memberships
            WHERE organization_id = $1
              AND CAST(added_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(added_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
              AND campaign_list_id IS NOT NULL
              AND ($4::text = 'all' OR entity_type = $4::text)
            GROUP BY campaign_list_id
            """,
            organization_id, period_info.start, period_info.end, domain_filter,
        )
        exposures_by_campaign = {r["campaign_list_id"]: int(r["count"] or 0) for r in exposures_rows}

        def empty_agg(extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
            base = {
                "contacts": 0,
                "leads": 0,
                "agents": 0,
                "buyers": 0,
                "allocated": 0,
                "worked": 0,
                "relationships": 0,
                "restricted": 0,
                "archived_or_trashed": 0,
                "human_contacted": 0,
                "meaningful": 0,
                "appointments_booked": 0,
                "offers": 0,
                "contracts_signed": 0,
                "buyers_qualified": 0,
                "assignments_secured": 0,
                "deals_closed": 0,
                "acquisition_contract_value_cents": 0,
                "actual_assignment_fee_cents": 0,
                "expected_assignment_fee_cents": 0,
                "funds_received_cents": 0,
                "actual_fee_known_count": 0,
                "actual_fee_unknown_count": 0,
                "expected_fee_known_count": 0,
                "expected_fee_unknown_count": 0,
                "funds_received_known_count": 0,
                "funds_received_unknown_count": 0,
                "days_contract_to_assignment_sum": 0.0,
                "days_contract_to_assignment_n": 0,
                "days_contract_to_close_sum": 0.0,
                "days_contract_to_close_n": 0,
                "source_normalized_count": 0,
                "source_unknown_count": 0,
                "raw_sources": {},
            }
            if extra:
                base.update(extra)
            return base

        def add_entity(agg: dict[str, Any], row: dict[str, Any]) -> None:
            agg["contacts"] += 1
            agg[f"{row['domain']}s"] += 1
            if row.get("allocated"):
                agg["allocated"] += 1
            if row.get("worked"):
                agg["worked"] += 1
            if row.get("relationship"):
                agg["relationships"] += 1
            if row.get("restricted"):
                agg["restricted"] += 1
            if row.get("deleted_at"):
                agg["archived_or_trashed"] += 1
            if row.get("human_contact"):
                agg["human_contacted"] += 1
            if row.get("meaningful"):
                agg["meaningful"] += 1
            if row.get("appointment_booked"):
                agg["appointments_booked"] += 1
            if row["domain"] == "lead":
                if row.get("offer"):
                    agg["offers"] += 1
                if row.get("contract"):
                    agg["contracts_signed"] += 1
                    offer_price = int(row.get("offer_price") or 0)
                    agg["acquisition_contract_value_cents"] += offer_price
                deal = row.get("deal")
                if deal and deal_domain == "lead":
                    if deal.get("assignment_signed_at"):
                        agg["assignments_secured"] += 1
                        d_assign = _days_between(row.get("contract_signed_at"), deal.get("assignment_signed_at"))
                        if d_assign is not None:
                            agg["days_contract_to_assignment_sum"] += d_assign
                            agg["days_contract_to_assignment_n"] += 1
                    if deal.get("closed_at"):
                        agg["deals_closed"] += 1
                        d_close = _days_between(row.get("contract_signed_at"), deal.get("closed_at"))
                        if d_close is not None:
                            agg["days_contract_to_close_sum"] += d_close
                            agg["days_contract_to_close_n"] += 1
                    if deal.get("assignment_signed_at") or deal.get("closed_at"):
                        expected = deal.get("expected_assignment_fee_cents")
                        actual = deal.get("actual_assignment_fee_cents")
                        if expected is not None:
                            agg["expected_assignment_fee_cents"] += int(expected)
                            agg["expected_fee_known_count"] += 1
                        else:
                            agg["expected_fee_unknown_count"] += 1
                        if actual is not None:
                            agg["actual_assignment_fee_cents"] += int(actual)
                            agg["actual_fee_known_count"] += 1
                        else:
                            agg["actual_fee_unknown_count"] += 1
                        if int(deal.get("receipts_count") or 0) > 0:
                            agg["funds_received_cents"] += int(deal.get("funds_received_cents") or 0)
                            agg["funds_received_known_count"] += 1
                        else:
                            agg["funds_received_unknown_count"] += 1
            elif row["domain"] == "buyer":
                if row.get("qualified"):
                    agg["buyers_qualified"] += 1
                deal = row.get("deal")
                if deal and deal_domain == "buyer":
                    if row.get("assignment"):
                        agg["assignments_secured"] += 1
                    if row.get("closed"):
                        agg["deals_closed"] += 1
                    if deal.get("assignment_signed_at") or deal.get("closed_at"):
                        expected = deal.get("expected_assignment_fee_cents")
                        actual = deal.get("actual_assignment_fee_cents")
                        if expected is not None:
                            agg["expected_assignment_fee_cents"] += int(expected)
                            agg["expected_fee_known_count"] += 1
                        else:
                            agg["expected_fee_unknown_count"] += 1
                        if actual is not None:
                            agg["actual_assignment_fee_cents"] += int(actual)
                            agg["actual_fee_known_count"] += 1
                        else:
                            agg["actual_fee_unknown_count"] += 1
                        if int(deal.get("receipts_count") or 0) > 0:
                            agg["funds_received_cents"] += int(deal.get("funds_received_cents") or 0)
                            agg["funds_received_known_count"] += 1
                        else:
                            agg["funds_received_unknown_count"] += 1
            raw = row.get("source_raw") or "(blank)"
            raws = agg["raw_sources"]
            raws[raw] = int(raws.get(raw, 0)) + 1
            if row.get("source_canonical") == "Unknown" or not row.get("source_normalized"):
                agg["source_unknown_count"] += 1
            elif row.get("source_normalized"):
                agg["source_normalized_count"] += 1

        def finalize_agg(agg: dict[str, Any]) -> dict[str, Any]:
            out = dict(agg)
            def completeness_value(cents_key: str, known_key: str, unknown_key: str) -> tuple[Optional[float], dict[str, Any]]:
                known = int(out.pop(known_key, 0) or 0)
                unknown = int(out.pop(unknown_key, 0) or 0)
                cents = out.pop(cents_key, 0)
                if known == 0 and unknown > 0:
                    return None, {"known_count": known, "unknown_count": unknown, "completeness": "unknown"}
                if known == 0 and unknown == 0:
                    return 0.0, {"known_count": 0, "unknown_count": 0, "completeness": "not_applicable"}
                return _money_dollars(cents), {
                    "known_count": known,
                    "unknown_count": unknown,
                    "completeness": "partial" if unknown > 0 else "complete",
                }

            expected_val, expected_meta = completeness_value(
                "expected_assignment_fee_cents", "expected_fee_known_count", "expected_fee_unknown_count"
            )
            actual_val, actual_meta = completeness_value(
                "actual_assignment_fee_cents", "actual_fee_known_count", "actual_fee_unknown_count"
            )
            funds_val, funds_meta = completeness_value(
                "funds_received_cents", "funds_received_known_count", "funds_received_unknown_count"
            )
            out["acquisition_contract_value"] = _money_dollars(out.pop("acquisition_contract_value_cents", None))
            out["expected_assignment_fee"] = expected_val
            out["actual_assignment_fee"] = actual_val
            out["funds_received"] = funds_val
            out["financial_completeness"] = {
                "expected_assignment_fee": expected_meta,
                "actual_assignment_fee": actual_meta,
                "funds_received": funds_meta,
            }
            out["financial_basis"] = "cohort_lifetime_to_date"
            n_a = out.pop("days_contract_to_assignment_n", 0)
            s_a = out.pop("days_contract_to_assignment_sum", 0.0)
            n_c = out.pop("days_contract_to_close_n", 0)
            s_c = out.pop("days_contract_to_close_sum", 0.0)
            out["avg_days_contract_to_assignment"] = round(s_a / n_a, 2) if n_a else None
            out["avg_days_contract_to_close"] = round(s_c / n_c, 2) if n_c else None
            out["worked_rate"] = round(out["worked"] / out["contacts"], 4) if out["contacts"] else None
            out["contract_rate"] = round(out["contracts_signed"] / out["contacts"], 4) if out["contacts"] else None
            return out

        # Aggregate sources
        sources_map: dict[str, dict[str, Any]] = {}
        for row in cohort_entities:
            canonical = row["source_canonical"]
            agg = sources_map.get(canonical)
            if agg is None:
                agg = empty_agg({
                    "source": canonical,
                    "normalized": bool(row.get("source_normalized")),
                    "raw_labels": [],
                })
                sources_map[canonical] = agg
            add_entity(agg, row)
            if row.get("source_raw") not in agg["raw_labels"]:
                agg["raw_labels"].append(row.get("source_raw") or "(blank)")
        sources = sorted(
            (finalize_agg(a) for a in sources_map.values()),
            key=lambda r: (-r["contacts"], r["source"]),
        )

        # Aggregate campaigns (original acquisition campaign)
        campaigns_map: dict[str, dict[str, Any]] = {}
        for row in cohort_entities:
            cid = str(row.get("original_campaign_list_id") or "__unattributed__")
            campaign = row.get("campaign") or {}
            agg = campaigns_map.get(cid)
            if agg is None:
                agg = empty_agg({
                    "campaign_id": None if cid == "__unattributed__" else cid,
                    "campaign_name": campaign.get("name") or ("Unknown / no original campaign" if cid == "__unattributed__" else cid),
                    "campaign_role": campaign.get("campaign_role"),
                    "source_channel": campaign.get("source_channel"),
                    "campaign_market": _market_label(campaign.get("market_city"), campaign.get("market_state")),
                    "imported_rows_received": 0,
                    "imported_created": 0,
                    "matched_existing": 0,
                    "duplicates": 0,
                    "invalid": 0,
                    "sourcing_exposures": 0,
                    "original_attribution": cid != "__unattributed__",
                })
                campaigns_map[cid] = agg
            add_entity(agg, row)
        # Include import batches whose campaign had no cohort entities
        for cid, b in batches_by_campaign.items():
            agg = campaigns_map.get(cid)
            if agg is None:
                campaign = campaign_lists.get(cid) or {}
                agg = empty_agg({
                    "campaign_id": cid,
                    "campaign_name": campaign.get("name") or cid,
                    "campaign_role": campaign.get("campaign_role"),
                    "source_channel": campaign.get("source_channel"),
                    "campaign_market": _market_label(campaign.get("market_city"), campaign.get("market_state")),
                    "imported_rows_received": 0,
                    "imported_created": 0,
                    "matched_existing": 0,
                    "duplicates": 0,
                    "invalid": 0,
                    "sourcing_exposures": 0,
                    "original_attribution": True,
                })
                campaigns_map[cid] = agg
            agg["imported_rows_received"] += b["rows_received"]
            agg["imported_created"] += b["created_count"]
            agg["matched_existing"] += b["matched_existing_count"]
            agg["duplicates"] += b["duplicate_count"]
            agg["invalid"] += b["invalid_count"]
        for cid, agg in campaigns_map.items():
            agg["sourcing_exposures"] = exposures_by_campaign.get(cid, 0)
        campaigns = sorted(
            (finalize_agg(a) for a in campaigns_map.values()),
            key=lambda r: (-r["contacts"], str(r.get("campaign_name") or "")),
        )

        # Market dimensions (non-additive across buyer purchasing markets)
        market_buckets: dict[tuple[str, str], dict[str, Any]] = {}

        def touch_market(dimension: str, label: str, row: dict[str, Any]) -> None:
            if not label or label == "Unknown":
                return
            key = (dimension, label)
            agg = market_buckets.get(key)
            if agg is None:
                agg = empty_agg({"dimension": dimension, "market": label, "non_additive": dimension == "buyer_purchasing"})
                market_buckets[key] = agg
            add_entity(agg, row)

        for row in cohort_entities:
            dm = row["domain"]
            if dm == "lead":
                touch_market("property", _market_label(row.get("city"), row.get("state")), row)
            if dm == "agent":
                touch_market("agent_service", _market_label(row.get("city"), row.get("state")), row)
            if dm == "buyer":
                for bm in buyer_market_rows.get(row["id"], []):
                    touch_market("buyer_purchasing", _market_label(bm.get("city"), bm.get("state")), row)
            campaign = row.get("campaign") or {}
            touch_market("campaign", _market_label(campaign.get("market_city"), campaign.get("market_state")), row)
        # Campaign markets from batch-only campaigns
        for cid in batches_by_campaign:
            campaign = campaign_lists.get(cid) or {}
            label = _market_label(campaign.get("market_city"), campaign.get("market_state"))
            if label and label != "Unknown":
                key = ("campaign", label)
                if key not in market_buckets:
                    market_buckets[key] = empty_agg({"dimension": "campaign", "market": label, "non_additive": False})
        markets = sorted(
            (finalize_agg(a) for a in market_buckets.values()),
            key=lambda r: (r["dimension"], -r["contacts"], r["market"]),
        )

        summary_agg = empty_agg()
        seen_ids: set[tuple[str, str]] = set()
        for row in cohort_entities:
            dedupe_key = (row["domain"], row["id"])
            if dedupe_key in seen_ids:
                continue
            seen_ids.add(dedupe_key)
            add_entity(summary_agg, row)
        summary = finalize_agg(summary_agg)
        summary.update({
            "imported_rows_received": batch_totals["rows_received"],
            "imported_created": batch_totals["created_count"],
            "matched_existing": batch_totals["matched_existing_count"],
            "duplicates": batch_totals["duplicate_count"],
            "invalid": batch_totals["invalid_count"],
            "sourcing_exposures": sum(exposures_by_campaign.values()),
        })

        return {
            "phase4": True,
            "period": period_info.as_dict(),
            "domain": domain_filter,
            "summary": summary,
            "sources": sources,
            "campaigns": campaigns,
            "markets": markets,
            "org_totals": {
                "contacts": summary["contacts"],
                "leads": summary["leads"],
                "agents": summary["agents"],
                "buyers": summary["buyers"],
            },
            "non_additive_markets": True,
            "financial_basis": "cohort_lifetime_to_date",
            "financial_period_note": (
                "Campaign/source/market financial aggregates are cohort-lifetime-to-date from the authoritative "
                "active receipt ledger and closed/assigned deal milestones. Reporting-period financial transactions "
                "(receipts by receipt date, closed deals in period) are reported on Performance and Dashboard."
            ),
            "notes": [
                "Original acquisition campaign/source receives primary acquisition attribution; later campaign memberships are separate sourcing exposures.",
                "Rediscovery does not overwrite original campaign or inflate unique cohort contacts.",
                "Import batch counts are row-level (created, matched-existing, duplicate, invalid); unique cohort contacts are deduplicated separately.",
                "Market breakdowns are non-additive when buyers belong to multiple purchasing markets; organization totals are deduplicated.",
                "Campaign market, property market, agent service market and buyer purchasing markets are distinct dimensions.",
                "Deal counts/financials are counted once per deal (lead domain preferred in multi-domain cohorts); buyer rows do not duplicate them.",
                "Campaign financial totals are cohort-lifetime-to-date, not reporting-period transactions; unknown values stay unknown with known/unknown completeness counts.",
                "Purchase price is acquisition contract value, not revenue. ROI/ROAS is not calculated because authoritative campaign costs are not available.",
            ],
        }

    # â”€â”€ Acquisition cohort effectiveness (4E) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
    async def get_cohorts(
        self,
        *,
        organization_id: Optional[str],
        period: str = "this_month",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        window_days: Optional[int] = None,
        domain: Optional[str] = None,
    ) -> dict[str, Any]:
        if not organization_id:
            raise PermissionError("Organization context is required.")
        settings = await get_analytics_settings(self.db, organization_id)
        period_info = resolve_period(
            period, settings.get("timezone"),
            start_date=start_date, end_date=end_date,
        )
        allowed_windows = settings.get("cohort_windows") or [30, 60, 90]
        if window_days is None:
            window_days = int(allowed_windows[0])
        window_days = int(window_days)
        if window_days < 1 or window_days > 365:
            raise ValueError("window_days must be between 1 and 365.")
        domain_filter = (domain or "all").strip().lower()
        if domain_filter not in ("all", "lead", "agent", "buyer"):
            raise ValueError("domain must be one of all, lead, agent, buyer.")
        domains = ["lead", "agent", "buyer"] if domain_filter == "all" else [domain_filter]
        now = datetime.now(timezone.utc)
        window_delta = timedelta(days=window_days)

        result_domains: dict[str, Any] = {}
        total_acquired = 0
        total_matured = 0
        total_immature = 0
        by_domain: dict[str, dict[str, int]] = {}
        for dm in domains:
            table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[dm]
            id_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[dm]
            rows = await self.db.fetch(
                f"""
                SELECT c.id, COALESCE(c.acquired_at, c.created_at) AS acquired_ts
                FROM {table} c
                WHERE c.organization_id = $1
                  AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                  AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                """,
                organization_id, period_info.start, period_info.end,
            )
            cohort: dict[str, datetime] = {}
            for r in rows:
                acquired_dt = _parse_dt(r.get("acquired_ts"))
                if acquired_dt:
                    cohort[r["id"]] = acquired_dt
            ids = list(cohort.keys())
            acquired = len(ids)
            matured_contacts = sum(1 for dt in cohort.values() if dt + window_delta <= now)
            immature_contacts = acquired - matured_contacts
            milestone_keys = [
                "first_outreach", "human_contact", "meaningful", "appointment_booked",
                "offers", "contracts_signed", "buyers_qualified",
                "relationships_established", "assignments_secured", "deals_closed",
            ]
            milestone_sets: dict[str, set[str]] = {k: set() for k in milestone_keys}
            if ids:
                def within(contact_id: str, raw_ts: Any) -> bool:
                    acquired_dt = cohort.get(contact_id)
                    dt = _parse_dt(raw_ts)
                    if not acquired_dt or not dt:
                        return False
                    # Comparable fixed window: each contact is observed exactly
                    # window_days from its own acquisition date (capped at now).
                    return dt <= min(now, acquired_dt + window_delta)

                ws_rows = await self.db.fetch(
                    """
                    SELECT entity_id, first_outreach_completed_at
                    FROM contact_work_state
                    WHERE entity_type = $1 AND entity_id = ANY($2::text[])
                      AND first_outreach_completed_at IS NOT NULL
                    """,
                    dm, ids,
                )
                for r in ws_rows:
                    if within(r["entity_id"], r.get("first_outreach_completed_at")):
                        milestone_sets["first_outreach"].add(r["entity_id"])
                call_rows = await self.db.fetch(
                    f"""
                    SELECT DISTINCT {id_col} AS entity_id, created_at, business_outcome
                    FROM call_logs
                    WHERE organization_id = $1 AND {id_col} = ANY($2::text[])
                      AND business_outcome = ANY($3::text[])
                    """,
                    organization_id, ids, list(HUMAN_OUTCOMES),
                )
                for r in call_rows:
                    if within(r["entity_id"], r.get("created_at")):
                        milestone_sets["human_contact"].add(r["entity_id"])
                mi_rows = await self.db.fetch(
                    """
                    SELECT entity_id, occurred_at
                    FROM contact_meaningful_interactions
                    WHERE organization_id = $1 AND entity_type = $2
                      AND entity_id = ANY($3::text[])
                    """,
                    organization_id, dm, ids,
                )
                for r in mi_rows:
                    if within(r["entity_id"], r.get("occurred_at")):
                        milestone_sets["meaningful"].add(r["entity_id"])
                ev_rows = await self.db.fetch(
                    f"""
                    SELECT {id_col} AS entity_id, COALESCE(booked_at, created_at) AS occurred_at
                    FROM events
                    WHERE organization_id = $1 AND deleted_at IS NULL
                      AND LOWER(COALESCE(event_purpose,'')) = 'appointment'
                      AND {id_col} = ANY($2::text[])
                    """,
                    organization_id, ids,
                )
                for r in ev_rows:
                    if within(r["entity_id"], r.get("occurred_at")):
                        milestone_sets["appointment_booked"].add(r["entity_id"])
                if dm == "lead":
                    lead_rows = await self.db.fetch(
                        """
                        SELECT id, offer_submitted_at, contract_signed_at
                        FROM leads WHERE organization_id = $1 AND id = ANY($2::text[])
                        """,
                        organization_id, ids,
                    )
                    for r in lead_rows:
                        if within(r["id"], r.get("offer_submitted_at")):
                            milestone_sets["offers"].add(r["id"])
                        if within(r["id"], r.get("contract_signed_at")):
                            milestone_sets["contracts_signed"].add(r["id"])
                elif dm == "buyer":
                    buyer_rows = await self.db.fetch(
                        """
                        SELECT id, qualified_at, relationship_established_at
                        FROM buyers WHERE organization_id = $1 AND id = ANY($2::text[])
                        """,
                        organization_id, ids,
                    )
                    for r in buyer_rows:
                        if within(r["id"], r.get("qualified_at")):
                            milestone_sets["buyers_qualified"].add(r["id"])
                        if within(r["id"], r.get("relationship_established_at")):
                            milestone_sets["relationships_established"].add(r["id"])
                else:  # agent
                    agent_rows = await self.db.fetch(
                        """
                        SELECT id, relationship_established_at
                        FROM agents WHERE organization_id = $1 AND id = ANY($2::text[])
                        """,
                        organization_id, ids,
                    )
                    for r in agent_rows:
                        if within(r["id"], r.get("relationship_established_at")):
                            milestone_sets["relationships_established"].add(r["id"])
                if dm in ("lead", "buyer"):
                    deal_rows = await self.db.fetch(
                        """
                        SELECT lead_id, assignment_buyer_id, assignment_signed_at, closed_at
                        FROM deals
                        WHERE organization_id = $1
                          AND (lead_id = ANY($2::text[]) OR assignment_buyer_id = ANY($2::text[]))
                        """,
                        organization_id, ids,
                    )
                    for r in deal_rows:
                        target_id = r["lead_id"] if dm == "lead" else r.get("assignment_buyer_id")
                        if not target_id or target_id not in cohort:
                            continue
                        # Only assignment transactions have assignment seconds;
                        # closed deals count once per domain contact (no
                        # cross-domain totals are summed below).
                        if r.get("assignment_signed_at") and within(target_id, r.get("assignment_signed_at")):
                            milestone_sets["assignments_secured"].add(target_id)
                        if r.get("closed_at") and within(target_id, r.get("closed_at")):
                            milestone_sets["deals_closed"].add(target_id)
            milestones = {k: len(milestone_sets[k]) for k in milestone_keys}
            rates = {
                k: (round(v / acquired, 4) if acquired else None)
                for k, v in milestones.items()
            }
            result_domains[dm] = {
                "domain": dm,
                "acquired": acquired,
                "matured_contacts": matured_contacts,
                "immature_contacts": immature_contacts,
                "fully_matured": matured_contacts == acquired and acquired > 0,
                "milestones": milestones,
                "rates": rates,
                "pending": {k: max(0, acquired - v) for k, v in milestones.items()},
            }
            total_acquired += acquired
            total_matured += matured_contacts
            total_immature += immature_contacts
            by_domain[dm] = {
                "acquired": acquired,
                "matured_contacts": matured_contacts,
                "immature_contacts": immature_contacts,
            }
        all_matured = total_immature == 0 and total_acquired > 0
        partially_matured = total_matured > 0 and total_immature > 0
        observe_until = (datetime.fromisoformat(period_info.end) + window_delta).isoformat()
        return {
            "phase4": True,
            "period": period_info.as_dict(),
            "window_days": window_days,
            "allowed_windows": allowed_windows,
            "cohort_start_date": period_info.start_date,
            "cohort_end_date": period_info.end_date,
            "observe_until": observe_until,
            "matured": all_matured,
            "immature": not all_matured,
            "partially_matured": partially_matured,
            "elapsed_days": int((now - datetime.fromisoformat(period_info.end)).total_seconds() // 86400),
            "cohort_immature": not all_matured,
            "pending_outcomes": (
                "Each contact is observed for the full window from its own acquisition date; some contacts remain immature."
                if not all_matured else
                "Every contact in this cohort has a complete observation window."
            ),
            "domains": result_domains,
            # Cross-domain denominators are intentionally NOT combined: seller,
            # agent and buyer cohorts have different conversion bases and deals
            # can appear in both lead and buyer domains. Use per-domain blocks.
            "totals": {
                "acquired": total_acquired,
                "matured_contacts": total_matured,
                "immature_contacts": total_immature,
                "by_domain": by_domain,
            },
            "notes": [
                "Each contact is observed for exactly the selected window (30/60/90 days) from its own acquisition date, capped at now.",
                "Per-domain rates use that domain's deduplicated acquisition cohort as denominator; cross-domain denominators are never combined.",
                "Deal milestones are reported separately per lead and buyer domain and are not summed across domains.",
                "Immature contacts are explicit; materially incomplete cohorts must not be compared directly with matured cohorts.",
                "Purely event-period productivity ratios remain on the Performance scorecards and are not mixed with cohort conversion.",
            ],
        }


SOURCE_ALIASES: dict[str, str] = {
    "zillow": "Zillow",
    "zillow.com": "Zillow",
    "homes.com": "Homes.com",
    "homescom": "Homes.com",
    "propwire": "PropWire",
    "propwire buyers": "PropWire",
    "propwire seller prospects": "PropWire",
    "facebook": "Facebook",
    "facebook lead ads": "Facebook",
    "facebook_leads": "Facebook",
    "website": "Website",
    "web form": "Website",
    "manual": "Manual",
    "referral": "Referral",
    "agent listing": "Agent Listing",
    "agent_listing": "Agent Listing",
    "agent listings": "Agent Listing",
    "off market": "Off Market",
    "off-market": "Off Market",
    "off_market": "Off Market",
    "csv import": "CSV Import",
    "csv_import": "CSV Import",
    "import": "CSV Import",
}


def _normalize_source(raw: Any) -> tuple[str, bool]:
    """Conservative source normalization preserving raw value at call sites.

    Returns (canonical_label, normalized). Recognized aliases normalize to a
    canonical label; unrecognized raw labels are preserved and marked unknown.
    """
    text = str(raw or "").strip()
    if not text:
        return "Unknown", False
    key = " ".join(text.lower().split())
    if key in SOURCE_ALIASES:
        return SOURCE_ALIASES[key], True
    for token, canonical in (
        ("zillow", "Zillow"),
        ("homes.com", "Homes.com"),
        ("propwire", "PropWire"),
        ("facebook", "Facebook"),
    ):
        if token in key:
            return canonical, True
    return text, False


def _market_label(city: Any, state: Any) -> str:
    c = str(city or "").strip()
    s = str(state or "").strip().upper()
    if c and s:
        return f"{c}, {s}"
    if s:
        return s
    if c:
        return c
    return "Unknown"


def _money_dollars(cents: Any) -> Optional[float]:
    if cents is None:
        return None
    return cents_to_dollars(int(cents))


def _current_roles(snapshots: list[dict[str, Any]]) -> list[str]:
    if not snapshots:
        return []
    active = [s for s in snapshots if not s.get("effective_to")]
    if active:
        active.sort(key=lambda s: str(s.get("effective_from") or ""), reverse=True)
        return role_families_for_snapshot(active[0])
    latest = sorted(snapshots, key=lambda s: str(s.get("effective_from") or ""), reverse=True)[0]
    return role_families_for_snapshot(latest)


def _snapshot_covers(snapshot: dict[str, Any], at_iso: str) -> bool:
    start = _parse_dt(snapshot.get("effective_from"))
    end = _parse_dt(snapshot.get("effective_to")) if snapshot.get("effective_to") else None
    at = _parse_dt(at_iso)
    if not start or not at:
        return False
    return start <= at and (end is None or at < end)


def username_to_id_for(
    raw: Any,
    people_username_map: dict[str, str],
    people_set: set[str],
    org_username_map: dict[str, str],
) -> Optional[str]:
    if not raw:
        return None
    text = str(raw).strip()
    if text in people_set:
        return text
    lowered = text.lower()
    mapped = people_username_map.get(lowered) or org_username_map.get(lowered)
    return mapped if mapped in people_set else None

