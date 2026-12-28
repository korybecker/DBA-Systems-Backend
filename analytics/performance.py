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
from core.money import cents_to_dollars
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

    # ── Scope resolution ───────────────────────────────────────────────────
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

    # ── Fact collection ────────────────────────────────────────────────────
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
    ) -> dict[str, Any]:
        people_ids = [p["id"] for p in people]
        people_set = set(people_ids)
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

        # ── Calls ──────────────────────────────────────────────────────────
        call_rows = await self.db.fetch(
            """
            SELECT id, call_sid, created_at, direction, duration, disposition,
                   business_outcome, outcome_state, outbound_dispatch_state,
                   provider_status, initiated_by_operator_id,
                   answered_by_operator_id, operator_id AS legacy_operator_id,
                   lead_id, agent_id, buyer_id
            FROM call_logs
            WHERE organization_id = $1
              AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            """,
            organization_id,
            period.start,
            period.end,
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
                    "label": f"Human contact: {outcome.replace('_', ' ')}",
                    "source_type": "call_log", "source_id": row["id"],
                })

        for oid, contacts in attempted_contacts.items():
            overall[oid]["contacts_worked"] = len(contacts)
            for role in role_seen[oid] or {ROLE_UNSPECIFIED}:
                bucket = role_counts[oid].setdefault(role, _empty_counts())
                bucket["contacts_worked"] = len(contacts)

        # ── 1:1 SMS ────────────────────────────────────────────────────────
        sms_rows = await self.db.fetch(
            """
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
            """,
            organization_id,
            period.start,
            period.end,
        )
        for raw in sms_rows:
            row = dict(raw)
            actor = row.get("sender_operator_id")
            if actor in people_set:
                apply(actor, row.get("created_at"), "sms_1to1_sent")

        # ── Meaningful conversations ───────────────────────────────────────
        mi_rows = await self.db.fetch(
            """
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
            """,
            organization_id,
            period.start,
            period.end,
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

        # ── Appointments and reschedules ───────────────────────────────────
        event_rows = await self.db.fetch(
            """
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
            """,
            organization_id,
            period.start,
            period.end,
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
        resched_rows = await self.db.fetch(
            """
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
            """,
            organization_id,
            period.start,
            period.end,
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

        # ── Acquisition milestones (draft / offer / contract) ──────────────
        # ── Acquisition milestones (earliest evidence per lead/stage) ─────
        # Milestones are deduplicated across periods, corrections, repeated
        # transitions and multiple contributors: only the earliest recorded
        # achievement per lead + stage counts, in the period it occurred.
        stage_rows = await self.db.fetch(
            """
            SELECT DISTINCT ON (lsh.lead_id, lsh.to_stage)
                   lsh.id, lsh.lead_id, lsh.to_stage, lsh.operator_id,
                   lsh.changed_at, l.organization_id, l.offer_price,
                   l.draft_sent_at, l.offer_submitted_at, l.contract_signed_at
            FROM lead_stage_history lsh
            JOIN leads l ON l.id = lsh.lead_id
            WHERE l.organization_id = $1
              AND lsh.to_stage IN ('Draft Sent', 'Offer Submitted', 'Under Contract')
            ORDER BY lsh.lead_id, lsh.to_stage,
                     CAST(lsh.changed_at AS TIMESTAMPTZ) ASC, lsh.id ASC
            """,
            organization_id,
        )
        all_contribs = await self.db.fetch(
            """
            SELECT rc.id, rc.lead_id, rc.entity_id, rc.operator_id,
                   rc.contribution_type, rc.occurred_at, rc.source_type,
                   rc.source_id, rc.attribution_basis
            FROM relationship_contributions rc
            WHERE rc.organization_id = $1
              AND rc.contribution_type IN ('acquisition_contract_secured','draft_sent','offer_submitted')
            ORDER BY CAST(rc.occurred_at AS TIMESTAMPTZ) ASC, rc.id ASC
            """,
            organization_id,
        )
        all_org_operator_ids = set(username_map.values())

        def resolve_actor_global(raw_ref: Any) -> Optional[str]:
            if not raw_ref:
                return None
            ref = str(raw_ref)
            if ref in all_org_operator_ids:
                return ref
            return username_map.get(ref.strip().lower())

        contrib_by_lead_stage: dict[tuple[str, str], dict[str, Any]] = {}
        for raw in all_contribs:
            row = dict(raw)
            resolved = resolve_actor_global(row.get("operator_id"))
            if resolved:
                row["_resolved_operator_id"] = resolved
                contrib_by_lead_stage.setdefault(
                    (row.get("lead_id") or row.get("entity_id"), row["contribution_type"]), row
                )

        # Leads with timestamps but no restricting stage history at all for a
        # given milestone. Query all leads with any milestone timestamp.
        lead_ts_rows = await self.db.fetch(
            """
            SELECT l.id, l.organization_id, l.offer_price, l.draft_sent_at,
                   l.offer_submitted_at, l.contract_signed_at
            FROM leads l
            WHERE l.organization_id = $1
              AND (l.draft_sent_at IS NOT NULL OR l.offer_submitted_at IS NOT NULL OR l.contract_signed_at IS NOT NULL)
            """,
            organization_id,
        )

        stage_map = {"Draft Sent": "drafts_sent", "Offer Submitted": "offers_submitted", "Under Contract": "contracts_signed"}
        events_by_lead_stage: dict[tuple[str, str], dict[str, Any]] = {}
        for raw in stage_rows:
            row = dict(raw)
            stage = row["to_stage"]
            key = (row["lead_id"], stage)
            actor = resolve_actor_global(row.get("operator_id"))
            basis = "recorded" if actor else "unattributed"
            if stage == "Under Contract":
                contrib = contrib_by_lead_stage.get((row["lead_id"], "acquisition_contract_secured"))
                if contrib:
                    actor = contrib["_resolved_operator_id"]
                    basis = contrib.get("attribution_basis") or "recorded"
                # No importer/offer/current-owner fallback: historical system
                # transitions without recorded evidence stay unattributed.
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
                "source_id": row["id"],
                "source_type": "lead_stage_history",
            }
        existing_keys = set((lead_id, stage) for (lead_id, stage) in events_by_lead_stage.keys())
        # Only fall back to lead timestamp when no stage history ever existed
        # for that lead+stage.
        stage_history_keys = existing_keys
        for raw in lead_ts_rows:
            row = dict(raw)
            ts_map = {
                "Draft Sent": row.get("draft_sent_at"),
                "Offer Submitted": row.get("offer_submitted_at"),
                "Under Contract": row.get("contract_signed_at"),
            }
            for stage, ts in ts_map.items():
                if not ts:
                    continue
                key = (row["id"], stage)
                if key in stage_history_keys:
                    continue
                actor = None
                basis = "unattributed"
                contrib_type = {
                    "Draft Sent": "draft_sent",
                    "Offer Submitted": "offer_submitted",
                    "Under Contract": "acquisition_contract_secured",
                }[stage]
                contrib = contrib_by_lead_stage.get((row["id"], contrib_type))
                if contrib:
                    actor = contrib["_resolved_operator_id"]
                    basis = contrib.get("attribution_basis") or "recorded"
                events_by_lead_stage[key] = {
                    "lead_id": row["id"], "stage": stage, "metric": stage_map[stage],
                    "occurred_at": ts, "actor_id": actor, "basis": basis,
                    "offer_price": int(row.get("offer_price") or 0),
                    "source_id": row["id"], "source_type": "lead_timestamp",
                }
        # Explicit draft/offer contributions when no stage history/timestamp row exists.
        for (lead_id, ctype), contrib in contrib_by_lead_stage.items():
            stage = {"draft_sent": "Draft Sent", "offer_submitted": "Offer Submitted"}.get(ctype)
            if stage and (lead_id, stage) not in events_by_lead_stage:
                events_by_lead_stage[(lead_id, stage)] = {
                    "lead_id": lead_id, "stage": stage, "metric": stage_map[stage],
                    "occurred_at": contrib["occurred_at"],
                    "actor_id": contrib["_resolved_operator_id"],
                    "basis": contrib.get("attribution_basis") or "recorded",
                    "offer_price": 0, "source_id": contrib["source_id"],
                    "source_type": "contribution",
                }

        org_milestone_counts: dict[str, int] = {
            "drafts_sent": 0, "offers_submitted": 0, "contracts_signed": 0,
            "acquisition_contract_value_cents": 0,
        }
        contract_events_period: list[dict[str, Any]] = []
        for (lead_id, stage), ev in events_by_lead_stage.items():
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

        # Assisted downstream results require temporally valid completed
        # appointments (booked and occurred on/before the downstream milestone).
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
                        "label": "Assisted contract from prior completed appointment",
                        "source_type": "event", "source_id": lead_id,
                    })

        # ── Deal lifecycle + disposition contributions ─────────────────────
        # Milestones are resolved from current deal state + performer evidence
        # (not the recorder alone), deduplicated per deal/engagement across
        # corrections, repeated transitions and multiple contributors.
        deal_contribs = await self.db.fetch(
            """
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
            ORDER BY CAST(rc.occurred_at AS TIMESTAMPTZ) ASC, rc.id ASC
            """,
            organization_id, period.start, period.end,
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

        all_deals_rows = await self.db.fetch(
            """
            SELECT d.id, d.lead_id, d.organization_id, d.transaction_type, d.stage,
                   d.assignment_buyer_id, d.acquisition_purchase_price_cents,
                   d.buyer_assignment_price_cents, d.expected_assignment_fee_cents,
                   d.actual_assignment_fee_cents, d.actual_assignment_costs_cents,
                   d.assignment_signed_at, d.closed_at, d.fell_through_at,
                   d.closing_coordinator_operator_id, d.closing_target_date,
                   l.offer_price, l.contract_signed_at
            FROM deals d
            JOIN leads l ON l.id = d.lead_id
            WHERE d.organization_id = $1
            """,
            organization_id,
        )
        all_deals = [dict(r) for r in all_deals_rows]
        deals_by_lead = {d["lead_id"]: d for d in all_deals}
        deals_by_id = {d["id"]: d for d in all_deals}

        # Current milestone performer evidence from audited deal events.
        deal_event_rows = await self.db.fetch(
            """
            SELECT de.deal_id, de.lead_id, de.event_type, de.occurred_at,
                   COALESCE(de.performed_by_operator_id, de.actor_operator_id) AS performer_id,
                   de.actor_operator_id
            FROM deal_events de
            JOIN deals d ON d.id = de.deal_id
            WHERE d.organization_id = $1
              AND de.event_type IN ('assignment_signed','closed')
            ORDER BY CAST(de.occurred_at AS TIMESTAMPTZ) ASC, de.created_at ASC
            """,
            organization_id,
        )
        assignment_events: dict[str, list[dict[str, Any]]] = {}
        closed_events: dict[str, list[dict[str, Any]]] = {}
        for raw in deal_event_rows:
            ev = dict(raw)
            if not ev.get("performer_id"):
                continue
            if ev["event_type"] == "assignment_signed":
                assignment_events.setdefault(ev["lead_id"], []).append(ev)
            elif ev["event_type"] == "closed":
                closed_events.setdefault(ev["lead_id"], []).append(ev)
        # Fallback evidence for legacy rows created before performed_by existed.
        fallback_contrib_rows = await self.db.fetch(
            """
            SELECT lead_id, operator_id, contribution_type, occurred_at
            FROM relationship_contributions
            WHERE organization_id = $1
              AND contribution_type IN ('assignment_secured','deal_closed')
            ORDER BY CAST(occurred_at AS TIMESTAMPTZ) ASC
            """,
            organization_id,
        )
        fallback_assignment: dict[str, list[dict[str, Any]]] = {}
        fallback_closed: dict[str, list[dict[str, Any]]] = {}
        for raw in fallback_contrib_rows:
            fc = dict(raw)
            if not fc.get("lead_id") or not fc.get("operator_id"):
                continue
            if fc["contribution_type"] == "assignment_secured":
                fallback_assignment.setdefault(fc["lead_id"], []).append(fc)
            else:
                fallback_closed.setdefault(fc["lead_id"], []).append(fc)

        def _events_up_to(events: list[dict[str, Any]], cutoff: Optional[datetime]) -> set[str]:
            if not events:
                return set()
            if cutoff is None:
                latest = events[-1].get("occurred_at")
            else:
                valid = [e for e in events if _parse_dt(e.get("occurred_at")) and _parse_dt(e.get("occurred_at")) <= cutoff]
                if not valid:
                    return set()
                latest = max(_parse_dt(e.get("occurred_at")) for e in valid)
                return {
                    str(e["performer_id"] or e.get("operator_id"))
                    for e in valid
                    if _parse_dt(e.get("occurred_at")) == latest and (e.get("performer_id") or e.get("operator_id"))
                }
            return {
                str(e["performer_id"] or e.get("operator_id"))
                for e in events
                if e.get("occurred_at") == latest and (e.get("performer_id") or e.get("operator_id"))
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

        receipt_rows = await self.db.fetch(
            """
            SELECT r.id, r.deal_id, r.lead_id, r.amount_cents, r.received_at
            FROM deal_receipts r
            JOIN deals d ON d.id = r.deal_id
            WHERE d.organization_id = $1
              AND r.status = 'active'
            ORDER BY CAST(r.received_at AS TIMESTAMPTZ) ASC
            """,
            organization_id,
        )
        all_receipts = [dict(r) for r in receipt_rows]

        dedup_counts: dict[str, int] = {
            "assignments_secured": 0,
            "deals_closed": 0,
            "closings_coordinated": 0,
            "on_time_closings": 0,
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
        }
        dedup_engagements = {
            row.get("source_id") for row in deal_contribs
            if row.get("contribution_type") == "buyer_engagement"
        }
        dedup_offers = {
            row.get("source_id") for row in deal_contribs
            if row.get("contribution_type") == "buyer_offer_made"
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
                actual_fee = deal.get("actual_assignment_fee_cents")
                costs = deal.get("actual_assignment_costs_cents")
                gross = int(actual_fee) - int(costs) if actual_fee is not None and costs is not None else None
                closed_receipts = [
                    r for r in all_receipts
                    if r["deal_id"] == deal["id"] and _parse_dt(r.get("received_at")) and _parse_dt(r.get("received_at")) <= closed_dt
                ]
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
                        days = _days_between(deal.get("contract_signed_at"), closed_at)
                        if days is not None:
                            apply(actor, closed_at, "days_contract_to_close_sum", int(round(days * 100)))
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
                    days = _days_between(deal.get("contract_signed_at"), closed_at)
                    if days is not None:
                        dedup_counts["days_contract_to_close_sum"] += int(round(days * 100))
                        dedup_counts["days_contract_to_close_count"] += 1
                # Transaction coordinator closing coordination (current deal
                # state, deduped per deal).
                coordinator = deal.get("closing_coordinator_operator_id")
                if coordinator and coordinator in people_set:
                    apply(coordinator, closed_at, "closings_coordinated")
                    target = deal.get("closing_target_date")
                    if target and closed_dt:
                        try:
                            timely = date.fromisoformat(str(target)[:10]).isoformat() >= closed_dt.date().isoformat()
                        except ValueError:
                            timely = None
                        if timely is True:
                            apply(coordinator, closed_at, "on_time_closings")
                    add_evidence("closings_coordinated", {
                        "operator_id": coordinator, "occurred_at": closed_at,
                        "entity_type": "deal", "entity_id": lead_id,
                        "label": "Closing coordinated",
                        "source_type": "deal", "source_id": deal["id"],
                    })
                    if whole_org or coordinator in people_set:
                        dedup_counts["closings_coordinated"] += 1
                        if target and closed_dt:
                            try:
                                if date.fromisoformat(str(target)[:10]).isoformat() >= closed_dt.date().isoformat():
                                    dedup_counts["on_time_closings"] += 1
                            except ValueError:
                                pass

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
                for r in all_receipts
                if r["deal_id"] == deal["id"]
                and _parse_dt(r.get("received_at"))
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

        if assigned_cutoffs:
            bookers_by_lead = await assisted_bookers(assigned_cutoffs)
            for lead_id, bookers in bookers_by_lead.items():
                for booker in bookers:
                    overall[booker]["assisted_assignments_secured"] += 1
                    apply_role(booker, ROLE_APPOINTMENT_SETTER, "assisted_assignments_secured")
                    add_evidence("assisted_assignments_secured", {
                        "operator_id": booker, "occurred_at": assigned_cutoffs[lead_id].isoformat(),
                        "entity_type": "lead", "entity_id": lead_id,
                        "label": "Assisted assignment from prior completed appointment",
                        "source_type": "event", "source_id": lead_id,
                    })

        # Buyer qualifications from qualification history
        qual_rows = await self.db.fetch(
            """
            SELECT h.id, h.buyer_id, h.actor_operator_id, h.action,
                   h.changes, h.summary, h.created_at
            FROM buyer_qualification_history h
            WHERE h.organization_id = $1
              AND h.actor_operator_id IS NOT NULL
              AND h.action = 'qualification_updated'
              AND CAST(h.created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(h.created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            ORDER BY h.created_at ASC
            """,
            organization_id, period.start, period.end,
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

        # Email replies
        reply_rows = await self.db.fetch(
            """
            SELECT id, deal_id, lead_id, buyer_id, from_email, subject,
                   received_at, recorded_by_operator_id
            FROM email_reply_events
            WHERE organization_id = $1
              AND recorded_by_operator_id IS NOT NULL
              AND CAST(received_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(received_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            """,
            organization_id, period.start, period.end,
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

        # ── Relationship development ───────────────────────────────────────
        rel_rows = await self.db.fetch(
            """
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
            ORDER BY h.created_at ASC
            """,
            organization_id, period.start, period.end,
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

        # Current relationship maintenance is operational owner context.
        rel_owner_rows = await self.db.fetch(
            """
            SELECT 'agent' AS entity_type, a.id, a.owner_operator_id AS owner_id,
                   a.connection_status AS status, a.next_check_in_at,
                   a.last_meaningful_interaction_at
            FROM agents a
            WHERE a.organization_id = $1 AND a.deleted_at IS NULL
              AND a.owner_operator_id = ANY($2::text[])
              AND a.connection_status IN ('Nurture','Active')
            UNION ALL
            SELECT 'buyer' AS entity_type, b.id, b.assigned_representative_id AS owner_id,
                   b.relationship_status AS status, b.next_check_in_at,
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
            due = _parse_dt(row.get("next_check_in_at"))
            if due is not None:
                if due < now:
                    apply(owner, now.isoformat(), "overdue_relationship_maintenance")
                    apply(owner, now.isoformat(), "relationships_on_track_or_overdue")
                else:
                    apply(owner, now.isoformat(), "relationships_on_track")
                    apply(owner, now.isoformat(), "relationships_on_track_or_overdue")
            last_mi = _parse_dt(row.get("last_meaningful_interaction_at"))
            if last_mi and last_mi >= recent_cutoff:
                apply(owner, now.isoformat(), "relationships_recent_meaningful")

        # ── Marketing / distribution / automated delivery ──────────────────
        marketing_rows = await self.db.fetch(
            """
            SELECT id, created_by, created_at, kind AS entry_type
            FROM marketing_entries
            WHERE organization_id = $1
              AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            """,
            organization_id, period.start, period.end,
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
            """
            SELECT id, lead_id, created_by, created_at
            FROM buyer_distributions
            WHERE organization_id = $1
              AND CAST(created_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(created_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            """,
            organization_id, period.start, period.end,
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
            """
            SELECT bq.id, bq.lead_id, bq.approved_by, bq.approved_at,
                   bq.status, bq.recipient_count, bq.sent_count,
                   bq.suppressed_count, bq.failed_count
            FROM blast_queue bq
            WHERE bq.organization_id = $1
              AND bq.approved_by IS NOT NULL
              AND bq.approved_at IS NOT NULL
              AND CAST(bq.approved_at AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
              AND CAST(bq.approved_at AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
            """,
            organization_id, period.start, period.end,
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

        # ── Data quality: contacts missing source ──────────────────────────
        # Org-wide data-quality inventory counts are only computed for the
        # whole-organization admin aggregate; personal/team scopes must not
        # leak organization totals.
        if whole_org:
            for domain, table in (("lead", "leads"), ("agent", "agents"), ("buyer", "buyers")):
                rows = await self.db.fetch(
                    f"""
                    SELECT COUNT(*) AS count
                    FROM {table} c
                    WHERE c.organization_id = $1
                      AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) >= CAST($2::text AS TIMESTAMPTZ)
                      AND CAST(COALESCE(c.acquired_at, c.created_at) AS TIMESTAMPTZ) < CAST($3::text AS TIMESTAMPTZ)
                      AND COALESCE(c.original_campaign_list_id, '') = ''
                      AND COALESCE(c.acquisition_source, '') = ''
                    """,
                    organization_id, period.start, period.end,
                )
                cnt = int(rows[0]["count"] or 0) if rows else 0
                unattributed.setdefault("contacts_missing_source", 0)
                unattributed["contacts_missing_source"] += cnt
        else:
            unattributed["contacts_missing_source"] = 0

        # ── Workload health (authoritative Phase 3 services) ───────────────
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
        from work.commitments import collect_commitments

        workload_counts: dict[str, dict[str, int]] = {oid: _empty_counts() for oid in people_ids}
        try:
            from inventory.eligibility import ENTITY_CONFIG
        except Exception:  # pragma: no cover
            ENTITY_CONFIG = {}

        for domain, table in (("lead", "leads"), ("agent", "agents"), ("buyer", "buyers")):
            owner_col = ENTITY_CONFIG[domain]["owner_col"]
            state_sql = inventory_state_sql(domain, "c")
            assigned_rows = await self.db.fetch(
                f"""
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
                """,
                organization_id, people_ids,
            ) if people_ids else []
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
            for oid in people_ids:
                commitments = await collect_commitments(
                    self.db, entity=domain, organization_id=organization_id,
                    operator_id=oid, now=now,
                )
                due_ids = {r["entity_id"] for r in commitments.get("due", [])}
                overdue_rows = commitments.get("overdue", [])
                overdue_ids = {r["entity_id"] for r in overdue_rows}
                for item in overdue_rows:
                    ctype = str(item.get("commitment_type") or "")
                    if ctype == "parked_follow_up":
                        workload_counts[oid]["parked_due_count"] += 1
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
                # Worked contacts without any due/overdue commitment or future next action
                buyer_guard = (
                    f" AND NOT {disqualified_condition(domain, 'c')}"
                    f" AND {buyer_cold_eligible_sql('c')}"
                    if domain == "buyer" else ""
                )
                worked_rows = await self.db.fetch(
                    f"""
                    SELECT c.id AS entity_id
                    FROM {table} c
                    JOIN contact_work_state ws
                      ON ws.entity_type = $1 AND ws.entity_id = c.id
                    WHERE c.organization_id = $2 AND c.deleted_at IS NULL
                      AND c.{owner_col} = $3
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
                    LIMIT 500
                    """,
                    domain, organization_id, oid, decision_cutoff,
                )
                for row in worked_rows:
                    eid = row.get("entity_id")
                    if eid in due_ids or eid in overdue_ids:
                        continue
                    workload_counts[oid]["worked_needs_decision_count"] += 1
                    add_evidence("worked_needs_decision_count", {
                        "operator_id": oid, "occurred_at": decision_cutoff,
                        "entity_type": domain, "entity_id": eid,
                        "label": "Worked contact with no due or scheduled next action",
                        "source_type": "work_state", "source_id": eid,
                    })

        # ── Data quality attachments / per-person role coverage ────────────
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

    # ── Response builders ──────────────────────────────────────────────────
    def _person_metrics(
        self,
        counts: dict[str, int],
        thresholds: dict[str, int],
        *,
        role: Optional[str] = None,
    ) -> dict[str, Any]:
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

        activity = {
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
            )
        }
        productivity = {
            "contacts_worked": count("contacts_worked"),
            "attempts_per_worked_contact": rate(
                "attempts_per_worked_contact", "valid_attempts", "contacts_worked",
                "valid_attempts",
            ),
        }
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
        }
        results = {
            key: count(key)
            for key in (
                "contracts_signed", "acquisition_contract_value_cents",
                "appointments_booked", "appointments_completed", "appointments_no_show",
                "appointments_canceled", "assisted_contracts_signed",
                "assisted_assignments_secured", "assignments_secured",
                "deals_closed", "closings_coordinated", "on_time_closings",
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
        results["avg_days_contract_to_assignment"] = count_metric(
            "avg_days_contract_to_assignment", avg_assign,
            extra={"average_basis": "recorded deal milestones"},
        )
        results["avg_days_contract_to_close"] = count_metric(
            "avg_days_contract_to_close", avg_close,
        )
        dispositions = {
            key: count(key)
            for key in (
                "buyer_qualifications", "buyer_human_contacts", "buyer_engagements",
                "buyer_offers_made", "buyer_offers_made", "email_replies",
                "marketing_drafts_created", "distributions_created",
                "marketing_approvals", "automated_emails_sent",
                "email_delivery_failed", "email_suppressed",
                "assignments_secured", "deals_closed", "deal_fell_through",
                "closings_coordinated", "on_time_closings",
                "buyer_assignment_price_cents", "expected_assignment_fee_cents",
                "actual_assignment_fee_cents", "funds_received_cents",
                "outstanding_receivables_cents", "deal_gross_profit_cents",
                "avg_days_contract_to_assignment", "avg_days_contract_to_close",
            )
        }
        conversion["buyer_qualification_rate"] = rate(
            "buyer_qualification_rate", "buyer_qualifications",
            "buyer_human_contacts", "human_contacts",
        )
        # Setter role uses booked-appointment perspective for attendance.
        if role == ROLE_APPOINTMENT_SETTER:
            conversion["appointment_show_rate"] = rate(
                "appointment_show_rate", "appointments_completed",
                "eligible_appointments", "eligible_appointments",
            )

        workload = {
            key: count(key)
            for key in (
                "active_assigned_contacts", "unworked_overdue_count",
                "worked_needs_decision_count", "overdue_commitments_total",
                "overdue_events", "overdue_sms_responses",
                "overdue_sms_commitments", "parked_due_count",
                "overdue_relationship_maintenance",
                "oldest_unworked_business_days",
            )
        }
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
        data_quality = {
            key: count(key)
            for key in (
                "calls_missing_outcome", "unattributed_calls", "legacy_calls",
                "contacts_missing_source", "deals_missing_financials",
                "operators_without_role_history",
            )
        }
        return {
            "activity": activity,
            "productivity": productivity,
            "conversion": conversion,
            "results": results,
            "dispositions": dispositions,
            "workload": workload,
            "relationships": relationships,
            "data_quality": data_quality,
        }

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
            groups = self._person_metrics(counts, thresholds, role=role)
            key_map = {
                k: v for k, v in ROLE_METRIC_KEYS.get(role, {}).items()
                if k != "workload"
            }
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
    ) -> dict[str, Any]:
        if not organization_id:
            raise PermissionError("Organization context is required.")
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
        collected = await self._collect(
            organization_id=organization_id,
            people=people,
            snapshots=snapshots,
            period=period_info,
            settings=settings,
            username_map=username_map,
            whole_org=bool(is_admin and not selected_operator_id and visible_operator_ids is None),
        )
        whole_org_scope = bool(is_admin and not selected_operator_id and visible_operator_ids is None)
        thresholds = settings["ranking_thresholds"]
        overall = collected["overall"]
        role_counts = collected["role_counts"]
        role_seen = collected["role_seen"]
        people_rows: list[dict[str, Any]] = []
        for person in people:
            oid = person["id"]
            counts = overall[oid]
            snapshots_for_person = snapshots.get(oid, [])
            current_roles = _current_roles(snapshots_for_person)
            role_scorecards = self._role_scorecards(
                oid, role_counts[oid], counts, role_seen[oid], snapshots_for_person, thresholds,
            )
            # Pure appointment setters see attendance outcomes for the
            # appointments they booked (while raw_counts/team aggregates keep
            # conductor attribution for full-cycle and deduplicated totals).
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
            people_rows.append({
                "operator_id": oid,
                "username": person.get("username"),
                "name": _display_name(person),
                "role": person.get("role"),
                "is_active": bool(int(person.get("is_active") or 0)),
                "manager_id": person.get("manager_id"),
                "current_roles": current_roles,
                "current_role_labels": [ROLE_LABELS.get(r, r) for r in current_roles] or [ROLE_LABELS[ROLE_UNSPECIFIED]],
                "role_history_coverage": bool(snapshots_for_person),
                "role_scorecards": role_scorecards,
                "metrics": self._person_metrics(display_counts, thresholds),
                "raw_counts": {k: int(counts.get(k, 0)) for k in COUNT_KEYS},
            })

        # Aggregates (sum of numerators/denominators across visible selected people)
        aggregate_counts = _empty_counts()
        for row in people_rows:
            for key, value in row["raw_counts"].items():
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
        response: dict[str, Any] = {
            "phase4": True,
            "generated_at": datetime.now(timezone.utc).isoformat(),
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
                "metrics": self._person_metrics(aggregate_counts, thresholds),
                "raw_counts": {k: int(aggregate_counts.get(k, 0)) for k in COUNT_KEYS},
            },
            "team": {
                "people_count": len(people_rows),
                "metrics": self._person_metrics(aggregate_counts, thresholds),
            } if (is_admin or is_manager) else None,
            "company": {
                "people_count": len(people_rows),
                "metrics": self._person_metrics(aggregate_counts, thresholds),
            } if (is_admin and not selected_operator_id) else None,
            "unattributed": collected["unattributed"],
            "data_quality": {
                "notes": [
                    "Structured outcomes and recorded actors are used first; legacy estimates are labelled separately.",
                    "Historical events before documented eras are not retroactively reclassified.",
                    "Inactive employees with recorded activity remain in historical reporting.",
                ],
                "metrics": self._person_metrics(aggregate_counts, thresholds)["data_quality"],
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
        collected = await self._collect(
            organization_id=organization_id,
            people=people,
            snapshots=snapshots,
            period=period_info,
            settings=settings,
            username_map=username_map,
            whole_org=bool(visible_operator_ids is None and not selected_operator_id),
        )
        rows = collected["evidence"].get(metric, [])
        people_by_id = {p["id"]: _display_name(p) for p in people}
        for row in rows:
            row["employee_name"] = people_by_id.get(row.get("operator_id"), "Unattributed / unknown")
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

    # ── Relationship development summary endpoint ──────────────────────────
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

    # ── Workload health summary endpoint ───────────────────────────────────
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

    # ── Campaign / source / market effectiveness (4E) ──────────────────────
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
                       d.funds_received_cents, l.offer_price,
                       l.contract_signed_at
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
                if deal:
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
                        agg["expected_assignment_fee_cents"] += int(deal.get("expected_assignment_fee_cents") or 0)
                        agg["actual_assignment_fee_cents"] += int(deal.get("actual_assignment_fee_cents") or 0)
                        agg["funds_received_cents"] += int(deal.get("funds_received_cents") or 0)
            elif row["domain"] == "buyer":
                if row.get("qualified"):
                    agg["buyers_qualified"] += 1
                if row.get("assignment"):
                    agg["assignments_secured"] += 1
                if row.get("closed"):
                    agg["deals_closed"] += 1
                deal = row.get("deal")
                if deal:
                    agg["expected_assignment_fee_cents"] += int(deal.get("expected_assignment_fee_cents") or 0)
                    agg["actual_assignment_fee_cents"] += int(deal.get("actual_assignment_fee_cents") or 0)
                    agg["funds_received_cents"] += int(deal.get("funds_received_cents") or 0)
            raw = row.get("source_raw") or "(blank)"
            raws = agg["raw_sources"]
            raws[raw] = int(raws.get(raw, 0)) + 1
            if row.get("source_canonical") == "Unknown" or not row.get("source_normalized"):
                agg["source_unknown_count"] += 1
            elif row.get("source_normalized"):
                agg["source_normalized_count"] += 1

        def finalize_agg(agg: dict[str, Any]) -> dict[str, Any]:
            out = dict(agg)
            out["acquisition_contract_value"] = _money_dollars(out.pop("acquisition_contract_value_cents", None))
            out["expected_assignment_fee"] = _money_dollars(out.pop("expected_assignment_fee_cents", None))
            out["actual_assignment_fee"] = _money_dollars(out.pop("actual_assignment_fee_cents", None))
            out["funds_received"] = _money_dollars(out.pop("funds_received_cents", None))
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
            "notes": [
                "Original acquisition campaign/source receives primary acquisition attribution; later campaign memberships are separate sourcing exposures.",
                "Rediscovery does not overwrite original campaign or inflate unique cohort contacts.",
                "Import batch counts are row-level (created, matched-existing, duplicate, invalid); unique cohort contacts are deduplicated separately.",
                "Market breakdowns are non-additive when buyers belong to multiple purchasing markets; organization totals are deduplicated.",
                "Campaign market, property market, agent service market and buyer purchasing markets are distinct dimensions.",
                "Purchase price is acquisition contract value, not revenue. ROI/ROAS is not calculated because authoritative campaign costs are not available.",
            ],
        }

    # ── Acquisition cohort effectiveness (4E) ──────────────────────────────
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
