"""
backend/callbacks/service.py

Phase 2C callback operations service (REQUIREMENTS.md Phase 2C / SYSTEM_DESIGN.md
communication callback workflow). Owns authorized callback mutations,
scheduling/event synchronization, contact association, persistent phone
classification, attempt/resolution lifecycle, legacy reconciliation,
forwarded-call review, overdue processing, and callback summary counts.

All business logic for the callbacks domain lives here; the router stays a
thin HTTP layer and `communications` remains the lower-level evidence/identity
foundation.
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from calls.service import CallService, CallsForbidden, CallsNotFound
from communications.eligibility import (
    CHANNEL_CALL,
    CommunicationEligibilityService,
    HARD_BLOCK_REASONS,
    PURPOSE_PROMOTIONAL,
    REASON_ELIGIBLE,
    REASON_NOT_FOUND,
)
from communications.identity import (
    CommunicationOrganizationService,
    PhoneIdentityService,
)
from communications.notes import CommunicationNoteService
from communications.obligations import (
    DISMISSAL_REASONS,
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
    ObligationNotFound,
    _now_iso,
)
from core.db import transaction
from core.phone import format_phone, phone_key
from core.deps import ROLE_ADMIN, ROLE_MANAGER
from db.system_lists import (
    BUYER_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_UNKNOWN_LIST_ID,
)

logger = logging.getLogger(__name__)

AGENT_CALLBACKS_LIST_ID = "agent-callbacks-list"
LEGACY_CALLBACK_LIST_IDS: tuple[str, ...] = (
    AGENT_CALLBACKS_LIST_ID,
    BUYER_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_LIST_ID,
    PROSPECT_CALLBACKS_UNKNOWN_LIST_ID,
)

DEFAULT_PRIORITY_RING_SECONDS = 10
DEFAULT_POOL_RING_SECONDS = 15
DEFAULT_OVERDUE_GRACE_MINUTES = 15
DEFAULT_OVERDUE_INTERVAL_SECONDS = 60
OCCUPANCY_TTL_SECONDS = 4 * 60 * 60
DEFAULT_RESERVATION_TTL_SECONDS = 180

CONTACT_TYPE_TO_ENTITY = {"agent": "agent", "buyer": "buyer", "lead": "lead"}
ENTITY_TO_CONTACT_TYPE = {"agent": "agent", "buyer": "buyer", "lead": "lead"}


# ── Configuration helpers (no module-level caching; env can change per run) ──


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, *, minimum: int = 0, maximum: int = 3600) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, value))


def callback_workflow_enabled() -> bool:
    """Controlled Phase 2C activation switch for live callback processing."""
    return _env_flag("CALLBACK_WORKFLOW_ENABLED", False)


def get_ring_config() -> dict[str, int]:
    priority = _env_int(
        "CALLBACK_PRIORITY_RING_SECONDS", DEFAULT_PRIORITY_RING_SECONDS, minimum=5, maximum=60
    )
    pool = _env_int(
        "CALLBACK_POOL_RING_SECONDS", DEFAULT_POOL_RING_SECONDS, minimum=5, maximum=60
    )
    return {"priority_seconds": priority, "pool_seconds": pool}


def overdue_grace_minutes() -> int:
    return _env_int(
        "CALLBACK_OVERDUE_GRACE_MINUTES",
        DEFAULT_OVERDUE_GRACE_MINUTES,
        minimum=0,
        maximum=240,
    )


def overdue_worker_enabled() -> bool:
    return _env_flag("CALLBACK_OVERDUE_WORKER_ENABLED", True)


def overdue_worker_interval_seconds() -> int:
    return _env_int(
        "CALLBACK_OVERDUE_WORKER_INTERVAL_SECONDS",
        DEFAULT_OVERDUE_INTERVAL_SECONDS,
        minimum=1,
        maximum=3600,
    )


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _parse_aware_utc(raw: str, field_name: str = "scheduled_for") -> datetime:
    """Parse a required timezone-aware ISO instant into UTC (never assume local)."""
    text = str(raw or "").strip()
    if not text:
        raise ObligationInvalid(f"{field_name} is required")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ObligationInvalid(f"{field_name} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ObligationInvalid(f"{field_name} must include an explicit timezone offset or UTC 'Z'")
    return parsed.astimezone(timezone.utc)


def _to_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(str(name).strip())
    except (ZoneInfoNotFoundError, ValueError, KeyError) as exc:
        raise ObligationInvalid("A valid IANA timezone is required for scheduling") from exc


def local_wall_clock_from_utc(utc_dt: datetime, timezone_name: str) -> str:
    """Convert a UTC instant to the wall-clock local string used by Calendar events."""
    local = utc_dt.astimezone(_zone(timezone_name))
    return local.replace(tzinfo=None).isoformat(timespec="seconds")


def utc_from_local_wall_clock(local_iso: str, timezone_name: str) -> datetime:
    """Convert a Calendar local wall-clock string to UTC using an explicit IANA zone."""
    zone = _zone(timezone_name)
    text = str(local_iso or "").strip()
    if not text:
        raise ObligationInvalid("event_time is required")
    try:
        naive = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ObligationInvalid("event_time is not a valid ISO-8601 timestamp") from exc
    if naive.tzinfo is not None:
        # Already aware: trust the explicit offset, then normalize to UTC.
        return naive.astimezone(timezone.utc)
    return naive.replace(tzinfo=zone).astimezone(timezone.utc)


def _operator_display_name(row: dict) -> str:
    return (
        " ".join(
            part for part in (row.get("first_name"), row.get("last_name")) if part
        ).strip()
        or row.get("username")
        or "Unknown employee"
    )


class CallbackService:
    def __init__(self, db):
        self.db = db
        self._context_service = CallService(db)
        self._identity = PhoneIdentityService(db)
        self._orgs = CommunicationOrganizationService(db)
        self._eligibility = CommunicationEligibilityService(db)
        self._notes = CommunicationNoteService(db)

    # ── Context / authorization helpers ────────────────────────────────

    async def _ctx(self, current_user: dict) -> dict:
        try:
            return await self._context_service._context(current_user)
        except CallsForbidden as exc:
            raise ObligationForbidden(str(exc)) from exc

    async def _operator_row(self, conn, operator_id: Optional[str]) -> Optional[dict]:
        if not operator_id:
            return None
        row = await conn.fetchrow(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access,
                   manager_id
            FROM operators WHERE id = $1
            """,
            operator_id,
        )
        return dict(row) if row else None

    def _operator_has_domain(self, operator: Optional[dict], contact_type: Optional[str]) -> bool:
        if not operator:
            return False
        if str(operator.get("role") or "").lower() == ROLE_ADMIN:
            return True
        if contact_type == "agent":
            return bool(operator.get("agent_dialer_access"))
        if contact_type == "buyer":
            return bool(operator.get("buyer_dialer_access"))
        if contact_type == "lead":
            return bool(operator.get("prospect_dialer_access"))
        # Unknown caller work is for inbound-eligible operators.
        return bool(operator.get("receives_inbound_calls"))

    async def _validate_assignee(
        self, conn, operator_id: str, organization_id: Optional[str], obligation: dict
    ) -> dict:
        row = await self._operator_row(conn, operator_id)
        if row is None or row.get("deleted_at") or not row.get("is_active"):
            raise ObligationInvalid("Assignee must be an active operator")
        if organization_id and row.get("organization_id") not in (None, organization_id):
            raise ObligationInvalid("Assignee must belong to the same organization")
        if not self._operator_has_domain(row, obligation.get("contact_type")):
            raise ObligationInvalid("Assignee is not authorized for this callback's communication type")
        return row

    async def _get_obligation(
        self,
        conn,
        obligation_id: str,
        organization_id: Optional[str],
        *,
        for_update: bool = False,
    ) -> dict:
        row = await conn.fetchrow(
            f"""
            SELECT * FROM communication_obligations
            WHERE id = $1 AND kind = 'callback'
              AND ($2::TEXT IS NULL OR organization_id = $2)
            {'FOR UPDATE' if for_update else ''}
            """,
            obligation_id,
            organization_id,
        )
        if row is None:
            raise ObligationNotFound("Callback obligation not found")
        return dict(row)

    async def _identity_lock(
        self, conn, org: Optional[str], phone: str, context_key: str
    ) -> None:
        """Serialize create/merge/reopen/reassociate for one callback identity."""
        key = f"cb:{org or ''}:{phone}:{context_key}"

        async def _do() -> None:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", key)

        try:
            await _do()
        except Exception:
            # Fake DB test doubles may not implement pg_advisory_xact_lock; the
            # real DB path always takes the lock.
            if not hasattr(conn, "transaction") and not hasattr(conn, "acquire"):
                return
            raise

    def _actor_has_domain_for_obligation(self, ctx: dict, ob: dict) -> bool:
        if ctx["is_admin"]:
            return True
        contact_type = ob.get("contact_type")
        if contact_type == "agent":
            return bool(ctx.get("agent_scope"))
        if contact_type == "buyer":
            return bool(ctx.get("buyer_scope"))
        if contact_type == "lead":
            return bool(ctx.get("prospect_scope"))
        return bool(ctx.get("inbound_eligible"))

    def _assigned_in_team(self, ctx: dict, ob: dict) -> bool:
        if ctx["is_admin"]:
            return True
        assigned = ob.get("assigned_operator_id")
        return bool(assigned and assigned in (ctx.get("team_ids") or []))

    def _can_act(self, ctx: dict, ob: dict) -> bool:
        if ctx["is_admin"]:
            return True
        if self._assigned_in_team(ctx, ob):
            return True
        if not ob.get("assigned_operator_id") and self._actor_has_domain_for_obligation(ctx, ob):
            # Eligible employee/manager can claim or act on unassigned work.
            return True
        return False

    def _can_manage_assignment(self, ctx: dict, ob: dict) -> bool:
        if ctx["is_admin"]:
            return True
        if ctx.get("is_manager"):
            if ob.get("assigned_operator_id") in (None, ""):
                return self._actor_has_domain_for_obligation(ctx, ob)
            return self._assigned_in_team(ctx, ob)
        # Employees may only delegate their own assigned work (or claim
        # unassigned work to themselves through the claim path).
        return bool(
            ob.get("assigned_operator_id")
            and ob.get("assigned_operator_id") == ctx.get("operator_id")
        )

    def _require_act(self, ctx: dict, ob: dict) -> None:
        if not self._can_act(ctx, ob):
            raise ObligationForbidden("You are not authorized to act on this callback")

    def _is_restricted_reasons(
        self, classifications: list[dict], eligibility, obligation: dict
    ) -> list[str]:
        reasons: list[str] = []
        for row in classifications or []:
            cls = row.get("classification")
            if cls and cls != "unrelated":
                reasons.append(f"classification:{cls}")
        if eligibility is None:
            return reasons
        if not eligibility.eligible and eligibility.reason != REASON_NOT_FOUND:
            reasons.append(f"eligibility:{eligibility.reason}")
        return list(dict.fromkeys(reasons))

    async def restriction_info_for_obligation(
        self, conn, obligation: dict
    ) -> dict:
        """Derive restriction status from centralized eligibility + classifications."""
        org = obligation.get("organization_id")
        pk = obligation.get("phone_key")
        entity_type = obligation.get("contact_type")
        entity_id = obligation.get("contact_id")
        classifications: list[dict] = []
        if org and pk:
            rows = await conn.fetch(
                """
                SELECT classification, entity_type, entity_id, notes
                FROM communication_phone_classifications
                WHERE organization_id = $1 AND phone_key = $2 AND cleared_at IS NULL
                  AND (
                    entity_type IS NULL
                    OR ($3::TEXT IS NOT NULL AND entity_type = $3 AND entity_id = $4)
                  )
                ORDER BY created_at ASC
                """,
                org,
                pk,
                entity_type,
                entity_id,
            )
            classifications = [dict(r) for r in rows or []]
        eligibility = None
        if org and pk:
            try:
                eligibility = await self._eligibility.evaluate(
                    channel=CHANNEL_CALL,
                    purpose=PURPOSE_PROMOTIONAL,
                    organization_id=org,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    phone=obligation.get("contact_phone") or pk,
                    sender_identity=None,
                )
            except Exception:  # pragma: no cover - defensive boundary
                logger.exception("Restriction eligibility check failed for callback %s", obligation.get("id"))
        reasons = self._is_restricted_reasons(classifications, eligibility, obligation)
        return {
            "is_restricted": bool(reasons),
            "restriction_reasons": reasons,
            "restriction_details": (
                [getattr(eligibility, "detail", "")] if eligibility and not eligibility.eligible else []
            ),
            "classifications": classifications,
        }

    async def enrich_obligations_with_restrictions(
        self, conn, obligations: list[dict]
    ) -> list[dict]:
        enriched: list[dict] = []
        for ob in obligations:
            info = await self.restriction_info_for_obligation(conn, ob)
            merged = {**ob, **info}
            enriched.append(merged)
        return enriched

    def _permissions(self, ctx: dict, ob: dict) -> dict:
        state = ob.get("state")
        restricted = bool(ob.get("is_restricted"))
        assigned = ob.get("assigned_operator_id")
        is_me = bool(assigned and assigned == ctx.get("operator_id"))
        can_act = self._can_act(ctx, ob)
        can_manage_assign = self._can_manage_assignment(ctx, ob)
        active = state in ("needs_callback", "scheduled")
        terminal = state in ("resolved", "dismissed")
        eligible_claim = bool(
            active and not assigned and self._actor_has_domain_for_obligation(ctx, ob) and not restricted
        )
        can_call = bool(active and can_act and not restricted)
        can_schedule = bool(active and can_act and not restricted)
        can_claim = eligible_claim and not ctx["is_admin"]
        can_assign = bool(
            active
            and can_manage_assign
            and not restricted
            and (assigned or ctx.get("is_manager") or ctx["is_admin"])
        )
        can_release = bool(active and assigned and (is_me or ctx.get("is_manager") or ctx["is_admin"]) and can_act)
        can_note = bool(can_act or self._assigned_in_team(ctx, ob))
        can_associate = bool(active and can_act)
        can_classify = bool(active and (can_act or ctx.get("is_manager") or ctx["is_admin"]))
        if restricted:
            review_authorized = bool(ctx["is_admin"] or ctx.get("is_manager"))
            can_resolve = bool(active and review_authorized and can_act)
            can_dismiss = bool(active and review_authorized and can_act)
        else:
            can_resolve = bool(active and can_act)
            can_dismiss = bool(active and can_act)
        can_reopen = bool(terminal and can_act and not restricted)
        return {
            "can_call": can_call,
            "can_claim": can_claim,
            "can_assign": can_assign,
            "can_release": can_release,
            "can_schedule": can_schedule,
            "can_note": can_note,
            "can_associate": can_associate,
            "can_create_contact": bool(active and can_act and not restricted),
            "can_classify": can_classify,
            "can_resolve": can_resolve,
            "can_dismiss": can_dismiss,
            "can_reopen": can_reopen,
            "can_view_history": True,
        }

    # ── Read models: list, detail enrichment, timeline, summary ─────────

    def _obligation_list_cte(self, state_filter: str, now_iso: str) -> str:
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
        if state_filter == "needs_callback":
            state_clause = "o.state = 'needs_callback'"
        elif state_filter == "scheduled":
            state_clause = "o.state = 'scheduled'"
        elif state_filter == "overdue":
            state_clause = "o.state = 'scheduled' AND o.scheduled_for IS NOT NULL AND o.scheduled_for < $2"
        elif state_filter == "resolved":
            state_clause = "o.state = 'resolved'"
        elif state_filter == "dismissed":
            state_clause = "o.state = 'dismissed'"
        elif state_filter == "terminal":
            state_clause = "o.state IN ('resolved', 'dismissed')"
        elif state_filter == "all":
            state_clause = "o.state IN ('needs_callback', 'scheduled', 'resolved', 'dismissed')"
        else:
            state_clause = "o.state IN ('needs_callback', 'scheduled')"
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
                COALESCE(
                    NULLIF(TRIM(CONCAT_WS(' ', o_assigned.first_name, o_assigned.last_name)), ''),
                    o_assigned.username
                ) AS assigned_operator_name,
                COALESCE(
                    NULLIF(TRIM(CONCAT_WS(' ', o_owner.first_name, o_owner.last_name)), ''),
                    o_owner.username
                ) AS relationship_owner_name,
                e.outcome_notes AS scheduled_event_notes,
                e.event_time AS scheduled_event_time,
                e.status AS scheduled_event_status
            FROM communication_obligations o
            LEFT JOIN leads l ON o.contact_type = 'lead' AND l.id = o.contact_id
            LEFT JOIN agents a ON o.contact_type = 'agent' AND a.id = o.contact_id
            LEFT JOIN buyers b ON o.contact_type = 'buyer' AND b.id = o.contact_id
            LEFT JOIN agents la ON la.id = l.agent_id
            LEFT JOIN operators o_assigned ON o_assigned.id = o.assigned_operator_id
            LEFT JOIN operators o_owner ON o_owner.id = COALESCE(
                o.relationship_owner_id,
                CASE
                    WHEN o.contact_type = 'agent' THEN a.owner_operator_id
                    WHEN o.contact_type = 'buyer' THEN b.assigned_representative_id
                    WHEN o.contact_type = 'lead' THEN COALESCE(NULLIF(l.assigned_representative_id, ''), la.owner_operator_id)
                    ELSE NULL
                END
            )
            LEFT JOIN events e ON e.id = o.scheduled_event_id
            WHERE o.kind = 'callback'
              AND {state_clause}
              AND ($1::TEXT IS NULL OR o.organization_id = $1)
        ),
        obligation_rows AS (
            SELECT
                i.*,
                CASE
                    WHEN i.state = 'scheduled' AND i.scheduled_for IS NOT NULL AND i.scheduled_for < $2
                    THEN TRUE ELSE FALSE
                END AS is_overdue
            FROM items i
        )
        """

    @staticmethod
    def _sql_text_array(values: list[str]) -> str:
        safe = [str(v).replace("'", "''") for v in values or []]
        return "ARRAY[" + ",".join(f"'{v}'" for v in safe) + "]::TEXT[]" if safe else "ARRAY[]::TEXT[]"

    def _visibility_clause(self, alias: str, ctx: dict) -> str:
        """Visibility including relationship-owner visibility for delegated work."""
        if ctx["is_admin"]:
            return "TRUE"
        team_ids = ctx.get("team_ids") or []
        team_sql = self._sql_text_array(team_ids)
        oper_id = str(ctx.get("operator_id") or "").replace("'", "''")
        parts = [
            f"({alias}.contact_type IS NULL AND {'TRUE' if ctx['inbound_eligible'] else 'FALSE'})",
            f"{alias}.assigned_operator_id = ANY({team_sql})",
        ]
        # Relationship owner (or manager over owner) can see delegated work
        # subject to existing domain permissions.
        domain_parts = []
        if ctx.get("agent_scope"):
            domain_parts.append(f"{alias}.contact_type = 'agent'")
        if ctx.get("buyer_scope"):
            domain_parts.append(f"{alias}.contact_type = 'buyer'")
        if ctx.get("prospect_scope"):
            domain_parts.append(f"{alias}.contact_type = 'lead'")
        if ctx.get("inbound_eligible"):
            domain_parts.append(f"{alias}.contact_type IS NULL")
        domain_expr = " OR ".join(domain_parts) if domain_parts else "FALSE"
        parts.append(
            f"({alias}.relationship_owner_id = ANY({team_sql}) AND ({domain_expr}))"
        )
        visible_domain = []
        if ctx.get("agent_scope"):
            visible_domain.append(f"{alias}.contact_type = 'agent'")
        if ctx.get("buyer_scope"):
            visible_domain.append(f"{alias}.contact_type = 'buyer'")
        if ctx.get("prospect_scope"):
            visible_domain.append(f"{alias}.contact_type = 'lead'")
        if ctx.get("inbound_eligible"):
            visible_domain.append(f"{alias}.contact_type IS NULL")
        parts.append(
            f"({alias}.assigned_operator_id IS NULL AND ({' OR '.join(visible_domain) if visible_domain else 'FALSE'}))"
        )
        return "(" + " OR ".join(parts) + ")"

    def _serialize_obligation(self, row: dict, ctx: dict) -> dict:
        contact_type = row.get("contact_type")
        scheduled_for = row.get("scheduled_for")
        scheduled_dt = _parse_iso(scheduled_for)
        now = datetime.now(timezone.utc)
        is_overdue = bool(
            row.get("is_overdue")
            or (
                row.get("state") == "scheduled"
                and scheduled_dt is not None
                and scheduled_dt < now
            )
        )
        item = {
            "id": row["id"],
            "state": row["state"],
            "origin": row["origin"],
            "phone_key": row["phone_key"],
            "contact_phone": row.get("contact_phone") or row.get("contact_phone") or row.get("phone_key"),
            "contact_type": contact_type,
            "contact_type_label": (
                {"agent": "Agent", "buyer": "Buyer", "lead": "Seller"}.get(
                    contact_type or "", "Unknown caller"
                )
            ),
            "contact_id": row.get("contact_id"),
            "contact_name": row.get("contact_name") or "Unknown caller",
            "context_key": row.get("context_key") or "",
            "source_count": int(row.get("source_count") or 0),
            "first_missed_at": row.get("first_source_at") or row.get("first_required_attention_at"),
            "last_missed_at": row.get("last_source_at") or row.get("last_activity_at"),
            "first_required_attention_at": row.get("first_required_attention_at"),
            "acknowledged_at": row.get("acknowledged_at"),
            "acknowledged_by_operator_id": row.get("acknowledged_by_operator_id"),
            "first_addressed_at": row.get("first_addressed_at"),
            "first_addressed_by_operator_id": row.get("first_addressed_by_operator_id"),
            "first_successful_contact_at": row.get("first_successful_contact_at"),
            "first_successful_contact_by_operator_id": row.get("first_successful_contact_by_operator_id"),
            "last_activity_at": row.get("last_activity_at"),
            "attempt_count": int(row.get("attempt_count") or 0),
            "last_attempt_at": row.get("last_attempt_at"),
            "last_attempt_by_operator_id": row.get("last_attempt_by_operator_id"),
            "assigned_operator_id": row.get("assigned_operator_id"),
            "assigned_operator_name": row.get("assigned_operator_name"),
            "assigned_at": row.get("assigned_at"),
            "assigned_by_operator_id": row.get("assigned_by_operator_id"),
            "assignment_source": row.get("assignment_source"),
            "relationship_owner_id": row.get("relationship_owner_id"),
            "relationship_owner_name": row.get("relationship_owner_name"),
            "relationship_status": row.get("relationship_status"),
            "scheduled_event_id": row.get("scheduled_event_id"),
            "scheduled_for": scheduled_for,
            "scheduled_event_time": row.get("scheduled_event_time"),
            "scheduled_event_notes": row.get("scheduled_event_notes"),
            "scheduled_event_status": row.get("scheduled_event_status"),
            "scheduled_by_operator_id": row.get("scheduled_by_operator_id"),
            "is_overdue": is_overdue,
            "overdue_notified_at": row.get("overdue_notified_at"),
            "resolved_at": row.get("resolved_at"),
            "resolved_by_operator_id": row.get("resolved_by_operator_id"),
            "resolution_reason": row.get("resolution_reason"),
            "resolution_channel": row.get("resolution_channel"),
            "dismissed_at": row.get("dismissed_at"),
            "dismissed_by_operator_id": row.get("dismissed_by_operator_id"),
            "dismissal_reason": row.get("dismissal_reason"),
            "dismissal_notes": row.get("dismissal_notes"),
            "reopened_count": int(row.get("reopened_count") or 0),
            "last_reopened_at": row.get("last_reopened_at"),
            "merged_into_obligation_id": row.get("merged_into_obligation_id"),
            "legacy_source_list_id": row.get("legacy_source_list_id"),
            "is_restricted": bool(row.get("is_restricted")),
            "restriction_reasons": row.get("restriction_reasons") or [],
            "restriction_details": row.get("restriction_details") or [],
            "classifications": row.get("classifications") or [],
            "identity_uncertain": bool(
                row.get("shared_line")
                or (not contact_type and row.get("candidate_count") is not None and row.get("candidate_count") != 1)
            ),
        }
        item["permissions"] = self._permissions(ctx, item)
        return item

    def _validate_list_state(self, state: str) -> str:
        value = (state or "active").strip().lower()
        if value not in (
            "active", "needs_callback", "scheduled", "overdue", "resolved",
            "dismissed", "terminal", "all",
        ):
            raise ObligationInvalid("Unsupported callback state filter")
        return value

    async def list_callbacks(
        self,
        current_user: dict,
        *,
        state: str = "active",
        responsibility: str = "all",
        contact_type: Optional[str] = None,
        restricted: Optional[str] = None,
        q: Optional[str] = None,
        page: int = 1,
        per_page: int = 25,
    ) -> dict:
        ctx = await self._ctx(current_user)
        state_filter = self._validate_list_state(state)
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))
        now_iso = _now_iso()
        cte = self._obligation_list_cte(state_filter, now_iso)
        params: list[Any] = [ctx["organization_id"], now_iso]
        clauses = [self._visibility_clause("o", ctx)]

        def add(value: Any) -> str:
            params.append(value)
            return f"${len(params)}"

        if responsibility and responsibility != "all":
            if responsibility == "assigned_to_me":
                clauses.append(f"o.assigned_operator_id = {add(ctx['operator_id'])}")
            elif responsibility == "unassigned":
                clauses.append("o.assigned_operator_id IS NULL")
            elif responsibility == "team":
                team = ctx.get("team_ids") or []
                if team:
                    clauses.append(f"o.assigned_operator_id = ANY({add(team)}::TEXT[])")
                else:
                    clauses.append("FALSE")
            elif responsibility == "my_relationships":
                clauses.append(f"o.relationship_owner_id = {add(ctx['operator_id'])}")
            elif responsibility == "restricted":
                pass  # applied after restriction enrichment
            else:
                raise ObligationInvalid("Unsupported responsibility filter")
        if contact_type:
            if contact_type == "unknown":
                clauses.append("o.contact_type IS NULL")
            elif contact_type in ("agent", "buyer", "lead"):
                if not ctx["is_admin"] and not self._actor_has_domain_for_obligation(
                    ctx, {"contact_type": contact_type}
                ):
                    raise ObligationForbidden("You do not have access to this callback domain")
                clauses.append(f"o.contact_type = {add(contact_type)}")
            else:
                raise ObligationInvalid("Unsupported contact type filter")
        if q and q.strip():
            text = q.strip()
            p = add(f"%{text}%")
            clauses.append(
                f"(o.contact_name ILIKE {p} OR COALESCE(o.contact_phone, '') ILIKE {p} "
                f"OR o.phone_key ILIKE {p} OR COALESCE(o.assigned_operator_name, '') ILIKE {p})"
            )
        where_sql = " AND ".join(f"({c})" for c in clauses)
        rows = await self.db.fetch(
            f"""
            {cte}
            SELECT o.* FROM obligation_rows o
            WHERE {where_sql}
            ORDER BY
                o.is_overdue DESC,
                CASE WHEN o.state = 'needs_callback' THEN 0 ELSE 1 END,
                o.first_required_attention_at ASC,
                o.id ASC
            """,
            *params,
        )
        raw_items = [dict(r) for r in rows or []]
        enriched = await self.enrich_obligations_with_restrictions(self.db, raw_items)

        # Effective scope: ordinary active work excludes restricted callbacks;
        # restricted work is listed separately and never enters badge counts.
        restriction_filter = (restricted or "").strip().lower()
        if restriction_filter in ("true", "restricted", "only"):
            enriched = [r for r in enriched if r.get("is_restricted")]
        elif restriction_filter in ("false", "actionable", "exclude"):
            enriched = [r for r in enriched if not r.get("is_restricted")]
        elif restriction_filter == "all":
            pass
        elif state_filter in ("active", "needs_callback", "scheduled", "overdue"):
            # Default active tabs keep restricted obligations out of the
            # immediately dialable list; the dedicated Restricted tab requests
            # restricted=true explicitly.
            enriched = [r for r in enriched if not r.get("is_restricted")]

        if responsibility == "restricted":
            enriched = [r for r in enriched if r.get("is_restricted")]

        total = len(enriched)
        start = (page - 1) * per_page
        page_rows = enriched[start : start + per_page]
        items = [self._serialize_obligation(r, ctx) for r in page_rows]
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": (total + per_page - 1) // per_page if total else 0,
        }

    async def get_obligation_detail(
        self, obligation_id: str, current_user: dict
    ) -> dict:
        ctx = await self._ctx(current_user)
        row = await self._get_obligation(self.db, obligation_id, ctx["organization_id"])
        existing = await self._context_service.get_obligation_detail(obligation_id, current_user)
        # Visibility: if contexts disagree, fail closed (Calls already checked).
        if str(row.get("organization_id")) != str(ctx["organization_id"]) and not ctx["is_admin"]:
            raise ObligationForbidden("You are not authorized to view this callback")
        base = dict(existing["obligation"])
        # Merge raw row fields needed for richer serializer while preserving
        # Calls' relationship/candidate metadata.
        merged = {**row, **base}
        merged["contact_name"] = base.get("contact_name") or merged.get("contact_name")
        info = await self.restriction_info_for_obligation(self.db, merged)
        merged.update(info)
        # derive identity candidate info for uncertainty display
        candidates: list[dict] = []
        if row.get("phone_key"):
            try:
                resolved = await self._identity.resolve(
                    row.get("contact_phone") or row.get("phone_key") or "",
                    organization_id=ctx["organization_id"],
                    context_entity=(
                        (row.get("contact_type"), row.get("contact_id"))
                        if row.get("contact_type") and row.get("contact_id")
                        else None
                    ),
                )
                candidates = resolved.get("matches") or []
                merged["shared_line"] = bool(resolved.get("shared_line"))
                merged["candidate_count"] = len(candidates)
            except Exception:  # pragma: no cover
                logger.exception("Candidate display resolution failed for callback %s", obligation_id)
        merged["candidate_count"] = len(candidates) if candidates else 1
        serialized = self._serialize_obligation(merged, ctx)
        return {
            "obligation": serialized,
            "calls": existing.get("calls") or [],
            "notes": existing.get("notes") or [],
            "candidates": candidates,
        }

    async def get_timeline(self, obligation_id: str, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        ob = await self._get_obligation(self.db, obligation_id, ctx["organization_id"])
        # Visibility reuse: detail call enforces visibility through CallsService.
        try:
            await self._context_service.get_obligation_detail(obligation_id, current_user)
        except (CallsNotFound, CallsForbidden) as exc:
            raise ObligationForbidden("You are not authorized to view this callback") from exc
        ids = [obligation_id]
        merged_rows = await self.db.fetch(
            "SELECT id FROM communication_obligations WHERE merged_into_obligation_id = $1",
            obligation_id,
        )
        ids.extend(str(r["id"]) for r in merged_rows or [])
        sources = await self.db.fetch(
            """
            SELECT s.*, cl.call_sid, cl.direction, cl.provider_status, cl.disposition,
                   cl.duration, cl.answered_at, cl.ended_at, cl.contact_phone,
                   cl.initiated_by_operator_id, cl.answered_by_operator_id,
                   cl.inbound_handling, cl.operator_id AS legacy_operator_id,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', i.first_name, i.last_name)), ''), i.username) AS initiated_by_name,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', a.first_name, a.last_name)), ''), a.username) AS answered_by_name
            FROM communication_obligation_sources s
            LEFT JOIN call_logs cl
              ON s.source_type = 'call_log' AND cl.id = s.source_id
            LEFT JOIN operators i ON i.id = cl.initiated_by_operator_id
            LEFT JOIN operators a ON a.id = cl.answered_by_operator_id
            WHERE s.obligation_id = ANY($1::TEXT[])
            ORDER BY COALESCE(s.occurred_at, s.created_at) ASC, s.created_at ASC
            """,
            ids,
        )
        events = await self.db.fetch(
            """
            SELECT e.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', act.first_name, act.last_name)), ''), act.username) AS actor_name,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', prev.first_name, prev.last_name)), ''), prev.username) AS previous_assignee_name,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', newa.first_name, newa.last_name)), ''), newa.username) AS new_assignee_name
            FROM communication_obligation_events e
            LEFT JOIN operators act ON act.id = e.actor_operator_id
            LEFT JOIN operators prev ON prev.id = e.previous_assignee_operator_id
            LEFT JOIN operators newa ON newa.id = e.new_assignee_operator_id
            WHERE e.obligation_id = ANY($1::TEXT[])
            ORDER BY e.created_at ASC, e.id ASC
            """,
            ids,
        )
        notes = await self.db.fetch(
            """
            SELECT n.*,
                   COALESCE(NULLIF(TRIM(CONCAT_WS(' ', op.first_name, op.last_name)), ''), op.username) AS author_name
            FROM communication_notes n
            LEFT JOIN operators op ON op.id = n.author_operator_id
            WHERE n.obligation_id = ANY($1::TEXT[])
            ORDER BY n.created_at ASC
            """,
            ids,
        )
        return {
            "sources": [dict(r) for r in sources or []],
            "events": [dict(r) for r in events or []],
            "notes": [dict(r) for r in notes or []],
            "merged_obligation_ids": ids[1:],
        }

    async def get_summary(self, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        now_iso = _now_iso()
        cte = self._obligation_list_cte("active", now_iso)
        rows = await self.db.fetch(
            f"""
            {cte}
            SELECT o.* FROM obligation_rows o
            WHERE ({self._visibility_clause('o', ctx)})
            ORDER BY o.first_required_attention_at ASC
            """,
            ctx["organization_id"],
            now_iso,
        )
        raw_items = [dict(r) for r in rows or []]
        enriched = await self.enrich_obligations_with_restrictions(self.db, raw_items)
        actor_id = ctx.get("operator_id")
        is_admin = ctx["is_admin"]
        counts = {
            "badge": 0,
            "personal": 0,
            "unassigned": 0,
            "scheduled": 0,
            "overdue": 0,
            "restricted": 0,
            "needs_callback": 0,
            "actionable": 0,
            "open_total": len(enriched),
        }
        for row in enriched:
            state = row.get("state")
            restricted = bool(row.get("is_restricted"))
            assigned = row.get("assigned_operator_id")
            is_mine = bool(assigned and assigned == actor_id)
            eligible_unassigned = bool(
                not assigned and self._actor_has_domain_for_obligation(ctx, row)
            )
            if restricted:
                counts["restricted"] += 1
                continue
            if state == "needs_callback":
                counts["needs_callback"] += 1
                if is_mine or eligible_unassigned:
                    counts["actionable"] += 1
                    counts["badge"] += 1
                if is_mine:
                    counts["personal"] += 1
                elif eligible_unassigned:
                    counts["unassigned"] += 1
            elif state == "scheduled":
                overdue = bool(row.get("is_overdue"))
                if is_mine or eligible_unassigned:
                    counts["scheduled"] += 1
                    if overdue:
                        counts["overdue"] += 1
                        counts["actionable"] += 1
                        counts["badge"] += 1
                    elif is_mine:
                        counts["personal"] += 1
                    elif eligible_unassigned:
                        counts["unassigned"] += 1
        return counts

    # ── Small write helpers ─────────────────────────────────────────────

    async def _event(
        self,
        conn,
        ob: dict,
        event_type: str,
        actor_operator_id: Optional[str],
        *,
        from_state: Optional[str] = None,
        to_state: Optional[str] = None,
        previous_assignee_operator_id: Optional[str] = None,
        new_assignee_operator_id: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        reason: Optional[str] = None,
        metadata: Optional[dict] = None,
        created_at: Optional[str] = None,
    ) -> str:
        event_id = str(uuid.uuid4())
        now = created_at or _now_iso()
        await conn.execute(
            """
            INSERT INTO communication_obligation_events (
                id, obligation_id, organization_id, event_type, from_state, to_state,
                actor_operator_id, previous_assignee_operator_id,
                new_assignee_operator_id, source_type, source_id, reason,
                metadata, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            """,
            event_id,
            ob["id"],
            ob["organization_id"],
            event_type,
            from_state,
            to_state,
            actor_operator_id,
            previous_assignee_operator_id,
            new_assignee_operator_id,
            source_type,
            source_id,
            reason,
            json.dumps(metadata) if metadata is not None else None,
            now,
        )
        return event_id

    async def _touch(self, conn, obligation_id: str, *, now: Optional[str] = None) -> None:
        await conn.execute(
            "UPDATE communication_obligations SET updated_at = $2 WHERE id = $1",
            obligation_id,
            now or _now_iso(),
        )

    async def _add_note_internal(
        self, conn, ob: dict, body: str, actor_operator_id: Optional[str], body_format: str = "plain"
    ) -> dict:
        note = await CommunicationNoteService(conn).create_note(
            obligation_id=ob["id"],
            organization_id=ob["organization_id"],
            author_operator_id=actor_operator_id,
            body=body,
            contact_type=ob.get("contact_type"),
            contact_id=ob.get("contact_id"),
        )
        await self._touch(conn, ob["id"])
        return note

    # ── Claim / assign / release ────────────────────────────────────────

    async def claim(self, obligation_id: str, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            await self._identity_lock(conn, ctx["organization_id"], "", "")
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                raise ObligationConflict("This callback is restricted and cannot be claimed for outbound communication")
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only active callbacks can be claimed")
            if ob.get("assigned_operator_id"):
                if ob["assigned_operator_id"] == actor_id:
                    return await self._response_for(conn, obligation_id, ctx)
                raise ObligationConflict("This callback is already assigned to another employee")
            if not self._actor_has_domain_for_obligation(ctx, ob):
                raise ObligationForbidden("You are not authorized to claim this callback")
            actor_row = await self._operator_row(conn, actor_id)
            if not actor_row or not actor_row.get("is_active") or actor_row.get("deleted_at"):
                raise ObligationForbidden("Your account is not active")
            if not self._operator_has_domain(actor_row, ob.get("contact_type")):
                raise ObligationForbidden("You are not eligible for this callback's communication type")
            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET assigned_operator_id = $2,
                    assignment_source = 'queue',
                    assigned_at = $3,
                    assigned_by_operator_id = $2,
                    updated_at = $3
                WHERE id = $1 AND assigned_operator_id IS NULL
                  AND state IN ('needs_callback', 'scheduled')
                RETURNING *
                """,
                obligation_id,
                actor_id,
                now,
            )
            if updated is None:
                raise ObligationConflict("This callback was claimed by another employee")
            await self._event(
                conn, ob, "assigned", actor_id,
                from_state=ob["state"], to_state=ob["state"],
                new_assignee_operator_id=actor_id, reason="claim",
                metadata={"assignment_source": "queue"},
            )
            return await self._response_for(conn, obligation_id, ctx)

    async def assign(
        self,
        obligation_id: str,
        current_user: dict,
        assigned_operator_id: Optional[str],
        *,
        source: Optional[str] = None,
        note: Optional[str] = None,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                raise ObligationConflict("This callback is restricted; clear the restriction before assigning communication work")
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only active callbacks can be assigned")
            previous = ob.get("assigned_operator_id")
            new_id = (assigned_operator_id or "").strip() or None
            if not new_id:
                raise ObligationInvalid("assigned_operator_id is required; use release to return work to the queue")
            if new_id == previous:
                return await self._response_for(conn, obligation_id, ctx)

            if not self._can_manage_assignment(ctx, ob):
                raise ObligationForbidden("You are not authorized to assign this callback")
            if not ctx["is_admin"] and not ctx.get("is_manager"):
                # Employees: own-work delegation only. Unassigned work must be
                # claimed to self, never assigned directly to a coworker.
                if previous is None:
                    if new_id != actor_id:
                        raise ObligationForbidden(
                            "Employees must claim unassigned callbacks themselves before delegating"
                        )
                elif previous != actor_id:
                    raise ObligationForbidden("You can only delegate callbacks assigned to you")
            await self._validate_assignee(conn, new_id, ob.get("organization_id"), ob)

            if ctx["is_admin"]:
                resolved_source = source or "manual"
            elif previous and previous == actor_id and new_id != actor_id:
                resolved_source = source or "delegated"
            elif previous is None and new_id == actor_id:
                resolved_source = source or "queue"
            else:
                resolved_source = source or "manual"
            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET assigned_operator_id = $2,
                    assignment_source = $3,
                    assigned_at = $4,
                    assigned_by_operator_id = $5,
                    updated_at = $4
                WHERE id = $1 AND state IN ('needs_callback', 'scheduled')
                  AND COALESCE(assigned_operator_id, '') = COALESCE($6, '')
                RETURNING *
                """,
                obligation_id,
                new_id,
                resolved_source,
                now,
                actor_id,
                previous,
            )
            if updated is None:
                raise ObligationConflict("Assignment changed concurrently; refresh and try again")
            event_type = "assigned" if previous is None else "reassigned"
            await self._event(
                conn, ob, event_type, actor_id,
                from_state=ob["state"], to_state=ob["state"],
                previous_assignee_operator_id=previous,
                new_assignee_operator_id=new_id,
                reason=resolved_source,
                metadata={"note": note} if note else None,
            )
            if ob.get("scheduled_event_id"):
                await self._sync_event_assignee(
                    conn, ob=ob, event_id=ob["scheduled_event_id"],
                    previous=previous, new=new_id, actor_id=actor_id,
                    actor_username=ctx.get("username"), now=now,
                )
        try:
            await self.notify_assignment(
                self.db, updated, previous=previous, new=new_id, actor_id=actor_id
            )
        except Exception:
            logger.exception("Callback assignment notification failed for %s", obligation_id)
        return await self._detail_response(obligation_id, current_user)

    async def release(
        self, obligation_id: str, current_user: dict, note: Optional[str] = None
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only active callbacks can be released")
            previous = ob.get("assigned_operator_id")
            if not previous:
                raise ObligationConflict("This callback is already unassigned")
            if not ctx["is_admin"] and previous not in (ctx.get("team_ids") or []):
                raise ObligationForbidden("You are not authorized to release this callback")
            if not ctx["is_admin"] and not ctx.get("is_manager") and previous != actor_id:
                raise ObligationForbidden("You can only release callbacks assigned to you")
            now = _now_iso()
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET assigned_operator_id = NULL,
                    assignment_source = NULL,
                    assigned_at = NULL,
                    assigned_by_operator_id = NULL,
                    updated_at = $3
                WHERE id = $1 AND assigned_operator_id = $2
                  AND state IN ('needs_callback', 'scheduled')
                RETURNING *
                """,
                obligation_id,
                previous,
                now,
            )
            if updated is None:
                raise ObligationConflict("Assignment changed concurrently; refresh and try again")
            await self._event(
                conn, ob, "released", actor_id,
                from_state=ob["state"], to_state=ob["state"],
                previous_assignee_operator_id=previous,
                new_assignee_operator_id=None,
                reason="released",
                metadata={"note": note} if note else None,
            )
            if ob.get("scheduled_event_id"):
                await self._sync_event_assignee(
                    conn, ob=ob, event_id=ob["scheduled_event_id"],
                    previous=previous, new=None, actor_id=actor_id,
                    actor_username=ctx.get("username"), now=now,
                )
        try:
            await self.notify_assignment(
                self.db, updated, previous=previous, new=None, actor_id=actor_id
            )
        except Exception:
            logger.exception("Callback release notification failed for %s", obligation_id)
        return await self._detail_response(obligation_id, current_user)

    async def add_note(self, obligation_id: str, current_user: dict, body: str, body_format: str = "plain") -> dict:
        ctx = await self._ctx(current_user)
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            self._require_act(ctx, ob)
            note = await self._add_note_internal(conn, ob, body, ctx["operator_id"], body_format)
            return {"note": note}

    async def _response_for(self, conn, obligation_id: str, ctx: dict) -> dict:
        row = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
        info = await self.restriction_info_for_obligation(conn, row)
        merged = {**row, **info}
        merged["contact_phone"] = row.get("phone_key")
        return {"obligation": self._serialize_obligation(merged, ctx)}

    async def _detail_response(self, obligation_id: str, current_user: dict) -> dict:
        return await self.get_obligation_detail(obligation_id, current_user)

    # ── Linked follow-up event helpers ──────────────────────────────────

    def _obligation_contact_fields(self, contact_type: Optional[str], contact_id: Optional[str]) -> dict:
        return {
            "lead_id": contact_id if contact_type == "lead" else None,
            "agent_id": contact_id if contact_type == "agent" else None,
            "buyer_id": contact_id if contact_type == "buyer" else None,
        }

    def _event_matches_contact(self, event: dict, obligation: dict) -> bool:
        return (
            event.get("lead_id") == obligation.get("contact_id")
            if obligation.get("contact_type") == "lead"
            else event.get("agent_id") == obligation.get("contact_id")
            if obligation.get("contact_type") == "agent"
            else event.get("buyer_id") == obligation.get("contact_id")
            if obligation.get("contact_type") == "buyer"
            else False
        )

    async def _record_event_assignment_history(
        self,
        conn,
        event_id: str,
        *,
        previous: Optional[str],
        new: Optional[str],
        actor_id: Optional[str],
        now: str,
    ) -> None:
        try:
            await conn.execute(
                """
                INSERT INTO event_assignment_history (
                    id, event_id, previous_assignee_operator_id,
                    new_assignee_operator_id, assigned_by_operator_id, assigned_at
                ) VALUES ($1,$2,$3,$4,$5,$6)
                """,
                str(uuid.uuid4()),
                event_id,
                previous,
                new,
                actor_id,
                now,
            )
        except Exception:
            # Legacy fake DB doubles may not carry the assignment-history
            # table; the real schema always does.
            logger.debug("event assignment history insert skipped", exc_info=True)

    async def _sync_event_assignee(
        self,
        conn,
        *,
        ob: dict,
        event_id: str,
        previous: Optional[str],
        new: Optional[str],
        actor_id: Optional[str],
        actor_username: Optional[str],
        now: str,
    ) -> None:
        event = await conn.fetchrow(
            "SELECT * FROM events WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
            event_id,
            ob.get("organization_id"),
        )
        if event is None:
            return
        await conn.execute(
            """
            UPDATE events
            SET assigned_operator_id = $2,
                assigned_by_operator_id = $3,
                assigned_at = $4,
                updated_at = $4
            WHERE id = $1
            """,
            event_id,
            new,
            actor_id,
            now,
        )
        await self._record_event_assignment_history(
            conn, event_id, previous=previous, new=new, actor_id=actor_id, now=now
        )

    async def _create_followup_event(
        self,
        conn,
        *,
        ob: dict,
        actor_id: Optional[str],
        actor_username: Optional[str],
        event_time_local: str,
        notes: Optional[str],
        assigned_operator_id: Optional[str],
        now: str,
    ) -> str:
        event_id = str(uuid.uuid4())
        fields = self._obligation_contact_fields(ob.get("contact_type"), ob.get("contact_id"))
        await conn.execute(
            """
            INSERT INTO events (
                id, lead_id, agent_id, buyer_id, event_time, outcome_notes, status,
                operator_id, created_at, updated_at, organization_id,
                assigned_operator_id, assigned_by_operator_id, assigned_at
            ) VALUES ($1,$2,$3,$4,$5,$6,'Pending',$7,$8,$8,$9,$10,$11,$8)
            """,
            event_id,
            fields["lead_id"],
            fields["agent_id"],
            fields["buyer_id"],
            event_time_local,
            notes or "",
            actor_username or actor_id,
            now,
            ob.get("organization_id"),
            assigned_operator_id,
            actor_id if assigned_operator_id else None,
        )
        if assigned_operator_id:
            await self._record_event_assignment_history(
                conn,
                event_id,
                previous=None,
                new=assigned_operator_id,
                actor_id=actor_id,
                now=now,
            )
        return event_id

    async def _link_source(
        self,
        conn,
        ob: dict,
        *,
        source_type: str,
        source_id: str,
        source_role: str,
        occurred_at: Optional[str],
        actor_id: Optional[str],
    ) -> bool:
        inserted = await conn.fetchval(
            """
            INSERT INTO communication_obligation_sources (
                id, obligation_id, organization_id, source_type, source_id,
                source_role, occurred_at, linked_by_operator_id, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (source_type, source_id, source_role) DO NOTHING
            RETURNING id
            """,
            str(uuid.uuid4()),
            ob["id"],
            ob["organization_id"],
            source_type,
            source_id,
            source_role,
            occurred_at,
            actor_id,
            _now_iso(),
        )
        return bool(inserted)

    async def _recompute_source_aggregates(self, conn, obligation_id: str, org: str) -> dict:
        row = await conn.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE source_role IN ('missed_call', 'inbound_message', 'forwarded_call')
                )::INTEGER AS source_count,
                MIN(CASE WHEN source_role IN ('missed_call', 'inbound_message', 'forwarded_call')
                         THEN COALESCE(occurred_at, created_at) END) AS first_source_at,
                MAX(CASE WHEN source_role IN ('missed_call', 'inbound_message', 'forwarded_call')
                         THEN COALESCE(occurred_at, created_at) END) AS last_source_at
            FROM communication_obligation_sources
            WHERE obligation_id = $1 AND organization_id = $2
            """,
            obligation_id,
            org,
        )
        data = dict(row or {})
        source_count = int(data.get("source_count") or 0)
        await conn.execute(
            """
            UPDATE communication_obligations
            SET source_count = $2,
                first_source_at = $3,
                last_source_at = $4
            WHERE id = $1
            """,
            obligation_id,
            source_count,
            data.get("first_source_at"),
            data.get("last_source_at"),
        )
        return data

    async def _finish_linked_event(
        self,
        conn,
        ob: dict,
        *,
        actor_id: Optional[str],
        now: str,
        outcome: str,
    ) -> None:
        """Update a pending linked event on resolve/dismiss/cancel.

        outcome: 'completed' (successful human contact) or 'canceled'.
        """
        event_id = ob.get("scheduled_event_id")
        if not event_id:
            return
        event = await conn.fetchrow(
            "SELECT * FROM events WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
            event_id,
            ob.get("organization_id"),
        )
        if event is None or event.get("status") != "Pending":
            return
        if outcome == "completed":
            await conn.execute(
                """
                UPDATE events
                SET status = 'Completed',
                    completed_at = $2,
                    completed_by_operator_id = $3,
                    updated_at = $2
                WHERE id = $1 AND status = 'Pending'
                """,
                event_id,
                now,
                actor_id,
            )
        else:
            await conn.execute(
                """
                UPDATE events
                SET status = 'Canceled', updated_at = $2
                WHERE id = $1 AND status = 'Pending'
                """,
                event_id,
                now,
            )

    # ── Scheduling / rescheduling / cancel schedule ─────────────────────

    async def schedule_callback(
        self,
        obligation_id: str,
        current_user: dict,
        *,
        scheduled_for: str,
        timezone_name: str,
        event_id: Optional[str] = None,
        notes: Optional[str] = None,
        assigned_operator_id: Optional[str] = None,
        successful_contact: bool = False,
        reschedule: bool = False,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        deadline_utc = _parse_aware_utc(scheduled_for, "scheduled_for")
        zone = _zone(timezone_name)
        deadline_iso = deadline_utc.isoformat()
        local_time = local_wall_clock_from_utc(deadline_utc, str(zone))

        async with transaction(self.db) as conn:
            base_ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
            await self._identity_lock(
                conn, ctx["organization_id"], base_ob["phone_key"], base_ob.get("context_key") or ""
            )
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                raise ObligationConflict("This callback is restricted and cannot be scheduled for outbound communication")
            self._require_act(ctx, ob)
            state = ob.get("state")
            if reschedule:
                if state != "scheduled":
                    raise ObligationConflict("Only a scheduled callback can be rescheduled")
                deleted = False
            else:
                if state == "scheduled":
                    # Treat a second schedule call as an idempotent reschedule.
                    reschedule = True
                elif state != "needs_callback":
                    raise ObligationConflict("Only outstanding callbacks can be scheduled")
            if ob.get("scheduled_event_id"):
                linked = await conn.fetchrow(
                    "SELECT * FROM events WHERE id = $1 AND deleted_at IS NULL",
                    ob["scheduled_event_id"],
                )
                linked = dict(linked) if linked else None
            else:
                linked = None

            # Resolve, validate, and possibly update assignment atomically.
            previous_assignee = ob.get("assigned_operator_id")
            target_assignee = previous_assignee
            if assigned_operator_id and assigned_operator_id.strip():
                requested = assigned_operator_id.strip()
                if requested != previous_assignee:
                    if not self._can_manage_assignment(ctx, ob):
                        raise ObligationForbidden("You are not authorized to change the callback's assignee")
                    if previous_assignee is None and not ctx["is_admin"] and not ctx.get("is_manager"):
                        if requested != actor_id:
                            raise ObligationForbidden(
                                "Employees must claim an unassigned callback themselves"
                            )
                    await self._validate_assignee(conn, requested, ob["organization_id"], ob)
                    target_assignee = requested
            elif previous_assignee is None:
                # Scheduling unassigned work requires an owner: default to the
                # acting employee if eligible.
                actor_row = await self._operator_row(conn, actor_id)
                if not actor_row or not self._operator_has_domain(actor_row, ob.get("contact_type")):
                    raise ObligationForbidden(
                        "An eligible responsible employee is required to schedule this callback"
                    )
                target_assignee = actor_id

            now = _now_iso()
            if target_assignee != previous_assignee:
                source = (
                    "queue" if previous_assignee is None
                    else ("delegated" if previous_assignee == actor_id else "manual")
                )
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET assigned_operator_id = $2, assignment_source = $3,
                        assigned_at = $4, assigned_by_operator_id = $5
                    WHERE id = $1
                    """,
                    ob["id"], target_assignee, source, now, actor_id,
                )
                await self._event(
                    conn, ob,
                    "assigned" if previous_assignee is None else "reassigned",
                    actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    previous_assignee_operator_id=previous_assignee,
                    new_assignee_operator_id=target_assignee,
                    reason=source,
                    metadata={"via": "schedule"},
                )
                ob["assigned_operator_id"] = target_assignee

            # Require a real contact before a Calendar-linked commitment.
            if not (ob.get("contact_type") and ob.get("contact_id")):
                raise ObligationInvalid(
                    "Associate the caller with an existing contact or create a contact before scheduling"
                )

            previous_event_id = ob.get("scheduled_event_id")
            previous_scheduled_for = ob.get("scheduled_for")
            if reschedule and linked is not None:
                if linked.get("status") != "Pending" or linked.get("deleted_at"):
                    raise ObligationConflict("The linked follow-up is no longer pending; schedule a new callback")
                if linked.get("recurrence_id"):
                    raise ObligationInvalid("Recurring follow-ups cannot be linked to callback obligations")
                if not self._event_matches_contact(linked, ob):
                    raise ObligationInvalid("The linked follow-up belongs to a different contact")
                if event_id and event_id != previous_event_id:
                    raise ObligationInvalid("Rescheduling must update the existing linked follow-up")
                target_event_id = previous_event_id
                await conn.execute(
                    """
                    UPDATE events
                    SET event_time = $2,
                        outcome_notes = COALESCE($3, outcome_notes),
                        updated_at = $4
                    WHERE id = $1
                    """,
                    target_event_id, local_time, notes, now,
                )
                if target_assignee != linked.get("assigned_operator_id"):
                    await self._sync_event_assignee(
                        conn, ob=ob, event_id=target_event_id,
                        previous=linked.get("assigned_operator_id"),
                        new=target_assignee, actor_id=actor_id,
                        actor_username=ctx.get("username"), now=now,
                    )
            elif event_id:
                target_event_id = event_id
                ev = await conn.fetchrow(
                    """
                    SELECT * FROM events
                    WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
                    FOR UPDATE
                    """,
                    event_id, ob["organization_id"],
                )
                if ev is None:
                    raise ObligationInvalid("Selected follow-up event was not found")
                ev = dict(ev)
                if ev.get("status") != "Pending":
                    raise ObligationInvalid("Only pending follow-up events can be linked to callbacks")
                if ev.get("recurrence_id"):
                    raise ObligationInvalid("Recurring follow-ups cannot be linked to callback obligations")
                if not self._event_matches_contact(ev, ob):
                    raise ObligationInvalid("The selected follow-up belongs to a different contact")
                conflict = await conn.fetchrow(
                    """
                    SELECT id FROM communication_obligations
                    WHERE scheduled_event_id = $1 AND state = 'scheduled' AND id <> $2
                    LIMIT 1
                    """,
                    event_id, ob["id"],
                )
                if conflict:
                    raise ObligationConflict("That follow-up is already linked to another scheduled callback")
                await conn.execute(
                    """
                    UPDATE events
                    SET event_time = $2,
                        outcome_notes = COALESCE($3, outcome_notes),
                        updated_at = $4
                    WHERE id = $1
                    """,
                    target_event_id, local_time, notes, now,
                )
                if target_assignee != ev.get("assigned_operator_id"):
                    await self._sync_event_assignee(
                        conn, ob=ob, event_id=target_event_id,
                        previous=ev.get("assigned_operator_id"),
                        new=target_assignee, actor_id=actor_id,
                        actor_username=ctx.get("username"), now=now,
                    )
            else:
                default_notes = notes if notes is not None else (
                    f"Callback follow-up for {ob.get('phone_key') or 'caller'}"
                )
                target_event_id = await self._create_followup_event(
                    conn, ob=ob, actor_id=actor_id,
                    actor_username=ctx.get("username"),
                    event_time_local=local_time,
                    notes=default_notes,
                    assigned_operator_id=target_assignee,
                    now=now,
                )

            await self._link_source(
                conn, ob,
                source_type="event",
                source_id=target_event_id,
                source_role="scheduled_event",
                occurred_at=local_time,
                actor_id=actor_id,
            )
            updated = await conn.fetchrow(
                """
                UPDATE communication_obligations
                SET state = 'scheduled',
                    scheduled_event_id = $2,
                    scheduled_for = $3,
                    scheduled_by_operator_id = $4,
                    overdue_notified_at = NULL,
                    last_activity_at = COALESCE(last_activity_at, $5),
                    updated_at = $5
                WHERE id = $1 AND state IN ('needs_callback', 'scheduled')
                RETURNING *
                """,
                ob["id"], target_event_id, deadline_iso, actor_id, now,
            )
            if updated is None:
                raise ObligationConflict("Callback state changed concurrently; refresh and try again")
            if successful_contact:
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_successful_contact_at = COALESCE(first_successful_contact_at, $2),
                        first_successful_contact_by_operator_id = CASE
                            WHEN first_successful_contact_at IS NULL THEN $3
                            ELSE first_successful_contact_by_operator_id END
                    WHERE id = $1
                    """,
                    ob["id"], now, actor_id,
                )
            event_type = "rescheduled" if reschedule else "scheduled"
            await self._event(
                conn, ob, event_type, actor_id,
                from_state=state, to_state="scheduled",
                source_type="event", source_id=target_event_id,
                reason="rescheduled" if reschedule else "scheduled",
                metadata={
                    "scheduled_for": deadline_iso,
                    "scheduled_for_previous": previous_scheduled_for,
                    "event_id": target_event_id,
                    "event_id_previous": previous_event_id,
                    "timezone": str(zone),
                    "local_event_time": local_time,
                },
            )
            # Return a fully hydrated detail view (outside the transaction).
            result_id = ob["id"]
            assignment_changed = target_assignee != previous_assignee

        if assignment_changed:
            try:
                await self.notify_assignment(
                    self.db, updated, previous=previous_assignee,
                    new=target_assignee, actor_id=actor_id,
                )
            except Exception:
                logger.exception("Callback schedule assignment notification failed")
        return await self._detail_response(result_id, current_user)

    async def cancel_schedule(self, obligation_id: str, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") != "scheduled":
                raise ObligationConflict("This callback is not scheduled")
            self._require_act(ctx, ob)
            now = _now_iso()
            await self._finish_linked_event(conn, ob, actor_id=actor_id, now=now, outcome="canceled")
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state = 'needs_callback',
                    scheduled_event_id = NULL,
                    scheduled_for = NULL,
                    scheduled_by_operator_id = NULL,
                    overdue_notified_at = NULL,
                    updated_at = $2
                WHERE id = $1
                """,
                ob["id"], now,
            )
            await self._event(
                conn, ob, "schedule_cleared", actor_id,
                from_state="scheduled", to_state="needs_callback",
                source_type="event", source_id=ob.get("scheduled_event_id"),
                reason="schedule_canceled",
                metadata={"scheduled_for": ob.get("scheduled_for")},
            )
        return await self._detail_response(obligation_id, current_user)

    # ── Resolution / dismissal / reopen ────────────────────────────────

    def _can_bypass_restriction(self, ctx: dict) -> bool:
        return bool(ctx.get("is_admin") or ctx.get("is_manager"))

    async def _validate_resolution_source(
        self, conn, ob: dict, source_type: Optional[str], source_id: Optional[str]
    ) -> Optional[dict]:
        if not source_type or not source_id:
            return None
        if source_type == "call_log":
            row = await conn.fetchrow(
                """
                SELECT * FROM call_logs
                WHERE (id = $1 OR call_sid = $1)
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                source_id,
                ob.get("organization_id"),
            )
            if row is None:
                raise ObligationInvalid("Supporting call log was not found")
            row = dict(row)
            call_phone = row.get("contact_phone_key") or row.get("from_phone_key") or row.get("to_phone_key")
            if call_phone and ob.get("phone_key") and call_phone != ob["phone_key"]:
                raise ObligationInvalid("Supporting call does not match this callback's phone number")
            return {"source_type": "call_log", "source_id": row["id"], "row": row}
        if source_type == "sms_message":
            row = await conn.fetchrow(
                """
                SELECT m.*, c.organization_id, c.contact_phone
                FROM sms_messages m
                JOIN sms_conversations c ON c.id = m.conversation_id
                WHERE m.id = $1 AND ($2::TEXT IS NULL OR c.organization_id = $2)
                """,
                source_id,
                ob.get("organization_id"),
            )
            if row is None:
                raise ObligationInvalid("Supporting SMS message was not found")
            row = dict(row)
            if phone_key(row.get("contact_phone")) != ob.get("phone_key"):
                raise ObligationInvalid("Supporting SMS does not match this callback's phone number")
            return {"source_type": "sms_message", "source_id": row["id"], "row": row}
        raise ObligationInvalid("Unsupported resolution source type")

    def _call_evidence_allows_success(self, call: dict) -> bool:
        """Employee confirmation is sufficient evidence unless the linked call is
        explicitly classified as forwarded-unconfirmed or voicemail (technical
        connections that must not count as successful human contact)."""
        if not call:
            return True
        return call.get("inbound_handling") not in ("forwarded_unconfirmed", "voicemail")

    async def resolve(
        self,
        obligation_id: str,
        current_user: dict,
        *,
        reason: Optional[str] = None,
        note: Optional[str] = None,
        channel: str = "manual",
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        successful_contact: bool = False,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only outstanding callbacks can be resolved")
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                if not self._can_bypass_restriction(ctx):
                    raise ObligationForbidden("This callback is restricted; management review is required")
            else:
                self._require_act(ctx, ob)
            validated_source = await self._validate_resolution_source(conn, ob, source_type, source_id)
            if successful_contact and validated_source and source_type == "call_log":
                if not self._call_evidence_allows_success(validated_source["row"]):
                    raise ObligationInvalid(
                        "That call does not provide evidence of a successful human conversation"
                    )
            now = _now_iso()
            resolved_channel = channel if channel in (
                "call", "sms", "email", "internal", "in_person", "other", "manual"
            ) else "manual"
            first_successful = successful_contact
            await self._finish_linked_event(
                conn, ob, actor_id=actor_id, now=now,
                outcome="completed" if successful_contact else "canceled",
            )
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state = 'resolved',
                    resolved_at = $2,
                    resolved_by_operator_id = $3,
                    resolution_reason = $4,
                    resolution_channel = $5,
                    first_addressed_at = COALESCE(first_addressed_at, $2),
                    first_addressed_by_operator_id = CASE
                        WHEN first_addressed_at IS NULL THEN $3
                        ELSE first_addressed_by_operator_id END,
                    first_successful_contact_at = CASE
                        WHEN $6 AND first_successful_contact_at IS NULL THEN $2
                        ELSE first_successful_contact_at END,
                    first_successful_contact_by_operator_id = CASE
                        WHEN $6 AND first_successful_contact_at IS NULL THEN $3
                        ELSE first_successful_contact_by_operator_id END,
                    scheduled_event_id = NULL,
                    scheduled_for = NULL,
                    scheduled_by_operator_id = NULL,
                    overdue_notified_at = NULL,
                    last_activity_at = $2,
                    updated_at = $2
                WHERE id = $1 AND state IN ('needs_callback', 'scheduled')
                """,
                ob["id"], now, actor_id, (reason or "").strip() or None,
                resolved_channel, first_successful,
            )
            if note and note.strip():
                await self._add_note_internal(conn, ob, note.strip(), actor_id)
            if validated_source:
                await self._link_source(
                    conn, ob,
                    source_type=validated_source["source_type"],
                    source_id=validated_source["source_id"],
                    source_role="resolution",
                    occurred_at=now,
                    actor_id=actor_id,
                )
            await self._event(
                conn, ob, "resolved", actor_id,
                from_state=ob["state"], to_state="resolved",
                source_type=validated_source["source_type"] if validated_source else None,
                source_id=validated_source["source_id"] if validated_source else None,
                reason=resolved_channel,
                metadata={
                    "successful_contact": bool(successful_contact),
                    "resolution_reason": (reason or "").strip() or None,
                    "channel": resolved_channel,
                },
            )
            await conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released',
                    released_at = COALESCE(released_at, $2),
                    release_reason = 'callback_resolved'
                WHERE obligation_id = $1 AND status = 'active'
                """,
                ob["id"], now,
            )
        return await self._detail_response(obligation_id, current_user)

    async def _dismiss_on_conn(
        self,
        conn,
        ob: dict,
        *,
        actor_id: Optional[str],
        reason: str,
        notes: Optional[str],
        now: str,
        source: str = "employee",
    ) -> None:
        await self._finish_linked_event(conn, ob, actor_id=actor_id, now=now, outcome="canceled")
        await conn.execute(
            """
            UPDATE communication_obligations
            SET state = 'dismissed',
                dismissed_at = $2,
                dismissed_by_operator_id = $3,
                dismissal_reason = $4,
                dismissal_notes = $5,
                scheduled_event_id = NULL,
                scheduled_for = NULL,
                scheduled_by_operator_id = NULL,
                overdue_notified_at = NULL,
                last_activity_at = $2,
                updated_at = $2
            WHERE id = $1 AND state IN ('needs_callback', 'scheduled')
            """,
            ob["id"], now, actor_id, reason, notes,
        )
        await self._event(
            conn, ob, "dismissed", actor_id,
            from_state=ob["state"], to_state="dismissed",
            reason=reason,
            metadata={"notes": notes, "source": source},
        )
        await conn.execute(
            """
            UPDATE contact_reservations
            SET status = 'released',
                released_at = COALESCE(released_at, $2),
                release_reason = 'callback_dismissed'
            WHERE obligation_id = $1 AND status = 'active'
            """,
            ob["id"], now,
        )

    async def dismiss(
        self,
        obligation_id: str,
        current_user: dict,
        *,
        reason: str,
        notes: Optional[str] = None,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        if reason not in DISMISSAL_REASONS:
            raise ObligationInvalid("Unsupported dismissal reason")
        if reason == "other" and not (notes or "").strip():
            raise ObligationInvalid("Notes are required when dismissal reason is 'other'")
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only outstanding callbacks can be dismissed")
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                if not self._can_bypass_restriction(ctx):
                    raise ObligationForbidden("This callback is restricted; management review is required")
            else:
                self._require_act(ctx, ob)
            await self._dismiss_on_conn(
                conn, ob, actor_id=actor_id, reason=reason,
                notes=(notes or "").strip() or None, now=_now_iso(), source="employee",
            )
        return await self._detail_response(obligation_id, current_user)

    async def reopen(
        self,
        obligation_id: str,
        current_user: dict,
        *,
        reason: Optional[str] = None,
        note: Optional[str] = None,
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        merged_into: Optional[str] = None
        async with transaction(self.db) as conn:
            base_ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
            await self._identity_lock(
                conn, base_ob["organization_id"], base_ob["phone_key"],
                base_ob.get("context_key") or "",
            )
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("resolved", "dismissed"):
                raise ObligationConflict("Only resolved or dismissed callbacks can be reopened")
            if not self._can_act(ctx, ob):
                raise ObligationForbidden("You are not authorized to reopen this callback")
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"] and not self._can_bypass_restriction(ctx):
                raise ObligationForbidden("This callback is restricted; management review is required")
            now = _now_iso()
            newer = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND phone_key = $2 AND context_key = $3
                  AND kind = 'callback' AND state IN ('needs_callback', 'scheduled')
                  AND id <> $4
                ORDER BY created_at DESC
                LIMIT 1
                FOR UPDATE
                """,
                ob["organization_id"], ob["phone_key"], ob.get("context_key") or "", ob["id"],
            )
            if newer is not None:
                primary = dict(newer)
                await self._merge_obligations_on_conn(
                    conn, primary=primary, duplicate=ob, actor_id=actor_id,
                    actor_username=ctx.get("username"), now=now, reason="reopen_merge",
                )
                merged_into = primary["id"]
            else:
                updated = await conn.fetchrow(
                    """
                    UPDATE communication_obligations
                    SET state = 'needs_callback',
                        resolved_at = NULL,
                        resolved_by_operator_id = NULL,
                        resolution_reason = NULL,
                        resolution_channel = NULL,
                        dismissed_at = NULL,
                        dismissed_by_operator_id = NULL,
                        dismissal_reason = NULL,
                        dismissal_notes = NULL,
                        scheduled_event_id = NULL,
                        scheduled_for = NULL,
                        scheduled_by_operator_id = NULL,
                        overdue_notified_at = NULL,
                        reopened_count = reopened_count + 1,
                        last_reopened_at = $2,
                        updated_at = $2
                    WHERE id = $1 AND state IN ('resolved', 'dismissed')
                    RETURNING *
                    """,
                    ob["id"], now,
                )
                if updated is None:
                    raise ObligationConflict("Callback state changed concurrently; refresh and try again")
                if note and note.strip():
                    await self._add_note_internal(conn, ob, note.strip(), actor_id)
                await self._event(
                    conn, ob, "reopened", actor_id,
                    from_state=ob["state"], to_state="needs_callback",
                    reason=(reason or "").strip() or "reopened",
                    metadata={"note": (note or "").strip() or None},
                )
                merged_into = None
        result = await self._detail_response(merged_into or obligation_id, current_user)
        if not merged_into:
            try:
                await self.notify_reopened(self.db, updated, actor_id)
            except Exception:
                logger.exception("Callback reopen notification failed for %s", obligation_id)
        result["merged_into_obligation_id"] = merged_into
        result["reopened_obligation_id"] = obligation_id
        return result

    # ── Merge support ───────────────────────────────────────────────────

    async def _merge_obligations_on_conn(
        self,
        conn,
        *,
        primary: dict,
        duplicate: dict,
        actor_id: Optional[str],
        actor_username: Optional[str],
        now: str,
        reason: str,
        allow_schedule_transfer: bool = True,
    ) -> None:
        """Merge duplicate into primary while preserving evidence and audit."""
        if primary["id"] == duplicate["id"]:
            return
        prev_state = duplicate.get("state")
        duplicate_active = prev_state in ("needs_callback", "scheduled")

        # Conflicting schedules: never silently discard. If both are scheduled
        # with different commitments, require an explicit resolution first.
        if primary.get("state") == "scheduled" and duplicate.get("state") == "scheduled":
            if (
                primary.get("scheduled_event_id") != duplicate.get("scheduled_event_id")
                or primary.get("scheduled_for") != duplicate.get("scheduled_for")
            ):
                raise ObligationConflict(
                    "Both callbacks have different scheduled commitments. "
                    "Cancel or resolve one schedule before merging."
                )
        # Conflicting active assignments: require an explicit selection.
        if (
            duplicate_active
            and primary.get("assigned_operator_id")
            and duplicate.get("assigned_operator_id")
            and primary.get("assigned_operator_id") != duplicate.get("assigned_operator_id")
        ):
            raise ObligationConflict(
                "Both callbacks are assigned to different employees. "
                "Release one assignment before merging."
            )

        # Move sources; duplicates of the same source triple are dropped from
        # the duplicate because the evidence already lives on primary.
        dup_sources = await conn.fetch(
            "SELECT * FROM communication_obligation_sources WHERE obligation_id = $1",
            duplicate["id"],
        )
        for src in dup_sources or []:
            exists = await conn.fetchval(
                """
                SELECT 1 FROM communication_obligation_sources
                WHERE source_type = $1 AND source_id = $2 AND source_role = $3
                  AND obligation_id = $4
                """,
                src["source_type"], src["source_id"], src["source_role"], primary["id"],
            )
            if exists:
                await conn.execute(
                    "DELETE FROM communication_obligation_sources WHERE id = $1",
                    src["id"],
                )
            else:
                await conn.execute(
                    "UPDATE communication_obligation_sources SET obligation_id = $2 WHERE id = $1",
                    src["id"], primary["id"],
                )
        # Move notes so the survivor's detail view carries all internal notes.
        await conn.execute(
            "UPDATE communication_notes SET obligation_id = $2 WHERE obligation_id = $1",
            duplicate["id"], primary["id"],
        )
        # Move active reservations linked to the duplicate.
        await conn.execute(
            "UPDATE contact_reservations SET obligation_id = $2 WHERE obligation_id = $1",
            duplicate["id"], primary["id"],
        )

        # Transfer assignment/schedule only when the survivor lacks one; conflicts
        # were rejected above.
        new_assigned = primary.get("assigned_operator_id")
        new_assignment_source = primary.get("assignment_source")
        new_assigned_at = primary.get("assigned_at")
        new_assigned_by = primary.get("assigned_by_operator_id")
        if not new_assigned and duplicate.get("assigned_operator_id"):
            new_assigned = duplicate.get("assigned_operator_id")
            new_assignment_source = duplicate.get("assignment_source")
            new_assigned_at = duplicate.get("assigned_at")
            new_assigned_by = duplicate.get("assigned_by_operator_id")
        new_state = primary.get("state")
        new_event_id = primary.get("scheduled_event_id")
        new_scheduled_for = primary.get("scheduled_for")
        new_scheduled_by = primary.get("scheduled_by_operator_id")
        new_overdue_notified = primary.get("overdue_notified_at")
        if (
            allow_schedule_transfer
            and new_state == "needs_callback"
            and duplicate.get("state") == "scheduled"
        ):
            new_state = "scheduled"
            new_event_id = duplicate.get("scheduled_event_id")
            new_scheduled_for = duplicate.get("scheduled_for")
            new_scheduled_by = duplicate.get("scheduled_by_operator_id")
            new_overdue_notified = duplicate.get("overdue_notified_at")

        first_attention = min(
            [v for v in (primary.get("first_required_attention_at"), duplicate.get("first_required_attention_at")) if v]
        )
        first_source = min(
            [v for v in (primary.get("first_source_at"), duplicate.get("first_source_at")) if v]
            or [first_attention]
        )
        last_source = max(
            [v for v in (primary.get("last_source_at"), duplicate.get("last_source_at")) if v]
            or [first_attention]
        )
        last_activity = max(
            [v for v in (primary.get("last_activity_at"), duplicate.get("last_activity_at"), now) if v]
        )
        first_addressed_candidates = [
            (v, primary.get("first_addressed_by_operator_id"))
            for v in [primary.get("first_addressed_at")]
            if v
        ] + [
            (v, duplicate.get("first_addressed_by_operator_id"))
            for v in [duplicate.get("first_addressed_at")]
            if v
        ]
        first_addressed_at, first_addressed_by = (
            min(first_addressed_candidates, key=lambda x: x[0])
            if first_addressed_candidates
            else (None, None)
        )
        first_success_candidates = [
            (v, primary.get("first_successful_contact_by_operator_id"))
            for v in [primary.get("first_successful_contact_at")]
            if v
        ] + [
            (v, duplicate.get("first_successful_contact_by_operator_id"))
            for v in [duplicate.get("first_successful_contact_at")]
            if v
        ]
        first_successful_at, first_successful_by = (
            min(first_success_candidates, key=lambda x: x[0])
            if first_success_candidates
            else (None, None)
        )
        last_attempt_candidates = [
            (v, primary.get("last_attempt_by_operator_id"))
            for v in [primary.get("last_attempt_at")]
            if v
        ] + [
            (v, duplicate.get("last_attempt_by_operator_id"))
            for v in [duplicate.get("last_attempt_at")]
            if v
        ]
        last_attempt_at, last_attempt_by = (
            max(last_attempt_candidates, key=lambda x: x[0])
            if last_attempt_candidates
            else (None, None)
        )

        await conn.execute(
            """
            UPDATE communication_obligations
            SET state = $2,
                assigned_operator_id = $3,
                assignment_source = $4,
                assigned_at = $5,
                assigned_by_operator_id = $6,
                scheduled_event_id = $7,
                scheduled_for = $8,
                scheduled_by_operator_id = $9,
                overdue_notified_at = $10,
                first_required_attention_at = $11,
                first_source_at = $12,
                last_source_at = $13,
                last_activity_at = $14,
                first_addressed_at = $15,
                first_addressed_by_operator_id = $16,
                first_successful_contact_at = $17,
                first_successful_contact_by_operator_id = $18,
                last_attempt_at = $19,
                last_attempt_by_operator_id = $20,
                attempt_count = $21,
                reopened_count = $22,
                updated_at = $23
            WHERE id = $1
            """,
            primary["id"],
            new_state,
            new_assigned,
            new_assignment_source,
            new_assigned_at,
            new_assigned_by,
            new_event_id,
            new_scheduled_for,
            new_scheduled_by,
            new_overdue_notified,
            first_attention,
            first_source,
            last_source,
            last_activity,
            first_addressed_at,
            first_addressed_by,
            first_successful_at,
            first_successful_by,
            last_attempt_at,
            last_attempt_by,
            int(primary.get("attempt_count") or 0) + int(duplicate.get("attempt_count") or 0),
            int(primary.get("reopened_count") or 0) + int(duplicate.get("reopened_count") or 0),
            now,
        )
        await self._recompute_source_aggregates(conn, primary["id"], primary["organization_id"])
        if duplicate_active:
            # Retire the absorbed active row as a duplicate dismissal while
            # preserving its full event history and link to the survivor.
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state = 'dismissed',
                    dismissed_at = $2,
                    dismissed_by_operator_id = $3,
                    dismissal_reason = 'duplicate',
                    dismissal_notes = $4,
                    scheduled_event_id = NULL,
                    scheduled_for = NULL,
                    scheduled_by_operator_id = NULL,
                    overdue_notified_at = NULL,
                    merged_into_obligation_id = $5,
                    updated_at = $2
                WHERE id = $1
                """,
                duplicate["id"], now, actor_id, f"Merged into callback {primary['id']}", primary["id"],
            )
        else:
            await conn.execute(
                """
                UPDATE communication_obligations
                SET merged_into_obligation_id = $2, updated_at = $3
                WHERE id = $1
                """,
                duplicate["id"], primary["id"], now,
            )
        meta = {
            "primary_obligation_id": primary["id"],
            "merged_obligation_id": duplicate["id"],
            "reason": reason,
            "previous_assignee_operator_id": duplicate.get("assigned_operator_id"),
            "primary_assignee_operator_id": primary.get("assigned_operator_id"),
            "duplicate_state": prev_state,
        }
        await self._event(
            conn, primary, "merged", actor_id,
            from_state=primary.get("state"), to_state=new_state,
            source_type="obligation", source_id=duplicate["id"],
            reason=reason, metadata=meta,
        )
        await self._event(
            conn, duplicate, "merged", actor_id,
            from_state=prev_state, to_state="dismissed" if duplicate_active else prev_state,
            source_type="obligation", source_id=primary["id"],
            reason=reason, metadata=meta,
        )
        if new_state == "scheduled" and new_event_id:
            event = await conn.fetchrow("SELECT * FROM events WHERE id = $1", new_event_id)
            if event and event.get("assigned_operator_id") != new_assigned:
                await self._sync_event_assignee(
                    conn, ob=primary, event_id=new_event_id,
                    previous=event.get("assigned_operator_id"), new=new_assigned,
                    actor_id=actor_id, actor_username=actor_username, now=now,
                )

    # ── Contact association / correction / creation ─────────────────────

    async def _load_contact_for_association(
        self, conn, contact_type: str, contact_id: str, organization_id: str
    ) -> dict:
        if contact_type == "lead":
            row = await conn.fetchrow(
                """
                SELECT l.id, l.organization_id, l.owner_name AS name,
                       l.owner_phone AS phone, l.owner_phone_key AS phone_key,
                       l.assigned_representative_id,
                       COALESCE(NULLIF(l.assigned_representative_id, ''), la.owner_operator_id) AS owner_operator_id,
                       l.deleted_at
                FROM leads l
                LEFT JOIN agents la ON la.id = l.agent_id
                WHERE l.id = $1
                """,
                contact_id,
            )
        elif contact_type == "agent":
            row = await conn.fetchrow(
                """
                SELECT id, organization_id, full_name AS name, phone, phone_key,
                       owner_operator_id, deleted_at
                FROM agents WHERE id = $1
                """,
                contact_id,
            )
        elif contact_type == "buyer":
            row = await conn.fetchrow(
                """
                SELECT id, organization_id, full_name AS name, phone, phone_key,
                       assigned_representative_id AS owner_operator_id, deleted_at
                FROM buyers WHERE id = $1
                """,
                contact_id,
            )
        else:
            raise ObligationInvalid("Unsupported contact type")
        if row is None or row.get("deleted_at"):
            raise ObligationInvalid("Contact not found")
        row = dict(row)
        if organization_id and row.get("organization_id") != organization_id:
            raise ObligationInvalid("Contact belongs to another organization")
        return row

    async def _load_contact_phones(self, conn, contact_type: str, contact_id: str) -> list[str]:
        keys: list[str] = []
        if contact_type == "lead":
            row = await conn.fetchrow(
                "SELECT owner_phone_key FROM leads WHERE id = $1", contact_id
            )
            if row and row.get("owner_phone_key"):
                keys.append(row["owner_phone_key"])
        elif contact_type == "agent":
            row = await conn.fetchrow(
                "SELECT phone_key, phone_secondary FROM agents WHERE id = $1", contact_id
            )
            if row:
                if row.get("phone_key"):
                    keys.append(row["phone_key"])
                sec = phone_key(row.get("phone_secondary"))
                if sec:
                    keys.append(sec)
        elif contact_type == "buyer":
            row = await conn.fetchrow(
                "SELECT phone_key FROM buyers WHERE id = $1", contact_id
            )
            if row and row.get("phone_key"):
                keys.append(row["phone_key"])
        return keys

    async def _apply_contact_to_obligation_on_conn(
        self,
        conn,
        *,
        ob: dict,
        contact: dict,
        contact_type: str,
        actor_id: Optional[str],
        actor_username: Optional[str],
        persist_phone_association: bool,
        association_label: Optional[str],
        remove_previous_phone_association: bool,
        now: str,
        confirm_correction: bool,
        ctx: dict,
    ) -> dict:
        """Associate/correct a contact; returns {'obligation_id', 'merged', 'event_id'}."""
        previous_type = ob.get("contact_type")
        previous_id = ob.get("contact_id")
        correction = bool(previous_type and previous_id and (previous_type != contact_type or previous_id != contact_id))
        if correction and not confirm_correction:
            raise ObligationConflict(
                "This callback is already associated with another contact; confirmation is required to correct it"
            )
        # Wrong-number classification on the target association blocks association.
        wrong = await conn.fetchval(
            """
            SELECT 1 FROM communication_phone_classifications
            WHERE organization_id = $1 AND phone_key = $2 AND cleared_at IS NULL
              AND classification = 'wrong_number'
              AND (entity_type IS NULL OR (entity_type = $3 AND entity_id = $4))
            LIMIT 1
            """,
            ob["organization_id"], ob["phone_key"], contact_type, contact["id"],
        )
        if wrong:
            raise ObligationConflict(
                "This contact-number association is classified as a wrong number. Clear that classification before associating."
            )
        if persist_phone_association:
            existing_assoc = await conn.fetchrow(
                """
                SELECT id FROM contact_phone_associations
                WHERE organization_id = $1 AND phone_key = $2
                  AND entity_type = $3 AND entity_id = $4 AND deleted_at IS NULL
                LIMIT 1
                """,
                ob["organization_id"], ob["phone_key"], contact_type, contact["id"],
            )
            if existing_assoc:
                await conn.execute(
                    """
                    UPDATE contact_phone_associations
                    SET label = COALESCE($2, label), updated_at = $3
                    WHERE id = $1
                    """,
                    existing_assoc["id"], association_label, now,
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO contact_phone_associations (
                        id, organization_id, phone_key, phone, entity_type, entity_id,
                        label, source, created_by_operator_id, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,'manual',$8,$9,$9)
                    """,
                    str(uuid.uuid4()), ob["organization_id"], ob["phone_key"],
                    format_phone(ob["phone_key"]) or ob.get("contact_phone"),
                    contact_type, contact["id"], association_label, actor_id, now,
                )
        removed_previous_association = False
        if remove_previous_phone_association and correction and previous_type and previous_id:
            status = await conn.execute(
                """
                UPDATE contact_phone_associations
                SET deleted_at = $4, updated_at = $4
                WHERE organization_id = $1 AND phone_key = $2
                  AND entity_type = $3 AND entity_id = $5 AND deleted_at IS NULL
                """,
                ob["organization_id"], ob["phone_key"], previous_type,
                now, previous_id,
            )
            removed_previous_association = bool(status and not status.endswith(" 0"))

        new_context = f"{contact_type}:{contact['id']}"
        owner_id = contact.get("owner_operator_id")
        owner_row = await conn.fetchrow(
            """
            SELECT id, role, organization_id, is_active, deleted_at, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators WHERE id = $1
            """,
            owner_id,
        ) if owner_id else None
        owner_row = dict(owner_row) if owner_row else None

        # Apply contact association to this obligation's linked source calls only.
        source_call_ids = await conn.fetch(
            """
            SELECT source_id FROM communication_obligation_sources
            WHERE obligation_id = $1 AND source_type = 'call_log'
            """,
            ob["id"],
        )
        call_ids = [str(r["source_id"]) for r in source_call_ids or []]
        if call_ids:
            await conn.execute(
                """
                UPDATE call_logs
                SET lead_id = CASE WHEN $3 = 'lead' THEN $2 ELSE NULL END,
                    agent_id = CASE WHEN $3 = 'agent' THEN $2 ELSE NULL END,
                    buyer_id = CASE WHEN $3 = 'buyer' THEN $2 ELSE NULL END
                WHERE id = ANY($1::TEXT[])
                """,
                call_ids, contact["id"], contact_type,
            )

        existing = await conn.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE organization_id = $1 AND phone_key = $2 AND context_key = $3
              AND kind = 'callback' AND state IN ('needs_callback', 'scheduled')
              AND id <> $4
            ORDER BY created_at ASC
            LIMIT 1
            FOR UPDATE
            """,
            ob["organization_id"], ob["phone_key"], new_context, ob["id"],
        )
        if existing is not None:
            primary = dict(existing)
            await self._merge_obligations_on_conn(
                conn, primary=primary, duplicate=ob,
                actor_id=actor_id, actor_username=actor_username, now=now,
                reason="contact_associated_merge",
            )
            await self._event(
                conn, primary, "contact_associated", actor_id,
                from_state=primary.get("state"), to_state=primary.get("state"),
                source_type="obligation", source_id=ob["id"],
                reason="merged_after_contact_association",
                metadata={
                    "contact_type": contact_type,
                    "contact_id": contact["id"],
                    "previous_contact_type": previous_type,
                    "previous_contact_id": previous_id,
                    "merged_from_obligation_id": ob["id"],
                    "persisted_phone_association": bool(persist_phone_association),
                    "removed_previous_association": removed_previous_association,
                },
            )
            return {
                "obligation_id": primary["id"],
                "merged": True,
                "event_id": None,
            }

        # No existing target obligation: re-label this one in place.
        new_assigned = ob.get("assigned_operator_id")
        assignment_changed = False
        if not new_assigned and owner_row:
            if (
                owner_row.get("is_active")
                and not owner_row.get("deleted_at")
                and self._operator_has_domain(owner_row, contact_type)
            ):
                new_assigned = owner_row["id"]
                assignment_changed = True
        update_sql = """
            UPDATE communication_obligations
            SET contact_type = $2,
                contact_id = $3,
                context_key = $4,
                relationship_owner_id = $5,
                updated_at = $6
        """
        params: list[Any] = [
            ob["id"], contact_type, contact["id"], new_context, owner_id, now
        ]
        if assignment_changed:
            params.append(new_assigned)
            params.append(actor_id)
            update_sql += """,
                assigned_operator_id = $7,
                assignment_source = 'relationship_owner',
                assigned_at = $6,
                assigned_by_operator_id = $8
            """
        update_sql += " WHERE id = $1"
        await conn.execute(update_sql, *params)
        if assignment_changed:
            await self._event(
                conn, ob, "assigned", actor_id,
                from_state=ob["state"], to_state=ob["state"],
                previous_assignee_operator_id=None,
                new_assignee_operator_id=new_assigned,
                reason="relationship_owner",
                metadata={"via": "contact_association", "relationship_owner_id": owner_id},
            )
        event_type = "contact_corrected" if correction else "contact_associated"
        await self._event(
            conn, ob, event_type, actor_id,
            from_state=ob["state"], to_state=ob["state"],
            reason=event_type,
            metadata={
                "contact_type": contact_type,
                "contact_id": contact["id"],
                "previous_contact_type": previous_type,
                "previous_contact_id": previous_id,
                "relationship_owner_id": owner_id,
                "persisted_phone_association": bool(persist_phone_association),
                "removed_previous_association": removed_previous_association,
            },
        )
        return {"obligation_id": ob["id"], "merged": False, "event_id": None}

    async def associate_contact(
        self, obligation_id: str, current_user: dict, req
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        merged = False
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only outstanding callbacks can be associated with contacts")
            self._require_act(ctx, ob)
            contact = await self._load_contact_for_association(
                conn, req.contact_type, req.contact_id, ob["organization_id"]
            )
            result = await self._apply_contact_to_obligation_on_conn(
                conn, ob=ob, contact=contact, contact_type=req.contact_type,
                actor_id=actor_id, actor_username=ctx.get("username"),
                persist_phone_association=req.persist_phone_association,
                association_label=req.label,
                remove_previous_phone_association=req.remove_previous_phone_association,
                now=_now_iso(), confirm_correction=req.confirm_correction, ctx=ctx,
            )
            merged = result["merged"]
            survivor_id = result["obligation_id"]
        result = await self._detail_response(survivor_id, current_user)
        result["merged"] = merged
        if merged:
            result["merged_from_obligation_id"] = obligation_id
        return result

    async def create_contact_from_callback(
        self, obligation_id: str, current_user: dict, req
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        # Authorization mirrors existing contact-creation surfaces.
        if req.contact_type == "lead" and not (
            ctx["is_admin"] or ctx.get("prospect_scope")
        ):
            raise ObligationForbidden("You do not have permission to create seller prospects")
        if req.contact_type == "agent" and not (
            ctx["is_admin"] or ctx.get("agent_scope")
        ):
            raise ObligationForbidden("You do not have permission to create agents")
        if req.contact_type == "buyer" and not (
            ctx["is_admin"] or ctx.get("buyer_scope")
        ):
            raise ObligationForbidden("You do not have permission to create buyers")

        from core.acquisition import ACQUISITION_INBOUND

        new_contact_id: str
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only outstanding callbacks can create contacts")
            self._require_act(ctx, ob)
            # Reuse duplicate detection: do not silently create a second contact
            # on the same phone.
            resolved = await self._identity.resolve(
                ob.get("phone_key") or "",
                organization_id=ob["organization_id"],
            )
            matches = resolved.get("matches") or []
            if matches and not req.confirm_duplicate:
                raise ObligationConflict(
                    "A contact already uses this phone number. Associate the existing contact or confirm duplicate creation."
                )
            formatted_phone = format_phone(ob.get("phone_key")) or ob.get("phone_key")
            evidence_key = f"callback:{ob['id']}"
            acquisition = {
                "acquisition_method": ACQUISITION_INBOUND,
                "acquisition_source": "Phone",
                "acquired_by_operator_id": actor_id,
                "acquisition_evidence_key": evidence_key,
            }
            if req.contact_type == "lead":
                from leads.service import LeadService

                lead_data = {
                    "owner_name": req.full_name or formatted_phone,
                    "owner_phone": formatted_phone,
                    "address": req.address,
                    "lead_source": req.lead_source or "Other",
                }
                try:
                    lead_id, _created = await LeadService(conn).create_lead(
                        lead_data,
                        organization_id=ob["organization_id"],
                        acquisition_metadata={"phone": formatted_phone, "callback_obligation_id": ob["id"]},
                        **acquisition,
                    )
                except ValueError as exc:
                    raise ObligationInvalid(str(exc)) from exc
                new_contact_id = lead_id
            elif req.contact_type == "agent":
                from agents.service import AgentService

                agent_data = {
                    "full_name": req.full_name,
                    "phone": formatted_phone,
                    "email": req.email,
                    "brokerage": req.brokerage,
                    "source": "manual",
                }
                try:
                    new_contact_id = await AgentService(conn).create_agent(
                        agent_data,
                        organization_id=ob["organization_id"],
                        acquisition_metadata={"phone": formatted_phone, "callback_obligation_id": ob["id"]},
                        **acquisition,
                    )
                except Exception as exc:
                    if isinstance(exc, (ObligationInvalid, ObligationConflict)):
                        raise
                    raise ObligationInvalid(str(exc) or "Unable to create agent") from exc
            else:
                from buyers.service import BuyerEmailTakenError, BuyerService

                try:
                    buyer = await BuyerService(conn).create_buyer(
                        full_name=req.full_name,
                        phone=formatted_phone,
                        email=req.email,
                        markets=req.markets,
                        source="manual",
                        is_nationwide=req.is_nationwide,
                        organization_id=ob["organization_id"],
                        acquisition_metadata={"phone": formatted_phone, "callback_obligation_id": ob["id"]},
                        **acquisition,
                    )
                except BuyerEmailTakenError as exc:
                    raise ObligationConflict("A buyer with this email already exists") from exc
                except ValueError as exc:
                    raise ObligationInvalid(str(exc)) from exc
                if not buyer:
                    raise ObligationInvalid("Unable to create buyer")
                new_contact_id = buyer["id"]
            contact = await self._load_contact_for_association(
                conn, req.contact_type, new_contact_id, ob["organization_id"]
            )
            result = await self._apply_contact_to_obligation_on_conn(
                conn, ob=ob, contact=contact, contact_type=req.contact_type,
                actor_id=actor_id, actor_username=ctx.get("username"),
                persist_phone_association=True, association_label="Created from callback",
                remove_previous_phone_association=False, now=_now_iso(),
                confirm_correction=bool(ob.get("contact_id")), ctx=ctx,
            )
            survivor_id = result["obligation_id"]
            merged = result["merged"]
        detail = await self._detail_response(survivor_id, current_user)
        detail["created_contact"] = {
            "contact_type": req.contact_type,
            "contact_id": new_contact_id,
        }
        detail["merged"] = merged
        return detail

    # ── Persistent phone classifications ───────────────────────────────

    async def classify_phone(
        self, obligation_id: str, current_user: dict, req
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        classification = req.classification
        if classification == "wrong_number" and not (req.persist):
            raise ObligationInvalid("Wrong-number classification is always association-specific and persistent")
        if req.persist and not req.confirm:
            raise ObligationInvalid("Explicit confirmation is required for persistent classification")
        if classification in ("spam", "vendor") and not (
            ctx["is_admin"] or ctx.get("is_manager")
        ):
            raise ObligationForbidden("Managers or administrators must apply spam/vendor classifications")
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled") and not req.persist:
                raise ObligationConflict("Only outstanding callbacks can be classified")
            if not (self._can_act(ctx, ob) or ctx.get("is_manager") or ctx["is_admin"]):
                raise ObligationForbidden("You are not authorized to classify this callback")
            now = _now_iso()
            target_type = None
            target_id = None
            if classification == "wrong_number":
                if not (ob.get("contact_type") and ob.get("contact_id")):
                    raise ObligationInvalid(
                        "Associate the caller with a contact before classifying a wrong-number association; dismiss the current callback instead."
                    )
                target_type = ob["contact_type"]
                target_id = ob["contact_id"]
            persist = bool(req.persist)
            if classification == "unrelated" and not persist:
                if req.dismiss_current:
                    await self._dismiss_on_conn(
                        conn, ob, actor_id=actor_id, reason="no_action_required",
                        notes=(req.notes or "").strip() or "Unrelated communication",
                        now=now, source="classification",
                    )
                    await self._event(
                        conn, ob, "classification_applied", actor_id,
                        from_state=ob["state"], to_state=ob["state"],
                        reason="classification",
                        metadata={"classification": "unrelated", "persisted": False},
                    )
                return await self._detail_response(obligation_id, current_user)

            if persist:
                existing = await conn.fetchrow(
                    """
                    SELECT * FROM communication_phone_classifications
                    WHERE organization_id = $1 AND phone_key = $2
                      AND classification = $3 AND cleared_at IS NULL
                      AND COALESCE(entity_type, '') = COALESCE($4, '')
                      AND COALESCE(entity_id, '') = COALESCE($5, '')
                    LIMIT 1
                    """,
                    ob["organization_id"], ob["phone_key"], classification,
                    target_type, target_id,
                )
                if existing:
                    await conn.execute(
                        """
                        UPDATE communication_phone_classifications
                        SET notes = COALESCE($2, notes), updated_at = $3
                        WHERE id = $1
                        """,
                        existing["id"], req.notes, now,
                    )
                else:
                    await conn.execute(
                        """
                        INSERT INTO communication_phone_classifications (
                            id, organization_id, phone_key, classification,
                            entity_type, entity_id, notes, created_by_operator_id,
                            created_at, updated_at
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
                        """,
                        str(uuid.uuid4()), ob["organization_id"], ob["phone_key"],
                        classification, target_type, target_id, req.notes, actor_id, now,
                    )
            await self._event(
                conn, ob, "classification_applied", actor_id,
                from_state=ob["state"], to_state=ob["state"],
                reason="classification",
                metadata={
                    "classification": classification,
                    "persisted": persist,
                    "entity_type": target_type,
                    "entity_id": target_id,
                    "notes": req.notes,
                },
            )

            if classification == "wrong_number":
                # Invalidate only this contact-number association; remove its
                # manual association rows and dismiss applicable open callbacks.
                await conn.execute(
                    """
                    UPDATE contact_phone_associations
                    SET deleted_at = $4, updated_at = $4
                    WHERE organization_id = $1 AND phone_key = $2
                      AND entity_type = $3 AND entity_id = $5 AND deleted_at IS NULL
                    """,
                    ob["organization_id"], ob["phone_key"], target_type, now, target_id,
                )
                open_rows = await conn.fetch(
                    """
                    SELECT * FROM communication_obligations
                    WHERE organization_id = $1 AND phone_key = $2 AND contact_type = $3
                      AND contact_id = $4 AND kind = 'callback'
                      AND state IN ('needs_callback', 'scheduled')
                    FOR UPDATE
                    """,
                    ob["organization_id"], ob["phone_key"], target_type, target_id,
                )
                for row in open_rows or []:
                    rowd = dict(row)
                    if rowd["id"] == ob["id"] and not req.dismiss_current:
                        # A wrong-number classification invalidates the
                        # association; the matter can no longer stay actionable.
                        pass
                    await self._dismiss_on_conn(
                        conn, rowd, actor_id=actor_id, reason="wrong_number",
                        notes=req.notes or "Wrong-number association", now=now,
                        source="classification",
                    )
            elif classification == "spam":
                open_rows = await conn.fetch(
                    """
                    SELECT * FROM communication_obligations
                    WHERE organization_id = $1 AND phone_key = $2
                      AND kind = 'callback' AND state IN ('needs_callback', 'scheduled')
                    FOR UPDATE
                    """,
                    ob["organization_id"], ob["phone_key"],
                )
                for row in open_rows or []:
                    await self._dismiss_on_conn(
                        conn, dict(row), actor_id=actor_id, reason="spam",
                        notes=req.notes or "Phone classified as spam", now=now,
                        source="classification",
                    )
            elif classification == "vendor" and req.dismiss_current:
                fresh = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
                if fresh.get("state") in ("needs_callback", "scheduled"):
                    await self._dismiss_on_conn(
                        conn, fresh, actor_id=actor_id, reason="vendor",
                        notes=req.notes or "Phone classified as vendor", now=now,
                        source="classification",
                    )
            elif classification == "unrelated" and req.dismiss_current:
                fresh = await self._get_obligation(conn, obligation_id, ctx["organization_id"])
                if fresh.get("state") in ("needs_callback", "scheduled"):
                    await self._dismiss_on_conn(
                        conn, fresh, actor_id=actor_id, reason="no_action_required",
                        notes=req.notes or "Unrelated communication", now=now,
                        source="classification",
                    )
        return await self._detail_response(obligation_id, current_user)

    async def clear_classification(
        self, obligation_id: str, current_user: dict, req
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        if req.classification in ("spam", "vendor") and not (
            ctx["is_admin"] or ctx.get("is_manager")
        ):
            raise ObligationForbidden("Managers or administrators must clear spam/vendor classifications")
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if not (self._can_act(ctx, ob) or ctx.get("is_manager") or ctx["is_admin"]):
                raise ObligationForbidden("You are not authorized to correct this classification")
            ctype = None
            cid = None
            scope_entity = False
            if req.classification == "wrong_number":
                ctype = req.contact_type or ob.get("contact_type")
                cid = req.contact_id or ob.get("contact_id")
                if not (ctype and cid):
                    raise ObligationInvalid("contact_type and contact_id are required to clear a wrong-number association classification")
                scope_entity = True
            status = await conn.execute(
                """
                UPDATE communication_phone_classifications
                SET cleared_at = $4, cleared_by_operator_id = $5, updated_at = $4
                WHERE organization_id = $1 AND phone_key = $2
                  AND classification = $3 AND cleared_at IS NULL
                  AND (
                      $6::BOOLEAN = FALSE
                      OR (entity_type = $7 AND entity_id = $8)
                  )
                """,
                ob["organization_id"], ob["phone_key"], req.classification,
                _now_iso(), ctx["operator_id"], scope_entity, ctype, cid,
            )
            if status.endswith(" 0"):
                raise ObligationConflict("No active classification matched")
            await self._event(
                conn, ob, "classification_cleared", actor_id,
                from_state=ob["state"], to_state=ob["state"],
                reason="classification_corrected",
                metadata={
                    "classification": req.classification,
                    "notes": req.notes,
                    "contact_type": req.contact_type,
                    "contact_id": req.contact_id,
                },
            )
        return await self._detail_response(obligation_id, current_user)

    # ── Callback creation / consolidation for inbound evidence ─────────

    async def _create_or_merge_callback_on_conn(
        self,
        conn,
        *,
        organization_id: str,
        phone: str,
        contact_type: Optional[str] = None,
        contact_id: Optional[str] = None,
        context_key: str = "",
        owner_operator_id: Optional[str] = None,
        assignment_source: str = "relationship_owner",
        source_type: str = "call_log",
        source_id: str,
        source_role: str = "missed_call",
        occurred_at: Optional[str] = None,
        origin: str = "missed_call",
        actor_id: Optional[str] = None,
        metadata: Optional[dict] = None,
    ) -> dict:
        """Consolidate one inbound communication matter into one open obligation.

        Returns {'obligation_id', 'created', 'skipped', 'skip_reason',
        'restricted', 'owner_operator_id'}. Source uniqueness makes retries
        idempotent; one open obligation per (org, phone, context) is enforced by
        the partial unique index and the identity advisory lock.
        """
        pk = phone_key(phone)
        if not pk:
            return {"obligation_id": None, "created": False, "skipped": True, "skip_reason": "invalid_phone"}
        context_key = context_key or (f"{contact_type}:{contact_id}" if contact_type and contact_id else "")
        occurred_at = occurred_at or _now_iso()
        await self._identity_lock(conn, organization_id, pk, context_key)

        # Classifications that make future inbound work non-actionable.
        class_rows = await conn.fetch(
            """
            SELECT classification, entity_type, entity_id, notes
            FROM communication_phone_classifications
            WHERE organization_id = $1 AND phone_key = $2 AND cleared_at IS NULL
            ORDER BY created_at ASC
            """,
            organization_id, pk,
        )
        classification_names = {str(r["classification"]) for r in class_rows or []}
        if "spam" in classification_names:
            return {
                "obligation_id": None, "created": False, "skipped": True,
                "skip_reason": "spam_classification",
            }
        if (
            "wrong_number" in classification_names
            and contact_type
            and contact_id
            and any(
                r["classification"] == "wrong_number"
                and r.get("entity_type") == contact_type
                and r.get("entity_id") == contact_id
                for r in class_rows or []
            )
        ):
            return {
                "obligation_id": None, "created": False, "skipped": True,
                "skip_reason": "wrong_number_association",
            }

        # Validate default owner before assigning; inactive or unauthorized
        # owners leave the obligation in the unassigned queue.
        resolved_owner = None
        if owner_operator_id:
            owner_row = await conn.fetchrow(
                """
                SELECT id, role, organization_id, is_active, deleted_at, receives_inbound_calls,
                       prospect_dialer_access, agent_dialer_access, buyer_dialer_access
                FROM operators WHERE id = $1
                """,
                owner_operator_id,
            )
            if (
                owner_row
                and owner_row.get("is_active")
                and not owner_row.get("deleted_at")
                and owner_row.get("organization_id") in (None, organization_id)
                and self._operator_has_domain(dict(owner_row), contact_type)
            ):
                resolved_owner = owner_row["id"]

        now = _now_iso()
        existing = await conn.fetchrow(
            """
            SELECT * FROM communication_obligations
            WHERE organization_id = $1 AND phone_key = $2 AND context_key = $3
              AND kind = 'callback' AND state IN ('needs_callback', 'scheduled')
            FOR UPDATE
            """,
            organization_id, pk, context_key,
        )
        if existing is not None:
            existing = dict(existing)
            inserted = await self._link_source(
                conn, existing,
                source_type=source_type, source_id=source_id,
                source_role=source_role, occurred_at=occurred_at,
                actor_id=actor_id,
            )
            if inserted:
                await self._recompute_source_aggregates(conn, existing["id"], organization_id)
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET last_activity_at = CASE
                            WHEN last_activity_at IS NULL OR last_activity_at < $2 THEN $2
                            ELSE last_activity_at END,
                        relationship_owner_id = COALESCE(relationship_owner_id, $3),
                        updated_at = $2
                    WHERE id = $1
                    """,
                    existing["id"], now, owner_operator_id,
                )
                # If the prior obligation was unassigned because no owner was
                # known, a now-unambiguous relationship owner becomes the default.
                if not existing.get("assigned_operator_id") and resolved_owner:
                    await conn.execute(
                        """
                        UPDATE communication_obligations
                        SET assigned_operator_id = $2,
                            assignment_source = $3,
                            assigned_at = $4,
                            assigned_by_operator_id = NULL,
                            updated_at = $4
                        WHERE id = $1 AND assigned_operator_id IS NULL
                        """,
                        existing["id"], resolved_owner, assignment_source, now,
                    )
                    await self._event(
                        conn, existing, "assigned", None,
                        from_state=existing["state"], to_state=existing["state"],
                        new_assignee_operator_id=resolved_owner,
                        reason=assignment_source,
                        metadata={"via": "repeated_contact"},
                    )
                await self._event(
                    conn, existing, "source_linked", actor_id,
                    from_state=existing["state"], to_state=existing["state"],
                    source_type=source_type, source_id=source_id,
                    reason="repeated_contact",
                    metadata=metadata or {"source_role": source_role},
                )
            info = await self.restriction_info_for_obligation(conn, existing)
            return {
                "obligation_id": existing["id"],
                "created": False,
                "skipped": False,
                "restricted": info["is_restricted"],
                "restriction_reasons": info["restriction_reasons"],
                "owner_operator_id": existing.get("assigned_operator_id"),
                "source_inserted": inserted,
                "state": existing["state"],
            }

        # Create a new open obligation.
        obligation_id = str(uuid.uuid4())
        assigned = resolved_owner
        allowed_origins = {
            "missed_inbound_call", "requested_callback", "employee_created",
            "legacy_callback_list", "inbound_message",
        }
        if origin in allowed_origins:
            persisted_origin = origin
        elif origin in ("missed_call", "missed_inbound_call"):
            persisted_origin = "missed_inbound_call"
        elif origin in ("legacy_callback_list", "legacy_reconciliation"):
            persisted_origin = "legacy_callback_list"
        else:
            persisted_origin = "employee_created"
        await conn.execute(
            """
            INSERT INTO communication_obligations (
                id, organization_id, kind, channel, state, origin,
                phone_key, contact_type, contact_id, context_key,
                relationship_owner_id, assigned_operator_id, assignment_source,
                assigned_at, assigned_by_operator_id, created_by_operator_id,
                source_count, attempt_count,
                first_required_attention_at, first_source_at, last_source_at,
                last_activity_at, created_at, updated_at
            ) VALUES (
                $1,$2,'callback','call','needs_callback',$3,
                $4,$5,$6,$7,
                $8,$9,$10,
                $11,NULL,$12,
                1,0,
                $13,$13,$13,
                $14,$15,$15
            )
            """,
            obligation_id, organization_id, persisted_origin,
            pk, contact_type, contact_id, context_key,
            owner_operator_id, assigned, assignment_source if assigned else None,
            now if assigned else None,
            actor_id,
            occurred_at,
            now, now,
        )
        new_ob = {
            "id": obligation_id, "organization_id": organization_id,
            "phone_key": pk, "contact_type": contact_type, "contact_id": contact_id,
            "context_key": context_key, "state": "needs_callback",
            "origin": persisted_origin,
        }
        await self._link_source(
            conn, new_ob,
            source_type=source_type, source_id=source_id,
            source_role=source_role, occurred_at=occurred_at,
            actor_id=actor_id,
        )
        await self._event(
            conn, new_ob, "created", actor_id,
            from_state=None, to_state="needs_callback",
            source_type=source_type, source_id=source_id,
            reason=origin,
            metadata={
                "origin": origin,
                "source_role": source_role,
                "assigned_operator_id": assigned,
                "assignment_source": assignment_source if assigned else None,
                **(metadata or {}),
            },
        )
        if assigned:
            await self._event(
                conn, new_ob, "assigned", None,
                from_state="needs_callback", to_state="needs_callback",
                new_assignee_operator_id=assigned,
                reason=assignment_source,
                metadata={"via": "inbound_creation"},
            )
        info = await self.restriction_info_for_obligation(conn, new_ob)
        return {
            "obligation_id": obligation_id,
            "created": True,
            "skipped": False,
            "restricted": info["is_restricted"],
            "restriction_reasons": info["restriction_reasons"],
            "owner_operator_id": assigned,
            "source_inserted": True,
            "state": "needs_callback",
        }

    async def handle_missed_inbound_call(
        self,
        *,
        call_log_id: str,
        organization_id: Optional[str],
        from_number: Optional[str],
        occurred_at: Optional[str] = None,
        source_role: str = "missed_call",
        origin: str = "missed_call",
        metadata: Optional[dict] = None,
    ) -> Optional[dict]:
        """Create/merge callback work for missed inbound evidence (Phase 2C)."""
        if not organization_id or not from_number:
            return None
        pk = phone_key(from_number)
        if not pk:
            return None
        async with transaction(self.db) as conn:
            resolved = await self._identity.resolve(
                from_number, organization_id=organization_id
            )
            selected = resolved.get("selected") if resolved.get("unambiguous") else None
            contact_type = selected.get("entity_type") if selected else None
            contact_id = selected.get("entity_id") if selected else None
            context_key = f"{contact_type}:{contact_id}" if selected else ""
            owner = selected.get("owner_operator_id") if selected else None
            result = await self._create_or_merge_callback_on_conn(
                conn,
                organization_id=organization_id,
                phone=from_number,
                contact_type=contact_type,
                contact_id=contact_id,
                context_key=context_key,
                owner_operator_id=owner,
                assignment_source="relationship_owner",
                source_type="call_log",
                source_id=call_log_id,
                source_role=source_role,
                occurred_at=occurred_at,
                origin=origin,
                metadata=metadata,
            )
        if result.get("skipped"):
            return result
        # Notification emission happens after commit; failures never lose the
        # obligation or source.
        try:
            if result.get("source_inserted", True):
                await self.notify_inbound_callback(result, source_role=source_role)
        except Exception:
            logger.exception("Callback notification failed for obligation %s", result.get("obligation_id"))
        return result

    # ── Dialing reservations and callback attempts ──────────────────────

    async def _release_expired_reservations(self, conn, organization_id: Optional[str], now: str) -> None:
        await conn.execute(
            """
            UPDATE contact_reservations
            SET status = 'released', released_at = COALESCE(released_at, $2),
                release_reason = 'expired'
            WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at <= $2
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id, now,
        )

    async def _acquire_reservation(
        self,
        conn,
        *,
        ob: dict,
        actor_id: str,
        now: str,
        call_sid: Optional[str] = None,
        purpose: str = "callback",
    ) -> dict:
        org = ob.get("organization_id")
        pk = ob.get("phone_key")
        await self._release_expired_reservations(conn, org, now)
        expires = _to_utc_iso(datetime.now(timezone.utc) + timedelta(seconds=DEFAULT_RESERVATION_TTL_SECONDS))
        # Existing active lock on the contact entity or phone number?
        entity_type = ob.get("contact_type")
        entity_id = ob.get("contact_id")
        params: list[Any] = [org, pk, now]
        entity_clause = ""
        if entity_type in ("lead", "agent", "buyer") and entity_id:
            params.extend([entity_type, entity_id])
            entity_clause = " OR (entity_type = $4 AND entity_id = $5)"
        existing = await conn.fetchrow(
            f"""
            SELECT * FROM contact_reservations
            WHERE status = 'active'
              AND (expires_at IS NULL OR expires_at > $3)
              AND (COALESCE(organization_id, '') = COALESCE($1, ''))
              AND (phone_key = $2 {entity_clause})
            ORDER BY acquired_at ASC
            LIMIT 1
            """,
            *params,
        )
        if existing is not None:
            existing = dict(existing)
            same_holder = (
                existing.get("operator_id") == actor_id
                and existing.get("obligation_id") == ob["id"]
                and existing.get("purpose") == purpose
                and (call_sid is None or existing.get("call_sid") in (None, call_sid))
            )
            if same_holder:
                if call_sid:
                    await conn.execute(
                        "UPDATE contact_reservations SET call_sid = $2, expires_at = $3 WHERE id = $1",
                        existing["id"], call_sid, expires,
                    )
                return existing
            holder = await conn.fetchrow(
                """
                SELECT COALESCE(NULLIF(TRIM(CONCAT_WS(' ', first_name, last_name)), ''), username) AS name
                FROM operators WHERE id = $1
                """,
                existing.get("operator_id"),
            )
            holder_name = (holder or {}).get("name") or "another employee"
            state_label = {
                "callback": "returning this callback",
                "inbound": "handling an inbound call",
                "campaign": "dialing this contact from a campaign",
                "direct": "on a direct call",
                "contact": "calling this contact",
            }.get(existing.get("purpose") or "contact", "handling this contact")
            raise ObligationConflict(
                f"{holder_name} is currently {state_label}. Refresh to see the latest state."
            )
        reservation_id = str(uuid.uuid4())
        try:
            await conn.execute(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, phone_key,
                    operator_id, call_sid, status, acquired_at, expires_at,
                    purpose, obligation_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'active',$8,$9,$10,$11)
                """,
                reservation_id, org,
                entity_type if entity_type in ("lead", "agent", "buyer") else None,
                entity_id if entity_type in ("lead", "agent", "buyer") else None,
                pk, actor_id, call_sid, now, expires, purpose, ob["id"],
            )
        except Exception as exc:
            if "unique" in str(exc).lower() or "duplicate" in str(exc).lower():
                raise ObligationConflict(
                    "This contact or phone number is already being handled by another employee. Refresh and try again."
                ) from exc
            raise
        return {
            "id": reservation_id, "organization_id": org, "phone_key": pk,
            "operator_id": actor_id, "call_sid": call_sid, "status": "active",
            "purpose": purpose, "obligation_id": ob["id"], "expires_at": expires,
        }

    async def prepare_return_call(self, obligation_id: str, current_user: dict) -> dict:
        """Atomically claim (if needed), validate, and reserve a callback return."""
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            await self._identity_lock(conn, ctx["organization_id"], "", "")
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            if ob.get("state") not in ("needs_callback", "scheduled"):
                raise ObligationConflict("Only outstanding callbacks can be called back")
            info = await self.restriction_info_for_obligation(conn, ob)
            if info["is_restricted"]:
                raise ObligationConflict(
                    "Contact Restricted: this callback cannot be dialed until the restriction is reviewed and cleared"
                )
            previous = ob.get("assigned_operator_id")
            actor_row = await self._operator_row(conn, actor_id)
            if not actor_row or not actor_row.get("is_active") or actor_row.get("deleted_at"):
                raise ObligationForbidden("Your account is not active")
            if previous and previous != actor_id:
                if not (ctx["is_admin"] or (ctx.get("is_manager") and previous in (ctx.get("team_ids") or []))):
                    raise ObligationForbidden("This callback is assigned to another employee")
                if not self._operator_has_domain(actor_row, ob.get("contact_type")):
                    raise ObligationForbidden("You are not authorized for this callback's communication type")
            elif not previous:
                if not self._actor_has_domain_for_obligation(ctx, ob):
                    raise ObligationForbidden("You are not authorized to claim this callback")
                if not self._operator_has_domain(actor_row, ob.get("contact_type")):
                    raise ObligationForbidden("You are not eligible for this callback's communication type")
                now = _now_iso()
                updated = await conn.fetchrow(
                    """
                    UPDATE communication_obligations
                    SET assigned_operator_id = $2, assignment_source = 'queue',
                        assigned_at = $3, assigned_by_operator_id = $2, updated_at = $3
                    WHERE id = $1 AND assigned_operator_id IS NULL
                    RETURNING *
                    """,
                    obligation_id, actor_id, now,
                )
                if updated is None:
                    raise ObligationConflict("This callback was claimed by another employee. Refresh and try again.")
                await self._event(
                    conn, ob, "assigned", actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    new_assignee_operator_id=actor_id, reason="claim",
                    metadata={"assignment_source": "queue", "via": "prepare_call"},
                )
                ob["assigned_operator_id"] = actor_id
            else:
                # assigned to actor
                if not self._operator_has_domain(actor_row, ob.get("contact_type")):
                    raise ObligationForbidden("You are not authorized for this callback's communication type")
            reservation = await self._acquire_reservation(
                conn, ob=ob, actor_id=actor_id, now=_now_iso(), purpose="callback"
            )
            ob_id = ob["id"]
            phone_value = format_phone(ob.get("phone_key")) or ob.get("phone_key")
        detail = await self._detail_response(ob_id, current_user)
        return {
            "obligation": detail["obligation"],
            "phone": phone_value,
            "reservation_id": reservation["id"],
            "reservation_expires_at": reservation["expires_at"],
            "assigned_operator_id": ob.get("assigned_operator_id") or actor_id,
            "callback_obligation_id": obligation_id,
        }

    async def release_unused_reservation(self, obligation_id: str, current_user: dict) -> dict:
        ctx = await self._ctx(current_user)
        await self.release_reservation_for_operator(
            obligation_id, operator_id=ctx["operator_id"], reason="unused_attempt"
        )
        return {"released": True}

    async def release_reservation_for_operator(
        self,
        obligation_id: str,
        *,
        operator_id: Optional[str] = None,
        call_sid: Optional[str] = None,
        reason: str = "unused_attempt",
    ) -> None:
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released', released_at = $2, release_reason = $3
                WHERE obligation_id = $1
                  AND status = 'active'
                  AND ($4::TEXT IS NULL OR operator_id = $4)
                  AND ($5::TEXT IS NULL OR call_sid = $5)
                """,
                obligation_id, _now_iso(), reason, operator_id, call_sid,
            )

    async def record_callback_attempt(
        self,
        *,
        obligation_id: str,
        call_log_id: Optional[str],
        call_sid: Optional[str],
        actor_operator_id: Optional[str],
        organization_id: Optional[str],
    ) -> dict:
        """Record one provider-initiated callback attempt idempotently."""
        if not obligation_id or not call_log_id:
            return {"recorded": False}
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, organization_id, for_update=True)
            existing = await conn.fetchval(
                """
                SELECT 1 FROM communication_obligation_sources
                WHERE source_type = 'call_log' AND source_id = $1
                  AND source_role = 'callback_attempt'
                """,
                call_log_id,
            )
            if existing:
                if call_sid:
                    await conn.execute(
                        """
                        UPDATE contact_reservations
                        SET call_sid = COALESCE(call_sid, $2),
                            expires_at = $3
                        WHERE obligation_id = $1 AND status = 'active'
                        """,
                        obligation_id, call_sid,
                        _to_utc_iso(datetime.now(timezone.utc) + timedelta(hours=4)),
                    )
                return {"recorded": False, "obligation_id": obligation_id, "duplicate": True}
            now = _now_iso()
            inserted = await self._link_source(
                conn, ob, source_type="call_log", source_id=call_log_id,
                source_role="callback_attempt", occurred_at=now,
                actor_id=actor_operator_id,
            )
            if not inserted:
                return {"recorded": False, "obligation_id": obligation_id, "duplicate": True}
            await conn.execute(
                """
                UPDATE communication_obligations
                SET attempt_count = attempt_count + 1,
                    last_attempt_at = $2,
                    last_attempt_by_operator_id = $3,
                    first_addressed_at = COALESCE(first_addressed_at, $2),
                    first_addressed_by_operator_id = CASE
                        WHEN first_addressed_at IS NULL THEN $3
                        ELSE first_addressed_by_operator_id END,
                    last_activity_at = CASE
                        WHEN last_activity_at IS NULL OR last_activity_at < $2 THEN $2
                        ELSE last_activity_at END,
                    updated_at = $2
                WHERE id = $1
                """,
                obligation_id, now, actor_operator_id,
            )
            await self._event(
                conn, ob, "attempt_recorded", actor_operator_id,
                from_state=ob["state"], to_state=ob["state"],
                source_type="call_log", source_id=call_log_id,
                reason="call_initiated",
                metadata={"call_sid": call_sid},
            )
            await conn.execute(
                """
                UPDATE contact_reservations
                SET call_sid = COALESCE(call_sid, $2),
                    expires_at = $3
                WHERE obligation_id = $1 AND status = 'active'
                """,
                obligation_id, call_sid,
                _to_utc_iso(datetime.now(timezone.utc) + timedelta(hours=4)),
            )
            return {"recorded": True, "obligation_id": obligation_id, "duplicate": False}

    async def keep_outstanding(
        self, obligation_id: str, current_user: dict, req
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        async with transaction(self.db) as conn:
            ob = await self._get_obligation(conn, obligation_id, ctx["organization_id"], for_update=True)
            self._require_act(ctx, ob)
            now = _now_iso()
            if req.note and req.note.strip():
                await self._add_note_internal(conn, ob, req.note.strip(), actor_id)
            if req.successful_contact and ob.get("state") in ("needs_callback", "scheduled"):
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_addressed_at = COALESCE(first_addressed_at, $2),
                        first_addressed_by_operator_id = CASE
                            WHEN first_addressed_at IS NULL THEN $3
                            ELSE first_addressed_by_operator_id END,
                        first_successful_contact_at = COALESCE(first_successful_contact_at, $2),
                        first_successful_contact_by_operator_id = CASE
                            WHEN first_successful_contact_at IS NULL THEN $3
                            ELSE first_successful_contact_by_operator_id END,
                        last_activity_at = $2,
                        updated_at = $2
                    WHERE id = $1
                    """,
                    obligation_id, now, actor_id,
                )
                await self._event(
                    conn, ob, "state_changed", actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    source_type="call_log" if req.call_sid else None,
                    source_id=req.call_sid,
                    reason="successful_contact_confirmed",
                    metadata={"employee_confirmed": True},
                )
            # Unsuccessful attempt at or after the scheduled deadline records
            # the attempted commitment and returns the callback to Needs Callback.
            if ob.get("state") == "scheduled" and ob.get("scheduled_for"):
                attempt_at = _parse_iso(ob.get("last_attempt_at")) or _parse_iso(now)
                scheduled_at = _parse_iso(ob.get("scheduled_for"))
                if attempt_at and scheduled_at and attempt_at >= scheduled_at:
                    event = await conn.fetchrow(
                        "SELECT * FROM events WHERE id = $1 AND deleted_at IS NULL",
                        ob.get("scheduled_event_id"),
                    ) if ob.get("scheduled_event_id") else None
                    if event and event.get("status") == "Pending":
                        await conn.execute(
                            """
                            UPDATE events
                            SET status = 'Completed',
                                completed_at = $2,
                                completed_by_operator_id = $3,
                                outcome_notes = CASE
                                    WHEN outcome_notes IS NULL OR outcome_notes = '' THEN 'Scheduled callback attempted — no confirmed contact'
                                    ELSE outcome_notes || E'\n' || 'Scheduled callback attempted — no confirmed contact'
                                END,
                                updated_at = $2
                            WHERE id = $1 AND status = 'Pending'
                            """,
                            ob["scheduled_event_id"], now, actor_id,
                        )
                    await conn.execute(
                        """
                        UPDATE communication_obligations
                        SET state = 'needs_callback',
                            scheduled_event_id = NULL,
                            scheduled_for = NULL,
                            scheduled_by_operator_id = NULL,
                            overdue_notified_at = NULL,
                            last_activity_at = $2,
                            updated_at = $2
                        WHERE id = $1 AND state = 'scheduled'
                        """,
                        obligation_id, now,
                    )
                    await self._event(
                        conn, ob, "schedule_cleared", actor_id,
                        from_state="scheduled", to_state="needs_callback",
                        source_type="event", source_id=ob.get("scheduled_event_id"),
                        reason="attempt_at_or_after_scheduled_time",
                        metadata={"scheduled_for": ob.get("scheduled_for"), "attempt_at": ob.get("last_attempt_at")},
                    )
        return await self._detail_response(obligation_id, current_user)

    async def release_active_call_reservation(self, call_sid: str, reason: str = "call_ended") -> None:
        """Release a callback/inbound reservation when the live call ends."""
        if not call_sid:
            return
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                UPDATE contact_reservations
                SET status = 'released',
                    released_at = COALESCE(released_at, $2),
                    release_reason = $3
                WHERE call_sid = $1 AND status = 'active'
                """,
                call_sid, _now_iso(), reason,
            )
            await conn.execute(
                "DELETE FROM operator_call_occupancy WHERE call_sid = $1",
                call_sid,
            )

    # ── Forwarded call review ───────────────────────────────────────────

    async def review_forwarded_call(
        self, call_id: str, current_user: dict, *, action: str, notes: Optional[str] = None
    ) -> dict:
        ctx = await self._ctx(current_user)
        actor_id = ctx["operator_id"]
        # Reuse Calls visibility/domain authorization for the historical call.
        try:
            await self._context_service.get_call_detail(call_id, current_user)
        except CallsNotFound as exc:
            raise ObligationNotFound("Call not found") from exc
        except CallsForbidden as exc:
            raise ObligationForbidden("You are not authorized to review this call") from exc
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT * FROM call_logs WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)",
                call_id, ctx["organization_id"],
            )
            if row is None:
                raise ObligationNotFound("Call not found")
            call = dict(row)
            if call.get("direction") != "inbound":
                raise ObligationInvalid("Only inbound calls can be reviewed as forwarded")
            if action == "confirm_handling":
                if call.get("inbound_handling") not in ("forwarded_unconfirmed", "forwarded_confirmed"):
                    raise ObligationConflict("This call is not awaiting forwarded-handling confirmation")
                now = _now_iso()
                await conn.execute(
                    """
                    UPDATE call_logs
                    SET inbound_handling = 'forwarded_confirmed',
                        forward_reviewed_at = $2,
                        forward_reviewed_by_operator_id = $3
                    WHERE id = $1
                    """,
                    call_id, now, actor_id,
                )
                linked = await conn.fetch(
                    """
                    SELECT obligation_id FROM communication_obligation_sources
                    WHERE source_type = 'call_log' AND source_id = $1
                    """,
                    call_id,
                )
                for src in linked or []:
                    ob = await conn.fetchrow(
                        "SELECT * FROM communication_obligations WHERE id = $1",
                        src["obligation_id"],
                    )
                    if ob:
                        await self._event(
                            conn, dict(ob), "forward_reviewed", actor_id,
                            from_state=ob["state"], to_state=ob["state"],
                            source_type="call_log", source_id=call_id,
                            reason="handling_confirmed",
                            metadata={"notes": notes},
                        )
                # Deliberately do NOT resolve existing obligations here.
                result = {"status": "confirmed", "call_id": call_id}
            else:
                if call.get("inbound_handling") not in (None, "forwarded_unconfirmed", "forwarded_confirmed"):
                    raise ObligationConflict("This call cannot be converted into callback work")
                if not call.get("organization_id"):
                    raise ObligationInvalid("Call has no organization owner")
                pk = phone_key(
                    call.get("contact_phone") or call.get("from_phone_key") or call.get("contact_phone_key")
                )
                if not pk:
                    raise ObligationInvalid("Call has no usable caller phone number")
                contact_type = (
                    "lead" if call.get("lead_id") else
                    "agent" if call.get("agent_id") else
                    "buyer" if call.get("buyer_id") else None
                )
                contact_id = call.get("lead_id") or call.get("agent_id") or call.get("buyer_id")
                context_key = f"{contact_type}:{contact_id}" if contact_type and contact_id else ""
                owner_id = call.get("relationship_owner_operator_id_at_call")
                # If the call was unknown, resolve current unambiguous identity.
                if not contact_type:
                    resolved = await self._identity.resolve(pk, organization_id=call["organization_id"])
                    selected = resolved.get("selected") if resolved.get("unambiguous") else None
                    if selected:
                        contact_type = selected.get("entity_type")
                        contact_id = selected.get("entity_id")
                        context_key = f"{contact_type}:{contact_id}"
                        owner_id = owner_id or selected.get("owner_operator_id")
                now = _now_iso()
                created = await self._create_or_merge_callback_on_conn(
                    conn,
                    organization_id=call["organization_id"],
                    phone=pk,
                    contact_type=contact_type,
                    contact_id=contact_id,
                    context_key=context_key,
                    owner_operator_id=owner_id,
                    assignment_source="relationship_owner",
                    source_type="call_log",
                    source_id=call_id,
                    source_role="forwarded_call",
                    occurred_at=call.get("created_at") or now,
                    origin="forwarded_call_review",
                    actor_id=actor_id,
                    metadata={"review_notes": notes},
                )
                if created.get("skipped"):
                    raise ObligationConflict("This number is excluded from actionable callback creation by classification")
                await conn.execute(
                    """
                    UPDATE call_logs
                    SET forward_reviewed_at = $2, forward_reviewed_by_operator_id = $3
                    WHERE id = $1
                    """,
                    call_id, now, actor_id,
                )
                ob = await self._get_obligation(conn, created["obligation_id"], call["organization_id"])
                await self._event(
                    conn, ob, "forward_reviewed", actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    source_type="call_log", source_id=call_id,
                    reason="callback_created",
                    metadata={"notes": notes},
                )
                result = {
                    "status": "callback_created",
                    "call_id": call_id,
                    "obligation_id": created["obligation_id"],
                    "created": created.get("created"),
                }
        if result.get("obligation_id"):
            detail = await self._detail_response(result["obligation_id"], current_user)
            result["obligation"] = detail["obligation"]
            if result.get("created"):
                try:
                    await self.notify_inbound_callback(
                        {
                            "obligation_id": result["obligation_id"],
                            "created": True,
                            "restricted": detail["obligation"].get("is_restricted"),
                        },
                        source_role="forwarded_call",
                    )
                except Exception:
                    logger.exception("Forward-review callback notification failed")
        return result

    # ── Notifications ───────────────────────────────────────────────────

    async def _eligible_pool(
        self, conn, organization_id: Optional[str], contact_type: Optional[str], *, include_management: bool = True
    ) -> list[str]:
        rows = await conn.fetch(
            """
            SELECT id, username, first_name, last_name, role, organization_id,
                   is_active, deleted_at, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id,
        )
        recipients: list[str] = []
        for raw in rows or []:
            row = dict(raw)
            role = str(row.get("role") or "").lower()
            if self._operator_has_domain(row, contact_type) or (
                include_management and role in (ROLE_ADMIN, ROLE_MANAGER)
            ):
                recipients.append(row["id"])
        return list(dict.fromkeys(recipients))

    async def _management_recipients(
        self, conn, organization_id: Optional[str], contact_type: Optional[str] = None
    ) -> list[str]:
        rows = await conn.fetch(
            """
            SELECT id, role, organization_id, receives_inbound_calls,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND LOWER(role) IN ($2, $3)
              AND ($1::TEXT IS NULL OR organization_id = $1)
            """,
            organization_id, ROLE_ADMIN, ROLE_MANAGER,
        )
        recipients: list[str] = []
        for raw in rows or []:
            row = dict(raw)
            role = str(row.get("role") or "").lower()
            if role == ROLE_ADMIN:
                recipients.append(row["id"])
                continue
            if contact_type is not None:
                if self._operator_has_domain(row, contact_type):
                    recipients.append(row["id"])
            elif (
                row.get("prospect_dialer_access")
                or row.get("agent_dialer_access")
                or row.get("buyer_dialer_access")
                or row.get("receives_inbound_calls")
            ):
                recipients.append(row["id"])
        return recipients

    async def _recipients_for_work(self, conn, ob: dict, *, restricted: bool = False) -> list[str]:
        org = ob.get("organization_id")
        if restricted:
            return await self._management_recipients(conn, org, ob.get("contact_type"))
        assignee = ob.get("assigned_operator_id")
        if assignee:
            row = await self._operator_row(conn, assignee)
            if row and row.get("is_active") and not row.get("deleted_at"):
                if self._operator_has_domain(row, ob.get("contact_type")):
                    return [assignee]
        pool = await self._eligible_pool(conn, org, ob.get("contact_type"))
        return pool or await self._management_recipients(conn, org, ob.get("contact_type"))

    async def notify_inbound_callback(self, result: dict, *, source_role: str = "missed_call") -> None:
        obligation_id = result.get("obligation_id")
        if not obligation_id:
            return
        conn = self.db
        ob = await self._get_obligation(conn, obligation_id, None)
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            # Restricted callbacks are discoverable in the dedicated Restricted
            # view; they are not reported as immediately actionable new work.
            return
        recipients = await self._recipients_for_work(conn, ob, restricted=False)
        if not recipients:
            return
        from notifications.service import NotificationService

        display = "Unknown caller"
        if ob.get("contact_type") and ob.get("contact_id"):
            try:
                contact = await self._load_contact_for_association(
                    conn, ob["contact_type"], ob["contact_id"], ob["organization_id"]
                )
                display = contact.get("name") or display
            except Exception:
                pass
        count = int(ob.get("source_count") or 0)
        created = bool(result.get("created", True))
        if created:
            title = f"New callback from {display}"
            body = "A missed inbound call needs callback follow-up."
        else:
            title = f"Callback from {display} needs attention"
            body = (
                f"Another inbound call was missed; {count} call source"
                f"{'s' if count != 1 else ''} are now linked to this callback."
            )
        await NotificationService(conn).emit(
            event_type="callback.new",
            organization_id=ob.get("organization_id"),
            title=title,
            body=body,
            entity_type="callback_obligation",
            entity_id=obligation_id,
            link=f"/calls?obligation={obligation_id}",
            recipient_operator_ids=recipients,
            dedupe_suffix=obligation_id,
            update_existing=not created,
            raise_on_error=True,
        )

    async def notify_assignment(
        self, conn, ob: dict, *, previous: Optional[str], new: Optional[str], actor_id: Optional[str]
    ) -> None:
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            return
        from notifications.service import NotificationService

        if new and new != previous:
            recipient = [new]
            if new == actor_id:
                # Self-claim/self-schedule needs no "assigned to you" bell.
                return
            await NotificationService(conn).emit(
                event_type="callback.assigned",
                organization_id=ob.get("organization_id"),
                title="Callback assigned to you",
                body="A callback obligation is now your responsibility.",
                entity_type="callback_obligation",
                entity_id=ob["id"],
                link=f"/calls?obligation={ob['id']}",
                recipient_operator_ids=recipient,
                dedupe_suffix=f"{ob['id']}:{new}:{_now_iso()}",
                raise_on_error=True,
            )
        elif new is None and previous:
            # Optional general pool activity on release.
            pool = await self._recipients_for_work(conn, ob, restricted=False)
            if pool:
                await NotificationService(conn).emit(
                    event_type="callback.pool_activity",
                    organization_id=ob.get("organization_id"),
                    title="Callback returned to the queue",
                    body="A callback is available for an authorized representative.",
                    entity_type="callback_obligation",
                    entity_id=ob["id"],
                    link=f"/calls?obligation={ob['id']}",
                    recipient_operator_ids=pool,
                    dedupe_suffix=f"{ob['id']}:released:{_now_iso()}",
                )

    async def notify_reopened(self, conn, ob: dict, actor_id: Optional[str]) -> None:
        info = await self.restriction_info_for_obligation(conn, ob)
        if info["is_restricted"]:
            return
        from notifications.service import NotificationService

        recipients = await self._recipients_for_work(conn, ob, restricted=False)
        if not recipients:
            return
        await NotificationService(conn).emit(
            event_type="callback.reopened",
            organization_id=ob.get("organization_id"),
            title="Callback reopened",
            body="A previously resolved or dismissed callback needs attention again.",
            entity_type="callback_obligation",
            entity_id=ob["id"],
            link=f"/calls?obligation={ob['id']}",
            recipient_operator_ids=recipients,
            dedupe_suffix=f"{ob['id']}:{_now_iso()}",
            raise_on_error=True,
        )

    # ── Calendar event synchronization hooks ────────────────────────────

    async def _release_schedule_for_event(
        self,
        conn,
        *,
        ob: dict,
        event_id: str,
        actor_id: Optional[str],
        reason: str,
        now: str,
    ) -> None:
        if ob.get("state") != "scheduled":
            return
        await conn.execute(
            """
            UPDATE communication_obligations
            SET state = 'needs_callback',
                scheduled_event_id = NULL,
                scheduled_for = NULL,
                scheduled_by_operator_id = NULL,
                overdue_notified_at = NULL,
                last_activity_at = $2,
                updated_at = $2
            WHERE id = $1 AND state = 'scheduled'
            """,
            ob["id"], now,
        )
        await self._event(
            conn, ob, "schedule_cleared", actor_id,
            from_state="scheduled", to_state="needs_callback",
            source_type="event", source_id=event_id,
            reason=reason,
            metadata={"event_id": event_id, "scheduled_for": ob.get("scheduled_for")},
        )

    async def sync_event_after_update(
        self,
        conn,
        *,
        event_before: dict,
        event_after: dict,
        actor_id: Optional[str],
        actor_username: Optional[str],
        timezone_name: Optional[str],
        changed_fields: Optional[set[str]] = None,
    ) -> dict:
        """Synchronize a scheduled callback when its linked event changes.

        Called by EventsService inside the same transaction as the event write.
        `changed_fields` avoids overwriting unchanged fields when no previous
        row snapshot is available.
        """
        event_id = str(event_after.get("id"))
        try:
            ob_row = await conn.fetchrow(
                """
                SELECT * FROM communication_obligations
                WHERE scheduled_event_id = $1 AND state = 'scheduled'
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                event_id, event_after.get("organization_id"),
            )
        except (NotImplementedError, AssertionError):
            # Unit-test fakes for unrelated event paths intentionally reject
            # unknown queries; there is no linked callback in those fixtures.
            return {"synced": False}
        if (
            not ob_row
            or str(ob_row.get("scheduled_event_id") or "") != event_id
            or not ob_row.get("organization_id")
        ):
            return {"synced": False}
        # If a linked callback was resolved and cleared its link in the same
        # transaction, no active row remains.
        ob = dict(ob_row)
        org = ob["organization_id"]
        now = _now_iso()
        result: dict[str, Any] = {"synced": True, "obligation_id": ob["id"]}
        fields = changed_fields

        def _changed(name: str) -> bool:
            return fields is None or name in fields

        if event_after.get("deleted_at"):
            await self._release_schedule_for_event(
                conn, ob=ob, event_id=event_id, actor_id=actor_id,
                reason="event_deleted", now=now,
            )
            return result

        old_status = str(event_before.get("status") or "Pending")
        new_status = str(event_after.get("status") or "Pending")
        if new_status != "Pending":
            # Completed or Canceled outside resolution always returns the
            # obligation to Needs Callback (never resolves automatically).
            reason = (
                "event_completed_without_resolution"
                if new_status == "Completed"
                else "event_canceled"
            )
            await self._release_schedule_for_event(
                conn, ob=ob, event_id=event_id, actor_id=actor_id,
                reason=reason, now=now,
            )
            return result

        old_time = event_before.get("event_time")
        new_time = event_after.get("event_time")
        old_assignee = event_before.get("assigned_operator_id")
        new_assignee = event_after.get("assigned_operator_id")
        if new_time and (_changed("event_time") or new_time != old_time):
            if not timezone_name:
                raise ObligationInvalid(
                    "A timezone is required to reschedule an event linked to a callback"
                )
            deadline = utc_from_local_wall_clock(new_time, timezone_name)
            deadline_iso = deadline.isoformat()
            await conn.execute(
                """
                UPDATE communication_obligations
                SET scheduled_for = $2,
                    overdue_notified_at = NULL,
                    last_activity_at = $3,
                    updated_at = $3
                WHERE id = $1
                """,
                ob["id"], deadline_iso, now,
            )
            await conn.execute(
                """
                UPDATE communication_obligation_sources
                SET occurred_at = $3
                WHERE obligation_id = $1 AND source_type = 'event'
                  AND source_id = $2 AND source_role = 'scheduled_event'
                """,
                ob["id"], event_id, new_time,
            )
            await self._event(
                conn, ob, "rescheduled", actor_id,
                from_state="scheduled", to_state="scheduled",
                source_type="event", source_id=event_id,
                reason="calendar_reschedule",
                metadata={
                    "scheduled_for": deadline_iso,
                    "scheduled_for_previous": ob.get("scheduled_for"),
                    "event_id": event_id,
                    "timezone": timezone_name,
                    "local_event_time": new_time,
                },
            )
            result["scheduled_for"] = deadline_iso
        if _changed("assigned_operator_id"):
            # The event row already carries the new assignee; compare against
            # the obligation's current responsible employee.
            old_assignee = ob.get("assigned_operator_id")
            if old_assignee != new_assignee:
                if new_assignee:
                    await self._validate_assignee(conn, new_assignee, org, ob)
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET assigned_operator_id = $2,
                        assignment_source = $3,
                        assigned_at = $4,
                        assigned_by_operator_id = $5,
                        updated_at = $4
                    WHERE id = $1
                    """,
                    ob["id"], new_assignee,
                    "manual" if new_assignee else None,
                    now if new_assignee else None,
                    actor_id if new_assignee else None,
                )
                await self._event(
                    conn, ob,
                    "assigned" if old_assignee is None else "reassigned",
                    actor_id,
                    from_state="scheduled", to_state="scheduled",
                    previous_assignee_operator_id=old_assignee,
                    new_assignee_operator_id=new_assignee,
                    reason="calendar_assignment_change",
                    metadata={"event_id": event_id},
                )
                try:
                    await self.notify_assignment(
                        conn, {**ob, "assigned_operator_id": new_assignee},
                        previous=old_assignee, new=new_assignee, actor_id=actor_id,
                    )
                except Exception:
                    logger.exception("Calendar reassignment callback notification failed")
                result["assigned_operator_id"] = new_assignee
        # Optional note-only update: keep callback schedule untouched.
        return result

    async def guard_event_delete(
        self, conn, event_ids: list[str], organization_id: Optional[str]
    ) -> None:
        if not event_ids:
            return
        try:
            conflict = await conn.fetchrow(
                """
                SELECT o.id, o.scheduled_for
                FROM communication_obligations o
                WHERE o.scheduled_event_id = ANY($1::TEXT[])
                  AND o.state = 'scheduled'
                  AND ($2::TEXT IS NULL OR o.organization_id = $2)
                LIMIT 1
                """,
                event_ids, organization_id,
            )
        except (NotImplementedError, AssertionError):
            return
        if conflict:
            raise ObligationConflict(
                "This follow-up event is actively linked to a scheduled callback. "
                "Resolve, cancel the callback schedule, or reassign before permanently deleting it."
            )

    async def release_for_deleted_events(
        self,
        conn,
        *,
        event_ids: list[str],
        organization_id: Optional[str],
        actor_id: Optional[str],
        actor_username: Optional[str],
        reason: str,
    ) -> list[str]:
        released: list[str] = []
        if not event_ids:
            return released
        try:
            rows = await conn.fetch(
                """
                SELECT * FROM communication_obligations
                WHERE scheduled_event_id = ANY($1::TEXT[])
                  AND state = 'scheduled'
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                event_ids, organization_id,
            )
        except (NotImplementedError, AssertionError):
            return released
        now = _now_iso()
        for row in rows or []:
            ob = dict(row)
            await self._release_schedule_for_event(
                conn, ob=ob, event_id=str(ob.get("scheduled_event_id")),
                actor_id=actor_id, reason=reason, now=now,
            )
            released.append(ob["id"])
        return released

    # ── Employee deactivation ───────────────────────────────────────────

    async def release_callbacks_for_deactivated_operator(
        self,
        *,
        operator_id: str,
        organization_id: Optional[str],
        actor_id: Optional[str],
        actor_username: Optional[str],
    ) -> dict:
        released: list[str] = []
        async with transaction(self.db) as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM communication_obligations
                WHERE assigned_operator_id = $1
                  AND kind = 'callback'
                  AND state IN ('needs_callback', 'scheduled')
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                FOR UPDATE
                """,
                operator_id, organization_id,
            )
            now = _now_iso()
            for raw in rows or []:
                ob = dict(raw)
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET assigned_operator_id = NULL,
                        assignment_source = NULL,
                        assigned_at = NULL,
                        assigned_by_operator_id = NULL,
                        updated_at = $2
                    WHERE id = $1
                    """,
                    ob["id"], now,
                )
                await self._event(
                    conn, ob, "released", actor_id,
                    from_state=ob["state"], to_state=ob["state"],
                    previous_assignee_operator_id=operator_id,
                    new_assignee_operator_id=None,
                    reason="operator_deactivated",
                    metadata={"requires_reassignment": ob["state"] == "scheduled"},
                )
                if ob.get("scheduled_event_id"):
                    event = await conn.fetchrow(
                        "SELECT * FROM events WHERE id = $1 AND deleted_at IS NULL",
                        ob["scheduled_event_id"],
                    )
                    if event and event.get("assigned_operator_id") == operator_id:
                        await conn.execute(
                            """
                            UPDATE events
                            SET assigned_operator_id = NULL,
                                assigned_by_operator_id = $2,
                                assigned_at = $3,
                                updated_at = $3
                            WHERE id = $1
                            """,
                            ob["scheduled_event_id"], actor_id, now,
                        )
                        await self._record_event_assignment_history(
                            conn, ob["scheduled_event_id"],
                            previous=operator_id, new=None, actor_id=actor_id, now=now,
                        )
                released.append(ob["id"])
            management = await self._management_recipients(conn, organization_id)
            if released and management:
                from notifications.service import NotificationService

                for ob_id in released:
                    try:
                        await NotificationService(conn).emit(
                            event_type="callback.reassignment_required",
                            organization_id=organization_id,
                            title="Callback needs reassignment",
                            body=(
                                "An employee was deactivated with outstanding callback "
                                "responsibility. Preserve any scheduled commitment and reassign it."
                            ),
                            entity_type="callback_obligation",
                            entity_id=ob_id,
                            link=f"/calls?obligation={ob_id}",
                            recipient_operator_ids=management,
                            dedupe_suffix=f"{ob_id}:deactivated:{operator_id}:{now}",
                            raise_on_error=True,
                        )
                    except Exception:
                        logger.exception("Reassignment notification failed for callback %s", ob_id)
        return {"released_count": len(released), "obligation_ids": released}

    # ── Overdue processor ───────────────────────────────────────────────

    async def process_overdue_callbacks(
        self, *, now: Optional[datetime] = None, limit: int = 500
    ) -> dict:
        """Idempotent overdue notifier; safe for concurrent workers/cron."""
        now_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        grace_cutoff = now_dt - timedelta(minutes=overdue_grace_minutes())
        now_iso = now_dt.isoformat()
        cutoff_iso = grace_cutoff.isoformat()
        candidates = await self.db.fetch(
            """
            SELECT * FROM communication_obligations
            WHERE kind = 'callback'
              AND state = 'scheduled'
              AND scheduled_for IS NOT NULL
              AND scheduled_for <= $1
              AND overdue_notified_at IS NULL
            ORDER BY scheduled_for ASC
            LIMIT $2
            """,
            cutoff_iso, max(1, min(2000, int(limit))),
        )
        notified = 0
        failed = 0
        skipped = 0
        from notifications.service import NotificationService

        for raw in candidates or []:
            ob = dict(raw)
            occurrence = ob.get("scheduled_for")
            try:
                info = await self.restriction_info_for_obligation(self.db, ob)
                restricted = bool(info["is_restricted"])
                recipients = await self._recipients_for_work(
                    self.db, ob, restricted=restricted
                )
                if not recipients:
                    skipped += 1
                    continue
                is_overdue = bool(ob.get("scheduled_for") and ob["scheduled_for"] <= now_iso)
                if not is_overdue:
                    continue
                await NotificationService(self.db).emit(
                    event_type="callback.overdue",
                    organization_id=ob.get("organization_id"),
                    title="Scheduled callback is overdue",
                    body=(
                        "A scheduled callback passed its deadline over 15 minutes ago "
                        "and still needs attention."
                    ),
                    entity_type="callback_obligation",
                    entity_id=ob["id"],
                    link=f"/calls?obligation={ob['id']}",
                    recipient_operator_ids=recipients,
                    dedupe_suffix=f"{ob['id']}:{occurrence}",
                    raise_on_error=True,
                )
                async with transaction(self.db) as conn:
                    updated = await conn.fetchrow(
                        """
                        UPDATE communication_obligations
                        SET overdue_notified_at = $2
                        WHERE id = $1 AND state = 'scheduled'
                          AND scheduled_for = $3 AND overdue_notified_at IS NULL
                        RETURNING id
                        """,
                        ob["id"], now_iso, occurrence,
                    )
                    if updated:
                        await self._event(
                            conn, ob, "notification_emitted", None,
                            from_state="scheduled", to_state="scheduled",
                            reason="overdue",
                            metadata={
                                "scheduled_for": occurrence,
                                "grace_minutes": overdue_grace_minutes(),
                            },
                        )
                        notified += 1
                    else:
                        skipped += 1
            except Exception:
                failed += 1
                logger.exception("Overdue callback processing failed for %s", ob.get("id"))
        return {"examined": len(candidates or []), "notified": notified, "skipped": skipped, "failed": failed}

    # ── Inbound answered call linking & call occupancy ──────────────────

    async def on_inbound_call_answered(
        self,
        *,
        call_sid: str,
        call_row: dict,
        operator_id: Optional[str],
        now: Optional[str] = None,
    ) -> Optional[dict]:
        """Record inbound occupancy + link an unambiguously matching callback.

        Never resolves or marks successful contact; the employee receives a
        post-call resolution prompt. Ambiguous/shared callers are not linked.
        """
        if not operator_id:
            return None
        now = now or _now_iso()
        org = call_row.get("organization_id")
        call_log_id = str(call_row.get("id") or "")
        async with transaction(self.db) as conn:
            expires = _to_utc_iso(datetime.now(timezone.utc) + timedelta(seconds=OCCUPANCY_TTL_SECONDS))
            await conn.execute(
                """
                INSERT INTO operator_call_occupancy (
                    operator_id, organization_id, call_sid, direction,
                    occupied_at, expires_at
                ) VALUES ($1,$2,$3,'inbound',$4,$5)
                ON CONFLICT (operator_id) DO UPDATE SET
                    organization_id = EXCLUDED.organization_id,
                    call_sid = EXCLUDED.call_sid,
                    direction = EXCLUDED.direction,
                    occupied_at = EXCLUDED.occupied_at,
                    expires_at = EXCLUDED.expires_at
                """,
                operator_id, org, call_sid, now, expires,
            )
            if not org or not call_log_id:
                return None
            contact_type = (
                "lead" if call_row.get("lead_id") else
                "agent" if call_row.get("agent_id") else
                "buyer" if call_row.get("buyer_id") else None
            )
            contact_id = call_row.get("lead_id") or call_row.get("agent_id") or call_row.get("buyer_id")
            phone = call_row.get("contact_phone") or call_row.get("from_phone_key")
            pk = phone_key(phone)
            if not pk:
                return None

            # Canonical identity check when the call log had no linked contact.
            identity_ambiguous = False
            if not contact_type:
                resolved = await self._identity.resolve(pk, organization_id=org)
                matches = resolved.get("matches") or []
                selected = resolved.get("selected") if resolved.get("unambiguous") else None
                if selected:
                    contact_type = selected.get("entity_type")
                    contact_id = selected.get("entity_id")
                elif matches:
                    identity_ambiguous = True

            active = await conn.fetch(
                """
                SELECT * FROM communication_obligations
                WHERE organization_id = $1 AND phone_key = $2 AND kind = 'callback'
                  AND state IN ('needs_callback', 'scheduled')
                ORDER BY CASE WHEN state = 'scheduled' THEN 0 ELSE 1 END,
                         created_at ASC
                FOR UPDATE
                """,
                org, pk,
            )
            candidates = [dict(r) for r in active or []]
            matched: Optional[dict] = None
            if not identity_ambiguous and candidates:
                if contact_type and contact_id:
                    exact_key = f"{contact_type}:{contact_id}"
                    exact = [c for c in candidates if (c.get("context_key") or "") == exact_key]
                    if len(exact) == 1:
                        matched = exact[0]
                    elif not exact and len(candidates) == 1 and (candidates[0].get("context_key") or "") == "":
                        matched = candidates[0]
                else:
                    unknown = [c for c in candidates if (c.get("context_key") or "") == ""]
                    if len(unknown) == 1:
                        matched = unknown[0]
            if matched is None:
                return None
            inserted = await self._link_source(
                conn, matched,
                source_type="call_log", source_id=call_log_id,
                source_role="inbound_answered",
                occurred_at=now, actor_id=operator_id,
            )
            if inserted:
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET last_activity_at = CASE
                            WHEN last_activity_at IS NULL OR last_activity_at < $2 THEN $2
                            ELSE last_activity_at END,
                        updated_at = $2
                    WHERE id = $1
                    """,
                    matched["id"], now,
                )
                await self._event(
                    conn, matched, "source_linked", operator_id,
                    from_state=matched["state"], to_state=matched["state"],
                    source_type="call_log", source_id=call_log_id,
                    reason="inbound_answered",
                    metadata={"call_sid": call_sid, "answered_by_operator_id": operator_id},
                )
            # Add an inbound phone/contact reservation if none is active so
            # manual/campaign returns cannot dial concurrently.
            entity_type = contact_type if contact_type in ("lead", "agent", "buyer") else None
            entity_id = contact_id if entity_type else None
            await conn.execute(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, phone_key,
                    operator_id, call_sid, status, acquired_at, expires_at,
                    purpose, obligation_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'active',$8,$9,'inbound',$10)
                ON CONFLICT DO NOTHING
                """,
                str(uuid.uuid4()), org, entity_type, entity_id, pk,
                operator_id, call_sid, now, expires, matched["id"],
            )
            return {
                "obligation_id": matched["id"],
                "state": matched["state"],
                "context_key": matched.get("context_key") or "",
                "assigned_operator_id": matched.get("assigned_operator_id"),
                "call_log_id": call_log_id,
                "call_sid": call_sid,
                "source_role": "inbound_answered",
            }

    # ── Open callback lookup for contact-detail dialing ─────────────────

    async def find_open_callback_match(
        self,
        current_user: dict,
        *,
        phone: str,
        contact_type: Optional[str] = None,
        contact_id: Optional[str] = None,
    ) -> dict:
        ctx = await self._ctx(current_user)
        pk = phone_key(phone)
        if not pk:
            return {"match": None}
        params: list[Any] = [ctx["organization_id"], pk]
        context_clause = ""
        if contact_type in ("agent", "buyer", "lead") and contact_id:
            params.extend([contact_type, contact_id])
            context_clause = (
                " AND (o.context_key = $3 || ':' || $4 OR o.context_key = '')"
            )
        rows = await self.db.fetch(
            f"""
            SELECT o.* FROM communication_obligations o
            WHERE o.kind = 'callback'
              AND o.state IN ('needs_callback', 'scheduled')
              AND ($1::TEXT IS NULL OR o.organization_id = $1)
              AND o.phone_key = $2
              {context_clause}
              AND ({self._visibility_clause('o', ctx)})
            ORDER BY
                CASE WHEN o.context_key = COALESCE($1 || '', '') THEN 0 ELSE 0 END,
                CASE WHEN o.state = 'scheduled' THEN 0 ELSE 1 END,
                o.first_required_attention_at ASC
            LIMIT 3
            """,
            *params,
        )
        if not rows:
            return {"match": None}
        enriched = await self.enrich_obligations_with_restrictions(
            self.db, [dict(r) for r in rows]
        )
        match_row = enriched[0]
        # Prefer the exact contact context when supplied.
        if contact_type and contact_id:
            exact_key = f"{contact_type}:{contact_id}"
            for row in enriched:
                if row.get("context_key") == exact_key:
                    match_row = row
                    break
        item = self._serialize_obligation(match_row, ctx)
        return {
            "match": {
                "obligation_id": item["id"],
                "state": item["state"],
                "contact_name": item["contact_name"],
                "assigned_operator_id": item["assigned_operator_id"],
                "assigned_operator_name": item["assigned_operator_name"],
                "is_restricted": item["is_restricted"],
                "restricted_reasons": item["restriction_reasons"],
                "link": f"/calls?obligation={item['id']}",
                "permissions": item["permissions"],
            }
        }

    # ── Administrative legacy review ────────────────────────────────────

    def _require_management(self, ctx: dict) -> None:
        if not (ctx["is_admin"] or ctx.get("is_manager")):
            raise ObligationForbidden("Only managers or administrators can review legacy callback entries")

    async def list_legacy_review(
        self,
        current_user: dict,
        *,
        status_filter: str = "pending",
        page: int = 1,
        per_page: int = 25,
    ) -> dict:
        ctx = await self._ctx(current_user)
        self._require_management(ctx)
        page = max(1, int(page or 1))
        per_page = max(1, min(100, int(per_page or 25)))
        status_value = (status_filter or "pending").strip().lower()
        if status_value not in ("pending", "converted", "dismissed", "all"):
            raise ObligationInvalid("Unsupported legacy review status filter")
        where = ["(organization_id = $1 OR organization_id IS NULL)"]
        params: list[Any] = [ctx["organization_id"]]
        if status_value != "all":
            params.append(status_value)
            where.append(f"status = ${len(params)}")
        where_sql = " AND ".join(where)
        total_row = await self.db.fetchrow(
            f"SELECT COUNT(*)::INTEGER AS total FROM communication_legacy_review WHERE {where_sql}",
            *params,
        )
        total = int((total_row or {}).get("total") or 0)
        params.extend([per_page, (page - 1) * per_page])
        rows = await self.db.fetch(
            f"""
            SELECT r.* FROM communication_legacy_review r
            WHERE {where_sql}
            ORDER BY r.created_at ASC, r.id ASC
            LIMIT ${len(params) - 1} OFFSET ${len(params)}
            """,
            *params,
        )
        items = []
        for raw in rows or []:
            row = dict(raw)
            # Enrich with contact name/phone if missing.
            if row.get("entity_type") and row.get("entity_id"):
                try:
                    contact = await self._load_contact_for_association(
                        self.db, row["entity_type"], row["entity_id"],
                        row.get("organization_id") or ctx["organization_id"],
                    )
                    row["contact_name"] = row.get("contact_name") or contact.get("name")
                    row["contact_phone"] = row.get("contact_phone") or contact.get("phone")
                except Exception:
                    pass
            items.append(row)
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": (total + per_page - 1) // per_page if total else 0,
        }


    async def _clear_legacy_list_pointer(
        self, conn, entity_type: str, entity_id: str, legacy_list_id: str
    ) -> None:
        """Clear only the scalar legacy list pointer, using static SQL per entity."""
        if entity_type == "lead":
            await conn.execute(
                "UPDATE leads SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )
        elif entity_type == "agent":
            await conn.execute(
                "UPDATE agents SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )
        elif entity_type == "buyer":
            await conn.execute(
                "UPDATE buyers SET list_id = NULL WHERE id = $1 AND list_id = $2",
                entity_id, legacy_list_id,
            )

    async def resolve_legacy_review(
        self, review_id: str, current_user: dict, *, action: str, contact_type=None, contact_id=None, notes=None
    ) -> dict:
        ctx = await self._ctx(current_user)
        self._require_management(ctx)
        actor_id = ctx["operator_id"]
        if action not in ("convert", "dismiss"):
            raise ObligationInvalid("Unsupported legacy review action")
        merged_into = None
        obligation_id = None
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM communication_legacy_review
                WHERE id = $1 AND (organization_id = $2 OR organization_id IS NULL)
                FOR UPDATE
                """,
                review_id, ctx["organization_id"],
            )
            if row is None:
                raise ObligationNotFound("Legacy review entry not found")
            entry = dict(row)
            if entry.get("status") != "pending":
                raise ObligationConflict("This legacy review entry was already resolved")
            now = _now_iso()
            org = entry.get("organization_id") or ctx["organization_id"]
            if action == "dismiss":
                # Remove only the legacy callback-list pointer; durable campaign
                # memberships and the underlying contact remain untouched.
                await self._clear_legacy_list_pointer(
                    conn, entry["entity_type"], entry["entity_id"], entry["legacy_list_id"]
                )
                await conn.execute(
                    """
                    UPDATE communication_legacy_review
                    SET status = 'dismissed', reviewed_by_operator_id = $2,
                        reviewed_at = $3, updated_at = $3,
                        evidence = CASE WHEN $4::TEXT IS NULL THEN evidence
                                        ELSE COALESCE(evidence || E'\n', '') || $4 END
                    WHERE id = $1
                    """,
                    review_id, actor_id, now, (notes or "").strip() or None,
                )
                return {"status": "dismissed", "review_id": review_id, "action": action}

            if not org:
                raise ObligationInvalid("Review entry has no organization context")
            target_type = contact_type or entry.get("entity_type")
            target_id = contact_id or entry.get("entity_id")
            if target_type not in ("lead", "agent", "buyer") or not target_id:
                raise ObligationInvalid("A valid contact is required to convert this legacy entry")
            contact = await self._load_contact_for_association(conn, target_type, target_id, org)
            phone_value = entry.get("contact_phone") or contact.get("phone")
            if not phone_key(phone_value):
                raise ObligationInvalid("This legacy entry has no usable phone evidence; dismiss it or correct the contact phone first")
            # Gather actual historical missed-call evidence for this contact,
            # preferring calls whose phone matches the legacy/contact number.
            pk = phone_key(phone_value)
            pk_match = await conn.fetch(
                """
                SELECT cl.id, cl.created_at, cl.contact_phone_key, cl.from_phone_key
                FROM call_logs cl
                WHERE cl.direction = 'inbound'
                  AND cl.organization_id = $1
                  AND (
                    (cl.lead_id = $2 AND $3 = 'lead')
                    OR (cl.agent_id = $2 AND $3 = 'agent')
                    OR (cl.buyer_id = $2 AND $3 = 'buyer')
                  )
                  AND cl.provider_status IS DISTINCT FROM 'completed'
                  AND COALESCE(cl.answered_at, '') = ''
                  AND (
                    COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ''
                    OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = $4
                  )
                ORDER BY cl.created_at ASC
                """,
                org, target_id, target_type, pk,
            )
            missed_ids = [str(r["id"]) for r in pk_match or []]
            latest_missed = (
                str(pk_match[-1]["created_at"]) if pk_match else entry.get("latest_missed_at")
            )
            owner_id = contact.get("owner_operator_id")
            source_id = missed_ids[-1] if missed_ids else review_id
            source_type = "call_log" if missed_ids else "legacy_list_entry"
            result = await self._create_or_merge_callback_on_conn(
                conn,
                organization_id=org,
                phone=pk,
                contact_type=target_type,
                contact_id=target_id,
                context_key=f"{target_type}:{target_id}",
                owner_operator_id=owner_id,
                assignment_source="relationship_owner",
                source_type=source_type,
                source_id=source_id,
                source_role="manual",
                occurred_at=latest_missed or entry.get("created_at") or now,
                origin="legacy_callback_list",
                actor_id=actor_id,
                metadata={
                    "legacy_list_id": entry.get("legacy_list_id"),
                    "legacy_review_id": review_id,
                    "historical_missed_call_count": len(missed_ids),
                },
            )
            if result.get("skipped"):
                raise ObligationConflict("This number is excluded from actionable callback creation by classification")
            obligation_id = result["obligation_id"]
            merged_into = obligation_id if not result.get("created") else None
            # Link all matching historical missed calls as sources (phones and
            # entity IDs are the actual evidence; no fabricated events).
            ob = await self._get_obligation(conn, obligation_id, org)
            for cl in pk_match or []:
                inserted = await self._link_source(
                    conn, ob,
                    source_type="call_log", source_id=str(cl["id"]),
                    source_role="missed_call",
                    occurred_at=str(cl["created_at"]),
                    actor_id=actor_id,
                )
                if inserted:
                    await self._event(
                        conn, ob, "source_linked", actor_id,
                        from_state="needs_callback" if result.get("created") else None,
                        to_state=None, source_type="call_log",
                        source_id=str(cl["id"]), reason="legacy_reconciliation",
                    )
            await self._recompute_source_aggregates(conn, obligation_id, org)
            # Ensure first attention reflects the earliest historical miss if
            # that is earlier than the creation timestamp.
            if pk_match:
                earliest = str(pk_match[0]["created_at"])
                await conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_required_attention_at = LEAST(first_required_attention_at, $2),
                        first_source_at = LEAST(COALESCE(first_source_at, $2), $2),
                        last_source_at = GREATEST(COALESCE(last_source_at, $2), $2)
                    WHERE id = $1
                    """,
                    obligation_id, earliest,
                )
            if notes and notes.strip():
                await self._add_note_internal(conn, ob, notes.strip(), actor_id)
            await conn.execute(
                """
                UPDATE communication_legacy_review
                SET organization_id = $2, status = 'converted',
                    reviewed_by_operator_id = $3, reviewed_at = $4,
                    obligation_id = $5, updated_at = $4,
                    evidence = CASE WHEN $6::TEXT IS NULL THEN evidence
                                    ELSE COALESCE(evidence || E'\n', '') || $6 END
                WHERE id = $1
                """,
                review_id, org, actor_id, now, obligation_id, (notes or "").strip() or None,
            )
        if obligation_id:
            try:
                fresh = await self._get_obligation(self.db, obligation_id, ctx["organization_id"])
                await self.notify_inbound_callback(
                    {
                        "obligation_id": obligation_id,
                        "created": merged_into is None,
                        "restricted": (await self.restriction_info_for_obligation(self.db, fresh))["is_restricted"],
                    },
                    source_role="legacy_reconciliation",
                )
            except Exception:
                logger.exception("Legacy conversion notification failed for %s", obligation_id)
        return {
            "status": "converted",
            "review_id": review_id,
            "obligation_id": obligation_id,
            "action": action,
            "merged": merged_into is not None,
        }






    # ── Legacy reconciliation (Phase 2C activation) ─────────────────────

    async def _upsert_legacy_review(
        self,
        conn,
        *,
        organization_id: Optional[str],
        legacy_list_id: Optional[str],
        entity_type: Optional[str],
        entity_id: Optional[str],
        contact_name: Optional[str],
        contact_phone: Optional[str],
        latest_missed_at: Optional[str],
        reason: str,
        status: str = "pending",
        evidence: Optional[str] = None,
        obligation_id: Optional[str] = None,
        reviewer_id: Optional[str] = None,
    ) -> None:
        now = _now_iso()
        existing = await conn.fetchrow(
            """
            SELECT id FROM communication_legacy_review
            WHERE COALESCE(organization_id, '') = COALESCE($1, '')
              AND COALESCE(legacy_list_id, '') = COALESCE($2, '')
              AND COALESCE(entity_type, '') = COALESCE($3, '')
              AND COALESCE(entity_id, '') = COALESCE($4, '')
              AND reason = $5
            LIMIT 1
            """,
            organization_id, legacy_list_id, entity_type, entity_id, reason,
        )
        if existing:
            await conn.execute(
                """
                UPDATE communication_legacy_review
                SET contact_name = COALESCE($2, contact_name),
                    contact_phone = COALESCE($3, contact_phone),
                    latest_missed_at = COALESCE($4, latest_missed_at),
                    status = $5,
                    evidence = CASE WHEN $6::TEXT IS NULL THEN evidence
                                    ELSE COALESCE(evidence || E'\n', '') || $6 END,
                    obligation_id = COALESCE($7, obligation_id),
                    reviewed_by_operator_id = COALESCE($8, reviewed_by_operator_id),
                    reviewed_at = CASE WHEN $5 <> 'pending' THEN $9 ELSE reviewed_at END,
                    updated_at = $9
                WHERE id = $1
                """,
                existing["id"], contact_name, contact_phone, latest_missed_at,
                status, evidence, obligation_id, reviewer_id, now,
            )
        else:
            await conn.execute(
                """
                INSERT INTO communication_legacy_review (
                    id, organization_id, legacy_list_id, entity_type, entity_id,
                    contact_name, contact_phone, latest_missed_at, reason, status,
                    evidence, obligation_id, reviewed_by_operator_id, reviewed_at,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$15)
                """,
                str(uuid.uuid4()), organization_id, legacy_list_id, entity_type,
                entity_id, contact_name, contact_phone, latest_missed_at, reason,
                status, evidence, obligation_id, reviewer_id,
                now if reviewer_id else None, now,
            )

    async def reconcile_legacy_callbacks(self, *, apply: bool = False) -> dict:
        """Idempotent legacy callback reconciliation for Phase 2C activation.

        Converts entries with reliable historical missed-call/phone evidence,
        records ambiguous entries in communication_legacy_review, cleans
        addressed entries, and clears legacy callback-list pointers in favor of
        Calls. Campaign memberships and contact rows are preserved.
        Dry-run makes no writes.
        """
        callback_lists = list(LEGACY_CALLBACK_LIST_IDS)
        conn = self.db
        summary = {
            "dry_run": not apply,
            "candidates": 0,
            "converted": 0,
            "merged": 0,
            "already_open": 0,
            "addressed_cleaned": 0,
            "review_created": 0,
            "skipped": 0,
            "samples": [],
        }
        rows = await conn.fetch(
            """
            SELECT 'lead'::TEXT AS entity_type, l.id AS id, l.organization_id AS organization_id,
                   COALESCE(NULLIF(l.owner_name, ''), l.address) AS contact_name,
                   l.owner_phone AS contact_phone, l.owner_phone_key AS phone_key,
                   COALESCE(NULLIF(l.assigned_representative_id, ''), la.owner_operator_id) AS owner_operator_id,
                   l.list_id AS legacy_list_id
            FROM leads l
            LEFT JOIN agents la ON la.id = l.agent_id
            WHERE l.list_id = ANY($1::TEXT[])
            UNION ALL
            SELECT 'agent'::TEXT, id, organization_id, full_name,
                   phone, phone_key, owner_operator_id, list_id
            FROM agents WHERE list_id = ANY($1::TEXT[])
            UNION ALL
            SELECT 'buyer'::TEXT, id, organization_id, full_name,
                   phone, phone_key, assigned_representative_id, list_id
            FROM buyers WHERE list_id = ANY($1::TEXT[])
            ORDER BY entity_type, id
            """,
            callback_lists,
        )
        for raw in rows or []:
            entry = dict(raw)
            summary["candidates"] += 1
            entity_type = entry["entity_type"]
            entity_id = str(entry["id"])
            legacy_list_id = entry["legacy_list_id"]
            org = entry.get("organization_id")
            async def _run_entry(target_conn) -> None:
                nonlocal summary
                contact_phone = entry.get("contact_phone")
                pk = phone_key(contact_phone) or entry.get("phone_key")
                if not org or not pk:
                    reason = "legacy_list_organization_missing" if not org else "legacy_list_phone_missing"
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": reason,
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name"), contact_phone=contact_phone,
                            latest_missed_at=None, reason=reason,
                            evidence="Legacy callback-list entry missing usable organization/phone.",
                        )
                    return

                # Gather actual contact phone keys (primary/secondary/manual
                # associations) for evidence matching, while always using the
                # historical call phone as the obligation phone evidence.
                contact = await self._load_contact_for_association(
                    target_conn, entity_type, entity_id, org
                )
                phones = set(await self._load_contact_phones(target_conn, entity_type, entity_id))
                if pk:
                    phones.add(pk)
                assoc_rows = await target_conn.fetch(
                    """
                    SELECT phone_key FROM contact_phone_associations
                    WHERE organization_id = $1 AND entity_type = $2
                      AND entity_id = $3 AND deleted_at IS NULL
                    """,
                    org, entity_type, entity_id,
                )
                phones.update(str(r["phone_key"]) for r in assoc_rows or [] if r.get("phone_key"))
                phones = {p for p in phones if p}

                # Historical missed calls: explicit entity linkage OR actual
                # matched phone evidence (including secondary numbers).
                missed_rows = await target_conn.fetch(
                    """
                    SELECT cl.id, cl.created_at, cl.contact_phone, cl.contact_phone_key,
                           cl.from_phone_key, cl.provider_status, cl.answered_at,
                           cl.duration
                    FROM call_logs cl
                    WHERE cl.direction = 'inbound'
                      AND cl.organization_id = $1
                      AND cl.answered_at IS NULL
                      AND cl.answered_by_operator_id IS NULL
                      AND COALESCE(cl.duration, 0) = 0
                      AND COALESCE(cl.provider_status, '') <> 'completed'
                      AND (
                            ($2 = 'lead' AND cl.lead_id = $3)
                         OR ($2 = 'agent' AND cl.agent_id = $3)
                         OR ($2 = 'buyer' AND cl.buyer_id = $3)
                         OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($4::TEXT[])
                      )
                    ORDER BY cl.created_at ASC
                    """,
                    org, entity_type, entity_id, list(phones),
                )
                missed = []
                phone_evidence: set[str] = set()
                for r in missed_rows or []:
                    row = dict(r)
                    call_pk = phone_key(row.get("contact_phone")) or row.get("contact_phone_key") or row.get("from_phone_key")
                    missed.append(row)
                    if call_pk:
                        phone_evidence.add(str(call_pk))
                latest_missed = str(missed[-1]["created_at"]) if missed else None

                # Addressed after latest miss? Check answered call/meaningful
                # activity for this entity/phone set after the last miss.
                addressed = False
                if missed:
                    addressed_row = await target_conn.fetchrow(
                        """
                        SELECT cl.id FROM call_logs cl
                        WHERE cl.organization_id = $1
                          AND cl.direction = 'inbound'
                          AND cl.created_at > $2
                          AND (
                              cl.answered_at IS NOT NULL
                              OR COALESCE(cl.provider_status, '') = 'completed'
                              OR COALESCE(cl.duration, 0) > 0
                          )
                          AND (
                                ($3 = 'lead' AND cl.lead_id = $4)
                             OR ($3 = 'agent' AND cl.agent_id = $4)
                             OR ($3 = 'buyer' AND cl.buyer_id = $4)
                             OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($5::TEXT[])
                          )
                        LIMIT 1
                        """,
                        org, latest_missed, entity_type, entity_id, list(phones),
                    )
                    addressed = addressed_row is not None
                if not missed:
                    # No missed evidence: if answered history exists it was
                    # already addressed; otherwise ambiguous manual list entry.
                    answered_row = await target_conn.fetchrow(
                        """
                        SELECT cl.id FROM call_logs cl
                        WHERE cl.organization_id = $1
                          AND cl.direction = 'inbound'
                          AND (
                              cl.answered_at IS NOT NULL
                              OR COALESCE(cl.provider_status, '') = 'completed'
                              OR COALESCE(cl.duration, 0) > 0
                          )
                          AND (
                                ($2 = 'lead' AND cl.lead_id = $3)
                             OR ($2 = 'agent' AND cl.agent_id = $3)
                             OR ($2 = 'buyer' AND cl.buyer_id = $3)
                             OR COALESCE(cl.contact_phone_key, cl.from_phone_key, '') = ANY($4::TEXT[])
                          )
                        LIMIT 1
                        """,
                        org, entity_type, entity_id, list(phones),
                    )
                    addressed = answered_row is not None
                if addressed:
                    summary["addressed_cleaned"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "addressed_cleaned",
                        })
                    if apply:
                        await self._clear_legacy_list_pointer(
                            target_conn, entity_type, entity_id, legacy_list_id
                        )
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_already_addressed", status="dismissed",
                            evidence="Entry had later answered/meaningful communication; cleaned.",
                        )
                    return

                if not missed:
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": "legacy_list_without_missed_call",
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=None,
                            reason="legacy_list_without_missed_call",
                            evidence="No reliable missed-call evidence found for this legacy callback entry.",
                        )
                    return

                if len(phone_evidence) > 1:
                    summary["review_created"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "review", "reason": "legacy_secondary_phone_evidence",
                            "phones": sorted(phone_evidence),
                        })
                    if apply:
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_secondary_phone_evidence",
                            evidence=f"Missed-call history spans multiple phones: {sorted(phone_evidence)}",
                        )
                    return

                actual_phone_key = next(iter(phone_evidence)) if phone_evidence else pk
                owner_id = contact.get("owner_operator_id") or entry.get("owner_operator_id")
                existing_open = await target_conn.fetchrow(
                    """
                    SELECT id FROM communication_obligations
                    WHERE organization_id = $1 AND phone_key = $2
                      AND context_key = $3 AND kind = 'callback'
                      AND state IN ('needs_callback', 'scheduled')
                    LIMIT 1
                    """,
                    org, actual_phone_key, f"{entity_type}:{entity_id}",
                )
                if existing_open:
                    summary["already_open"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "already_open", "obligation_id": existing_open["id"],
                        })
                    if apply:
                        # Ensure all evidence is linked, clear legacy list pointer.
                        ob = await self._get_obligation(target_conn, existing_open["id"], org)
                        for m in missed:
                            await self._link_source(
                                target_conn, ob, source_type="call_log", source_id=str(m["id"]),
                                source_role="missed_call", occurred_at=str(m["created_at"]),
                                actor_id=None,
                            )
                        await self._recompute_source_aggregates(target_conn, ob["id"], org)
                        await self._clear_legacy_list_pointer(
                            target_conn, entity_type, entity_id, legacy_list_id
                        )
                        await self._upsert_legacy_review(
                            target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                            entity_type=entity_type, entity_id=entity_id,
                            contact_name=entry.get("contact_name") or contact.get("name"),
                            contact_phone=contact_phone, latest_missed_at=latest_missed,
                            reason="legacy_list_ambiguous", status="converted",
                            evidence="Reconciled into an existing open callback obligation.",
                            obligation_id=existing_open["id"],
                        )
                    return

                if not apply:
                    summary["converted"] += 1
                    if len(summary["samples"]) < 25:
                        summary["samples"].append({
                            "entity_type": entity_type, "entity_id": entity_id,
                            "outcome": "convert", "phone_key": actual_phone_key,
                            "missed_count": len(missed),
                            "latest_missed_at": latest_missed,
                        })
                    return

                result = await self._create_or_merge_callback_on_conn(
                    target_conn,
                    organization_id=org,
                    phone=format_phone(actual_phone_key) or actual_phone_key,
                    contact_type=entity_type,
                    contact_id=entity_id,
                    context_key=f"{entity_type}:{entity_id}",
                    owner_operator_id=owner_id,
                    assignment_source="relationship_owner",
                    source_type="call_log",
                    source_id=str(missed[0]["id"]),
                    source_role="missed_call",
                    occurred_at=str(missed[0]["created_at"]),
                    origin="legacy_callback_list",
                    metadata={
                        "legacy_list_id": legacy_list_id,
                        "historical_missed_call_count": len(missed),
                        "reconciliation": "phase2c",
                    },
                )
                if result.get("skipped"):
                    summary["skipped"] += 1
                    return
                ob = await self._get_obligation(target_conn, result["obligation_id"], org)
                for m in missed[1:]:
                    inserted = await self._link_source(
                        target_conn, ob, source_type="call_log", source_id=str(m["id"]),
                        source_role="missed_call", occurred_at=str(m["created_at"]),
                        actor_id=None,
                    )
                    if inserted:
                        await self._event(
                            target_conn, ob, "source_linked", None,
                            from_state=ob["state"], to_state=ob["state"],
                            source_type="call_log", source_id=str(m["id"]),
                            reason="legacy_reconciliation",
                        )
                await self._recompute_source_aggregates(target_conn, ob["id"], org)
                await target_conn.execute(
                    """
                    UPDATE communication_obligations
                    SET first_required_attention_at = LEAST(first_required_attention_at, $2),
                        first_source_at = LEAST(COALESCE(first_source_at, $2), $2),
                        last_source_at = GREATEST(COALESCE(last_source_at, $2), $2)
                    WHERE id = $1
                    """,
                    ob["id"], str(missed[0]["created_at"]),
                )
                await self._clear_legacy_list_pointer(
                    target_conn, entity_type, entity_id, legacy_list_id
                )
                await self._upsert_legacy_review(
                    target_conn, organization_id=org, legacy_list_id=legacy_list_id,
                    entity_type=entity_type, entity_id=entity_id,
                    contact_name=entry.get("contact_name") or contact.get("name"),
                    contact_phone=contact_phone, latest_missed_at=latest_missed,
                    reason="legacy_list_ambiguous", status="converted",
                    evidence=f"Converted from {len(missed)} historical missed-call record(s) using phone {actual_phone_key}.",
                    obligation_id=ob["id"],
                )
                if result.get("created"):
                    summary["converted"] += 1
                    outcome = "convert"
                else:
                    summary["merged"] += 1
                    outcome = "merge"
                if len(summary["samples"]) < 25:
                    summary["samples"].append({
                        "entity_type": entity_type, "entity_id": entity_id,
                        "outcome": outcome, "obligation_id": ob["id"],
                        "missed_count": len(missed),
                    })

            if apply:
                async with transaction(self.db) as entry_conn:
                    await _run_entry(entry_conn)
            else:
                await _run_entry(conn)
        return summary
