"""
backend/deals/service.py

Phase 4D practical deal lifecycle and disposition workflow (corrected pass).

Key invariants:
- acquisition contract (lead), assignment signing, closing and receipt of funds
  are tracked separately;
- lifecycle transitions are coherent, monotonic for normal flow, and backward /
  terminal corrections or reopenings require an audited reason and correction
  permission;
- creative / non-assignment structures do not require fictional assignments;
- multiple partial receipts form an append-only audited ledger; funds are
  reported by receipt date; corrections/voids do not duplicate amounts;
- monetary values are integer cents in storage and dollar floats on the wire;
  unknown financial values remain NULL (never coerced to zero);
- actual contribution performers are separated from employees recording or
  correcting a milestone (deal_events.performed_by_operator_id).
"""

from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
import math
from typing import Any, Optional
import uuid

from core.contributions import record_contribution
from core.db import transaction
from core.feature_flags import phase5d_enabled, phase5e_enabled
from deals.closing import closing_prerequisites, closing_responsibility_state
from core.money import cents_to_dollars
from deals.ownership import acquisition_owner_sql, effective_task_owner_sql
from deals.constants import (
    DEAL_STAGE_LABELS,
    DEAL_STAGES,
    ENGAGEMENT_STATUSES,
    ENGAGEMENT_STATUS_LABELS,
    STORED_DEAL_STAGES,
    TERMINAL_ENGAGEMENT_STATUSES,
)
from deals.permissions import (
    DealForbiddenError,
    DealPermission,
    has_deal_domain_access,
    permissions_for_scope,
    redact_deal_metadata,
    redact_deal_public,
    resolve_deal_scope,
)


class DealNotFoundError(Exception):
    pass


class DealValidationError(Exception):
    pass


ACTIVE_STAGES: tuple[str, ...] = (
    "buyer_interest", "negotiating", "assignment_pending",
    "assignment_signed", "pending_closing",
)
TERMINAL_STAGES = {"closed", "fell_through"}
ASSIGNMENT_TYPES = {"assignment"}


NON_ASSIGNMENT_TYPES = {"double_close", "sub_to", "creative_financing", "other"}

# Forward order for normal active transitions. Assignment stages are only
# valid for assignment transactions; non-assignment skips directly from
# negotiating to pending_closing/closed.
STAGE_ORDER_ASSIGNMENT = {
    "buyer_interest": 0,
    "negotiating": 1,
    "assignment_pending": 2,
    "assignment_signed": 3,
    "pending_closing": 4,
    "closed": 5,
}
STAGE_ORDER_NON_ASSIGNMENT = {
    "buyer_interest": 0,
    "negotiating": 1,
    "pending_closing": 2,
    "closed": 3,
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _request_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def _idempotency_lock(conn: Any, organization_id: str, scope: str) -> None:
    await conn.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        f"{organization_id}:{scope}",
    )


def _clean_idem_key(value: Any) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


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


def _money_out(cents: Any) -> Optional[float]:
    if cents is None:
        return None
    return cents_to_dollars(int(cents))


def _receipts_summary(receipts: list[dict[str, Any]]) -> tuple[Optional[int], Optional[str], int]:
    active = [r for r in receipts if (r.get("status") or "active") == "active"]
    if not active:
        return None, None, 0
    total = sum(int(r.get("amount_cents") or 0) for r in active)
    latest = max((str(r.get("received_at") or "") for r in active), default=None)
    return total, latest or None, len(active)


def _deal_financials(row: dict[str, Any], receipts: list[dict[str, Any]]) -> dict[str, Any]:
    lead_offer = row.get("lead_offer_price_cents")
    acq_price_cents = (
        row.get("acquisition_purchase_price_cents")
        if row.get("acquisition_purchase_price_cents") is not None
        else lead_offer
    )
    actual_fee = row.get("actual_assignment_fee_cents")
    costs = row.get("actual_assignment_costs_cents")
    receipts_total, latest_receipt_at, receipts_count = _receipts_summary(receipts)
    receipts_known = receipts_count > 0
    outstanding = None
    if actual_fee is not None:
        # No recorded receipts = zero received to date; outstanding equals the
        # full known actual fee. Receipt dates/corrections still update the
        # ledger independently.
        outstanding = int(actual_fee) - int(receipts_total or 0)
    gross_profit = None
    if actual_fee is not None and costs is not None:
        gross_profit = int(actual_fee) - int(costs)
    return {
        "acquisition_purchase_price_cents": acq_price_cents,
        "acquisition_purchase_price": _money_out(acq_price_cents),
        "buyer_assignment_price_cents": row.get("buyer_assignment_price_cents"),
        "buyer_assignment_price": _money_out(row.get("buyer_assignment_price_cents")),
        "expected_assignment_fee_cents": row.get("expected_assignment_fee_cents"),
        "expected_assignment_fee": _money_out(row.get("expected_assignment_fee_cents")),
        "actual_assignment_fee_cents": actual_fee,
        "actual_assignment_fee": _money_out(actual_fee),
        "actual_assignment_costs_cents": costs,
        "actual_assignment_costs": _money_out(costs),
        "funds_received_cents": receipts_total,
        "funds_received": _money_out(receipts_total),
        "funds_received_at": latest_receipt_at,
        "funds_received_known": receipts_known,
        "receipts_count": receipts_count,
        "outstanding_receivables_cents": outstanding,
        "outstanding_receivables": _money_out(outstanding),
        "deal_gross_profit_cents": gross_profit,
        "deal_gross_profit": _money_out(gross_profit),
        "financial_completeness": {
            "acquisition_price_known": acq_price_cents is not None,
            "expected_fee_known": row.get("expected_assignment_fee_cents") is not None,
            "actual_fee_known": actual_fee is not None,
            "actual_costs_known": costs is not None,
            "funds_received_known": receipts_known,
            "outstanding_known": outstanding is not None,
            "gross_profit_known": gross_profit is not None,
        },
    }


def _deal_public(row: dict[str, Any], receipts: list[dict[str, Any]], perms: DealPermission) -> dict[str, Any]:
    stage = row.get("stage") or "not_started"
    out = {
        "deal_id": row.get("deal_id") or row.get("id"),
        "lead_id": row.get("lead_id"),
        "organization_id": row.get("organization_id"),
        "deal_exists": bool(row.get("id") or row.get("deal_id")),
        "stage": stage,
        "stage_label": DEAL_STAGE_LABELS.get(stage, stage),
        "transaction_type": row.get("transaction_type") or "assignment",
        "assignment_buyer_id": row.get("assignment_buyer_id"),
        "assignment_buyer_name": row.get("assignment_buyer_name"),
        "assignment_signed_at": row.get("assignment_signed_at"),
        "closed_at": row.get("closed_at"),
        "fell_through_at": row.get("fell_through_at"),
        "fell_through_reason": row.get("fell_through_reason"),
        "closing_coordinator_operator_id": row.get("closing_coordinator_operator_id"),
        "closing_coordinator_name": row.get("closing_coordinator_name"),
        "closing_target_date": row.get("closing_target_date"),
        "financing_structure": row.get("financing_structure"),
        "notes": row.get("notes"),
        "lead_address": row.get("lead_address"),
        "lead_owner_name": row.get("lead_owner_name"),
        "lead_city": row.get("lead_city"),
        "lead_state": row.get("lead_state"),
        "lead_kanban_stage": row.get("lead_kanban_stage"),
        "contract_signed_at": row.get("contract_signed_at"),
        "created_by_operator_id": row.get("created_by_operator_id"),
        "updated_by_operator_id": row.get("updated_by_operator_id"),
        "created_at": row.get("deal_created_at") or row.get("created_at"),
        "updated_at": row.get("deal_updated_at") or row.get("updated_at"),
        # Phase 5D workflow state fields (additive; available when present).
        "ready_for_dispositions_at": row.get("ready_for_dispositions_at"),
        "ready_for_dispositions_by_operator_id": row.get("ready_for_dispositions_by_operator_id"),
        "ready_for_dispositions_note": row.get("ready_for_dispositions_note"),
        "ready_for_marketing_at": row.get("ready_for_marketing_at"),
        "contract_execution_evidence_type": row.get("contract_execution_evidence_type"),
        "contract_execution_evidence_document_id": row.get("contract_execution_evidence_document_id"),
        "contract_execution_evidence_reference": row.get("contract_execution_evidence_reference"),
        "external_contract_executed_at": row.get("external_contract_executed_at"),
        "stalled_at": row.get("stalled_at"),
        "stalled_reason": row.get("stalled_reason"),
        "stalled_follow_up_at": row.get("stalled_follow_up_at"),
        "marketing_renewal_count": int(row.get("marketing_renewal_count") or 0),
        "closing_responsibility_exception_reason": row.get("closing_responsibility_exception_reason"),
        "closing_responsibility_exception_by_operator_id": row.get("closing_responsibility_exception_by_operator_id"),
        "closing_responsibility_exception_at": row.get("closing_responsibility_exception_at"),
        "assignment_execution_evidence_type": row.get("assignment_execution_evidence_type"),
        "assignment_execution_evidence_document_id": row.get("assignment_execution_evidence_document_id"),
        "assignment_execution_evidence_reference": row.get("assignment_execution_evidence_reference"),
        "assignment_execution_evidence_recorded_by_operator_id": row.get("assignment_execution_evidence_recorded_by_operator_id"),
        "assignment_execution_evidence_recorded_at": row.get("assignment_execution_evidence_recorded_at"),
    }
    out.update(_deal_financials(row, receipts))
    return redact_deal_public(out, perms)


async def _fetch_lead(conn: Any, organization_id: str, lead_id: str, *, for_update: bool = False) -> Optional[dict[str, Any]]:
    lock = " FOR UPDATE" if for_update else ""
    row = await conn.fetchrow(
        """
        SELECT id, organization_id, address, owner_name, city, state,
               kanban_stage, offer_price, contract_signed_at,
               assigned_representative_id, opportunity_owner_operator_id,
               agent_id, acquired_by_operator_id,
               created_at, deleted_at
        FROM leads
        WHERE id = $1 AND organization_id = $2
        """ + lock,
        lead_id, organization_id,
    )
    return dict(row) if row else None


_FINANCIAL_DEAL_EVENT_TYPES = {"funds_received", "financial_updated", "correction"}
_FINANCIAL_EVENT_STRIP_TOKENS = (
    "amount_cents", "funds_received_cents", "legacy_funds_receipt_shortcut",
    "evidence_note", "evidence_reference", "correction_reason", "notes",
    "fell_through_reason", "financing_structure", "receipt_id", "receipt_",
)
_FINANCIAL_EVENT_EXACT_KEYS = {"previous", "new", "changed_fields"}
_ASSIGNMENT_EVENT_STRIP_TOKENS = (
    "reference", "document_id", "provider_document_id", "provider_response",
    "provider_error", "provider_status", "evidence_note", "execution_evidence",
    "execution_notes",
)
_BUYER_EVENT_STRIP_TOKENS = (
    "buyer_id", "buyer_name", "buyer_email", "buyer_phone", "from_email",
)
_BUYER_CONTRIBUTION_TYPES = {
    "buyer_engagement", "buyer_negotiation", "buyer_offer_made",
    "buyer_engagement_selected", "buyer_engagement_lost", "email_reply_recorded",
}
_BUYER_HIDDEN_CONTRIBUTION_TYPES = _BUYER_CONTRIBUTION_TYPES | {
    "assignment_prepared", "assignment_secured", "closing_coordinated",
    "deal_closed", "deal_fell_through", "funds_received_recorded",
}
_FINANCIAL_CONTRIBUTION_TYPES = {
    "funds_received_recorded", "assignment_prepared", "assignment_secured",
}


def _strip_metadata_fields(
    value: Any,
    tokens: tuple[str, ...],
    *,
    exact_keys: set[str] | None = None,
) -> Any:
    exact_keys = exact_keys or set()
    if isinstance(value, dict):
        cleaned = {}
        for key, nested in value.items():
            key_text = str(key).lower()
            if key_text in exact_keys or any(token in key_text for token in tokens):
                continue
            cleaned[key] = _strip_metadata_fields(
                nested, tokens, exact_keys=exact_keys
            )
        return cleaned
    if isinstance(value, list):
        return [
            _strip_metadata_fields(entry, tokens, exact_keys=exact_keys)
            for entry in value
        ]
    return value


def _ensure_deal_visible_for_deleted_lead(
    deleted_at: Any,
    perms: Any,
    *,
    allow_correction: bool = True,
) -> None:
    if not deleted_at:
        return
    if perms is not None and perms.is_admin:
        return
    if allow_correction and perms is not None and perms.can_correct:
        return
    raise DealNotFoundError("Deal not found.")


async def _fetch_deal_row(conn: Any, organization_id: str, lead_id: str, *, for_update: bool = False) -> Optional[dict[str, Any]]:
    lock = " FOR UPDATE OF d" if for_update else ""
    row = await conn.fetchrow(
        f"""
        SELECT d.*, d.id AS deal_id,
               l.address AS lead_address, l.owner_name AS lead_owner_name,
               l.city AS lead_city, l.state AS lead_state,
               l.kanban_stage AS lead_kanban_stage,
               l.contract_signed_at AS contract_signed_at,
               l.offer_price AS lead_offer_price_cents,
               l.assigned_representative_id AS lead_owner_id,
               l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
               l.deleted_at AS lead_deleted_at,
               {acquisition_owner_sql('l', 'a')} AS effective_acquisition_owner_id,
               b.full_name AS assignment_buyer_name,
               b.assigned_representative_id AS assignment_buyer_owner_id,
               TRIM(COALESCE(oc.first_name, '') || ' ' || COALESCE(oc.last_name, '')) AS closing_coordinator_name,
               d.created_at AS deal_created_at, d.updated_at AS deal_updated_at
        FROM deals d
        JOIN leads l ON l.id = d.lead_id
        LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
        LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
        LEFT JOIN operators oc ON oc.id = d.closing_coordinator_operator_id
        WHERE d.lead_id = $1 AND d.organization_id = $2
        """ + lock,
        lead_id, organization_id,
    )
    return dict(row) if row else None


async def _fetch_receipts(conn: Any, deal_id: Optional[str], *, active_only: bool = False) -> list[dict[str, Any]]:
    if not deal_id:
        return []
    clause = " AND status = 'active'" if active_only else ""
    rows = await conn.fetch(
        f"""
        SELECT r.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS recorded_by_name
        FROM deal_receipts r
        LEFT JOIN operators op ON op.id = r.recorded_by_operator_id
        WHERE r.deal_id = $1{clause}
        ORDER BY r.received_at DESC, r.created_at DESC
        """,
        deal_id,
    )
    return [dict(r) for r in rows]


def _receipt_public(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": r.get("id"),
        "deal_id": r.get("deal_id"),
        "lead_id": r.get("lead_id"),
        "amount_cents": r.get("amount_cents"),
        "amount": _money_out(r.get("amount_cents")),
        "received_at": r.get("received_at"),
        "evidence_note": r.get("evidence_note"),
        "evidence_reference": r.get("evidence_reference"),
        "recorded_by_operator_id": r.get("recorded_by_operator_id"),
        "recorded_by_name": r.get("recorded_by_name"),
        "status": r.get("status"),
        "voided_at": r.get("voided_at"),
        "voided_by_operator_id": r.get("voided_by_operator_id"),
        "void_reason": r.get("void_reason"),
        "created_at": r.get("created_at"),
        "updated_at": r.get("updated_at"),
    }


async def _deal_context(conn: Any, organization_id: str, lead_id: str, existing: Optional[dict[str, Any]]) -> dict[str, Any]:
    context: dict[str, Any] = {
        "has_deal": False,
        "lead_owner_id": None,
        "lead_opportunity_owner_id": None,
        "effective_acquisition_owner_id": None,
        "created_by_operator_id": None,
        "updated_by_operator_id": None,
        "closing_coordinator_operator_id": None,
        "assignment_buyer_owner_id": None,
        "contributor_ids": [],
        "engagement_creator_ids": [],
        "assignment_performer_ids": [],
        "disposition_owner_id": None,
        "tc_owner_id": None,
        "collaborator_ids": [],
        "task_responsible_ids": [],
    }
    if existing:
        context.update({
            "has_deal": True,
            "lead_owner_id": existing.get("lead_owner_id"),
            "lead_opportunity_owner_id": existing.get("lead_opportunity_owner_id"),
            "effective_acquisition_owner_id": existing.get("effective_acquisition_owner_id"),
            "created_by_operator_id": existing.get("created_by_operator_id"),
            "updated_by_operator_id": existing.get("updated_by_operator_id"),
            "closing_coordinator_operator_id": existing.get("closing_coordinator_operator_id"),
            "assignment_buyer_owner_id": existing.get("assignment_buyer_owner_id"),
        })
        deal_id = existing.get("id")
        resp_rows = await conn.fetch(
            """
            SELECT department, operator_id
            FROM deal_responsibilities
            WHERE deal_id = $1 AND operator_id IS NOT NULL
            """,
            deal_id,
        )
        for rr in resp_rows:
            if rr["department"] == "dispositions":
                context["disposition_owner_id"] = rr["operator_id"]
            elif rr["department"] == "transaction_coordination":
                context["tc_owner_id"] = rr["operator_id"]
        collab_rows = await conn.fetch(
            """
            SELECT operator_id FROM deal_collaborators
            WHERE deal_id = $1 AND removed_at IS NULL
            """,
            deal_id,
        )
        context["collaborator_ids"] = [r["operator_id"] for r in collab_rows]
        contrib_rows = await conn.fetch(
            """
            SELECT DISTINCT operator_id FROM relationship_contributions
            WHERE organization_id = $1 AND (lead_id = $2 OR (entity_type = 'deal' AND entity_id = $3))
            """,
            organization_id, lead_id, deal_id,
        )
        context["contributor_ids"] = [r["operator_id"] for r in contrib_rows]
        eng_rows = await conn.fetch(
            """
            SELECT DISTINCT created_by_operator_id AS op FROM deal_buyer_engagements WHERE deal_id = $1 AND created_by_operator_id IS NOT NULL
            UNION
            SELECT DISTINCT updated_by_operator_id AS op FROM deal_buyer_engagements WHERE deal_id = $1 AND updated_by_operator_id IS NOT NULL
            """,
            deal_id,
        )
        context["engagement_creator_ids"] = [r["op"] for r in eng_rows]
        perf_rows = await conn.fetch(
            """
            SELECT DISTINCT COALESCE(performed_by_operator_id, actor_operator_id) AS op
            FROM deal_events
            WHERE deal_id = $1 AND event_type IN ('assignment_signed','closed') AND COALESCE(performed_by_operator_id, actor_operator_id) IS NOT NULL
            """,
            deal_id,
        )
        context["assignment_performer_ids"] = [r["op"] for r in perf_rows]
        if phase5e_enabled() and phase5d_enabled():
            task_owner_sql = effective_task_owner_sql(
                task_alias="t",
                lead_alias="l",
                agent_alias="a",
                disposition_alias="ddr",
                tc_alias="tdr",
            )
            task_rows = await conn.fetch(
                f"""
                SELECT DISTINCT {task_owner_sql} AS op
                FROM deal_tasks t
                JOIN deals d ON d.id = t.deal_id AND d.organization_id = t.organization_id
                JOIN leads l ON l.id = t.lead_id AND l.organization_id = t.organization_id
                               AND l.deleted_at IS NULL
                WHERE t.deal_id = $1 AND t.organization_id = $2
                  AND ({task_owner_sql}) IS NOT NULL
                """,
                deal_id,
                organization_id,
            )
        else:
            task_rows = await conn.fetch(
                """
                SELECT DISTINCT t.responsible_operator_id AS op
                FROM deal_tasks t
                WHERE t.deal_id = $1 AND t.organization_id = $2
                  AND NULLIF(t.responsible_operator_id, '') IS NOT NULL
                """,
                deal_id,
                organization_id,
            )
        context["task_responsible_ids"] = [r["op"] for r in task_rows]
    else:
        lead = await conn.fetchrow(
            f"""
            SELECT l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner_sql('l', 'a')} AS effective_acquisition_owner_id
            FROM leads l
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            WHERE l.id = $1 AND l.organization_id = $2
            """,
            lead_id,
            organization_id,
        )
        if lead:
            context["lead_owner_id"] = lead.get("lead_owner_id")
            context["lead_opportunity_owner_id"] = lead.get("lead_opportunity_owner_id")
            context["effective_acquisition_owner_id"] = lead.get(
                "effective_acquisition_owner_id"
            )
    return context


async def _validate_operator(conn: Any, organization_id: str, operator_id: str, field: str = "operator") -> None:
    row = await conn.fetchrow(
        "SELECT id FROM operators WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL",
        operator_id, organization_id,
    )
    if not row:
        raise DealValidationError(f"{field} was not found in this organization.")


async def _validate_buyer(conn: Any, organization_id: str, buyer_id: str) -> dict[str, Any]:
    row = await conn.fetchrow(
        """
        SELECT id, full_name, organization_id
        FROM buyers
        WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
        """,
        buyer_id, organization_id,
    )
    if not row:
        raise DealValidationError("Buyer was not found in this organization.")
    return dict(row)


async def _insert_deal_event(
    conn: Any,
    *,
    organization_id: str,
    deal_id: str,
    lead_id: str,
    event_type: str,
    from_stage: Optional[str],
    to_stage: Optional[str],
    actor_operator_id: Optional[str],
    performed_by_operator_id: Optional[str],
    buyer_id: Optional[str],
    occurred_at: str,
    notes: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
    correction_reason: Optional[str] = None,
    evidence_reference: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    request_hash: Optional[str] = None,
) -> str:
    event_id = str(uuid.uuid4())
    now = _now_iso()
    await conn.execute(
        """
        INSERT INTO deal_events (
            id, organization_id, deal_id, lead_id, event_type, from_stage,
            to_stage, actor_operator_id, performed_by_operator_id, buyer_id,
            occurred_at, notes, metadata_json, created_at, correction_reason,
            evidence_reference, idempotency_key, request_hash
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
        """,
        event_id, organization_id, deal_id, lead_id, event_type, from_stage,
        to_stage, actor_operator_id, performed_by_operator_id, buyer_id,
        occurred_at, notes, json.dumps(metadata or {}, sort_keys=True), now,
        correction_reason, evidence_reference, idempotency_key, request_hash,
    )
    return event_id


async def _record_deal_contributions(
    conn: Any,
    *,
    organization_id: str,
    deal_id: str,
    lead_id: str,
    event_id: str,
    event_type: str,
    actor_operator_id: Optional[str],
    performed_by_operator_id: Optional[str],
    occurred_at: str,
    buyer_id: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
) -> None:
    """Record performer contribution only; recorder alone never earns credit."""
    performer = performed_by_operator_id
    if not performer:
        return
    mapping = {
        "assignment_signed": "assignment_secured",
        "closed": "deal_closed",
        "fell_through": "deal_fell_through",
    }
    ctype = mapping.get(event_type)
    if event_type == "stage_changed" and metadata and metadata.get("to_stage") == "assignment_pending":
        ctype = "assignment_prepared"
    if event_type == "funds_received":
        ctype = "funds_received_recorded"
    if ctype:
        await record_contribution(
            conn,
            organization_id=organization_id,
            entity_type="deal",
            entity_id=deal_id,
            lead_id=lead_id,
            operator_id=performer,
            contribution_type=ctype,
            source_type="deal_event",
            source_id=event_id,
            occurred_at=occurred_at,
            attribution_basis="recorded",
            metadata={
                "buyer_id": buyer_id,
                "recorded_by_operator_id": actor_operator_id,
                "performed_by_operator_id": performer,
                **(metadata or {}),
            },
        )


class DealService:
    def __init__(self, db: Any):
        self.db = db

    async def _actor_has_task_access(self, organization_id: str, actor_id: str) -> bool:
        task_owner = effective_task_owner_sql("t", "l2", "a2", "ddr", "tdr")
        return bool(
            await self.db.fetchval(
                f"""
                SELECT EXISTS (
                    SELECT 1
                    FROM deal_tasks t
                    JOIN deals d
                      ON d.id = t.deal_id AND d.organization_id = t.organization_id
                    JOIN leads l2
                      ON l2.id = t.lead_id AND l2.organization_id = t.organization_id
                     AND l2.deleted_at IS NULL
                    LEFT JOIN agents a2
                      ON a2.id = l2.agent_id AND a2.deleted_at IS NULL
                    WHERE t.organization_id = $1
                      AND ({task_owner}) = $2
                )
                """,
                organization_id,
                actor_id,
            )
        )

    # ── Listing and detail ─────────────────────────────────────────────────
    async def list_deals(
        self,
        organization_id: str,
        *,
        page: int = 1,
        per_page: int = 25,
        stage: Optional[str] = None,
        scope_mode: Optional[str] = None,
        responsibility: Optional[str] = None,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        scope = await resolve_deal_scope(self.db, current_user)
        phase5d = bool(scope.get("phase5d"))
        phase5e = bool(scope.get("phase5e"))
        needs_task_predicate = False
        if not scope.get("internal") and not scope["is_admin"]:
            if not phase5d:
                domain_const_ok = bool(
                    scope.get("has_prospect") or scope.get("has_buyer")
                )
            else:
                domain_const_ok = has_deal_domain_access(scope)
            if not domain_const_ok:
                if phase5d and phase5e and scope.get("actor_id"):
                    has_task_access = await self._actor_has_task_access(
                        organization_id, scope["actor_id"]
                    )
                    if not has_task_access:
                        raise DealForbiddenError(
                            "Deal access requires deal-domain access or a task you are responsible for."
                        )
                    needs_task_predicate = True
                elif not phase5d:
                    raise DealForbiddenError(
                        "Deal access requires prospect or buyer domain access."
                    )
                else:
                    raise DealForbiddenError(
                        "Deal access requires deal-domain access or a task you are responsible for."
                    )
        if scope_mode not in (None, "mine", "team", "company"):
            raise DealValidationError("Unknown deal scope filter.")
        if responsibility not in (
            None,
            "acquisitions",
            "dispositions",
            "transaction_coordination",
        ):
            raise DealValidationError("Unknown deal responsibility filter.")
        if scope_mode == "team" and not scope.get("is_manager"):
            raise DealForbiddenError("Team scope is available to managers.")
        if scope_mode == "company" and not scope.get("is_admin"):
            raise DealForbiddenError("Company scope is available to administrators.")
        per_page = max(1, min(100, int(per_page or 25)))
        page = max(1, int(page or 1))
        offset = (page - 1) * per_page
        params: list[Any] = [organization_id]
        stage_clause = ""
        if stage:
            if stage not in DEAL_STAGES:
                raise DealValidationError("Unknown deal stage filter.")
            if stage == "not_started":
                stage_clause = " AND d.id IS NULL"
            else:
                params.append(stage)
                stage_clause = f" AND d.stage = ${len(params)}"

        if scope.get("internal"):
            involvement_ids: Optional[list[str]] = None
        elif scope_mode == "company" or (scope_mode is None and scope["is_admin"]):
            involvement_ids = None
        elif scope_mode == "team":
            involvement_ids = list(scope.get("scope_ids") or [])
        elif scope_mode == "mine":
            involvement_ids = [scope["actor_id"]] if scope.get("actor_id") else []
        elif scope["is_admin"]:
            involvement_ids = None
        else:
            involvement_ids = list(scope.get("scope_ids") or [])

        scope_clause = ""
        if involvement_ids is not None:
            params.append(involvement_ids)
            scope_param = len(params)
            acquisition_owner = acquisition_owner_sql("l", "a")
            task_owner = (
                effective_task_owner_sql("t", "l2", "a2", "ddr", "tdr")
                if (phase5e and phase5d)
                else "t.responsible_operator_id"
            )
            scope_clause = f"""
                AND (
                    l.assigned_representative_id = ANY(${scope_param}::TEXT[])
                    OR l.opportunity_owner_operator_id = ANY(${scope_param}::TEXT[])
                    OR {acquisition_owner} = ANY(${scope_param}::TEXT[])
                    OR d.created_by_operator_id = ANY(${scope_param}::TEXT[])
                    OR d.updated_by_operator_id = ANY(${scope_param}::TEXT[])
                    OR d.closing_coordinator_operator_id = ANY(${scope_param}::TEXT[])
                    OR EXISTS (
                        SELECT 1 FROM relationship_contributions rc
                        WHERE rc.organization_id = l.organization_id
                          AND (
                              rc.lead_id = l.id
                              OR (rc.entity_type = 'deal' AND rc.entity_id = d.id)
                          )
                          AND rc.operator_id = ANY(${scope_param}::TEXT[])
                    )
                    OR EXISTS (
                        SELECT 1 FROM deal_buyer_engagements e
                        WHERE e.deal_id = d.id
                          AND (
                              e.created_by_operator_id = ANY(${scope_param}::TEXT[])
                              OR e.updated_by_operator_id = ANY(${scope_param}::TEXT[])
                          )
                    )
                    OR EXISTS (
                        SELECT 1 FROM deal_events de
                        WHERE de.deal_id = d.id
                          AND de.event_type IN ('assignment_signed', 'closed')
                          AND COALESCE(de.performed_by_operator_id, de.actor_operator_id)
                              = ANY(${scope_param}::TEXT[])
                    )
                    OR EXISTS (
                        SELECT 1 FROM buyers b2
                        WHERE b2.id = d.assignment_buyer_id
                          AND b2.assigned_representative_id = ANY(${scope_param}::TEXT[])
                    )
                    OR EXISTS (
                        SELECT 1 FROM deal_responsibilities dr
                        WHERE dr.deal_id = d.id
                          AND dr.operator_id = ANY(${scope_param}::TEXT[])
                    )
                    OR EXISTS (
                        SELECT 1 FROM deal_collaborators dc
                        WHERE dc.deal_id = d.id AND dc.removed_at IS NULL
                          AND dc.operator_id = ANY(${scope_param}::TEXT[])
                    )
                    OR EXISTS (
                        SELECT 1 FROM deal_tasks t
                        JOIN leads l2
                          ON l2.id = t.lead_id
                         AND l2.organization_id = t.organization_id
                        LEFT JOIN agents a2
                          ON a2.id = l2.agent_id AND a2.deleted_at IS NULL
                        LEFT JOIN deal_responsibilities ddr
                          ON ddr.deal_id = t.deal_id
                         AND ddr.department = 'dispositions'
                        LEFT JOIN deal_responsibilities tdr
                          ON tdr.deal_id = t.deal_id
                         AND tdr.department = 'transaction_coordination'
                        WHERE t.deal_id = d.id
                          AND ({task_owner}) = ANY(${scope_param}::TEXT[])
                    )
                )
            """

        if scope.get("internal") or scope_mode == "company" or (
            scope_mode is None and scope["is_admin"]
        ):
            responsibility_owner_ids: Optional[list[str]] = None
        elif scope_mode == "mine":
            responsibility_owner_ids = (
                [scope["actor_id"]] if scope.get("actor_id") else []
            )
        elif scope_mode == "team":
            responsibility_owner_ids = list(scope.get("scope_ids") or [])
        elif scope["is_admin"]:
            responsibility_owner_ids = None
        elif scope["is_manager"]:
            responsibility_owner_ids = list(scope.get("scope_ids") or [])
        else:
            responsibility_owner_ids = (
                [scope["actor_id"]] if scope.get("actor_id") else []
            )

        responsibility_clause = ""
        if responsibility == "acquisitions":
            acquisition_owner = acquisition_owner_sql("l", "a")
            if responsibility_owner_ids is None:
                responsibility_clause = f" AND {acquisition_owner} IS NOT NULL"
            else:
                params.append(responsibility_owner_ids)
                owner_param = len(params)
                responsibility_clause = (
                    f" AND {acquisition_owner} = ANY(${owner_param}::TEXT[])"
                )
        elif responsibility in ("dispositions", "transaction_coordination"):
            params.append(responsibility)
            department_param = len(params)
            if responsibility_owner_ids is None:
                responsibility_clause = f"""
                    AND EXISTS (
                        SELECT 1 FROM deal_responsibilities rsp
                        WHERE rsp.deal_id = d.id
                          AND rsp.department = ${department_param}
                    )
                """
            else:
                params.append(responsibility_owner_ids)
                owner_param = len(params)
                responsibility_clause = f"""
                    AND EXISTS (
                        SELECT 1 FROM deal_responsibilities rsp
                        WHERE rsp.deal_id = d.id
                          AND rsp.department = ${department_param}
                          AND rsp.operator_id = ANY(${owner_param}::TEXT[])
                    )
                """

        task_auth_clause = ""
        if needs_task_predicate:
            params.append(scope["actor_id"])
            actor_param = len(params)
            task_auth_owner = effective_task_owner_sql("ta", "l2", "a2", "ddr", "tdr")
            task_auth_clause = f"""
                AND EXISTS (
                    SELECT 1
                    FROM deal_tasks ta
                    JOIN deals da
                      ON da.id = ta.deal_id AND da.organization_id = ta.organization_id
                    JOIN leads l2
                      ON l2.id = ta.lead_id AND l2.organization_id = ta.organization_id
                     AND l2.deleted_at IS NULL
                    WHERE ta.deal_id = d.id
                      AND ta.organization_id = d.organization_id
                      AND ({task_auth_owner}) = ${actor_param}
                )
            """

        base_where = """
            l.organization_id = $1
            AND l.deleted_at IS NULL
            AND (
                d.id IS NOT NULL
                OR l.contract_signed_at IS NOT NULL
                OR l.kanban_stage IN ('Under Contract', 'Sent to Buyers')
            )
        """ + stage_clause + scope_clause + responsibility_clause + task_auth_clause
        task_responsible_sql = (
            effective_task_owner_sql("t", "l3", "a3", "ddr", "tdr")
            if (phase5e and phase5d)
            else "t.responsible_operator_id"
        )
        total_row = await self.db.fetchrow(
            f"""
            SELECT COUNT(*) AS count
            FROM leads l
            LEFT JOIN deals d ON d.lead_id = l.id AND d.organization_id = l.organization_id
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            WHERE {base_where}
            """,
            *params,
        )
        total = int(total_row["count"] or 0) if total_row else 0
        rows = await self.db.fetch(
            f"""
            SELECT l.id AS lead_id, l.organization_id, l.address AS lead_address,
                   l.owner_name AS lead_owner_name, l.city AS lead_city,
                   l.state AS lead_state, l.kanban_stage AS lead_kanban_stage,
                   l.contract_signed_at, l.offer_price AS lead_offer_price_cents,
                   l.assigned_representative_id AS lead_owner_id,
                   l.opportunity_owner_operator_id AS lead_opportunity_owner_id,
                   {acquisition_owner_sql('l', 'a')} AS effective_acquisition_owner_id,
                   d.id AS deal_id, d.id, d.stage, d.transaction_type,
                   d.assignment_buyer_id, d.assignment_buyer_id AS deal_id_placeholder,
                   b.full_name AS assignment_buyer_name,
                   b.assigned_representative_id AS assignment_buyer_owner_id,
                   d.acquisition_purchase_price_cents,
                   d.buyer_assignment_price_cents, d.expected_assignment_fee_cents,
                   d.actual_assignment_fee_cents, d.actual_assignment_costs_cents,
                   d.assignment_signed_at, d.closed_at, d.fell_through_at,
                   d.fell_through_reason, d.closing_coordinator_operator_id,
                   TRIM(COALESCE(oc.first_name, '') || ' ' || COALESCE(oc.last_name, '')) AS closing_coordinator_name,
                   d.closing_target_date, d.financing_structure, d.notes,
                   d.created_by_operator_id, d.updated_by_operator_id,
                   d.created_at AS deal_created_at, d.updated_at AS deal_updated_at,
                   ARRAY(SELECT DISTINCT rc.operator_id FROM relationship_contributions rc
                         WHERE rc.organization_id = l.organization_id
                           AND (
                               rc.lead_id = l.id
                               OR (rc.entity_type = 'deal' AND rc.entity_id = d.id)
                           )) AS contributor_ids,
                   ARRAY(SELECT DISTINCT e.created_by_operator_id FROM deal_buyer_engagements e
                         WHERE e.deal_id = d.id AND e.created_by_operator_id IS NOT NULL
                         UNION
                         SELECT DISTINCT e.updated_by_operator_id FROM deal_buyer_engagements e
                         WHERE e.deal_id = d.id AND e.updated_by_operator_id IS NOT NULL) AS engagement_creator_ids,
                   ARRAY(SELECT DISTINCT COALESCE(de.performed_by_operator_id, de.actor_operator_id)
                         FROM deal_events de WHERE de.deal_id = d.id
                           AND de.event_type IN ('assignment_signed','closed')
                           AND COALESCE(de.performed_by_operator_id, de.actor_operator_id) IS NOT NULL) AS assignment_performer_ids,
                   ARRAY(SELECT DISTINCT {task_responsible_sql}
                         FROM deal_tasks t
                         JOIN leads l3 ON l3.id = t.lead_id AND l3.organization_id = t.organization_id
                         LEFT JOIN agents a3 ON a3.id = l3.agent_id AND a3.deleted_at IS NULL
                         LEFT JOIN deal_responsibilities ddr
                           ON ddr.deal_id = t.deal_id AND ddr.department = 'dispositions'
                         LEFT JOIN deal_responsibilities tdr
                           ON tdr.deal_id = t.deal_id
                          AND tdr.department = 'transaction_coordination'
                         WHERE t.deal_id = d.id AND ({task_responsible_sql}) IS NOT NULL) AS task_responsible_ids,
                   (SELECT operator_id FROM deal_responsibilities dr
                     WHERE dr.deal_id = d.id AND dr.department = 'dispositions' LIMIT 1) AS disposition_owner_id,
                   (SELECT operator_id FROM deal_responsibilities dr
                     WHERE dr.deal_id = d.id AND dr.department = 'transaction_coordination' LIMIT 1) AS tc_owner_id,
                   COALESCE((SELECT ARRAY_AGG(dc.operator_id) FROM deal_collaborators dc
                     WHERE dc.deal_id = d.id AND dc.removed_at IS NULL), ARRAY[]::TEXT[]) AS collaborator_ids,
                   COALESCE((SELECT SUM(r.amount_cents) FROM deal_receipts r WHERE r.deal_id = d.id AND r.status = 'active'), 0) AS receipts_sum_cents,
                   (SELECT COUNT(*) FROM deal_receipts r WHERE r.deal_id = d.id AND r.status = 'active') AS receipts_count,
                   (SELECT MAX(r.received_at) FROM deal_receipts r WHERE r.deal_id = d.id AND r.status = 'active') AS latest_receipt_at,
                   (SELECT COUNT(*) FROM deal_buyer_engagements e WHERE e.deal_id = d.id) AS engagement_count
            FROM leads l
            LEFT JOIN deals d ON d.lead_id = l.id AND d.organization_id = l.organization_id
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
            LEFT JOIN operators oc ON oc.id = d.closing_coordinator_operator_id
            WHERE {base_where}
            ORDER BY
                CASE WHEN d.updated_at IS NOT NULL THEN d.updated_at ELSE l.contract_signed_at END DESC NULLS LAST,
                l.created_at DESC
            LIMIT ${len(params) + 1} OFFSET ${len(params) + 2}
            """,
            *params, per_page, offset,
        )
        deal_ids = [r.get("deal_id") for r in rows if r.get("deal_id")]
        receipts_by_deal: dict[str, list[dict[str, Any]]] = {}
        if deal_ids:
            receipt_rows = await self.db.fetch(
                """
                SELECT deal_id, amount_cents, received_at, status
                FROM deal_receipts
                WHERE deal_id = ANY($1::TEXT[]) AND status = 'active'
                ORDER BY received_at ASC
                """,
                deal_ids,
            )
            for rr in receipt_rows:
                receipts_by_deal.setdefault(rr["deal_id"], []).append(dict(rr))
        items = []
        for raw in rows:
            r = dict(raw)
            deal_id = r.get("deal_id")
            receipts = receipts_by_deal.get(deal_id, []) if deal_id else []
            context = {
                "lead_owner_id": r.get("lead_owner_id"),
                "lead_opportunity_owner_id": r.get("lead_opportunity_owner_id"),
                "effective_acquisition_owner_id": r.get("effective_acquisition_owner_id"),
                "created_by_operator_id": r.get("created_by_operator_id"),
                "updated_by_operator_id": r.get("updated_by_operator_id"),
                "closing_coordinator_operator_id": r.get("closing_coordinator_operator_id"),
                "assignment_buyer_owner_id": r.get("assignment_buyer_owner_id"),
                "contributor_ids": r.get("contributor_ids") or [],
                "engagement_creator_ids": r.get("engagement_creator_ids") or [],
                "assignment_performer_ids": r.get("assignment_performer_ids") or [],
                "disposition_owner_id": r.get("disposition_owner_id"),
                "tc_owner_id": r.get("tc_owner_id"),
                "collaborator_ids": r.get("collaborator_ids") or [],
                "task_responsible_ids": r.get("task_responsible_ids") or [],
            }
            perms = permissions_for_scope(scope, context)
            # Avoid exposing rows with a forged scope mismatch.
            if not scope.get("internal") and not scope["is_admin"] and not perms.can_read:
                continue
            public_row = dict(r)
            public = _deal_public(public_row, receipts, perms)
            public["engagement_count"] = int(r.get("engagement_count") or 0)
            items.append(public)
        effective_scope = scope_mode or (
            "company" if scope["is_admin"] else "team" if scope.get("is_manager") else "mine"
        )
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": math.ceil(total / per_page) if per_page else 1,
            "scope": effective_scope,
            "responsibility": responsibility,
        }

    async def get_deal_by_lead(
        self,
        organization_id: str,
        lead_id: str,
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        scope = await resolve_deal_scope(self.db, current_user)
        lead = await self.db.fetchrow(
            f"""
            SELECT l.id, l.organization_id, l.address, l.owner_name, l.city, l.state,
                   l.kanban_stage, l.offer_price, l.contract_signed_at,
                   l.assigned_representative_id, l.opportunity_owner_operator_id,
                   l.acquired_by_operator_id, l.created_at, l.deleted_at,
                   {acquisition_owner_sql('l', 'a')} AS effective_acquisition_owner_id
            FROM leads l
            LEFT JOIN agents a ON a.id = l.agent_id AND a.deleted_at IS NULL
            WHERE l.id = $1 AND l.organization_id = $2
            """,
            lead_id, organization_id,
        )
        if not lead:
            raise DealNotFoundError("Lead not found.")
        lead_dict = dict(lead)
        lead_effective_owner = lead_dict.pop("effective_acquisition_owner_id", None)
        lead_deleted_at = lead_dict.pop("deleted_at", None)
        deal_row = await _fetch_deal_row(self.db, organization_id, lead_id)
        context = await _deal_context(self.db, organization_id, lead_id, deal_row)
        if not deal_row:
            context["lead_owner_id"] = lead_dict.get("assigned_representative_id")
            context["lead_opportunity_owner_id"] = lead_dict.get("opportunity_owner_operator_id")
            context["effective_acquisition_owner_id"] = lead_effective_owner
        perms = permissions_for_scope(scope, context)
        _ensure_deal_visible_for_deleted_lead(lead_deleted_at, perms)
        if not perms.can_read:
            raise DealForbiddenError("You do not have access to this deal.")
        if not perms.can_view_acquisition_price:
            lead_dict["offer_price"] = None
            lead_dict["acquisition_price_restricted"] = True
        else:
            lead_dict["acquisition_price_restricted"] = False
        receipts: list[dict[str, Any]] = []
        if deal_row:
            receipts = await _fetch_receipts(self.db, deal_row["id"])
            deal = _deal_public(deal_row, receipts, perms)
        else:
            deal = _deal_public({
                "lead_id": lead_id,
                "organization_id": organization_id,
                "stage": "not_started",
                "transaction_type": "assignment",
                "lead_address": lead_dict.get("address"),
                "lead_owner_name": lead_dict.get("owner_name"),
                "lead_city": lead_dict.get("city"),
                "lead_state": lead_dict.get("state"),
                "lead_kanban_stage": lead_dict.get("kanban_stage"),
                "contract_signed_at": lead_dict.get("contract_signed_at"),
                "lead_offer_price_cents": lead_dict.get("offer_price"),
            }, [], perms)
        engagements = []
        email_replies = []
        events = []
        contributions = []
        if deal.get("deal_id"):
            if perms.can_view_buyer_details:
                eng_rows = await self.db.fetch(
                    """
                    SELECT e.*, b.full_name AS buyer_full_name,
                           b.email AS buyer_email, b.phone AS buyer_phone
                    FROM deal_buyer_engagements e
                    LEFT JOIN buyers b ON b.id = e.buyer_id
                    WHERE e.deal_id = $1
                    ORDER BY e.updated_at DESC
                    """,
                    deal["deal_id"],
                )
                for raw in eng_rows:
                    engagements.append(
                        await self._engagement_public(
                            dict(raw), perms=perms, buyer_loaded=True
                        )
                    )
                reply_rows = await self.db.fetch(
                    "SELECT * FROM email_reply_events WHERE deal_id = $1 ORDER BY received_at DESC",
                    deal["deal_id"],
                )
                email_replies = [dict(r) for r in reply_rows]
            event_rows = await self.db.fetch(
                """
                SELECT de.*,
                       TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS actor_name,
                       TRIM(COALESCE(pb.first_name, '') || ' ' || COALESCE(pb.last_name, '')) AS performed_by_name
                FROM deal_events de
                LEFT JOIN operators op ON op.id = de.actor_operator_id
                LEFT JOIN operators pb ON pb.id = de.performed_by_operator_id
                WHERE de.deal_id = $1
                ORDER BY de.occurred_at DESC
                """,
                deal["deal_id"],
            )
            for raw in event_rows:
                ev = dict(raw)
                event_type = str(ev.get("event_type") or "")
                buyer_visible = bool(perms.can_view_buyer_details)
                can_fin = bool(perms.can_view_disposition_financials)
                can_task_evidence = bool(can_fin or perms.can_correct)
                if event_type == "email_reply_recorded" and not buyer_visible:
                    continue
                if not buyer_visible:
                    ev["buyer_id"] = None
                is_task_event = event_type.startswith("task_")
                is_assignment_event = event_type.startswith("assignment_")
                if is_task_event or is_assignment_event:
                    if not can_task_evidence:
                        if "notes" in ev:
                            ev["notes"] = None
                        if "evidence_reference" in ev:
                            ev["evidence_reference"] = None
                elif not can_fin:
                    if "notes" in ev:
                        ev["notes"] = None
                    if "correction_reason" in ev:
                        ev["correction_reason"] = None
                    if "evidence_reference" in ev:
                        ev["evidence_reference"] = None
                try:
                    meta = json.loads(ev.get("metadata_json") or "{}")
                except (TypeError, ValueError):
                    meta = {}
                meta = redact_deal_metadata(meta, perms)
                if not buyer_visible:
                    meta = _strip_metadata_fields(meta, _BUYER_EVENT_STRIP_TOKENS)
                if not can_fin:
                    if event_type in _FINANCIAL_DEAL_EVENT_TYPES:
                        meta = _strip_metadata_fields(
                            meta,
                            _FINANCIAL_EVENT_STRIP_TOKENS,
                            exact_keys=_FINANCIAL_EVENT_EXACT_KEYS,
                        )
                    if is_assignment_event:
                        meta = _strip_metadata_fields(
                            meta, _ASSIGNMENT_EVENT_STRIP_TOKENS
                        )
                ev["metadata_json"] = json.dumps(meta)
                events.append(ev)
            contrib_rows = await self.db.fetch(
                """
                SELECT rc.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS operator_name
                FROM relationship_contributions rc
                LEFT JOIN operators op ON op.id = rc.operator_id
                WHERE rc.organization_id = $1
                  AND (rc.lead_id = $2 OR (rc.entity_type = 'deal' AND rc.entity_id = $3))
                ORDER BY rc.occurred_at DESC
                LIMIT 200
                """,
                organization_id, lead_id, deal["deal_id"],
            )
            for raw in contrib_rows:
                row = dict(raw)
                ctype = row.get("contribution_type")
                if not perms.can_view_buyer_details and ctype in _BUYER_HIDDEN_CONTRIBUTION_TYPES:
                    continue
                if (
                    not perms.can_view_disposition_financials
                    and ctype in _FINANCIAL_CONTRIBUTION_TYPES
                ):
                    continue
                try:
                    meta = json.loads(row.get("metadata_json") or "{}")
                except (TypeError, ValueError):
                    meta = {}
                meta = redact_deal_metadata(meta, perms)
                if not perms.can_view_buyer_details:
                    meta = _strip_metadata_fields(meta, _BUYER_EVENT_STRIP_TOKENS)
                if not perms.can_view_disposition_financials:
                    meta = _strip_metadata_fields(
                        meta,
                        _FINANCIAL_EVENT_STRIP_TOKENS,
                        exact_keys=_FINANCIAL_EVENT_EXACT_KEYS,
                    )
                    meta = _strip_metadata_fields(
                        meta, _ASSIGNMENT_EVENT_STRIP_TOKENS
                    )
                row["metadata_json"] = json.dumps(meta)
                contributions.append(row)
        receipt_public = [_receipt_public(r) for r in receipts] if perms.can_view_disposition_financials else []
        return {
            "lead": lead_dict,
            "deal": deal,
            "permissions": {**perms.as_dict(), "phase5d": phase5d_enabled()},
            "receipts": receipt_public,
            "engagements": engagements,
            "email_replies": email_replies,
            "events": events,
            "contributions": contributions,
        }

    # ── Engagement helpers ─────────────────────────────────────────────────
    async def _engagement_public(
        self,
        row: dict[str, Any],
        *,
        perms: Any = None,
        buyer_loaded: bool = False,
    ) -> dict[str, Any]:
        def _allowed(attr: str) -> bool:
            if perms is None:
                return True
            if isinstance(perms, dict):
                return bool(perms.get(attr))
            return bool(getattr(perms, attr, False))

        buyer_allowed = _allowed("can_view_buyer_details")
        financial_allowed = _allowed("can_view_disposition_financials")
        if buyer_loaded:
            buyer = {
                "full_name": row.get("buyer_full_name"),
                "email": row.get("buyer_email"),
                "phone": row.get("buyer_phone"),
            } if buyer_allowed else None
        else:
            buyer = await self.db.fetchrow(
                "SELECT full_name, email, phone FROM buyers WHERE id = $1",
                row.get("buyer_id"),
            ) if buyer_allowed and row.get("buyer_id") else None
        status = row.get("status") or "interested"
        offer_cents = row.get("offer_amount_cents") if financial_allowed else None
        return {
            "id": row.get("id"),
            "deal_id": row.get("deal_id"),
            "lead_id": row.get("lead_id"),
            "buyer_id": row.get("buyer_id") if buyer_allowed else None,
            "buyer_name": buyer.get("full_name") if buyer else None,
            "buyer_email": buyer.get("email") if buyer else None,
            "buyer_phone": buyer.get("phone") if buyer else None,
            "status": status,
            "status_label": ENGAGEMENT_STATUS_LABELS.get(status, status),
            "channel": row.get("channel") or "manual",
            "offer_amount_cents": offer_cents,
            "offer_amount": _money_out(offer_cents),
            "notes": row.get("notes") if buyer_allowed else None,
            "next_follow_up_at": row.get("next_follow_up_at"),
            "created_by_operator_id": row.get("created_by_operator_id"),
            "updated_by_operator_id": row.get("updated_by_operator_id"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "closed_at": row.get("closed_at"),
        }

    async def _contribution_for_engagement(
        self,
        conn: Any,
        *,
        organization_id: str,
        deal_id: str,
        lead_id: str,
        engagement_id: str,
        actor_operator_id: Optional[str],
        status: Optional[str],
        offer_amount_cents: Optional[int],
        occurred_at: str,
        buyer_id: Optional[str],
    ) -> None:
        if not actor_operator_id:
            return
        base = dict(
            organization_id=organization_id,
            entity_type="deal",
            entity_id=deal_id,
            lead_id=lead_id,
            operator_id=actor_operator_id,
            source_type="deal_buyer_engagement",
            source_id=engagement_id,
            occurred_at=occurred_at,
            attribution_basis="recorded",
            metadata={"buyer_id": buyer_id, "status": status, "offer_amount_cents": offer_amount_cents},
        )
        await record_contribution(conn, contribution_type="buyer_engagement", **base)
        if status == "negotiating":
            await record_contribution(conn, contribution_type="buyer_negotiation", **base)
        if status == "offer_made" or offer_amount_cents is not None:
            await record_contribution(conn, contribution_type="buyer_offer_made", **base)
        if status == "selected":
            await record_contribution(conn, contribution_type="buyer_engagement_selected", **base)
        if status in TERMINAL_ENGAGEMENT_STATUSES:
            await record_contribution(conn, contribution_type="buyer_engagement_lost", **base)

    # ── Deal upsert / lifecycle ────────────────────────────────────────────
    async def upsert_deal(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True) if hasattr(payload, "model_dump") else dict(payload)
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")

        async with transaction(self.db) as conn:
            lead = await _fetch_lead(conn, organization_id, lead_id, for_update=True)
            if not lead:
                raise DealNotFoundError("Lead not found.")
            existing = await _fetch_deal_row(conn, organization_id, lead_id, for_update=True)
            context = await _deal_context(conn, organization_id, lead_id, existing)
            perms = permissions_for_scope(scope, context)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_write:
                raise DealForbiddenError("You do not have permission to update this deal.")
            _ensure_deal_visible_for_deleted_lead(lead.get("deleted_at"), perms)

            old_stage = existing.get("stage") if existing else None
            old_type = (existing.get("transaction_type") if existing else None) or "assignment"
            if not existing:
                eligible = bool(
                    lead.get("contract_signed_at")
                    or str(lead.get("kanban_stage") or "") in ("Under Contract", "Sent to Buyers")
                )
                if not eligible:
                    raise DealValidationError(
                        "Acquisition contract must be executed (or the lead sent to buyers) before deal tracking can begin."
                    )

            col_map = {
                "stage": "stage",
                "transaction_type": "transaction_type",
                "assignment_buyer_id": "assignment_buyer_id",
                "acquisition_purchase_price": "acquisition_purchase_price_cents",
                "buyer_assignment_price": "buyer_assignment_price_cents",
                "expected_assignment_fee": "expected_assignment_fee_cents",
                "actual_assignment_fee": "actual_assignment_fee_cents",
                "actual_assignment_costs": "actual_assignment_costs_cents",
                "assignment_signed_at": "assignment_signed_at",
                "closed_at": "closed_at",
                "fell_through_at": "fell_through_at",
                "fell_through_reason": "fell_through_reason",
                "closing_coordinator_operator_id": "closing_coordinator_operator_id",
                "closing_target_date": "closing_target_date",
                "financing_structure": "financing_structure",
                "notes": "notes",
            }
            db_fields: dict[str, Any] = {}
            for key, value in fields.items():
                if key in col_map:
                    db_fields[col_map[key]] = value
            # Legacy single-receipt shortcut fields handled separately.
            legacy_funds_present = "funds_received" in fields or "funds_received_at" in fields
            legacy_funds_amount = fields.get("funds_received")
            legacy_funds_at = fields.get("funds_received_at")

            new_type = db_fields.get("transaction_type", old_type)
            if new_type not in ASSIGNMENT_TYPES and new_type not in NON_ASSIGNMENT_TYPES:
                raise DealValidationError("Unknown transaction type.")
            # Do not allow switching existing transaction type under a normal
            # update once milestones exist; audited correction may change only
            # before assignment/closing evidence exists.
            if existing and "transaction_type" in db_fields and new_type != old_type:
                if existing.get("closed_at") or existing.get("assignment_signed_at"):
                    if not perms.can_correct or not fields.get("correction_reason"):
                        raise DealValidationError(
                            "Changing transaction type after a milestone requires correction permission and a correction reason."
                        )
                db_fields["transaction_type"] = new_type

            buyer_id = db_fields.get("assignment_buyer_id", existing.get("assignment_buyer_id") if existing else None)
            if "assignment_buyer_id" in db_fields and db_fields["assignment_buyer_id"] is not None:
                await _validate_buyer(conn, organization_id, db_fields["assignment_buyer_id"])
            if (
                existing
                and "assignment_buyer_id" in db_fields
                and db_fields.get("assignment_buyer_id") != existing.get("assignment_buyer_id")
                and (existing.get("assignment_signed_at") or existing.get("closed_at"))
            ):
                if not perms.can_correct or not fields.get("correction_reason"):
                    raise DealValidationError(
                        "Changing the assignment buyer after assignment execution requires correction permission and an audited correction reason."
                    )
            coordinator_id = db_fields.get(
                "closing_coordinator_operator_id",
                existing.get("closing_coordinator_operator_id") if existing else None,
            )
            if "closing_coordinator_operator_id" in db_fields and db_fields["closing_coordinator_operator_id"] is not None:
                await _validate_operator(conn, organization_id, db_fields["closing_coordinator_operator_id"], "Closing coordinator")
            if legacy_funds_present and not perms.can_manage_financials:
                raise DealForbiddenError("Financial permission is required to record receipts.")

            # Validate monetary values defensively (Pydantic already converted).
            for money_key in (
                "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                "actual_assignment_costs_cents",
            ):
                if money_key in db_fields and db_fields[money_key] is not None:
                    val = db_fields[money_key]
                    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                        raise DealValidationError(f"{money_key} must be a non-negative integer number of cents.")

            # ── Date / timestamp validation and normalization ───────────────
            def _dt_or_error(value: Optional[str], name: str) -> Optional[datetime]:
                if value is None:
                    return None
                dt = _parse_dt(value)
                if dt is None:
                    raise DealValidationError(f"{name} is not a valid ISO-8601 timestamp.")
                return dt

            for ts_key in ("assignment_signed_at", "closed_at", "fell_through_at", "funds_received_at"):
                if ts_key in db_fields:
                    db_fields[ts_key] = _dt_or_error(db_fields[ts_key], ts_key).isoformat() if db_fields[ts_key] else None
            contract_dt = _dt_or_error(lead.get("contract_signed_at"), "contract_signed_at") if lead.get("contract_signed_at") else None
            target_date = db_fields.get("closing_target_date", existing.get("closing_target_date") if existing else None)
            if target_date:
                try:
                    date.fromisoformat(str(target_date)[:10])
                except ValueError as exc:
                    raise DealValidationError("closing_target_date must be a valid YYYY-MM-DD date.") from exc
                if len(str(target_date)) != 10:
                    raise DealValidationError("closing_target_date must be a YYYY-MM-DD date.")

            def _future_check(dt: Optional[datetime], name: str) -> None:
                if dt is not None and dt > now_dt + timedelta_seconds_tolerance():
                    raise DealValidationError(f"{name} cannot be in the future.")

            def timedelta_seconds_tolerance():
                from datetime import timedelta
                return timedelta(seconds=30)

            # Capture existing values.
            existing_signed_at = existing.get("assignment_signed_at") if existing else None
            existing_closed_at = existing.get("closed_at") if existing else None
            existing_fell_at = existing.get("fell_through_at") if existing else None
            existing_signed_dt = _parse_dt(existing_signed_at)
            existing_closed_dt = _parse_dt(existing_closed_at)
            existing_fell_dt = _parse_dt(existing_fell_at)

            requested_stage = db_fields.get("stage")
            if existing is None and not requested_stage:
                requested_stage = "buyer_interest"
                db_fields["stage"] = "buyer_interest"
            new_stage = requested_stage if requested_stage is not None else old_stage
            if new_stage and new_stage not in STORED_DEAL_STAGES:
                raise DealValidationError("Unknown deal stage.")

            stage_changed = existing is None or (new_stage != old_stage)
            terminal_existing = old_stage in TERMINAL_STAGES
            backward_or_reopen = bool(
                existing
                and (
                    (old_stage in TERMINAL_STAGES and new_stage != old_stage)
                    or (
                        old_stage in ACTIVE_STAGES
                        and new_stage in ACTIVE_STAGES
                        and (
                            new_stage != old_stage
                            and _stage_order(new_type).get(new_stage, 99) < _stage_order(new_type).get(old_stage, 99)
                        )
                    )
                )
            )

            # Explicit correction/reopen requirements.
            if backward_or_reopen:
                if not perms.can_correct:
                    raise DealForbiddenError("Only a manager or administrator may correct or reopen a deal milestone.")
                if not fields.get("correction_reason"):
                    raise DealValidationError("correction_reason is required to correct or reopen a deal milestone.")
            if existing and old_stage in TERMINAL_STAGES and "closed_at" in db_fields and old_stage == "closed":
                if _parse_dt(db_fields.get("closed_at")) != existing_closed_dt:
                    if not perms.can_correct or not fields.get("correction_reason"):
                        raise DealValidationError("Changing a closed deal date requires correction permission and a correction reason.")
            if existing and old_stage == "closed" and "closed_at" in db_fields and not db_fields.get("closed_at"):
                raise DealValidationError("A closed deal must retain its closing timestamp; reopen/correct the stage instead.")

            # ── Phase 5D granular authorization and lifecycle validation ───
            # General deal-write permission must not bypass disposition,
            # assignment-execution, closing, financial, buyer-selection, or
            # departmental-responsibility rules when Phase 5D is enabled.
            phase5d = bool(scope.get("phase5d"))
            if phase5d:
                correction_reason = (fields.get("correction_reason") or "").strip()

                # Financial fields require explicit financial capability when changed.
                for money_key in (
                    "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                    "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                    "actual_assignment_costs_cents",
                ):
                    if money_key not in db_fields:
                        continue
                    old_val = existing.get(money_key) if existing else None
                    new_val = db_fields[money_key]
                    changed = (new_val != old_val) if existing else (new_val not in (None, 0))
                    if changed and not perms.can_manage_financials:
                        raise DealForbiddenError(
                            "Financial permission is required to change deal financial fields."
                        )

                # Transaction structure changes require disposition/correction authority.
                if "transaction_type" in db_fields and new_type != old_type:
                    if existing and not (perms.can_manage_engagements or perms.can_correct):
                        raise DealForbiddenError(
                            "Changing the transaction structure requires disposition management or correction authority."
                        )
                    if existing is None and new_type != "assignment" and not (
                        perms.can_manage_engagements or perms.can_close or perms.can_correct
                    ):
                        raise DealForbiddenError(
                            "Selecting a non-assignment transaction structure requires disposition or closing authority."
                        )

                # Selected buyer changes require disposition/correction authority,
                # a current engagement, and cannot silently replace an executed buyer.
                buyer_provided = "assignment_buyer_id" in db_fields
                requested_buyer = db_fields.get("assignment_buyer_id") if buyer_provided else (
                    existing.get("assignment_buyer_id") if existing else None
                )
                buyer_changed = bool(
                    buyer_provided
                    and (
                        (existing is None and requested_buyer is not None)
                        or (existing is not None and requested_buyer != existing.get("assignment_buyer_id"))
                    )
                )
                if buyer_changed:
                    if existing and (
                        existing.get("assignment_signed_at")
                        or existing.get("assignment_execution_evidence_recorded_at")
                        or existing.get("assignment_execution_evidence_agreement_id")
                        or existing.get("closed_at")
                    ):
                        raise DealValidationError(
                            "The executed or closed selected buyer cannot be changed through the generic deal update; "
                            "use renewed marketing/reopening or the canonical assignment workflow."
                        )
                    if existing is None and requested_buyer:
                        raise DealValidationError(
                            "Create the deal through the buyer engagement workflow before selecting a buyer."
                        )
                    if not (perms.can_manage_engagements or (perms.can_correct and correction_reason)):
                        raise DealForbiddenError(
                            "Changing the selected buyer requires disposition management authority or an audited correction."
                        )
                    if existing and requested_buyer:
                        eng_row = await conn.fetchrow(
                            """
                            SELECT status FROM deal_buyer_engagements
                            WHERE deal_id = $1 AND buyer_id = $2 AND organization_id = $3
                            ORDER BY updated_at DESC LIMIT 1
                            """,
                            existing["id"], requested_buyer, organization_id,
                        )
                        if not eng_row or eng_row.get("status") in TERMINAL_ENGAGEMENT_STATUSES:
                            raise DealValidationError(
                                "Changing the selected buyer requires a current buyer engagement for that buyer on this deal."
                            )

                # Departmental responsibility changes must use the canonical
                # deal_workflow responsibility endpoints.
                if "closing_coordinator_operator_id" in db_fields:
                    old_coord = existing.get("closing_coordinator_operator_id") if existing else None
                    if db_fields.get("closing_coordinator_operator_id") != old_coord:
                        raise DealValidationError(
                            "Departmental responsibilities must be changed through the deal workflow responsibility assignment endpoints."
                        )

                # Stage progression protections.
                if existing is not None and stage_changed:
                    if new_stage == "assignment_signed":
                        raise DealValidationError(
                            "Assignment Signed requires verified assignment execution evidence recorded through the canonical assignment workflow."
                        )
                    if new_stage in ("pending_closing", "closed"):
                        if not perms.can_close:
                            raise DealForbiddenError(
                                "Closing progression requires explicit closing permission."
                            )
                        if new_type in ASSIGNMENT_TYPES and not (
                            existing.get("assignment_execution_evidence_recorded_at")
                            and existing.get("assignment_execution_evidence_agreement_id")
                        ):
                            raise DealValidationError(
                                "Verified assignment execution evidence is required before closing progression."
                            )
                        if new_stage == "closed":
                            prerequisites = await closing_prerequisites(conn, existing)
                            if prerequisites["blockers"]:
                                raise DealValidationError(prerequisites["blockers"][0]["message"])
                    if new_stage == "fell_through":
                        if not (perms.can_close or perms.can_correct):
                            raise DealForbiddenError(
                                "Terminating the underlying acquisition contract (fell through) requires closing or correction authority; "
                                "use failed-assignment handling for failed buyer assignments."
                            )
                    if new_stage in ACTIVE_STAGES and not backward_or_reopen and new_stage != old_stage:
                        if new_stage in ("buyer_interest", "negotiating", "assignment_pending"):
                            if not perms.can_manage_engagements:
                                raise DealForbiddenError(
                                    "Advancing disposition stages requires disposition management authority."
                                )
                elif existing is None:
                    if new_stage == "assignment_signed":
                        raise DealValidationError(
                            "Assignment Signed requires verified assignment execution evidence recorded through the canonical assignment workflow."
                        )
                    if new_stage in ("pending_closing", "closed") and not perms.can_close:
                        raise DealForbiddenError("Closing progression requires explicit closing permission.")
                    if new_stage == "closed":
                        raise DealValidationError(
                            "Closing responsibility must be accepted/authorized for Transaction Coordination "
                            "or an audited authorized exception must be recorded before closing completion."
                        )
                    if new_stage == "fell_through" and not (perms.can_close or perms.can_correct):
                        raise DealForbiddenError(
                            "Terminating the underlying acquisition contract requires closing or correction authority."
                        )
                    if new_stage in ("negotiating", "assignment_pending") and not perms.can_manage_engagements:
                        raise DealForbiddenError(
                            "Creating a deal in disposition stages requires disposition management authority."
                        )

                # Assignment Signed timestamps cannot be fabricated or erased
                # without canonical evidence and an audited correction.
                if "assignment_signed_at" in db_fields:
                    old_signed = existing.get("assignment_signed_at") if existing else None
                    new_signed = db_fields.get("assignment_signed_at")
                    if new_signed != old_signed:
                        if not (perms.can_correct and correction_reason):
                            raise DealForbiddenError(
                                "Changing assignment execution timestamps requires an authorized audited correction."
                            )
                        if new_signed is not None and not (
                            existing
                            and existing.get("assignment_execution_evidence_recorded_at")
                            and existing.get("assignment_execution_evidence_agreement_id")
                        ):
                            raise DealValidationError(
                                "Assignment execution timestamps require canonical verified assignment execution evidence."
                            )

                # Keep execution evidence coherent when an audited correction
                # moves a deal back before assignment execution or changes structure.
                if existing is not None:
                    clearing_signed = bool(
                        ("assignment_signed_at" in db_fields and db_fields.get("assignment_signed_at") is None
                         and existing.get("assignment_signed_at"))
                        or (stage_changed and new_stage in ("buyer_interest", "negotiating", "assignment_pending"))
                        or (new_type != "assignment" and existing.get("transaction_type") == "assignment")
                    )
                    if clearing_signed:
                        for evidence_col in (
                            "assignment_execution_evidence_type",
                            "assignment_execution_evidence_document_id",
                            "assignment_execution_evidence_reference",
                            "assignment_execution_evidence_recorded_by_operator_id",
                            "assignment_execution_evidence_recorded_at",
                            "assignment_execution_evidence_agreement_id",
                            "assignment_execution_evidence_marketing_cycle_id",
                            "assignment_execution_evidence_buyer_id",
                        ):
                            db_fields[evidence_col] = None

            # Validate transaction-type/stage compatibility.
            if new_type not in ASSIGNMENT_TYPES and new_stage in ("assignment_pending", "assignment_signed"):
                raise DealValidationError(
                    "Assignment stages are only valid for assignment transactions; creative/non-assignment deals move directly to pending closing or closed."
                )
            # Determine timestamps after requested explicit values.
            signed_at = db_fields.get("assignment_signed_at", existing_signed_at)
            closed_at = db_fields.get("closed_at", existing_closed_at)
            fell_at = db_fields.get("fell_through_at", existing_fell_at)

            # Coherent terminal/reopen timestamp handling.
            if stage_changed and old_stage in TERMINAL_STAGES and new_stage not in TERMINAL_STAGES:
                # Audited reopening: clear terminal markers and any downstream
                # milestones that no longer apply. Historical evidence remains
                # in deal_events.
                db_fields["closed_at"] = None
                db_fields["fell_through_at"] = None
                db_fields["fell_through_reason"] = None
                closed_at = None
                fell_at = None
                target_idx = _stage_order(new_type).get(new_stage, 99)
                signed_idx = _stage_order(new_type).get("assignment_signed", 99)
                if target_idx < signed_idx:
                    db_fields["assignment_signed_at"] = None
                    signed_at = None
            elif stage_changed:
                # Normal flow.
                if old_stage in TERMINAL_STAGES and new_stage in TERMINAL_STAGES:
                    pass
                if new_stage == "closed":
                    if closed_at is None:
                        closed_at = now
                        db_fields["closed_at"] = closed_at
                    if new_type in ASSIGNMENT_TYPES:
                        if signed_at is None:
                            raise DealValidationError("Sign the assignment agreement before completing closing.")
                        if not buyer_id:
                            raise DealValidationError("A buyer must be selected before assignment can be signed or closed.")
                    db_fields["fell_through_at"] = None
                    db_fields["fell_through_reason"] = None
                    fell_at = None
                elif new_stage == "fell_through":
                    if fell_at is None:
                        fell_at = now
                        db_fields["fell_through_at"] = fell_at
                    db_fields["closed_at"] = None
                    closed_at = None
                elif new_stage == "assignment_signed":
                    if signed_at is None:
                        signed_at = now
                        db_fields["assignment_signed_at"] = signed_at
                    if not buyer_id:
                        raise DealValidationError("Select the assignment buyer before signing the assignment agreement.")
                elif new_stage == "pending_closing":
                    if new_type in ASSIGNMENT_TYPES:
                        if signed_at is None:
                            raise DealValidationError("Sign the assignment agreement before moving to Pending Closing.")
                        if not buyer_id:
                            raise DealValidationError("Select the assignment buyer before moving to Pending Closing.")
                elif new_stage in ACTIVE_STAGES:
                    # Moving to pre-closing active stages must not carry terminal markers.
                    db_fields["closed_at"] = None
                    db_fields["fell_through_at"] = None
                    db_fields["fell_through_reason"] = None
                    closed_at = None
                    fell_at = None
                    order = _stage_order(new_type)
                    if order.get(new_stage, 99) < order.get("assignment_signed", 99):
                        # Coherence: cannot have assignment signed timestamp before
                        # actually reaching assignment signed.
                        if old_stage not in ("assignment_signed", "pending_closing", "closed") or backward_or_reopen:
                            db_fields["assignment_signed_at"] = None
                            signed_at = None
            elif existing is not None and new_stage == "closed":
                if closed_at is None:
                    raise DealValidationError("A closed deal requires a closing timestamp.")

            # Validate staleness/coherence: terminal stage timestamps.
            if new_stage in ACTIVE_STAGES:
                if closed_at is not None:
                    if new_stage in ("buyer_interest", "negotiating", "assignment_pending") or not (
                        old_stage in ("closed", "fell_through") and not backward_or_reopen
                    ):
                        # Active stages never carry a closing timestamp.
                        if not (old_stage in ("closed", "fell_through") and db_fields.get("closed_at", "keep")):
                            if "closed_at" in db_fields and db_fields["closed_at"] is not None:
                                raise DealValidationError("An active deal cannot have a closing timestamp.")
                if fell_at is not None and "fell_through_at" in db_fields and db_fields["fell_through_at"] is not None:
                    raise DealValidationError("An active deal cannot have a fell-through timestamp.")
                if new_type in ASSIGNMENT_TYPES and new_stage in ("buyer_interest", "negotiating", "assignment_pending"):
                    if signed_at is not None and not backward_or_reopen:
                        if "assignment_signed_at" in db_fields and db_fields["assignment_signed_at"] is not None:
                            raise DealValidationError("Only assignment_signed/pending_closing/closed/fell_through stages may carry assignment_signed_at.")
            if new_stage != "closed" and stage_changed and old_stage != "closed":
                db_fields["closed_at"] = None
                closed_at = None
            if new_stage != "fell_through" and stage_changed and old_stage != "fell_through":
                db_fields["fell_through_at"] = None
                db_fields["fell_through_reason"] = None
                fell_at = None
            if new_type in ASSIGNMENT_TYPES and new_stage == "fell_through":
                # A fell-through deal that never reached assignment must not
                # claim a signing timestamp.
                if signed_at is not None and old_stage in ("buyer_interest", "negotiating", "assignment_pending"):
                    if "assignment_signed_at" in db_fields and db_fields["assignment_signed_at"] is not None:
                        raise DealValidationError("assignment_signed_at cannot be set if assignment was never signed.")
            if new_type not in ASSIGNMENT_TYPES:
                if signed_at is not None:
                    if "assignment_signed_at" in db_fields and db_fields["assignment_signed_at"] is not None:
                        raise DealValidationError("Non-assignment transactions do not carry an assignment_signed_at milestone.")
                    # Existing legacy assignment timestamp on a converted type only
                    # allowed via audited correction.
                    if not perms.can_correct:
                        raise DealValidationError("Non-assignment transactions cannot carry assignment_signed_at.")

            # Validate chronology.
            signed_dt = _dt_or_error(signed_at, "assignment_signed_at")
            closed_dt = _dt_or_error(closed_at, "closed_at")
            fell_dt = _dt_or_error(fell_at, "fell_through_at")
            _future_check(signed_dt, "assignment_signed_at")
            _future_check(closed_dt, "closed_at")
            _future_check(fell_dt, "fell_through_at")
            if contract_dt:
                if signed_dt and signed_dt < contract_dt:
                    raise DealValidationError("assignment_signed_at cannot be earlier than the acquisition contract execution.")
                if closed_dt and closed_dt < contract_dt:
                    raise DealValidationError("closed_at cannot be earlier than the acquisition contract execution.")
                if fell_dt and fell_dt < contract_dt:
                    raise DealValidationError("fell_through_at cannot be earlier than the acquisition contract execution.")
            if new_type in ASSIGNMENT_TYPES and closed_dt and not signed_dt and new_stage == "closed":
                raise DealValidationError("Closing an assignment deal requires a valid assignment_signed_at.")
            if signed_dt and closed_dt and closed_dt < signed_dt:
                raise DealValidationError("closed_at cannot be earlier than assignment_signed_at.")
            if new_stage == "closed" and not closed_dt:
                raise DealValidationError("closed_at is required when a deal is closed.")
            if new_stage != "closed" and closed_at is not None and "closed_at" in db_fields and db_fields["closed_at"] is not None:
                raise DealValidationError("closed_at is only valid when the deal stage is closed.")
            if new_stage != "fell_through" and fell_at is not None and "fell_through_at" in db_fields and db_fields["fell_through_at"] is not None:
                raise DealValidationError("fell_through_at is only valid when the deal stage is fell_through.")

            # Selected buyer consistency.
            if buyer_id:
                eng_rows = await conn.fetch(
                    "SELECT id, buyer_id, status FROM deal_buyer_engagements WHERE deal_id = $1",
                    existing.get("id") if existing else None,
                ) if existing else []
                if new_stage in ("assignment_signed", "pending_closing", "closed") or new_type in ASSIGNMENT_TYPES:
                    if existing and eng_rows:
                        chosen = [e for e in eng_rows if e["buyer_id"] == buyer_id]
                        if not chosen:
                            raise DealValidationError("The selected assignment buyer has no engagement record on this deal.")
                        if any(e["status"] in TERMINAL_ENGAGEMENT_STATUSES for e in chosen) and new_stage in ("assignment_signed", "pending_closing", "closed"):
                            raise DealValidationError("The selected buyer's engagement is rejected/withdrawn/not selected and cannot be assigned this deal.")
                    elif new_type in ASSIGNMENT_TYPES and new_stage in ("assignment_signed", "pending_closing", "closed"):
                        raise DealValidationError("Record a buyer engagement for the selected buyer before signing or closing.")
            if existing and new_stage in ("assignment_signed", "pending_closing", "closed") and new_type in ASSIGNMENT_TYPES:
                if not buyer_id:
                    raise DealValidationError("A buyer must be selected before assignment can be signed or closed.")

            # Performer resolution: explicit performer, else employee actor,
            # else involved/closing-coordinator privileged actor; otherwise
            # recording-only (no fabricated contribution).
            performer_id: Optional[str] = fields.get("performed_by_operator_id")
            if performer_id:
                await _validate_operator(conn, organization_id, performer_id, "performed_by_operator_id")
                if not perms.is_admin and scope.get("actor_id") != performer_id:
                    # Employees may assign performer credit only to themselves
                    # or someone already involved in the deal; managers may
                    # assign any org employee.
                    if not perms.is_manager and performer_id not in (
                        set(context.get("contributor_ids") or [])
                        | {context.get("closing_coordinator_operator_id"), context.get("lead_owner_id"), context.get("lead_opportunity_owner_id")}
                    ):
                        raise DealValidationError("You may only record actual contributions for involved employees.")
            else:
                if perms.is_admin or perms.is_manager:
                    involved_set = set(context.get("contributor_ids") or []) | {
                        context.get("lead_owner_id"),
                        context.get("lead_opportunity_owner_id"),
                        existing.get("closing_coordinator_operator_id") if existing else None,
                        coordinator_id,
                    }
                    performer_id = actor_id if actor_id and actor_id in involved_set else None
                else:
                    performer_id = actor_id

            if existing and old_stage == "closed" and new_stage == "closed":
                changed_fin = any(k in db_fields for k in (
                    "actual_assignment_fee_cents", "actual_assignment_costs_cents",
                    "buyer_assignment_price_cents", "expected_assignment_fee_cents",
                ))
                changed_fallback = any(k in fields for k in ("financing_structure", "notes"))
                if changed_fin and not perms.can_manage_financials:
                    raise DealForbiddenError("Financial permission is required to update closed deal financials.")

            # ── Persist deal ────────────────────────────────────────────────
            old_values_snapshot = {
                k: (existing or {}).get(k)
                for k in (
                    "stage", "transaction_type", "assignment_buyer_id",
                    "buyer_assignment_price_cents", "expected_assignment_fee_cents",
                    "actual_assignment_fee_cents", "actual_assignment_costs_cents",
                    "assignment_signed_at", "closed_at", "fell_through_at",
                    "fell_through_reason", "closing_coordinator_operator_id",
                    "closing_target_date", "financing_structure", "notes",
                )
            }
            metadata: dict[str, Any] = {}
            for key in (
                "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                "actual_assignment_costs_cents", "assignment_signed_at", "closed_at",
                "fell_through_at", "closing_coordinator_operator_id",
                "closing_target_date", "financing_structure", "transaction_type",
            ):
                if key in db_fields:
                    metadata[key] = db_fields[key]
            if "stage" in db_fields:
                metadata["to_stage"] = new_stage

            if not existing:
                deal_id = str(uuid.uuid4())
                insert_cols = [
                    "id", "organization_id", "lead_id", "stage", "transaction_type",
                    "created_by_operator_id", "updated_by_operator_id",
                    "created_at", "updated_at",
                ]
                insert_vals: list[Any] = [
                    deal_id, organization_id, lead_id, new_stage or "buyer_interest",
                    new_type, actor_id, actor_id, now, now,
                ]
                for col, val in db_fields.items():
                    if col in ("stage", "transaction_type"):
                        continue
                    insert_cols.append(col)
                    insert_vals.append(val)
                placeholders = ", ".join(f"${i+1}" for i in range(len(insert_cols)))
                await conn.execute(
                    f"INSERT INTO deals ({', '.join(insert_cols)}) VALUES ({placeholders})",
                    *insert_vals,
                )
            else:
                deal_id = existing["id"]
                update_fields = dict(db_fields)
                update_fields["stage"] = new_stage
                update_fields["updated_by_operator_id"] = actor_id
                update_fields["updated_at"] = now
                # Ensure timestamps cleared/set coherently even when omitted.
                for ts_field in ("assignment_signed_at", "closed_at", "fell_through_at"):
                    if ts_field in db_fields:
                        continue
                    # Only set auto-generated timestamps when we computed them.
                    auto_val = {
                        "assignment_signed_at": signed_at,
                        "closed_at": closed_at,
                        "fell_through_at": fell_at,
                    }[ts_field]
                    if auto_val != old_values_snapshot.get(ts_field):
                        update_fields[ts_field] = auto_val
                if "fell_through_reason" not in update_fields and new_stage != "fell_through" and old_stage == "fell_through":
                    update_fields["fell_through_reason"] = None
                set_clauses = []
                params: list[Any] = []
                for i, (col, val) in enumerate(update_fields.items(), start=1):
                    set_clauses.append(f"{col} = ${i}")
                    params.append(val)
                params.append(deal_id)
                params.append(organization_id)
                await conn.execute(
                    f"UPDATE deals SET {', '.join(set_clauses)} WHERE id = ${len(params)-1} AND organization_id = ${len(params)}",
                    *params,
                )

            # ── Audit event(s) and performer contributions ────────────────
            transition_occurred = (
                closed_at if new_stage == "closed" and stage_changed
                else signed_at if new_stage == "assignment_signed" and stage_changed
                else fell_at if new_stage == "fell_through" and stage_changed
                else now
            )
            is_correction_event = backward_or_reopen or (
                existing and old_stage in TERMINAL_STAGES and (
                    ("closed_at" in db_fields and _parse_dt(db_fields.get("closed_at")) != existing_closed_dt)
                    or ("assignment_signed_at" in db_fields and _parse_dt(db_fields.get("assignment_signed_at")) != existing_signed_dt)
                )
            ) or bool(
                phase5d and existing
                and "assignment_signed_at" in db_fields
                and _parse_dt(db_fields.get("assignment_signed_at")) != existing_signed_dt
            )
            if not existing:
                event_type = "created"
            elif stage_changed:
                if is_correction_event:
                    event_type = "correction"
                else:
                    event_type = {
                        "assignment_signed": "assignment_signed",
                        "closed": "closed",
                        "fell_through": "fell_through",
                    }.get(new_stage or "", "stage_changed")
            elif is_correction_event:
                event_type = "correction"
            elif legacy_funds_present or "funds_received_cents" in db_fields or "funds_received_at" in db_fields:
                event_type = "funds_received"
            elif any(k in db_fields for k in (
                "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                "actual_assignment_costs_cents", "closing_coordinator_operator_id",
                "closing_target_date", "financing_structure", "notes", "fell_through_reason",
            )):
                event_type = "financial_updated" if any(
                    k in db_fields for k in (
                        "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                        "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                        "actual_assignment_costs_cents",
                    )
                ) else (
                    "closing_coordinator_assigned"
                    if "closing_coordinator_operator_id" in db_fields
                    and db_fields.get("closing_coordinator_operator_id")
                    != old_values_snapshot.get("closing_coordinator_operator_id")
                    and set(db_fields.keys()) <= {"closing_coordinator_operator_id", "closing_target_date"}
                    else "financial_updated"
                )
            else:
                event_type = None

            if event_type:
                event_metadata = dict(metadata)
                if event_type in ("correction", "financial_updated", "funds_received") or is_correction_event:
                    event_metadata["previous"] = old_values_snapshot
                    event_metadata["changed_fields"] = sorted(db_fields.keys())
                if legacy_funds_present:
                    event_metadata["legacy_funds_receipt_shortcut"] = True
                    event_metadata["funds_received_cents"] = legacy_funds_amount
                event_id = await _insert_deal_event(
                    conn,
                    organization_id=organization_id,
                    deal_id=deal_id,
                    lead_id=lead_id,
                    event_type=event_type,
                    from_stage=old_stage,
                    to_stage=new_stage,
                    actor_operator_id=actor_id,
                    performed_by_operator_id=performer_id,
                    buyer_id=buyer_id,
                    occurred_at=transition_occurred,
                    notes=db_fields.get("fell_through_reason") or fields.get("correction_reason"),
                    metadata=event_metadata,
                    correction_reason=fields.get("correction_reason") if is_correction_event else None,
                    evidence_reference=fields.get("evidence_reference"),
                )
                # Contribution is recorded only for actual milestone
                # achievements, not for corrections/reopening or ordinary edits.
                if existing is None and new_stage in ("assignment_signed", "closed", "fell_through"):
                    contrib_event_type = {
                        "assignment_signed": "assignment_signed",
                        "closed": "closed",
                        "fell_through": "fell_through",
                    }[new_stage]
                    await _record_deal_contributions(
                        conn,
                        organization_id=organization_id,
                        deal_id=deal_id,
                        lead_id=lead_id,
                        event_id=event_id,
                        event_type=contrib_event_type,
                        actor_operator_id=actor_id,
                        performed_by_operator_id=performer_id,
                        occurred_at=transition_occurred,
                        buyer_id=buyer_id,
                        metadata=event_metadata,
                    )
                elif stage_changed and not is_correction_event and new_stage in ("assignment_signed", "closed", "fell_through"):
                    # For closing, result credit belongs to assignment contributors;
                    # still record the performed closed milestone for creative
                    # deals and audit/evidence.
                    await _record_deal_contributions(
                        conn,
                        organization_id=organization_id,
                        deal_id=deal_id,
                        lead_id=lead_id,
                        event_id=event_id,
                        event_type=event_type,
                        actor_operator_id=actor_id,
                        performed_by_operator_id=performer_id,
                        occurred_at=transition_occurred,
                        buyer_id=buyer_id,
                        metadata=event_metadata,
                    )
                elif stage_changed and not is_correction_event and new_stage == "assignment_pending":
                    await _record_deal_contributions(
                        conn,
                        organization_id=organization_id,
                        deal_id=deal_id,
                        lead_id=lead_id,
                        event_id=event_id,
                        event_type="stage_changed",
                        actor_operator_id=actor_id,
                        performed_by_operator_id=performer_id,
                        occurred_at=transition_occurred,
                        buyer_id=buyer_id,
                        metadata=event_metadata,
                    )
                # Closing coordinator explicit-role contribution (timely based
                # on closing date vs target date; early/on-time both timely).
                if event_type == "closed" or (not stage_changed and new_stage == "closed" and event_type in ("financial_updated", "correction") and existing and old_stage == "closed" and "closed_at" in db_fields and _parse_dt(db_fields.get("closed_at")) != existing_closed_dt):
                    coordinator = coordinator_id
                    closing_responsibility_basis = None
                    if not coordinator and phase5d_enabled() and existing:
                        closing_state = await closing_responsibility_state(conn, existing)
                        if closing_state["accounted"] and closing_state["basis"] in (
                            "accepted_handoff", "authorized_assignment"
                        ):
                            coordinator = closing_state["responsibility"].get("operator_id")
                            closing_responsibility_basis = closing_state["basis"]
                    if coordinator:
                        target = target_date or (existing or {}).get("closing_target_date")
                        close_date = (closed_dt or now_dt).date().isoformat()
                        timely = None
                        if target:
                            try:
                                timely = date.fromisoformat(str(target)[:10]).isoformat() >= close_date
                            except ValueError:
                                timely = None
                        await record_contribution(
                            conn,
                            organization_id=organization_id,
                            entity_type="deal",
                            entity_id=deal_id,
                            lead_id=lead_id,
                            operator_id=coordinator,
                            contribution_type="closing_coordinated",
                            source_type="deal_event",
                            source_id=event_id,
                            occurred_at=closed_at or now,
                            attribution_basis="explicit_role",
                            metadata={
                                "closing_target_date": target,
                                "closed_at": closed_at or now,
                                "timely": timely,
                                "buyer_id": buyer_id,
                                "recorded_by_operator_id": actor_id,
                                "responsibility_basis": (
                                    closing_responsibility_basis
                                    if closing_responsibility_basis is not None
                                    else ("legacy_closing_coordinator" if coordinator_id else "explicit_coordinator")
                                ),
                            },
                        )
                # Selected buyer consistency: mark chosen engagement selected and
                # other selected ones not_selected when assigning/closing.
                if stage_changed and not is_correction_event and new_stage in ("assignment_signed", "pending_closing", "closed") and buyer_id and existing:
                    await conn.execute(
                        """
                        UPDATE deal_buyer_engagements
                        SET status = CASE WHEN buyer_id = $2 THEN 'selected' ELSE 'not_selected' END,
                            closed_at = CASE WHEN buyer_id = $2 THEN closed_at ELSE COALESCE(closed_at, $3) END,
                            updated_at = $3
                        WHERE deal_id = $1 AND status IN ('interested','negotiating','offer_made','selected')
                          AND buyer_id <> $2
                        """,
                        deal_id, buyer_id, now,
                    )
                    await conn.execute(
                        "UPDATE deal_buyer_engagements SET status='selected', closed_at=NULL, updated_at=$3 WHERE deal_id=$1 AND buyer_id=$2 AND status IN ('interested','negotiating','offer_made')",
                        deal_id, buyer_id, now,
                    )

            # Legacy single-receipt shortcut: only when no receipts exist.
            if legacy_funds_present:
                if legacy_funds_amount is None:
                    raise DealValidationError("funds_received cannot be cleared via deal update; manage individual receipts through the receipts endpoints.")
                if not legacy_funds_at:
                    raise DealValidationError("funds_received_at is required when recording funds on a deal update.")
                rec_count = await conn.fetchval(
                    "SELECT COUNT(*) FROM deal_receipts WHERE deal_id = $1", deal_id
                )
                if rec_count and int(rec_count) > 0:
                    raise DealValidationError(
                        "This deal already has recorded receipts. Use the receipt endpoints to add, correct, or void individual receipts."
                    )
                funds_dt = _dt_or_error(legacy_funds_at, "funds_received_at")
                _future_check(funds_dt, "funds_received_at")
                if contract_dt and funds_dt and funds_dt < contract_dt:
                    raise DealValidationError("funds_received_at cannot be earlier than acquisition contract execution.")
                receipt_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO deal_receipts (
                        id, organization_id, deal_id, lead_id, amount_cents,
                        received_at, evidence_note, recorded_by_operator_id,
                        status, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'active',$9,$9)
                    """,
                    receipt_id, organization_id, deal_id, lead_id,
                    int(legacy_funds_amount), funds_dt.isoformat(),
                    "Initial receipt recorded during deal update", performer_id or actor_id, now,
                )
                await _insert_deal_event(
                    conn,
                    organization_id=organization_id,
                    deal_id=deal_id,
                    lead_id=lead_id,
                    event_type="funds_received",
                    from_stage=new_stage,
                    to_stage=new_stage,
                    actor_operator_id=actor_id,
                    performed_by_operator_id=performer_id,
                    buyer_id=buyer_id,
                    occurred_at=funds_dt.isoformat(),
                    notes="Legacy single-receipt shortcut",
                    metadata={"receipt_id": receipt_id, "amount_cents": int(legacy_funds_amount)},
                )

        return await self.get_deal_by_lead(organization_id, lead_id, current_user=current_user)

    # ── Buyer lookup ───────────────────────────────────────────────────────
    async def list_buyer_options(
        self,
        organization_id: str,
        search: Optional[str] = None,
        *,
        current_user: Optional[dict] = None,
    ) -> list[dict[str, Any]]:
        scope = await resolve_deal_scope(self.db, current_user)
        if not scope.get("internal") and not scope["is_admin"] and not scope["has_buyer"]:
            raise DealForbiddenError("Buyer directory search requires buyer domain access.")
        params: list[Any] = [organization_id]
        clause = "AND (LOWER(full_name) LIKE LOWER($2) OR LOWER(COALESCE(email,'')) LIKE LOWER($2))"
        if search:
            params.append(f"%{search.strip()}%")
        else:
            clause = ""
        rows = await self.db.fetch(
            f"""
            SELECT id, full_name, email, phone, qualification_status,
                   purchasing_availability, relationship_status
            FROM buyers
            WHERE organization_id = $1 AND deleted_at IS NULL {clause}
            ORDER BY full_name NULLS LAST
            LIMIT 100
            """,
            *params,
        )
        return [dict(r) for r in rows]

    async def _require_deal_permissions(
        self,
        conn: Any,
        organization_id: str,
        lead_id: str,
        current_user: Optional[dict],
    ) -> tuple[dict[str, Any], Optional[dict[str, Any]], DealPermission]:
        scope = await resolve_deal_scope(conn, current_user)
        existing = await _fetch_deal_row(conn, organization_id, lead_id, for_update=True)
        context = await _deal_context(conn, organization_id, lead_id, existing)
        if not existing:
            lead = await conn.fetchrow(
                "SELECT assigned_representative_id, opportunity_owner_operator_id FROM leads WHERE id=$1 AND organization_id=$2",
                lead_id, organization_id,
            )
            if not lead:
                raise DealNotFoundError("Lead not found.")
            context["lead_owner_id"] = lead.get("assigned_representative_id")
            context["lead_opportunity_owner_id"] = lead.get("opportunity_owner_operator_id")
        perms = permissions_for_scope(scope, context)
        return context, existing, perms

    # ── Buyer engagements ──────────────────────────────────────────────────
    async def create_engagement(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        now = _now_iso()
        now_dt = datetime.now(timezone.utc)
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        async with transaction(self.db) as conn:
            lead = await _fetch_lead(conn, organization_id, lead_id, for_update=True)
            if not lead:
                raise DealNotFoundError("Lead not found.")
            existing = await _fetch_deal_row(conn, organization_id, lead_id, for_update=True)
            context, _, perms = await self._require_deal_permissions(conn, organization_id, lead_id, current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_manage_engagements:
                raise DealForbiddenError("Buyer engagement management requires buyer access and deal involvement.")
            _ensure_deal_visible_for_deleted_lead(
                lead.get("deleted_at"), perms, allow_correction=False
            )
            buyer = await _validate_buyer(conn, organization_id, fields["buyer_id"])
            status = fields.get("status") or "interested"
            if status not in ENGAGEMENT_STATUSES:
                raise DealValidationError("Unknown buyer engagement status.")
            executed = bool(existing and (existing.get("assignment_signed_at") or existing.get("closed_at")))
            if executed and status == "selected":
                raise DealValidationError(
                    "The assignment buyer on an executed or closed deal is locked. Use an authorized, audited deal correction/reopening to change it."
                )
            if fields.get("next_follow_up_at"):
                dt = _parse_dt(fields["next_follow_up_at"])
                if not dt:
                    raise DealValidationError("next_follow_up_at is not a valid timestamp.")
                fields["next_follow_up_at"] = dt.isoformat()
            if existing is None:
                if not (lead.get("contract_signed_at") or str(lead.get("kanban_stage") or "") in ("Under Contract", "Sent to Buyers")):
                    raise DealValidationError(
                        "Acquisition contract must be executed (or the lead sent to buyers) before buyer engagement can begin."
                    )
                deal_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO deals (
                        id, organization_id, lead_id, stage, transaction_type,
                        created_by_operator_id, updated_by_operator_id, created_at, updated_at
                    ) VALUES ($1,$2,$3,'buyer_interest','assignment',$4,$4,$5,$5)
                    """,
                    deal_id, organization_id, lead_id, actor_id, now,
                )
                await _insert_deal_event(
                    conn,
                    organization_id=organization_id, deal_id=deal_id, lead_id=lead_id,
                    event_type="created", from_stage=None, to_stage="buyer_interest",
                    actor_operator_id=actor_id, performed_by_operator_id=None,
                    buyer_id=None, occurred_at=now, notes="Deal tracking opened",
                )
            else:
                deal_id = existing["id"]
            engagement_id = str(uuid.uuid4())
            closed_at = now if status in TERMINAL_ENGAGEMENT_STATUSES else None
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    offer_amount_cents, channel, notes, next_follow_up_at,
                    created_by_operator_id, updated_by_operator_id, created_at,
                    updated_at, closed_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$11,$12,$12,$13)
                """,
                engagement_id, organization_id, deal_id, lead_id,
                buyer["id"], status, fields.get("offer_amount"),
                fields.get("channel") or "manual", fields.get("notes"),
                fields.get("next_follow_up_at"), actor_id,
                now, closed_at,
            )
            await _insert_deal_event(
                conn,
                organization_id=organization_id, deal_id=deal_id, lead_id=lead_id,
                event_type="buyer_engagement_created", from_stage=None, to_stage=None,
                actor_operator_id=actor_id, performed_by_operator_id=actor_id,
                buyer_id=buyer["id"], occurred_at=now, notes=fields.get("notes"),
                metadata={"engagement_id": engagement_id, "status": status, "offer_amount_cents": fields.get("offer_amount")},
            )
            await self._contribution_for_engagement(
                conn, organization_id=organization_id, deal_id=deal_id,
                lead_id=lead_id, engagement_id=engagement_id,
                actor_operator_id=actor_id, status=status,
                offer_amount_cents=fields.get("offer_amount"), occurred_at=now,
                buyer_id=buyer["id"],
            )
            if status == "selected":
                await conn.execute(
                    """
                    UPDATE deal_buyer_engagements SET status='not_selected', closed_at=COALESCE(closed_at,$2), updated_at=$2
                    WHERE deal_id=$1 AND id<>$3 AND status IN ('selected')
                    """,
                    deal_id, now, engagement_id,
                )
                await conn.execute(
                    "UPDATE deals SET assignment_buyer_id = $1, updated_by_operator_id = $2, updated_at = $3 WHERE id = $4 AND organization_id = $5",
                    buyer["id"], actor_id, now, deal_id, organization_id,
                )
        result = await self.get_deal_by_lead(organization_id, lead_id, current_user=current_user)
        eng_row = await self.db.fetchrow("SELECT * FROM deal_buyer_engagements WHERE id = $1", engagement_id)
        if eng_row:
            result["engagement"] = await self._engagement_public(
                dict(eng_row), perms=result.get("permissions")
            )
        return result

    async def update_engagement(
        self,
        organization_id: str,
        engagement_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        now = _now_iso()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        async with transaction(self.db) as conn:
            initial = await conn.fetchrow(
                "SELECT id, lead_id, deal_id FROM deal_buyer_engagements WHERE id = $1 AND organization_id = $2",
                engagement_id, organization_id,
            )
            if not initial:
                raise DealNotFoundError("Buyer engagement not found.")
            # Consistent lock order across deal/engagement mutations:
            # lead -> deal -> engagement (prevents create/select vs update deadlocks).
            lead_locked = await _fetch_lead(conn, organization_id, initial["lead_id"], for_update=True)
            deal_locked = await _fetch_deal_row(conn, organization_id, initial["lead_id"], for_update=True)
            row = await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                engagement_id, organization_id,
            )
            if not row:
                raise DealNotFoundError("Buyer engagement not found.")
            eng = dict(row)
            _, _, perms = await self._require_deal_permissions(conn, organization_id, eng["lead_id"], current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_manage_engagements:
                raise DealForbiddenError("Buyer engagement management requires buyer access and deal involvement.")
            _ensure_deal_visible_for_deleted_lead(
                (lead_locked or {}).get("deleted_at"),
                perms,
                allow_correction=False,
            )
            new_status = fields.get("status", eng.get("status"))
            if new_status and new_status not in ENGAGEMENT_STATUSES:
                raise DealValidationError("Unknown buyer engagement status.")
            executed = bool(deal_locked and (deal_locked.get("assignment_signed_at") or deal_locked.get("closed_at")))
            if executed and deal_locked:
                assigned_buyer = deal_locked.get("assignment_buyer_id")
                if new_status == "selected" and eng["buyer_id"] != assigned_buyer:
                    raise DealValidationError(
                        "Cannot select another buyer after the assignment is executed or the deal is closed; use an audited correction/reopening."
                    )
                if eng["buyer_id"] == assigned_buyer and new_status != eng.get("status"):
                    raise DealValidationError(
                        "The authoritative assignment buyer's engagement is locked after assignment execution; rejection, withdrawal, or deselection requires reopening/correcting the deal."
                    )
            offer_amount = fields.get("offer_amount", eng.get("offer_amount_cents"))
            closed_at = eng.get("closed_at")
            if "status" in fields:
                if new_status in TERMINAL_ENGAGEMENT_STATUSES:
                    closed_at = closed_at or now
                else:
                    closed_at = None
            next_follow = fields.get("next_follow_up_at", eng.get("next_follow_up_at"))
            if next_follow:
                dt = _parse_dt(next_follow)
                if not dt:
                    raise DealValidationError("next_follow_up_at is not a valid timestamp.")
                next_follow = dt.isoformat()
            updates = {
                "status": new_status,
                "channel": fields.get("channel", eng.get("channel")),
                "offer_amount_cents": offer_amount,
                "notes": fields.get("notes", eng.get("notes")),
                "next_follow_up_at": next_follow,
                "closed_at": closed_at,
                "updated_by_operator_id": actor_id,
                "updated_at": now,
            }
            set_sql = ", ".join(f"{col} = ${i+1}" for i, col in enumerate(updates))
            params = list(updates.values()) + [engagement_id, organization_id]
            await conn.execute(
                f"UPDATE deal_buyer_engagements SET {set_sql} WHERE id = ${len(updates)+1} AND organization_id = ${len(updates)+2}",
                *params,
            )
            await _insert_deal_event(
                conn,
                organization_id=organization_id, deal_id=eng["deal_id"], lead_id=eng["lead_id"],
                event_type="buyer_engagement_updated", from_stage=None, to_stage=None,
                actor_operator_id=actor_id, performed_by_operator_id=actor_id,
                buyer_id=eng["buyer_id"], occurred_at=now, notes=fields.get("notes"),
                metadata={"engagement_id": engagement_id, "status": new_status, "offer_amount_cents": offer_amount},
            )
            await self._contribution_for_engagement(
                conn, organization_id=organization_id, deal_id=eng["deal_id"],
                lead_id=eng["lead_id"], engagement_id=engagement_id,
                actor_operator_id=actor_id, status=new_status,
                offer_amount_cents=offer_amount, occurred_at=now,
                buyer_id=eng["buyer_id"],
            )
            if new_status == "selected":
                await conn.execute(
                    """
                    UPDATE deal_buyer_engagements SET status='not_selected', closed_at=COALESCE(closed_at,$2), updated_at=$2
                    WHERE deal_id=$1 AND id<>$3 AND status='selected'
                    """,
                    eng["deal_id"], now, engagement_id,
                )
                await conn.execute(
                    "UPDATE deals SET assignment_buyer_id = $1, updated_by_operator_id=$2, updated_at=$3 WHERE id = $4 AND organization_id=$5",
                    eng["buyer_id"], actor_id, now, eng["deal_id"], organization_id,
                )
            # If the selected buyer engagement is withdrawn/rejected/not_selected
            # and deal already points at it, clear assignment buyer when not signed.
            if new_status in TERMINAL_ENGAGEMENT_STATUSES:
                deal_row = await conn.fetchrow(
                    "SELECT id, assignment_buyer_id, assignment_signed_at, closed_at FROM deals WHERE id=$1 FOR UPDATE",
                    eng["deal_id"],
                )
                if deal_row and deal_row.get("assignment_buyer_id") == eng["buyer_id"] and not deal_row.get("assignment_signed_at") and not deal_row.get("closed_at"):
                    await conn.execute(
                        "UPDATE deals SET assignment_buyer_id=NULL, updated_by_operator_id=$2, updated_at=$3 WHERE id=$1",
                        eng["deal_id"], actor_id, now,
                    )
        result = await self.get_deal_by_lead(organization_id, eng["lead_id"], current_user=current_user)
        eng_row = await self.db.fetchrow("SELECT * FROM deal_buyer_engagements WHERE id = $1", engagement_id)
        if eng_row:
            result["engagement"] = await self._engagement_public(
                dict(eng_row), perms=result.get("permissions")
            )
        return result

    # ── Verified email replies ─────────────────────────────────────────────
    async def record_email_reply(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        async with transaction(self.db) as conn:
            deal_row = await _fetch_deal_row(conn, organization_id, lead_id, for_update=True)
            if not deal_row:
                raise DealValidationError("Create or advance the deal before recording buyer email replies.")
            _, _, perms = await self._require_deal_permissions(conn, organization_id, lead_id, current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_manage_engagements:
                raise DealForbiddenError("Recording buyer email replies requires buyer access and deal involvement.")
            _ensure_deal_visible_for_deleted_lead(
                deal_row.get("lead_deleted_at"), perms, allow_correction=False
            )
            engagement = None
            if fields.get("engagement_id"):
                eng_row = await conn.fetchrow(
                    "SELECT * FROM deal_buyer_engagements WHERE id = $1 AND deal_id = $2 AND organization_id = $3",
                    fields["engagement_id"], deal_row["id"], organization_id,
                )
                if not eng_row:
                    raise DealValidationError("Buyer engagement was not found for this deal.")
                engagement = dict(eng_row)
            buyer_id = fields.get("buyer_id") or (engagement or {}).get("buyer_id")
            if buyer_id:
                await _validate_buyer(conn, organization_id, buyer_id)
            elif not engagement:
                raise DealValidationError("Select a buyer or buyer engagement for the email reply.")
            received_at = fields.get("received_at") or now
            dt = _parse_dt(received_at)
            if not dt:
                raise DealValidationError("received_at is not a valid timestamp.")
            if dt > now_dt:
                raise DealValidationError("received_at cannot be in the future.")
            reply_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO email_reply_events (
                    id, organization_id, deal_id, lead_id, buyer_id, engagement_id,
                    from_email, subject, received_at, recorded_by_operator_id,
                    evidence_note, created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
                """,
                reply_id, organization_id, deal_row["id"], lead_id, buyer_id,
                fields.get("engagement_id"), fields.get("from_email"),
                fields.get("subject"), dt.isoformat(), actor_id,
                fields.get("evidence_note"), now,
            )
            await _insert_deal_event(
                conn,
                organization_id=organization_id, deal_id=deal_row["id"], lead_id=lead_id,
                event_type="email_reply_recorded", from_stage=deal_row.get("stage"),
                to_stage=deal_row.get("stage"), actor_operator_id=actor_id,
                performed_by_operator_id=actor_id, buyer_id=buyer_id,
                occurred_at=dt.isoformat(), notes=fields.get("subject"),
                metadata={"reply_id": reply_id, "from_email": fields.get("from_email")},
                evidence_reference=fields.get("evidence_note"),
            )
            await record_contribution(
                conn,
                organization_id=organization_id,
                entity_type="deal",
                entity_id=deal_row["id"],
                lead_id=lead_id,
                operator_id=actor_id,
                contribution_type="email_reply_recorded",
                source_type="email_reply_event",
                source_id=reply_id,
                occurred_at=dt.isoformat(),
                attribution_basis="recorded",
                metadata={"buyer_id": buyer_id, "subject": fields.get("subject")},
            )
        return await self.get_deal_by_lead(organization_id, lead_id, current_user=current_user)

    # ── Receipts ledger ────────────────────────────────────────────────────
    async def create_receipt(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        idem_key = _clean_idem_key(fields.get("idempotency_key"))
        # Request hash uses caller-supplied values only (not server default now)
        # so identical retries compute the same hash.
        request_hash = _request_hash({
            "amount_cents": fields.get("amount"),
            "received_at": fields.get("received_at"),
            "evidence_note": fields.get("evidence_note"),
            "evidence_reference": fields.get("evidence_reference"),
            "performed_by_operator_id": fields.get("performed_by_operator_id"),
        })
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        replayed = False
        async with transaction(self.db) as conn:
            if idem_key:
                await _idempotency_lock(conn, organization_id, f"receipt-create:{lead_id}:{idem_key}")
            lead = await _fetch_lead(conn, organization_id, lead_id, for_update=True)
            deal = await _fetch_deal_row(conn, organization_id, lead_id, for_update=True)
            if not deal or not lead:
                raise DealValidationError("Create or advance the deal before recording receipts.")
            _, _, perms = await self._require_deal_permissions(conn, organization_id, lead_id, current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_manage_financials:
                raise DealForbiddenError("Financial permission is required to record receipts.")
            _ensure_deal_visible_for_deleted_lead(
                lead.get("deleted_at"), perms, allow_correction=False
            )
            if idem_key:
                existing_receipt = await conn.fetchrow(
                    """
                    SELECT id, request_hash FROM deal_receipts
                    WHERE organization_id = $1 AND lead_id = $2 AND idempotency_key = $3
                    """,
                    organization_id, lead_id, idem_key,
                )
                if existing_receipt:
                    if existing_receipt.get("request_hash") != request_hash:
                        raise DealValidationError(
                            "Idempotency key was already used with a conflicting receipt payload."
                        )
                    replayed = True
            if not replayed:
                amount = fields.get("amount")
                if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
                    raise DealValidationError("Receipt amount must be a positive monetary value.")
                received_at = fields.get("received_at") or now
                dt = _parse_dt(received_at)
                if not dt:
                    raise DealValidationError("received_at is not a valid timestamp.")
                if dt > now_dt:
                    raise DealValidationError("received_at cannot be in the future.")
                contract_dt = _parse_dt(lead.get("contract_signed_at")) if lead.get("contract_signed_at") else None
                if contract_dt and dt < contract_dt:
                    raise DealValidationError("received_at cannot be earlier than acquisition contract execution.")
                performer_id = fields.get("performed_by_operator_id") or actor_id
                if fields.get("performed_by_operator_id"):
                    await _validate_operator(conn, organization_id, fields["performed_by_operator_id"], "performed_by_operator_id")
                receipt_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO deal_receipts (
                        id, organization_id, deal_id, lead_id, amount_cents, received_at,
                        evidence_note, evidence_reference, recorded_by_operator_id,
                        status, created_at, updated_at, idempotency_key, request_hash
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'active',$10,$10,$11,$12)
                    """,
                    receipt_id, organization_id, deal["id"], lead_id, amount,
                    dt.isoformat(), fields.get("evidence_note"),
                    fields.get("evidence_reference"), actor_id, now, idem_key, request_hash,
                )
                await _insert_deal_event(
                    conn,
                    organization_id=organization_id, deal_id=deal["id"], lead_id=lead_id,
                    event_type="funds_received", from_stage=deal.get("stage"),
                    to_stage=deal.get("stage"), actor_operator_id=actor_id,
                    performed_by_operator_id=performer_id, buyer_id=deal.get("assignment_buyer_id"),
                    occurred_at=dt.isoformat(), notes=fields.get("evidence_note"),
                    metadata={"receipt_id": receipt_id, "amount_cents": amount},
                    evidence_reference=fields.get("evidence_reference"),
                    idempotency_key=(f"receipt-create-event:{receipt_id}" if idem_key else None),
                    request_hash=(request_hash if idem_key else None),
                )
        return await self.get_deal_by_lead(organization_id, lead_id, current_user=current_user)

    async def update_receipt(
        self,
        organization_id: str,
        receipt_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        idem_key = _clean_idem_key(fields.get("idempotency_key"))
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        replayed = False
        receipt_lead_id: Optional[str] = None
        async with transaction(self.db) as conn:
            initial = await conn.fetchrow(
                "SELECT id, lead_id FROM deal_receipts WHERE id = $1 AND organization_id = $2",
                receipt_id, organization_id,
            )
            if not initial:
                raise DealNotFoundError("Receipt not found.")
            receipt_lead_id = initial["lead_id"]
            if idem_key:
                await _idempotency_lock(conn, organization_id, f"receipt-update:{receipt_id}:{idem_key}")
            # Consistent lock order: lead -> deal -> receipt.
            lead = await _fetch_lead(conn, organization_id, receipt_lead_id, for_update=True)
            deal = await _fetch_deal_row(conn, organization_id, receipt_lead_id, for_update=True)
            receipt_row = await conn.fetchrow(
                "SELECT * FROM deal_receipts WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                receipt_id, organization_id,
            )
            if not receipt_row or not deal:
                raise DealNotFoundError("Receipt not found.")
            receipt = dict(receipt_row)
            _, _, perms = await self._require_deal_permissions(conn, organization_id, receipt_lead_id, current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_manage_financials:
                raise DealForbiddenError("Financial permission is required to correct receipts.")
            _ensure_deal_visible_for_deleted_lead(
                (lead or {}).get("deleted_at"), perms
            )
            if receipt.get("status") != "active":
                raise DealValidationError("Voided receipts cannot be edited.")
            reason = (fields.get("correction_reason") or "").strip()
            if len(reason) < 3:
                raise DealValidationError("correction_reason is required for receipt corrections.")
            new_amount = fields.get("amount", receipt.get("amount_cents"))
            if not isinstance(new_amount, int) or isinstance(new_amount, bool) or new_amount <= 0:
                raise DealValidationError("Receipt amount must be a positive monetary value.")
            new_received = fields.get("received_at", receipt.get("received_at"))
            dt = _parse_dt(new_received)
            if not dt:
                raise DealValidationError("received_at is not a valid timestamp.")
            if dt > now_dt:
                raise DealValidationError("received_at cannot be in the future.")
            contract_dt = _parse_dt(lead.get("contract_signed_at")) if lead and lead.get("contract_signed_at") else None
            if contract_dt and dt < contract_dt:
                raise DealValidationError("received_at cannot be earlier than acquisition contract execution.")
            new_evidence_note = fields.get("evidence_note") if "evidence_note" in fields else receipt.get("evidence_note")
            new_evidence_ref = fields.get("evidence_reference") if "evidence_reference" in fields else receipt.get("evidence_reference")
            effective = {
                "receipt_id": receipt_id,
                "amount_cents": new_amount,
                "received_at": dt.isoformat(),
                "evidence_note": new_evidence_note,
                "evidence_reference": new_evidence_ref,
                "correction_reason": reason,
            }
            request_hash = _request_hash(effective)
            event_key = f"receipt-update:{receipt_id}:{idem_key}" if idem_key else None
            if event_key:
                prior_event = await conn.fetchrow(
                    "SELECT id, request_hash FROM deal_events WHERE organization_id = $1 AND idempotency_key = $2",
                    organization_id, event_key,
                )
                if prior_event:
                    if prior_event.get("request_hash") != request_hash:
                        raise DealValidationError(
                            "Idempotency key was already used with a conflicting receipt correction payload."
                        )
                    replayed = True
            old_dt = _parse_dt(receipt.get("received_at"))
            unchanged = (
                new_amount == receipt.get("amount_cents")
                and old_dt is not None
                and dt == old_dt
                and new_evidence_note == receipt.get("evidence_note")
                and new_evidence_ref == receipt.get("evidence_reference")
            )
            if not replayed and not unchanged:
                await conn.execute(
                    """
                    UPDATE deal_receipts
                    SET amount_cents=$2, received_at=$3, evidence_note=$4,
                        evidence_reference=$5, updated_at=$6
                    WHERE id=$1 AND organization_id=$7
                    """,
                    receipt_id, new_amount, dt.isoformat(), new_evidence_note,
                    new_evidence_ref, now, organization_id,
                )
                await _insert_deal_event(
                    conn,
                    organization_id=organization_id, deal_id=deal["id"], lead_id=receipt_lead_id,
                    event_type="correction", from_stage=deal.get("stage"), to_stage=deal.get("stage"),
                    actor_operator_id=actor_id, performed_by_operator_id=None,
                    buyer_id=deal.get("assignment_buyer_id"), occurred_at=now,
                    notes=reason,
                    metadata={
                        "receipt_id": receipt_id,
                        "previous": {
                            "amount_cents": receipt.get("amount_cents"),
                            "received_at": receipt.get("received_at"),
                            "evidence_note": receipt.get("evidence_note"),
                            "evidence_reference": receipt.get("evidence_reference"),
                        },
                        "new": {
                            "amount_cents": new_amount,
                            "received_at": dt.isoformat(),
                            "evidence_note": new_evidence_note,
                            "evidence_reference": new_evidence_ref,
                        },
                    },
                    correction_reason=reason,
                    evidence_reference=new_evidence_ref,
                    idempotency_key=event_key,
                    request_hash=(request_hash if event_key else None),
                )
        assert receipt_lead_id is not None
        return await self.get_deal_by_lead(organization_id, receipt_lead_id, current_user=current_user)

    async def void_receipt(
        self,
        organization_id: str,
        receipt_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
        *,
        current_user: Optional[dict] = None,
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        idem_key = _clean_idem_key(fields.get("idempotency_key"))
        now = _now_iso()
        scope = await resolve_deal_scope(self.db, current_user)
        actor_id = actor_operator_id or scope.get("actor_id")
        replayed = False
        receipt_lead_id: Optional[str] = None
        async with transaction(self.db) as conn:
            initial = await conn.fetchrow(
                "SELECT id, lead_id FROM deal_receipts WHERE id = $1 AND organization_id = $2",
                receipt_id, organization_id,
            )
            if not initial:
                raise DealNotFoundError("Receipt not found.")
            receipt_lead_id = initial["lead_id"]
            if idem_key:
                await _idempotency_lock(conn, organization_id, f"receipt-void:{receipt_id}:{idem_key}")
            # Consistent lock order: lead -> deal -> receipt.
            lead_locked = await _fetch_lead(conn, organization_id, receipt_lead_id, for_update=True)
            deal = await _fetch_deal_row(conn, organization_id, receipt_lead_id, for_update=True)
            receipt_row = await conn.fetchrow(
                "SELECT * FROM deal_receipts WHERE id = $1 AND organization_id = $2 FOR UPDATE",
                receipt_id, organization_id,
            )
            if not receipt_row or not deal:
                raise DealNotFoundError("Receipt not found.")
            receipt = dict(receipt_row)
            _, _, perms = await self._require_deal_permissions(conn, organization_id, receipt_lead_id, current_user)
            if not perms.can_read:
                raise DealForbiddenError("You do not have access to this deal.")
            if not perms.can_correct:
                raise DealForbiddenError("Only a manager or administrator may void a recorded receipt.")
            _ensure_deal_visible_for_deleted_lead(
                (lead_locked or {}).get("deleted_at"), perms
            )
            reason = (fields.get("correction_reason") or "").strip()
            if len(reason) < 3:
                raise DealValidationError("correction_reason is required to void a receipt.")
            effective = {
                "receipt_id": receipt_id,
                "voided": True,
                "correction_reason": reason,
            }
            request_hash = _request_hash(effective)
            event_key = f"receipt-void:{receipt_id}:{idem_key}" if idem_key else None
            if event_key:
                prior_event = await conn.fetchrow(
                    "SELECT id, request_hash FROM deal_events WHERE organization_id = $1 AND idempotency_key = $2",
                    organization_id, event_key,
                )
                if prior_event:
                    if prior_event.get("request_hash") != request_hash:
                        raise DealValidationError(
                            "Idempotency key was already used with a conflicting receipt void payload."
                        )
                    replayed = True
            if not replayed and receipt.get("status") == "active":
                await conn.execute(
                    """
                    UPDATE deal_receipts
                    SET status='voided', voided_at=$2, voided_by_operator_id=$3,
                        void_reason=$4, updated_at=$2
                    WHERE id=$1 AND organization_id=$5
                    """,
                    receipt_id, now, actor_id, reason, organization_id,
                )
                await _insert_deal_event(
                    conn,
                    organization_id=organization_id, deal_id=deal["id"], lead_id=receipt_lead_id,
                    event_type="correction", from_stage=deal.get("stage"), to_stage=deal.get("stage"),
                    actor_operator_id=actor_id, performed_by_operator_id=None,
                    buyer_id=deal.get("assignment_buyer_id"), occurred_at=now, notes=reason,
                    metadata={
                        "receipt_id": receipt_id,
                        "voided": True,
                        "previous": {
                            "amount_cents": receipt.get("amount_cents"),
                            "received_at": receipt.get("received_at"),
                            "status": receipt.get("status"),
                        },
                    },
                    correction_reason=reason,
                    idempotency_key=event_key,
                    request_hash=(request_hash if event_key else None),
                )
        assert receipt_lead_id is not None
        return await self.get_deal_by_lead(organization_id, receipt_lead_id, current_user=current_user)


def _stage_order(transaction_type: str) -> dict[str, int]:
    return STAGE_ORDER_ASSIGNMENT if transaction_type in ASSIGNMENT_TYPES else STAGE_ORDER_NON_ASSIGNMENT
