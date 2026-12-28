"""
backend/deals/service.py

Phase 4D practical deal lifecycle and buyer engagement workflow.

Keeps acquisition contract execution (leads.contract_signed_at / offer_price),
assignment signing, closing and funds receipt separate. Money is stored in
integer cents and exposed on the wire as dollar floats; unknown financial
values stay NULL and are never coerced to zero. Contributions are appended to
the evidence ledger for actual actions and never inferred from ownership.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from typing import Any, Optional
import uuid

from core.contributions import record_contribution
from core.db import transaction
from core.money import cents_to_dollars
from deals.constants import (
    DEAL_STAGE_LABELS,
    DEAL_STAGES,
    ENGAGEMENT_STATUSES,
    ENGAGEMENT_STATUS_LABELS,
    STORED_DEAL_STAGES,
    TERMINAL_ENGAGEMENT_STATUSES,
)


class DealNotFoundError(Exception):
    pass


class DealValidationError(Exception):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _money_out(cents: Any) -> Optional[float]:
    if cents is None:
        return None
    return cents_to_dollars(int(cents))


def _deal_financials(row: dict[str, Any]) -> dict[str, Any]:
    lead_offer = row.get("lead_offer_price_cents")
    acq_price_cents = (
        row.get("acquisition_purchase_price_cents")
        if row.get("acquisition_purchase_price_cents") is not None
        else lead_offer
    )
    actual_fee = row.get("actual_assignment_fee_cents")
    funds_received = row.get("funds_received_cents")
    costs = row.get("actual_assignment_costs_cents")
    outstanding = None
    if actual_fee is not None and funds_received is not None:
        outstanding = max(0, int(actual_fee) - int(funds_received))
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
        "funds_received_cents": funds_received,
        "funds_received": _money_out(funds_received),
        "funds_received_at": row.get("funds_received_at"),
        "outstanding_receivables_cents": outstanding,
        "outstanding_receivables": _money_out(outstanding),
        "deal_gross_profit_cents": gross_profit,
        "deal_gross_profit": _money_out(gross_profit),
    }


def _deal_public(row: dict[str, Any]) -> dict[str, Any]:
    stage = row.get("stage") or "not_started"
    out = {
        "deal_id": row.get("deal_id") or row.get("id"),
        "lead_id": row.get("lead_id"),
        "organization_id": row.get("organization_id"),
        "deal_exists": bool(row.get("deal_id")),
        "stage": stage,
        "stage_label": DEAL_STAGE_LABELS.get(stage, stage),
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
        "created_at": row.get("deal_created_at"),
        "updated_at": row.get("deal_updated_at"),
    }
    out.update(_deal_financials(row))
    return out


async def _fetch_lead(conn: Any, organization_id: str, lead_id: str) -> Optional[dict[str, Any]]:
    row = await conn.fetchrow(
        """
        SELECT id, organization_id, address, owner_name, city, state,
               kanban_stage, offer_price, contract_signed_at,
               assigned_representative_id, created_at, deleted_at
        FROM leads
        WHERE id = $1 AND organization_id = $2
        """,
        lead_id, organization_id,
    )
    return dict(row) if row else None


async def _fetch_deal_row(conn: Any, organization_id: str, lead_id: str) -> Optional[dict[str, Any]]:
    row = await conn.fetchrow(
        """
        SELECT d.*, l.address AS lead_address, l.owner_name AS lead_owner_name,
               l.city AS lead_city, l.state AS lead_state,
               l.kanban_stage AS lead_kanban_stage,
               l.contract_signed_at AS contract_signed_at,
               l.offer_price AS lead_offer_price_cents,
               b.full_name AS assignment_buyer_name,
               TRIM(COALESCE(oc.first_name, '') || ' ' || COALESCE(oc.last_name, '')) AS closing_coordinator_name,
               d.created_at AS deal_created_at, d.updated_at AS deal_updated_at
        FROM deals d
        JOIN leads l ON l.id = d.lead_id
        LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
        LEFT JOIN operators oc ON oc.id = d.closing_coordinator_operator_id
        WHERE d.lead_id = $1 AND d.organization_id = $2
        """,
        lead_id, organization_id,
    )
    return dict(row) if row else None


async def _validate_operator(conn: Any, organization_id: str, operator_id: str, field: str = "operator") -> None:
    row = await conn.fetchrow(
        """
        SELECT id FROM operators
        WHERE id = $1 AND organization_id = $2 AND deleted_at IS NULL
        """,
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
    buyer_id: Optional[str],
    occurred_at: str,
    notes: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
) -> str:
    event_id = str(uuid.uuid4())
    now = _now_iso()
    await conn.execute(
        """
        INSERT INTO deal_events (
            id, organization_id, deal_id, lead_id, event_type, from_stage,
            to_stage, actor_operator_id, buyer_id, occurred_at, notes,
            metadata_json, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
        """,
        event_id, organization_id, deal_id, lead_id, event_type, from_stage,
        to_stage, actor_operator_id, buyer_id, occurred_at, notes,
        json.dumps(metadata or {}, sort_keys=True), now,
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
    occurred_at: str,
    buyer_id: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
) -> None:
    if not actor_operator_id:
        return
    mapping = {
        "assignment_signed": "assignment_secured",
        "closed": "deal_closed",
        "fell_through": "deal_fell_through",
        "stage_changed": None,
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
            operator_id=actor_operator_id,
            contribution_type=ctype,
            source_type="deal_event",
            source_id=event_id,
            occurred_at=occurred_at,
            attribution_basis="recorded",
            metadata={"buyer_id": buyer_id, **(metadata or {})},
        )


async def _ensure_deal(
    conn: Any,
    *,
    organization_id: str,
    lead_id: str,
    actor_operator_id: Optional[str],
) -> dict[str, Any]:
    existing = await _fetch_deal_row(conn, organization_id, lead_id)
    if existing:
        return existing
    lead = await _fetch_lead(conn, organization_id, lead_id)
    if not lead:
        raise DealNotFoundError("Lead not found.")
    eligible = bool(
        lead.get("contract_signed_at")
        or str(lead.get("kanban_stage") or "") in ("Under Contract", "Sent to Buyers")
    )
    if not eligible:
        raise DealValidationError(
            "Acquisition contract must be executed (or the lead sent to buyers) before deal tracking can begin."
        )
    deal_id = str(uuid.uuid4())
    now = _now_iso()
    await conn.execute(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, created_by_operator_id,
            updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,'buyer_interest',$4,$4,$5,$5)
        """,
        deal_id, organization_id, lead_id, actor_operator_id, now,
    )
    event_id = await _insert_deal_event(
        conn,
        organization_id=organization_id,
        deal_id=deal_id,
        lead_id=lead_id,
        event_type="created",
        from_stage=None,
        to_stage="buyer_interest",
        actor_operator_id=actor_operator_id,
        buyer_id=None,
        occurred_at=now,
        notes="Deal tracking opened",
    )
    row = await _fetch_deal_row(conn, organization_id, lead_id)
    assert row is not None
    return row


async def _engagement_public(conn: Any, row: dict[str, Any]) -> dict[str, Any]:
    buyer = await conn.fetchrow(
        "SELECT full_name, email, phone FROM buyers WHERE id = $1",
        row.get("buyer_id"),
    ) if row.get("buyer_id") else None
    status = row.get("status") or "interested"
    return {
        "id": row.get("id"),
        "deal_id": row.get("deal_id"),
        "lead_id": row.get("lead_id"),
        "buyer_id": row.get("buyer_id"),
        "buyer_name": buyer.get("full_name") if buyer else None,
        "buyer_email": buyer.get("email") if buyer else None,
        "buyer_phone": buyer.get("phone") if buyer else None,
        "status": status,
        "status_label": ENGAGEMENT_STATUS_LABELS.get(status, status),
        "channel": row.get("channel") or "manual",
        "offer_amount_cents": row.get("offer_amount_cents"),
        "offer_amount": _money_out(row.get("offer_amount_cents")),
        "notes": row.get("notes"),
        "next_follow_up_at": row.get("next_follow_up_at"),
        "created_by_operator_id": row.get("created_by_operator_id"),
        "updated_by_operator_id": row.get("updated_by_operator_id"),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
        "closed_at": row.get("closed_at"),
    }


async def _contribution_for_engagement(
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


class DealService:
    def __init__(self, db: Any):
        self.db = db

    # ── Listing and detail ─────────────────────────────────────────────────
    async def list_deals(
        self,
        organization_id: str,
        *,
        page: int = 1,
        per_page: int = 25,
        stage: Optional[str] = None,
    ) -> dict[str, Any]:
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
        base_where = """
            l.organization_id = $1
            AND l.deleted_at IS NULL
            AND (
                d.id IS NOT NULL
                OR l.contract_signed_at IS NOT NULL
                OR l.kanban_stage IN ('Under Contract', 'Sent to Buyers')
            )
        """
        total_row = await self.db.fetchrow(
            f"""
            SELECT COUNT(*) AS count
            FROM leads l
            LEFT JOIN deals d ON d.lead_id = l.id AND d.organization_id = l.organization_id
            WHERE {base_where}{stage_clause}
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
                   d.id AS deal_id, d.stage, d.assignment_buyer_id,
                   b.full_name AS assignment_buyer_name,
                   d.acquisition_purchase_price_cents,
                   d.buyer_assignment_price_cents, d.expected_assignment_fee_cents,
                   d.actual_assignment_fee_cents, d.actual_assignment_costs_cents,
                   d.funds_received_cents, d.funds_received_at,
                   d.assignment_signed_at, d.closed_at, d.fell_through_at,
                   d.fell_through_reason, d.closing_coordinator_operator_id,
                   TRIM(COALESCE(oc.first_name, '') || ' ' || COALESCE(oc.last_name, '')) AS closing_coordinator_name,
                   d.closing_target_date, d.financing_structure, d.notes,
                   d.created_by_operator_id, d.updated_by_operator_id,
                   d.created_at AS deal_created_at, d.updated_at AS deal_updated_at,
                   (SELECT COUNT(*) FROM deal_buyer_engagements e
                    WHERE e.deal_id = d.id) AS engagement_count
            FROM leads l
            LEFT JOIN deals d ON d.lead_id = l.id AND d.organization_id = l.organization_id
            LEFT JOIN buyers b ON b.id = d.assignment_buyer_id
            LEFT JOIN operators oc ON oc.id = d.closing_coordinator_operator_id
            WHERE {base_where}{stage_clause}
            ORDER BY
                CASE WHEN d.updated_at IS NOT NULL THEN d.updated_at ELSE l.contract_signed_at END DESC NULLS LAST,
                l.created_at DESC
            LIMIT ${len(params) + 1} OFFSET ${len(params) + 2}
            """,
            *params, per_page, offset,
        )
        items = []
        for raw in rows:
            r = dict(raw)
            item = _deal_public(r)
            item["engagement_count"] = int(r.get("engagement_count") or 0)
            items.append(item)
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": math.ceil(total / per_page) if per_page else 1,
        }

    async def get_deal_by_lead(self, organization_id: str, lead_id: str) -> dict[str, Any]:
        lead = await self.db.fetchrow(
            """
            SELECT id, organization_id, address, owner_name, city, state,
                   kanban_stage, offer_price, contract_signed_at,
                   assigned_representative_id, created_at
            FROM leads WHERE id = $1 AND organization_id = $2
            """,
            lead_id, organization_id,
        )
        if not lead:
            raise DealNotFoundError("Lead not found.")
        lead_dict = dict(lead)
        deal_row = await _fetch_deal_row(self.db, organization_id, lead_id)
        if deal_row:
            deal = _deal_public(deal_row)
        else:
            deal = _deal_public({
                "lead_id": lead_id,
                "organization_id": organization_id,
                "stage": "not_started",
                "lead_address": lead_dict.get("address"),
                "lead_owner_name": lead_dict.get("owner_name"),
                "lead_city": lead_dict.get("city"),
                "lead_state": lead_dict.get("state"),
                "lead_kanban_stage": lead_dict.get("kanban_stage"),
                "contract_signed_at": lead_dict.get("contract_signed_at"),
                "lead_offer_price_cents": lead_dict.get("offer_price"),
            })
        engagements = []
        email_replies = []
        events = []
        contributions = []
        if deal.get("deal_id"):
            eng_rows = await self.db.fetch(
                "SELECT * FROM deal_buyer_engagements WHERE deal_id = $1 ORDER BY updated_at DESC",
                deal["deal_id"],
            )
            for raw in eng_rows:
                engagements.append(await _engagement_public(self.db, dict(raw)))
            reply_rows = await self.db.fetch(
                "SELECT * FROM email_reply_events WHERE deal_id = $1 ORDER BY received_at DESC",
                deal["deal_id"],
            )
            email_replies = [dict(r) for r in reply_rows]
            event_rows = await self.db.fetch(
                """
                SELECT de.*, TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS actor_name
                FROM deal_events de
                LEFT JOIN operators op ON op.id = de.actor_operator_id
                WHERE de.deal_id = $1
                ORDER BY de.occurred_at DESC
                """,
                deal["deal_id"],
            )
            events = [dict(r) for r in event_rows]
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
            contributions = [dict(r) for r in contrib_rows]
        return {
            "lead": lead_dict,
            "deal": deal,
            "engagements": engagements,
            "email_replies": email_replies,
            "events": events,
            "contributions": contributions,
        }

    # ── Deal upsert / lifecycle ────────────────────────────────────────────
    async def upsert_deal(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True) if hasattr(payload, "model_dump") else dict(payload)
        now = _now_iso()
        async with transaction(self.db) as conn:
            lead = await _fetch_lead(conn, organization_id, lead_id)
            if not lead:
                raise DealNotFoundError("Lead not found.")
            existing = await _fetch_deal_row(conn, organization_id, lead_id)
            old_stage = existing.get("stage") if existing else None
            if not existing:
                eligible = bool(
                    lead.get("contract_signed_at")
                    or str(lead.get("kanban_stage") or "") in ("Under Contract", "Sent to Buyers")
                )
                if not eligible:
                    raise DealValidationError(
                        "Acquisition contract must be executed (or the lead sent to buyers) before deal tracking can begin."
                    )

            # Map public field names to DB columns.
            col_map = {
                "stage": "stage",
                "assignment_buyer_id": "assignment_buyer_id",
                "acquisition_purchase_price": "acquisition_purchase_price_cents",
                "buyer_assignment_price": "buyer_assignment_price_cents",
                "expected_assignment_fee": "expected_assignment_fee_cents",
                "actual_assignment_fee": "actual_assignment_fee_cents",
                "actual_assignment_costs": "actual_assignment_costs_cents",
                "funds_received": "funds_received_cents",
                "funds_received_at": "funds_received_at",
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

            # Validate ownership / role references.
            buyer_id = db_fields.get("assignment_buyer_id", existing.get("assignment_buyer_id") if existing else None)
            if "assignment_buyer_id" in db_fields and db_fields["assignment_buyer_id"] is not None:
                buyer_id = db_fields["assignment_buyer_id"]
                await _validate_buyer(conn, organization_id, buyer_id)
            if "closing_coordinator_operator_id" in db_fields and db_fields["closing_coordinator_operator_id"] is not None:
                await _validate_operator(
                    conn, organization_id, db_fields["closing_coordinator_operator_id"], "Closing coordinator"
                )

            new_stage = db_fields.get("stage", old_stage)
            if not existing and not new_stage:
                new_stage = "buyer_interest"
            if new_stage and new_stage not in STORED_DEAL_STAGES:
                raise DealValidationError("Unknown deal stage.")

            existing_signed_at = existing.get("assignment_signed_at") if existing else None
            existing_closed_at = existing.get("closed_at") if existing else None
            existing_fell_at = existing.get("fell_through_at") if existing else None
            signed_at = db_fields.get("assignment_signed_at", existing_signed_at)
            closed_at = db_fields.get("closed_at", existing_closed_at)
            fell_at = db_fields.get("fell_through_at", existing_fell_at)

            stage_changed = bool(existing and new_stage != old_stage) or (not existing and new_stage is not None)
            if new_stage in ("assignment_signed", "pending_closing", "closed"):
                if not buyer_id:
                    raise DealValidationError("A buyer must be selected before assignment can be signed or closed.")
            if stage_changed or not existing:
                if new_stage == "assignment_signed" and not signed_at:
                    signed_at = now
                    db_fields["assignment_signed_at"] = signed_at
                if new_stage == "pending_closing" and not signed_at:
                    raise DealValidationError("Sign the assignment agreement before moving to Pending Closing.")
                if new_stage == "closed":
                    if not signed_at:
                        raise DealValidationError("Sign the assignment agreement before completing closing.")
                    if not closed_at:
                        closed_at = now
                        db_fields["closed_at"] = closed_at
                if new_stage == "fell_through" and not fell_at:
                    fell_at = now
                    db_fields["fell_through_at"] = fell_at

            metadata: dict[str, Any] = {}
            for key in (
                "acquisition_purchase_price_cents", "buyer_assignment_price_cents",
                "expected_assignment_fee_cents", "actual_assignment_fee_cents",
                "actual_assignment_costs_cents", "funds_received_cents",
                "funds_received_at", "assignment_signed_at", "closed_at",
                "fell_through_at", "closing_coordinator_operator_id",
                "closing_target_date", "financing_structure",
            ):
                if key in db_fields:
                    metadata[key] = db_fields[key]
            if "stage" in db_fields:
                metadata["to_stage"] = new_stage

            deal_id = existing.get("id") if existing else str(uuid.uuid4())
            old_coordinator = existing.get("closing_coordinator_operator_id") if existing else None
            old_funds = existing.get("funds_received_cents") if existing else None
            old_finance_snapshot = {
                k: (existing or {}).get(k)
                for k in (
                    "buyer_assignment_price_cents", "expected_assignment_fee_cents",
                    "actual_assignment_fee_cents", "actual_assignment_costs_cents",
                    "funds_received_cents", "funds_received_at",
                )
            }

            if not existing:
                insert_cols = ["id", "organization_id", "lead_id", "stage", "created_by_operator_id", "updated_by_operator_id", "created_at", "updated_at"]
                insert_vals: list[Any] = [deal_id, organization_id, lead_id, new_stage or "buyer_interest", actor_operator_id, actor_operator_id, now, now]
                for col, val in db_fields.items():
                    if col in ("stage",):
                        continue
                    insert_cols.append(col)
                    insert_vals.append(val)
                placeholders = ", ".join(f"${i+1}" for i in range(len(insert_cols)))
                await conn.execute(
                    f"INSERT INTO deals ({', '.join(insert_cols)}) VALUES ({placeholders})",
                    *insert_vals,
                )
            else:
                update_fields = {k: v for k, v in db_fields.items() if k != "stage"}
                update_fields["stage"] = new_stage
                update_fields["updated_by_operator_id"] = actor_operator_id
                update_fields["updated_at"] = now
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

            # Deal history + contribution evidence.
            event_id = None
            if not existing:
                event_id = await _insert_deal_event(
                    conn,
                    organization_id=organization_id, deal_id=deal_id, lead_id=lead_id,
                    event_type="created", from_stage=None, to_stage=new_stage,
                    actor_operator_id=actor_operator_id, buyer_id=buyer_id,
                    occurred_at=now, notes=None, metadata=metadata,
                )
                if new_stage == "assignment_signed":
                    await _record_deal_contributions(
                        conn, organization_id=organization_id, deal_id=deal_id,
                        lead_id=lead_id, event_id=event_id, event_type="assignment_signed",
                        actor_operator_id=actor_operator_id,
                        occurred_at=signed_at or now, buyer_id=buyer_id, metadata=metadata,
                    )
                if new_stage == "closed":
                    await _record_deal_contributions(
                        conn, organization_id=organization_id, deal_id=deal_id,
                        lead_id=lead_id, event_id=event_id, event_type="closed",
                        actor_operator_id=actor_operator_id,
                        occurred_at=closed_at or now, buyer_id=buyer_id, metadata=metadata,
                    )
                    coordinator = db_fields.get("closing_coordinator_operator_id")
                    if coordinator:
                        target = db_fields.get("closing_target_date")
                        close_date = str(closed_at or now)[:10]
                        timely = str(target)[:10] <= close_date if target else None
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
                            },
                        )
                if new_stage == "fell_through":
                    await _record_deal_contributions(
                        conn, organization_id=organization_id, deal_id=deal_id,
                        lead_id=lead_id, event_id=event_id, event_type="fell_through",
                        actor_operator_id=actor_operator_id,
                        occurred_at=fell_at or now, buyer_id=buyer_id, metadata=metadata,
                    )
            else:
                if stage_changed or any(k in db_fields for k in ("buyer_assignment_price_cents", "expected_assignment_fee_cents", "actual_assignment_fee_cents", "actual_assignment_costs_cents", "funds_received_cents", "funds_received_at", "closing_coordinator_operator_id", "closing_target_date", "financing_structure", "notes", "fell_through_reason")):
                    if stage_changed:
                        event_type = {
                            "assignment_signed": "assignment_signed",
                            "closed": "closed",
                            "fell_through": "fell_through",
                        }.get(new_stage or "", "stage_changed")
                        occurred = (
                            closed_at if event_type == "closed"
                            else signed_at if event_type == "assignment_signed"
                            else fell_at if event_type == "fell_through"
                            else now
                        )
                    elif "funds_received_cents" in db_fields or "funds_received_at" in db_fields:
                        event_type = "funds_received"
                        occurred = db_fields.get("funds_received_at") or now
                    elif (
                        "closing_coordinator_operator_id" in db_fields
                        and db_fields.get("closing_coordinator_operator_id") != old_coordinator
                        and all(
                            k in ("closing_coordinator_operator_id", "closing_target_date")
                            for k in db_fields
                        )
                    ):
                        event_type = "closing_coordinator_assigned"
                        occurred = now
                    else:
                        event_type = "financial_updated"
                        occurred = now
                    event_id = await _insert_deal_event(
                        conn,
                        organization_id=organization_id, deal_id=deal_id, lead_id=lead_id,
                        event_type=event_type, from_stage=old_stage, to_stage=new_stage,
                        actor_operator_id=actor_operator_id, buyer_id=buyer_id,
                        occurred_at=occurred or now, notes=db_fields.get("fell_through_reason"),
                        metadata=metadata,
                    )
                    await _record_deal_contributions(
                        conn, organization_id=organization_id, deal_id=deal_id,
                        lead_id=lead_id, event_id=event_id, event_type=event_type,
                        actor_operator_id=actor_operator_id,
                        occurred_at=occurred or now, buyer_id=buyer_id, metadata=metadata,
                    )
                    # Closing coordinator explicit-role contribution at close
                    coordinator = db_fields.get("closing_coordinator_operator_id", old_coordinator)
                    if event_type == "closed" and coordinator:
                        target = db_fields.get("closing_target_date") or (existing or {}).get("closing_target_date")
                        close_date = str(closed_at or now)[:10]
                        timely = None
                        if target:
                            timely = str(target)[:10] <= close_date
                        for ctype, op_id, basis in (
                            ("closing_coordinated", coordinator, "explicit_role"),
                        ):
                            await record_contribution(
                                conn,
                                organization_id=organization_id,
                                entity_type="deal",
                                entity_id=deal_id,
                                lead_id=lead_id,
                                operator_id=op_id,
                                contribution_type=ctype,
                                source_type="deal_event",
                                source_id=event_id,
                                occurred_at=closed_at or now,
                                attribution_basis=basis,
                                metadata={
                                    "closing_target_date": target,
                                    "closed_at": closed_at or now,
                                    "timely": timely,
                                    "buyer_id": buyer_id,
                                },
                            )

        return await self.get_deal_by_lead(organization_id, lead_id)

    # ── Buyer engagements ──────────────────────────────────────────────────
    async def list_buyer_options(self, organization_id: str, search: Optional[str] = None) -> list[dict[str, Any]]:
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

    async def create_engagement(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        async with transaction(self.db) as conn:
            deal_row = await _ensure_deal(
                conn,
                organization_id=organization_id,
                lead_id=lead_id,
                actor_operator_id=actor_operator_id,
            )
            buyer = await _validate_buyer(conn, organization_id, fields["buyer_id"])
            status = fields.get("status") or "interested"
            if status not in ENGAGEMENT_STATUSES:
                raise DealValidationError("Unknown buyer engagement status.")
            engagement_id = str(uuid.uuid4())
            now = _now_iso()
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
                engagement_id, organization_id, deal_row["id"], lead_id,
                buyer["id"], status, fields.get("offer_amount"),
                fields.get("channel") or "manual", fields.get("notes"),
                fields.get("next_follow_up_at"), actor_operator_id,
                now, closed_at,
            )
            await _insert_deal_event(
                conn,
                organization_id=organization_id, deal_id=deal_row["id"], lead_id=lead_id,
                event_type="buyer_engagement_created", from_stage=deal_row.get("stage"),
                to_stage=deal_row.get("stage"), actor_operator_id=actor_operator_id,
                buyer_id=buyer["id"], occurred_at=now, notes=fields.get("notes"),
                metadata={"engagement_id": engagement_id, "status": status, "offer_amount_cents": fields.get("offer_amount")},
            )
            await _contribution_for_engagement(
                conn, organization_id=organization_id, deal_id=deal_row["id"],
                lead_id=lead_id, engagement_id=engagement_id,
                actor_operator_id=actor_operator_id, status=status,
                offer_amount_cents=fields.get("offer_amount"), occurred_at=now,
                buyer_id=buyer["id"],
            )
            if status == "selected" and not deal_row.get("assignment_buyer_id"):
                await conn.execute(
                    "UPDATE deals SET assignment_buyer_id = $1, updated_by_operator_id = $2, updated_at = $3 WHERE id = $4 AND organization_id = $5",
                    buyer["id"], actor_operator_id, now, deal_row["id"], organization_id,
                )
            eng_row = await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id = $1", engagement_id
            )
            public = await _engagement_public(conn, dict(eng_row))
        result = await self.get_deal_by_lead(organization_id, lead_id)
        result["engagement"] = public
        return result

    async def update_engagement(
        self,
        organization_id: str,
        engagement_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        now = _now_iso()
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id = $1 AND organization_id = $2",
                engagement_id, organization_id,
            )
            if not row:
                raise DealNotFoundError("Buyer engagement not found.")
            eng = dict(row)
            new_status = fields.get("status", eng.get("status"))
            if new_status and new_status not in ENGAGEMENT_STATUSES:
                raise DealValidationError("Unknown buyer engagement status.")
            offer_amount = fields.get("offer_amount", eng.get("offer_amount_cents"))
            closed_at = eng.get("closed_at")
            if "status" in fields:
                if new_status in TERMINAL_ENGAGEMENT_STATUSES:
                    closed_at = closed_at or now
                elif new_status not in TERMINAL_ENGAGEMENT_STATUSES:
                    closed_at = None
            updates = {
                "status": new_status,
                "channel": fields.get("channel", eng.get("channel")),
                "offer_amount_cents": offer_amount,
                "notes": fields.get("notes", eng.get("notes")),
                "next_follow_up_at": fields.get("next_follow_up_at", eng.get("next_follow_up_at")),
                "closed_at": closed_at,
                "updated_by_operator_id": actor_operator_id,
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
                actor_operator_id=actor_operator_id, buyer_id=eng["buyer_id"],
                occurred_at=now, notes=fields.get("notes"),
                metadata={"engagement_id": engagement_id, "status": new_status, "offer_amount_cents": offer_amount},
            )
            await _contribution_for_engagement(
                conn, organization_id=organization_id, deal_id=eng["deal_id"],
                lead_id=eng["lead_id"], engagement_id=engagement_id,
                actor_operator_id=actor_operator_id, status=new_status,
                offer_amount_cents=offer_amount, occurred_at=now,
                buyer_id=eng["buyer_id"],
            )
            if new_status == "selected":
                await conn.execute(
                    "UPDATE deals SET assignment_buyer_id = COALESCE(assignment_buyer_id, $1), updated_at = $2 WHERE id = $3",
                    eng["buyer_id"], now, eng["deal_id"],
                )
            eng_row = await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id = $1", engagement_id
            )
            public = await _engagement_public(conn, dict(eng_row))
        result = await self.get_deal_by_lead(organization_id, eng["lead_id"])
        result["engagement"] = public
        return result

    # ── Verified email reply logging ───────────────────────────────────────
    async def record_email_reply(
        self,
        organization_id: str,
        lead_id: str,
        payload: Any,
        actor_operator_id: Optional[str],
    ) -> dict[str, Any]:
        fields = payload.model_dump(exclude_unset=True)
        now = _now_iso()
        async with transaction(self.db) as conn:
            deal_row = await _fetch_deal_row(conn, organization_id, lead_id)
            if not deal_row:
                raise DealValidationError("Create or advance the deal before recording buyer email replies.")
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
            reply_id = str(uuid.uuid4())
            received_at = fields.get("received_at") or now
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
                fields.get("subject"), received_at, actor_operator_id,
                fields.get("evidence_note"), now,
            )
            event_id = await _insert_deal_event(
                conn,
                organization_id=organization_id, deal_id=deal_row["id"], lead_id=lead_id,
                event_type="email_reply_recorded", from_stage=deal_row.get("stage"),
                to_stage=deal_row.get("stage"), actor_operator_id=actor_operator_id,
                buyer_id=buyer_id, occurred_at=received_at,
                notes=fields.get("subject"),
                metadata={"reply_id": reply_id, "from_email": fields.get("from_email")},
            )
            await record_contribution(
                conn,
                organization_id=organization_id,
                entity_type="deal",
                entity_id=deal_row["id"],
                lead_id=lead_id,
                operator_id=actor_operator_id,
                contribution_type="email_reply_recorded",
                source_type="email_reply_event",
                source_id=reply_id,
                occurred_at=received_at,
                attribution_basis="recorded",
                metadata={"buyer_id": buyer_id, "subject": fields.get("subject")},
            )
        result = await self.get_deal_by_lead(organization_id, lead_id)
        result["email_reply"] = {
            "id": reply_id, "lead_id": lead_id, "buyer_id": buyer_id,
            "engagement_id": fields.get("engagement_id"),
            "from_email": fields.get("from_email"), "subject": fields.get("subject"),
            "received_at": received_at, "evidence_note": fields.get("evidence_note"),
        }
        return result
