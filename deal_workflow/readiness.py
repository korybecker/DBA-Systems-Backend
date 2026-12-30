"""
backend/deal_workflow/readiness.py

Pure readiness evaluation helpers for Phase 5D.2. Distinguishes:
1. Acquisition contract executed (verified contract evidence or signed date).
2. Ready for Dispositions (explicit release with verified evidence, economics,
   transaction structure, canonical deal/property identity).
3. Ready for buyer marketing (released + evidence + acquisition terms +
   disposition responsibility + buyer-facing readiness).

Used by the deal workflow service and by buyer-blast approval gates without
importing the service layer (avoids circular imports).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from deal_workflow.constants import (
    DEFAULT_READINESS_ITEMS,
    MARKETING_READY_BLOCKERS,
)

VALID_TRANSACTION_TYPES = {
    "assignment", "double_close", "sub_to", "creative_financing", "other",
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def valid_iso_timestamp(value: Any) -> bool:
    if not value or not isinstance(value, str) or not value.strip():
        return False
    try:
        datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def contract_evidence(deal: dict[str, Any]) -> dict[str, Any]:
    """Return the stored verified contract evidence snapshot."""
    evidence_type = deal.get("contract_execution_evidence_type")
    document_id = deal.get("contract_execution_evidence_document_id")
    reference = deal.get("contract_execution_evidence_reference")
    executed_at = deal.get("external_contract_executed_at")
    recorded = bool(
        evidence_type in ("documenso", "external")
        and valid_iso_timestamp(executed_at)
        and (document_id or reference)
        and (evidence_type != "documenso" or document_id)
    )
    return {
        "recorded": recorded,
        "evidence_type": evidence_type,
        "document_id": document_id,
        "reference": reference,
        "executed_at": executed_at,
        "recorded_by_operator_id": deal.get("contract_evidence_recorded_by_operator_id"),
        "recorded_at": deal.get("contract_evidence_recorded_at"),
    }


def contract_executed(deal: dict[str, Any]) -> bool:
    return bool(contract_evidence(deal)["recorded"] or deal.get("contract_signed_at"))


def effective_acquisition_price_cents(deal: dict[str, Any]) -> Optional[int]:
    for key in ("acquisition_purchase_price_cents", "lead_offer_price_cents"):
        value = deal.get(key)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                continue
    return None


def has_acquisition_terms(deal: dict[str, Any]) -> bool:
    price = effective_acquisition_price_cents(deal)
    tx = deal.get("transaction_type")
    return bool(price is not None and price > 0 and tx in VALID_TRANSACTION_TYPES)


def release_blockers(deal: dict[str, Any]) -> list[dict[str, str]]:
    """Hard blockers preventing explicit release to Dispositions.

    Incomplete nonessential readiness checklist items are warnings, not hard
    blockers. Missing executed-contract evidence or economics are hard blocks.
    """
    blockers: list[dict[str, str]] = []
    if not (deal.get("id") and deal.get("lead_id") and deal.get("organization_id")):
        blockers.append({
            "code": "missing_deal_identity",
            "message": "Canonical deal and property identity is incomplete.",
        })
    elif not (deal.get("lead_address") or "").strip():
        blockers.append({
            "code": "missing_property_identity",
            "message": "Canonical property address/identity is missing.",
        })
    evidence = contract_evidence(deal)
    if not evidence["recorded"]:
        blockers.append({
            "code": "missing_contract_evidence",
            "message": "Verified executed acquisition contract evidence is required before release to Dispositions.",
        })
    price = effective_acquisition_price_cents(deal)
    if price is None or price <= 0:
        blockers.append({
            "code": "missing_acquisition_price",
            "message": "Recorded acquisition price is required before release to Dispositions.",
        })
    tx = deal.get("transaction_type")
    if tx not in VALID_TRANSACTION_TYPES:
        blockers.append({
            "code": "missing_transaction_structure",
            "message": "Recorded transaction structure is required before release to Dispositions.",
        })
    return blockers


def build_checklist(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_key: dict[str, dict[str, Any]] = {}
    for row in rows:
        item = dict(row)
        by_key[item["item_key"]] = {
            "item_key": item["item_key"],
            "label": item.get("label"),
            "status": item.get("status") or "incomplete",
            "notes": item.get("notes"),
            "updated_by_operator_id": item.get("updated_by_operator_id"),
            "updated_at": item.get("updated_at"),
        }
    ordered: list[dict[str, Any]] = []
    for default in DEFAULT_READINESS_ITEMS:
        key = default["item_key"]
        item = by_key.pop(key, None)
        if item is None:
            item = {
                "item_key": key,
                "label": default["label"],
                "status": "incomplete",
                "notes": None,
                "updated_by_operator_id": None,
                "updated_at": None,
            }
        elif not item.get("label"):
            item["label"] = default["label"]
        item["is_default"] = True
        item["actionable"] = item["status"] == "incomplete"
        ordered.append(item)
    for key in sorted(by_key):
        item = by_key[key]
        item["is_default"] = False
        item["actionable"] = item["status"] == "incomplete"
        ordered.append(item)
    return ordered


def marketing_readiness_blockers(
    deal: Optional[dict[str, Any]],
    *,
    has_disposition_responsibility: bool,
    has_buyer_price: bool = True,
    has_recipients: bool = True,
    has_valid_documents: bool = True,
) -> list[dict[str, str]]:
    blockers: list[dict[str, str]] = []
    if not deal:
        blockers.append({
            "code": "not_released",
            "message": MARKETING_READY_BLOCKERS["not_released"],
        })
        return blockers
    if not (deal.get("id") and deal.get("lead_id") and deal.get("organization_id")):
        blockers.append({
            "code": "missing_deal_identity",
            "message": "Canonical deal and property identity is incomplete.",
        })
    if not deal.get("ready_for_dispositions_at"):
        blockers.append({
            "code": "not_released",
            "message": MARKETING_READY_BLOCKERS["not_released"],
        })
    if not contract_evidence(deal)["recorded"]:
        blockers.append({
            "code": "missing_contract_evidence",
            "message": MARKETING_READY_BLOCKERS["missing_contract_evidence"],
        })
    if not has_acquisition_terms(deal):
        blockers.append({
            "code": "missing_acquisition_terms",
            "message": MARKETING_READY_BLOCKERS["missing_acquisition_terms"],
        })
    if not has_disposition_responsibility:
        blockers.append({
            "code": "missing_disposition_responsibility",
            "message": MARKETING_READY_BLOCKERS["missing_disposition_responsibility"],
        })
    if not has_buyer_price:
        blockers.append({
            "code": "missing_buyer_price",
            "message": MARKETING_READY_BLOCKERS["missing_buyer_price"],
        })
    if not has_recipients:
        blockers.append({
            "code": "missing_recipients",
            "message": MARKETING_READY_BLOCKERS["missing_recipients"],
        })
    if not has_valid_documents:
        blockers.append({
            "code": "invalid_approved_document",
            "message": "An approved buyer-facing document is missing or no longer available.",
        })
    return blockers


async def evaluate_marketing_readiness(
    db: Any,
    organization_id: Optional[str],
    lead_id: str,
    *,
    include_buyer_price: bool = True,
    include_recipients: bool = True,
    distribution: Optional[dict[str, Any]] = None,
    recipient_count: Optional[int] = None,
) -> dict[str, Any]:
    """Server-side baseline buyer-marketing readiness gate for a lead's deal."""
    row = await db.fetchrow(
        """
        SELECT d.*, d.id AS deal_id,
               l.address AS lead_address,
               l.offer_price AS lead_offer_price_cents,
               l.contract_signed_at AS contract_signed_at
        FROM deals d
        JOIN leads l ON l.id = d.lead_id
        WHERE d.lead_id = $1
          AND ($2::TEXT IS NULL OR d.organization_id = $2)
        """,
        lead_id,
        organization_id,
    )
    if not row:
        return {
            "ready": False,
            "deal_id": None,
            "blockers": marketing_readiness_blockers(None, has_disposition_responsibility=False),
        }
    deal = dict(row)
    responsibilities = await db.fetchrow(
        """
        SELECT r.operator_id
        FROM deal_responsibilities r
        JOIN operators op ON op.id = r.operator_id
        WHERE r.deal_id = $1 AND r.department = 'dispositions'
          AND r.operator_id IS NOT NULL
          AND op.is_active = 1
          AND ($2::TEXT IS NULL OR op.organization_id = $2)
        LIMIT 1
        """,
        deal["deal_id"],
        deal.get("organization_id"),
    )
    has_resp = responsibilities is not None
    disposition_owner_id = responsibilities["operator_id"] if responsibilities else None
    collab_rows = await db.fetch(
        """
        SELECT operator_id FROM deal_collaborators
        WHERE deal_id = $1 AND role = 'dispositions' AND removed_at IS NULL
        """,
        deal["deal_id"],
    )
    collaborator_ids = sorted(str(r["operator_id"]) for r in collab_rows if r.get("operator_id"))

    dist = distribution
    if dist is None:
        dist_row = await db.fetchrow(
            """
            SELECT bd.* FROM buyer_distributions bd
            JOIN buyer_distribution_leads bdl ON bdl.distribution_id = bd.id
            WHERE bdl.lead_id = $1 AND bd.deleted_at IS NULL
            ORDER BY bd.updated_at DESC LIMIT 1
            """,
            lead_id,
        )
        dist = dict(dist_row) if dist_row is not None else None

    has_buyer_price = True
    if include_buyer_price:
        has_buyer_price = bool(
            dist and dist.get("buyer_asking_price_cents") is not None
            and int(dist["buyer_asking_price_cents"]) > 0
        )

    has_valid_documents = True
    doc_ids: list[str] = []
    if dist and dist.get("id"):
        doc_rows = await db.fetch(
            """
            SELECT bdd.document_id, d.id AS live_document_id
            FROM buyer_distribution_documents bdd
            LEFT JOIN documents d
              ON d.id = bdd.document_id AND d.deleted_at IS NULL
            WHERE bdd.distribution_id = $1 AND bdd.deleted_at IS NULL
            """,
            dist["id"],
        )
        for row in doc_rows:
            did = row.get("document_id")
            if did:
                doc_ids.append(str(did))
            if did and not row.get("live_document_id"):
                has_valid_documents = False

    has_recipients_final = include_recipients
    if include_recipients and recipient_count is not None:
        has_recipients_final = recipient_count > 0

    blockers = marketing_readiness_blockers(
        deal,
        has_disposition_responsibility=has_resp,
        has_buyer_price=has_buyer_price,
        has_recipients=has_recipients_final,
        has_valid_documents=has_valid_documents,
    )
    return {
        "ready": not blockers,
        "deal_id": deal["deal_id"],
        "released": bool(deal.get("ready_for_dispositions_at")),
        "regulatory_notice": None,
        "blockers": blockers,
        "distribution_id": dist.get("id") if dist else None,
        "distribution_version": (
            int(dist.get("version") or 1) if dist else None
        ),
        "approved_document_ids": sorted(doc_ids),
        "disposition_owner_id": disposition_owner_id,
        "collaborator_ids": collaborator_ids,
        "contract_executed": contract_executed(deal),
        "acquisition_price_cents": effective_acquisition_price_cents(deal),
        "transaction_type": deal.get("transaction_type"),
        "ready_for_dispositions_at": deal.get("ready_for_dispositions_at"),
        "contract_evidence_recorded": contract_evidence(deal)["recorded"],
        "marketing_renewal_count": int(deal.get("marketing_renewal_count") or 0),
        "active_marketing_cycle_id": deal.get("active_marketing_cycle_id"),
    }


def approval_context_hash(readiness: dict[str, Any], recipient_emails: list[str]) -> str:
    """Deterministic fingerprint of material approval-time state.

    Any change to deal identity/release/evidence/terms, disposition
    responsibility, distribution version/documents, or recipients changes the
    hash so stale approvals cannot dispatch.
    """
    import hashlib
    import json

    payload = {
        "deal_id": readiness.get("deal_id"),
        "released": bool(readiness.get("released")),
        "ready_for_dispositions_at": readiness.get("ready_for_dispositions_at"),
        "contract_evidence_recorded": bool(readiness.get("contract_evidence_recorded")),
        "contract_executed": bool(readiness.get("contract_executed")),
        "acquisition_price_cents": readiness.get("acquisition_price_cents"),
        "transaction_type": readiness.get("transaction_type"),
        "marketing_renewal_count": int(readiness.get("marketing_renewal_count") or 0),
        "active_marketing_cycle_id": readiness.get("active_marketing_cycle_id"),
        "distribution_id": readiness.get("distribution_id"),
        "distribution_version": readiness.get("distribution_version"),
        "approved_document_ids": sorted(readiness.get("approved_document_ids") or []),
        "disposition_owner_id": readiness.get("disposition_owner_id"),
        "collaborator_ids": sorted(readiness.get("collaborator_ids") or []),
        "recipient_emails": sorted(e.strip().lower() for e in recipient_emails if e),
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
