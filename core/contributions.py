"""
backend/core/contributions.py

Append-only, evidence-backed employee contribution ledger helpers (Phase 4A).

Contribution rows record who actually performed a recorded action, with the
source evidence that proves it. Ownership is operational context only and is
never written here as a substitute for actual contribution evidence.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import uuid
from typing import Any, Optional

CONTRIBUTION_TYPES: frozenset[str] = frozenset(
    {
        "appointment_booked",
        "appointment_conducted",
        "appointment_completed",
        "draft_sent",
        "offer_submitted",
        "acquisition_contract_secured",
        "buyer_qualified",
        "buyer_engagement",
        "buyer_negotiation",
        "buyer_offer_made",
        "buyer_engagement_selected",
        "buyer_engagement_lost",
        "assignment_prepared",
        "assignment_secured",
        "closing_coordinated",
        "deal_closed",
        "deal_fell_through",
        "funds_received_recorded",
        "marketing_draft_created",
        "marketing_approved",
        "distribution_created",
        "email_reply_recorded",
        "relationship_developed",
        "relationship_progressed",
        "relationship_reactivated",
        "relationship_check_in",
    }
)

VALID_ENTITY_TYPES = {"lead", "agent", "buyer", "deal"}
VALID_BASES = {"recorded", "derived_legacy", "explicit_role"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def record_contribution(
    conn: Any,
    *,
    organization_id: Optional[str],
    entity_type: str,
    entity_id: str,
    operator_id: Optional[str],
    contribution_type: str,
    source_type: str,
    source_id: str,
    occurred_at: Optional[str] = None,
    lead_id: Optional[str] = None,
    attribution_basis: str = "recorded",
    metadata: Optional[dict] = None,
) -> Optional[str]:
    """Insert one contribution row, idempotent on source evidence + operator.

    Returns the new row id, or None when skipped (missing operator/evidence or
    duplicate).
    """
    if not operator_id or not source_type or not source_id:
        return None
    if entity_type not in VALID_ENTITY_TYPES:
        raise ValueError(f"Invalid contribution entity type: {entity_type}")
    if attribution_basis not in VALID_BASES:
        raise ValueError(f"Invalid contribution basis: {attribution_basis}")
    contribution_id = str(uuid.uuid4())
    now = _now_iso()
    row = await conn.fetchrow(
        """
        INSERT INTO relationship_contributions (
            id, organization_id, entity_type, entity_id, lead_id, operator_id,
            contribution_type, source_type, source_id, occurred_at,
            attribution_basis, metadata_json, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        ON CONFLICT (source_type, source_id, operator_id, contribution_type)
        DO NOTHING
        RETURNING id
        """,
        contribution_id,
        organization_id,
        entity_type,
        entity_id,
        lead_id,
        operator_id,
        contribution_type,
        source_type,
        source_id,
        occurred_at or now,
        attribution_basis,
        json.dumps(metadata or {}, sort_keys=True),
        now,
    )
    return row["id"] if row else None


async def record_contribution_event(
    conn: Any,
    *,
    organization_id: Optional[str],
    entity_type: str,
    entity_id: str,
    operator_id: Optional[str],
    contribution_type: str,
    source_type: str,
    source_id: str,
    occurred_at: Optional[str] = None,
    lead_id: Optional[str] = None,
    attribution_basis: str = "recorded",
    metadata: Optional[dict] = None,
) -> Optional[str]:
    """Alias kept for readability at call sites."""
    return await record_contribution(
        conn,
        organization_id=organization_id,
        entity_type=entity_type,
        entity_id=entity_id,
        lead_id=lead_id,
        operator_id=operator_id,
        contribution_type=contribution_type,
        source_type=source_type,
        source_id=source_id,
        occurred_at=occurred_at,
        attribution_basis=attribution_basis,
        metadata=metadata,
    )
