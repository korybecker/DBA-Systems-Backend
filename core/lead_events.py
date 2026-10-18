"""
backend/core/lead_events.py

Shared lead-pipeline audit-row helper.

Lives in `core` rather than `leads` because `leads/__init__.py` eagerly imports
the leads router, which transitively imports `agents` and `twilio_integration`.
Any module that wrote a creation-time funnel row and also sits in that import
graph (the Twilio inbound-caller path) would otherwise deadlock on a circular
import. `core` has no eager imports, so this module is safe to import anywhere.

The vocabulary itself still lives in `leads/constants.py`.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional


async def record_initial_stage(
    db,
    lead_id: str,
    stage: str,
    changed_at: Optional[str] = None,
) -> None:
    """
    Write the creation-time funnel row (`from_stage IS NULL`) for a new lead.

    Analytics converts stage pairs from `lead_stage_history`, so a lead that
    never *transitions* (created straight into 'Ingested' by the Meta webhook,
    or into 'Agent Listing' by the bookmarklet) had no base to convert from —
    every Stage-to-Stage row read 0. Seeding the entry stage on creation makes
    the funnel denominator honest without inventing a transition.

    `db` may be the pool or an open connection; callers inside a transaction
    must pass that connection so the row commits atomically with the insert.
    Idempotent by construction: the partial unique index from migration 060
    guarantees at most one NULL-from row per lead.
    """
    await db.execute(
        """
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
        VALUES ($1, $2, NULL, $3, NULL, $4)
        ON CONFLICT DO NOTHING
        """,
        str(uuid.uuid4()),
        lead_id,
        stage,
        changed_at or datetime.now(timezone.utc).isoformat(),
    )