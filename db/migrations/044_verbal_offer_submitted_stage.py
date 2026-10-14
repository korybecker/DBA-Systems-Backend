"""
backend/db/migrations/044_verbal_offer_submitted_stage.py

Migration 044: Add the 'Verbal Offer Submitted' kanban stage.

The 'Ingested' column had been collecting two different kinds of lead: raw
inbound leads nobody has worked yet, and leads an operator already made a
verbal offer to over the phone. Recording a verbal offer now advances an
'Ingested' lead to 'Verbal Offer Submitted' (LeadService.record_verbal_offer)
so the Ingested column holds only fresh, unworked leads. The stage sits
directly after 'Ingested' in the pipeline order.

- Re-create the leads.kanban_stage CHECK constraint to include the new stage
  (mirrors STAGE_ORDER / VALID_KANBAN_STAGES / frontend KANBAN_STAGES).
- Backfill: every existing lead that already carries a verbal offer
  (verbal_offer_given_at IS NOT NULL) and is still sitting in 'Ingested' moves
  to the new stage, so the split applies to historical data too. updated_at is
  intentionally left untouched — this is a reclassification, not a user edit.
  No lead_stage_history row is written for the backfill: that audit trail
  records operator-driven transitions, and a synthetic from/to pair for every
  historical lead would distort the funnel conversion rates.
"""

from __future__ import annotations

MIGRATION_VERSION = 44
MIGRATION_NAME = "verbal_offer_submitted_stage"


def get_migration_sql() -> list[str]:
    return [
        # Re-create the stage CHECK constraint with 'Verbal Offer Submitted'
        # inserted directly after 'Ingested'.
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested', 'Verbal Offer Submitted',
            'Offer Submitted', 'Under Contract', 'Sent to Buyers'
        ))
        """,
        # Reclassify existing Ingested leads that already have a verbal offer.
        """
        UPDATE leads
        SET kanban_stage = 'Verbal Offer Submitted'
        WHERE kanban_stage = 'Ingested'
          AND verbal_offer_given_at IS NOT NULL
          AND deleted_at IS NULL
        """,
    ]
