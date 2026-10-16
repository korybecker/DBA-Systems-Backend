"""
backend/db/migrations/054_draft_sent_stage.py

Migration 054: Replace the 'Verbal Offer Submitted' stage with 'Draft Sent'.

The 'Verbal Offer Submitted' stage (migration 044) existed only to keep the
'Ingested' column from filling up with leads whose operator had already made a
verbal offer — but it moved a lead for what is really a *marker*, not progress.
A verbal offer is now recorded as a timestamp/badge on whatever stage the lead
already occupies (LeadsService.record_verbal_offer), so the stage is retired.

The real gap it leaves is drafts sent to listing agents: the Marketing page
emails a token-free draft contract (one per selected listing) and previously
left no trace on the pipeline. A new 'Draft Sent' stage records that a draft was
emailed to the agent; the Marketing send advances each covered lead here
(forward-only; an agent's listings may skip 'Ingested' and land here directly).

- Re-create the leads.kanban_stage CHECK constraint with 'Draft Sent' in place
  of 'Verbal Offer Submitted' (mirrors STAGE_ORDER / VALID_KANBAN_STAGES /
  frontend KANBAN_STAGES).
- Backfill: every lead still sitting in 'Verbal Offer Submitted' moves back to
  'Ingested'. Its verbal_offer_given_at timestamp is preserved, so the badge
  keeps showing on the card. updated_at is intentionally left untouched — this
  is a reclassification, not a user edit. No lead_stage_history row is written:
  the retired stage never represented real funnel progress, and a synthetic
  from/to pair would distort the funnel conversion rates.
"""

from __future__ import annotations

MIGRATION_VERSION = 54
MIGRATION_NAME = "draft_sent_stage"


def get_migration_sql() -> list[str]:
    return [
        # 1. Drop the old stage CHECK so the retired value is no longer enforced.
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        # 2. Reclassify existing 'Verbal Offer Submitted' leads back to 'Ingested'
        #    BEFORE the new constraint is added — the new CHECK does not allow the
        #    retired value, so ADD CONSTRAINT would fail on any leftover row.
        #    verbal_offer_given_at is kept so the card badge is unaffected.
        """
        UPDATE leads
        SET kanban_stage = 'Ingested'
        WHERE kanban_stage = 'Verbal Offer Submitted'
          AND deleted_at IS NULL
        """,
        # 3. Re-create the stage CHECK constraint with 'Draft Sent' replacing the
        #    retired 'Verbal Offer Submitted' stage.
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested', 'Draft Sent',
            'Offer Submitted', 'Under Contract', 'Sent to Buyers'
        ))
        """,
    ]
