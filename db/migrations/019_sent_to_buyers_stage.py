"""
backend/db/migrations/019_sent_to_buyers_stage.py

Migration 019: Add the 'Sent to Buyers' kanban stage.

The buyer-blaster automation (migration 017) emails every buyer whose markets
contain the lead's market the moment a lead goes Under Contract. This stage
records that the contract was actually sent: the background blast task
advances the lead from 'Under Contract' to 'Sent to Buyers' after the emails
go out (BuyerService.advance_lead_after_blast, called from buyers/tasks.py).

- Re-create the leads.kanban_stage CHECK constraint to include the new stage
  (mirrors STAGE_ORDER / VALID_KANBAN_STAGES / frontend KANBAN_STAGES).
- No backfill: existing 'Under Contract' leads keep their stage — the
  automation applies the new stage forward-only on the next successful blast,
  so no historical row needs rewriting.
"""

from __future__ import annotations

MIGRATION_VERSION = 19
MIGRATION_NAME = "sent_to_buyers_stage"


def get_migration_sql() -> list[str]:
    return [
        # Re-create the stage CHECK constraint with 'Sent to Buyers' appended.
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested',
            'Offer Submitted', 'Under Contract', 'Sent to Buyers'
        ))
        """,
    ]
