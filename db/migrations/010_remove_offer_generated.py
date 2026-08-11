"""
backend/db/migrations/010_remove_offer_generated.py

Migration 010: Remove the redundant 'Offer Generated' kanban stage.

An offer cannot be generated without being submitted (to an agent or a
seller), so the intermediate stage is skipped entirely:

- Remap any leads still in 'Offer Generated' to 'Offer Submitted', stamping
  offer_submitted_at from the existing offer_sent_at when present so
  funnel/speed analytics keep an accurate submission timestamp.
- Re-create the leads.kanban_stage CHECK constraint without 'Offer Generated'
  (mirrors STAGE_ORDER / VALID_KANBAN_STAGES / frontend KANBAN_STAGES).
"""

MIGRATION_VERSION = 10
MIGRATION_NAME = "010_remove_offer_generated"


def get_migration_sql() -> list[str]:
    return [
        # Move leads out of the removed stage before tightening the constraint.
        # offer_submitted_at falls back to offer_sent_at (stamped when the
        # Documenso envelope was dispatched) so existing offers stay counted.
        """
        UPDATE leads
        SET kanban_stage = 'Offer Submitted',
            offer_submitted_at = COALESCE(offer_submitted_at, offer_sent_at, NOW()::text),
            updated_at = NOW()::text
        WHERE kanban_stage = 'Offer Generated'
        """,

        # Re-create the stage CHECK constraint without 'Offer Generated'
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested',
            'Offer Submitted', 'Under Contract', 'Dead'
        ))
        """,
    ]
