"""
backend/db/migrations/018_remove_dead_stage.py

Migration 018: Remove the 'Dead' kanban stage.

Trash (soft delete via deleted_at) replaces the Dead stage — there is no
reason to mark a lead Dead when the trash lifecycle already exists:

- Soft-delete any leads still in 'Dead' so they surface in the Trash page
  (where they can be restored or permanently purged), then tighten the
  constraint so no new Dead rows can be written.
- Re-create the leads.kanban_stage CHECK constraint without 'Dead'
  (mirrors STAGE_ORDER / VALID_KANBAN_STAGES / frontend KANBAN_STAGES).
"""

MIGRATION_VERSION = 18
MIGRATION_NAME = "018_remove_dead_stage"


def get_migration_sql() -> list[str]:
    return [
        # Move 'Dead' leads to the trash before tightening the constraint —
        # deleted_at is the replacement for the removed stage.
        """
        UPDATE leads
        SET deleted_at = COALESCE(deleted_at, NOW()::text),
            updated_at = NOW()::text
        WHERE kanban_stage = 'Dead'
        """,

        # Re-create the stage CHECK constraint without 'Dead'
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested',
            'Offer Submitted', 'Under Contract'
        ))
        """,
    ]
