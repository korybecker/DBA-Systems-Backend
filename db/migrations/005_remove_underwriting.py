"""
backend/db/migrations/005_remove_underwriting.py

Migration 005: Remove AI underwriting.

- Remap any leads still in the 'Underwriting' kanban stage to 'Ingested'
- Re-create the leads.kanban_stage CHECK constraint without 'Underwriting'
- Drop the leads.underwriting_error column (LLM failure flag)
"""

MIGRATION_VERSION = 5
MIGRATION_NAME = "005_remove_underwriting"


def get_migration_sql() -> list[str]:
    return [
        # Move leads out of the removed stage before tightening the constraint
        "UPDATE leads SET kanban_stage = 'Ingested', updated_at = NOW() WHERE kanban_stage = 'Underwriting'",

        # Re-create the stage CHECK constraint without 'Underwriting'
        "ALTER TABLE leads DROP CONSTRAINT IF EXISTS leads_kanban_stage_check",
        """
        ALTER TABLE leads ADD CONSTRAINT leads_kanban_stage_check
        CHECK (kanban_stage IN (
            'Prospect', 'Agent Listing', 'Ingested', 'Offer Generated',
            'Offer Submitted', 'Under Contract', 'Dead'
        ))
        """,

        # Drop the LLM failure flag
        "ALTER TABLE leads DROP COLUMN IF EXISTS underwriting_error",
    ]
