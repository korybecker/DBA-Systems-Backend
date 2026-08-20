"""
backend/db/migrations/028_consolidate_system_list_ids.py

Migration 028: Consolidate system list IDs to slug form.

Resolves the dual-ID drift (slug vs UUID) by remapping any UUID-form system
lists and their referencing leads/agents to the slug form. This ensures
consistency across all environments (dev, prod) regardless of whether
seed.py's UUID seeding ran.

Slug form is the canonical form (connection.py inline seed, twilio_integration
service, frontend navigation all use slug).
"""

MIGRATION_VERSION = 28
MIGRATION_NAME = "028_consolidate_system_list_ids"


def get_migration_sql() -> list[str]:
    return [
        # Remap any leads referencing UUID form to slug form
        """
        UPDATE leads
        SET list_id = 'prospect-no-answer-list'
        WHERE list_id = '00000000-0000-0000-0000-000000000001'
        """,
        """
        UPDATE leads
        SET list_id = 'prospect-no-answer-text-list'
        WHERE list_id = '00000000-0000-0000-0000-000000000002'
        """,
        # Delete the UUID-form campaign lists if they exist (slug form is canonical)
        """
        DELETE FROM campaign_lists
        WHERE id IN ('00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002')
        """,
    ]
