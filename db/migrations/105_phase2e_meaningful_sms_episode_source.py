"""
backend/db/migrations/105_phase2e_meaningful_sms_episode_source.py

Additive Phase 2E-4 vocabulary extension: allow the episode-based
`sms_episode` meaningful-interaction source type. Applied after migration 104;
no existing data or constraints from 094-102 are altered.
"""

from __future__ import annotations

MIGRATION_VERSION = 105
MIGRATION_NAME = "phase2e_meaningful_sms_episode_source"


def get_migration_sql() -> list[str]:
    return [stmt.strip() for stmt in r"""
    ALTER TABLE contact_meaningful_interactions
        DROP CONSTRAINT IF EXISTS contact_meaningful_interactions_source_type_check;

    ALTER TABLE contact_meaningful_interactions
        ADD CONSTRAINT contact_meaningful_interactions_source_type_check
        CHECK (source_type IN ('call', 'sms', 'sms_episode', 'manual_conversation'));
    """.split(";") if stmt.strip()]
