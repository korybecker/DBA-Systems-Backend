"""
backend/db/migrations/043_subject_to_contract_template.py

Migration 043: register the subject-to (existing-financing) contract template.

Seeds one global `contract_templates` row for the new `subject_to_agreement`
template so it appears in the per-org Contract Defaults panel and can be
selected by the offer generator (loi/generator.py) and document library
(documents/schemas.py VALID_TEMPLATE_KEYS / TEMPLATE_KEY_TO_DEAL_TYPE).

Idempotent per the migration contract: re-runs reuse the existing row via
ON CONFLICT (id) DO NOTHING. The subject-to agreement carries the same
earnest/closing/due-diligence defaults as the agent purchase agreement.
"""

MIGRATION_VERSION = 43
MIGRATION_NAME = "043_subject_to_contract_template"


def get_migration_sql() -> list[str]:
    return [
        """
        INSERT INTO contract_templates (id, organization_id, template_key, label, version, defaults_json, is_active, created_at, updated_at)
        VALUES
            ('tpl_subject_to_agreement', NULL, 'subject_to_agreement', 'Subject-To (Existing Financing) Agreement', 1, '{"earnest_money": 1000, "closing_days": 30, "due_diligence_days": 14}', 1, NOW()::text, NOW()::text)
        ON CONFLICT (id) DO NOTHING
        """,
    ]
