"""
backend/db/migrations/114_phase5c_ownership_offer_permissions.py

Phase 5C correction pass:
- Record original ownership context and initiator on handoffs so returns do not
  restore an administrative initiator instead of the previous owner.
- Durable management-reassignment state for returned opportunities whose
  previous owner is inactive/ineligible (never silently orphaned).
- Backfill remaining direct-to-seller opportunity ownership from existing
  explicit relationship assignment (covers allocations made after 113).
- Explicit, independently grantable employee offer dispatch capabilities:
  can_send_draft_offers / can_send_official_offers (default 0; admin/manager
  capabilities remain role/scope based).
- Extend opportunity responsibility history sources for ownership sync.

Additive only; migrations 001-113 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 114
MIGRATION_NAME = "114_phase5c_ownership_offer_permissions"


def get_migration_sql() -> list[str]:
    return [
        # ── Handoff original context + initiator + management state ──────
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS initiated_by_operator_id TEXT",
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS previous_opportunity_owner_operator_id TEXT",
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS previous_relationship_owner_operator_id TEXT",
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS previous_responsible_operator_id TEXT",
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS management_reassignment_needed INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_management_reassignment "
        "ON opportunity_handoffs (organization_id, management_reassignment_needed) "
        "WHERE management_reassignment_needed = 1",
        # Existing rows: preserve original expected ownership snapshots and
        # treat the historical sender as responsible context/initiator.
        """
        UPDATE opportunity_handoffs
           SET initiated_by_operator_id = COALESCE(created_by_operator_id, from_operator_id),
               previous_opportunity_owner_operator_id = COALESCE(
                   previous_opportunity_owner_operator_id,
                   expected_opportunity_owner_operator_id
               ),
               previous_relationship_owner_operator_id = COALESCE(
                   previous_relationship_owner_operator_id,
                   expected_relationship_owner_operator_id
               ),
               previous_responsible_operator_id = COALESCE(
                   previous_responsible_operator_id,
                   expected_opportunity_owner_operator_id,
                   from_operator_id
               )
         WHERE initiated_by_operator_id IS NULL
            OR previous_responsible_operator_id IS NULL
        """,
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS opportunity_reassignment_required INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_leads_opportunity_reassignment_required "
        "ON leads (organization_id, opportunity_reassignment_required) "
        "WHERE opportunity_reassignment_required = 1",

        # Conservative repair of remaining direct-to-seller alignment gaps
        # (e.g. Phase 3 allocations that only updated assigned_representative_id).
        """
        UPDATE leads
           SET opportunity_owner_operator_id = assigned_representative_id
         WHERE opportunity_owner_operator_id IS NULL
           AND agent_id IS NULL
           AND assigned_representative_id IS NOT NULL
           AND deleted_at IS NULL
        """,

        # ── Responsibility history source vocabulary extension ───────────
        """
        ALTER TABLE lead_opportunity_responsibility_history
            DROP CONSTRAINT IF EXISTS lead_opportunity_responsibility_history_change_source_check
        """,
        """
        ALTER TABLE lead_opportunity_responsibility_history
            ADD CONSTRAINT lead_opportunity_responsibility_history_change_source_check
            CHECK (change_source IN (
                'handoff_accepted','handoff_returned','handoff_reassigned',
                'manager_reassignment','self_assignment','responsibility_removed',
                'ownership_sync','inventory_allocation'
            ))
        """,

        # ── Offer dispatch capabilities (explicit employee grants) ───────
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_send_draft_offers INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_send_official_offers INTEGER NOT NULL DEFAULT 0",
    ]
