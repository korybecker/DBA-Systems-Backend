"""
backend/db/migrations/107_phase3b_allocation_backfill.py

Phase 3B idempotent backfill: create one active work allocation for existing
owned Cold/Prospect contacts that predate Phase 3, so every current assignment
path is represented in the allocation ledger. Established relationships keep
ownership without an active outreach allocation. No ownership, status, outreach
timestamps or campaign memberships are invented.
"""

from __future__ import annotations

MIGRATION_VERSION = 107
MIGRATION_NAME = "107_phase3b_allocation_backfill"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE allocation_batches ADD COLUMN IF NOT EXISTS cap_override INTEGER",
        "ALTER TABLE allocation_batches ADD COLUMN IF NOT EXISTS cap_override_reason TEXT",
        "ALTER TABLE allocation_batches ADD COLUMN IF NOT EXISTS cap_override_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        # Historical allocations may add rows incrementally; allow running the
        # backfill idempotently more than once.
        """
        INSERT INTO work_allocations (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            allocation_batch_id, allocated_to_operator_id, allocated_by_operator_id,
            allocated_at, method, state
        )
        SELECT
            'legacy-alloc-agent-' || a.id,
            a.organization_id, 'agent', a.id,
            a.original_campaign_list_id,
            NULL, a.owner_operator_id, NULL,
            COALESCE(a.created_at, a.updated_at),
            'legacy_migration', 'active'
        FROM agents a
        WHERE a.deleted_at IS NULL
          AND a.owner_operator_id IS NOT NULL
          AND COALESCE(a.connection_status, 'Cold') = 'Cold'
          AND NOT EXISTS (
              SELECT 1 FROM work_allocations wa
              WHERE wa.entity_type = 'agent' AND wa.entity_id = a.id AND wa.state = 'active'
          )
        """,
        """
        INSERT INTO work_allocations (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            allocation_batch_id, allocated_to_operator_id, allocated_by_operator_id,
            allocated_at, method, state
        )
        SELECT
            'legacy-alloc-buyer-' || b.id,
            b.organization_id, 'buyer', b.id,
            b.original_campaign_list_id,
            NULL, b.assigned_representative_id, NULL,
            COALESCE(b.created_at, b.updated_at),
            'legacy_migration', 'active'
        FROM buyers b
        WHERE b.deleted_at IS NULL
          AND b.assigned_representative_id IS NOT NULL
          AND COALESCE(b.relationship_status, 'Cold') = 'Cold'
          AND NOT EXISTS (
              SELECT 1 FROM work_allocations wa
              WHERE wa.entity_type = 'buyer' AND wa.entity_id = b.id AND wa.state = 'active'
          )
        """,
        """
        INSERT INTO work_allocations (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            allocation_batch_id, allocated_to_operator_id, allocated_by_operator_id,
            allocated_at, method, state
        )
        SELECT
            'legacy-alloc-lead-' || l.id,
            l.organization_id, 'lead', l.id,
            l.original_campaign_list_id,
            NULL, l.assigned_representative_id, NULL,
            COALESCE(l.created_at, l.updated_at),
            'legacy_migration', 'active'
        FROM leads l
        WHERE l.deleted_at IS NULL
          AND l.assigned_representative_id IS NOT NULL
          AND COALESCE(l.kanban_stage, 'Prospect') = 'Prospect'
          AND NOT EXISTS (
              SELECT 1 FROM work_allocations wa
              WHERE wa.entity_type = 'lead' AND wa.entity_id = l.id AND wa.state = 'active'
          )
        """,
        # Backfill assignment purpose for existing history where unambiguous.
        "UPDATE relationship_ownership_history SET assignment_purpose = 'relationship' WHERE assignment_purpose IS NULL AND action = 'auto_assigned'",
    ]
