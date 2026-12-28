"""
backend/db/migrations/109_phase3c_legacy_work_state.py

Phase 3C conservative backfill for OWNED, non-established contacts that carry
legacy outreach/list evidence so they remain visible in dynamic work queues
after list-driven queues are retired. No outreach timestamps are fabricated:
only existing last_contacted_at / call_log timestamps are copied when present.

Unowned ambiguous contacts are handled by the Phase 3 reconciliation / Needs
Review workflow and are intentionally not backfilled here.
"""

from __future__ import annotations

MIGRATION_VERSION = 109
MIGRATION_NAME = "109_phase3c_legacy_work_state"


def get_migration_sql() -> list[str]:
    return [
        """
        INSERT INTO contact_work_state (
            entity_type, entity_id, organization_id,
            first_outreach_completed_at, last_completed_attempt_at,
            last_completed_outcome, no_contact_attempt_count,
            manual_call_again_at, created_at, updated_at
        )
        SELECT
            'agent', a.id, a.organization_id,
            COALESCE(a.last_contacted_at, (SELECT MIN(cl.created_at) FROM call_logs cl WHERE cl.agent_id = a.id)),
            a.last_contacted_at,
            CASE
              WHEN a.list_id = 'agent-no-answer-list' THEN 'no_answer'
              WHEN a.list_id = 'agent-call-again-list' THEN 'no_answer'
              WHEN COALESCE(a.no_answer_count, 0) > 0 THEN 'no_answer'
              ELSE 'legacy_worked'
            END,
            COALESCE(a.no_answer_count, 0),
            CASE WHEN a.list_id = 'agent-call-again-list' THEN COALESCE(a.updated_at, a.created_at) END,
            COALESCE(a.created_at, a.updated_at),
            COALESCE(a.updated_at, a.created_at)
        FROM agents a
        WHERE a.deleted_at IS NULL AND a.owner_operator_id IS NOT NULL
          AND COALESCE(a.connection_status, 'Cold') = 'Cold'
          AND (
            COALESCE(a.no_answer_count, 0) > 0
            OR COALESCE(a.last_contacted_at, '') <> ''
            OR a.list_id IN ('agent-no-answer-list','agent-call-again-list')
            OR EXISTS (SELECT 1 FROM call_logs cl WHERE cl.agent_id = a.id)
          )
        ON CONFLICT (entity_type, entity_id) DO NOTHING
        """,
        """
        INSERT INTO contact_work_state (
            entity_type, entity_id, organization_id,
            first_outreach_completed_at, last_completed_attempt_at,
            last_completed_outcome, no_contact_attempt_count,
            manual_call_again_at, created_at, updated_at
        )
        SELECT
            'buyer', b.id, b.organization_id,
            COALESCE(b.last_contacted_at, (SELECT MIN(cl.created_at) FROM call_logs cl WHERE cl.buyer_id = b.id)),
            b.last_contacted_at,
            CASE
              WHEN b.list_id = 'buyer-no-answer-list' THEN 'no_answer'
              WHEN b.list_id = 'buyer-call-again-list' THEN 'no_answer'
              WHEN COALESCE(b.no_answer_count, 0) > 0 THEN 'no_answer'
              ELSE 'legacy_worked'
            END,
            COALESCE(b.no_answer_count, 0),
            CASE WHEN b.list_id = 'buyer-call-again-list' THEN COALESCE(b.updated_at, b.created_at) END,
            COALESCE(b.created_at, b.updated_at),
            COALESCE(b.updated_at, b.created_at)
        FROM buyers b
        WHERE b.deleted_at IS NULL AND b.assigned_representative_id IS NOT NULL
          AND COALESCE(b.relationship_status, 'Cold') = 'Cold'
          AND (
            COALESCE(b.no_answer_count, 0) > 0
            OR COALESCE(b.last_contacted_at, '') <> ''
            OR b.list_id IN ('buyer-no-answer-list','buyer-call-again-list')
            OR EXISTS (SELECT 1 FROM call_logs cl WHERE cl.buyer_id = b.id)
          )
        ON CONFLICT (entity_type, entity_id) DO NOTHING
        """,
        """
        INSERT INTO contact_work_state (
            entity_type, entity_id, organization_id,
            first_outreach_completed_at, last_completed_attempt_at,
            last_completed_outcome, no_contact_attempt_count,
            manual_call_again_at, parked_at, parked_note, created_at, updated_at
        )
        SELECT
            'lead', l.id, l.organization_id,
            (SELECT MIN(cl.created_at) FROM call_logs cl WHERE cl.lead_id = l.id),
            (SELECT MAX(cl.created_at) FROM call_logs cl WHERE cl.lead_id = l.id),
            CASE
              WHEN l.list_id IN ('prospect-no-answer-list','prospect-facebook-no-answer-list') THEN 'no_answer'
              WHEN l.list_id = 'prospect-call-again-list' THEN 'legacy_worked'
              WHEN l.list_id = 'prospect-nurture-list' THEN 'legacy_worked'
              WHEN l.list_id = 'prospect-facebook-list' AND COALESCE(l.kanban_stage,'Prospect') <> 'Prospect' THEN 'legacy_worked'
              ELSE 'legacy_worked'
            END,
            CASE
              WHEN l.list_id IN ('prospect-no-answer-list','prospect-facebook-no-answer-list') THEN 1
              ELSE 0
            END,
            CASE WHEN l.list_id = 'prospect-call-again-list' THEN COALESCE(l.updated_at, l.created_at) END,
            CASE WHEN l.list_id = 'prospect-nurture-list' THEN COALESCE(l.updated_at, l.created_at) END,
            CASE WHEN l.list_id = 'prospect-nurture-list' THEN 'Migrated from legacy prospect Nurture list' END,
            COALESCE(l.created_at, l.updated_at),
            COALESCE(l.updated_at, l.created_at)
        FROM leads l
        WHERE l.deleted_at IS NULL AND l.assigned_representative_id IS NOT NULL
          AND COALESCE(l.kanban_stage, 'Prospect') = 'Prospect'
          AND COALESCE(l.buyer_intent, 0) = 0
          AND (
            l.list_id IN (
              'prospect-no-answer-list','prospect-facebook-no-answer-list',
              'prospect-call-again-list','prospect-nurture-list','prospect-callbacks-list',
              'prospect-facebook-list','prospect-texted-back-list'
            )
            OR EXISTS (SELECT 1 FROM call_logs cl WHERE cl.lead_id = l.id)
          )
        ON CONFLICT (entity_type, entity_id) DO NOTHING
        """,
    ]
