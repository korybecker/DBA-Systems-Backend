"""
backend/db/migrations/118_phase5d_assignment_lifecycle.py

Phase 5D.4: assignment agreement dispatch/execution lifecycle and disposition
lifecycle fields.

Additive only; migrations 001-117 remain immutable.

- Extends deal_events vocabulary for assignment/disposition lifecycle events.
- Extends deal_assignment_agreements status values and adds dispatch/execution
  reconciliation columns (durable provider result recording, stale-callback
  protection, explicit execution evidence).
- Adds disposition lifecycle state fields on deals and buyer engagements.
"""

from __future__ import annotations

MIGRATION_VERSION = 118
MIGRATION_NAME = "118_phase5d_assignment_lifecycle"


def get_migration_sql() -> list[str]:
    return [
        # ── Deal event vocabulary extension ──────────────────────────────
        "ALTER TABLE deal_events DROP CONSTRAINT IF EXISTS deal_events_event_type_check",
        """
        ALTER TABLE deal_events ADD CONSTRAINT deal_events_event_type_check
            CHECK (event_type IN (
                'created','stage_changed','assignment_signed','closed',
                'fell_through','financial_updated','funds_received',
                'buyer_engagement_created','buyer_engagement_updated',
                'closing_coordinator_assigned','email_reply_recorded','correction',
                'buyer_selected','buyer_deselected','engagement_created',
                'engagement_updated','receipt_voided','reopened',
                'contribution_recorded','contract_evidence_recorded','responsibility_change',
                'released_to_dispositions','marketing_ready','stalled','stall_cleared',
                'marketing_renewed','assignment_document_previewed','assignment_document_dispatched',
                'assignment_execution_recorded','closing_exception_recorded',
                'task_created','task_completed','task_waived','task_failed','task_canceled',
                'assignment_failed','closing_failed','closing_delayed',
                'buyer_rejected','buyer_withdrawn','disposition_follow_up_updated',
                'assignment_document_recorded','assignment_document_dispatch_failed',
                'assignment_document_dispatch_uncertain','assignment_execution_ignored'
            ))
        """,

        # ── Disposition lifecycle fields on deals ────────────────────────
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_failed_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_failure_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_failed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_failed_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_failure_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_failed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_delayed_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_delay_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_delayed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS reopened_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS reopened_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS reopen_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS active_marketing_cycle_id TEXT",

        # ── Buyer engagement outcome reason ──────────────────────────────
        "ALTER TABLE deal_buyer_engagements ADD COLUMN IF NOT EXISTS status_reason TEXT",

        # ── Assignment agreement template approval metadata ──────────────
        "ALTER TABLE deal_assignment_templates ADD COLUMN IF NOT EXISTS approved_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deal_assignment_templates ADD COLUMN IF NOT EXISTS approved_at TEXT",
        "ALTER TABLE deal_assignment_templates ADD COLUMN IF NOT EXISTS notes TEXT",

        # ── Assignment agreement dispatch/execution reconciliation ───────
        "ALTER TABLE deal_assignment_agreements DROP CONSTRAINT IF EXISTS deal_assignment_agreements_status_check",
        """
        ALTER TABLE deal_assignment_agreements ADD CONSTRAINT deal_assignment_agreements_status_check
            CHECK (status IN (
                'draft', 'dispatching', 'dispatched', 'dispatch_uncertain',
                'failed', 'executed', 'voided', 'superseded'
            ))
        """,
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS marketing_cycle_id TEXT REFERENCES deal_marketing_cycles(id) ON DELETE SET NULL",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS buyer_engagement_id TEXT REFERENCES deal_buyer_engagements(id) ON DELETE SET NULL",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS dispatched_at TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS dispatched_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS provider_status TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS provider_error TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS provider_response_json TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS provider_payload_hash TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_source TEXT CHECK (execution_source IN ('provider_webhook','external_recorded','provider_reconciled'))",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_notes TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_recorded_at TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_applied INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_applied_at TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_ignored_reason TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS execution_ignored_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_agreements_provider "
        "ON deal_assignment_agreements (provider_document_id) WHERE provider_document_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_agreements_buyer "
        "ON deal_assignment_agreements (deal_id, buyer_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_agreements_cycle "
        "ON deal_assignment_agreements (marketing_cycle_id) WHERE marketing_cycle_id IS NOT NULL",
    ]
