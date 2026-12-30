"""
backend/db/migrations/117_phase5d_deal_coordination.py

Phase 5D: interdepartmental deal responsibilities, disposition release and
marketing readiness, structured transaction coordination tasks, assignment
agreement evidence, and explicit departmental capability grants.

Additive only; migrations 001-116 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 117
MIGRATION_NAME = "117_phase5d_deal_coordination"


def get_migration_sql() -> list[str]:
    return [
        # ── Explicit departmental capabilities (default denied) ──────────
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_manage_dispositions INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_prepare_buyer_marketing INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_approve_buyer_marketing INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_dispatch_assignment_agreements INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_execute_assignment INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_coordinate_transactions INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_close_transactions INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_view_deal_financials INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_manage_deal_financials INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS can_manage_deal_corrections INTEGER NOT NULL DEFAULT 0",

        # ── Deal release, contract evidence, marketing and exception fields ──
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS ready_for_dispositions_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS ready_for_dispositions_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS ready_for_dispositions_note TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS ready_for_marketing_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS ready_for_marketing_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS contract_execution_evidence_type TEXT CHECK (contract_execution_evidence_type IN ('documenso','external'))",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS contract_execution_evidence_document_id TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS contract_execution_evidence_reference TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS external_contract_executed_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS contract_evidence_recorded_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS contract_evidence_recorded_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS stalled_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS stalled_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS stalled_follow_up_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS stalled_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS marketing_renewal_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_responsibility_exception_reason TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_responsibility_exception_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS closing_responsibility_exception_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_type TEXT CHECK (assignment_execution_evidence_type IN ('documenso','external'))",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_document_id TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_reference TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_recorded_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_recorded_at TEXT",

        # ── Deal events vocabulary extension ────────────────────────────
        """
        ALTER TABLE deal_events DROP CONSTRAINT IF EXISTS deal_events_event_type_check
        """,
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
                'task_created','task_completed','task_waived','task_failed','task_canceled'
            ))
        """,

        # ── Append-only responsibility audit history ─────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_responsibility_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            department TEXT NOT NULL CHECK (department IN ('dispositions','transaction_coordination')),
            action TEXT NOT NULL CHECK (
                action IN ('assigned','reassigned','returned','unassigned','legacy_backfill','queue_claim')
            ),
            previous_operator_id TEXT,
            new_operator_id TEXT,
            assignment_source TEXT NOT NULL,
            changed_by_operator_id TEXT,
            handoff_id TEXT,
            reason TEXT,
            metadata_json TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_responsibility_history_deal "
        "ON deal_responsibility_history (deal_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_responsibility_history_org "
        "ON deal_responsibility_history (organization_id, department, created_at DESC)",

        # ── Current departmental responsibility (one primary per dept/deal) ──
        """
        CREATE TABLE IF NOT EXISTS deal_responsibilities (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            department TEXT NOT NULL CHECK (department IN ('dispositions','transaction_coordination')),
            operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            assignment_source TEXT NOT NULL CHECK (
                assignment_source IN (
                    'accepted_handoff','queue_claim','manager_assignment',
                    'legacy_closing_coordinator'
                )
            ),
            assigned_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            assigned_at TEXT NOT NULL,
            accepted_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (deal_id, department)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_responsibilities_org_department "
        "ON deal_responsibilities (organization_id, department, operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_deal_responsibilities_operator "
        "ON deal_responsibilities (operator_id, department) WHERE operator_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_deal_responsibilities_lead "
        "ON deal_responsibilities (lead_id)",

        # Preserve the legacy single closing-coordinator field as a clearly
        # identified legacy assignment (never fabricated employee acceptance).
        """
        INSERT INTO deal_responsibilities (
            id, organization_id, deal_id, lead_id, department, operator_id,
            assignment_source, assigned_by_operator_id, assigned_at, accepted_at,
            created_at, updated_at
        )
        SELECT
            'legacy-tc-' || d.id,
            d.organization_id,
            d.id,
            d.lead_id,
            'transaction_coordination',
            d.closing_coordinator_operator_id,
            'legacy_closing_coordinator',
            NULL,
            COALESCE(NULLIF(d.updated_at, ''), NULLIF(d.created_at, ''), 'legacy'),
            NULL,
            COALESCE(NULLIF(d.created_at, ''), NULLIF(d.updated_at, ''), 'legacy'),
            COALESCE(NULLIF(d.updated_at, ''), NULLIF(d.created_at, ''), 'legacy')
        FROM deals d
        JOIN operators op ON op.id = d.closing_coordinator_operator_id
                          AND op.organization_id = d.organization_id
        WHERE d.closing_coordinator_operator_id IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM deal_responsibilities r
              WHERE r.deal_id = d.id AND r.department = 'transaction_coordination'
          )
        ON CONFLICT (deal_id, department) DO NOTHING
        """,
        """
        INSERT INTO deal_responsibility_history (
            id, organization_id, deal_id, lead_id, department, action,
            previous_operator_id, new_operator_id, assignment_source,
            changed_by_operator_id, handoff_id, reason, metadata_json, created_at
        )
        SELECT
            'legacy-tc-history-' || d.id,
            d.organization_id,
            d.id,
            d.lead_id,
            'transaction_coordination',
            'legacy_backfill',
            NULL,
            d.closing_coordinator_operator_id,
            'legacy_closing_coordinator',
            NULL,
            NULL,
            'Preserved existing closing_coordinator_operator_id; not employee acceptance.',
            '{"legacy_field":"closing_coordinator_operator_id"}',
            COALESCE(NULLIF(d.updated_at, ''), NULLIF(d.created_at, ''), 'legacy')
        FROM deals d
        JOIN operators op ON op.id = d.closing_coordinator_operator_id
                          AND op.organization_id = d.organization_id
        WHERE d.closing_coordinator_operator_id IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM deal_responsibility_history h
              WHERE h.deal_id = d.id AND h.action = 'legacy_backfill'
                AND h.department = 'transaction_coordination'
          )
        """,

        # ── Department handoffs / shared queues ──────────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_handoffs (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            department TEXT NOT NULL CHECK (department IN ('dispositions','transaction_coordination')),
            status TEXT NOT NULL CHECK (
                status IN ('pending','accepted','declined','withdrawn','returned','reassigned','cancelled')
            ),
            from_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            to_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            initiated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            queue_offer INTEGER NOT NULL DEFAULT 0,
            previous_handoff_id TEXT REFERENCES deal_handoffs(id) ON DELETE SET NULL,
            expected_operator_id TEXT,
            claimed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            request_note TEXT,
            response_reason TEXT,
            management_assignment INTEGER NOT NULL DEFAULT 0,
            idempotency_key TEXT,
            request_hash TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            resolved_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_handoffs_deal_dept_created "
        "ON deal_handoffs (deal_id, department, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_handoffs_org_status "
        "ON deal_handoffs (organization_id, department, status, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_handoffs_to_status "
        "ON deal_handoffs (to_operator_id, status, created_at DESC)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_handoffs_one_pending "
        "ON deal_handoffs (deal_id, department) WHERE status = 'pending'",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_handoffs_idempotency "
        "ON deal_handoffs (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",

        # ── Append-only handoff lifecycle audit ──────────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_handoff_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            handoff_id TEXT NOT NULL REFERENCES deal_handoffs(id) ON DELETE CASCADE,
            deal_id TEXT NOT NULL,
            lead_id TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (
                event_type IN (
                    'created','accepted','claimed','declined','withdrawn','returned',
                    'reassigned','manager_assigned','cancelled'
                )
            ),
            from_status TEXT,
            to_status TEXT,
            actor_operator_id TEXT,
            from_operator_id TEXT,
            to_operator_id TEXT,
            reason TEXT,
            metadata_json TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_handoff_events_handoff "
        "ON deal_handoff_events (handoff_id, created_at ASC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_handoff_events_deal "
        "ON deal_handoff_events (deal_id, created_at DESC)",

        # ── Named disposition collaborators (no competing primary ownership) ──
        """
        CREATE TABLE IF NOT EXISTS deal_collaborators (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE RESTRICT,
            role TEXT NOT NULL DEFAULT 'dispositions' CHECK (role IN ('dispositions')),
            added_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            removed_at TEXT,
            removed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            removal_reason TEXT
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_collaborators_active "
        "ON deal_collaborators (deal_id, operator_id, role) WHERE removed_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_deal_collaborators_operator "
        "ON deal_collaborators (operator_id, organization_id) WHERE removed_at IS NULL",

        # ── Lightweight release readiness checklist ──────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_readiness_items (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            item_key TEXT NOT NULL,
            label TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('incomplete','complete','not_applicable')),
            notes TEXT,
            updated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (deal_id, item_key)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_readiness_items_deal "
        "ON deal_readiness_items (deal_id)",

        # ── Marketing cycles (preserved across renewed marketing) ────────
        """
        CREATE TABLE IF NOT EXISTS deal_marketing_cycles (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            cycle_number INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('open','active','closed','cancelled')),
            opened_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            opened_at TEXT NOT NULL,
            closed_at TEXT,
            close_reason TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (deal_id, cycle_number)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_marketing_cycles_deal "
        "ON deal_marketing_cycles (deal_id, cycle_number DESC)",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS marketing_cycle_id TEXT REFERENCES deal_marketing_cycles(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS idx_blast_queue_marketing_cycle ON blast_queue (marketing_cycle_id)",

        # ── Structured transaction coordination tasks ────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_tasks (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            task_type TEXT NOT NULL CHECK (
                task_type IN (
                    'earnest_money','due_diligence','contingency','title_coordination',
                    'document_collection','required_signature','seller_follow_up',
                    'buyer_follow_up','assignment_deadline','closing_target',
                    'closing_completion','funds_reconciliation','failed_closing_resolution',
                    'other'
                )
            ),
            title TEXT NOT NULL,
            description TEXT,
            responsible_department TEXT CHECK (
                responsible_department IN ('acquisitions','dispositions','transaction_coordination')
            ),
            responsible_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            due_at TEXT,
            status TEXT NOT NULL DEFAULT 'pending' CHECK (
                status IN ('pending','completed','waived','failed','canceled')
            ),
            completion_evidence TEXT,
            completion_notes TEXT,
            completed_at TEXT,
            completed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            updated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_tasks_deal_status_due "
        "ON deal_tasks (deal_id, status, due_at)",
        "CREATE INDEX IF NOT EXISTS idx_deal_tasks_org_status_due "
        "ON deal_tasks (organization_id, status, due_at)",
        "CREATE INDEX IF NOT EXISTS idx_deal_tasks_operator_status "
        "ON deal_tasks (organization_id, responsible_operator_id, status, due_at)",

        # ── Append-only task audit ───────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS deal_task_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            task_id TEXT NOT NULL REFERENCES deal_tasks(id) ON DELETE CASCADE,
            deal_id TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (
                event_type IN (
                    'created','assigned','rescheduled','updated','completed','waived',
                    'failed','canceled','reopened'
                )
            ),
            actor_operator_id TEXT,
            from_status TEXT,
            to_status TEXT,
            reason TEXT,
            metadata_json TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_task_events_task "
        "ON deal_task_events (task_id, created_at ASC)",

        # ── Assignment agreement templates (registered per org) ──────────
        """
        CREATE TABLE IF NOT EXISTS deal_assignment_templates (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            name TEXT NOT NULL,
            html_content TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (organization_id, version)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_templates_active "
        "ON deal_assignment_templates (organization_id, is_active, version DESC)",

        # ── Assignment agreement records + external execution evidence ───
        """
        CREATE TABLE IF NOT EXISTS deal_assignment_agreements (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            buyer_id TEXT REFERENCES buyers(id) ON DELETE SET NULL,
            source_type TEXT NOT NULL CHECK (source_type IN ('generated','external')),
            status TEXT NOT NULL CHECK (status IN ('draft','dispatched','executed','voided','failed')),
            document_id TEXT REFERENCES documents(id) ON DELETE SET NULL,
            provider_document_id TEXT,
            template_version INTEGER,
            payload_json TEXT,
            external_reference TEXT,
            executed_at TEXT,
            execution_evidence TEXT,
            executed_recorded_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            idempotency_key TEXT
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_assignment_agreements_idempotency "
        "ON deal_assignment_agreements (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_agreements_deal "
        "ON deal_assignment_agreements (deal_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_assignment_agreements_document "
        "ON deal_assignment_agreements (document_id) WHERE document_id IS NOT NULL",
    ]
