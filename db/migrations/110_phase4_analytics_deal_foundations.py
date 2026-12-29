"""
backend/db/migrations/110_phase4_analytics_deal_foundations.py

Migration 110: Phase 4A foundations for scoped performance analytics, role
history, contribution evidence, appointment integrity and deal lifecycle.

Additive and idempotent (head: 109):
- operator_role_history: prospective snapshots of department/responsibility
  configuration (current configuration is captured at migration time only; no
  retroactive role assignment is fabricated).
- relationship_contributions: append-only evidence-backed employee
  contributions with idempotency on source evidence.
- organization_analytics_settings: reporting timezone, ranking thresholds,
  workload thresholds and cohort windows.
- events appointment integrity columns + event_reschedule_history.
- deals, deal_events, deal_buyer_engagements and email_reply_events.
"""

from __future__ import annotations

MIGRATION_VERSION = 110
MIGRATION_NAME = "110_phase4_analytics_deal_foundations"

_NOW_SQL = "to_char((now() AT TIME ZONE 'UTC'), 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')"


def get_migration_sql() -> list[str]:
    return [
        # ── Role/responsibility history ─────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS operator_role_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            primary_department TEXT,
            department_ids_json TEXT NOT NULL DEFAULT '[]',
            responsibility_ids_json TEXT NOT NULL DEFAULT '[]',
            effective_from TEXT NOT NULL,
            effective_to TEXT,
            changed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            change_source TEXT NOT NULL DEFAULT 'system',
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_role_history_operator "
        "ON operator_role_history(operator_id, effective_from DESC)",
        "CREATE INDEX IF NOT EXISTS idx_operator_role_history_org "
        "ON operator_role_history(organization_id, effective_from DESC)",

        # Capture current configuration prospectively for existing operators.
        # Historical activity before this timestamp intentionally has no role
        # snapshot and is reported as unspecified rather than retroactively
        # grouped under today's configuration.
        f"""
        INSERT INTO operator_role_history (
            id, organization_id, operator_id, primary_department,
            department_ids_json, responsibility_ids_json, effective_from,
            effective_to, changed_by_operator_id, change_source, created_at
        )
        SELECT
            md5('role-snapshot-110-' || o.id),
            o.organization_id,
            o.id,
            o.primary_department,
            COALESCE((
                SELECT json_agg(od.department_id ORDER BY od.department_id)::text
                FROM operator_departments od
                WHERE od.operator_id = o.id
            ), '[]'),
            COALESCE((
                SELECT json_agg(orl.responsibility_id ORDER BY orl.responsibility_id)::text
                FROM operator_responsibilities orl
                WHERE orl.operator_id = o.id
            ), '[]'),
            {_NOW_SQL},
            NULL,
            NULL,
            'migration_current_snapshot',
            {_NOW_SQL}
        FROM operators o
        WHERE NOT EXISTS (
            SELECT 1 FROM operator_role_history h WHERE h.operator_id = o.id
        )
        """,

        # ── Contribution ledger ────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS relationship_contributions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead', 'agent', 'buyer', 'deal')),
            entity_id TEXT NOT NULL,
            lead_id TEXT REFERENCES leads(id) ON DELETE SET NULL,
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            contribution_type TEXT NOT NULL,
            source_type TEXT NOT NULL,
            source_id TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            attribution_basis TEXT NOT NULL DEFAULT 'recorded'
                CHECK (attribution_basis IN ('recorded', 'derived_legacy', 'explicit_role')),
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            CONSTRAINT uq_relationship_contributions_evidence
                UNIQUE (source_type, source_id, operator_id, contribution_type)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_relationship_contributions_org_time "
        "ON relationship_contributions(organization_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_relationship_contributions_operator "
        "ON relationship_contributions(operator_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_relationship_contributions_lead "
        "ON relationship_contributions(lead_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_relationship_contributions_entity "
        "ON relationship_contributions(entity_type, entity_id, occurred_at DESC)",

        # ── Organization analytics settings ────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS organization_analytics_settings (
            organization_id TEXT PRIMARY KEY REFERENCES organizations(id) ON DELETE CASCADE,
            timezone TEXT NOT NULL DEFAULT 'America/New_York',
            ranking_thresholds_json TEXT NOT NULL DEFAULT
                '{"valid_attempts":20,"human_contacts":20,"meaningful_conversations":20,"eligible_appointments":10,"eligible_offers":5}',
            workload_thresholds_json TEXT NOT NULL DEFAULT
                '{"unworked_business_days":2,"worked_decision_business_days":3}',
            cohort_windows_json TEXT NOT NULL DEFAULT '[30,60,90]',
            updated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            updated_at TEXT NOT NULL
        )
        """,

        # ── Appointment integrity ──────────────────────────────────────────
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS conducted_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS no_show_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS completion_evidence_type TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS completion_evidence_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_events_conducted_by ON events(conducted_by_operator_id)",
        """
        CREATE TABLE IF NOT EXISTS event_reschedule_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            previous_event_time TEXT,
            new_event_time TEXT NOT NULL,
            previous_assigned_operator_id TEXT,
            new_assigned_operator_id TEXT,
            rescheduled_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            reason TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_event_reschedule_event "
        "ON event_reschedule_history(event_id, created_at DESC)",

        # ── Deal lifecycle (dispositions) ──────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS deals (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            lead_id TEXT NOT NULL UNIQUE REFERENCES leads(id) ON DELETE CASCADE,
            stage TEXT NOT NULL DEFAULT 'buyer_interest'
                CHECK (stage IN (
                    'buyer_interest', 'negotiating', 'assignment_pending',
                    'assignment_signed', 'pending_closing', 'closed',
                    'fell_through'
                )),
            assignment_buyer_id TEXT REFERENCES buyers(id) ON DELETE SET NULL,
            acquisition_purchase_price_cents INTEGER
                CHECK (acquisition_purchase_price_cents IS NULL OR acquisition_purchase_price_cents >= 0),
            buyer_assignment_price_cents INTEGER
                CHECK (buyer_assignment_price_cents IS NULL OR buyer_assignment_price_cents >= 0),
            expected_assignment_fee_cents INTEGER
                CHECK (expected_assignment_fee_cents IS NULL OR expected_assignment_fee_cents >= 0),
            actual_assignment_fee_cents INTEGER
                CHECK (actual_assignment_fee_cents IS NULL OR actual_assignment_fee_cents >= 0),
            actual_assignment_costs_cents INTEGER
                CHECK (actual_assignment_costs_cents IS NULL OR actual_assignment_costs_cents >= 0),
            funds_received_cents INTEGER
                CHECK (funds_received_cents IS NULL OR funds_received_cents >= 0),
            funds_received_at TEXT,
            assignment_signed_at TEXT,
            closed_at TEXT,
            fell_through_at TEXT,
            fell_through_reason TEXT,
            closing_coordinator_operator_id TEXT
                REFERENCES operators(id) ON DELETE SET NULL,
            closing_target_date TEXT,
            financing_structure TEXT,
            notes TEXT,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            updated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deals_org_stage ON deals(organization_id, stage)",
        "CREATE INDEX IF NOT EXISTS idx_deals_org_closed ON deals(organization_id, closed_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deals_assignment_buyer ON deals(assignment_buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_deals_closing_coordinator ON deals(closing_coordinator_operator_id)",
        """
        CREATE TABLE IF NOT EXISTS deal_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            event_type TEXT NOT NULL CHECK (event_type IN (
                'created', 'stage_changed', 'assignment_signed', 'closed',
                'fell_through', 'financial_updated', 'funds_received',
                'buyer_engagement_created', 'buyer_engagement_updated',
                'closing_coordinator_assigned', 'email_reply_recorded',
                'correction'
            )),
            from_stage TEXT,
            to_stage TEXT,
            actor_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            buyer_id TEXT REFERENCES buyers(id) ON DELETE SET NULL,
            occurred_at TEXT NOT NULL,
            notes TEXT,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_events_deal "
        "ON deal_events(deal_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_events_org_type "
        "ON deal_events(organization_id, event_type, occurred_at DESC)",
        """
        CREATE TABLE IF NOT EXISTS deal_buyer_engagements (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            buyer_id TEXT NOT NULL REFERENCES buyers(id) ON DELETE CASCADE,
            status TEXT NOT NULL DEFAULT 'interested'
                CHECK (status IN (
                    'interested', 'negotiating', 'offer_made', 'offer_rejected',
                    'offer_withdrawn', 'selected', 'not_selected'
                )),
            offer_amount_cents INTEGER
                CHECK (offer_amount_cents IS NULL OR offer_amount_cents >= 0),
            channel TEXT NOT NULL DEFAULT 'manual'
                CHECK (channel IN ('call', 'sms', 'email', 'manual', 'other')),
            notes TEXT,
            next_follow_up_at TEXT,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            updated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            closed_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_buyer_engagements_deal "
        "ON deal_buyer_engagements(deal_id, updated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_buyer_engagements_buyer "
        "ON deal_buyer_engagements(buyer_id, updated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_buyer_engagements_org "
        "ON deal_buyer_engagements(organization_id, updated_at DESC)",
        """
        CREATE TABLE IF NOT EXISTS email_reply_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            deal_id TEXT REFERENCES deals(id) ON DELETE SET NULL,
            lead_id TEXT REFERENCES leads(id) ON DELETE SET NULL,
            buyer_id TEXT REFERENCES buyers(id) ON DELETE SET NULL,
            engagement_id TEXT REFERENCES deal_buyer_engagements(id) ON DELETE SET NULL,
            distribution_id TEXT,
            blast_id TEXT,
            from_email TEXT,
            subject TEXT,
            received_at TEXT NOT NULL,
            recorded_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            evidence_note TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_email_reply_events_org_time "
        "ON email_reply_events(organization_id, received_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_email_reply_events_deal "
        "ON email_reply_events(deal_id, received_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_email_reply_events_lead "
        "ON email_reply_events(lead_id, received_at DESC)",
    ]
