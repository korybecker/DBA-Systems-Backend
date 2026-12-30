"""
backend/db/migrations/113_phase5c_acquisition_handoffs.py

Phase 5C: first-class property opportunity responsibility and auditable
acquisitions handoffs.

- leads.opportunity_owner_operator_id is the authoritative current
  responsible acquisitions representative. It is logically distinct from
  assigned_representative_id (relationship/outreach ownership).
- Conservative compatibility backfill: direct-to-seller leads that already
  carry an explicit assigned_representative_id and have no linked agent treat
  that explicit assignment as current opportunity responsibility. Agent-linked
  listings are NOT inferred from agent relationship ownership.
- opportunity_handoffs stores the handoff request/outcome lifecycle.
  Only one pending handoff is allowed per lead via a partial unique index.
- opportunity_handoff_events is append-only lifecycle audit evidence.
- lead_opportunity_responsibility_history is append-only responsibility audit
  evidence (handoff acceptance, returns, managerial/self assignments).

No historical handoffs, contributions or fabricated ownership evidence are
created. Migrations 001-112 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 113
MIGRATION_NAME = "113_phase5c_acquisition_handoffs"


def get_migration_sql() -> list[str]:
    return [
        # Authoritative opportunity responsibility (distinct from relationship owner).
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS opportunity_owner_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS idx_leads_opportunity_owner "
        "ON leads (organization_id, opportunity_owner_operator_id) WHERE deleted_at IS NULL",

        # Conservative backfill: only direct-to-seller leads with an explicit
        # assigned representative. Agent-linked leads keep agent ownership and
        # property opportunity responsibility distinct.
        """
        UPDATE leads
           SET opportunity_owner_operator_id = assigned_representative_id
         WHERE opportunity_owner_operator_id IS NULL
           AND agent_id IS NULL
           AND assigned_representative_id IS NOT NULL
           AND deleted_at IS NULL
        """,

        # Handoff record.
        """
        CREATE TABLE IF NOT EXISTS opportunity_handoffs (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            status TEXT NOT NULL CHECK (
                status IN ('pending','accepted','declined','withdrawn','returned','reassigned')
            ),
            from_operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE RESTRICT,
            to_operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE RESTRICT,
            appointment_id TEXT REFERENCES events(id) ON DELETE SET NULL,
            transfer_relationship INTEGER NOT NULL DEFAULT 0,
            expected_opportunity_owner_operator_id TEXT,
            expected_relationship_owner_operator_id TEXT,
            expected_appointment_assignee_operator_id TEXT,
            request_note TEXT,
            response_reason TEXT,
            manager_assignment INTEGER NOT NULL DEFAULT 0,
            previous_handoff_id TEXT REFERENCES opportunity_handoffs(id) ON DELETE SET NULL,
            created_by_operator_id TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            accepted_at TEXT,
            closed_at TEXT,
            idempotency_key TEXT,
            request_hash TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_lead_created "
        "ON opportunity_handoffs (lead_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_org_status "
        "ON opportunity_handoffs (organization_id, status, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_to_status "
        "ON opportunity_handoffs (to_operator_id, status, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_from_created "
        "ON opportunity_handoffs (from_operator_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_appointment "
        "ON opportunity_handoffs (appointment_id) WHERE appointment_id IS NOT NULL",
        # Only one active (pending) handoff per opportunity.
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_opportunity_handoffs_one_pending "
        "ON opportunity_handoffs (lead_id) WHERE status = 'pending'",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_opportunity_handoffs_idempotency "
        "ON opportunity_handoffs (organization_id, idempotency_key) "
        "WHERE idempotency_key IS NOT NULL",

        # Append-only lifecycle audit.
        """
        CREATE TABLE IF NOT EXISTS opportunity_handoff_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            handoff_id TEXT NOT NULL REFERENCES opportunity_handoffs(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (
                event_type IN ('created','accepted','declined','withdrawn','returned','reassigned')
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
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoff_events_handoff "
        "ON opportunity_handoff_events (handoff_id, created_at ASC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoff_events_lead "
        "ON opportunity_handoff_events (lead_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoff_events_org_created "
        "ON opportunity_handoff_events (organization_id, created_at DESC)",

        # Append-only opportunity responsibility audit.
        """
        CREATE TABLE IF NOT EXISTS lead_opportunity_responsibility_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            previous_operator_id TEXT,
            new_operator_id TEXT,
            changed_by_operator_id TEXT,
            change_source TEXT NOT NULL CHECK (
                change_source IN (
                    'handoff_accepted','handoff_returned','handoff_reassigned',
                    'manager_reassignment','self_assignment','responsibility_removed'
                )
            ),
            reason TEXT,
            handoff_id TEXT REFERENCES opportunity_handoffs(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_lead_opportunity_responsibility_lead "
        "ON lead_opportunity_responsibility_history (lead_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_lead_opportunity_responsibility_org "
        "ON lead_opportunity_responsibility_history (organization_id, created_at DESC)",
    ]
