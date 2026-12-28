"""
backend/db/migrations/106_phase3_inventory_foundations.py

Phase 3A additive foundations — shared inventory, persistent allocation and
centralized outreach/work state.

What this migration adds (all additive; preserves 094–105 exactly):
- campaign classification (`campaign_role`, `source_channel`, shared allocation
  flag, archive metadata) and conservative backfill from existing list metadata;
- one original inventory campaign per contact (`original_campaign_list_id`);
- import batch accounting (`campaign_import_batches`) for created vs duplicate
  vs matched-existing imports;
- allocation ledger (`allocation_batches`, `work_allocations`) with one active
  allocation per contact and ownership-history purpose/source metadata;
- a polymorphic `contact_work_state` row per contact for initial-outreach
  completion, completed-attempt outcomes, retry counts, manual Call Again /
  Parked flags and conservative migration review state;
- organization-level default active-unworked allocation cap (100).

No existing list_id or ownership columns are removed or rewritten. Existing
memberships are preserved; only additive classification/origin metadata is
backfilled where evidence is unambiguous.
"""

from __future__ import annotations

MIGRATION_VERSION = 106
MIGRATION_NAME = "106_phase3_inventory_foundations"

SYSTEM_LIST_IDS_SQL = """
    'agent-no-answer-list', 'agent-texted-back-list', 'agent-callbacks-list',
    'agent-call-again-list', 'agent-nurture-list', 'agent-active-deals-list',
    'agent-facebook-list', 'agent-referral-list', 'agent-website-list',
    'buyer-active-deals-list', 'buyer-nurture-list', 'buyer-no-answer-list',
    'buyer-call-again-list', 'buyer-texted-back-list', 'buyer-callbacks-list',
    'prospect-no-answer-list', 'prospect-callbacks-list',
    'prospect-callbacks-unknown-list', 'prospect-nurture-list',
    'prospect-call-again-list', 'prospect-texted-back-list',
    'prospect-facebook-list', 'prospect-facebook-no-answer-list',
    'prospect-no-answer-text-list'
"""


def get_migration_sql() -> list[str]:
    return [
        # ── 1. Campaign classification ──────────────────────────────────────
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS campaign_role TEXT NOT NULL DEFAULT 'legacy_system'",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS source_channel TEXT",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS shared_allocation_enabled INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS archived_at TEXT",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS archived_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        """
        DO $$ BEGIN
          IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = 'campaign_lists'::regclass
              AND conname = 'campaign_lists_campaign_role_check'
          ) THEN
            ALTER TABLE campaign_lists
              ADD CONSTRAINT campaign_lists_campaign_role_check
              CHECK (campaign_role IN ('import_inventory','curated','inbound_source','legacy_system','legacy_archive'));
          END IF;
        END $$
        """,
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_org_role ON campaign_lists(organization_id, campaign_role) WHERE deleted_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_archived_at ON campaign_lists(archived_at)",

        # Conservative classification: only clearly identifiable source and
        # auto-pruned/import lists are classified as inventory; everything else
        # becomes curated (still allocatable) or remains legacy_system.
        "UPDATE campaign_lists SET campaign_role = 'inbound_source' WHERE id IN ('agent-facebook-list','agent-referral-list','agent-website-list','prospect-facebook-list')",
        "UPDATE campaign_lists SET campaign_role = 'legacy_archive' WHERE deleted_at IS NOT NULL AND id NOT IN (" + SYSTEM_LIST_IDS_SQL + ")",
        "UPDATE campaign_lists SET campaign_role = 'import_inventory' WHERE deleted_at IS NULL AND id NOT IN (" + SYSTEM_LIST_IDS_SQL + ") AND ((list_type = 'AGENT' AND auto_prune = 1) OR import_request_id IS NOT NULL)",
        "UPDATE campaign_lists SET campaign_role = 'curated' WHERE deleted_at IS NULL AND campaign_role = 'legacy_system' AND id NOT IN (" + SYSTEM_LIST_IDS_SQL + ")",
        "UPDATE campaign_lists SET source_channel = 'Facebook' WHERE id IN ('agent-facebook-list','prospect-facebook-list','prospect-facebook-no-answer-list') AND source_channel IS NULL",
        "UPDATE campaign_lists SET source_channel = 'Referral' WHERE id = 'agent-referral-list' AND source_channel IS NULL",
        "UPDATE campaign_lists SET source_channel = 'Website' WHERE id = 'agent-website-list' AND source_channel IS NULL",
        "UPDATE campaign_lists SET source_channel = 'Homes.com' WHERE list_type = 'AGENT' AND is_directory = 1 AND source_channel IS NULL",
        "UPDATE campaign_lists SET source_channel = 'PropWire' WHERE LOWER(name) LIKE '%propwire%' AND campaign_role IN ('import_inventory','curated') AND source_channel IS NULL",

        # ── 2. Original campaign provenance ─────────────────────────────────
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS original_campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS original_campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS original_campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS idx_agents_original_campaign ON agents(original_campaign_list_id) WHERE deleted_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_buyers_original_campaign ON buyers(original_campaign_list_id) WHERE deleted_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_leads_original_campaign ON leads(original_campaign_list_id) WHERE deleted_at IS NULL",

        """
        UPDATE agents a SET original_campaign_list_id = x.campaign_list_id
        FROM (
          SELECT DISTINCT ON (cm.entity_id) cm.entity_id, cm.campaign_list_id
          FROM campaign_memberships cm
          JOIN campaign_lists cl ON cl.id = cm.campaign_list_id
          WHERE cm.entity_type = 'agent'
            AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
          ORDER BY cm.entity_id, cm.added_at ASC NULLS LAST, cm.id ASC
        ) x
        WHERE a.id = x.entity_id AND a.original_campaign_list_id IS NULL
        """,
        """
        UPDATE buyers b SET original_campaign_list_id = x.campaign_list_id
        FROM (
          SELECT DISTINCT ON (cm.entity_id) cm.entity_id, cm.campaign_list_id
          FROM campaign_memberships cm
          JOIN campaign_lists cl ON cl.id = cm.campaign_list_id
          WHERE cm.entity_type = 'buyer'
            AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
          ORDER BY cm.entity_id, cm.added_at ASC NULLS LAST, cm.id ASC
        ) x
        WHERE b.id = x.entity_id AND b.original_campaign_list_id IS NULL
        """,
        """
        UPDATE leads l SET original_campaign_list_id = x.campaign_list_id
        FROM (
          SELECT DISTINCT ON (cm.entity_id) cm.entity_id, cm.campaign_list_id
          FROM campaign_memberships cm
          JOIN campaign_lists cl ON cl.id = cm.campaign_list_id
          WHERE cm.entity_type = 'lead'
            AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
          ORDER BY cm.entity_id, cm.added_at ASC NULLS LAST, cm.id ASC
        ) x
        WHERE l.id = x.entity_id AND l.original_campaign_list_id IS NULL
        """,
        """
        UPDATE agents a SET original_campaign_list_id = cl.id
        FROM campaign_lists cl
        WHERE a.original_campaign_list_id IS NULL AND cl.id = a.list_id
          AND (cl.organization_id = a.organization_id OR cl.organization_id IS NULL)
          AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
        """,
        """
        UPDATE buyers b SET original_campaign_list_id = cl.id
        FROM campaign_lists cl
        WHERE b.original_campaign_list_id IS NULL AND cl.id = b.list_id
          AND (cl.organization_id = b.organization_id OR cl.organization_id IS NULL)
          AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
        """,
        """
        UPDATE leads l SET original_campaign_list_id = cl.id
        FROM campaign_lists cl
        WHERE l.original_campaign_list_id IS NULL AND cl.id = l.list_id
          AND (cl.organization_id = l.organization_id OR cl.organization_id IS NULL)
          AND cl.campaign_role IN ('import_inventory','curated','inbound_source')
        """,

        # ── 3. Import batch accounting ──────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS campaign_import_batches (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            campaign_list_id TEXT NOT NULL REFERENCES campaign_lists(id) ON DELETE CASCADE,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead','agent','buyer')),
            acquisition_method TEXT,
            acquisition_source TEXT,
            imported_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            rows_received INTEGER NOT NULL DEFAULT 0,
            created_count INTEGER NOT NULL DEFAULT 0,
            matched_existing_count INTEGER NOT NULL DEFAULT 0,
            duplicate_count INTEGER NOT NULL DEFAULT 0,
            invalid_count INTEGER NOT NULL DEFAULT 0,
            import_request_id TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_campaign_import_batches_campaign ON campaign_import_batches(campaign_list_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_campaign_import_batches_org ON campaign_import_batches(organization_id, entity_type, created_at DESC)",

        # ── 4. Membership metadata ──────────────────────────────────────────
        "ALTER TABLE campaign_memberships ADD COLUMN IF NOT EXISTS membership_kind TEXT",
        "ALTER TABLE campaign_memberships ADD COLUMN IF NOT EXISTS import_batch_id TEXT REFERENCES campaign_import_batches(id) ON DELETE SET NULL",
        "ALTER TABLE campaign_memberships ADD COLUMN IF NOT EXISTS is_inventory_origin INTEGER NOT NULL DEFAULT 0",
        """
        DO $$ BEGIN
          IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = 'campaign_memberships'::regclass
              AND conname = 'campaign_memberships_membership_kind_check'
          ) THEN
            ALTER TABLE campaign_memberships
              ADD CONSTRAINT campaign_memberships_membership_kind_check
              CHECK (membership_kind IS NULL OR membership_kind IN
                ('original_import','rediscovery','campaign_add','source_ingest','manual','migration'));
          END IF;
        END $$
        """,
        "UPDATE campaign_memberships SET membership_kind = CASE membership_origin WHEN 'listing_rediscovery' THEN 'rediscovery' WHEN 'import' THEN 'original_import' WHEN 'source_ingest' THEN 'source_ingest' WHEN 'created' THEN 'manual' ELSE 'migration' END WHERE membership_kind IS NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_campaign_memberships_inventory_origin ON campaign_memberships(entity_type, entity_id) WHERE is_inventory_origin = 1",
        """
        UPDATE campaign_memberships cm SET is_inventory_origin = 1
        WHERE cm.id IN (
          SELECT DISTINCT ON (cm2.entity_type, cm2.entity_id) cm2.id
          FROM campaign_memberships cm2
          JOIN campaign_lists cl ON cl.id = cm2.campaign_list_id
          WHERE cm2.membership_kind = 'original_import'
            AND cm2.removed_at IS NULL
            AND cl.campaign_role IN ('import_inventory','curated')
          ORDER BY cm2.entity_type, cm2.entity_id, cm2.added_at ASC NULLS LAST, cm2.id ASC
        )
        AND NOT EXISTS (
          SELECT 1 FROM campaign_memberships cm3
          WHERE cm3.entity_type = cm.entity_type AND cm3.entity_id = cm.entity_id
            AND cm3.is_inventory_origin = 1
        )
        """,

        # ── 5. Allocation ledger ────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS allocation_batches (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead','agent','buyer')),
            campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            method TEXT NOT NULL DEFAULT 'self_pull'
                CHECK (method IN ('self_pull','manager','balanced','single_select','continuous_pull','legacy_migration')),
            requested_count INTEGER NOT NULL DEFAULT 0,
            allocated_count INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'completed'
                CHECK (status IN ('completed','partial','empty','failed')),
            filters_json TEXT,
            idempotency_key TEXT,
            notes TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_allocation_batches_idempotency ON allocation_batches(COALESCE(organization_id,''), COALESCE(entity_type,''), idempotency_key) WHERE idempotency_key IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_allocation_batches_org ON allocation_batches(organization_id, created_at DESC)",

        """
        CREATE TABLE IF NOT EXISTS work_allocations (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead','agent','buyer')),
            entity_id TEXT NOT NULL,
            campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL,
            allocation_batch_id TEXT REFERENCES allocation_batches(id) ON DELETE SET NULL,
            allocated_to_operator_id TEXT NOT NULL REFERENCES operators(id),
            allocated_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            allocated_at TEXT NOT NULL,
            method TEXT NOT NULL DEFAULT 'self_pull'
                CHECK (method IN ('self_pull','manager','balanced','single_select','continuous_pull','legacy_migration')),
            state TEXT NOT NULL DEFAULT 'active'
                CHECK (state IN ('active','returned','reassigned','relationship_established','closed')),
            closed_at TEXT,
            closed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            close_reason TEXT
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_work_allocations_active ON work_allocations(entity_type, entity_id) WHERE state = 'active'",
        "CREATE INDEX IF NOT EXISTS idx_work_allocations_operator ON work_allocations(allocated_to_operator_id, state, allocated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_work_allocations_org ON work_allocations(organization_id, entity_type, state)",
        "CREATE INDEX IF NOT EXISTS idx_work_allocations_entity ON work_allocations(entity_type, entity_id, allocated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_work_allocations_campaign ON work_allocations(campaign_list_id, state)",

        # Ownership history now records assignment purpose/source/allocation so
        # outreach responsibility and relationship ownership can be separated
        # later without reconstructing history.
        "ALTER TABLE relationship_ownership_history ADD COLUMN IF NOT EXISTS assignment_purpose TEXT",
        "ALTER TABLE relationship_ownership_history ADD COLUMN IF NOT EXISTS source_campaign_list_id TEXT REFERENCES campaign_lists(id) ON DELETE SET NULL",
        "ALTER TABLE relationship_ownership_history ADD COLUMN IF NOT EXISTS work_allocation_id TEXT REFERENCES work_allocations(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS idx_relationship_ownership_history_allocation ON relationship_ownership_history(work_allocation_id)",

        # ── 6. Central outreach/work state ──────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS contact_work_state (
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead','agent','buyer')),
            entity_id TEXT NOT NULL,
            organization_id TEXT,
            first_outreach_completed_at TEXT,
            last_completed_attempt_at TEXT,
            last_completed_outcome TEXT,
            no_contact_attempt_count INTEGER NOT NULL DEFAULT 0,
            last_attempt_at TEXT,
            manual_call_again_at TEXT,
            parked_at TEXT,
            parked_note TEXT,
            needs_review INTEGER NOT NULL DEFAULT 0,
            review_reason TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (entity_type, entity_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_contact_work_state_org ON contact_work_state(organization_id, needs_review)",
        "CREATE INDEX IF NOT EXISTS idx_contact_work_state_outcome ON contact_work_state(last_completed_outcome)",

        # ── 7. Organization allocation cap ──────────────────────────────────
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS default_allocation_cap INTEGER NOT NULL DEFAULT 100",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS continuous_allocation_enabled INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS continuous_allocation_batch_size INTEGER NOT NULL DEFAULT 10",
    ]
