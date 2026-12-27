"""
backend/db/migrations/092_relationship_campaign_foundations.py

Migration 092: Phase 1 relationship management, ownership and campaign
foundations.

What this migration does (all additive / idempotent, head: 091):

1. Relationship lifecycle
   - Normalizes agents.connection_status 'Active Deals' -> 'Active' in place
     and widens the CHECK to Cold/Nurture/Active/Dormant/Disqualified.
   - Adds buyers.relationship_status (independent of qualification and
     purchasing availability) with the conservative backfill:
       buyer-active-deals-list -> Active
       buyer-nurture-list      -> Nurture
       everything else         -> Cold
   - Adds maintenance/relationship timestamps to agents and buyers and a
     unified relationship_status_history audit table.
   - Backfills agents.relationship_established_at only from recorded
     agent_status_history transitions into Nurture/Active (never fabricated).
   - Adds call_logs.meaningful_interaction for explicit meaningful-
     conversation recording.

2. Ownership extension
   - Extends relationship_ownership_history with reason + operation_id and
     the 'lead' entity type.
   - Adds leads.assigned_representative_id (seller-prospect assignment).

3. Departments and responsibilities
   - Fixed seeded reference catalogs (departments, responsibilities),
     operators.primary_department, operator_departments and
     operator_responsibilities junctions. Existing operators stay
     unconfigured (no backfill, no access change).

4. Campaign membership
   - Polymorphic campaign_memberships table (agent/buyer/lead) with
     uniqueness on active membership and history retention on removal.
   - Backfills durable memberships from the legacy scalar list_id for
     non-system campaign lists; relationship/operational system lists are
     deliberately NOT membership sources.

5. Acquisition attribution
   - Original acquisition fields on agents/buyers/leads (method, source,
     acquiring employee, timestamp, metadata, referral fields) plus append-only
     contact_acquisition_events with evidence-key idempotency.
   - Conservative evidence-based backfill; unknown stays unknown and no
     historical timestamps/employees are fabricated.

6. Legacy system-list display names
   - Renames the user-facing "Active Deals" system-list labels to
     "Active Relationships" while preserving the stable list IDs.

Backfill classification counts are reported by
scripts/report_phase1_migration.py and documented in the PR description.
"""

from __future__ import annotations

MIGRATION_VERSION = 92
MIGRATION_NAME = "092_relationship_campaign_foundations"

_NOW_SQL = "to_char((now() AT TIME ZONE 'UTC'), 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')"

_AGENT_SYSTEM_LIST_EXCLUDED = (
    "'agent-no-answer-list'",
    "'agent-texted-back-list'",
    "'agent-callbacks-list'",
    "'agent-call-again-list'",
    "'agent-nurture-list'",
    "'agent-active-deals-list'",
)
_BUYER_SYSTEM_LIST_EXCLUDED = (
    "'buyer-active-deals-list'",
    "'buyer-nurture-list'",
    "'buyer-no-answer-list'",
    "'buyer-call-again-list'",
    "'buyer-texted-back-list'",
    "'buyer-callbacks-list'",
)
_PROSPECT_SYSTEM_LIST_EXCLUDED = (
    "'prospect-no-answer-list'",
    "'prospect-callbacks-list'",
    "'prospect-callbacks-unknown-list'",
    "'prospect-nurture-list'",
    "'prospect-call-again-list'",
    "'prospect-texted-back-list'",
    "'prospect-facebook-list'",
    "'prospect-facebook-no-answer-list'",
)


def get_migration_sql() -> list[str]:
    return [
        # â”€â”€ 1. Relationship lifecycle â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        # Agents: drop the legacy CHECK first so the normalization UPDATE can
        # write 'Active' before the widened CHECK is installed.
        "DO $$ DECLARE r record; BEGIN "
        "FOR r IN SELECT conname FROM pg_constraint "
        "WHERE conrelid = 'agents'::regclass AND contype = 'c' "
        "AND pg_get_constraintdef(oid) LIKE '%connection_status%' "
        "LOOP EXECUTE format('ALTER TABLE agents DROP CONSTRAINT %I', r.conname); END LOOP; "
        "END $$",
        "UPDATE agents SET connection_status = 'Active' WHERE connection_status = 'Active Deals'",
        "ALTER TABLE agents ADD CONSTRAINT agents_connection_status_check "
        "CHECK (connection_status IN ('Cold', 'Nurture', 'Active', 'Dormant', 'Disqualified'))",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS relationship_established_at TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS relationship_status_changed_at TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS relationship_status_reason TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS relationship_status_notes TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS next_check_in_at TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS last_meaningful_interaction_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_agents_relationship_status_changed "
        "ON agents(relationship_status_changed_at)",

        # Buyers: relationship status is independent of qualification /
        # purchasing availability. Conservative evidence-based backfill.
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS relationship_status TEXT NOT NULL DEFAULT 'Cold'",
        "UPDATE buyers SET relationship_status = CASE "
        "WHEN list_id = 'buyer-active-deals-list' THEN 'Active' "
        "WHEN list_id = 'buyer-nurture-list' THEN 'Nurture' "
        "ELSE 'Cold' END "
        "WHERE relationship_status = 'Cold' "
        "AND list_id IN ('buyer-active-deals-list', 'buyer-nurture-list')",
        "DO $$ DECLARE r record; BEGIN "
        "FOR r IN SELECT conname FROM pg_constraint "
        "WHERE conrelid = 'buyers'::regclass AND contype = 'c' "
        "AND pg_get_constraintdef(oid) LIKE '%relationship_status%' "
        "LOOP EXECUTE format('ALTER TABLE buyers DROP CONSTRAINT %I', r.conname); END LOOP; "
        "ALTER TABLE buyers ADD CONSTRAINT buyers_relationship_status_check "
        "CHECK (relationship_status IN ('Cold', 'Nurture', 'Active', 'Dormant', 'Disqualified')); "
        "END $$",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS relationship_established_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS relationship_status_changed_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS relationship_status_reason TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS relationship_status_notes TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS next_check_in_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS last_meaningful_interaction_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_buyers_relationship_status ON buyers(relationship_status)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_relationship_status_changed "
        "ON buyers(relationship_status_changed_at)",

        # Agents: established-at only from recorded funnel transitions.
        """
        UPDATE agents a
        SET relationship_established_at = sub.changed_at
        FROM (
            SELECT agent_id, MIN(changed_at) AS changed_at
            FROM agent_status_history
            WHERE to_status IN ('Nurture', 'Active', 'Active Deals')
            GROUP BY agent_id
        ) sub
        WHERE a.id = sub.agent_id
          AND a.connection_status IN ('Nurture', 'Active', 'Dormant')
          AND a.relationship_established_at IS NULL
        """,

        # Unified relationship status history.
        """
        CREATE TABLE IF NOT EXISTS relationship_status_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('agent', 'buyer')),
            entity_id TEXT NOT NULL,
            previous_status TEXT,
            new_status TEXT NOT NULL,
            reason TEXT,
            notes TEXT,
            changed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            trigger_source TEXT,
            metadata TEXT,
            previous_next_check_in_at TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_relationship_status_history_entity "
        "ON relationship_status_history(entity_type, entity_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_relationship_status_history_org "
        "ON relationship_status_history(organization_id, created_at DESC)",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS meaningful_interaction INTEGER NOT NULL DEFAULT 0",

        # â”€â”€ 2. Ownership extension â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        "DO $$ DECLARE r record; BEGIN "
        "FOR r IN SELECT conname FROM pg_constraint "
        "WHERE conrelid = 'relationship_ownership_history'::regclass AND contype = 'c' "
        "AND pg_get_constraintdef(oid) LIKE '%entity_type%' "
        "LOOP EXECUTE format('ALTER TABLE relationship_ownership_history DROP CONSTRAINT %I', r.conname); END LOOP; "
        "ALTER TABLE relationship_ownership_history ADD CONSTRAINT relationship_ownership_history_entity_type_check "
        "CHECK (entity_type IN ('agent', 'buyer', 'lead')); "
        "END $$",
        "ALTER TABLE relationship_ownership_history ADD COLUMN IF NOT EXISTS reason TEXT",
        "ALTER TABLE relationship_ownership_history ADD COLUMN IF NOT EXISTS operation_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_relationship_ownership_history_operation "
        "ON relationship_ownership_history(operation_id)",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS assigned_representative_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS idx_leads_assigned_representative_id "
        "ON leads(assigned_representative_id)",
        "CREATE INDEX IF NOT EXISTS idx_leads_org_assigned_representative "
        "ON leads(organization_id, assigned_representative_id)",

        # â”€â”€ 3. Departments and responsibilities â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        """
        CREATE TABLE IF NOT EXISTS departments (
            id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            sort_order INTEGER NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS responsibilities (
            id TEXT PRIMARY KEY,
            department_id TEXT NOT NULL REFERENCES departments(id),
            label TEXT NOT NULL,
            sort_order INTEGER NOT NULL DEFAULT 0
        )
        """,
        # Seed the fixed application catalog (mirrors core/departments.py).
        "INSERT INTO departments (id, label, sort_order) VALUES "
        "('acquisitions', 'Acquisitions', 1), "
        "('dispositions', 'Dispositions', 2), "
        "('transaction_coordination', 'Transaction Coordination', 3), "
        "('administration', 'Administration', 4) "
        "ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label, sort_order = EXCLUDED.sort_order",
        "INSERT INTO responsibilities (id, department_id, label, sort_order) VALUES "
        "('agent_outreach', 'acquisitions', 'Agent Outreach', 1), "
        "('seller_outreach', 'acquisitions', 'Seller Outreach', 2), "
        "('relationship_management', 'acquisitions', 'Relationship Management', 3), "
        "('preliminary_lead_qualification', 'acquisitions', 'Preliminary Lead Qualification', 4), "
        "('appointment_setting', 'acquisitions', 'Appointment Setting', 5), "
        "('underwriting', 'acquisitions', 'Underwriting', 6), "
        "('offer_preparation', 'acquisitions', 'Offer Preparation', 7), "
        "('offer_negotiation', 'acquisitions', 'Offer Negotiation', 8), "
        "('contract_acquisition', 'acquisitions', 'Contract Acquisition', 9), "
        "('buyer_outreach', 'dispositions', 'Buyer Outreach', 1), "
        "('buyer_qualification', 'dispositions', 'Buyer Qualification', 2), "
        "('buyer_relationship_management', 'dispositions', 'Buyer Relationship Management', 3), "
        "('deal_marketing', 'dispositions', 'Deal Marketing', 4), "
        "('buyer_negotiation', 'dispositions', 'Buyer Negotiation', 5), "
        "('assignment_coordination', 'dispositions', 'Assignment Coordination', 6), "
        "('transaction_management', 'transaction_coordination', 'Transaction Management', 1), "
        "('closing_coordination', 'transaction_coordination', 'Closing Coordination', 2), "
        "('employee_management', 'administration', 'Employee Management', 1), "
        "('operational_oversight', 'administration', 'Operational Oversight', 2) "
        "ON CONFLICT (id) DO UPDATE SET department_id = EXCLUDED.department_id, "
        "label = EXCLUDED.label, sort_order = EXCLUDED.sort_order",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS primary_department TEXT REFERENCES departments(id)",
        """
        CREATE TABLE IF NOT EXISTS operator_departments (
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            department_id TEXT NOT NULL REFERENCES departments(id),
            created_at TEXT NOT NULL,
            PRIMARY KEY (operator_id, department_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_departments_department "
        "ON operator_departments(department_id)",
        """
        CREATE TABLE IF NOT EXISTS operator_responsibilities (
            operator_id TEXT NOT NULL REFERENCES operators(id) ON DELETE CASCADE,
            responsibility_id TEXT NOT NULL REFERENCES responsibilities(id),
            created_at TEXT NOT NULL,
            PRIMARY KEY (operator_id, responsibility_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_responsibilities_responsibility "
        "ON operator_responsibilities(responsibility_id)",

        # â”€â”€ 4. Campaign membership â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        """
        CREATE TABLE IF NOT EXISTS campaign_memberships (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead', 'agent', 'buyer')),
            entity_id TEXT NOT NULL,
            campaign_list_id TEXT NOT NULL REFERENCES campaign_lists(id) ON DELETE CASCADE,
            added_at TEXT NOT NULL,
            added_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            membership_origin TEXT,
            removed_at TEXT,
            removed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            removal_reason TEXT
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_campaign_memberships_active "
        "ON campaign_memberships(entity_type, entity_id, campaign_list_id) "
        "WHERE removed_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_campaign_memberships_campaign "
        "ON campaign_memberships(campaign_list_id, entity_type) WHERE removed_at IS NULL",
        "CREATE INDEX IF NOT EXISTS idx_campaign_memberships_entity "
        "ON campaign_memberships(entity_type, entity_id, added_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_campaign_memberships_org "
        "ON campaign_memberships(organization_id, entity_type)",

        # Backfill durable memberships from the legacy scalar list_id. System
        # lists whose responsibility is relationship status or an operational
        # queue are excluded (they are not campaign memberships).
        f"""
        INSERT INTO campaign_memberships (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            added_at, added_by_operator_id, membership_origin
        )
        SELECT 'mem-backfill-agent-' || a.id, a.organization_id, 'agent', a.id,
               a.list_id, {_NOW_SQL}, NULL, 'backfill:list_id'
        FROM agents a
        JOIN campaign_lists cl ON cl.id = a.list_id
        WHERE a.list_id IS NOT NULL
          AND cl.deleted_at IS NULL
          AND (cl.list_type IS NULL OR cl.list_type = 'AGENT')
          AND cl.id NOT IN ({", ".join(_AGENT_SYSTEM_LIST_EXCLUDED)})
        ON CONFLICT DO NOTHING
        """,
        f"""
        INSERT INTO campaign_memberships (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            added_at, added_by_operator_id, membership_origin
        )
        SELECT 'mem-backfill-buyer-' || b.id, b.organization_id, 'buyer', b.id,
               b.list_id, {_NOW_SQL}, NULL, 'backfill:list_id'
        FROM buyers b
        JOIN campaign_lists cl ON cl.id = b.list_id
        WHERE b.list_id IS NOT NULL
          AND cl.deleted_at IS NULL
          AND (cl.list_type IS NULL OR cl.list_type = 'BUYER')
          AND cl.id NOT IN ({", ".join(_BUYER_SYSTEM_LIST_EXCLUDED)})
        ON CONFLICT DO NOTHING
        """,
        f"""
        INSERT INTO campaign_memberships (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            added_at, added_by_operator_id, membership_origin
        )
        SELECT 'mem-backfill-lead-' || l.id, l.organization_id, 'lead', l.id,
               l.list_id, {_NOW_SQL}, NULL, 'backfill:list_id'
        FROM leads l
        JOIN campaign_lists cl ON cl.id = l.list_id
        WHERE l.list_id IS NOT NULL
          AND cl.deleted_at IS NULL
          AND (cl.list_type IS NULL OR cl.list_type = 'PROSPECT')
          AND cl.id NOT IN ({", ".join(_PROSPECT_SYSTEM_LIST_EXCLUDED)})
        ON CONFLICT DO NOTHING
        """,

        # â”€â”€ 5. Durable acquisition attribution â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS acquisition_method TEXT NOT NULL DEFAULT 'unknown'",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS acquisition_source TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS acquired_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS acquired_at TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS acquisition_metadata TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS referring_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS referring_external TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS acquisition_method TEXT NOT NULL DEFAULT 'unknown'",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS acquisition_source TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS acquired_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS acquired_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS acquisition_metadata TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS referring_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS referring_external TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS acquisition_method TEXT NOT NULL DEFAULT 'unknown'",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS acquisition_source TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS acquired_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS acquired_at TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS acquisition_metadata TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS referring_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS referring_external TEXT",
        "CREATE INDEX IF NOT EXISTS idx_agents_acquisition_method ON agents(acquisition_method)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_acquisition_method ON buyers(acquisition_method)",
        "CREATE INDEX IF NOT EXISTS idx_leads_acquisition_method ON leads(acquisition_method)",
        "CREATE INDEX IF NOT EXISTS idx_agents_directory_origin "
        "ON agents(organization_id, acquisition_method)",

        """
        CREATE TABLE IF NOT EXISTS contact_acquisition_events (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead', 'agent', 'buyer')),
            entity_id TEXT NOT NULL,
            acquisition_method TEXT NOT NULL,
            acquisition_source TEXT,
            acquired_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            acquired_at TEXT,
            metadata TEXT,
            referring_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            referring_external TEXT,
            evidence_key TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_contact_acquisition_events_evidence "
        "ON contact_acquisition_events(entity_type, entity_id, evidence_key) "
        "WHERE evidence_key IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_contact_acquisition_events_entity "
        "ON contact_acquisition_events(entity_type, entity_id, acquired_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_contact_acquisition_events_method "
        "ON contact_acquisition_events(acquisition_method)",

        # Evidence-based acquisition backfill â€” agents.
        """
        UPDATE agents a
        SET acquisition_method = CASE
                WHEN COALESCE(a.phone_type, '') = 'directory'
                     OR EXISTS (
                         SELECT 1 FROM campaign_lists cl
                         WHERE cl.id = a.list_id AND cl.is_directory = 1
                     ) THEN 'directory_scrape'
                WHEN a.source = 'Website' THEN 'website_registration'
                WHEN a.source = 'Facebook' THEN 'inbound'
                WHEN a.source = 'Referral' THEN 'referral'
                WHEN COALESCE(a.is_scraped, 0) = 1 THEN 'listing_scrape'
                WHEN a.source IS NOT NULL AND btrim(a.source) <> '' THEN 'other'
                ELSE 'unknown'
            END,
            acquisition_source = CASE
                WHEN COALESCE(a.phone_type, '') = 'directory'
                     OR EXISTS (
                         SELECT 1 FROM campaign_lists cl
                         WHERE cl.id = a.list_id AND cl.is_directory = 1
                     ) THEN NULLIF(btrim(a.source), '')
                WHEN a.source = 'Website' THEN 'Driven By Assets'
                WHEN a.source = 'Facebook' THEN 'Facebook'
                WHEN a.source = 'Referral' THEN NULL
                WHEN COALESCE(a.is_scraped, 0) = 1 THEN NULLIF(btrim(a.source), '')
                WHEN a.source IS NOT NULL AND btrim(a.source) <> '' THEN btrim(a.source)
                ELSE NULL
            END,
            acquired_at = CASE
                WHEN COALESCE(a.phone_type, '') = 'directory'
                     OR EXISTS (
                         SELECT 1 FROM campaign_lists cl
                         WHERE cl.id = a.list_id AND cl.is_directory = 1
                     )
                     OR a.source IN ('Website', 'Facebook', 'Referral')
                     OR COALESCE(a.is_scraped, 0) = 1
                     OR (a.source IS NOT NULL AND btrim(a.source) <> '')
                THEN a.created_at
                ELSE NULL
            END
        WHERE a.acquisition_method = 'unknown'
        """,
        # Evidence-based acquisition backfill â€” buyers.
        """
        UPDATE buyers b
        SET acquisition_method = CASE
                WHEN b.source = 'public_form' THEN 'website_registration'
                WHEN b.source = 'manual' THEN 'manual_entry'
                WHEN b.source = 'facebook' THEN 'inbound'
                WHEN b.source = 'dialer' THEN 'prospect_conversion'
                WHEN b.source = 'import' THEN
                    CASE
                        WHEN COALESCE(b.origin_lead_source, '') IN
                             ('GC License', 'Contractor License', 'Permit')
                             THEN 'directory_scrape'
                        ELSE 'csv_import'
                    END
                ELSE 'unknown'
            END,
            acquisition_source = CASE
                WHEN b.source = 'public_form' THEN 'Driven By Assets'
                WHEN b.source = 'manual' THEN NULL
                WHEN b.source = 'facebook' THEN 'Facebook'
                WHEN b.source = 'dialer' THEN NULLIF(btrim(b.origin_lead_source), '')
                WHEN b.source = 'import' THEN
                    CASE
                        WHEN COALESCE(b.origin_lead_source, '') ILIKE '%propwire%'
                            THEN 'PropWire'
                        ELSE NULLIF(btrim(b.origin_lead_source), '')
                    END
                ELSE NULL
            END,
            acquired_at = CASE
                WHEN b.source IN ('public_form', 'manual', 'facebook', 'dialer', 'import')
                    THEN b.created_at
                ELSE NULL
            END
        WHERE b.acquisition_method = 'unknown'
        """,
        # Evidence-based acquisition backfill â€” leads.
        """
        UPDATE leads l
        SET acquisition_method = CASE
                WHEN l.lead_source = 'Facebook' THEN 'inbound'
                WHEN l.lead_source = 'Website' THEN 'website_registration'
                WHEN l.lead_source IN ('Zillow', 'Agent Listing') THEN 'listing_scrape'
                WHEN COALESCE(l.lead_source, '') ILIKE '%propwire%' THEN 'csv_import'
                WHEN l.lead_source = 'Other' AND l.address LIKE 'Inbound Call (%'
                    THEN 'inbound'
                WHEN l.lead_source IS NOT NULL AND btrim(l.lead_source) <> '' THEN 'other'
                ELSE 'unknown'
            END,
            acquisition_source = CASE
                WHEN l.lead_source = 'Facebook' THEN 'Facebook'
                WHEN l.lead_source = 'Website' THEN 'Driven By Assets'
                WHEN l.lead_source = 'Zillow' THEN 'Zillow'
                WHEN l.lead_source = 'Agent Listing' THEN NULL
                WHEN COALESCE(l.lead_source, '') ILIKE '%propwire%' THEN 'PropWire'
                WHEN l.lead_source = 'Other' AND l.address LIKE 'Inbound Call (%'
                    THEN 'Phone'
                WHEN l.lead_source IS NOT NULL AND btrim(l.lead_source) <> ''
                    THEN btrim(l.lead_source)
                ELSE NULL
            END,
            acquired_at = CASE
                WHEN l.lead_source IN ('Facebook', 'Website', 'Zillow', 'Agent Listing')
                     OR COALESCE(l.lead_source, '') ILIKE '%propwire%'
                     OR l.lead_source = 'Other'
                    THEN l.created_at
                ELSE NULL
            END
        WHERE l.acquisition_method = 'unknown'
        """,
        # Append original acquisition events for backfilled (non-unknown) rows.
        """
        INSERT INTO contact_acquisition_events (
            id, organization_id, entity_type, entity_id, acquisition_method,
            acquisition_source, acquired_by_operator_id, acquired_at, metadata,
            evidence_key, created_at
        )
        SELECT 'acq-backfill-agent-' || a.id, a.organization_id, 'agent', a.id,
               a.acquisition_method, a.acquisition_source, NULL, a.acquired_at,
               NULL, 'backfill:agent:' || a.id,
               COALESCE(a.acquired_at, a.created_at)
        FROM agents a
        WHERE a.acquisition_method <> 'unknown'
        ON CONFLICT DO NOTHING
        """,
        """
        INSERT INTO contact_acquisition_events (
            id, organization_id, entity_type, entity_id, acquisition_method,
            acquisition_source, acquired_by_operator_id, acquired_at, metadata,
            evidence_key, created_at
        )
        SELECT 'acq-backfill-buyer-' || b.id, b.organization_id, 'buyer', b.id,
               b.acquisition_method, b.acquisition_source, NULL, b.acquired_at,
               NULL, 'backfill:buyer:' || b.id,
               COALESCE(b.acquired_at, b.created_at)
        FROM buyers b
        WHERE b.acquisition_method <> 'unknown'
        ON CONFLICT DO NOTHING
        """,
        """
        INSERT INTO contact_acquisition_events (
            id, organization_id, entity_type, entity_id, acquisition_method,
            acquisition_source, acquired_by_operator_id, acquired_at, metadata,
            evidence_key, created_at
        )
        SELECT 'acq-backfill-lead-' || l.id, l.organization_id, 'lead', l.id,
               l.acquisition_method, l.acquisition_source, NULL, l.acquired_at,
               NULL, 'backfill:lead:' || l.id,
               COALESCE(l.acquired_at, l.created_at)
        FROM leads l
        WHERE l.acquisition_method <> 'unknown'
        ON CONFLICT DO NOTHING
        """,

        # â”€â”€ 6. Legacy system-list display labels â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        "UPDATE campaign_lists SET name = 'Agent: Active Relationships' "
        "WHERE id = 'agent-active-deals-list'",
        "UPDATE campaign_lists SET name = 'Buyer: Active Relationships' "
        "WHERE id = 'buyer-active-deals-list'",
    ]

