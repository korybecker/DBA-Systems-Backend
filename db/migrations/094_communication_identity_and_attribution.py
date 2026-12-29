"""
backend/db/migrations/094_communication_identity_and_attribution.py

Migration 094: Phase 2A communication foundations (identity, attribution,
tenant number mapping, classifications, intake exceptions).

Why:
- Phase 2 centralizes Calls and Messages around stable communication history,
  phone identity, responsibility, and attribution. Existing call_logs rows
  capture only a provider SID, duration, disposition, and legacy username, so
  they cannot safely power organization-scoped history, unknown-caller work,
  response-time metrics, or historical ownership evidence.
- Unknown inbound communications currently rely on implicit DEFAULT_ORG_ID
  fallbacks. New mappings and a restricted intake-exception table let future
  milestones resolve tenants from the receiving number/messaging service and
  quarantine unresolved events instead of cross-tenant pollution.

What this migration does (all additive and idempotent):
- Extends call_logs with organization, phone snapshots, provider lifecycle,
  actor UUIDs, ownership-at-call snapshot, business outcome fields, and
  campaign context. Legacy columns stay intact for compatibility.
- Backfills only verifiable historical data: organization from linked entity,
  and username -> operator UUID where exactly one operator matches.
- Adds organization_communication_numbers, contact_phone_associations,
  communication_phone_classifications, and communication_intake_exceptions.
- Does NOT create obligations/routing behavior or change telephony paths.

Head: 093.
"""

from __future__ import annotations

MIGRATION_VERSION = 94
MIGRATION_NAME = "094_communication_identity_and_attribution"

CALL_OUTCOMES_SQL = (
    "'no_answer', 'voicemail', 'busy', 'failed', 'wrong_number', "
    "'brief_contact', 'productive_conversation', 'requested_callback', "
    "'not_interested', 'do_not_contact'"
)

PROVIDER_STATUSES_SQL = (
    "'queued', 'initiated', 'ringing', 'in_progress', 'completed', "
    "'missed', 'busy', 'no_answer', 'failed', 'canceled'"
)


def get_migration_sql() -> list[str]:
    return [
        # ── call_logs attribution + activity snapshots ───────────────────
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS organization_id TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS contact_phone TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS contact_phone_key TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS contact_name_snapshot TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS from_phone_key TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS to_phone_key TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS provider_status TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS answered_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS ended_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS initiated_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS answered_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS relationship_owner_operator_id_at_call TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS business_outcome TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS business_outcome_source TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outcome_recorded_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outcome_recorded_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS context_list_id TEXT",
        f"""
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'call_logs_business_outcome_check'
            ) THEN
                ALTER TABLE call_logs ADD CONSTRAINT call_logs_business_outcome_check
                CHECK (business_outcome IS NULL OR business_outcome IN ({CALL_OUTCOMES_SQL}));
            END IF;
        END $$;
        """,
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'call_logs_business_outcome_source_check'
            ) THEN
                ALTER TABLE call_logs ADD CONSTRAINT call_logs_business_outcome_source_check
                CHECK (business_outcome_source IS NULL
                       OR business_outcome_source IN ('employee', 'provider', 'system'));
            END IF;
        END $$;
        """,
        f"""
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'call_logs_provider_status_check'
            ) THEN
                ALTER TABLE call_logs ADD CONSTRAINT call_logs_provider_status_check
                CHECK (provider_status IS NULL OR provider_status IN ({PROVIDER_STATUSES_SQL}));
            END IF;
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS idx_call_logs_organization_id ON call_logs(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_org_created "
        "ON call_logs(organization_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_contact_phone_key ON call_logs(contact_phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_from_phone_key ON call_logs(from_phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_to_phone_key ON call_logs(to_phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_business_outcome ON call_logs(business_outcome)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_initiated_by ON call_logs(initiated_by_operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_answered_by ON call_logs(answered_by_operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_context_list_id ON call_logs(context_list_id)",

        # ── Verifiable historical backfill (never fabricate attribution) ──
        """
        UPDATE call_logs cl
        SET organization_id = COALESCE(
            (SELECT l.organization_id FROM leads l WHERE l.id = cl.lead_id),
            (SELECT a.organization_id FROM agents a WHERE a.id = cl.agent_id),
            (SELECT b.organization_id FROM buyers b WHERE b.id = cl.buyer_id)
        )
        WHERE cl.organization_id IS NULL
          AND (
            cl.lead_id IS NOT NULL OR cl.agent_id IS NOT NULL OR cl.buyer_id IS NOT NULL
          )
        """,
        # Outbound legacy operator_id = the calling employee. Map only when a
        # single operator matches within the call's organization.
        """
        UPDATE call_logs cl
        SET initiated_by_operator_id = (
            SELECT o.id FROM operators o
            WHERE LOWER(o.username) = LOWER(cl.operator_id)
              AND (cl.organization_id IS NULL OR o.organization_id = cl.organization_id)
            LIMIT 1
        )
        WHERE cl.initiated_by_operator_id IS NULL
          AND cl.direction = 'outbound'
          AND cl.operator_id IS NOT NULL
          AND (
            SELECT COUNT(*) FROM operators o
            WHERE LOWER(o.username) = LOWER(cl.operator_id)
              AND (cl.organization_id IS NULL OR o.organization_id = cl.organization_id)
          ) = 1
        """,
        # Inbound legacy operator_id = the accepting employee. Same
        # unambiguous mapping. Missed inbound rows keep NULL.
        """
        UPDATE call_logs cl
        SET answered_by_operator_id = (
            SELECT o.id FROM operators o
            WHERE LOWER(o.username) = LOWER(cl.operator_id)
              AND (cl.organization_id IS NULL OR o.organization_id = cl.organization_id)
            LIMIT 1
        )
        WHERE cl.answered_by_operator_id IS NULL
          AND cl.direction = 'inbound'
          AND cl.operator_id IS NOT NULL
          AND (
            SELECT COUNT(*) FROM operators o
            WHERE LOWER(o.username) = LOWER(cl.operator_id)
              AND (cl.organization_id IS NULL OR o.organization_id = cl.organization_id)
          ) = 1
        """,

        # ── Organization-owned inbound numbers / messaging services ───────
        """
        CREATE TABLE IF NOT EXISTS organization_communication_numbers (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            phone TEXT,
            phone_key TEXT,
            messaging_service_sid TEXT,
            label TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT,
            deleted_at TEXT,
            CHECK (phone_key IS NOT NULL OR messaging_service_sid IS NOT NULL)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_org_comm_numbers_org "
        "ON organization_communication_numbers(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_org_comm_numbers_phone_key "
        "ON organization_communication_numbers(phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_org_comm_numbers_service_sid "
        "ON organization_communication_numbers(messaging_service_sid)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_org_comm_numbers_active_phone "
        "ON organization_communication_numbers(phone_key) "
        "WHERE deleted_at IS NULL AND is_active = 1 AND phone_key IS NOT NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_org_comm_numbers_active_service "
        "ON organization_communication_numbers(messaging_service_sid) "
        "WHERE deleted_at IS NULL AND is_active = 1 "
        "AND messaging_service_sid IS NOT NULL",

        # ── Explicit phone <-> contact associations ───────────────────────
        """
        CREATE TABLE IF NOT EXISTS contact_phone_associations (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            phone_key TEXT NOT NULL,
            phone TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('agent', 'buyer', 'lead')),
            entity_id TEXT NOT NULL,
            label TEXT,
            source TEXT NOT NULL DEFAULT 'manual'
                CHECK (source IN ('manual', 'auto_confirmed', 'import')),
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_contact_phone_assoc_org_phone "
        "ON contact_phone_associations(organization_id, phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_contact_phone_assoc_entity "
        "ON contact_phone_associations(entity_type, entity_id)",
        "CREATE INDEX IF NOT EXISTS idx_contact_phone_assoc_deleted_at "
        "ON contact_phone_associations(deleted_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_contact_phone_assoc_active "
        "ON contact_phone_associations(organization_id, phone_key, entity_type, entity_id) "
        "WHERE deleted_at IS NULL",

        # ── Persistent number classifications (DNC stays in suppressions) ──
        """
        CREATE TABLE IF NOT EXISTS communication_phone_classifications (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            phone_key TEXT NOT NULL,
            classification TEXT NOT NULL
                CHECK (classification IN ('spam', 'wrong_number', 'vendor', 'unrelated')),
            entity_type TEXT CHECK (entity_type IS NULL OR entity_type IN ('agent', 'buyer', 'lead')),
            entity_id TEXT,
            notes TEXT,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT,
            cleared_at TEXT,
            cleared_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_phone_class_org_phone "
        "ON communication_phone_classifications(organization_id, phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_comm_phone_class_active "
        "ON communication_phone_classifications(organization_id, phone_key, classification) "
        "WHERE cleared_at IS NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_phone_class_active "
        "ON communication_phone_classifications("
        "organization_id, phone_key, classification, "
        "COALESCE(entity_type, ''), COALESCE(entity_id, '')) "
        "WHERE cleared_at IS NULL",

        # ── Restricted operational exception queue for unresolved intake ──
        """
        CREATE TABLE IF NOT EXISTS communication_intake_exceptions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            channel TEXT NOT NULL CHECK (channel IN ('call', 'sms', 'email')),
            provider_sid TEXT,
            from_phone TEXT,
            from_phone_key TEXT,
            to_phone TEXT,
            to_phone_key TEXT,
            messaging_service_sid TEXT,
            reason TEXT NOT NULL,
            payload TEXT,
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'resolved', 'dismissed')),
            resolution_note TEXT,
            resolved_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            resolved_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_intake_exceptions_org_created "
        "ON communication_intake_exceptions(organization_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_comm_intake_exceptions_status "
        "ON communication_intake_exceptions(status)",
        "CREATE INDEX IF NOT EXISTS idx_comm_intake_exceptions_sid "
        "ON communication_intake_exceptions(channel, provider_sid)",
    ]
