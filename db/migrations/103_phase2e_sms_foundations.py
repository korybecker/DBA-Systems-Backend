"""
backend/db/migrations/103_phase2e_sms_foundations.py

Phase 2E-1 additive schema foundations for SMS attribution, organization-safe
identity, durable dispatch idempotency, provider status evidence, batch
attribution, response-cycle timing, and configurable response SLAs.

Migrations 094-102 are already production-applied and are intentionally left
untouched. Every statement here is additive/idempotent and starts after the
Phase 2D head (102).
"""

from __future__ import annotations

MIGRATION_VERSION = 103
MIGRATION_NAME = "phase2e_sms_foundations"


def get_migration_sql() -> list[str]:
    return [stmt.strip() for stmt in r"""
    -- ── Conversation interaction timestamps (response views/read models) ──
    ALTER TABLE sms_conversations
        ADD COLUMN IF NOT EXISTS last_inbound_at TEXT,
        ADD COLUMN IF NOT EXISTS last_outbound_at TEXT,
        ADD COLUMN IF NOT EXISTS last_human_outbound_at TEXT;

    -- ── Message-level identity, attribution, dispatch and delivery evidence ──
    ALTER TABLE sms_messages
        ADD COLUMN IF NOT EXISTS organization_id TEXT,
        ADD COLUMN IF NOT EXISTS from_phone TEXT,
        ADD COLUMN IF NOT EXISTS from_phone_key TEXT,
        ADD COLUMN IF NOT EXISTS to_phone TEXT,
        ADD COLUMN IF NOT EXISTS to_phone_key TEXT,
        ADD COLUMN IF NOT EXISTS company_number TEXT,
        ADD COLUMN IF NOT EXISTS company_number_sid TEXT,
        ADD COLUMN IF NOT EXISTS sender_operator_id TEXT,
        ADD COLUMN IF NOT EXISTS origin TEXT DEFAULT 'manual',
        ADD COLUMN IF NOT EXISTS classification TEXT,
        ADD COLUMN IF NOT EXISTS batch_id TEXT,
        ADD COLUMN IF NOT EXISTS template_key TEXT,
        ADD COLUMN IF NOT EXISTS client_request_id TEXT,
        ADD COLUMN IF NOT EXISTS reply_to_message_id TEXT,
        ADD COLUMN IF NOT EXISTS retry_of_message_id TEXT,
        ADD COLUMN IF NOT EXISTS provider_status TEXT,
        ADD COLUMN IF NOT EXISTS status_updated_at TEXT,
        ADD COLUMN IF NOT EXISTS error_code TEXT;

    UPDATE sms_messages m
    SET organization_id = c.organization_id
    FROM sms_conversations c
    WHERE m.conversation_id = c.id
      AND m.organization_id IS NULL;

    UPDATE sms_messages
    SET origin = CASE
        WHEN direction = 'inbound' THEN 'inbound'
        WHEN is_batch = 1 THEN 'batch'
        ELSE 'manual'
    END
    WHERE origin IS NULL;

    UPDATE sms_messages m
    SET sender_operator_id = o.id
    FROM operators o
    WHERE m.sender_operator_id IS NULL
      AND m.operator_id IS NOT NULL
      AND o.username = m.operator_id
      AND (m.organization_id IS NULL OR o.organization_id = m.organization_id);

    UPDATE sms_messages
    SET provider_status = COALESCE(provider_status, status),
        status_updated_at = COALESCE(status_updated_at, created_at)
    WHERE provider_status IS NULL;

    UPDATE sms_conversations c
    SET last_inbound_at = agg.last_inbound_at,
        last_outbound_at = agg.last_outbound_at,
        last_human_outbound_at = agg.last_human_outbound_at
    FROM (
        SELECT conversation_id,
               MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_at,
               MAX(created_at) FILTER (WHERE direction = 'outbound') AS last_outbound_at,
               MAX(created_at) FILTER (
                   WHERE direction = 'outbound' AND is_batch = 0
               ) AS last_human_outbound_at
        FROM sms_messages
        GROUP BY conversation_id
    ) agg
    WHERE c.id = agg.conversation_id;

    -- The normalized status keeps queued while a pre-dispatch claim is in
    -- flight, and provider_status preserves the raw Twilio lifecycle value.
    ALTER TABLE sms_messages DROP CONSTRAINT IF EXISTS sms_messages_status_check;
    ALTER TABLE sms_messages
        ADD CONSTRAINT sms_messages_status_check
        CHECK (status IN ('queued', 'accepted', 'sent', 'delivered', 'failed', 'undelivered'));

    CREATE UNIQUE INDEX IF NOT EXISTS uq_sms_messages_org_client_request
        ON sms_messages (organization_id, client_request_id)
        WHERE client_request_id IS NOT NULL;

    CREATE INDEX IF NOT EXISTS idx_sms_messages_conversation_created
        ON sms_messages (conversation_id, created_at DESC);
    CREATE INDEX IF NOT EXISTS idx_sms_messages_org_direction_created
        ON sms_messages (organization_id, direction, created_at DESC);
    CREATE INDEX IF NOT EXISTS idx_sms_messages_batch
        ON sms_messages (batch_id) WHERE batch_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS idx_sms_conversations_org_entity
        ON sms_conversations (organization_id, entity_kind, entity_id);
    CREATE INDEX IF NOT EXISTS idx_sms_conversations_org_last_message
        ON sms_conversations (organization_id, last_message_at DESC);

    -- ── Durable provider delivery status event evidence ──
    CREATE TABLE IF NOT EXISTS sms_message_status_events (
        id TEXT PRIMARY KEY,
        organization_id TEXT,
        conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
        message_id TEXT NOT NULL REFERENCES sms_messages(id) ON DELETE CASCADE,
        message_sid TEXT,
        provider_status TEXT NOT NULL,
        normalized_status TEXT NOT NULL,
        error_code TEXT,
        occurred_at TEXT,
        received_at TEXT NOT NULL
    );

    CREATE UNIQUE INDEX IF NOT EXISTS uq_sms_status_event_provider
        ON sms_message_status_events (message_id, provider_status, COALESCE(error_code, ''));

    CREATE INDEX IF NOT EXISTS idx_sms_status_events_message
        ON sms_message_status_events (message_id, received_at ASC);

    -- ── Durable batch + recipient attribution ──
    CREATE TABLE IF NOT EXISTS sms_batches (
        id TEXT PRIMARY KEY,
        organization_id TEXT NOT NULL,
        created_by_operator_id TEXT,
        created_by_username TEXT,
        template_key TEXT,
        body_preview TEXT,
        source_list_ids TEXT,
        total_recipients INTEGER NOT NULL DEFAULT 0,
        queued_count INTEGER NOT NULL DEFAULT 0,
        skipped_count INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL DEFAULT 'queued',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS sms_batch_recipients (
        id TEXT PRIMARY KEY,
        batch_id TEXT NOT NULL REFERENCES sms_batches(id) ON DELETE CASCADE,
        organization_id TEXT NOT NULL,
        entity_kind TEXT,
        entity_id TEXT,
        phone TEXT,
        status TEXT NOT NULL DEFAULT 'queued',
        skip_reason TEXT,
        message_id TEXT REFERENCES sms_messages(id) ON DELETE SET NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_sms_batch_recipients_batch
        ON sms_batch_recipients (batch_id);

    -- ── Conversation identity correction audit ──
    CREATE TABLE IF NOT EXISTS sms_conversation_identity_history (
        id TEXT PRIMARY KEY,
        organization_id TEXT NOT NULL,
        conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
        event_type TEXT NOT NULL,
        previous_entity_kind TEXT,
        previous_entity_id TEXT,
        new_entity_kind TEXT,
        new_entity_id TEXT,
        previous_phone TEXT,
        new_phone TEXT,
        actor_operator_id TEXT,
        reason TEXT,
        metadata TEXT,
        created_at TEXT NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_sms_identity_history_conversation
        ON sms_conversation_identity_history (conversation_id, created_at DESC);

    ALTER TABLE sms_conversation_assignment_history
        ADD COLUMN IF NOT EXISTS assignment_reason TEXT;

    -- ── Response-cycle timing + response SLA configuration ──
    ALTER TABLE communication_obligations
        ADD COLUMN IF NOT EXISTS cycle_started_at TEXT,
        ADD COLUMN IF NOT EXISTS first_response_message_id TEXT;

    UPDATE communication_obligations
    SET cycle_started_at = COALESCE(cycle_started_at, first_required_attention_at)
    WHERE kind = 'message_response' AND cycle_started_at IS NULL;

    CREATE INDEX IF NOT EXISTS idx_comm_obligations_message_response_open
        ON communication_obligations (organization_id, conversation_id, state)
        WHERE kind = 'message_response';

    CREATE INDEX IF NOT EXISTS idx_comm_obligations_message_response_phone
        ON communication_obligations (organization_id, phone_key)
        WHERE kind = 'message_response' AND state = 'needs_response';

    CREATE TABLE IF NOT EXISTS sms_response_settings (
        organization_id TEXT PRIMARY KEY REFERENCES organizations(id) ON DELETE CASCADE,
        overdue_monitoring_enabled INTEGER NOT NULL DEFAULT 1,
        timezone TEXT NOT NULL DEFAULT 'America/New_York',
        business_days TEXT NOT NULL DEFAULT '1,2,3,4,5',
        business_start_minutes INTEGER NOT NULL DEFAULT 540,
        business_end_minutes INTEGER NOT NULL DEFAULT 1020,
        response_threshold_minutes INTEGER NOT NULL DEFAULT 120,
        updated_by_operator_id TEXT,
        updated_at TEXT NOT NULL
    );
    """.split(";") if stmt.strip()]
