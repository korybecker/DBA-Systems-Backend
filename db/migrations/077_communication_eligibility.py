"""
backend/db/migrations/077_communication_eligibility.py

Migration 077:
Centralizes outbound communication eligibility and suppression.

Adds:
- communication_suppressions: canonical, address-keyed suppression records
  (email / sms / call / all) with reason, source, scope, timestamps, and an
  explicit revoke timestamp so an opt-in can restore eligibility without
  deleting the historical opt-out. organization_id NULL means shared/global
  scope (shared buyer pool + CAN-SPAM global email unsubscribe).
- communication_consents: durable evidence of consent/revocation kept
  separate from the existence of a phone/email and never inferred from
  skip-traced records.
- blast_recipients.suppressed_at / suppressed_reason / suppressed_source and
  a widened status CHECK including 'suppressed'.
- blast_queue.suppressed_count for reporting.
- marketing_sends.suppressed_at / suppressed_reason (status CHECK already
  carries 'skipped' from migration 047).

Backfills existing opt-out records into communication_suppressions so
historical opt-outs survive reimports and duplicate records:
- leads/agents/buyers.do_not_contact -> channel 'all' (phone + email keys)
- buyers.email_subscribed = 0 -> channel 'email' (marketing scope)
- email_unsubscribes -> channel 'email' (marketing scope)
- closed/opted-out sms_conversations -> channel 'all' (phone key)

Every statement is idempotent / re-runnable (IF NOT EXISTS, ON CONFLICT DO
NOTHING, deterministic backfill ids).
"""

from __future__ import annotations

MIGRATION_VERSION = 77
MIGRATION_NAME = "communication_eligibility"

# ISO-8601 UTC timestamp without relying on the session TimeZone formatting of
# NOW()::text (which renders a space separator and breaks lexical comparisons).
_NOW_ISO = (
    "to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS') || '+00:00'"
)


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS communication_suppressions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            organization_scope TEXT NOT NULL DEFAULT '',
            channel TEXT NOT NULL DEFAULT 'all'
                CHECK (channel IN ('all', 'email', 'sms', 'call')),
            scope TEXT NOT NULL DEFAULT 'all'
                CHECK (scope IN ('all', 'marketing')),
            address_key TEXT NOT NULL,
            reason TEXT NOT NULL,
            source TEXT,
            source_entity_type TEXT,
            source_entity_id TEXT,
            created_by TEXT,
            created_at TEXT NOT NULL,
            expires_at TEXT,
            revoked_at TEXT,
            revoked_by TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_communication_suppressions_lookup
            ON communication_suppressions(address_key, channel);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_communication_suppressions_org
            ON communication_suppressions(organization_id);
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_communication_suppressions_active
            ON communication_suppressions(channel, address_key, organization_scope)
            WHERE revoked_at IS NULL;
        """,
        """
        CREATE TABLE IF NOT EXISTS communication_consents (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            channel TEXT NOT NULL
                CHECK (channel IN ('email', 'sms', 'call')),
            address_key TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'granted'
                CHECK (status IN ('granted', 'revoked')),
            source TEXT NOT NULL,
            evidence TEXT,
            entity_type TEXT,
            entity_id TEXT,
            granted_at TEXT NOT NULL,
            revoked_at TEXT,
            created_by TEXT,
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_communication_consents_lookup
            ON communication_consents(address_key, channel, created_at DESC);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_communication_consents_org
            ON communication_consents(organization_id);
        """,
        # ── Buyer blast reporting columns ────────────────────────────────
        "ALTER TABLE blast_recipients ADD COLUMN IF NOT EXISTS suppressed_at TEXT",
        "ALTER TABLE blast_recipients ADD COLUMN IF NOT EXISTS suppressed_reason TEXT",
        "ALTER TABLE blast_recipients ADD COLUMN IF NOT EXISTS suppressed_source TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS suppressed_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS failed_count INTEGER NOT NULL DEFAULT 0",
        """
        DO $$
        BEGIN
            ALTER TABLE blast_recipients DROP CONSTRAINT IF EXISTS blast_recipients_status_check;
            ALTER TABLE blast_recipients ADD CONSTRAINT blast_recipients_status_check
                CHECK (status IN ('queued', 'sent', 'failed', 'suppressed'));
        END $$;
        """,
        # ── Marketing reporting columns ──────────────────────────────────
        "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS suppressed_at TEXT",
        "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS suppressed_reason TEXT",
        # ── Backfill: do_not_contact phone keys -> channel 'all' ─────────
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-dnc-lead-phone-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               owner_phone_key,
               'do_not_contact', 'legacy_backfill',
               'prospect', id,
               {_NOW_ISO}
        FROM leads
        WHERE COALESCE(do_not_contact, 0) = 1
          AND owner_phone_key IS NOT NULL
          AND length(owner_phone_key) = 10
        ON CONFLICT DO NOTHING;
        """,
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-dnc-agent-phone-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               phone_key,
               'do_not_contact', 'legacy_backfill',
               'agent', id,
               {_NOW_ISO}
        FROM agents
        WHERE COALESCE(do_not_contact, 0) = 1
          AND phone_key IS NOT NULL
          AND length(phone_key) = 10
        ON CONFLICT DO NOTHING;
        """,
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-dnc-buyer-phone-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               phone_key,
               'do_not_contact', 'legacy_backfill',
               'buyer', id,
               {_NOW_ISO}
        FROM buyers
        WHERE COALESCE(do_not_contact, 0) = 1
          AND phone_key IS NOT NULL
          AND length(phone_key) = 10
        ON CONFLICT DO NOTHING;
        """,
        # do_not_contact email keys (buyers/agents; leads owner_email when set)
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-dnc-buyer-email-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               LOWER(BTRIM(email)),
               'do_not_contact', 'legacy_backfill',
               'buyer', id,
               {_NOW_ISO}
        FROM buyers
        WHERE COALESCE(do_not_contact, 0) = 1
          AND email IS NOT NULL AND BTRIM(email) <> ''
          AND email LIKE '%@%'
        ON CONFLICT DO NOTHING;
        """,
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-dnc-agent-email-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               LOWER(BTRIM(email)),
               'do_not_contact', 'legacy_backfill',
               'agent', id,
               {_NOW_ISO}
        FROM agents
        WHERE COALESCE(do_not_contact, 0) = 1
          AND email IS NOT NULL AND BTRIM(email) <> ''
          AND email LIKE '%@%'
        ON CONFLICT DO NOTHING;
        """,
        # buyers.email_subscribed = 0 -> marketing-scope email suppression
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-unsub-buyer-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'email', 'marketing',
               LOWER(BTRIM(email)),
               'email_unsubscribe', 'legacy_backfill',
               'buyer', id,
               COALESCE(email_status_changed_at, {_NOW_ISO})
        FROM buyers
        WHERE COALESCE(email_subscribed, 1) = 0
          AND email IS NOT NULL AND BTRIM(email) <> ''
          AND email LIKE '%@%'
        ON CONFLICT DO NOTHING;
        """,
        # CAN-SPAM global unsubscribe list -> global marketing-scope suppression
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-unsub-email-' || id,
               NULL,
               '',
               'email', 'marketing',
               LOWER(BTRIM(email)),
               COALESCE(NULLIF(reason, ''), 'email_unsubscribe'),
               'email_unsubscribes_backfill',
               NULL, NULL,
               COALESCE(created_at, {_NOW_ISO})
        FROM email_unsubscribes
        WHERE email IS NOT NULL AND BTRIM(email) <> ''
          AND email LIKE '%@%'
        ON CONFLICT DO NOTHING;
        """,
        # Closed/opted-out SMS conversations -> hard phone suppression
        f"""
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, source_entity_type, source_entity_id,
            created_at
        )
        SELECT 'suppress-sms-conv-' || id,
               organization_id,
               COALESCE(organization_id, ''),
               'all', 'all',
               contact_phone_key,
               'sms_opt_out', 'sms_conversations_backfill',
               entity_kind, entity_id,
               COALESCE(opted_out_at, {_NOW_ISO})
        FROM sms_conversations
        WHERE (status = 'closed' OR opted_out_at IS NOT NULL)
          AND contact_phone_key IS NOT NULL
          AND length(contact_phone_key) = 10
        ON CONFLICT DO NOTHING;
        """,
    ]
