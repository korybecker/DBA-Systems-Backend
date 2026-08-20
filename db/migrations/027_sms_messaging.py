"""
backend/db/migrations/027_sms_messaging.py

Migration 027: SMS messaging service (backend/sms/).

Adds the conversation/message tables for the 1:1 and batch texting feature:
- sms_conversations: one row per phone conversation with one contact
  (agent OR prospect OR buyer OR unknown). status='closed' == the contact
  opted out; opted_out_at / opted_in_at track the keyword flips.
- sms_messages: per-direction messages, replay-safe on Twilio MessageSid.
- sms_conversation_reads: per-operator read cursors for the unread badges.

Also FIXES the phantom do_not_contact column: opt_out_by_phone already
writes it on leads but no migration ever created it. The column is added to
leads/agents/buyers here so outbound texting and dialing can enforce it.
message_logs (migration 002) stays the ANALYTICS log — conversation state
lives in these tables, not message_logs.
"""

MIGRATION_VERSION = 27
MIGRATION_NAME = "027_sms_messaging"


def get_migration_sql() -> list[str]:
    return [
        # Thread = one phone conversation with one contact
        # (agent OR prospect OR buyer OR unknown).
        """
        CREATE TABLE IF NOT EXISTS sms_conversations (
          id TEXT PRIMARY KEY,
          organization_id TEXT,
          entity_kind TEXT NOT NULL CHECK (entity_kind IN ('agent','prospect','buyer','unknown')),
          entity_id TEXT,
          contact_phone TEXT NOT NULL,
          contact_name TEXT,
          status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','closed')),
          opted_out_at TEXT,
          opted_in_at TEXT,
          last_message_at TEXT NOT NULL,
          created_at TEXT NOT NULL,
          deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_conversations_org_kind ON sms_conversations(organization_id, entity_kind)",
        "CREATE INDEX IF NOT EXISTS idx_sms_conversations_last ON sms_conversations(last_message_at DESC)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sms_conversations_entity ON sms_conversations(organization_id, entity_kind, entity_id) WHERE entity_id IS NOT NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sms_conversations_unknown_phone ON sms_conversations(organization_id, contact_phone) WHERE entity_kind='unknown'",
        """
        CREATE TABLE IF NOT EXISTS sms_messages (
          id TEXT PRIMARY KEY,
          conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
          direction TEXT NOT NULL CHECK (direction IN ('inbound','outbound')),
          body TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'sent' CHECK (status IN ('sent','delivered','failed')),
          message_sid TEXT,
          operator_id TEXT,
          created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_messages_conv ON sms_messages(conversation_id, created_at)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sms_messages_sid ON sms_messages(message_sid) WHERE message_sid IS NOT NULL",
        # FIX phantom column: opt_out_by_phone already writes do_not_contact
        # on leads but no migration ever created it.
        "ALTER TABLE leads   ADD COLUMN IF NOT EXISTS do_not_contact INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE agents  ADD COLUMN IF NOT EXISTS do_not_contact INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE buyers  ADD COLUMN IF NOT EXISTS do_not_contact INTEGER NOT NULL DEFAULT 0",
        """
        CREATE TABLE IF NOT EXISTS sms_conversation_reads (
          conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
          operator_id TEXT NOT NULL,
          last_read_message_at TEXT NOT NULL,
          PRIMARY KEY (conversation_id, operator_id)
        )
        """,
    ]
