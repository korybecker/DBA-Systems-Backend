"""
backend/db/migrations/072_sms_message_batch_flag.py

Migration 072: distinguish batch blasts from 1:1 sends on SMS messages.

The Messages rail hides outbound-only threads so unanswered batch blasts
(hundreds of recipients per send) cannot flood the feed. Product rule: a
thread with at least one 1:1 cold text is visible immediately, while a
batch-only thread stays in the feed only after the contact replies.

`sms_messages.is_batch` records that origin per message. The 1:1 send path
never passes a template key; the batch task does, and the analytics mirror
(message_logs) persists it. Historical rows are therefore backfilled from
message_logs by MessageSid: an outbound SMS mirrored with a non-null
template_key came from a batch. Custom-body batch sends carry no template
key and cannot be distinguished from 1:1 sends retroactively, so they stay
at the default 0.

is_batch is INTEGER 0/1 to match the repo's boolean column convention.
"""

MIGRATION_VERSION = 72
MIGRATION_NAME = "072_sms_message_batch_flag"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE sms_messages ADD COLUMN IF NOT EXISTS is_batch INTEGER NOT NULL DEFAULT 0",
        # Join support for the backfill below (and any sid -> analytics lookup).
        "CREATE INDEX IF NOT EXISTS idx_message_logs_sid ON message_logs(message_sid)",
        # Backfill: every outbound message whose analytics mirror carries a
        # template_key was sent by the batch task. Re-runnable — already
        # flagged rows are skipped by the is_batch = 0 guard.
        """
        UPDATE sms_messages m
        SET is_batch = 1
        WHERE m.direction = 'outbound'
          AND m.is_batch = 0
          AND m.message_sid IS NOT NULL
          AND EXISTS (
              SELECT 1
              FROM message_logs ml
              WHERE ml.message_sid = m.message_sid
                AND ml.channel = 'sms'
                AND ml.template_key IS NOT NULL
          )
        """,
        # The rail's per-conversation visibility probe looks for a 1:1
        # outbound message; a partial index keeps that EXISTS cheap.
        "CREATE INDEX IF NOT EXISTS idx_sms_messages_conv_1to1_outbound "
        "ON sms_messages(conversation_id) "
        "WHERE direction = 'outbound' AND is_batch = 0",
    ]
