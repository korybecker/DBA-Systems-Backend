"""
backend/db/migrations/052_sms_media.py

Migration 052: SMS/MMS media (image) support for the Messaging Service.

Inbound/outbound image MMS is stored separately from the text body so a thread
can render attachments without bloating the single body column:

- sms_messages.num_media: how many attachments a message carried, stamped at
  webhook-insert time (before the background download finishes). The UI uses it
  to show a placeholder/skeleton until the sms_message_media rows land.
- sms_message_media: one row per stored attachment. r2_key points at the object
  in the shared contract bucket; the backend streams it through an authenticated
  endpoint (the bucket is never exposed directly).
- sms_media_uploads: short-lived staging rows for outbound uploads that have not
  yet been attached to a message. The send path claims them (inserts the
  sms_message_media row) and deletes the staging row.

Idempotent per the migration contract (ALTER ... IF NOT EXISTS / CREATE ... IF
NOT EXISTS), so a re-run is a no-op.
"""

from __future__ import annotations

MIGRATION_VERSION = 52
MIGRATION_NAME = "sms_media"


def get_migration_sql() -> list[str]:
    return [
        # Attachment count on the message row (0 for plain SMS). Stamped at
        # insert time from Twilio's NumMedia so the UI can show a pending
        # placeholder before the background download stores the bytes.
        "ALTER TABLE sms_messages ADD COLUMN IF NOT EXISTS num_media INTEGER NOT NULL DEFAULT 0",
        """
        CREATE TABLE IF NOT EXISTS sms_message_media (
          id TEXT PRIMARY KEY,
          message_id TEXT NOT NULL REFERENCES sms_messages(id) ON DELETE CASCADE,
          ordinal INTEGER NOT NULL,
          r2_key TEXT NOT NULL,
          content_type TEXT NOT NULL,
          byte_size INTEGER NOT NULL,
          filename TEXT,
          created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_message_media_message ON sms_message_media(message_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sms_message_media_msg_ord ON sms_message_media(message_id, ordinal)",
        """
        CREATE TABLE IF NOT EXISTS sms_media_uploads (
          id TEXT PRIMARY KEY,
          organization_id TEXT,
          r2_key TEXT NOT NULL,
          content_type TEXT NOT NULL,
          byte_size INTEGER NOT NULL,
          filename TEXT,
          created_by TEXT,
          created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_media_uploads_org ON sms_media_uploads(organization_id)",
    ]
