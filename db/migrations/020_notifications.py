"""
backend/db/migrations/020_notifications.py

Migration 020: In-app notification system (bell icon in the navbar).

Two tables:
- notifications: per-operator feed rows. Recipients are always resolved to
  concrete operator ids at emit time (no fan-out views). `dedupe_key` carries
  a per-recipient idempotency key ("{recipient}:{event_type}:{entity_type}:{entity_id}")
  enforced by a partial UNIQUE index, so webhook retries / repeated cron runs
  never double-notify. NULL dedupe keys (emits without an entity) skip dedupe.
- notification_preferences: two-tier toggle store.
    - Org-wide rows (recipient_operator_id IS NULL): MANDATORY-tier events
      (contract signed, missed call, zero-recipient blast, ...). Admins only.
    - Per-user rows (recipient_operator_id NOT NULL): OPTIONAL-tier events
      (blast completed, envelope viewed, follow-up due, ...). Each operator
      controls their own. A missing row means "enabled" (default-on).

The partial unique indexes are the CONFLICT targets for the service's upserts
(ON CONFLICT (recipient_operator_id, event_type) WHERE ... DO UPDATE).

Refs: AGENTS.md notification design (two-tier: admin-controlled org-wide
mandatory events vs. per-user optional events); vocabulary registry in
notifications/schemas.py NOTIFICATION_CATALOG must stay in sync with the
event_type strings emitted here and rendered in the settings panel.
"""

from __future__ import annotations

MIGRATION_VERSION = 20
MIGRATION_NAME = "notifications"


def get_migration_sql() -> list[str]:
    return [
        # ── Notification feed ────────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS notifications (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            recipient_operator_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            entity_type TEXT,
            entity_id TEXT,
            link TEXT,
            dedupe_key TEXT,
            read_at TEXT,
            created_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        # Feed reads sort by (recipient, created_at DESC) with unread first.
        "CREATE INDEX IF NOT EXISTS idx_notifications_recipient_created "
        "ON notifications (recipient_operator_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_notifications_recipient_read "
        "ON notifications (recipient_operator_id, read_at) WHERE deleted_at IS NULL",
        # Idempotency: one notification per recipient per unique event.
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_notifications_dedupe_key "
        "ON notifications (dedupe_key) WHERE dedupe_key IS NOT NULL",
        # ── Two-tier preferences ─────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS notification_preferences (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            recipient_operator_id TEXT,
            event_type TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            updated_by TEXT,
            updated_at TEXT NOT NULL
        )
        """,
        # Org-wide rows (mandatory tier, admin-controlled).
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_notification_prefs_org_type "
        "ON notification_preferences (organization_id, event_type) "
        "WHERE recipient_operator_id IS NULL",
        # Per-user rows (optional tier, self-controlled).
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_notification_prefs_user_type "
        "ON notification_preferences (recipient_operator_id, event_type) "
        "WHERE recipient_operator_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_notification_prefs_user "
        "ON notification_preferences (recipient_operator_id)",
    ]
