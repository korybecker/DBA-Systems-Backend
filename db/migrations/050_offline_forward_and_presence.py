"""
backend/db/migrations/050_offline_forward_and_presence.py

Migration 050: offline call forwarding + operator WebRTC presence.

- organizations.offline_forward_number: when set, inbound calls are forwarded
  to this number whenever NO operator in the organization currently has a live
  WebRTC device (fresh presence heartbeat). The forwarded leg presents the
  Twilio number the caller dialed as its caller ID, so the receiving cell
  recognises the business line. Empty/NULL disables the overflow.
- operator_presence: one row per operator holding the last presence heartbeat
  reported by the Voice SDK device. A row is "online" only while
  is_online = 1 AND last_seen_at is recent (see CallService.PRESENCE_TTL_SECONDS);
  the TTL bounds how long a closed tab keeps counting as online.

Idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 50
MIGRATION_NAME = "offline_forward_and_presence"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS offline_forward_number TEXT",
        """
        CREATE TABLE IF NOT EXISTS operator_presence (
            operator_id TEXT PRIMARY KEY REFERENCES operators(id),
            organization_id TEXT,
            is_online INTEGER NOT NULL DEFAULT 0,
            last_seen_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_presence_org ON operator_presence(organization_id)",
    ]
