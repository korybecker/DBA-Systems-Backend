"""
backend/db/migrations/048_buyer_email_subscription.py

Migration 048:
Buyer-level EMAIL subscription state, mirroring the SMS consent model
(sms_conversations.opted_out_at / buyers.do_not_contact) but kept independent
of SMS so an email unsubscribe does not block a buyer's SMS consent (and vice
versa).

- buyers.email_subscribed (INTEGER 0/1, default 1) — the canonical email
  consent flag; the marketing send filter excludes 0.
- buyers.email_status_changed_at (TEXT ISO 8601) — when the flag last flipped,
  for audit parity with opted_out_at / opted_in_at.

Backfill: any buyer whose email already appears in email_unsubscribes (the
CAN-SPAM suppression list from migration 047) is marked unsubscribed.

Idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 48
MIGRATION_NAME = "buyer_email_subscription"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS email_subscribed INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS email_status_changed_at TEXT",
        # Backfill: mirror any existing suppression rows onto the buyer rows so
        # the two stay consistent (fresh databases have neither).
        """
        UPDATE buyers
        SET email_subscribed = 0
        WHERE LOWER(email) IN (SELECT LOWER(email) FROM email_unsubscribes)
          AND email_subscribed <> 0
        """,
    ]
