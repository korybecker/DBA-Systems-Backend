"""
backend/db/migrations/041_facebook_lead_sms_numbers.py

Migration 041:
Adds the per-organization SMS alert recipients for inbound Meta/Facebook
Lead Ads.

- facebook_lead_sms_numbers: a JSON array (TEXT) of phone numbers that
  receive an outbound Twilio SMS when a new Meta Instant Form lead is
  ingested, and a second SMS when that lead later completes the property
  address on the website cash-offer form. Empty '[]' (the default) disables
  the alerts, matching the report_subscriptions.recipients_json storage
  precedent. Admins edit this in Settings -> Organization.

The column is NOT NULL with an '[]' DEFAULT, so every existing organization
row is backfilled in place with alerts disabled until an admin opts in. No
CHECK constraint: numbers are validated app-layer (admin/schemas.py), the
same convention as report recipients.
"""

from __future__ import annotations

MIGRATION_VERSION = 41
MIGRATION_NAME = "facebook_lead_sms_numbers"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE organizations
        ADD COLUMN IF NOT EXISTS facebook_lead_sms_numbers TEXT NOT NULL DEFAULT '[]';
        """,
    ]
