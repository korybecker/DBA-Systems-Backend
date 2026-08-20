"""
backend/db/migrations/030_campaign_list_texted.py

Migration 030: Campaign list "Texted" tracking.

Adds campaign_lists.last_texted_at so the sidebars can tag a list that has
been batch-texted. The SmsService stamps the column when a batch text is
queued from a list (POST /api/sms/batch list_ids), mirroring the No Answer
delisting timing (stamped at queue time, not after delivery).
"""

MIGRATION_VERSION = 30
MIGRATION_NAME = "030_campaign_list_texted"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS last_texted_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_last_texted_at ON campaign_lists(last_texted_at)",
    ]
