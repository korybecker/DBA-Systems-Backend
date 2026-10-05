"""
backend/db/migrations/035_facebook_ad_attribution.py

Migration 035: Meta ad attribution columns for inbound Facebook leads.

A3 captured only the `ad_id` and `form_id` from a leadgen submission, which is
enough to stop duplicates but not enough to tell an acquisitions rep *which ad
copy* a seller clicked. The Ad Creative feature resolves an R2 asset from the
ad's Ad Set identity, so the ad set id/name and the ad name must be persisted
at ingest time (the Graph lead node exposes them; the webhook carries the ad
set id as `adgroup_id`).

Columns:
- facebook_adset_id   Meta ad set id (webhook `adgroup_id` / Graph `adset_id`)
- facebook_adset_name Human ad set name (Graph `adset_name`)
- facebook_ad_name    Human ad name (Graph `ad_name`)

No CHECK constraint (Meta-supplied free text). The replay guard stays on
facebook_lead_id; an index on the ad set id supports an attribution report.

Renumber-free heads: 034 was the current head, so this is version 35.
"""

MIGRATION_VERSION = 35
MIGRATION_NAME = "035_facebook_ad_attribution"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_adset_id TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_adset_name TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_ad_name TEXT",
        "CREATE INDEX IF NOT EXISTS idx_leads_facebook_adset_id ON leads(facebook_adset_id)",
    ]
