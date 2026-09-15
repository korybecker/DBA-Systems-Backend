"""
backend/db/migrations/031_facebook_leads.py

Migration 031: Meta/Facebook lead provenance, operator notes, and the
campaign list_type DDL gap.

Adds the Facebook provenance columns the leadgen webhook (A3) populates, a
free-form operator `notes` column (A1 write path), and the partial unique
index that makes Meta's aggressive webhook retries idempotent per leadgen id.

Also closes a pre-existing DDL gap: no CREATE TABLE / migration ever declared
campaign_lists.list_type, yet prospects/service.py filters on it while
admin/service.py coalesces "list_type or 'PROSPECT'". The seeded rows are
backfilled here so the Prospects page filter cannot hide them. No CHECK
constraint is added — custom lists may carry other values and every reader
already coalesces.

Renumber-free heads: 030 was the current head, so this is version 31.
"""

MIGRATION_VERSION = 31
MIGRATION_NAME = "031_facebook_leads"


def get_migration_sql() -> list[str]:
    return [
        # ── Meta/Facebook lead provenance ────────────────────────────────
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_lead_id TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_form_id TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_ad_id TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS facebook_field_data TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS notes TEXT",
        # Replay guard: one lead row per Meta leadgen id. The webhook retries
        # aggressively, and this partial index is the ON CONFLICT target.
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_leads_facebook_lead_id
          ON leads(facebook_lead_id) WHERE facebook_lead_id IS NOT NULL
        """,
        # ── campaign_lists.list_type: close a pre-existing DDL gap ───────
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS list_type TEXT",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_list_type ON campaign_lists(list_type)",
        # Backfill the seeded prospect lists (a brand-new seed row with NULL
        # list_type would be invisible to the Prospects page filter).
        """
        UPDATE campaign_lists SET list_type = 'PROSPECT'
          WHERE list_type IS NULL AND id IN (
            'prospect-no-answer-list',
            'prospect-callbacks-list',
            'prospect-facebook-list',
            'prospect-facebook-no-answer-list'
          )
        """,
        """
        UPDATE campaign_lists SET list_type = 'AGENT'
          WHERE list_type IS NULL AND id IN (
            'agent-no-answer-list',
            'agent-callbacks-list',
            'agent-nurture-list',
            'agent-active-deals-list',
            'agent-facebook-list',
            'agent-referral-list',
            'agent-website-list'
          )
        """,
    ]
