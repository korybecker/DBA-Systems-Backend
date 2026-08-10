"""
backend/db/migrations/006_org_scoping.py

Migration 006: Multi-tenant organization scoping (P1-5).

Adds organization_id to the tenant-owned data tables (leads, agents,
events, campaign_lists) and backfills pre-existing rows to the default
organization created in migration 003, so every authenticated query can be
scoped to the caller's organization without changing results for the
existing single-org deployment.

Well-known system campaign lists (seeded in db/connection.py and db/seed.py)
deliberately keep organization_id = NULL: they are shared infrastructure
visible to every organization.
"""

MIGRATION_VERSION = 6
MIGRATION_NAME = "006_org_scoping"

DEFAULT_ORG_ID = "org-driven-by-assets"

# Seeded system lists that must remain shared (organization_id IS NULL).
# Includes both known ID forms from the dual-ID drift register.
SYSTEM_LIST_IDS = (
    "prospect-no-answer-list",
    "prospect-no-answer-text-list",
    "prospect-callbacks-list",
    "agent-no-answer-list",
    "agent-callbacks-list",
    "agent-nurture-list",
    "agent-active-deals-list",
    "00000000-0000-0000-0000-000000000001",
    "00000000-0000-0000-0000-000000000002",
)


def get_migration_sql() -> list[str]:
    system_list_placeholders = ", ".join(f"'{list_id}'" for list_id in SYSTEM_LIST_IDS)

    return [
        # ── Tenant ownership columns ─────────────────────────────────────────
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS organization_id TEXT REFERENCES organizations(id)",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS organization_id TEXT REFERENCES organizations(id)",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS organization_id TEXT REFERENCES organizations(id)",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS organization_id TEXT REFERENCES organizations(id)",

        "CREATE INDEX IF NOT EXISTS idx_leads_org ON leads(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_agents_org ON agents(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_org ON events(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_org ON campaign_lists(organization_id)",

        # ── Backfill: the default org owns all pre-existing tenant data ──────
        f"""
        UPDATE leads SET organization_id = '{DEFAULT_ORG_ID}'
        WHERE organization_id IS NULL
        """,
        f"""
        UPDATE agents SET organization_id = '{DEFAULT_ORG_ID}'
        WHERE organization_id IS NULL
        """,
        f"""
        UPDATE events SET organization_id = '{DEFAULT_ORG_ID}'
        WHERE organization_id IS NULL
        """,
        # System lists stay NULL (shared); only operator-created lists backfill.
        f"""
        UPDATE campaign_lists SET organization_id = '{DEFAULT_ORG_ID}'
        WHERE organization_id IS NULL
          AND id NOT IN ({system_list_placeholders})
        """,
    ]
