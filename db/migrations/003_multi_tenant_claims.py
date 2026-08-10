"""
backend/db/migrations/003_multi_tenant_claims.py

Migration 003: Multi-tenant organizations, team roles/scopes, and list claiming.

- organizations table (PoC global lock via is_approved)
- operators: email/name/role/org/scopes/is_active columns
- campaign_lists: claimed_by_user_id / claimed_at columns
- Backfills a default approved organization for all pre-existing operators so
  current logins keep working unchanged.
"""

MIGRATION_VERSION = 3
MIGRATION_NAME = "003_multi_tenant_claims"

DEFAULT_ORG_ID = "org-driven-by-assets"
DEFAULT_ORG_NAME = "Driven By Assets"


def get_migration_sql() -> list[str]:
    return [
        # ── Organizations (multi-tenant foundation + PoC global lock) ────────
        """
        CREATE TABLE IF NOT EXISTS organizations (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            is_approved INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
        """,

        # ── Operator identity, role, and access scopes ───────────────────────
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS email TEXT",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS first_name TEXT",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS last_name TEXT",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS role TEXT NOT NULL DEFAULT 'ADMIN'",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS organization_id TEXT REFERENCES organizations(id)",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS is_active INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS prospect_dialer_access INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE operators ADD COLUMN IF NOT EXISTS agent_dialer_access INTEGER NOT NULL DEFAULT 1",

        # Unique login email per operator (NULLs allowed for legacy rows).
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_operators_email_unique
        ON operators(email) WHERE email IS NOT NULL
        """,
        "CREATE INDEX IF NOT EXISTS idx_operators_org ON operators(organization_id)",

        # ── List claiming ────────────────────────────────────────────────────
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS claimed_by_user_id TEXT REFERENCES operators(id)",
        "ALTER TABLE campaign_lists ADD COLUMN IF NOT EXISTS claimed_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_campaign_lists_claimed_by ON campaign_lists(claimed_by_user_id)",

        # ── Backfill: default approved org owns all pre-existing operators ───
        """
        INSERT INTO organizations (id, name, is_approved, created_at)
        VALUES ('org-driven-by-assets', 'Driven By Assets', 1, NOW())
        ON CONFLICT (id) DO NOTHING
        """,
        """
        UPDATE operators SET organization_id = 'org-driven-by-assets'
        WHERE organization_id IS NULL
        """,
    ]
