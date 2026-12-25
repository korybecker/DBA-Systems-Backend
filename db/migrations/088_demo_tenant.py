"""
backend/db/migrations/088_demo_tenant.py

Migration 088: schema support for the tenant-isolated read-only demo account.

- organizations.is_demo flags the dedicated demo/sandbox organization whose
  data is entirely seeded dummy fixtures. Auth includes the flag on the
  operator identity and profile; core.deps.require_not_demo blocks outbound
  communication endpoints for accounts in a demo organization.
- markets.organization_id lets the demo organization see only its own seeded
  sandbox markets on GET /api/markets instead of the platform's real tracked
  markets (which carry saved-search platform_config). Existing markets keep
  organization_id NULL and remain visible to every real organization.

Every statement is idempotent / re-runnable per the migration contract.
Head: 087.
"""

from __future__ import annotations

MIGRATION_VERSION = 88
MIGRATION_NAME = "088_demo_tenant"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE organizations "
        "ADD COLUMN IF NOT EXISTS is_demo INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE markets ADD COLUMN IF NOT EXISTS organization_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_markets_organization_id "
        "ON markets (organization_id)",
    ]
