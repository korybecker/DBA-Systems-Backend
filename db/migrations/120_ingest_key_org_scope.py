"""
backend/db/migrations/120_ingest_key_org_scope.py

Phase 5F.1B.2 review correction: organization-scoped bookmarklet ingestion
deduplication.

Migration 056 made `leads.ingest_key` globally unique so a re-delivered
bookmarklet POST would not duplicate a lead. That global boundary let a second
organization ingesting the same normalized address + source URL conflict with
and resolve the first organization's lead id. Replace the global unique index
with an organization-scoped unique index so idempotency is confined to the
owning organization while preserving the same concurrency guarantee.

Additive and idempotent: drops only the superseded index, adds the scoped
index, and performs no data deletion or organization backfill. The prior
global unique index guarantees no duplicate `(organization_id, ingest_key)`
pairs can pre-exist, so no data rewrite is needed.
"""

from __future__ import annotations

MIGRATION_VERSION = 120
MIGRATION_NAME = "120_ingest_key_org_scope"


def get_migration_sql() -> list[str]:
    return [
        "DROP INDEX IF EXISTS idx_leads_ingest_key",
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_leads_ingest_key_org
          ON leads(organization_id, ingest_key)
          WHERE ingest_key IS NOT NULL
        """,
    ]
