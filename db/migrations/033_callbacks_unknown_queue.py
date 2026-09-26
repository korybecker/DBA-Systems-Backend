"""
backend/db/migrations/033_callbacks_unknown_queue.py

Migration 033: a dedicated "Callbacks Unknown" queue for missed inbound calls
from numbers with no CRM match, plus a tenant-scope repair for the rows the
old fallback stranded.

Background: the Twilio voice fallback auto-created a Prospect for an unmatched
caller on the generic prospect-callbacks-list but omitted organization_id.
Because every authenticated read is organization-scoped (migration 006), those
rows were invisible — the lead never showed in any Callbacks list and the
notification's /leads/{id} link returned 404. New rows are created org-scoped
in twilio_integration/service.py; this migration backfills the already-created
rows to the default organization (mirroring migration 006's intent) and seeds
the new shared system list so existing databases pick it up.

Seed lists keep organization_id = NULL: they are shared infrastructure visible
to every organization.
"""

from __future__ import annotations

MIGRATION_VERSION = 33
MIGRATION_NAME = "033_callbacks_unknown_queue"

DEFAULT_ORG_ID = "org-driven-by-assets"


def get_migration_sql() -> list[str]:
    return [
        # New shared system queue (idempotent re-run; db/connection.py seeds the
        # same row on every startup, so ON CONFLICT is usually a no-op).
        """
        INSERT INTO campaign_lists (id, name, list_type, created_at)
        VALUES ('prospect-callbacks-unknown-list', 'Callbacks Unknown', 'PROSPECT', NOW())
        ON CONFLICT (id) DO NOTHING
        """,
        # Repair leads created by the old fallback (and the legacy unauthenticated
        # ingest path): a NULL organization makes the row invisible to scoped
        # reads. Migration 006 already backfilled everything that existed then,
        # so only later-created NULL-org rows are affected.
        f"""
        UPDATE leads SET organization_id = '{DEFAULT_ORG_ID}'
        WHERE organization_id IS NULL
        """,
        # Move the untouched auto-created rows (address "Inbound Call (…)",
        # no operator-entered owner name) onto the new unknown-caller queue so
        # they surface there instead of among known-prospect callbacks. Rows an
        # operator has already identified keep their current list.
        """
        UPDATE leads
        SET list_id = 'prospect-callbacks-unknown-list'
        WHERE list_id = 'prospect-callbacks-list'
          AND address LIKE 'Inbound Call (%'
          AND (owner_name IS NULL OR owner_name = '')
          AND deleted_at IS NULL
        """,
    ]
