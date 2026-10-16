"""
backend/db/migrations/056_idempotency_keys.py

Migration 056: idempotency keys for dispatch + ingest (PR 2 of the CRM audit).

Closes the "send/insert before any dedupe guard" defects that make a retry or a
concurrent delivery create duplicate side effects:

  1. documents.idempotency_key — the offer (Documenso envelope) and draft
     (Resend email) dispatch paths call the external provider BEFORE persisting
     anything, so a retry mints a second legally binding envelope / second draft
     email. The key is derived from inputs that fully determine the document
     (lead + template + canonical terms) so a legitimately different offer still
     dispatches. A partial unique index enforces one row per key.
  2. leads.ingest_key — the bookmarklet webhook inserts unconditionally, so a
     re-delivered POST creates a duplicate lead. The key hashes the normalized
     address + source_url. A partial unique index makes the ingest insert a
     no-op on replay.

The remaining schema this PR needs (marketing_sends.claimed_at plus the
blast_queue and events partial unique indexes) is created by migration 055.

Every statement is safely re-runnable (all DDL uses IF NOT EXISTS).
"""

from __future__ import annotations

MIGRATION_VERSION = 56
MIGRATION_NAME = "idempotency_keys"


def get_migration_sql() -> list[str]:
    return [
        # ======================================================================
        # 1. Offer / draft dispatch idempotency
        # ======================================================================
        "ALTER TABLE documents ADD COLUMN IF NOT EXISTS idempotency_key TEXT",
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_documents_idempotency_key
          ON documents(idempotency_key) WHERE idempotency_key IS NOT NULL
        """,

        # ======================================================================
        # 2. Bookmarklet ingest idempotency
        # ======================================================================
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS ingest_key TEXT",
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_leads_ingest_key
          ON leads(ingest_key) WHERE ingest_key IS NOT NULL
        """,
    ]
