"""
backend/db/migrations/064_joint_contract_groups.py

Migration 064:
Adds contract-group support to marketing_entry_documents so one generated
contract can cover several of an agent's listings (a joint purchase).

Why: a joint offer (e.g. two homes on one lot) must render a single contract
with both property addresses, versioned as one document, and sent as one
attachment. The original schema keyed version groups by a single `lead_id`,
which structurally forced one PDF per listing.

Shape:
- `contract_key` identifies the version group: a single listing keeps its
  `lead_id` as the key, a joint contract uses the sorted "id1|id2" pair, and a
  manual-entry contract gets a deterministic `manual:<hash>` key.
- `marketing_entry_document_leads` records every listing a contract covers,
  in display order, so the PDF, subject line, and Draft Sent transition all
  see the full property set.
- The current-version unique index moves from (entry_id, lead_id) to
  (entry_id, contract_key); existing single-listing rows backfill to the same
  key they had before, so no current-version conflict is introduced.

Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 64
MIGRATION_NAME = "joint_contract_groups"


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE marketing_entry_documents
            ADD COLUMN IF NOT EXISTS contract_key TEXT;
        """,
        """
        UPDATE marketing_entry_documents
           SET contract_key = COALESCE(NULLIF(lead_id, ''), 'manual:' || id)
         WHERE contract_key IS NULL OR contract_key = '';
        """,
        """
        ALTER TABLE marketing_entry_documents
            ALTER COLUMN contract_key SET NOT NULL;
        """,
        """
        CREATE TABLE IF NOT EXISTS marketing_entry_document_leads (
            document_id TEXT NOT NULL
                REFERENCES marketing_entry_documents(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL,
            position INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (document_id, lead_id)
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_marketing_entry_document_leads_lead_id
            ON marketing_entry_document_leads(lead_id);
        """,
        """
        INSERT INTO marketing_entry_document_leads (document_id, lead_id, position)
        SELECT id, lead_id, 0
          FROM marketing_entry_documents
         WHERE lead_id IS NOT NULL
        ON CONFLICT DO NOTHING;
        """,
        """
        DROP INDEX IF EXISTS uq_marketing_entry_documents_current;
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS uq_marketing_entry_documents_current_key
            ON marketing_entry_documents(entry_id, contract_key)
            WHERE is_current = 1 AND deleted_at IS NULL;
        """,
    ]
