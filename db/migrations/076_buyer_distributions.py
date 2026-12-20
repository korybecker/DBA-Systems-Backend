"""
backend/db/migrations/076_buyer_distributions.py

Migration 076:
Adds the buyer-facing distribution foundation and blast content snapshots.

Why: the buyer blast worker used to attach the original signed acquisition
agreement (pulled from R2) and display the lead's acquisition `offer_price` as
the purchase price. Driven By Assets acquires under an A-B agreement and then
assigns its contractual interest to an end buyer at a different asking price,
so acquisition terms and buyer-facing terms must be separate, explicitly
reviewed records. A blast must dispatch exactly the content an admin approved,
even if the underlying distribution is edited afterwards.

Shape:
- `buyer_distributions`: one buyer-facing distribution package per contract.
  Monetary fields are INTEGER cents and nullable; the buyer-facing asking
  price is never backfilled from the acquisition price. `contract_document_id`
  links the distribution to the contract document that produced it.
- `buyer_distribution_leads`: coverage rows for joint-property agreements — one
  distribution covers N listings and holds the combined asking price once, so
  the total is never duplicated across the properties.
- `buyer_distribution_documents`: explicitly approved buyer-facing documents
  for the distribution (metadata snapshot of filename/storage key). Nothing is
  attached by default; original contracts stay restricted.
- `blast_queue`: distribution link plus the approved-content snapshot
  (subject, rendered HTML body, terms snapshot JSON, attachment references,
  preview hash, approver/timestamp). Legacy queued blasts have NULL snapshots
  and therefore require review/approval before dispatch.

Every statement is idempotent per the migration contract.
"""

from __future__ import annotations

MIGRATION_VERSION = 76
MIGRATION_NAME = "buyer_distributions"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS buyer_distributions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            contract_document_id TEXT REFERENCES documents(id) ON DELETE SET NULL,
            contract_key TEXT NOT NULL,
            buyer_asking_price_cents INTEGER
                CHECK (buyer_asking_price_cents IS NULL OR buyer_asking_price_cents >= 0),
            property_description TEXT,
            estimated_arv_cents INTEGER
                CHECK (estimated_arv_cents IS NULL OR estimated_arv_cents >= 0),
            estimated_renovation_cents INTEGER
                CHECK (estimated_renovation_cents IS NULL OR estimated_renovation_cents >= 0),
            buyer_earnest_money_cents INTEGER
                CHECK (buyer_earnest_money_cents IS NULL OR buyer_earnest_money_cents >= 0),
            closing_deadline TEXT,
            property_information TEXT,
            additional_terms TEXT,
            sale_basis TEXT NOT NULL DEFAULT 'assignable_contract'
                CHECK (sale_basis IN ('assignable_contract', 'owned_property')),
            disclosure_text TEXT,
            version INTEGER NOT NULL DEFAULT 1,
            created_by TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        "CREATE INDEX IF NOT EXISTS idx_buyer_distributions_deleted_at ON buyer_distributions(deleted_at)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_distributions_lead_id ON buyer_distributions(lead_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyer_distributions_organization_id ON buyer_distributions(organization_id)",
        """
        CREATE UNIQUE INDEX IF NOT EXISTS uq_buyer_distributions_contract_key
            ON buyer_distributions(contract_key)
            WHERE deleted_at IS NULL
        """,
        """
        CREATE TABLE IF NOT EXISTS buyer_distribution_leads (
            distribution_id TEXT NOT NULL
                REFERENCES buyer_distributions(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            position INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (distribution_id, lead_id)
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_distribution_leads_lead_id
            ON buyer_distribution_leads(lead_id)
        """,
        """
        CREATE TABLE IF NOT EXISTS buyer_distribution_documents (
            id TEXT PRIMARY KEY,
            distribution_id TEXT NOT NULL
                REFERENCES buyer_distributions(id) ON DELETE CASCADE,
            document_id TEXT REFERENCES documents(id) ON DELETE SET NULL,
            title TEXT,
            filename TEXT NOT NULL,
            storage_key TEXT NOT NULL,
            is_sensitive INTEGER NOT NULL DEFAULT 0,
            approved_by TEXT,
            approved_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            deleted_at TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_buyer_distribution_documents_distribution_id
            ON buyer_distribution_documents(distribution_id)
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS uq_buyer_distribution_documents_active
            ON buyer_distribution_documents(distribution_id, document_id)
            WHERE document_id IS NOT NULL AND deleted_at IS NULL
        """,
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS distribution_id TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS subject TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS html_body TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS snapshot_json TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS attachments_json TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS buyer_asking_price_cents INTEGER",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS preview_hash TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS approved_by TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS approved_at TEXT",
    ]
