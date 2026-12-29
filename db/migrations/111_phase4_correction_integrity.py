"""
backend/db/migrations/111_phase4_correction_integrity.py

Additive correction migration on top of immutable 094-110:
- deal transaction_type for assignment / creative / non-assignment structures;
- deal_events performer vs recorder, correction reason and evidence reference;
- append-only deal_receipts ledger (multiple partial receipts, audited
  void/corrections, receipt-date financial reporting) with backfill of existing
  deals.funds_received_cents into one recorded receipt.
"""

from __future__ import annotations

MIGRATION_VERSION = 111
MIGRATION_NAME = "111_phase4_correction_integrity"

_NOW_SQL = "to_char((now() AT TIME ZONE 'UTC'), 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS transaction_type TEXT NOT NULL DEFAULT 'assignment' "
        "CHECK (transaction_type IN ('assignment','double_close','sub_to','creative_financing','other'))",
        "ALTER TABLE deal_events ADD COLUMN IF NOT EXISTS performed_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE deal_events ADD COLUMN IF NOT EXISTS correction_reason TEXT",
        "ALTER TABLE deal_events ADD COLUMN IF NOT EXISTS evidence_reference TEXT",
        "CREATE INDEX IF NOT EXISTS idx_deal_events_performer "
        "ON deal_events(performed_by_operator_id, occurred_at DESC)",
        """
        CREATE TABLE IF NOT EXISTS deal_receipts (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            deal_id TEXT NOT NULL REFERENCES deals(id) ON DELETE CASCADE,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
            received_at TEXT NOT NULL,
            evidence_note TEXT,
            evidence_reference TEXT,
            recorded_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            status TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'voided')),
            voided_at TEXT,
            voided_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            void_reason TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_deal_receipts_deal "
        "ON deal_receipts(deal_id, received_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_receipts_org_received "
        "ON deal_receipts(organization_id, received_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_deal_receipts_active "
        "ON deal_receipts(organization_id, status, received_at ASC)",
        # Backfill existing recorded funds into one canonical receipt so
        # reporting by receipt date is possible without double counting the
        # legacy deals.funds_received_cents field.
        f"""
        INSERT INTO deal_receipts (
            id, organization_id, deal_id, lead_id, amount_cents, received_at,
            evidence_note, recorded_by_operator_id, status, created_at, updated_at
        )
        SELECT
            md5('phase4-receipt-backfill-' || d.id),
            d.organization_id,
            d.id,
            d.lead_id,
            d.funds_received_cents,
            COALESCE(
                NULLIF(d.funds_received_at, ''),
                NULLIF(d.closed_at, ''),
                NULLIF(d.updated_at, ''),
                d.created_at
            ),
            'Backfilled from pre-receipt funds_received field (migration 111)',
            COALESCE(d.updated_by_operator_id, d.created_by_operator_id),
            'active',
            {_NOW_SQL},
            {_NOW_SQL}
        FROM deals d
        WHERE COALESCE(d.funds_received_cents, 0) > 0
          AND d.funds_received_cents IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM deal_receipts dr WHERE dr.deal_id = d.id
          )
        """,
    ]
