"""
backend/db/migrations/112_phase4_receipt_idempotency.py

Additive idempotency support for financial receipt creation/correction/void:
- durable idempotency key + canonical request hash on deal_receipts
  (unique per organization/lead/key)
- idempotency key + request hash on deal_events for audited corrections/voids
  and receipt audit events (unique per organization/key)

Migrations 094-111 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 112
MIGRATION_NAME = "112_phase4_receipt_idempotency"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE deal_receipts ADD COLUMN IF NOT EXISTS idempotency_key TEXT",
        "ALTER TABLE deal_receipts ADD COLUMN IF NOT EXISTS request_hash TEXT",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_receipts_idempotency "
        "ON deal_receipts(organization_id, lead_id, idempotency_key) "
        "WHERE idempotency_key IS NOT NULL",
        "ALTER TABLE deal_events ADD COLUMN IF NOT EXISTS idempotency_key TEXT",
        "ALTER TABLE deal_events ADD COLUMN IF NOT EXISTS request_hash TEXT",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_deal_events_idempotency "
        "ON deal_events(organization_id, idempotency_key) "
        "WHERE idempotency_key IS NOT NULL",
    ]
