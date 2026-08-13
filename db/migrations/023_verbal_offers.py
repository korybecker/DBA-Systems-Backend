"""
backend/db/migrations/023_verbal_offers.py

Migration 023: Track verbal offers per lead.

A verbal offer is a seller-facing offer made during a phone conversation;
it records intent WITHOUT moving the lead through the pipeline (the kanban
stage is untouched). Each lead may receive at most one verbal offer — the
single timestamp column enforces that inherently, and the atomic conditional
UPDATE in LeadService.record_verbal_offer (guarded on the column still being
NULL) keeps concurrent presses from ever producing two records.

- verbal_offer_given_at: ISO-8601 UTC timestamp of the first recorded
  verbal offer (NULL = none given yet).
- verbal_offer_given_by: JWT `sub` (username) of the operator who recorded
  it, mirroring the call_logs.operator_id attribution convention.

No backfill: existing leads simply have no verbal offer recorded.
"""
from __future__ import annotations

MIGRATION_VERSION = 23
MIGRATION_NAME = "verbal_offers"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS verbal_offer_given_at TEXT",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS verbal_offer_given_by TEXT",
    ]
