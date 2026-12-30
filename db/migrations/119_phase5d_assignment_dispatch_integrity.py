"""
backend/db/migrations/119_phase5d_assignment_dispatch_integrity.py

Phase 5D.4-R1: assignment agreement dispatch/execution integrity.

Additive only; migrations 001-118 remain immutable.

- Stores the approved company signatory identity on assignment templates so
  dispatch can bind correct signing parties without inventing signatories.
- Records factual provider completion separately from agreement progression
  status.
- Stores the agreement/marketing-cycle/buyer identity of the current deal
  assignment execution evidence so renewed marketing can distinguish current
  cycle evidence from historical Buyer A evidence.
"""

from __future__ import annotations

MIGRATION_VERSION = 119
MIGRATION_NAME = "119_phase5d_assignment_dispatch_integrity"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE deal_assignment_templates ADD COLUMN IF NOT EXISTS signatory_name TEXT",
        "ALTER TABLE deal_assignment_templates ADD COLUMN IF NOT EXISTS signatory_email TEXT",
        "ALTER TABLE deal_assignment_agreements ADD COLUMN IF NOT EXISTS provider_completed_at TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_agreement_id TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_marketing_cycle_id TEXT",
        "ALTER TABLE deals ADD COLUMN IF NOT EXISTS assignment_execution_evidence_buyer_id TEXT",
    ]
