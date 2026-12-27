"""
backend/db/migrations/101_phase2c_dispatch_evidence_conservative_backfill.py

Phase 2C fifth correction pass: backfill dispatch rows that the previous
classifier/evidence logic incorrectly marked ``failed`` from ambiguous signals.

Only data migration (no schema change): rows failed solely because an empty
Participants API list was interpreted as "no leg", or because a generic
ValueError/TypeError/KeyError/message-keyword exception was treated as a
confirmed rejection, are moved back to ``uncertain`` so they cannot authorize a
duplicate same-CallSid redispatch. Rows failed with a structured definitive
provider HTTP rejection keep their ``failed`` state, and pre-dispatch failures
remain retryable.

Idempotent: the UPDATE only matches still-``failed`` rows with those specific
legacy failure reasons/sources.
"""

from __future__ import annotations

MIGRATION_VERSION = 101
MIGRATION_NAME = "phase2c_dispatch_evidence_conservative_backfill"


def get_migration_sql() -> list[str]:
    return [
        """
        UPDATE call_logs
        SET outbound_dispatch_state = 'uncertain',
            outbound_dispatch_failure_reason = 'legacy_ambiguous_dispatch_requires_reconciliation',
            outbound_dispatch_failed_at = NULL,
            outbound_dispatch_uncertain_at = COALESCE(
                outbound_dispatch_uncertain_at, outbound_dispatch_reconciled_at
            )
        WHERE outbound_dispatch_state = 'failed'
          AND (
              outbound_dispatch_reconciliation_source = 'provider_participants_empty'
              OR outbound_dispatch_failure_reason IN (
                  'provider_evidence_no_leg',
                  'provider_request_invalid',
                  'provider_rejected_before_dispatch'
              )
          )
        """,
    ]
