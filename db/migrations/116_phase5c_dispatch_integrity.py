"""
backend/db/migrations/116_phase5c_dispatch_integrity.py

Durable dispatch reconciliation states for Phase 5C offer dispatch integrity:
- documents.status gains dispatching / dispatch_failed / dispatch_uncertain
- document_events.event_type gains dispatch_started / dispatch_failed /
  dispatch_uncertain / dispatch_reconciled
Allows claiming an idempotent dispatch before provider I/O so concurrent or
retried requests cannot duplicate successful external sends, and makes failed
or ambiguous provider outcomes distinguishable from confirmed success.

Additive only; migrations 001-115 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 116
MIGRATION_NAME = "116_phase5c_dispatch_integrity"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE documents DROP CONSTRAINT IF EXISTS documents_status_check",
        """
        ALTER TABLE documents ADD CONSTRAINT documents_status_check
        CHECK (status IN (
            'queued', 'dispatching', 'dispatch_failed', 'dispatch_uncertain',
            'draft_sent', 'sent', 'viewed', 'completed', 'declined',
            'expired', 'voided'
        ))
        """,
        "ALTER TABLE document_events DROP CONSTRAINT IF EXISTS document_events_event_type_check",
        """
        ALTER TABLE document_events ADD CONSTRAINT document_events_event_type_check
        CHECK (event_type IN (
            'created', 'dispatch_started', 'dispatch_failed',
            'dispatch_uncertain', 'dispatch_reconciled',
            'draft_sent', 'sent', 'viewed', 'signed', 'completed',
            'declined', 'expired', 'voided', 'webhook'
        ))
        """,
    ]
