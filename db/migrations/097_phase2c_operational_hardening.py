"""
backend/db/migrations/097_phase2c_operational_hardening.py

Phase 2C correction-pass schema additions (REQUIREMENTS.md Phase 2C):
- reservation confirmation + audited release fields so unused/direct release
  requests cannot free confirmed live customer calls and management stale
  release is attributable;
- scheduled-attempt occurrence marker so Keep Outstanding can only consume the
  schedule occurrence that an actual recorded attempt belongs to.

Additive only; migrations 094-096 are untouched. Safe to re-run.
"""

from __future__ import annotations

MIGRATION_VERSION = 97
MIGRATION_NAME = "phase2c_operational_hardening"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS confirmed_at TEXT",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS released_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS release_notes TEXT",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_confirmed_active "
        "ON contact_reservations(status, confirmed_at) WHERE status = 'active'",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS last_attempt_scheduled_for TEXT",
        # Existing Twilio sticky Caller ID lookup expects leads.assigned_caller_id
        # (agents/buyers already had it via migration 073); add it for callers
        # that dial a lead by phone without metadata ids.
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS assigned_caller_id TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS assigned_caller_id TEXT",
    ]
