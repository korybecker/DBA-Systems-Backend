"""
backend/db/migrations/098_phase2c_initiation_claims.py

Phase 2C second correction pass: atomic outbound-initiation claim marker so
competing requests (including same-operator duplicates) cannot consume one
reservation and initiate multiple customer legs, without holding a DB
transaction across provider network calls.

Additive only; migrations 094-097 are untouched. Safe to re-run.
"""

from __future__ import annotations

MIGRATION_VERSION = 98
MIGRATION_NAME = "phase2c_initiation_claims"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS initiation_call_sid TEXT",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS initiation_started_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_initiation_open "
        "ON contact_reservations(status, initiation_call_sid) "
        "WHERE status = 'active' AND confirmed_at IS NULL",
    ]
