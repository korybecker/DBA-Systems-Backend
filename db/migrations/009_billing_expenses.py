"""
backend/db/migrations/009_billing_expenses.py

Migration 009: Billing & Infrastructure Expenses module.

- expense_items: static recurring platform costs (hosting, domain, workspace
  seats) scoped to the owning organization. Money is integer cents; cadence
  is a CHECK-constrained enum that must be mirrored by billing/schemas.py
  constants and the frontend hook constants when those land (root AGENTS.md
  vocabulary rule).
- twilio_usage_snapshots: cached daily rows from the Twilio Usage Records
  API (/2010-04-01/Accounts/{sid}/Usage/Records/Daily.json). This is a sync
  cache of external facts, not a user-owned entity: rows are upserted on
  every re-sync, so the table carries no deleted_at and no organization_id
  (one Twilio account = platform-level, same precedent as seeded system
  lists in migration 006).

Design notes (why, not what):
- category has no CHECK constraint: the vocabulary is owned by Twilio and
  grows without a deploy (sms, trunking, ...). Constraining it would make
  sync fragile for zero local benefit.
- usage_count is named to avoid the SQL aggregate name "count".
- usage_quantity stays a TEXT decimal string exactly as Twilio returns it:
  it is a usage magnitude (minutes, messages), not money, so the
  integer-cents rule does not apply and float drift is avoided.
- UNIQUE (category, usage_date) is the upsert target that makes re-syncs
  idempotent (ON CONFLICT (category, usage_date) DO UPDATE in
  billing/service.py).
"""

from __future__ import annotations

MIGRATION_VERSION = 9
MIGRATION_NAME = "009_billing_expenses"


def get_migration_sql() -> list[str]:
    return [
        # ── Static infrastructure expenses (org-scoped, soft-deletable) ─────
        """
        CREATE TABLE IF NOT EXISTS expense_items (
            id TEXT PRIMARY KEY,
            organization_id TEXT REFERENCES organizations(id),
            name TEXT NOT NULL,
            vendor TEXT NOT NULL,
            amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
            cadence TEXT NOT NULL CHECK (cadence IN ('monthly', 'yearly', 'one_time')),
            start_date TEXT NOT NULL,
            end_date TEXT,
            notes TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_expense_items_deleted_at ON expense_items(deleted_at)",
        "CREATE INDEX IF NOT EXISTS idx_expense_items_org ON expense_items(organization_id)",

        # ── Twilio usage snapshot cache (platform-level, upserted) ──────────
        """
        CREATE TABLE IF NOT EXISTS twilio_usage_snapshots (
            id TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            usage_date TEXT NOT NULL,
            usage_quantity TEXT,
            usage_unit TEXT,
            usage_count INTEGER,
            price_cents INTEGER NOT NULL,
            description TEXT,
            synced_at TEXT NOT NULL,
            UNIQUE (category, usage_date)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_twilio_usage_snapshots_date ON twilio_usage_snapshots(usage_date)",
        "CREATE INDEX IF NOT EXISTS idx_twilio_usage_snapshots_category ON twilio_usage_snapshots(category)",
    ]
