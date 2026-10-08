"""
backend/db/migrations/039_billing_meta_spend_tax_audit.py

Migration 039: Meta (Facebook) ad-spend tracking + tax-audit hardening for the
Billing & Infrastructure module.

Two independent concerns shipped together because both extend the same feature:

1. meta_ad_spend_snapshots — daily account-level spend pulled from the Meta
   Marketing API Insights endpoint, mirroring the twilio_usage_snapshots cache
   (migration 009): a sync cache of external facts, platform-level (one ad
   account = one platform operator), upserted on (ad_account_id, usage_date)
   so re-syncs are idempotent, no deleted_at, no organization_id.
   Unlike Twilio, spend arrives as a currency amount, so it is stored as
   integer cents (root AGENTS.md money rule) and carries the account currency
   so a non-USD account is never silently summed with USD costs.

2. Tax-audit columns + an append-only expense_item_history table:
   - expense_items gains invoice_number, tax_category, payment_date,
     tax_deductible so an expense carries the fields a tax filing needs.
   - tax_category is a CHECK-constrained enum mirrored by
     billing/schemas.py VALID_TAX_CATEGORIES and the frontend constant.
   - expense_item_history records one immutable JSON snapshot per write
     (created/updated/deleted) with the acting operator, so a later correction
     or soft-delete never erases the prior amount — the missing audit trail.

All statements are safely re-runnable (IF NOT EXISTS guards, DO-block for the
CHECK constraints). Head before this migration: 038.
"""

from __future__ import annotations

MIGRATION_VERSION = 39
MIGRATION_NAME = "039_billing_meta_spend_tax_audit"

# Mirrors billing/schemas.py VALID_TAX_CATEGORIES and the frontend
# TAX_CATEGORIES constant — change all three together (root AGENTS.md
# vocabulary rule).
_TAX_CATEGORIES_SQL = (
    "'advertising', 'telecommunications', 'software', 'hosting', "
    "'professional_services', 'office', 'travel', 'equipment', 'insurance', "
    "'other'"
)


def get_migration_sql() -> list[str]:
    return [
        # ── Meta ad-spend snapshot cache (platform-level, upserted) ─────────
        """
        CREATE TABLE IF NOT EXISTS meta_ad_spend_snapshots (
            id TEXT PRIMARY KEY,
            ad_account_id TEXT NOT NULL,
            usage_date TEXT NOT NULL,
            spend_cents INTEGER NOT NULL CHECK (spend_cents >= 0),
            currency TEXT NOT NULL DEFAULT 'USD',
            synced_at TEXT NOT NULL,
            UNIQUE (ad_account_id, usage_date)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_meta_ad_spend_snapshots_date ON meta_ad_spend_snapshots(usage_date)",
        "CREATE INDEX IF NOT EXISTS idx_meta_ad_spend_snapshots_account ON meta_ad_spend_snapshots(ad_account_id)",

        # ── Tax-audit columns on expense_items ──────────────────────────────
        "ALTER TABLE expense_items ADD COLUMN IF NOT EXISTS invoice_number TEXT",
        "ALTER TABLE expense_items ADD COLUMN IF NOT EXISTS tax_category TEXT NOT NULL DEFAULT 'other'",
        "ALTER TABLE expense_items ADD COLUMN IF NOT EXISTS payment_date TEXT",
        "ALTER TABLE expense_items ADD COLUMN IF NOT EXISTS tax_deductible INTEGER NOT NULL DEFAULT 1",

        # Enum + boolean CHECKs, guarded so the migration is re-runnable
        # (ADD CONSTRAINT has no IF NOT EXISTS form).
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'expense_items_tax_category_check'
            ) THEN
                ALTER TABLE expense_items
                    ADD CONSTRAINT expense_items_tax_category_check
                    CHECK (tax_category IN ({_TAX_CATEGORIES_SQL}));
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'expense_items_tax_deductible_check'
            ) THEN
                ALTER TABLE expense_items
                    ADD CONSTRAINT expense_items_tax_deductible_check
                    CHECK (tax_deductible IN (0, 1));
            END IF;
        END $$;
        """,

        # ── Append-only expense audit trail ─────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS expense_item_history (
            id TEXT PRIMARY KEY,
            expense_id TEXT NOT NULL,
            organization_id TEXT,
            action TEXT NOT NULL CHECK (action IN ('created', 'updated', 'deleted')),
            snapshot TEXT NOT NULL,
            actor_operator_id TEXT,
            changed_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_expense_item_history_expense ON expense_item_history(expense_id)",
        "CREATE INDEX IF NOT EXISTS idx_expense_item_history_org ON expense_item_history(organization_id)",
    ]
