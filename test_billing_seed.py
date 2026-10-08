"""
Regression tests for the Billing & Infrastructure Expenses data layer:
migration 009 (backend/db/migrations/009_billing_expenses.py) and the static
expense seed (backend/db/seed.py).

Guarantees with a mocked asyncpg connection:
  1. Migration 009 honors the module contract (VERSION/NAME/get_migration_sql)
     and every statement is safely re-runnable (IF NOT EXISTS).
  2. expense_items carries the soft-delete + org indexes; twilio_usage_snapshots
     carries the UNIQUE (category, usage_date) upsert target.
  3. Seed inserts exactly the four approved static expenses (integer cents,
     correct cadence/start date) owned by the default organization.
  4. No Twilio phone-number row is seeded (D4: the Twilio "phonenumbers"
     usage category is the single source of truth — seeding would double-count).
  5. Re-running the seed is a no-op (ON CONFLICT (id) DO NOTHING).
  6. Soft-deleted seeded rows are not resurrected by a re-seed.
  7. Admin edits to seeded rows are not overwritten by a re-seed.

Run: pytest backend/test_billing_seed.py
"""
import asyncio
import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from db.seed import seed_expense_items, SEED_EXPENSE_ITEMS, DEFAULT_ORG_ID


# ─────────────────────────────────────────────────────────────────────────────
# Migration module loading (same importlib mechanism as db/connection.py's
# migration runner — the migrations directory is not a package).
# ─────────────────────────────────────────────────────────────────────────────

def _load_migration_009():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "009_billing_expenses.py",
    )
    spec = importlib.util.spec_from_file_location("db.migrations.009_billing_expenses", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in: emulates INSERT ... ON CONFLICT (id) DO NOTHING
# against a dict keyed by row id.
# ─────────────────────────────────────────────────────────────────────────────

class FakeExpenseDb:
    def __init__(self):
        self.rows = {}

    async def execute(self, query, *params):
        assert "INSERT INTO expense_items" in query, f"Unexpected execute: {query}"
        assert "ON CONFLICT (id) DO NOTHING" in query
        (expense_id, organization_id, name, vendor, amount_cents, cadence,
         start_date, tax_category, now) = params
        if expense_id in self.rows:
            return "INSERT 0 0"  # conflict: existing row wins, nothing changes
        self.rows[expense_id] = {
            "id": expense_id,
            "organization_id": organization_id,
            "name": name,
            "vendor": vendor,
            "amount_cents": amount_cents,
            "cadence": cadence,
            "start_date": start_date,
            "end_date": None,
            "notes": None,
            "tax_category": tax_category,
            "created_at": now,
            "updated_at": now,
            "deleted_at": None,
        }
        return "INSERT 0 1"


# ─────────────────────────────────────────────────────────────────────────────
# Migration 009 contract
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_module_contract():
    module = _load_migration_009()
    assert module.MIGRATION_VERSION == 9
    assert module.MIGRATION_NAME == "009_billing_expenses"
    statements = module.get_migration_sql()
    assert len(statements) > 0
    # Every statement must be safely re-runnable (migration runner records
    # versions, but a partially-applied migration may be retried).
    for sql in statements:
        assert "IF NOT EXISTS" in sql.upper(), f"Not idempotent: {sql}"


def test_migration_expense_items_shape():
    sql = "\n".join(_load_migration_009().get_migration_sql())
    assert "CREATE TABLE IF NOT EXISTS expense_items" in sql
    assert "amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0)" in sql
    assert "CHECK (cadence IN ('monthly', 'yearly', 'one_time'))" in sql
    assert "deleted_at TEXT" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_expense_items_deleted_at" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_expense_items_org" in sql


def test_migration_twilio_snapshots_shape():
    sql = "\n".join(_load_migration_009().get_migration_sql())
    assert "CREATE TABLE IF NOT EXISTS twilio_usage_snapshots" in sql
    # Upsert target that makes re-syncs idempotent.
    assert "UNIQUE (category, usage_date)" in sql
    # Sync cache of external facts: no soft-delete column.
    snapshots_ddl = sql.split("twilio_usage_snapshots", 1)[1]
    assert "deleted_at" not in snapshots_ddl


# ─────────────────────────────────────────────────────────────────────────────
# Seed behavior
# ─────────────────────────────────────────────────────────────────────────────

async def _seed_once():
    db = FakeExpenseDb()
    await seed_expense_items(db)
    return db


def test_seed_inserts_four_approved_expenses():
    db = asyncio.run(_seed_once())
    assert len(db.rows) == 4

    by_name = {row["name"]: row for row in db.rows.values()}
    assert by_name["Digital Ocean Droplet"]["amount_cents"] == 1200
    assert by_name["Digital Ocean Droplet"]["cadence"] == "monthly"
    assert by_name["Digital Ocean Droplet"]["start_date"] == "2026-08-09"
    assert by_name["CloudFlare Domain"]["amount_cents"] == 1046
    assert by_name["CloudFlare Domain"]["cadence"] == "yearly"
    assert by_name["CloudFlare Domain"]["start_date"] == "2026-08-04"
    assert by_name["Render Backend Hosting"]["amount_cents"] == 700
    assert by_name["Render Backend Hosting"]["cadence"] == "monthly"
    assert by_name["Google Workspace"]["amount_cents"] == 840
    assert by_name["Google Workspace"]["cadence"] == "monthly"

    # Org-scoped to the default org so org-filtered billing queries see them.
    for row in db.rows.values():
        assert row["organization_id"] == DEFAULT_ORG_ID
        assert row["deleted_at"] is None


def test_seed_excludes_twilio_phone_numbers():
    # D4: phone-number rental comes from the Twilio Usage Records
    # "phonenumbers" category, never from a static row.
    for seed_row in SEED_EXPENSE_ITEMS:
        assert "twilio" not in seed_row[1].lower()
        assert "twilio" not in seed_row[2].lower()


def test_seed_is_idempotent_on_rerun():
    async def run():
        db = FakeExpenseDb()
        await seed_expense_items(db)
        snapshot = {k: dict(v) for k, v in db.rows.items()}
        await seed_expense_items(db)
        return db, snapshot

    db, snapshot = asyncio.run(run())
    assert db.rows == snapshot
    assert len(db.rows) == 4


def test_seed_does_not_resurrect_soft_deleted_rows():
    async def run():
        db = FakeExpenseDb()
        await seed_expense_items(db)
        victim_id = SEED_EXPENSE_ITEMS[0][0]
        db.rows[victim_id]["deleted_at"] = "2026-08-10T00:00:00+00:00"
        await seed_expense_items(db)
        return db.rows[victim_id]

    row = asyncio.run(run())
    assert row["deleted_at"] == "2026-08-10T00:00:00+00:00"


def test_seed_does_not_overwrite_admin_edits():
    async def run():
        db = FakeExpenseDb()
        await seed_expense_items(db)
        edited_id = SEED_EXPENSE_ITEMS[0][0]
        db.rows[edited_id]["amount_cents"] = 2400  # admin corrected the price
        await seed_expense_items(db)
        return db.rows[edited_id]

    row = asyncio.run(run())
    assert row["amount_cents"] == 2400


# ─────────────────────────────────────────────────────────────────────────────
# Migration 039 — Meta ad spend + tax-audit hardening
# ─────────────────────────────────────────────────────────────────────────────

def _load_migration_039():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "039_billing_meta_spend_tax_audit.py",
    )
    spec = importlib.util.spec_from_file_location(
        "db.migrations.039_billing_meta_spend_tax_audit", path
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_039_module_contract_and_idempotency():
    module = _load_migration_039()
    assert module.MIGRATION_VERSION == 39
    assert module.MIGRATION_NAME == "039_billing_meta_spend_tax_audit"
    statements = module.get_migration_sql()
    assert len(statements) > 0
    for sql in statements:
        assert "IF NOT EXISTS" in sql.upper(), f"Not idempotent: {sql}"


def test_migration_039_adds_meta_snapshots_tax_columns_and_history():
    sql = "\n".join(_load_migration_039().get_migration_sql())
    assert "CREATE TABLE IF NOT EXISTS meta_ad_spend_snapshots" in sql
    assert "UNIQUE (ad_account_id, usage_date)" in sql
    assert "spend_cents INTEGER NOT NULL CHECK (spend_cents >= 0)" in sql
    for column in ("invoice_number TEXT", "tax_category TEXT", "payment_date TEXT", "tax_deductible INTEGER"):
        assert f"ADD COLUMN IF NOT EXISTS {column}" in sql
    assert "expense_items_tax_category_check" in sql
    assert "CREATE TABLE IF NOT EXISTS expense_item_history" in sql
    assert "CHECK (action IN ('created', 'updated', 'deleted'))" in sql
