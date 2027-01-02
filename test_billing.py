"""
Tests for the Billing & Infrastructure Expenses module
(backend/billing/{router,service,schemas}.py).

Three layers:

  1. Pure cost math — run rate excludes one_time/ended expenses; MTD
     prorates recurring costs by days active in the month and counts
     one_time in full in its month (approved plan decisions).
  2. Schemas — dollars<->cents validator round-trips (Decimal, no float
     artifacts), cadence/date validation, exclude_unset PATCH semantics.
  3. Service + HTTP — CRUD with org scoping, Twilio sync idempotency and
     failure modes (stale-flag reads, 502/503 on the explicit endpoint),
     admin gating, and RFC 7807 error shapes via a TestClient app.

Twilio runs in mock mode for the whole file: TWILIO_* env vars are removed
after load_dotenv() so no test can make a real network call.

Run: pytest backend/test_billing.py
"""
import asyncio
import os
import re
import sys
import uuid
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

# Force Twilio + Meta mock mode: billing must never touch the network in
# tests. Empty strings, not pops: db.connection runs load_dotenv() at import
# time (override=False), which would silently restore popped vars from .env.
for _var in ("TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_API_KEY",
             "TWILIO_API_SECRET", "TWILIO_TWIML_APP_SID",
             "FACEBOOK_ACCESS_TOKEN", "META_AD_ACCOUNT_ID"):
    os.environ[_var] = ""

import bcrypt
import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from pydantic import ValidationError

from auth.router import router as auth_router
from billing.router import router as billing_router
from billing.schemas import ExpenseCreateRequest, ExpenseResponse, ExpenseUpdateRequest
from billing.service import (
    BillingService,
    MetaAdsNotConfiguredError,
    MetaSyncError,
    TwilioNotConfiguredError,
    TwilioSyncError,
    monthly_equivalent_cents,
    mtd_static_cents,
    period_static_cents,
    run_rate_cents,
)
from core.authorization import OrganizationScopeError
from core.ratelimit import reset_rate_limits
from facebook_leads.service import MetaAdsAPIError, MetaAdsService


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in: operators (auth), expense_items, snapshots
# ─────────────────────────────────────────────────────────────────────────────

class _MockTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class MockDB:
    def __init__(self):
        self.operators = {}       # id -> row
        self.organizations = {}   # id -> row
        self.expenses = {}        # id -> row
        self.snapshots = {}       # (category, usage_date) -> row
        self.meta_snapshots = {}  # (ad_account_id, usage_date) -> row
        self.coverage = {}        # (provider, scope_key, start, end) -> row
        self.history = []         # expense_item_history rows

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, password, role="admin", org_id=None):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash(password),
            "created_at": datetime.now(timezone.utc).isoformat(), "deleted_at": None,
            "email": None, "first_name": "Test", "last_name": "User",
            "role": role, "organization_id": org_id, "is_active": 1,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
        }

    def add_expense(self, expense_id, name, vendor, amount_cents, cadence,
                    start_date, end_date=None, org_id="org-1", deleted_at=None,
                    invoice_number=None, tax_category="other", payment_date=None,
                    tax_deductible=1):
        now = datetime.now(timezone.utc).isoformat()
        self.expenses[expense_id] = {
            "id": expense_id, "organization_id": org_id, "name": name,
            "vendor": vendor, "amount_cents": amount_cents, "cadence": cadence,
            "start_date": start_date, "end_date": end_date, "notes": None,
            "invoice_number": invoice_number, "tax_category": tax_category,
            "payment_date": payment_date, "tax_deductible": tax_deductible,
            "created_at": now, "updated_at": now, "deleted_at": deleted_at,
        }

    def add_snapshot(self, category, usage_date, price_cents, quantity="1.0",
                     unit="minutes", synced_at=None):
        self.snapshots[(category, usage_date)] = {
            "id": str(uuid.uuid4()), "category": category, "usage_date": usage_date,
            "usage_quantity": quantity, "usage_unit": unit, "usage_count": 1,
            "price_cents": price_cents, "description": category.title(),
            "synced_at": synced_at or datetime.now(timezone.utc).isoformat(),
        }

    def add_meta_snapshot(self, ad_account_id, usage_date, spend_cents,
                          currency="USD", synced_at=None):
        self.meta_snapshots[(ad_account_id, usage_date)] = {
            "id": str(uuid.uuid4()), "ad_account_id": ad_account_id,
            "usage_date": usage_date, "spend_cents": spend_cents,
            "currency": currency,
            "synced_at": synced_at or datetime.now(timezone.utc).isoformat(),
        }

    # ── query emulation ─────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    def _expense_visible(self, row, org_id):
        if row["deleted_at"] is not None:
            return False
        return org_id is None or row.get("organization_id") == org_id

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # auth.login operator+org lookup
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if (op["username"] or "").lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        # core.deps.get_current_user operator load
        # Phase 5F.1A: live organization eligibility lookup
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = getattr(self, "organizations", {}).get(params[0]) if params else None
            if org is not None:
                return {
                    "id": org.get("id", params[0]),
                    "name": org.get("name", "Organization"),
                    "is_approved": org.get("is_approved", 1),
                    "is_demo": org.get("is_demo", 0),
                }
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (op["username"] or "").lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        if "FROM expense_items WHERE id = $1" in q:
            row = self.expenses.get(params[0])
            return dict(row) if row else None
        if "SELECT name FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(params[0])
            return {"name": org["name"]} if org else None
        if "MAX(synced_at)" in q and "twilio_usage_snapshots" in q:
            rows = list(self.snapshots.values())
            return {
                "synced_at": max((r["synced_at"] for r in rows), default=None),
                "last_usage_date": max((r["usage_date"] for r in rows), default=None),
            }
        if "MAX(synced_at)" in q and "meta_ad_spend_snapshots" in q:
            rows = list(self.meta_snapshots.values())
            return {
                "synced_at": max((r["synced_at"] for r in rows), default=None),
                "last_usage_date": max((r["usage_date"] for r in rows), default=None),
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "COUNT(*) FROM expense_items" in q:
            org_id = params[0] if "organization_id" in q else None
            return sum(1 for r in self.expenses.values() if self._expense_visible(r, org_id))
        if "SUM(price_cents)" in q:
            return sum(
                r["price_cents"] for r in self.snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            )
        if "SUM(spend_cents)" in q:
            return sum(
                r["spend_cents"] for r in self.meta_snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            )
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "FROM expense_items WHERE deleted_at IS NULL" in q:
            org_id = params[0] if "organization_id" in q else None
            rows = [dict(r) for r in self.expenses.values() if self._expense_visible(r, org_id)]
            if "ORDER BY start_date ASC" in q:
                rows.sort(key=lambda r: (r["start_date"], r["created_at"]))
            if "LIMIT" in q:
                per_page, offset = params[-2], params[-1]
                return rows[offset:offset + per_page]
            return rows
        if "FROM twilio_usage_snapshots WHERE usage_date >=" in q:
            rows = [
                dict(r) for r in self.snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            ]
            rows.sort(key=lambda r: (r["usage_date"], r["category"]), reverse=True)
            return rows
        if "SELECT DISTINCT category FROM twilio_usage_snapshots" in q:
            cats = sorted({
                r["category"] for r in self.snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            })
            return [{"category": c} for c in cats]
        if "FROM meta_ad_spend_snapshots WHERE usage_date >=" in q:
            rows = [
                dict(r) for r in self.meta_snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            ]
            rows.sort(key=lambda r: r["usage_date"], reverse=True)
            return rows
        if "SELECT DISTINCT ad_account_id FROM meta_ad_spend_snapshots" in q:
            accts = sorted({
                r["ad_account_id"] for r in self.meta_snapshots.values()
                if params[0] <= r["usage_date"] <= params[1]
            })
            return [{"ad_account_id": a} for a in accts]
        if "FROM billing_snapshot_coverage" in q:
            provider, scopes, start, end = params[0], set(params[1]), params[2], params[3]
            grouped = {}
            for (prov, scope, pstart, pend), row in self.coverage.items():
                if prov != provider or scope not in scopes:
                    continue
                if pstart <= start and pend >= end:
                    existing = grouped.get(scope)
                    if existing is None or row["verified_at"] > existing:
                        grouped[scope] = row["verified_at"]
            return [
                {"scope_key": scope, "verified_at": verified_at}
                for scope, verified_at in grouped.items()
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    def transaction(self):
        return _MockTransaction()

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if "pg_advisory_xact_lock" in q:
            return "SELECT 1"
        if q.startswith("INSERT INTO expense_items"):
            # (id, org, name, vendor, amount_cents, cadence, start, end, notes,
            #  invoice_number, tax_category, payment_date, tax_deductible, now)
            self.expenses[params[0]] = {
                "id": params[0], "organization_id": params[1], "name": params[2],
                "vendor": params[3], "amount_cents": params[4], "cadence": params[5],
                "start_date": params[6], "end_date": params[7], "notes": params[8],
                "invoice_number": params[9], "tax_category": params[10],
                "payment_date": params[11], "tax_deductible": params[12],
                "created_at": params[13], "updated_at": params[13], "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE expense_items SET"):
            # Generic SET parser: "field = $n" pairs between SET and WHERE;
            # covers both partial updates and the soft-delete statement.
            set_part = re.search(r"SET (.+) WHERE", q).group(1)
            fields = [a.split(" = ")[0].strip() for a in set_part.split(", ")]
            expense_id = params[len(fields)]
            row = self.expenses.get(expense_id)
            if not row or row["deleted_at"] is not None:
                return "UPDATE 0"
            if "AND organization_id" in q and row.get("organization_id") != params[-1]:
                return "UPDATE 0"
            for idx, field in enumerate(fields):
                row[field] = params[idx]
            return "UPDATE 1"
        if q.startswith("INSERT INTO twilio_usage_snapshots"):
            # (id, category, usage_date, quantity, unit, count, cents, desc, synced_at)
            key = (params[1], params[2])
            if key in self.snapshots:
                # ON CONFLICT (category, usage_date) DO UPDATE
                row = self.snapshots[key]
                row.update({
                    "usage_quantity": params[3], "usage_unit": params[4],
                    "usage_count": params[5], "price_cents": params[6],
                    "description": params[7], "synced_at": params[8],
                })
            else:
                self.snapshots[key] = {
                    "id": params[0], "category": params[1], "usage_date": params[2],
                    "usage_quantity": params[3], "usage_unit": params[4],
                    "usage_count": params[5], "price_cents": params[6],
                    "description": params[7], "synced_at": params[8],
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO meta_ad_spend_snapshots"):
            # (id, ad_account_id, usage_date, spend_cents, currency, synced_at)
            key = (params[1], params[2])
            if key in self.meta_snapshots:
                self.meta_snapshots[key].update({
                    "spend_cents": params[3], "currency": params[4],
                    "synced_at": params[5],
                })
            else:
                self.meta_snapshots[key] = {
                    "id": params[0], "ad_account_id": params[1],
                    "usage_date": params[2], "spend_cents": params[3],
                    "currency": params[4], "synced_at": params[5],
                }
            return "INSERT 0 1"
        if q.startswith("DELETE FROM twilio_usage_snapshots"):
            category, start, end, keep_dates = params[0], params[1], params[2], set(params[3])
            stale = [
                key for key, row in self.snapshots.items()
                if row["category"] == category
                and start <= row["usage_date"] <= end
                and row["usage_date"] not in keep_dates
            ]
            for key in stale:
                del self.snapshots[key]
            return f"DELETE {len(stale)}"
        if q.startswith("DELETE FROM meta_ad_spend_snapshots"):
            account, start, end, keep_dates = params[0], params[1], params[2], set(params[3])
            stale = [
                key for key, row in self.meta_snapshots.items()
                if row["ad_account_id"] == account
                and start <= row["usage_date"] <= end
                and row["usage_date"] not in keep_dates
            ]
            for key in stale:
                del self.meta_snapshots[key]
            return f"DELETE {len(stale)}"
        if q.startswith("INSERT INTO billing_snapshot_coverage"):
            self.coverage[(params[0], params[1], params[2], params[3])] = {
                "provider": params[0], "scope_key": params[1],
                "period_start": params[2], "period_end": params[3],
                "verified_at": params[4], "record_count": params[5],
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO expense_item_history"):
            # (id, expense_id, organization_id, action, snapshot, actor, changed_at)
            self.history.append({
                "id": params[0], "expense_id": params[1],
                "organization_id": params[2], "action": params[3],
                "snapshot": params[4], "actor_operator_id": params[5],
                "changed_at": params[6],
            })
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")


class FakeTwilio:
    """TwilioService stand-in: records by category, or a forced failure."""

    def __init__(self, records_by_category=None, configured=True, error=None):
        self.records_by_category = records_by_category or {}
        self._configured = configured
        self.error = error
        self.calls = []

    def is_configured(self):
        return self._configured

    async def fetch_usage_records(self, category, start_date, end_date):
        self.calls.append((category, start_date, end_date))
        if self.error:
            raise self.error
        return self.records_by_category.get(category, [])


class FakeMeta:
    """MetaAdsService stand-in: daily spend rows, or a forced failure."""

    def __init__(self, records=None, configured=True, error=None,
                 account_id="act_123"):
        self.records = records or []
        self._configured = configured
        self.error = error
        self.account_id = account_id
        self.calls = []

    def is_configured(self):
        return self._configured

    def account_path(self):
        return self.account_id

    async def fetch_daily_spend(self, start_date, end_date):
        self.calls.append((start_date, end_date))
        if self.error:
            raise self.error
        # The real Graph call filters server-side; the fake just returns the
        # configured rows so tests are not coupled to today's date.
        return list(self.records)


# ─────────────────────────────────────────────────────────────────────────────
# App harness (mirrors main.py's RFC 7807 validation rewrite)
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db: MockDB) -> TestClient:
    app = FastAPI()

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Request body contains invalid fields.",
                "instance": str(request.url.path),
                "errors": [
                    {"field": ".".join(str(loc) for loc in e["loc"]), "message": e["msg"]}
                    for e in exc.errors()
                ],
            },
        )

    app.include_router(auth_router)
    app.include_router(billing_router)
    app.state.db = db
    return TestClient(app)


def _authed_client(role="admin"):
    """Fresh DB + client with one operator of the given role, logged in."""
    reset_rate_limits()
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_operator("op-1", "admin", "Admin123!", role=role, org_id="org-1")
    client = make_client(db)
    r = client.post("/api/auth/login", json={"username": "admin", "password": "Admin123!"})
    assert r.status_code == 200, r.text
    headers = {"Authorization": f"Bearer {r.json()['access_token']}"}
    return db, client, headers


# ─────────────────────────────────────────────────────────────────────────────
# 1. Pure cost math
# ─────────────────────────────────────────────────────────────────────────────

def test_monthly_equivalent():
    assert monthly_equivalent_cents("monthly", 1200) == 1200
    assert monthly_equivalent_cents("yearly", 1046) == 87  # 1046/12 = 87.16 -> 87
    assert monthly_equivalent_cents("one_time", 5000) is None


def test_run_rate_excludes_one_time_and_ended_includes_future():
    today = date(2026, 8, 10)
    expenses = [
        {"cadence": "monthly", "amount_cents": 1200, "start_date": "2026-08-09", "end_date": None},
        {"cadence": "yearly", "amount_cents": 1046, "start_date": "2026-08-04", "end_date": None},
        {"cadence": "one_time", "amount_cents": 9999, "start_date": "2026-08-01", "end_date": None},
        {"cadence": "monthly", "amount_cents": 700, "start_date": "2026-07-01", "end_date": "2026-08-05"},
        {"cadence": "monthly", "amount_cents": 840, "start_date": "2026-08-20", "end_date": None},
    ]
    # 1200 + 87 + 840 (future start still projects); one_time and ended excluded.
    assert run_rate_cents(expenses, today) == 2127


def test_mtd_static_proration():
    today = date(2026, 8, 10)  # August has 31 days
    expenses = [
        # Active 9th+10th: 1200 * 2/31 = 77.42 -> 77
        {"cadence": "monthly", "amount_cents": 1200, "start_date": "2026-08-09", "end_date": None},
        # Active 4th-10th: 87 * 7/31 = 19.65 -> 20
        {"cadence": "yearly", "amount_cents": 1046, "start_date": "2026-08-04", "end_date": None},
        # One-time in-month: full amount
        {"cadence": "one_time", "amount_cents": 500, "start_date": "2026-08-03", "end_date": None},
        # One-time last month: excluded
        {"cadence": "one_time", "amount_cents": 700, "start_date": "2026-07-15", "end_date": None},
        # Future start: nothing accrued yet
        {"cadence": "monthly", "amount_cents": 200, "start_date": "2026-09-01", "end_date": None},
        # Ended mid-month: 1st-5th -> 900 * 5/31 = 145.16 -> 145
        {"cadence": "monthly", "amount_cents": 900, "start_date": "2026-07-01", "end_date": "2026-08-05"},
    ]
    assert mtd_static_cents(expenses, today) == 77 + 20 + 500 + 145


# ─────────────────────────────────────────────────────────────────────────────
# 2. Schemas
# ─────────────────────────────────────────────────────────────────────────────

def test_create_request_converts_dollars_to_cents():
    req = ExpenseCreateRequest(
        name="CloudFlare Domain", vendor="Cloudflare", amount=10.46,
        cadence="yearly", start_date="2026-08-04",
    )
    assert req.amount == 1046  # 10.46 * 100 would be 1045.99... as a float
    req2 = ExpenseCreateRequest(
        name="Workspace", vendor="Google", amount="8.40",
        cadence="monthly", start_date="2026-08-20",
    )
    assert req2.amount == 840


def test_create_request_rejects_bad_cadence_and_dates():
    with pytest.raises(ValidationError):
        ExpenseCreateRequest(name="X", vendor="V", amount=1, cadence="weekly", start_date="2026-08-01")
    with pytest.raises(ValidationError):
        ExpenseCreateRequest(name="X", vendor="V", amount=1, cadence="monthly", start_date="08/01/2026")
    with pytest.raises(ValidationError):
        ExpenseCreateRequest(name="X", vendor="V", amount=1, cadence="monthly", start_date="2026-02-30")


def test_create_request_non_numeric_amount_is_422_not_500():
    with pytest.raises(ValidationError):
        ExpenseCreateRequest(name="X", vendor="V", amount="abc", cadence="monthly", start_date="2026-08-01")


def test_response_converts_cents_to_dollars():
    resp = ExpenseResponse(
        id="x", name="CloudFlare Domain", vendor="Cloudflare", amount=1046,
        cadence="yearly", start_date="2026-08-04", end_date=None, notes=None,
        monthly_equivalent=87, created_at="2026-08-04T00:00:00+00:00",
        updated_at="2026-08-04T00:00:00+00:00",
    )
    assert resp.amount == 10.46
    assert resp.monthly_equivalent == 0.87


def test_update_request_exclude_unset_semantics():
    assert ExpenseUpdateRequest(amount=5).model_dump(exclude_unset=True) == {"amount": 500}
    # Explicit null clears end_date; omitted fields stay untouched.
    assert ExpenseUpdateRequest(end_date=None).model_dump(exclude_unset=True) == {"end_date": None}


# ─────────────────────────────────────────────────────────────────────────────
# 3. Service: CRUD + org scoping
# ─────────────────────────────────────────────────────────────────────────────

def test_service_crud_and_org_scoping():
    async def run():
        db = MockDB()
        service = BillingService(db, twilio=FakeTwilio())

        created = await service.create_expense("org-1", {
            "name": "Droplet", "vendor": "DigitalOcean", "amount": 1200,
            "cadence": "monthly", "start_date": "2026-08-09",
            "end_date": None, "notes": None,
        })
        assert created["amount"] == 1200
        assert created["monthly_equivalent"] == 1200

        items, total = await service.list_expenses("org-1")
        assert total == 1 and items[0]["name"] == "Droplet"

        # Other org sees nothing and cannot touch the row.
        items, total = await service.list_expenses("org-2")
        assert total == 0
        assert await service.update_expense(created["id"], "org-2", {"amount": 1}) is None
        assert await service.delete_expense(created["id"], "org-2") is False

        updated = await service.update_expense(created["id"], "org-1", {"amount": 2400})
        assert updated["amount"] == 2400

        assert await service.delete_expense(created["id"], "org-1") is True
        items, total = await service.list_expenses("org-1")
        assert total == 0  # soft-deleted rows are filtered out

    asyncio.run(run())


def test_service_update_missing_returns_none():
    async def run():
        service = BillingService(MockDB(), twilio=FakeTwilio())
        assert await service.update_expense("nope", "org-1", {"amount": 1}) is None
        assert await service.delete_expense("nope", "org-1") is False

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Service: Twilio sync + freshness
# ─────────────────────────────────────────────────────────────────────────────

def _usage_record(category, day, cents, quantity="10.0"):
    return {
        "category": category, "usage_date": day, "usage_quantity": quantity,
        "usage_unit": "minutes", "usage_count": 3, "price_cents": cents,
        "description": category.title(),
    }


def test_sync_upserts_and_is_idempotent():
    async def run():
        db = MockDB()
        twilio = FakeTwilio(records_by_category={
            "calls": [_usage_record("calls", "2026-08-09", 150), _usage_record("calls", "2026-08-10", 200)],
            "phonenumbers": [_usage_record("phonenumbers", "2026-08-10", 15, "4")],
        })
        service = BillingService(db, twilio=twilio)

        result = await service.sync_twilio_usage()
        assert result["records_upserted"] == 3
        assert len(db.snapshots) == 3
        assert len(twilio.calls) == 4  # one call per tracked category

        # Re-sync with a corrected price: same keys, updated value.
        twilio.records_by_category["calls"][1]["price_cents"] = 250
        await service.sync_twilio_usage()
        assert len(db.snapshots) == 3
        assert db.snapshots[("calls", "2026-08-10")]["price_cents"] == 250

    asyncio.run(run())


def test_sync_unconfigured_raises():
    async def run():
        service = BillingService(MockDB(), twilio=FakeTwilio(configured=False))
        with pytest.raises(TwilioNotConfiguredError):
            await service.sync_twilio_usage()

    asyncio.run(run())


def test_sync_http_error_raises_sync_error():
    async def run():
        service = BillingService(MockDB(), twilio=FakeTwilio(error=httpx.ConnectError("boom")))
        with pytest.raises(TwilioSyncError):
            await service.sync_twilio_usage()

    asyncio.run(run())


def test_fresh_snapshots_skip_sync():
    async def run():
        db = MockDB()
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
        db.add_snapshot("calls", yesterday, 100)
        twilio = FakeTwilio()
        service = BillingService(db, twilio=twilio)

        meta = await service._ensure_fresh_snapshots()
        assert meta == {"configured": True, "stale": False, "synced_at": db.snapshots[("calls", yesterday)]["synced_at"]}
        assert twilio.calls == []  # no Twilio round-trip

    asyncio.run(run())


def test_stale_snapshots_trigger_sync_and_failure_sets_stale_flag():
    async def run():
        db = MockDB()
        old_day = (datetime.now(timezone.utc) - timedelta(days=5)).date().isoformat()
        db.add_snapshot("calls", old_day, 100)

        # Stale coverage (5 days old) -> auto-sync pulls fresh records.
        twilio = FakeTwilio(records_by_category={"calls": [_usage_record("calls", old_day, 100)]})
        service = BillingService(db, twilio=twilio)
        meta = await service._ensure_fresh_snapshots()
        assert meta["stale"] is False
        assert len(twilio.calls) == 4

        # Failing Twilio -> stale flag, existing data preserved, no raise.
        db2 = MockDB()
        db2.add_snapshot("calls", old_day, 100)
        service2 = BillingService(db2, twilio=FakeTwilio(error=httpx.ConnectError("boom")))
        meta2 = await service2._ensure_fresh_snapshots()
        assert meta2["stale"] is True
        assert meta2["synced_at"] is not None

    asyncio.run(run())


def test_summary_combines_static_and_twilio():
    async def run():
        db = MockDB()
        primary = "org-driven-by-assets"
        db.add_org(primary, "Driven By Assets")
        today = datetime.now(timezone.utc).date()
        month_day = today.strftime("%Y-%m")
        db.add_expense("e1", "Droplet", "DigitalOcean", 1200, "monthly",
                       f"{month_day}-01", org_id=primary)
        db.add_expense("e2", "Setup Fee", "Acme", 5000, "one_time",
                       today.isoformat(), org_id=primary)
        # Another organization's expense must never appear in the primary
        # organization's summary.
        db.add_expense("e3", "Other Org Cost", "Other", 99999, "monthly",
                       f"{month_day}-01", org_id="org-other")
        # Seed the snapshots inside the CURRENT month. Using "yesterday"
        # breaks on the 1st (yesterday falls in the prior month and is
        # correctly excluded from month-to-date). `today` is always in-month
        # and keeps the snapshot fresh so _ensure_fresh_snapshots does not sync.
        usage_day = today.isoformat()
        db.add_snapshot("calls", usage_day, 300)
        db.add_snapshot("phonenumbers", usage_day, 15)
        db.add_meta_snapshot("act_123", usage_day, 250)

        service = BillingService(db, twilio=FakeTwilio(), meta_ads=FakeMeta())
        summary = await service.get_summary(primary)

        assert summary["monthly_run_rate"] == 1200  # one_time excluded
        assert summary["mtd_twilio"] == 315
        assert summary["mtd_meta"] == 250
        assert summary["mtd_static"] > 0  # prorated; exact value covered by pure-math tests
        assert summary["mtd_total"] == summary["mtd_static"] + 315 + 250
        assert summary["active_expense_count"] == 1
        assert summary["twilio_configured"] is True
        assert summary["twilio_stale"] is False
        assert summary["meta_configured"] is True
        assert summary["meta_stale"] is False

        # Non-primary org: own expenses only, zero platform costs, no sync.
        other = await service.get_summary("org-other")
        assert other["mtd_static"] == period_static_cents(
            [db.expenses["e3"]], today.replace(day=1), today
        )
        assert other["monthly_run_rate"] == 99999
        assert other["mtd_twilio"] == 0
        assert other["mtd_meta"] == 0
        assert other["twilio_configured"] is False
        assert other["meta_configured"] is False

        # Explicit organization scope is required (fail closed).
        with pytest.raises(OrganizationScopeError):
            await service.get_summary(None)
        with pytest.raises(OrganizationScopeError):
            await service.get_summary("   ")
        with pytest.raises(OrganizationScopeError):
            await service.get_expense_report(None)

        # Previous-calendar-month window for the primary org only includes
        # the requested month.
        prior = await service.get_summary(
            primary, period_start="2026-02-01", period_end="2026-02-28"
        )
        assert prior["mtd_static"] == 0
        assert prior["mtd_twilio"] == 0
        assert prior["mtd_meta"] == 0

    asyncio.run(run())


def test_get_twilio_usage_aggregates_by_category():
    async def run():
        db = MockDB()
        today = datetime.now(timezone.utc).date()
        yesterday = (today - timedelta(days=1)).isoformat()
        db.add_snapshot("calls", yesterday, 100, quantity="10.5")
        db.add_snapshot("calls", today.isoformat(), 50, quantity="4.5")
        db.add_snapshot("recordings", yesterday, 25, quantity="10.5")

        service = BillingService(db, twilio=FakeTwilio())
        data = await service.get_twilio_usage(30)

        totals = {t["category"]: t for t in data["totals_by_category"]}
        assert totals["calls"]["amount"] == 150
        assert totals["calls"]["usage_quantity"] == "15.0"  # Decimal sum, no sci-notation
        assert totals["recordings"]["amount"] == 25
        assert len(data["daily"]) == 3
        assert data["daily"][0]["date"] >= data["daily"][-1]["date"]  # newest first

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. HTTP: auth gating, contracts, RFC 7807 shapes
# ─────────────────────────────────────────────────────────────────────────────

def test_summary_requires_auth_and_admin():
    db, client, _ = _authed_client(role="employee")

    r = client.get("/api/billing/summary")
    assert r.status_code == 401
    assert r.json()["detail"]["type"].endswith("/auth-failed")

    r = client.get("/api/billing/summary", headers={"Authorization": f"Bearer {client.post('/api/auth/login', json={'username': 'admin', 'password': 'Admin123!'}).json()['access_token']}"})
    assert r.status_code == 403
    body = r.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/forbidden"
    assert body["status"] == 403


def test_summary_contract_in_dollars():
    db, client, headers = _authed_client()
    db.add_expense("e1", "Droplet", "DigitalOcean", 1200, "monthly", "2026-08-01")
    db.add_expense("e2", "Domain", "Cloudflare", 1046, "yearly", "2026-08-04")

    r = client.get("/api/billing/summary", headers=headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["monthly_run_rate"] == 12.0 + 0.87
    assert body["twilio_configured"] is False  # mock mode (env vars blanked)
    assert body["mtd_twilio"] == 0.0
    assert body["meta_configured"] is False
    assert body["mtd_meta"] == 0.0
    assert body["mtd_total"] == body["mtd_static"] + body["mtd_twilio"] + body["mtd_meta"]


def test_expense_crud_over_http():
    db, client, headers = _authed_client()

    # Create: dollars on the wire, cents at rest.
    r = client.post("/api/billing/expenses", headers=headers, json={
        "name": "CloudFlare Domain", "vendor": "Cloudflare", "amount": 10.46,
        "cadence": "yearly", "start_date": "2026-08-04",
    })
    assert r.status_code == 201, r.text
    created = r.json()
    assert created["amount"] == 10.46
    assert created["monthly_equivalent"] == 0.87
    row = db.expenses[created["id"]]
    assert row["amount_cents"] == 1046
    assert row["organization_id"] == "org-1"

    # List: pagination envelope.
    r = client.get("/api/billing/expenses?per_page=1", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 1 and body["per_page"] == 1 and body["pages"] == 1
    assert len(body["items"]) == 1

    # Update.
    r = client.patch(f"/api/billing/expenses/{created['id']}", headers=headers,
                     json={"amount": 12.00})
    assert r.status_code == 200
    assert r.json()["amount"] == 12.0
    assert db.expenses[created["id"]]["amount_cents"] == 1200

    # Delete: 204, then soft-deleted rows 404 on further writes.
    r = client.delete(f"/api/billing/expenses/{created['id']}", headers=headers)
    assert r.status_code == 204
    assert db.expenses[created["id"]]["deleted_at"] is not None
    r = client.delete(f"/api/billing/expenses/{created['id']}", headers=headers)
    assert r.status_code == 404
    assert r.json()["detail"]["type"].endswith("/not-found")


def test_create_validation_error_is_rfc7807():
    _, client, headers = _authed_client()
    r = client.post("/api/billing/expenses", headers=headers, json={
        "name": "X", "vendor": "V", "amount": 1, "cadence": "daily",
        "start_date": "2026-08-01",
    })
    assert r.status_code == 422
    body = r.json()
    assert body["type"] == "https://dba-system.example.com/errors/validation"
    assert body["status"] == 422
    assert any("cadence" in e["field"] for e in body["errors"])


def test_update_missing_expense_404_rfc7807():
    _, client, headers = _authed_client()
    r = client.patch("/api/billing/expenses/nope", headers=headers, json={"amount": 1})
    assert r.status_code == 404
    body = r.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/not-found"
    assert body["status"] == 404


def test_sync_endpoint_unconfigured_503_rfc7807():
    _, client, headers = _authed_client()
    r = client.post("/api/billing/twilio-usage/sync", headers=headers)
    assert r.status_code == 503
    body = r.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/billing-twilio-not-configured"
    assert body["status"] == 503


def test_twilio_usage_endpoint_mock_mode():
    _, client, headers = _authed_client()
    r = client.get("/api/billing/twilio-usage?days=30", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert body["configured"] is False
    assert body["stale"] is False
    assert body["totals_by_category"] == []
    assert body["daily"] == []


# ─────────────────────────────────────────────────────────────────────────────
# 6. Meta ad spend (sync, usage, summary) + tax audit + report download
# ─────────────────────────────────────────────────────────────────────────────

def test_sync_meta_upserts_and_is_idempotent():
    async def run():
        db = MockDB()
        meta = FakeMeta(records=[
            {"usage_date": "2026-08-09", "spend_cents": 1500, "currency": "USD"},
            {"usage_date": "2026-08-10", "spend_cents": 2000, "currency": "USD"},
        ])
        service = BillingService(db, twilio=FakeTwilio(), meta_ads=meta)

        result = await service.sync_meta_spend()
        assert result["records_upserted"] == 2
        assert result["ad_account_id"] == "act_123"
        assert len(db.meta_snapshots) == 2

        # Corrected spend: same keys, updated value (idempotent upsert).
        meta.records[1]["spend_cents"] = 2500
        await service.sync_meta_spend()
        assert len(db.meta_snapshots) == 2
        assert db.meta_snapshots[("act_123", "2026-08-10")]["spend_cents"] == 2500

    asyncio.run(run())


def test_sync_meta_unconfigured_raises():
    async def run():
        service = BillingService(MockDB(), twilio=FakeTwilio(), meta_ads=FakeMeta(configured=False))
        with pytest.raises(MetaAdsNotConfiguredError):
            await service.sync_meta_spend()

    asyncio.run(run())


def test_sync_meta_http_error_raises_sync_error():
    async def run():
        service = BillingService(
            MockDB(), twilio=FakeTwilio(), meta_ads=FakeMeta(error=httpx.ConnectError("boom"))
        )
        with pytest.raises(MetaSyncError):
            await service.sync_meta_spend()

    asyncio.run(run())


def test_sync_meta_api_error_raises_with_redacted_detail():
    async def run():
        api_error = MetaAdsAPIError(
            status_code=400, code=190, error_subcode=463,
            message="Invalid OAuth access token", fbtrace_id="AbC123",
        )
        service = BillingService(
            MockDB(), twilio=FakeTwilio(), meta_ads=FakeMeta(error=api_error)
        )
        with pytest.raises(MetaSyncError) as excinfo:
            await service.sync_meta_spend()

        text = str(excinfo.value)
        assert "code 190" in text
        assert "Invalid OAuth access token" in text
        assert "AbC123" in text

    asyncio.run(run())


def test_meta_api_error_redacts_access_token():
    # The token must never end up in a logged message.
    service = MetaAdsService()
    service.access_token = "SECRET-TOKEN-123"
    service.ad_account_id = "123"

    response = httpx.Response(
        400,
        json={
            "error": {
                "message": "Bad token SECRET-TOKEN-123",
                "code": 190,
                "error_subcode": 463,
                "fbtrace_id": "TraceXYZ",
            }
        },
        request=httpx.Request("GET", "https://graph.facebook.com/v26.0/act_123/insights"),
    )

    error = service._api_error(response)
    assert "SECRET-TOKEN-123" not in str(error)
    assert "***" in str(error)
    assert error.code == 190
    assert error.status_code == 400
    assert error.fbtrace_id == "TraceXYZ"


def test_get_meta_usage_aggregates():
    async def run():
        db = MockDB()
        today = datetime.now(timezone.utc).date()
        yesterday = (today - timedelta(days=1)).isoformat()
        db.add_meta_snapshot("act_123", yesterday, 1000)
        db.add_meta_snapshot("act_123", today.isoformat(), 500, currency="CAD")

        service = BillingService(db, twilio=FakeTwilio(), meta_ads=FakeMeta())
        data = await service.get_meta_usage(30)

        assert data["configured"] is True
        assert data["stale"] is False
        assert data["total_amount"] == 1500
        assert len(data["daily"]) == 2
        assert data["daily"][0]["date"] >= data["daily"][-1]["date"]  # newest first

    asyncio.run(run())


def test_expense_audit_trail_records_history():
    async def run():
        import json as _json

        db = MockDB()
        service = BillingService(db, twilio=FakeTwilio(), meta_ads=FakeMeta(configured=False))

        created = await service.create_expense("org-1", {
            "name": "Droplet", "vendor": "DigitalOcean", "amount": 1200,
            "cadence": "monthly", "start_date": "2026-08-09",
        }, actor_operator_id="op-1")
        await service.update_expense(
            created["id"], "org-1", {"amount": 2400}, actor_operator_id="op-2"
        )
        await service.delete_expense(created["id"], "org-1", actor_operator_id="op-3")

        assert [h["action"] for h in db.history] == ["created", "updated", "deleted"]
        assert [h["actor_operator_id"] for h in db.history] == ["op-1", "op-2", "op-3"]
        # The original 1200-cent amount survives in history after the edit.
        assert _json.loads(db.history[0]["snapshot"])["amount_cents"] == 1200
        assert _json.loads(db.history[1]["snapshot"])["amount_cents"] == 2400

    asyncio.run(run())


def test_expense_tax_fields_over_http():
    db, client, headers = _authed_client()

    r = client.post("/api/billing/expenses", headers=headers, json={
        "name": "Meta Ads", "vendor": "Meta", "amount": 250.00,
        "cadence": "one_time", "start_date": "2026-08-01",
        "invoice_number": "INV-42", "tax_category": "advertising",
        "payment_date": "2026-08-02", "tax_deductible": True,
    })
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["tax_category"] == "advertising"
    assert body["invoice_number"] == "INV-42"
    assert body["payment_date"] == "2026-08-02"
    assert body["tax_deductible"] is True
    # Stored as INTEGER 0/1 at rest.
    assert db.expenses[body["id"]]["tax_deductible"] == 1
    assert db.expenses[body["id"]]["tax_category"] == "advertising"

    # Unknown tax category -> RFC 7807 422.
    r2 = client.post("/api/billing/expenses", headers=headers, json={
        "name": "X", "vendor": "V", "amount": 1, "cadence": "monthly",
        "start_date": "2026-08-01", "tax_category": "nonsense",
    })
    assert r2.status_code == 422
    assert r2.json()["type"] == "https://dba-system.example.com/errors/validation"


def test_download_expense_report_csv():
    db, client, headers = _authed_client()
    db.add_expense("e1", "Droplet", "DigitalOcean", 1200, "monthly", "2026-08-01",
                   invoice_number="INV-1", tax_category="hosting")

    r = client.get("/api/billing/report?format=csv", headers=headers)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"].startswith("text/csv")
    assert "attachment" in r.headers["content-disposition"]
    text = r.text
    assert "Droplet" in text
    assert "DigitalOcean" in text
    assert "hosting" in text
    assert "INV-1" in text
    assert "Month-to-Date Meta Ads" in text


def test_download_expense_report_invalid_format_422():
    _, client, headers = _authed_client()
    r = client.get("/api/billing/report?format=pdf", headers=headers)
    assert r.status_code == 422
    assert r.json()["detail"]["type"] == "https://dba-system.example.com/errors/validation"


def test_meta_sync_endpoint_unconfigured_503():
    _, client, headers = _authed_client()
    r = client.post("/api/billing/meta-usage/sync", headers=headers)
    assert r.status_code == 503
    assert r.json()["detail"]["type"].endswith("/billing-meta-not-configured")


def test_meta_usage_endpoint_mock_mode():
    _, client, headers = _authed_client()
    r = client.get("/api/billing/meta-usage?days=30", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert body["configured"] is False
    assert body["stale"] is False
    assert body["total_amount"] == 0.0
    assert body["daily"] == []


def test_csv_renderer_neutralizes_formula_injection():
    from billing.report import render_expense_report_csv

    csv_text = render_expense_report_csv({
        "generated_at": "2026-08-31T00:00:00+00:00",
        "period_start": "2026-08-01",
        "period_end": "2026-08-31",
        "organization_name": "DBA",
        "summary": {"mtd_total": 0},
        "expenses": [{
            "name": "=cmd()", "vendor": "V", "amount": 100, "cadence": "monthly",
            "start_date": "2026-08-01", "monthly_equivalent": 100,
            "tax_deductible": 1, "tax_category": "other",
        }],
    })
    assert "'=cmd()" in csv_text

# ─────────────────────────────────────────────────────────────────────────────
# 7. Phase 5F.1B.4 correction: previous-month snapshot completeness
# ─────────────────────────────────────────────────────────────────────────────

def test_period_sync_covers_exact_bounds_for_28_29_30_31_day_months():
    async def run():
        primary = "org-driven-by-assets"
        months = [
            ("2026-02-01", "2026-02-28"),  # 28-day
            ("2024-02-01", "2024-02-29"),  # leap 29-day
            ("2026-04-01", "2026-04-30"),  # 30-day
            ("2026-01-01", "2026-01-31"),  # 31-day
        ]
        for start, end in months:
            db = MockDB()
            db.add_org(primary, "Driven By Assets")
            twilio = FakeTwilio()
            meta = FakeMeta()
            service = BillingService(db, twilio=twilio, meta_ads=meta)
            summary = await service.get_summary(
                primary, period_start=start, period_end=end
            )
            assert len(twilio.calls) == 4, (start, twilio.calls)
            assert all(call[1] == start and call[2] == end for call in twilio.calls)
            assert meta.calls == [(start, end)]
            assert summary["twilio_complete"] is True
            assert summary["meta_complete"] is True
            assert summary["twilio_stale"] is False
            assert summary["meta_stale"] is False

    asyncio.run(run())


def test_previous_month_incomplete_cache_is_flagged_not_authoritative():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        # Fresh-looking rolling cache that misses Jan 1 of a 31-day month.
        db.add_snapshot("calls", "2026-01-02", 100)
        db.add_snapshot("calls", "2026-01-31", 100)
        db.add_meta_snapshot("act_123", "2026-01-02", 50)
        db.add_meta_snapshot("act_123", "2026-01-31", 50)
        twilio = FakeTwilio(error=httpx.ConnectError("boom"))
        meta = FakeMeta(error=httpx.ConnectError("boom"))
        service = BillingService(db, twilio=twilio, meta_ads=meta)

        summary = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        # Explicit period triggers full-range sync, not generic 30-day freshness.
        assert twilio.calls
        assert all(c[1] == "2026-01-01" and c[2] == "2026-01-31" for c in twilio.calls)
        assert meta.calls == [("2026-01-01", "2026-01-31")]
        assert summary["twilio_stale"] is True
        assert summary["twilio_complete"] is False
        assert summary["meta_stale"] is True
        assert summary["meta_complete"] is False
        assert summary["mtd_twilio"] == 200  # cached subset retained but marked incomplete
        assert summary["mtd_meta"] == 100

        # Dry-run read-only path makes no provider call but detects the gap.
        twilio2 = FakeTwilio()
        meta2 = FakeMeta()
        service2 = BillingService(db, twilio=twilio2, meta_ads=meta2)
        dry = await service2.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31",
            refresh_snapshots=False,
        )
        assert twilio2.calls == []
        assert meta2.calls == []
        assert dry["twilio_complete"] is False
        assert dry["twilio_stale"] is True
        assert dry["meta_complete"] is False

    asyncio.run(run())


def test_delayed_execution_syncs_previous_month_not_recent_window():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        # Cache contains only recent delayed-execution snapshots.
        db.add_snapshot("calls", "2026-03-02", 999)
        db.add_snapshot("calls", "2026-03-05", 999)
        db.add_meta_snapshot("act_123", "2026-03-05", 999)
        twilio = FakeTwilio(records_by_category={
            "calls": [
                _usage_record("calls", "2026-01-01", 111),
                _usage_record("calls", "2026-01-31", 222),
            ]
        })
        meta = FakeMeta(records=[
            {"usage_date": "2026-01-01", "spend_cents": 10, "currency": "USD"},
            {"usage_date": "2026-01-31", "spend_cents": 20, "currency": "USD"},
        ])
        service = BillingService(db, twilio=twilio, meta_ads=meta)

        summary = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert all(c[1] == "2026-01-01" and c[2] == "2026-01-31" for c in twilio.calls)
        assert meta.calls == [("2026-01-01", "2026-01-31")]
        assert summary["mtd_twilio"] == 333
        assert summary["mtd_meta"] == 30
        assert summary["twilio_complete"] is True
        assert summary["meta_complete"] is True
        assert summary["twilio_stale"] is False
        assert summary["meta_stale"] is False

    asyncio.run(run())

# ─────────────────────────────────────────────────────────────────────────────
# 8. Phase 5F.1B.4 billing snapshot integrity correction — coverage evidence
# ─────────────────────────────────────────────────────────────────────────────

def _all_category_snapshots(db, day, cents=100):
    for cat in ("calls", "recordings", "recordingstorage", "phonenumbers"):
        db.add_snapshot(cat, day, cents)


def test_missing_interior_coverage_despite_matching_endpoints():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        # Endpoint dates match Jan 1 and Jan 31, but Jan 15 interior and all
        # coverage evidence are missing.
        for cat in ("calls", "recordings", "recordingstorage", "phonenumbers"):
            db.add_snapshot(cat, "2026-01-01", 10)
            db.add_snapshot(cat, "2026-01-31", 10)
        db.add_meta_snapshot("act_123", "2026-01-01", 5)
        db.add_meta_snapshot("act_123", "2026-01-31", 5)
        twilio = FakeTwilio()
        meta = FakeMeta()
        service = BillingService(db, twilio=twilio, meta_ads=meta)

        dry = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31",
            refresh_snapshots=False,
        )
        assert twilio.calls == []
        assert meta.calls == []
        assert dry["twilio_complete"] is False
        assert dry["twilio_coverage_status"] == "missing"
        assert dry["twilio_stale"] is True
        assert dry["meta_complete"] is False
        assert dry["meta_coverage_status"] == "missing"

        # Partial coverage evidence (only one Twilio category) is insufficient.
        db.coverage[("twilio", "calls", "2026-01-01", "2026-01-31")] = {
            "provider": "twilio", "scope_key": "calls",
            "period_start": "2026-01-01", "period_end": "2026-01-31",
            "verified_at": datetime.now(timezone.utc).isoformat(), "record_count": 2,
        }
        partial = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31",
            refresh_snapshots=False,
        )
        assert partial["twilio_complete"] is False
        assert partial["twilio_coverage_status"] == "missing"

    asyncio.run(run())


def test_legitimate_zero_activity_and_sparse_responses_are_complete():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        twilio = FakeTwilio()
        meta = FakeMeta()
        service = BillingService(db, twilio=twilio, meta_ads=meta)

        summary = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert len(twilio.calls) == 4
        assert meta.calls == [("2026-01-01", "2026-01-31")]
        assert summary["mtd_twilio"] == 0
        assert summary["mtd_meta"] == 0
        assert summary["twilio_complete"] is True
        assert summary["meta_complete"] is True
        assert summary["twilio_coverage_status"] == "verified_zero"
        assert summary["meta_coverage_status"] == "verified_zero"
        assert len(db.snapshots) == 0  # no fabricated zero rows
        assert len(db.meta_snapshots) == 0
        assert all(v["record_count"] == 0 for v in db.coverage.values())
        assert len(db.coverage) == 5  # four Twilio categories + one Meta account

        # Dry-run relies on persisted coverage: still verified zero, no calls.
        twilio.calls.clear()
        meta.calls.clear()
        dry = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31",
            refresh_snapshots=False,
        )
        assert twilio.calls == []
        assert meta.calls == []
        assert dry["twilio_coverage_status"] == "verified_zero"
        assert dry["meta_coverage_status"] == "verified_zero"
        assert dry["twilio_complete"] is True

        # Sparse leg response (one day only) still verifies full-period coverage.
        db2 = MockDB()
        db2.add_org(primary, "Driven By Assets")
        sparse_twilio = FakeTwilio(records_by_category={
            "calls": [_usage_record("calls", "2026-01-15", 250)],
        })
        sparse_meta = FakeMeta(records=[
            {"usage_date": "2026-01-20", "spend_cents": 125, "currency": "USD"},
        ])
        sparse = await BillingService(
            db2, twilio=sparse_twilio, meta_ads=sparse_meta
        ).get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert sparse["mtd_twilio"] == 250
        assert sparse["mtd_meta"] == 125
        assert sparse["twilio_complete"] is True
        assert sparse["twilio_coverage_status"] == "complete"
        assert sparse["meta_coverage_status"] == "complete"

    asyncio.run(run())


def test_successful_refresh_then_provider_failure_remains_verified_stale():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        twilio = FakeTwilio(records_by_category={
            "calls": [_usage_record("calls", "2026-01-10", 300)],
        })
        meta = FakeMeta(records=[
            {"usage_date": "2026-01-10", "spend_cents": 200, "currency": "USD"},
        ])
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        first = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert first["twilio_coverage_status"] == "complete"
        assert first["meta_coverage_status"] == "complete"
        assert first["twilio_complete"] is True

        twilio.error = httpx.ConnectError("outage")
        meta.error = httpx.ConnectError("outage")
        second = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert second["mtd_twilio"] == 300
        assert second["mtd_meta"] == 200
        assert second["twilio_complete"] is True
        assert second["meta_complete"] is True
        assert second["twilio_stale"] is True
        assert second["meta_stale"] is True
        assert second["twilio_coverage_status"] == "stale"
        assert second["meta_coverage_status"] == "stale"

    asyncio.run(run())


def test_sync_reconciles_previously_cached_rows_omitted_by_new_response():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        # Historical row outside the synced period must be preserved.
        db.add_snapshot("calls", "2025-12-31", 999)
        twilio = FakeTwilio(records_by_category={
            "calls": [
                _usage_record("calls", "2026-01-01", 150),
                _usage_record("calls", "2026-01-02", 200),
            ],
        })
        meta = FakeMeta(records=[
            {"usage_date": "2026-01-01", "spend_cents": 100, "currency": "USD"},
            {"usage_date": "2026-01-02", "spend_cents": 200, "currency": "USD"},
        ])
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        first = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert first["mtd_twilio"] == 350
        assert first["mtd_meta"] == 300

        # New provider response omits Jan 1 entirely and corrects Jan 2.
        twilio.records_by_category = {
            "calls": [_usage_record("calls", "2026-01-02", 250)],
        }
        meta.records = [
            {"usage_date": "2026-01-02", "spend_cents": 250, "currency": "USD"},
        ]
        second = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert second["mtd_twilio"] == 250
        assert second["mtd_meta"] == 250
        assert ("calls", "2026-01-01") not in db.snapshots
        assert ("act_123", "2026-01-01") not in db.meta_snapshots
        assert ("calls", "2026-01-02") in db.snapshots
        assert ("calls", "2025-12-31") in db.snapshots  # outside scope preserved
        assert second["twilio_complete"] is True
        assert second["meta_complete"] is True
        twilio_cov = db.coverage[("twilio", "calls", "2026-01-01", "2026-01-31")]
        meta_cov = db.coverage[("meta", "act_123", "2026-01-01", "2026-01-31")]
        assert twilio_cov["record_count"] == 1
        assert meta_cov["record_count"] == 1

    asyncio.run(run())


def test_unconfigured_providers_with_cached_costs_are_qualified():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        db.add_snapshot("calls", "2026-01-15", 700)
        db.add_meta_snapshot("act_123", "2026-01-15", 500)
        twilio = FakeTwilio(configured=False)
        meta = FakeMeta(configured=False)
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        summary = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert twilio.calls == []
        assert meta.calls == []
        assert summary["twilio_configured"] is False
        assert summary["meta_configured"] is False
        assert summary["twilio_complete"] is False
        assert summary["meta_complete"] is False
        assert summary["twilio_coverage_status"] == "unconfigured"
        assert summary["meta_coverage_status"] == "unconfigured"
        # Raw cached figures remain available for callers, but qualified below.
        assert summary["mtd_twilio"] == 700
        assert summary["mtd_meta"] == 500
        assert db.coverage == {}

        from billing.report import render_expense_report_csv
        csv_body = render_expense_report_csv({
            "organization_id": primary,
            "organization_name": "Driven By Assets",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "period_start": "2026-01-01",
            "period_end": "2026-01-31",
            "summary": summary,
            "expenses": [],
        })
        assert "Twilio Usage Status,Unconfigured (cached cost unverified: 7.00)" in csv_body
        assert "Meta Ads Status,Unconfigured (cached cost unverified: 5.00)" in csv_body
        assert "Twilio cached cost unverified (provider not configured)" in csv_body
        assert "Meta cached cost unverified (provider not configured)" in csv_body

    asyncio.run(run())

def test_csv_completeness_labels_distinguish_all_coverage_states():
    from billing.report import render_expense_report_csv

    def render(prefix, status, amount, extra=None):
        summary = {
            "monthly_run_rate": 0, "mtd_static": 0, "mtd_total": amount,
            f"mtd_{prefix}": amount,
            f"{prefix}_configured": status != "unconfigured",
            f"{prefix}_coverage_status": status,
            f"{prefix}_complete": status in ("complete", "verified_zero", "stale", "not_applicable"),
            f"{prefix}_stale": status == "stale",
        }
        other = "meta" if prefix == "twilio" else "twilio"
        summary[f"mtd_{other}"] = 0
        summary[f"{other}_configured"] = True
        summary[f"{other}_coverage_status"] = "verified_zero"
        summary[f"{other}_complete"] = True
        summary[f"{other}_stale"] = False
        summary["active_expense_count"] = 0
        if extra:
            summary.update(extra)
        return render_expense_report_csv({
            "organization_id": "org-driven-by-assets",
            "organization_name": "Driven By Assets",
            "generated_at": "2026-09-01T12:00:00+00:00",
            "period_start": "2026-08-01",
            "period_end": "2026-08-31",
            "summary": summary,
            "expenses": [],
        })

    complete = render("twilio", "complete", 500)
    assert "Twilio Usage Status,Complete" in complete
    assert "Month-to-Date Total,5.00\n" in complete

    zero = render("twilio", "verified_zero", 0)
    assert "Twilio Usage Status,Complete (verified zero activity)" in zero

    stale = render("twilio", "stale", 500)
    assert "Twilio Usage Status,Stale (refresh failed; prior verified coverage retained)" in stale
    assert "Month-to-Date Total,5.00 (Twilio stale)" in stale

    missing = render("twilio", "missing", 500)
    assert "Twilio Usage Status,Unavailable (missing verified coverage)" in missing
    assert "Month-to-Date Total,5.00 (Twilio missing verified coverage)" in missing

    unconfigured = render("twilio", "unconfigured", 500)
    assert "Twilio Usage Status,Unconfigured (cached cost unverified: 5.00)" in unconfigured
    assert "Twilio cached cost unverified (provider not configured)" in unconfigured

    unconfigured_zero = render("twilio", "unconfigured", 0)
    assert "Twilio Usage Status,Unconfigured (no verified activity)" in unconfigured_zero

    not_applicable = render("twilio", "not_applicable", 0, {
        "twilio_configured": False,
    })
    assert "Twilio Usage Status,Not applicable (platform costs excluded for this organization)" in not_applicable

# ─────────────────────────────────────────────────────────────────────────────
# 9. Phase 5F.1B.4 final coverage-consistency correction
# ─────────────────────────────────────────────────────────────────────────────

def test_explicit_period_success_still_requires_historical_scope_coverage():
    async def run():
        primary = "org-driven-by-assets"
        # Twilio: historical cached untracked category contributes to total.
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        db.add_snapshot("legacy_sms", "2026-01-15", 50)
        twilio = FakeTwilio(records_by_category={
            "calls": [_usage_record("calls", "2026-01-15", 100)],
        })
        meta = FakeMeta()
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        summary = await service.get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert summary["mtd_twilio"] == 150
        assert summary["twilio_complete"] is False
        assert summary["twilio_coverage_status"] == "missing"
        assert summary["twilio_stale"] is False
        assert ("twilio", "legacy_sms", "2026-01-01", "2026-01-31") not in db.coverage

        # Meta: historical cached other account contributes to total.
        db2 = MockDB()
        db2.add_org(primary, "Driven By Assets")
        db2.add_meta_snapshot("act_legacy", "2026-01-15", 70)
        meta2 = FakeMeta(records=[
            {"usage_date": "2026-01-15", "spend_cents": 100, "currency": "USD"},
        ])
        summary2 = await BillingService(
            db2, twilio=FakeTwilio(), meta_ads=meta2
        ).get_summary(
            primary, period_start="2026-01-01", period_end="2026-01-31"
        )
        assert summary2["mtd_meta"] == 170
        assert summary2["meta_complete"] is False
        assert summary2["meta_coverage_status"] == "missing"
        assert summary2["meta_stale"] is False
    asyncio.run(run())


def test_mtd_completeness_requires_persisted_coverage_not_freshness():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        today = datetime.now(timezone.utc).date()
        yesterday = (today - timedelta(days=1)).isoformat()
        # Fresh cache rows (price 0) with no persisted coverage evidence:
        # must not be inferred complete or verified_zero.
        for cat in ("calls", "recordings", "recordingstorage", "phonenumbers"):
            db.add_snapshot(cat, yesterday, 0)
        twilio = FakeTwilio()
        meta = FakeMeta()
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        uncov = await service.get_summary(primary)
        assert uncov["mtd_twilio"] == 0
        assert uncov["twilio_stale"] is False
        assert uncov["twilio_complete"] is False
        assert uncov["twilio_coverage_status"] == "missing"

        # Same fresh cache with persisted coverage spanning the MTD period
        # is authoritative verified zero activity.
        now = datetime.now(timezone.utc).isoformat()
        for cat in ("calls", "recordings", "recordingstorage", "phonenumbers"):
            db.coverage[("twilio", cat, today.replace(day=1).isoformat(), today.isoformat())] = {
                "provider": "twilio", "scope_key": cat,
                "period_start": today.replace(day=1).isoformat(),
                "period_end": today.isoformat(),
                "verified_at": now, "record_count": 1,
            }
        cov = await service.get_summary(primary)
        assert cov["twilio_stale"] is False
        assert cov["twilio_complete"] is True
        assert cov["twilio_coverage_status"] == "verified_zero"
    asyncio.run(run())


def test_malformed_provider_response_rejected_before_reconciliation():
    async def run():
        primary = "org-driven-by-assets"
        db = MockDB()
        db.add_org(primary, "Driven By Assets")
        db.add_snapshot("calls", "2026-01-15", 500)
        db.add_meta_snapshot("act_123", "2026-01-15", 500)
        twilio = FakeTwilio(records_by_category={
            "calls": [{"usage_date": "not-a-date", "price_cents": 100}],
        })
        meta = FakeMeta(records=[
            {"usage_date": "2026-01-15", "spend_cents": -5, "currency": "USD"},
        ])
        service = BillingService(db, twilio=twilio, meta_ads=meta)
        from billing.service import TwilioSyncError, MetaSyncError
        with pytest.raises(TwilioSyncError):
            await service.sync_twilio_usage(
                start_date=date(2026, 1, 1), end_date=date(2026, 1, 31)
            )
        with pytest.raises(MetaSyncError):
            await service.sync_meta_spend(
                start_date=date(2026, 1, 1), end_date=date(2026, 1, 31)
            )
        # Existing snapshots and coverage untouched by rejected responses.
        assert db.snapshots[("calls", "2026-01-15")]["price_cents"] == 500
        assert db.meta_snapshots[("act_123", "2026-01-15")]["spend_cents"] == 500
        assert db.coverage == {}
    asyncio.run(run())
