"""
Tests for the email report subscription system
(backend/reports/{router,service,schemas,tasks}.py).

Four layers:

  1. Schemas — recipient email validation (format, count, dedupe) and
     schedule vocabulary.
  2. Service — merged get_subscriptions (org row shadows global default
     shadows catalog defaults), org-scoped upsert (insert then update),
     get_subscribers delivery resolution (enabled + approved + global
     fallback), record_sent stamping.
  3. HTTP — ADMIN gating (403 for employees), RFC 7807 shapes (unknown
     report type, invalid emails), org isolation between admins.
  4. Runner — dispatch_report fans out via ResendService (mocked),
     stamps last_sent_at, and never lets one failing org/recipient abort
     the rest (best-effort failures are counted, not raised).

Run: pytest backend/test_reports.py
"""
import asyncio
import os
import re
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

# Force Twilio mock mode: billing imports must never touch the network.
for _var in ("TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_API_KEY",
             "TWILIO_API_SECRET", "TWILIO_TWIML_APP_SID"):
    os.environ[_var] = ""

import bcrypt
import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from pydantic import ValidationError

import reports.tasks as reports_tasks
from auth.router import router as auth_router
from core.ratelimit import reset_rate_limits
from reports.router import router as reports_router
from reports.schemas import REPORT_CATALOG, ReportSubscriptionUpdateRequest
from reports.service import ReportsService, UnknownReportTypeError


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in: operators (auth), organizations, subscriptions
# ─────────────────────────────────────────────────────────────────────────────

class MockDB:
    def __init__(self):
        self.operators = {}
        self.organizations = {}
        self.subscriptions = {}   # id -> row
        self.notifications = []   # emitted feed rows
        self.events = {}          # org_id -> [event rows]
        self.leads = {}           # id -> row (contract revenue proxy)

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1, is_demo=0):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "is_demo": is_demo,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, password, role="admin", org_id=None):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash(password),
            "created_at": datetime.now(timezone.utc).isoformat(), "deleted_at": None,
            "email": None, "first_name": "Test", "last_name": "User",
            "role": role, "organization_id": org_id, "is_active": 1,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
            "training_required": 0, "training_qualified_at": None,
            "training_requalification_required": 0,
        }

    def add_subscription(self, sub_id, org_id, report_type, recipients=None,
                         schedule="daily", enabled=1, last_sent_at=None,
                         deleted_at=None):
        now = datetime.now(timezone.utc).isoformat()
        self.subscriptions[sub_id] = {
            "id": sub_id, "organization_id": org_id, "report_type": report_type,
            "recipients_json": "[]" if recipients is None else recipients,
            "schedule": schedule, "enabled": enabled,
            "last_sent_at": last_sent_at,
            "created_at": now, "updated_at": now, "deleted_at": deleted_at,
        }

    def add_event(self, org_id, event):
        self.events.setdefault(org_id, []).append(event)

    def add_lead(self, lead_id, org_id, contract_signed_at=None, offer_price=0):
        now = datetime.now(timezone.utc).isoformat()
        self.leads[lead_id] = {
            "id": lead_id, "organization_id": org_id,
            "contract_signed_at": contract_signed_at, "offer_price": offer_price,
            "deleted_at": None, "created_at": now,
        }

    # ── query emulation ─────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    def _find_subscription(self, org_id, report_type):
        for row in self.subscriptions.values():
            if (row["organization_id"] == org_id
                    and row["report_type"] == report_type
                    and row["deleted_at"] is None):
                return row
        return None

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if (op["username"] or "").lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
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
        if "FROM operators WHERE id = $1" in q:
            op = self.operators.get(params[0])
            return dict(op) if op else None
        if "SELECT name FROM organizations WHERE id" in q:
            org = self.organizations.get(params[0])
            return {"name": org["name"]} if org else None
        if "FROM organization_analytics_settings" in q:
            return None
        if "FROM report_subscriptions WHERE organization_id = $1 AND report_type = $2" in q:
            row = self._find_subscription(params[0], params[1])
            return dict(row) if row else None
        if "FROM report_subscriptions s JOIN organizations o" in q and "s.organization_id = $1" in q:
            result = self._delivery_row(params[0], params[1])
            return result
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "SUM(offer_price)" in q and "FROM leads" in q:
            total = 0
            for row in self.leads.values():
                if row["deleted_at"] is not None:
                    continue
                if row["contract_signed_at"] is None:
                    continue
                if params[0] <= row["contract_signed_at"] < params[1]:
                    if row.get("organization_id") == params[2]:
                        total += row["offer_price"] or 0
            return total
        raise AssertionError(f"Unexpected fetchval: {q}")

    def _eligible_org(self, org_id):
        if not org_id or not str(org_id).strip():
            return None
        org = self.organizations.get(org_id)
        if not org or org.get("is_approved") != 1 or int(org.get("is_demo") or 0) != 0:
            return None
        if org_id == "org-demo-sandbox" or str(org_id).startswith("training-sandbox-"):
            return None
        return org

    def _delivery_row(self, org_id, report_type):
        row = self._find_subscription(org_id, report_type)
        if row is None or row["enabled"] != 1:
            return None
        if self._eligible_org(org_id) is None:
            return None
        return {
            "org_id": org_id,
            "recipients_json": row["recipients_json"],
            "last_sent_at": row["last_sent_at"],
        }

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "FROM report_subscriptions WHERE organization_id = $1" in q and "organization_id IS NULL" not in q:
            return [
                dict(r) for r in self.subscriptions.values()
                if r["organization_id"] == params[0]
                and r["report_type"] in params[1]
                and r["deleted_at"] is None
            ]
        if "FROM report_subscriptions s JOIN organizations o" in q:
            if "AND s.organization_id = $2" in q:
                report_type, selected_org = params[0], params[1]
                rows = []
                r = self._delivery_row(selected_org, report_type)
                if r:
                    rows.append(r)
                return rows
            report_type = params[0]
            rows = []
            for r in self.subscriptions.values():
                if r["report_type"] != report_type or r["deleted_at"] is not None:
                    continue
                delivery = self._delivery_row(r["organization_id"], report_type)
                if delivery:
                    rows.append(delivery)
            return rows
        if "FROM notification_preferences WHERE event_type = $1" in q:
            return []
        if "FROM events e" in q:
            org_id, start_iso, end_iso = params[0], params[1], params[2]
            rows = []
            for e in self.events.get(org_id, []):
                raw = str(e.get("event_time") or "")
                try:
                    ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                    start = datetime.fromisoformat(str(start_iso).replace("Z", "+00:00"))
                    end = datetime.fromisoformat(str(end_iso).replace("Z", "+00:00"))
                except ValueError:
                    continue
                if not (start <= ts < end):
                    continue
                row = dict(e)
                op = next(
                    (
                        o for o in self.operators.values()
                        if o.get("username") == e.get("operator_id")
                        and o.get("deleted_at") is None
                        and o.get("is_active") == 1
                        and o.get("organization_id") == org_id
                    ),
                    None,
                )
                row["operator_pk"] = op["id"] if op else None
                ao = next(
                    (
                        o for o in self.operators.values()
                        if o.get("id") == e.get("assigned_operator_id")
                        and o.get("deleted_at") is None
                        and o.get("is_active") == 1
                        and o.get("organization_id") == org_id
                    ),
                    None,
                )
                row["assignee_pk"] = ao["id"] if ao else None
                rows.append(row)
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO report_subscriptions"):
            sub_id, org_id, rtype = params[0], params[1], params[2]
            recipients_json, schedule, enabled, now = params[3], params[4], params[5], params[6]
            existing = self._find_subscription(org_id, rtype)
            if existing is not None:
                existing.update(
                    recipients_json=recipients_json, schedule=schedule,
                    enabled=enabled, updated_at=now,
                )
            else:
                self.subscriptions[sub_id] = {
                    "id": sub_id, "organization_id": org_id, "report_type": rtype,
                    "recipients_json": recipients_json, "schedule": schedule,
                    "enabled": enabled, "last_sent_at": None,
                    "created_at": now, "updated_at": now, "deleted_at": None,
                }
            return "INSERT 0 1"
        if q.startswith("UPDATE report_subscriptions SET"):
            org_id, now, rtype = params[0], params[1], params[2]
            row = self._find_subscription(org_id, rtype)
            if row is None:
                return "UPDATE 0"
            row["last_sent_at"] = now
            row["updated_at"] = now
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def executemany(self, query, rows):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO notifications"):
            self.notifications.extend(list(rows))
            return len(rows)
        raise AssertionError(f"Unexpected executemany: {q}")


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
    app.include_router(reports_router)
    app.state.db = db
    return TestClient(app)


def _authed_client(role="admin", org_id="org-1"):
    """Fresh DB + client with one operator of the given role, logged in."""
    reset_rate_limits()
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_org("org-2", "Second Org", approved=1)
    if org_id not in db.organizations:
        db.add_org(org_id, org_id, approved=1, is_demo=1 if org_id == "org-demo-sandbox" else 0)
    db.add_operator("op-1", "admin", "Admin123!", role=role, org_id=org_id)
    client = make_client(db)
    r = client.post("/api/auth/login", json={"username": "admin", "password": "Admin123!"})
    assert r.status_code == 200, r.text
    headers = {"Authorization": f"Bearer {r.json()['access_token']}"}
    return db, client, headers


# ─────────────────────────────────────────────────────────────────────────────
# 1. Schema validation
# ─────────────────────────────────────────────────────────────────────────────

def test_recipients_validated_normalized_and_deduped():
    req = ReportSubscriptionUpdateRequest(
        recipients=["  Owner@Example.com ", "owner@example.com", "manager@example.com"],
        schedule="daily",
        enabled=True,
    )
    assert req.recipients == ["owner@example.com", "manager@example.com"]


def test_recipients_reject_invalid_email():
    with pytest.raises(ValidationError, match="Invalid email"):
        ReportSubscriptionUpdateRequest(recipients=["not-an-email"], schedule="daily")


def test_recipients_reject_more_than_50():
    with pytest.raises(ValidationError, match="at most 50"):
        ReportSubscriptionUpdateRequest(
            recipients=[f"user{i}@example.com" for i in range(51)],
            schedule="daily",
        )


def test_schedule_rejects_unknown_vocabulary():
    with pytest.raises(ValidationError, match="Invalid schedule"):
        ReportSubscriptionUpdateRequest(
            recipients=["owner@example.com"], schedule="hourly"
        )


# ─────────────────────────────────────────────────────────────────────────────
# 2. Service — merge, upsert, subscribers, record_sent
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_get_subscriptions_returns_catalog_defaults_with_no_rows():
    db = MockDB()
    service = ReportsService(db)
    items = await service.get_subscriptions("org-1")
    assert len(items) == len(REPORT_CATALOG)
    for item in items:
        assert item["recipients"] == []
        assert item["is_org_override"] is False
        assert item["enabled"] is False
        assert item["schedule"] == REPORT_CATALOG[item["report_type"]]["default_schedule"]
        assert item["allowed_schedules"] == [REPORT_CATALOG[item["report_type"]]["default_schedule"]]


@pytest.mark.asyncio
async def test_get_subscriptions_org_row_never_uses_global_default():
    db = MockDB()
    db.add_subscription("g1", None, "daily_briefing", recipients='["global@example.com"]')
    db.add_subscription("o1", "org-1", "daily_briefing", recipients='["org@example.com"]', schedule="weekly")
    service = ReportsService(db)

    items = await service.get_subscriptions("org-1")
    by_type = {i["report_type"]: i for i in items}

    assert by_type["daily_briefing"]["recipients"] == ["org@example.com"]
    assert by_type["daily_briefing"]["is_org_override"] is True
    # Incompatible historical schedule is identified, not rewritten or hidden.
    assert by_type["daily_briefing"]["schedule"] == "daily"
    assert by_type["daily_briefing"]["stored_schedule"] == "weekly"
    assert by_type["daily_briefing"]["schedule_incompatible"] is True
    assert by_type["daily_briefing"]["allowed_schedules"] == ["daily"]
    # Types without an org row never inherit NULL-org global defaults.
    assert by_type["monthly_financial_summary"]["recipients"] == []
    assert by_type["monthly_financial_summary"]["is_org_override"] is False


@pytest.mark.asyncio
async def test_get_subscriptions_requires_explicit_organization():
    from core.authorization import OrganizationScopeError
    service = ReportsService(MockDB())
    with pytest.raises(OrganizationScopeError):
        await service.get_subscriptions(None)
    with pytest.raises(OrganizationScopeError):
        await service.get_subscriptions("   ")


@pytest.mark.asyncio
async def test_upsert_creates_then_updates_org_row():
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    service = ReportsService(db)

    first = await service.upsert_subscription(
        "org-1", "daily_briefing", ["a@example.com"], "daily", True
    )
    assert first["recipients_json"] == '["a@example.com"]'
    assert first["last_sent_at"] is None

    second = await service.upsert_subscription(
        "org-1", "daily_briefing", ["b@example.com"], None, False
    )
    assert second["recipients_json"] == '["b@example.com"]'
    assert second["schedule"] == "daily"
    assert second["enabled"] == 0
    assert db._find_subscription("org-1", "daily_briefing") is not None


@pytest.mark.asyncio
async def test_upsert_rejects_incompatible_schedule_and_empty_enabled_recipients():
    from reports.service import InvalidScheduleError, SubscriptionValidationError
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    service = ReportsService(db)
    with pytest.raises(InvalidScheduleError):
        await service.upsert_subscription(
            "org-1", "daily_briefing", ["a@example.com"], "weekly", True
        )
    with pytest.raises(SubscriptionValidationError):
        await service.upsert_subscription(
            "org-1", "daily_briefing", [], None, True
        )
    # Disabled with empty recipients is valid and never delivers.
    row = await service.upsert_subscription("org-1", "daily_briefing", [], None, False)
    assert row["enabled"] == 0
    assert await service.get_subscribers("daily_briefing") == []


@pytest.mark.asyncio
async def test_upsert_rejects_unknown_report_type():
    db = MockDB()
    service = ReportsService(db)
    with pytest.raises(UnknownReportTypeError):
        await service.upsert_subscription("org-1", "made_up_report", ["a@example.com"], "daily", True)


@pytest.mark.asyncio
async def test_get_subscribers_resolution_and_global_fallback_retired():
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_org("org-2", "Second Org", approved=1)
    db.add_org("org-3", "Unapproved Org", approved=0)
    db.add_org("org-4", "Fourth Org", approved=1)
    db.add_org("org-demo-sandbox", "Demo Org", approved=1, is_demo=1)
    db.add_org("training-sandbox-1", "Training Sandbox", approved=1)

    # org-1 has its own enabled row; org-2 disabled; org-3 unapproved;
    # org-4 has no row at all and must NOT receive the global default.
    db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com", "b@example.com"]')
    db.add_subscription("s2", "org-2", "daily_briefing", recipients='["c@example.com"]', enabled=0)
    db.add_subscription("s3", "org-3", "daily_briefing", recipients='["unapproved@example.com"]')
    db.add_subscription("s4", "org-demo-sandbox", "daily_briefing", recipients='["demo@example.com"]')
    db.add_subscription("s5", "training-sandbox-1", "daily_briefing", recipients='["training@example.com"]')
    db.add_subscription("g1", None, "daily_briefing", recipients='["global@example.com"]')

    service = ReportsService(db)
    subscribers = await service.get_subscribers("daily_briefing")
    by_org = {s["organization_id"]: s["recipients"] for s in subscribers}

    assert by_org == {"org-1": ["a@example.com", "b@example.com"]}
    assert "org-4" not in by_org

    # Manual targeting narrows to one explicit org, still applying eligibility.
    targeted = await service.get_subscribers("daily_briefing", organization_id="org-1")
    assert [s["organization_id"] for s in targeted] == ["org-1"]
    assert await service.get_subscribers("daily_briefing", organization_id="org-4") == []


@pytest.mark.asyncio
async def test_get_subscribers_skips_empty_recipients():
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing", recipients="[]")
    service = ReportsService(db)
    assert await service.get_subscribers("daily_briefing") == []


@pytest.mark.asyncio
async def test_missing_organization_scope_fails_closed():
    from core.authorization import OrganizationScopeError
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    service = ReportsService(db)
    with pytest.raises(OrganizationScopeError):
        await service.record_sent(None, "daily_briefing")
    with pytest.raises(OrganizationScopeError):
        await service.record_sent("  ", "daily_briefing")
    with pytest.raises(OrganizationScopeError):
        await service.resolve_delivery(None, "daily_briefing")
    with pytest.raises(OrganizationScopeError):
        await service.upsert_subscription(None, "daily_briefing", ["a@example.com"], None, True)


@pytest.mark.asyncio
async def test_record_sent_stamps_only_org_row():
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    db.add_org("org-2", "Second Org")
    db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com"]')
    db.add_subscription("s2", "org-2", "daily_briefing", recipients='["b@example.com"]')
    service = ReportsService(db)

    await service.record_sent("org-1", "daily_briefing")
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is not None
    assert db._find_subscription("org-2", "daily_briefing")["last_sent_at"] is None


# ─────────────────────────────────────────────────────────────────────────────
# 3. HTTP — gating, RFC 7807, org isolation
# ─────────────────────────────────────────────────────────────────────────────

def test_get_report_settings_requires_admin():
    _, client, headers = _authed_client(role="employee")
    r = client.get("/api/admin/report-settings", headers=headers)
    assert r.status_code == 403
    body = r.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/forbidden"
    assert body["status"] == 403


def test_patch_report_settings_requires_admin():
    _, client, headers = _authed_client(role="employee")
    r = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["a@example.com"], "schedule": "daily", "enabled": True},
        headers=headers,
    )
    assert r.status_code == 403


def test_get_report_settings_lists_catalog_with_defaults():
    db, client, headers = _authed_client(role="admin")
    r = client.get("/api/admin/report-settings", headers=headers)
    assert r.status_code == 200
    items = r.json()["items"]
    assert len(items) == len(REPORT_CATALOG)
    briefing = next(i for i in items if i["report_type"] == "daily_briefing")
    assert briefing["recipients"] == []
    assert briefing["enabled"] is False
    assert briefing["is_org_override"] is False
    assert briefing["allowed_schedules"] == ["daily"]
    assert briefing["schedule_description"]


def test_patch_report_settings_disabled_empty_recipients_and_schedule_validation():
    db, client, headers = _authed_client(role="admin")
    r = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": [], "enabled": False},
        headers=headers,
    )
    assert r.status_code == 200, r.text
    assert r.json()["recipients"] == []
    assert r.json()["enabled"] is False

    r2 = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["a@example.com"], "enabled": True},
        headers=headers,
    )
    assert r2.status_code == 200, r2.text

    r3 = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": [], "enabled": True},
        headers=headers,
    )
    assert r3.status_code == 422

    r4 = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["a@example.com"], "schedule": "weekly", "enabled": True},
        headers=headers,
    )
    assert r4.status_code == 422
    assert r4.json()["detail"]["type"] == "https://dba-system.example.com/errors/validation"


def test_report_settings_demo_and_training_orgs_denied():
    _, client, headers = _authed_client(role="admin", org_id="org-demo-sandbox")
    r = client.get("/api/admin/report-settings", headers=headers)
    assert r.status_code == 403
    assert r.json()["detail"]["type"].endswith("/demo-restricted")

    _, client2, headers2 = _authed_client(role="admin", org_id="training-sandbox-abc")
    r2 = client2.get("/api/admin/report-settings", headers=headers2)
    assert r2.status_code == 403


def test_patch_report_settings_creates_org_override():
    db, client, headers = _authed_client(role="admin")
    r = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["owner@example.com", "manager@example.com"],
              "schedule": "daily", "enabled": True},
        headers=headers,
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["report_type"] == "daily_briefing"
    assert body["recipients"] == ["owner@example.com", "manager@example.com"]
    assert body["is_org_override"] is True

    # The persisted org row shows up in the merged GET.
    r2 = client.get("/api/admin/report-settings", headers=headers)
    briefing = next(i for i in r2.json()["items"] if i["report_type"] == "daily_briefing")
    assert briefing["recipients"] == ["owner@example.com", "manager@example.com"]
    assert briefing["is_org_override"] is True


def test_patch_report_settings_invalid_email_is_rfc7807_422():
    _, client, headers = _authed_client(role="admin")
    r = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["not-an-email"], "schedule": "daily", "enabled": True},
        headers=headers,
    )
    assert r.status_code == 422
    body = r.json()
    assert body["type"] == "https://dba-system.example.com/errors/validation"
    assert body["status"] == 422
    assert any("Invalid email" in e["message"] for e in body["errors"])


def test_patch_report_settings_unknown_type_is_rfc7807_422():
    _, client, headers = _authed_client(role="admin")
    r = client.patch(
        "/api/admin/report-settings/made_up_report",
        json={"recipients": ["a@example.com"], "schedule": "daily", "enabled": True},
        headers=headers,
    )
    assert r.status_code == 422
    body = r.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/validation"
    assert "made_up_report" in body["detail"]


def test_report_settings_org_isolation():
    db, client, headers = _authed_client(role="admin", org_id="org-1")
    # org-1 admin saves an override.
    r = client.patch(
        "/api/admin/report-settings/daily_briefing",
        json={"recipients": ["org1@example.com"], "schedule": "daily", "enabled": True},
        headers=headers,
    )
    assert r.status_code == 200

    # A second admin in org-2 sees catalog defaults, not org-1's override.
    _, client2, headers2 = _authed_client(role="admin", org_id="org-2")
    r2 = client2.get("/api/admin/report-settings", headers=headers2)
    briefing = next(i for i in r2.json()["items"] if i["report_type"] == "daily_briefing")
    assert briefing["recipients"] == []
    assert briefing["is_org_override"] is False


# ─────────────────────────────────────────────────────────────────────────────
# 4. Runner — dispatch fan-out (Resend mocked)
# ─────────────────────────────────────────────────────────────────────────────

class FakeResend:
    def __init__(self):
        self.sent = []

    async def send_html(self, to_email, subject, html_body, from_email=None,
                        reply_to=None, attachments=None):
        self.sent.append({"to": to_email, "subject": subject, "from_email": from_email, "html_body": html_body})
        return {"id": f"mock_{to_email}", "status": "SENT"}


@pytest.mark.asyncio
async def test_dispatch_daily_briefing_fans_out_and_stamps_last_sent(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_org("org-2", "Second Org", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing",
                        recipients='["a@example.com", "b@example.com"]')
    db.add_subscription("s2", "org-2", "daily_briefing", recipients='["c@example.com"]')
    # events.operator_id is the operator USERNAME; seed the matching operator
    # so the followup.due notification resolves to a real operators.id.
    db.add_operator("operator-1", "op-1", "Admin123!", role="admin", org_id="org-1")
    db.add_event("org-1", {
        "id": "ev-1", "event_time": "2026-08-13T09:30:00Z", "outcome_notes": "Call back",
        "status": "Pending", "lead_id": "lead-1", "agent_id": None,
        "operator_id": "op-1", "lead_address": "123 Main St", "lead_owner": "Jane Doe",
        "lead_phone": "555-0100", "agent_name": None, "agent_phone": None,
    })

    fake = FakeResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)

    summary = await reports_tasks.dispatch_report(
        "daily_briefing", db, now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)
    )

    assert summary["orgs_processed"] == 2
    assert summary["emails_sent"] == 3
    assert len(summary["failures"]) == 0
    assert sorted(x["to"] for x in fake.sent) == [
        "a@example.com", "b@example.com", "c@example.com"
    ]
    assert all("Follow-up Briefings" in x["subject"] for x in fake.sent)
    assert all(x["from_email"] == "acquisitions@drivenbyassets.com" for x in fake.sent)
    # last_sent_at stamped on both org rows.
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is not None
    assert db._find_subscription("org-2", "daily_briefing")["last_sent_at"] is not None
    # followup.due notifications emitted best-effort for the operator.
    assert len(db.notifications) == 1


@pytest.mark.asyncio
async def test_dispatch_survives_send_failures(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing",
                        recipients='["good@example.com", "bad@example.com"]')

    class FlakyResend(FakeResend):
        async def send_html(self, to_email, subject, html_body, **kwargs):
            if to_email == "bad@example.com":
                raise RuntimeError("provider rejected")
            return await super().send_html(to_email, subject, html_body, **kwargs)

    fake = FlakyResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)

    summary = await reports_tasks.dispatch_report(
        "daily_briefing", db, now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)
    )

    assert summary["emails_sent"] == 1
    assert len(summary["failures"]) == 1
    assert summary["failures"][0]["email"] == "bad@example.com"
    # At least one successful send still stamps the org row.
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is not None


@pytest.mark.asyncio
async def test_dispatch_monthly_financial_summary(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription("s1", "org-1", "monthly_financial_summary",
                        recipients='["finance@example.com"]', schedule="monthly")
    db.add_lead("lead-1", "org-1", contract_signed_at="2026-08-05T12:00:00Z", offer_price=15000000)

    class FakeBillingService:
        def __init__(self, conn):
            self.conn = conn

        async def get_summary(self, org_id, **kwargs):
            assert org_id == "org-1"
            assert kwargs.get("period_start") == "2026-08-01"
            assert kwargs.get("period_end") == "2026-08-31"
            return {
                "monthly_run_rate": 120000, "mtd_static": 120000,
                "mtd_twilio": 5000, "mtd_meta": 2500, "mtd_total": 127500,
                "active_expense_count": 3, "twilio_configured": True,
                "twilio_stale": False, "twilio_synced_at": None,
                "meta_configured": True, "meta_stale": False, "meta_synced_at": None,
            }

    class FakePerformanceAnalyticsService:
        def __init__(self, conn):
            self.conn = conn

        async def get_performance(self, **kwargs):
            return {
                "period": {"start_date": "2026-08-01", "end_date": "2026-08-31"},
                "people": [],
                "aggregate": {
                    "raw_counts": {
                        "offers_submitted": 4, "contracts_signed": 1,
                        "acquisition_contract_value_cents": 15000000,
                        "assignments_secured": 1, "deals_closed": 1,
                        "actual_assignment_fee_cents": 950000,
                        "funds_received_cents": 700000,
                        "outstanding_receivables_cents": 250000,
                        "deal_gross_profit_cents": 900000,
                    },
                },
            }

    fake = FakeResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)
    monkeypatch.setattr(reports_tasks, "BillingService", FakeBillingService)
    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformanceAnalyticsService)

    summary = await reports_tasks.dispatch_report(
        "monthly_financial_summary", db, now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
    )

    assert summary["emails_sent"] == 1
    assert len(summary["failures"]) == 0
    subject = fake.sent[0]["subject"]
    assert "Driven By Assets" in subject
    assert "Financial Summary" in subject
    assert "August 2026" in subject
    body = fake.sent[0]["html_body"]
    assert "Acquisition contract value (purchase price)" in body
    assert "Contract revenue proxy" not in body
    assert "Previous month total costs" in body
    assert "$9,500" in body
    # Org row stamped.
    assert db._find_subscription("org-1", "monthly_financial_summary")["last_sent_at"] is not None


@pytest.mark.asyncio
async def test_dispatch_unknown_report_type_is_noop():
    db = MockDB()
    summary = await reports_tasks.dispatch_report("made_up_report", db)
    assert summary["orgs_processed"] == 0
    assert summary["emails_sent"] == 0


@pytest.mark.asyncio
async def test_weekly_team_performance_uses_canonical_metrics(monkeypatch):
    class TeamReportDB:
        async def fetchrow(self, query, *params):
            return None

        async def fetch(self, query, *params):
            return []

    class FakePerformanceAnalyticsService:
        def __init__(self, conn):
            self.conn = conn

        async def get_performance(self, **kwargs):
            def metric(key, value, unit="count"):
                return {"key": key, "label": key, "value": value, "unit": unit, "available": True}
            return {
                "period": {"start_date": "2026-12-21", "end_date": "2026-12-27"},
                "people": [{
                    "operator_id": "op-1", "name": "Riley Rep", "is_active": True,
                    "metrics": {
                        "activity": {
                            "valid_attempts": metric("valid_attempts", 5),
                            "human_contacts": metric("human_contacts", 3),
                            "meaningful_conversations": metric("meaningful_conversations", 2),
                            "appointments_booked": metric("appointments_booked", 1),
                            "talk_time_seconds": metric("talk_time_seconds", 130, "seconds"),
                        },
                        "results": {"contracts_signed": metric("contracts_signed", 1)},
                    },
                }],
            }

    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformanceAnalyticsService)
    subject, html_body = await reports_tasks._build_weekly_team_performance(
        TeamReportDB(), "org-1", "Test Org"
    )
    assert "Team Performance" in subject
    assert "<th>Valid Attempts</th>" in html_body
    assert "<th>Contracts Secured</th>" in html_body
    assert ">5</td>" in html_body
    assert ">3</td>" in html_body
    assert "2:10" in html_body
    assert "Buyer Dials" not in html_body

# ─────────────────────────────────────────────────────────────────────────────
# 5. Phase 5F.1B.4 — fixed schedules, rerun dedupe, dry-run, live revalidation
# ─────────────────────────────────────────────────────────────────────────────

def test_fixed_schedule_catalog_and_period_boundaries():
    from reports.schedule import resolve_report_period
    for report_type, meta in REPORT_CATALOG.items():
        assert meta["allowed_schedules"] == (meta["default_schedule"],)

    # Monthly report on the first day of January at 04:30 UTC is still
    # December 31 in America/New_York -> previous month is November.
    before_midnight = resolve_report_period(
        "monthly_financial_summary", "America/New_York",
        now=datetime(2027, 1, 1, 4, 30, tzinfo=timezone.utc),
    )
    assert (before_midnight.start_date, before_midnight.end_date) == ("2026-11-01", "2026-11-30")
    after_midnight = resolve_report_period(
        "monthly_financial_summary", "America/New_York",
        now=datetime(2027, 1, 1, 5, 30, tzinfo=timezone.utc),
    )
    assert (after_midnight.start_date, after_midnight.end_date) == ("2026-12-01", "2026-12-31")
    assert after_midnight.label == "December 2026"

    # DST spring-forward day in New York is a 23-hour local day.
    dst_day = resolve_report_period(
        "daily_briefing", "America/New_York",
        now=datetime(2026, 3, 8, 12, 0, tzinfo=timezone.utc),
    )
    assert dst_day.start_date == "2026-03-08"
    assert dst_day.start_utc.startswith("2026-03-08T05:00:00")
    assert dst_day.end_utc.startswith("2026-03-09T04:00:00")

    # Weekly report delivered Monday covers the trailing 7 days and dedupes
    # within the local week starting Monday.
    weekly = resolve_report_period(
        "weekly_team_performance", "America/New_York",
        now=datetime(2026, 3, 9, 12, 0, tzinfo=timezone.utc),
    )
    assert weekly.end_date == "2026-03-09"
    assert weekly.start_date == "2026-03-03"
    assert weekly.delivery_window_start_utc.startswith("2026-03-09T04:00:00")


def test_delivery_dedupe_uses_reporting_period_window():
    from reports.schedule import delivery_already_recorded
    now = datetime(2026, 3, 9, 12, 30, tzinfo=timezone.utc)
    assert delivery_already_recorded("2026-03-09T12:05:00+00:00", "weekly_team_performance", "America/New_York", now=now) is True
    assert delivery_already_recorded("2026-03-08T12:05:00+00:00", "weekly_team_performance", "America/New_York", now=now) is False
    # Monthly: delivered on the 1st suppresses reruns during that month.
    jan_now = datetime(2027, 1, 15, 12, 0, tzinfo=timezone.utc)
    assert delivery_already_recorded("2027-01-01T12:05:00+00:00", "monthly_financial_summary", "America/New_York", now=jan_now) is True
    assert delivery_already_recorded("2026-12-01T12:05:00+00:00", "monthly_financial_summary", "America/New_York", now=jan_now) is False


@pytest.mark.asyncio
async def test_dispatch_dry_run_performs_no_mutations(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com"]')
    db.add_operator("operator-1", "op-1", "Admin123!", role="admin", org_id="org-1")
    db.add_event("org-1", {
        "id": "ev-1", "event_time": "2026-08-13T09:30:00Z", "outcome_notes": "Call back",
        "status": "Pending", "lead_id": None, "agent_id": None, "buyer_id": None,
        "operator_id": "op-1", "agent_name": "Agent", "agent_phone": "555-0100",
    })

    class ExplodingResend:
        def __init__(self):
            raise AssertionError("dry-run must not construct a provider client")

    monkeypatch.setattr(reports_tasks, "ResendService", ExplodingResend)
    summary = await reports_tasks.dispatch_report(
        "daily_briefing", db, dry_run=True,
        now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc),
    )
    assert summary["dry_run"] is True
    assert summary["emails_sent"] == 0
    assert summary["emails_would_send"] == 1
    assert db.notifications == []
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is None


@pytest.mark.asyncio
async def test_dispatch_manual_org_targeting_and_rerun_dedupe(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_org("org-2", "Second Org", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com"]')
    db.add_subscription("s2", "org-2", "daily_briefing", recipients='["b@example.com"]')
    fake = FakeResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)

    day1 = datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)
    first = await reports_tasks.dispatch_report(
        "daily_briefing", db, organization_id="org-2", now=day1
    )
    assert first["emails_sent"] == 1
    assert [x["to"] for x in fake.sent] == ["b@example.com"]
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is None

    # Ordinary rerun of the same reporting period is suppressed.
    rerun = await reports_tasks.dispatch_report(
        "daily_briefing", db, organization_id="org-2", now=day1
    )
    assert rerun["emails_sent"] == 0
    assert rerun["orgs_skipped"] == 1
    assert len(fake.sent) == 1

    # Next local day delivers again.
    day2 = datetime(2026, 8, 14, 12, 0, tzinfo=timezone.utc)
    next_day = await reports_tasks.dispatch_report(
        "daily_briefing", db, organization_id="org-2", now=day2
    )
    assert next_day["emails_sent"] == 1
    assert [x["to"] for x in fake.sent] == ["b@example.com", "b@example.com"]


@pytest.mark.asyncio
async def test_dispatch_skips_when_org_or_subscription_changes_before_delivery(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com"]')
    db.add_operator("operator-1", "op-1", "Admin123!", role="admin", org_id="org-1")
    db.add_event("org-1", {
        "id": "ev-1", "event_time": "2026-08-13T09:30:00Z", "outcome_notes": "Call back",
        "status": "Pending", "lead_id": None, "agent_id": None, "buyer_id": None,
        "operator_id": "op-1", "agent_name": "Agent", "agent_phone": "555-0100",
    })
    fake = FakeResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)

    original = ReportsService.resolve_delivery
    calls = {"count": 0}

    async def mutate_after_generation(self, org_id, report_type):
        calls["count"] += 1
        if calls["count"] == 2:
            # Subscription disabled between generation and immediate
            # pre-delivery revalidation.
            db._find_subscription("org-1", "daily_briefing")["enabled"] = 0
        return await original(self, org_id, report_type)

    monkeypatch.setattr(ReportsService, "resolve_delivery", mutate_after_generation)
    summary = await reports_tasks.dispatch_report(
        "daily_briefing", db,
        now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc),
    )
    assert calls["count"] >= 2
    assert summary["emails_sent"] == 0
    assert fake.sent == []
    assert db.notifications == []
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is None

@pytest.mark.asyncio
async def test_dispatch_never_delivers_disabled_subscription(monkeypatch):
    db = MockDB()
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_subscription(
        "s1", "org-1", "daily_briefing", recipients='["a@example.com"]', enabled=0
    )
    fake = FakeResend()
    monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)
    summary = await reports_tasks.dispatch_report(
        "daily_briefing", db,
        now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc),
    )
    assert summary["emails_sent"] == 0
    assert fake.sent == []
    assert db._find_subscription("org-1", "daily_briefing")["last_sent_at"] is None


@pytest.mark.asyncio
async def test_dry_run_monthly_builder_disables_snapshot_refresh(monkeypatch):
    captured = {}

    class FakeBilling:
        def __init__(self, db):
            self.db = db

        async def get_summary(self, org_id, **kwargs):
            captured["refresh_snapshots"] = kwargs.get("refresh_snapshots")
            captured["period_start"] = kwargs.get("period_start")
            captured["period_end"] = kwargs.get("period_end")
            return {
                "monthly_run_rate": 1000, "mtd_static": 200, "mtd_twilio": 0,
                "mtd_meta": 0, "mtd_total": 200, "active_expense_count": 1,
            }

    class FakePerformance:
        def __init__(self, db):
            self.db = db

        async def get_performance(self, **kwargs):
            return {
                "aggregate": {"raw_counts": {"offers_submitted": 1}},
                "period": {"start_date": kwargs["start_date"], "end_date": kwargs["end_date"]},
                "people": [],
            }

    monkeypatch.setattr(reports_tasks, "BillingService", FakeBilling)
    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformance)
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    subject, body = await reports_tasks._build_monthly_financial_summary(
        db, "org-1", "Driven By Assets", dry_run=True,
        now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
    )
    assert captured["refresh_snapshots"] is False
    assert captured["period_start"] == "2026-08-01"
    assert captured["period_end"] == "2026-08-31"
    assert "August 2026" in subject
    assert "Previous month total costs" in body

# ─────────────────────────────────────────────────────────────────────────────
# 8. Phase 5F.1B.4 correction: delivery-time authorization + workflow concurrency
# ─────────────────────────────────────────────────────────────────────────────

def test_reports_workflow_normalizes_concurrency_group_by_report_type():
    from pathlib import Path
    workflow = Path(__file__).resolve().parent.joinpath(".github", "workflows", "reports.yml").read_text(encoding="utf-8")
    assert "github.event.schedule ||" not in workflow
    concurrency_block = workflow.split("concurrency:", 1)[1].split("jobs:", 1)[0]
    assert "github.event.inputs.report_type" in concurrency_block
    assert "'monthly_financial_summary'" in concurrency_block
    assert "'weekly_team_performance'" in concurrency_block
    assert "'daily_briefing'" in concurrency_block
    assert "cancel-in-progress: false" in concurrency_block


@pytest.mark.asyncio
async def test_monthly_report_labels_incomplete_and_stale_costs(monkeypatch):
    class IncompleteBilling:
        def __init__(self, db):
            self.db = db

        async def get_summary(self, org_id, **kwargs):
            return {
                "monthly_run_rate": 100000, "mtd_static": 100000,
                "mtd_twilio": 5000, "mtd_meta": 2500, "mtd_total": 107500,
                "active_expense_count": 1,
                "twilio_configured": True, "twilio_stale": True,
                "twilio_complete": False,
                "meta_configured": True, "meta_stale": False,
                "meta_complete": True,
            }

    class FakePerformance:
        def __init__(self, db):
            self.db = db

        async def get_performance(self, **kwargs):
            return {
                "aggregate": {"raw_counts": {}},
                "period": {"start_date": kwargs["start_date"], "end_date": kwargs["end_date"]},
                "people": [],
            }

    monkeypatch.setattr(reports_tasks, "BillingService", IncompleteBilling)
    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformance)
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    subject, body = await reports_tasks._build_monthly_financial_summary(
        db, "org-1", "Driven By Assets",
        now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
    )
    assert "Unavailable (missing verified coverage)" in body
    assert "$25.00" in body  # Meta remains available
    assert "Twilio unavailable/missing verified coverage" in body
    assert "$1,075.00 (Twilio unavailable/missing verified coverage)" in body
    assert "not authoritative" in body


@pytest.mark.asyncio
async def test_monthly_report_labels_stale_but_complete_costs(monkeypatch):
    class StaleBilling:
        def __init__(self, db):
            self.db = db

        async def get_summary(self, org_id, **kwargs):
            return {
                "monthly_run_rate": 100000, "mtd_static": 100000,
                "mtd_twilio": 5000, "mtd_meta": 2500, "mtd_total": 107500,
                "active_expense_count": 1,
                "twilio_configured": True, "twilio_stale": True,
                "twilio_complete": True,
                "meta_configured": True, "meta_stale": False,
                "meta_complete": True,
            }

    class FakePerformance:
        def __init__(self, db):
            self.db = db

        async def get_performance(self, **kwargs):
            return {
                "aggregate": {"raw_counts": {}},
                "period": {"start_date": kwargs["start_date"], "end_date": kwargs["end_date"]},
                "people": [],
            }

    monkeypatch.setattr(reports_tasks, "BillingService", StaleBilling)
    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformance)
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")
    _, body = await reports_tasks._build_monthly_financial_summary(
        db, "org-1", "Driven By Assets",
        now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
    )
    assert "$50.00 (stale - refresh failed)" in body
    assert "Twilio stale" in body


@pytest.mark.asyncio
async def test_delivery_revalidates_before_each_send_and_stops_on_config_change(monkeypatch):
    # 1) recipient removed during execution after first send
    for mutation in ("remove_recipient", "disable_subscription", "ineligible_org"):
        db = MockDB()
        db.add_org("org-1", "Driven By Assets", approved=1)
        db.add_subscription(
            "s1", "org-1", "daily_briefing",
            recipients='["a@example.com", "b@example.com"]',
        )

        class MutatingResend:
            def __init__(self):
                self.sent = []

            async def send_html(self, *, to_email, subject, html_body,
                                from_email, reply_to=None):
                self.sent.append(to_email)
                if to_email == "a@example.com":
                    if mutation == "remove_recipient":
                        db._find_subscription("org-1", "daily_briefing")["recipients_json"] = '["a@example.com"]'
                    elif mutation == "disable_subscription":
                        db._find_subscription("org-1", "daily_briefing")["enabled"] = 0
                    elif mutation == "ineligible_org":
                        db.organizations["org-1"]["is_approved"] = 0
                return True

        fake = MutatingResend()
        monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)
        summary = await reports_tasks.dispatch_report(
            "daily_briefing", db,
            now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc),
        )
        assert fake.sent == ["a@example.com"], (mutation, fake.sent)
        assert summary["emails_sent"] == 1
        assert summary["emails_skipped_unauthorized"] >= 1, mutation


@pytest.mark.asyncio
async def test_pending_notifications_revalidate_live_operator_eligibility(monkeypatch):
    original_resolve = ReportsService.resolve_delivery
    for mutation in ("inactive", "cross_org", "training_restricted"):
        db = MockDB()
        db.add_org("org-1", "Driven By Assets", approved=1)
        db.add_org("org-2", "Second Org", approved=1)
        db.add_subscription("s1", "org-1", "daily_briefing", recipients='["a@example.com"]')
        db.add_operator("operator-1", "op-1", "Admin123!", role="employee", org_id="org-1")
        db.add_event("org-1", {
            "id": "ev-1", "event_time": "2026-08-13T09:30:00Z",
            "outcome_notes": "Call back", "status": "Pending",
            "lead_id": None, "agent_id": None, "buyer_id": None,
            "operator_id": "op-1", "assigned_operator_id": "operator-1",
            "agent_name": "Agent", "agent_phone": "555-0100",
        })
        fake = FakeResend()
        monkeypatch.setattr(reports_tasks, "ResendService", lambda: fake)

        calls = {"count": 0}

        async def mutate_after_generation(self, org_id, report_type):
            calls["count"] += 1
            result = await original_resolve(self, org_id, report_type)
            if calls["count"] == 2:
                op = db.operators["operator-1"]
                if mutation == "inactive":
                    op["is_active"] = 0
                elif mutation == "cross_org":
                    op["organization_id"] = "org-2"
                elif mutation == "training_restricted":
                    op["training_required"] = 1
                    op["training_qualified_at"] = None
            return result

        monkeypatch.setattr(ReportsService, "resolve_delivery", mutate_after_generation)
        summary = await reports_tasks.dispatch_report(
            "daily_briefing", db,
            now=datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc),
        )
        assert [x["to"] for x in fake.sent] == ["a@example.com"], mutation
        assert db.notifications == [], (mutation, db.notifications)
        assert summary["notifications_skipped_unauthorized"] >= 1, mutation
        monkeypatch.setattr(ReportsService, "resolve_delivery", original_resolve)

@pytest.mark.asyncio
async def test_monthly_report_labels_unconfigured_cached_and_verified_zero(monkeypatch):
    class UnconfiguredBilling:
        def __init__(self, db):
            self.db = db

        async def get_summary(self, org_id, **kwargs):
            return {
                "monthly_run_rate": 100000, "mtd_static": 100000,
                "mtd_twilio": 5000, "mtd_meta": 2500, "mtd_total": 107500,
                "active_expense_count": 1,
                "twilio_configured": False, "twilio_stale": False,
                "twilio_complete": False,
                "twilio_coverage_status": "unconfigured",
                "meta_configured": False, "meta_stale": False,
                "meta_complete": False,
                "meta_coverage_status": "unconfigured",
            }

    class ZeroBilling:
        def __init__(self, db):
            self.db = db

        async def get_summary(self, org_id, **kwargs):
            return {
                "monthly_run_rate": 100000, "mtd_static": 100000,
                "mtd_twilio": 0, "mtd_meta": 0, "mtd_total": 100000,
                "active_expense_count": 1,
                "twilio_configured": True, "twilio_stale": False,
                "twilio_complete": True,
                "twilio_coverage_status": "verified_zero",
                "meta_configured": True, "meta_stale": False,
                "meta_complete": True,
                "meta_coverage_status": "verified_zero",
            }

    class FakePerformance:
        def __init__(self, db):
            self.db = db

        async def get_performance(self, **kwargs):
            return {
                "aggregate": {"raw_counts": {}},
                "period": {"start_date": kwargs["start_date"], "end_date": kwargs["end_date"]},
                "people": [],
            }

    monkeypatch.setattr(reports_tasks, "PerformanceAnalyticsService", FakePerformance)
    db = MockDB()
    db.add_org("org-1", "Driven By Assets")

    monkeypatch.setattr(reports_tasks, "BillingService", UnconfiguredBilling)
    _, body = await reports_tasks._build_monthly_financial_summary(
        db, "org-1", "Driven By Assets",
        now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
    )
    assert "$50.00 (unverified cached cost - provider not configured)" in body
    assert "$25.00 (unverified cached cost - provider not configured)" in body
    assert "Twilio unverified cached cost (provider not configured)" in body
    assert "Meta unverified cached cost (provider not configured)" in body

    monkeypatch.setattr(reports_tasks, "BillingService", ZeroBilling)
    _, zero_body = await reports_tasks._build_monthly_financial_summary(
        db, "org-1", "Driven By Assets",
        now=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
    )
    assert "$0.00 (verified zero activity)" in zero_body
    assert "$1,000.00" in zero_body
    assert "unverified cached cost" not in zero_body
