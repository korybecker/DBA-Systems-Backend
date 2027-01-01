"""
backend/test_demo_account.py

Regression tests for the tenant-isolated read-only demo account:

  1. Demo identity detection (is_demo) from the authenticated operator row.
  2. require_not_demo blocks outbound action endpoints with an RFC 7807
     403 demo-restricted problem (calls, SMS, media upload, contract envelopes,
     marketing sends, buyer blasts, API-key creation, sourcing jobs).
  3. GET /api/auth/me exposes is_demo for the frontend demo-mode UI.
  4. Shared-pool isolation: the demo organization never sees NULL-organization
     pool rows (buyers, markets, analytics unattributed rows, caller lookup).
  5. Event creation rejects cross-organization lead/agent owner ids.
  6. seed_demo_tenant writes only demo-scoped, deterministic, idempotent,
     obviously-fake fixtures.
"""

from __future__ import annotations

import asyncio
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import bcrypt
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from core.demo import (
    DEMO_EMAIL,
    DEMO_ORG_ID,
    DEMO_PASSWORD_ENV_VAR,
    DEMO_USERNAME,
    is_demo_org,
    shared_org_visibility_sql,
    shared_org_visible,
)
from core.deps import get_current_user, require_not_demo
from auth.router import get_me
from auth.service import AuthService


def _identity(is_demo: bool) -> dict:
    return {
        "authenticated": True,
        "sub": DEMO_USERNAME if is_demo else "real-user",
        "username": DEMO_USERNAME if is_demo else "real-user",
        "operator_id": "op-demo" if is_demo else "op-real",
        "role": "employee",
        "organization_id": DEMO_ORG_ID if is_demo else "org-real",
        "first_name": "Demo" if is_demo else "Real",
        "last_name": "Account" if is_demo else "User",
        "prospect_dialer_access": True,
        "agent_dialer_access": True,
        "buyer_dialer_access": True,
        "is_demo": is_demo,
    }


# ── 1. Core helpers ──────────────────────────────────────────────────────
def test_demo_org_helpers():
    assert is_demo_org(DEMO_ORG_ID) is True
    assert is_demo_org("org-driven-by-assets") is False
    assert is_demo_org(None) is False
    assert shared_org_visible(DEMO_ORG_ID) is False
    assert shared_org_visible("org-driven-by-assets") is True
    assert shared_org_visible(None) is True
    clause = shared_org_visibility_sql("$2")
    assert f"$2 <> '{DEMO_ORG_ID}'" in clause
    assert "organization_id IS NULL" in clause
    assert "b.organization_id" in shared_org_visibility_sql("$2", "b.organization_id")


# ── 2. require_not_demo dependency ───────────────────────────────────────
def _guarded_app(user: dict) -> TestClient:
    app = FastAPI()

    @app.get("/guarded")
    async def guarded(current_user: dict = Depends(require_not_demo)):
        return {"ok": True, "username": current_user["username"]}

    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def test_require_not_demo_blocks_demo_identity_with_rfc7807():
    client = _guarded_app(_identity(True))
    response = client.get("/guarded")
    assert response.status_code == 403
    body = response.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/demo-restricted"
    assert body["title"] == "Demo Account Restricted"
    assert body["status"] == 403
    assert "demo account" in body["detail"].lower()
    assert body["instance"] == "/guarded"


def test_require_not_demo_allows_real_identity():
    client = _guarded_app(_identity(False))
    response = client.get("/guarded")
    assert response.status_code == 200
    assert response.json() == {"ok": True, "username": "real-user"}


class _OperatorDB:
    def __init__(self, row):
        self.row = row
        self.queries: list[str] = []

    async def fetchrow(self, query, *params):
        self.queries.append(" ".join(query.split()))
        if "FROM organizations" in query:
            org_id = params[0] if params else self.row.get("organization_id")
            return {
                "id": org_id,
                "name": "Demo Sandbox" if org_id == DEMO_ORG_ID else "Organization",
                "is_approved": 1,
                "is_demo": 1 if org_id == DEMO_ORG_ID else 0,
            }
        return self.row


def test_get_current_user_flags_demo_operator_identity():
    token = AuthService.create_access_token(subject=DEMO_USERNAME)
    row = {
        "id": "op-demo",
        "username": DEMO_USERNAME,
        "role": "employee",
        "organization_id": DEMO_ORG_ID,
        "is_active": 1,
        "first_name": "Demo",
        "last_name": "Account",
        "email": DEMO_EMAIL,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }
    db = _OperatorDB(row)
    request = SimpleNamespace(
        headers={"Authorization": f"Bearer {token}"},
        url=SimpleNamespace(path="/api/auth/me"),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )
    identity = asyncio.run(get_current_user(request))
    assert identity["is_demo"] is True
    assert identity["organization_id"] == DEMO_ORG_ID
    assert identity["role"] == "employee"
    # Hot auth query stays a single operators lookup (no org join).
    assert all("JOIN organizations" not in q for q in db.queries)

    real_row = dict(row, id="op-real", username="real-user", organization_id="org-1")
    real_identity = asyncio.run(
        get_current_user(
            SimpleNamespace(
                headers={"Authorization": f"Bearer {AuthService.create_access_token(subject='real-user')}"},
                url=SimpleNamespace(path="/api/auth/me"),
                app=SimpleNamespace(state=SimpleNamespace(db=_OperatorDB(real_row))),
            )
        )
    )
    assert real_identity["is_demo"] is False


# ── 3. Outbound endpoints are guarded (route dependency coverage) ────────
def _routes_with_demo_guard(router_module) -> set[tuple[str, str]]:
    guarded = set()
    for route in router_module.routes:
        calls = {dep.call for dep in getattr(route.dependant, "dependencies", [])}
        if require_not_demo in calls:
            for method in route.methods:
                guarded.add((route.name, method))
    return guarded


def test_outbound_action_routes_require_live_account():
    from buyers.router import router as buyers_router
    from apikeys.router import router as apikeys_router
    from documenso.router import router as documenso_router
    from marketing.router import router as marketing_router
    from sms.router import router as sms_router
    from sourcing.router import router as sourcing_router
    from twilio_integration.router import router as twilio_router

    expected = {
        "sms_router": (sms_router, {
            ("send_sms", "POST"),
            ("send_sms_batch", "POST"),
            ("upload_sms_media", "POST"),
        }),
        "twilio_router": (twilio_router, {
            ("get_voice_token", "GET"),
            ("initiate_mock_call", "POST"),
            ("disposition_cleanup", "POST"),
        }),
        "documenso_router": (documenso_router, {
            ("draft_offer", "POST"),
            ("send_offer", "POST"),
            ("preview_offer", "POST"),
            ("template_source", "POST"),
        }),
        "marketing_router": (marketing_router, {
            ("send_entry", "POST"),
            ("send_test", "POST"),
            ("send_entry_document_envelope", "POST"),
        }),
        "buyers_router": (buyers_router, {
            ("trigger_blast", "POST"),
            ("approve_blast", "POST"),
        }),
        "apikeys_router": (apikeys_router, {("create_api_key", "POST")}),
        "sourcing_router": (sourcing_router, {("create_sourcing_job", "POST")}),
    }
    for label, (router, required) in expected.items():
        guarded = _routes_with_demo_guard(router)
        missing = required - guarded
        assert not missing, f"{label} missing require_not_demo on {sorted(missing)}"


def test_demo_cannot_request_voice_token_or_send_actions():
    from sms.router import router as sms_router
    from twilio_integration.router import router as twilio_router

    app = FastAPI()
    app.state.db = SimpleNamespace()
    app.include_router(twilio_router)
    app.include_router(sms_router)
    app.dependency_overrides[get_current_user] = lambda: _identity(True)
    client = TestClient(app)

    token_resp = client.get("/api/twilio/token")
    assert token_resp.status_code == 403
    assert token_resp.json()["detail"]["type"] == "https://dba-system.example.com/errors/demo-restricted"

    sms_resp = client.post(
        "/api/sms",
        json={
            "entity_type": "lead",
            "entity_id": "lead-1",
            "body": "Hello",
        },
    )
    assert sms_resp.status_code == 403
    assert sms_resp.json()["detail"]["type"] == "https://dba-system.example.com/errors/demo-restricted"


def test_demo_cannot_access_billing_even_if_admin():
    from billing.router import router as billing_router

    demo_admin = dict(_identity(True), role="admin")
    app = FastAPI()
    app.include_router(billing_router)
    app.dependency_overrides[get_current_user] = lambda: demo_admin
    response = TestClient(app).get("/api/billing/summary")
    assert response.status_code == 403
    assert response.json()["detail"]["type"] == "https://dba-system.example.com/errors/demo-restricted"


def test_demo_cannot_stream_twilio_recordings():
    from twilio_integration.router import router as twilio_router

    class _OpDB:
        async def fetchrow(self, query, *params):
            if "FROM organizations" in query:
                return {
                    "id": DEMO_ORG_ID, "name": "Demo Sandbox",
                    "is_approved": 1, "is_demo": 1,
                }
            return {
                "id": "op-demo",
                "username": DEMO_USERNAME,
                "role": "employee",
                "organization_id": DEMO_ORG_ID,
                "is_active": 1,
                "prospect_dialer_access": 1,
                "agent_dialer_access": 1,
                "buyer_dialer_access": 1,
            }

    app = FastAPI()
    app.state.db = _OpDB()
    app.include_router(twilio_router)
    token = AuthService.create_access_token(subject=DEMO_USERNAME)
    response = TestClient(app).get(f"/api/twilio/recordings/RE123/audio?token={token}")
    assert response.status_code == 403
    assert response.json()["detail"]["type"] == "https://dba-system.example.com/errors/demo-restricted"


# ── 4. /api/auth/me exposes is_demo ──────────────────────────────────────
class _ProfileDB:
    async def fetchrow(self, query, *params):
        return {
            "id": "op-demo",
            "username": DEMO_USERNAME,
            "email": DEMO_EMAIL,
            "first_name": "Demo",
            "last_name": "Account",
            "role": "employee",
            "organization_id": DEMO_ORG_ID,
            "organization_name": "Demo Sandbox",
            "organization_is_approved": 1,
            "organization_is_demo": 1,
            "is_active": 1,
            "prospect_dialer_access": 1,
            "agent_dialer_access": 1,
            "buyer_dialer_access": 1,
            "manager_id": None,
            "manager_name": None,
        }


def test_me_returns_is_demo_flag():
    token = AuthService.create_access_token(subject=DEMO_USERNAME)
    result = asyncio.run(
        get_me(
            request=SimpleNamespace(
                app=SimpleNamespace(state=SimpleNamespace(db=_ProfileDB()))
            ),
            credentials=SimpleNamespace(credentials=token),
        )
    )
    assert result["is_demo"] is True
    assert result["organization"]["is_demo"] is True
    assert result["organization"]["id"] == DEMO_ORG_ID


# ── 5. Demo data isolation ───────────────────────────────────────────────
def test_demo_buyer_directory_excludes_shared_pool():
    from buyers.service import BuyerService
    from test_buyers import FakeDB

    async def run():
        db = FakeDB()
        db.add_buyer("demo-buyer", email="demo1@example.com", full_name="Demo Buyer", org_id=DEMO_ORG_ID)
        db.add_buyer("pool-buyer", email="pool@example.com", full_name="Pool Buyer", org_id=None)
        db.add_buyer("real-buyer", email="real@example.com", full_name="Real Buyer", org_id="org-1")

        service = BuyerService(db)
        demo_rows, demo_total = await service.list_buyers(organization_id=DEMO_ORG_ID)
        assert demo_total == 1
        assert [r["id"] for r in demo_rows] == ["demo-buyer"]

        real_rows, real_total = await service.list_buyers(organization_id="org-1")
        assert real_total == 2
        assert {r["id"] for r in real_rows} == {"pool-buyer", "real-buyer"}

        # Direct lookup of the shared pool buyer is denied for the demo org.
        assert await service.get_buyer_by_id("pool-buyer", organization_id=DEMO_ORG_ID) is None
        assert await service.get_buyer_by_id("demo-buyer", organization_id=DEMO_ORG_ID) is not None

    asyncio.run(run())


class _RecordingAnalyticsDB:
    def __init__(self):
        self.fetchrows: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        from collections import defaultdict
        self.fetchrows.append((" ".join(query.split()), params))
        return defaultdict(int)

    async def fetchval(self, query, *params):
        return 0

    async def fetch(self, query, *params):
        return []


def test_analytics_activity_excludes_unattributed_rows_for_demo():
    from analytics.service import AnalyticsService

    async def run():
        start, end = "2026-01-01T00:00:00+00:00", "2026-02-01T00:00:00+00:00"
        demo_db = _RecordingAnalyticsDB()
        await AnalyticsService(demo_db).get_activity(start, end, DEMO_ORG_ID)
        call_query = next(q for q, _ in demo_db.fetchrows if "FROM call_logs" in q)
        sms_query = next(q for q, _ in demo_db.fetchrows if "FROM sms_messages m" in q)
        assert "OR (operator_id IS NULL AND lead_id IS NULL AND agent_id IS NULL AND buyer_id IS NULL)" not in call_query
        assert "operator_id IN (SELECT username FROM operators WHERE organization_id = $3)" in call_query
        # Phase 2E: SMS metrics are scoped by conversation organization for all
        # orgs, including demo; NULL-lead rows can neither leak nor be omitted.
        assert "c.organization_id = $3" in sms_query
        assert "lead_id" not in sms_query

        real_db = _RecordingAnalyticsDB()
        await AnalyticsService(real_db).get_activity(start, end, "org-1")
        real_call_query = next(q for q, _ in real_db.fetchrows if "FROM call_logs" in q)
        real_sms_query = next(q for q, _ in real_db.fetchrows if "FROM sms_messages m" in q)
        assert "OR (operator_id IS NULL AND lead_id IS NULL AND agent_id IS NULL AND buyer_id IS NULL)" in real_call_query
        assert "c.organization_id = $3" in real_sms_query

    asyncio.run(run())


def test_markets_are_scoped_for_demo_only():
    from markets.service import MarketService

    class _RecordingMarketsDB:
        def __init__(self):
            self.calls: list[tuple[str, tuple]] = []

        async def fetch(self, query, *params):
            q = " ".join(query.split())
            self.calls.append((q, params))
            if params and params[0] == DEMO_ORG_ID:
                return [
                    {
                        "id": "m-demo", "city": "Demo City", "state": "TX",
                        "median_price": 285000, "is_active": 1, "platform_config": None,
                    }
                ]
            return [
                {
                    "id": "m-real", "city": "Austin", "state": "TX",
                    "median_price": 500000, "is_active": 1, "platform_config": None,
                }
            ]

    async def run():
        demo_db = _RecordingMarketsDB()
        demo_markets = await MarketService(demo_db).get_markets(organization_id=DEMO_ORG_ID)
        assert [m["id"] for m in demo_markets] == ["m-demo"]
        assert "organization_id = $1" in demo_db.calls[0][0]
        assert demo_db.calls[0][1] == (DEMO_ORG_ID,)

        real_db = _RecordingMarketsDB()
        real_markets = await MarketService(real_db).get_markets(organization_id="org-1")
        assert [m["id"] for m in real_markets] == ["m-real"]
        assert "organization_id = $1" not in real_db.calls[0][0]
        assert real_db.calls[0][1] == ()

    asyncio.run(run())


class _OrgScopedPhoneDB:
    def __init__(self, leads, agents):
        self.leads = leads
        self.agents = agents
        self.queries: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        from core.phone import phone_key
        q = " ".join(query.split())
        self.queries.append((q, params))
        org = params[1] if len(params) > 1 else None
        key = params[0]
        if "FROM agents" in q:
            for row in self.agents:
                if row["deleted_at"] is None and phone_key(row["phone"]) == key:
                    if org is None or row["organization_id"] == org:
                        return row
            return None
        if "FROM leads" in q:
            for row in self.leads:
                if row["deleted_at"] is None and phone_key(row["owner_phone"]) == key:
                    if org is None or row["organization_id"] == org:
                        return row
            return None
        return None


def test_caller_lookup_is_organization_scoped():
    from twilio_integration.service import CallService

    db = _OrgScopedPhoneDB(
        leads=[
            {
                "id": "real-lead",
                "organization_id": "org-real",
                "owner_phone": "+1 (555) 010-9999",
                "owner_name": "Real Seller",
                "address": "1 Real St",
                "kanban_stage": "Ingested",
                "deleted_at": None,
            },
            {
                "id": "demo-lead",
                "organization_id": DEMO_ORG_ID,
                "owner_phone": "+1 (555) 010-1001",
                "owner_name": "Demo Seller",
                "address": "101 Demo Street",
                "kanban_stage": "Prospect",
                "deleted_at": None,
            },
        ],
        agents=[],
    )
    service = CallService(db, twilio=object())

    demo_result = asyncio.run(
        service.caller_lookup("+1 (555) 010-1001", organization_id=DEMO_ORG_ID)
    )
    assert demo_result["id"] == "demo-lead"
    assert all(len(params) > 1 and params[1] == DEMO_ORG_ID for _, params in db.queries)

    # Probing a real-organization phone number resolves nothing for the demo.
    miss = asyncio.run(
        service.caller_lookup("+1 (555) 010-9999", organization_id=DEMO_ORG_ID)
    )
    assert miss["type"] == "unknown"


def test_event_creation_rejects_cross_org_owner_ids():
    from events.schemas import CreateEventRequest
    from events.service import EventOwnerUnavailableError, EventService

    class _NoOwnerDB:
        async def fetchrow(self, query, *params):
            return None

    service = EventService(_NoOwnerDB())
    req = CreateEventRequest(
        lead_id="some-other-org-lead",
        event_time="2026-12-25T15:00:00+00:00",
        notes="demo follow-up",
    )
    with pytest.raises(EventOwnerUnavailableError):
        asyncio.run(service.create_event(req, organization_id=DEMO_ORG_ID))


# ── 6. Demo seed fixtures ────────────────────────────────────────────────
class _RecordingSeedDB:
    def __init__(self):
        self.executes: list[tuple[str, tuple]] = []
        self.operators: dict[str, dict] = {}

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "FROM operators" in q:
            return self.operators.get(DEMO_USERNAME)
        return None

    async def execute(self, query, *params):
        q = " ".join(query.split())
        self.executes.append((q, params))
        if q.startswith("INSERT INTO operators"):
            self.operators[DEMO_USERNAME] = {
                "id": params[0],
                "password_hash": params[2],
            }
        return "OK"


def test_seed_demo_tenant_is_demo_scoped_idempotent_and_fake(monkeypatch):
    from db import demo_seed

    monkeypatch.setenv(DEMO_PASSWORD_ENV_VAR, "Demo-Password-123!")

    async def run():
        db = _RecordingSeedDB()
        await demo_seed.seed_demo_tenant(db)
        first_run_count = len(db.executes)
        first_ids = demo_seed._demo_id("lead", 1)
        await demo_seed.seed_demo_tenant(db)
        assert demo_seed._demo_id("lead", 1) == first_ids

        inserts = db.executes[:first_run_count]
        assert inserts, "seed produced no statements"

        # Organization + operator bootstrap
        org_q, org_p = inserts[0]
        assert "INSERT INTO organizations" in org_q
        assert "is_demo" in org_q
        assert org_p[0] == DEMO_ORG_ID

        op_q, op_p = inserts[1]
        assert "INSERT INTO operators" in op_q
        assert "'employee'" in op_q
        assert DEMO_ORG_ID in op_p
        assert DEMO_USERNAME in op_p
        assert "receives_inbound_calls" in op_q
        # Generated/stored password is a bcrypt hash, never the plaintext.
        assert op_p[2] != "Demo-Password-123!"
        assert op_p[2].startswith("$2")

        # Every insert is idempotent (ON CONFLICT) and every fixture row is
        # scoped to demo data — never the default production organization.
        table_counts: dict[str, int] = {}
        for q, params in inserts[2:]:
            assert "ON CONFLICT" in q, f"non-idempotent seed statement: {q[:80]}"
            assert "org-driven-by-assets" not in params
            for value in params:
                if isinstance(value, str) and "@" in value and "." in value:
                    assert value.endswith("@example.com") or value.endswith(".invalid"), value
            if q.startswith("INSERT INTO "):
                table = q.split("INSERT INTO ")[1].split(" ")[0].split("(")[0]
                table_counts[table] = table_counts.get(table, 0) + 1
                if table in ("campaign_lists", "markets", "agents", "leads", "buyers",
                             "events", "sms_conversations", "notifications"):
                    assert DEMO_ORG_ID in params, f"{table} row missing demo org scope"

        assert table_counts.get("campaign_lists") == len(demo_seed.DEMO_LISTS)
        assert table_counts.get("markets") == len(demo_seed.DEMO_MARKETS)
        assert table_counts.get("agents") == len(demo_seed.DEMO_AGENTS)
        assert table_counts.get("leads") == 12
        assert table_counts.get("buyers") == len(demo_seed.DEMO_BUYERS)
        assert table_counts.get("events") == 8
        assert table_counts.get("sms_conversations") == 3
        assert table_counts.get("notifications") == 2

        # Second run: operator exists, so UPDATE path is used and no duplicate
        # operator INSERT happens. Every first-run statement is idempotent.
        second_run = db.executes[first_run_count:]
        all_queries = [q for q, _ in db.executes]
        assert len([q for q in all_queries if "INSERT INTO operators" in q]) == 1
        assert any("UPDATE operators" in q for q, _ in second_run)

    asyncio.run(run())


def test_seed_demo_tenant_keeps_existing_password_when_env_unset(monkeypatch):
    from db import demo_seed

    monkeypatch.delenv(DEMO_PASSWORD_ENV_VAR, raising=False)
    existing_hash = bcrypt.hashpw(b"existing", bcrypt.gensalt()).decode()

    class _ExistingDB:
        def __init__(self):
            self.executes: list[tuple[str, tuple]] = []

        async def fetchrow(self, query, *params):
            return {"id": "op-demo", "password_hash": existing_hash}

        async def execute(self, query, *params):
            self.executes.append((" ".join(query.split()), params))
            return "OK"

    async def run():
        db = _ExistingDB()
        await demo_seed.seed_demo_tenant(db)
        operator_updates = [q for q, _ in db.executes if q.startswith("UPDATE operators")]
        assert operator_updates, "expected operator update path"
        assert all("password_hash" not in q for q in operator_updates)
        assert all("role = 'employee'" in q for q in operator_updates)

    asyncio.run(run())
