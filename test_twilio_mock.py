"""
backend/test_twilio_mock.py

Tests for the Twilio mock mode (dev / zero-cost environments):

  1. GET /api/twilio/token returns a decodable JWT plus "mock": true when
     no Twilio credentials are configured - the dialer boots without 500s.
  2. The mock JWT is signed with the app's own SECRET_KEY and carries the
     mock + sub claims (behaves like the app's token family).
  3. POST /api/twilio/mock-call creates a real call_log row with a mock_
     call_sid so dispositions/call history work without a live call.
  4. GET /api/twilio/recordings/{sid}/audio returns 404 in mock mode.

Mounts the real routers on a minimal FastAPI app backed by an in-memory
asyncpg stand-in, per the backend test convention (test_verbal_offers.py).

Run: pytest backend/test_twilio_mock.py
"""
import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

# Crypto env must exist before auth modules load (CI has no .env file).
os.environ.setdefault("SECRET_KEY", "test-secret-key-for-twilio-mock-tests")
os.environ.setdefault("ALGORITHM", "HS256")

from dotenv import load_dotenv
load_dotenv()

# Blank every Twilio credential AFTER load_dotenv so is_configured() is
# False even when a local .env exists - the same convention test_billing.py
# uses to guarantee no real network call is possible from tests.
for _key in (
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_API_KEY",
    "TWILIO_API_SECRET",
    "TWILIO_TWIML_APP_SID",
    "TWILIO_MESSAGING_SERVICE_SID",
    "TWILIO_CALLER_IDS",
    "TWILIO_CALLER_ID",
):
    os.environ[_key] = ""

import bcrypt
import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from twilio_integration.router import router as twilio_router
from twilio_integration.service import TwilioService
from core.ratelimit import reset_rate_limits


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class MockDB:
    """In-memory asyncpg stand-in for the Twilio mock surface."""

    def __init__(self):
        self.operators = {}   # id -> row
        self.call_logs = {}   # call_sid -> row
        self.organizations = {
            "org-1": {
                "id": "org-1", "name": "Driven By Assets",
                "is_approved": 1, "is_demo": 0,
            },
        }

    def add_operator(self, op_id, username, role="admin", active=1,
                     prospect=1, agent=1, buyer=0, org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username,
            "password_hash": _hash("Password123!"),
            "created_at": _now(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": "Test",
            "last_name": "User", "role": role, "organization_id": org_id,
            "is_active": active, "prospect_dialer_access": prospect,
            "agent_dialer_access": agent, "buyer_dialer_access": buyer,
            "manager_id": None,
        }

    # ── query emulation ─────────────────────────────────────────────────────
    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # auth login: operator + organization join
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if op["username"].lower() == ident or (op.get("email") or "").lower() == ident:
                    row = dict(op)
                    org = self.organizations.get(op.get("organization_id")) or {}
                    row["organization_name"] = org.get("name")
                    row["organization_is_approved"] = org.get("is_approved")
                    return row
            return None
        # core.deps.get_current_user live organization eligibility
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(params[0])
            return dict(org) if org else None
        # core.deps.get_current_user live operator load
        if "FROM operators" in q and "LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        # inbound-call attribution lookup (attribute_inbound_call)
        if "FROM call_logs WHERE call_sid" in q:
            return dict(self.call_logs[params[0]]) if params[0] in self.call_logs else None
        # recording visibility lookup (recording_sid -> call_log row)
        if "FROM call_logs WHERE recording_sid" in q:
            for row in self.call_logs.values():
                if row.get("recording_sid") == params[0]:
                    return {
                        "lead_id": row.get("lead_id"),
                        "agent_id": row.get("agent_id"),
                        "buyer_id": row.get("buyer_id"),
                        "operator_id": row.get("operator_id"),
                    }
            return None
        # Phase 2A entity snapshot helper (no entity fixtures here).
        if "relationship_owner_operator_id" in q and (
            "FROM leads l LEFT JOIN agents la" in q
            or "FROM agents WHERE id = $1" in q
            or "FROM buyers WHERE id = $1" in q
        ):
            return None
        # org-guard lookup for the attribution tenant check (no org on test rows)
        if "SELECT organization_id FROM" in q:
            return None
        # central eligibility lookups: no entity/contact rows in this fixture
        if (
            "SELECT id, organization_id, do_not_contact" in q
            or "FROM communication_consents" in q
            or "communication_suppressions" in q
        ):
            return None
        if "FROM communication_phone_classifications" in q:
            return None
        if "FROM contact_reservations" in q and q.startswith("SELECT"):
            return None
        if q.startswith("INSERT INTO contact_reservations"):
            row = {
                "id": str(params[0]), "organization_id": params[1],
                "entity_type": params[2], "entity_id": params[3],
                "phone_key": params[4], "operator_id": params[5],
                "call_sid": None, "status": "active", "acquired_at": params[6],
                "expires_at": params[7], "purpose": params[8],
                "obligation_id": params[9], "confirmed_at": None,
            }
            if not hasattr(self, "_mock_reservations"):
                self._mock_reservations = {}
            self._mock_reservations[row["id"]] = row
            return row
        if "UPDATE contact_reservations" in q and "RETURNING *" in q:
            row = self._mock_reservations.get(params[0]) if hasattr(self, "_mock_reservations") else None
            if row is not None:
                row["call_sid"] = row.get("call_sid") or params[1]
                row["confirmed_at"] = row.get("confirmed_at") or params[2]
                return dict(row)
            return {
                "id": str(params[0]) if params else "res", "status": "active",
                "phone_key": None, "entity_type": None, "entity_id": None,
                "operator_id": None, "call_sid": params[1] if len(params) > 1 else None,
                "confirmed_at": params[2] if len(params) > 2 else "2026-01-01T00:00:00+00:00",
                "purpose": "direct", "obligation_id": None,
            }
        if "FROM leads WHERE owner_phone = $1" in q or "FROM agents WHERE phone = $1" in q:
            return None
        if "FROM active_call_sessions" in q:
            return None
        raise NotImplementedError(f"MockDB.fetchrow: {q[:100]}")

    async def fetch(self, query, *params):
        return []

    async def fetchval(self, query, *params):
        return None

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO call_logs"):
            # params: id, call_sid, lead_id, agent_id, buyer_id, operator_id,
            # created_at
            self.call_logs[params[1]] = {
                "id": params[0],
                "call_sid": params[1],
                "lead_id": params[2],
                "agent_id": params[3],
                "buyer_id": params[4],
                "direction": "outbound",
                "operator_id": params[5],
                "duration": 0,
                "created_at": params[6],
            }
        elif "contact_reservations" in q or "operator_call_occupancy" in q or "active_call_sessions" in q:
            pass
        elif q.startswith("UPDATE call_logs SET operator_id"):
            row = self.call_logs.get(params[1])
            if row:
                row["operator_id"] = params[0]
        return "UPDATE 0"


@pytest.fixture
def db():
    db = MockDB()
    db.add_operator("op-admin", "admin", role="admin")
    return db


@pytest.fixture
def client(db):
    app = FastAPI()
    app.state.db = db
    app.include_router(auth_router)
    app.include_router(twilio_router)
    reset_rate_limits()
    return TestClient(app)


@pytest.fixture
def auth_headers(client):
    resp = client.post("/api/auth/login", json={"username": "admin", "password": "Password123!"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


# ── 1. token endpoint: mock flag + decodable JWT ─────────────────────────────
def test_token_endpoint_returns_mock_when_unconfigured(client, auth_headers):
    resp = client.get("/api/twilio/token", headers=auth_headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["mock"] is True
    assert body["expires_in"] > 0
    # Test-only assertion on the mock-mode token payload; production callers
    # always verify JWTs through core/auth.py.
    # nosemgrep: python.jwt.security.unverified-jwt-decode.unverified-jwt-decode
    decoded = jwt.decode(body["token"], options={"verify_signature": False})
    assert decoded["mock"] is True
    assert decoded["sub"] == "admin"


# ── 2. mock token is signed with the app's own SECRET_KEY ───────────────────
def test_mock_token_signed_with_app_secret():
    svc = TwilioService()  # env keys blanked above -> not configured
    assert svc.is_configured() is False
    tok = svc.generate_voice_token("test-user", ttl=120)
    decoded = jwt.decode(tok, os.environ["SECRET_KEY"], algorithms=["HS256"])
    assert decoded["mock"] is True
    assert decoded["sub"] == "test-user"


# ── 3. mock-call endpoint creates a real call_log row ───────────────────────
def test_mock_call_endpoint_creates_call_log(client, db, auth_headers):
    resp = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"}, headers=auth_headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["call_sid"].startswith("mock_")
    assert body["id"]
    row = db.call_logs.get(body["call_sid"])
    assert row is not None
    assert row["lead_id"] == "lead-1"
    assert row["direction"] == "outbound"
    assert row["created_at"]


def test_mock_call_attributes_calling_operator(client, db, auth_headers):
    """The mock row must credit the authenticated operator (JWT sub), or the
    analytics leaderboard never sees dev calls."""
    resp = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"}, headers=auth_headers)
    assert resp.status_code == 200
    row = db.call_logs[resp.json()["call_sid"]]
    assert row["operator_id"] == "admin"


def test_mock_call_endpoint_defaults_empty_attribution(client, db, auth_headers):
    resp = client.post("/api/twilio/mock-call", json={}, headers=auth_headers)
    assert resp.status_code == 200
    body = resp.json()
    row = db.call_logs[body["call_sid"]]
    assert row["lead_id"] is None
    assert row["agent_id"] is None
    assert row["operator_id"] == "admin"


def test_mock_call_endpoint_requires_auth(client):
    resp = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"})
    assert resp.status_code == 401


def test_mock_call_enforces_domain_scopes(client, db):
    db.add_operator("op-disp", "disp", role="employee", prospect=0, agent=0, buyer=1)
    db.add_operator("op-acq", "acq", role="employee", prospect=1, agent=0, buyer=0)
    disp_token = client.post(
        "/api/auth/login", json={"username": "disp", "password": "Password123!"}
    ).json()["access_token"]
    acq_token = client.post(
        "/api/auth/login", json={"username": "acq", "password": "Password123!"}
    ).json()["access_token"]
    disp_h = {"Authorization": f"Bearer {disp_token}"}
    acq_h = {"Authorization": f"Bearer {acq_token}"}

    # Disposition-only employee can call buyers, not sellers or agents.
    ok = client.post("/api/twilio/mock-call", json={"buyer_id": "buyer-1"}, headers=disp_h)
    assert ok.status_code == 200, ok.text
    denied_lead = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"}, headers=disp_h)
    assert denied_lead.status_code == 403
    assert denied_lead.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"
    denied_agent = client.post("/api/twilio/mock-call", json={"agent_id": "agent-1"}, headers=disp_h)
    assert denied_agent.status_code == 403

    # Acquisition-only employee can call leads, not buyers.
    ok_lead = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"}, headers=acq_h)
    assert ok_lead.status_code == 200, ok_lead.text
    denied_buyer = client.post("/api/twilio/mock-call", json={"buyer_id": "buyer-1"}, headers=acq_h)
    assert denied_buyer.status_code == 403

    # Deactivated operator's still-valid JWT is rejected.
    db.operators["op-disp"]["is_active"] = 0
    inactive = client.post("/api/twilio/mock-call", json={"buyer_id": "buyer-1"}, headers=disp_h)
    assert inactive.status_code == 401


# ── 3b. inbound-call attribution endpoint ────────────────────────────────────
def _seed_inbound_call(db, call_sid="CA-inbound-1", operator_id=None):
    db.call_logs[call_sid] = {
        "id": "log-inbound-1",
        "call_sid": call_sid,
        "lead_id": "lead-9",
        "agent_id": None,
        "direction": "inbound",
        "operator_id": operator_id,
        "duration": 574,
        "created_at": _now(),
    }


def test_attribute_inbound_call_credits_operator(client, db, auth_headers):
    _seed_inbound_call(db)
    resp = client.post("/api/twilio/calls/attribute", json={"call_sid": "CA-inbound-1"}, headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json() == {"status": "attributed", "operator_id": "admin"}
    assert db.call_logs["CA-inbound-1"]["operator_id"] == "admin"


def test_attribute_inbound_call_is_idempotent(client, db, auth_headers):
    _seed_inbound_call(db, operator_id="already-there")
    resp = client.post("/api/twilio/calls/attribute", json={"call_sid": "CA-inbound-1"}, headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json() == {"status": "already_attributed", "operator_id": "already-there"}
    assert db.call_logs["CA-inbound-1"]["operator_id"] == "already-there"


def test_attribute_outbound_call_rejected(client, db, auth_headers):
    db.call_logs["CA-outbound-1"] = {
        "id": "log-outbound-1",
        "call_sid": "CA-outbound-1",
        "lead_id": "lead-1",
        "agent_id": None,
        "direction": "outbound",
        "operator_id": None,
        "duration": 651,
        "created_at": _now(),
    }
    resp = client.post("/api/twilio/calls/attribute", json={"call_sid": "CA-outbound-1"}, headers=auth_headers)
    assert resp.status_code == 400
    body = resp.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/invalid-call-direction"
    assert db.call_logs["CA-outbound-1"]["operator_id"] is None


def test_attribute_unknown_call_404(client, db, auth_headers):
    resp = client.post("/api/twilio/calls/attribute", json={"call_sid": "CA-nope"}, headers=auth_headers)
    assert resp.status_code == 404
    assert resp.json()["detail"]["type"] == "https://dba-system.example.com/errors/not-found"


def test_attribute_endpoint_requires_auth(client):
    resp = client.post("/api/twilio/calls/attribute", json={"call_sid": "CA-inbound-1"})
    assert resp.status_code == 401


# ── 4. recording audio: 404 when Twilio is not configured ───────────────────
def test_recording_audio_returns_404_in_mock_mode(client, auth_headers):
    resp = client.get(
        "/api/twilio/recordings/RE-mock/audio",
        params={"token": auth_headers["Authorization"].split(" ")[1]},
    )
    assert resp.status_code == 404
    # §7: error responses are RFC 7807 Problem Details (message text preserved,
    # envelope changed from a bare string to the problem-detail object).
    body = resp.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/not-found"
    assert "not available" in body["detail"]


def test_recording_audio_rejects_deactivated_session(client, db, auth_headers):
    db.operators["op-admin"]["is_active"] = 0
    resp = client.get(
        "/api/twilio/recordings/RE-mock/audio",
        params={"token": auth_headers["Authorization"].split(" ")[1]},
    )
    assert resp.status_code == 401
    body = resp.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/auth-failed"