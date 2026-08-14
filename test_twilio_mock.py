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

    def add_operator(self, op_id, username, role="admin", active=1):
        self.operators[op_id] = {
            "id": op_id, "username": username,
            "password_hash": _hash("Password123!"),
            "created_at": _now(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": "Test",
            "last_name": "User", "role": role, "organization_id": None,
            "is_active": active, "prospect_dialer_access": 1,
            "agent_dialer_access": 1, "manager_id": None,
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
                    row["organization_name"] = None
                    row["organization_is_approved"] = None
                    return row
            return None
        # core.deps.get_current_user live operator load
        if "FROM operators" in q and "LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        raise NotImplementedError(f"MockDB.fetchrow: {q[:100]}")

    async def fetch(self, query, *params):
        return []

    async def fetchval(self, query, *params):
        return None

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO call_logs"):
            # params: id, call_sid, lead_id, agent_id, duration, created_at
            self.call_logs[params[1]] = {
                "id": params[0],
                "call_sid": params[1],
                "lead_id": params[2],
                "agent_id": params[3],
                "direction": "outbound",
                "duration": 0,
                "created_at": params[4],
            }
        return "INSERT 0 1"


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


def test_mock_call_endpoint_defaults_empty_attribution(client, db, auth_headers):
    resp = client.post("/api/twilio/mock-call", json={}, headers=auth_headers)
    assert resp.status_code == 200
    body = resp.json()
    row = db.call_logs[body["call_sid"]]
    assert row["lead_id"] is None
    assert row["agent_id"] is None


def test_mock_call_endpoint_requires_auth(client):
    resp = client.post("/api/twilio/mock-call", json={"lead_id": "lead-1"})
    assert resp.status_code == 401


# ── 4. recording audio: 404 when Twilio is not configured ───────────────────
def test_recording_audio_returns_404_in_mock_mode(client, auth_headers):
    resp = client.get(
        "/api/twilio/recordings/RE-mock/audio",
        params={"token": auth_headers["Authorization"].split(" ")[1]},
    )
    assert resp.status_code == 404
    assert "not available" in resp.json()["detail"]