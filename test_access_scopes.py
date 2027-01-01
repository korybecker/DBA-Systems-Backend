"""
backend/test_access_scopes.py

Task 0.8 — role/scope authorization regression tests:

  1. Independent buyer/disposition scope on buyer endpoints (directory,
     relationship-field updates) with admin-only operations still blocked.
  2. Acquisition-only operators cannot reach buyer endpoints.
  3. Deactivated operator tokens cannot reach protected resources (live
     session revalidation).
  4. Communications lead-links require prospect scope.

Uses the in-memory fake DB / dependency overrides (no Postgres required).
"""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from buyers.router import router as buyers_router
from core.deps import get_current_user
from twilio_integration.router import router as twilio_router
from communications.router import router as communications_router


ADMIN = {
    "authenticated": True, "sub": "admin", "username": "admin",
    "operator_id": "op-admin", "role": "admin", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

BUYER_EMPLOYEE = {
    "authenticated": True, "sub": "disp", "username": "disp",
    "operator_id": "op-disp", "role": "employee", "organization_id": "org-1",
    "prospect_dialer_access": False, "agent_dialer_access": False,
    "buyer_dialer_access": True,
}

ACQUISITION_ONLY = {
    "authenticated": True, "sub": "acq", "username": "acq",
    "operator_id": "op-acq", "role": "employee", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": False,
    "buyer_dialer_access": False,
}


class DummyDB:
    async def fetchrow(self, *args, **kwargs):
        return None

    async def fetch(self, *args, **kwargs):
        return []

    async def fetchval(self, *args, **kwargs):
        return None

    async def execute(self, *args, **kwargs):
        return "UPDATE 1"


class BuyerStub:
    """Captures buyer-service calls made by the router."""

    calls: list[tuple[str, tuple, dict]] = []

    def __init__(self, db):
        self.db = db

    async def list_buyers(self, **kwargs):
        BuyerStub.calls.append(("list_buyers", (), kwargs))
        return [], 0

    async def list_buyer_markets(self, organization_id=None):
        BuyerStub.calls.append(("list_buyer_markets", (), {"organization_id": organization_id}))
        return []

    async def update_buyer(self, buyer_id, fields, organization_id=None,
                           actor_operator_id=None, actor_username=None):
        BuyerStub.calls.append(("update_buyer", (buyer_id,), {"fields": fields, "organization_id": organization_id}))
        return {
            "id": buyer_id,
            "organization_id": organization_id,
            "full_name": "Mark Investor",
            "phone": "+13145550333",
            "email": None,
            "source": "manual",
            "buyer_type": "buyer",
            "is_nationwide": False,
            "facebook_url": None,
            "list_id": None,
            "notes": fields.get("notes"),
            "no_answer_count": 0,
            "last_contacted_at": None,
            "last_inbound_call_at": None,
            "call_count": 0,
            "answered_count": 0,
            "mailing_address": None,
            "mailing_city": None,
            "mailing_state": None,
            "mailing_zip": None,
            "qualified_at": None,
            "qualification_source": None,
            "markets": [
                {"id": f"m-{i}", **m} for i, m in enumerate(fields.get("markets", []))
            ],
            "market_observations": [],
            "observed_markets": [],
            "intelligence": [],
            "created_at": "2026-01-01T00:00:00+00:00",
            "updated_at": "2026-01-01T00:00:00+00:00",
        }


def _make_client(user: dict, monkeypatch=None):
    if monkeypatch is not None:
        monkeypatch.setattr("buyers.router.BuyerService", BuyerStub)
    app = FastAPI()
    app.state.db = DummyDB()
    app.include_router(buyers_router)
    app.include_router(communications_router)
    app.include_router(twilio_router)
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def test_buyer_directory_requires_buyer_scope(monkeypatch):
    BuyerStub.calls.clear()
    buyer_client = _make_client(BUYER_EMPLOYEE, monkeypatch)
    ok = buyer_client.get("/api/buyers")
    assert ok.status_code == 200, ok.text
    assert any(c[0] == "list_buyers" for c in BuyerStub.calls)

    acq_client = _make_client(ACQUISITION_ONLY, monkeypatch)
    denied = acq_client.get("/api/buyers")
    assert denied.status_code == 403
    body = denied.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/forbidden"
    assert body["status"] == 403

    admin_client = _make_client(ADMIN, monkeypatch)
    assert admin_client.get("/api/buyers").status_code == 200


def test_buyer_relationship_fields_editable_by_buyer_scope(monkeypatch):
    BuyerStub.calls.clear()
    client = _make_client(BUYER_EMPLOYEE, monkeypatch)
    ok = client.patch(
        "/api/buyers/buyer-1",
        json={"full_name": "New Name", "phone": "+13145550000", "notes": "Qualified"},
    )
    assert ok.status_code == 200, ok.text
    update_call = [c for c in BuyerStub.calls if c[0] == "update_buyer"][0]
    assert update_call[2]["fields"] == {
        "full_name": "New Name",
        "phone": "+13145550000",
        "notes": "Qualified",
    }

    # Market matching configuration remains administrator-only.
    denied = client.patch(
        "/api/buyers/buyer-1",
        json={"markets": [{"city": "Nashville", "state": "TN"}]},
    )
    assert denied.status_code == 403
    assert "markets" in denied.json()["detail"]["detail"]

    # Admin retains full update including markets.
    admin_client = _make_client(ADMIN, monkeypatch)
    admin_ok = admin_client.patch(
        "/api/buyers/buyer-1",
        json={"markets": [{"city": "Nashville", "state": "TN"}]},
    )
    assert admin_ok.status_code == 200, admin_ok.text

    # Acquisition-only employee is blocked at the scope gate.
    acq_client = _make_client(ACQUISITION_ONLY, monkeypatch)
    assert acq_client.patch("/api/buyers/buyer-1", json={"notes": "x"}).status_code == 403


def test_buyer_admin_only_operations_stay_admin_only(monkeypatch):
    client = _make_client(BUYER_EMPLOYEE, monkeypatch)
    assert client.delete("/api/buyers/buyer-1").status_code == 403
    assert client.post("/api/buyers", json={
        "full_name": "X", "phone": "+13145550000", "source": "manual",
    }).status_code == 403
    assert client.get("/api/buyers/blasts").status_code == 403


def test_lead_communications_require_prospect_scope():
    buyer_client = _make_client(BUYER_EMPLOYEE)
    denied = buyer_client.get("/api/leads/lead-1/communications")
    assert denied.status_code == 403
    assert denied.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"


def test_deactivated_operator_session_token_is_rejected():
    """A token minted before deactivation no longer authenticates."""
    import os
    os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
    os.environ.setdefault("ALGORITHM", "HS256")
    from auth.service import AuthService

    class DeactivatedDB:
        async def fetchrow(self, query, *params):
            if "FROM operators" in " ".join(query.split()):
                return {
                    "id": "op-off",
                    "username": "off",
                    "role": "employee",
                    "organization_id": "org-1",
                    "is_active": 0,
                    "deleted_at": None,
                    "prospect_dialer_access": 1,
                    "agent_dialer_access": 0,
                    "buyer_dialer_access": 0,
                }
            return None

    app = FastAPI()
    app.state.db = DeactivatedDB()
    app.include_router(buyers_router)
    client = TestClient(app)
    token = AuthService.create_access_token("off")
    res = client.get("/api/buyers", headers={"Authorization": f"Bearer {token}"})
    assert res.status_code == 401


class RecordingDB:
    """Fake DB for recording audio visibility tests."""

    def __init__(self):
        self.operators = {
            "disp": {
                "id": "op-disp", "username": "disp", "role": "employee",
                "organization_id": "org-1", "is_active": 1,
                "prospect_dialer_access": 0, "agent_dialer_access": 0,
                "buyer_dialer_access": 1,
            },
            "acq": {
                "id": "op-acq", "username": "acq", "role": "employee",
                "organization_id": "org-1", "is_active": 1,
                "prospect_dialer_access": 1, "agent_dialer_access": 0,
                "buyer_dialer_access": 0,
            },
        }
        self.operator_usernames = {"op-disp": "disp", "op-acq": "acq"}
        self.logs = {
            "RE-BUYER": {
                "lead_id": None, "agent_id": None, "buyer_id": "buyer-1",
                "operator_id": "disp",
            },
            "RE-BUYER-OTHER": {
                "lead_id": None, "agent_id": None, "buyer_id": "buyer-1",
                "operator_id": "someone-else",
            },
            "RE-LEAD": {
                "lead_id": "lead-1", "agent_id": None, "buyer_id": None,
                "operator_id": "disp",
            },
        }

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators" in q and "LOWER(username)" in q:
            return self.operators.get(str(params[0]).lower())
        if "FROM call_logs WHERE recording_sid" in q:
            return self.logs.get(params[0])
        if "FROM buyers WHERE id" in q:
            return {"organization_id": "org-1"}
        if "FROM leads WHERE id" in q:
            return {"organization_id": "org-1"}
        return None

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if "SELECT username FROM operators WHERE id = ANY" in q:
            return [
                {"username": self.operator_usernames[i]}
                for i in (params[0] or [])
                if i in self.operator_usernames
            ]
        return []

    async def execute(self, *args, **kwargs):
        return "UPDATE 1"


class _ConfiguredTwilio:
    def is_configured(self):
        return True

    async def fetch_recording_audio(self, recording_sid, range_header=None):
        return 200, b"mp3-bytes"


def test_recording_visibility_follows_domain_and_operator_scope(monkeypatch):
    """Task 0.8 §11: recordings mirror call-log scope + org + ownership."""
    import os
    os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
    os.environ.setdefault("ALGORITHM", "HS256")
    from auth.service import AuthService
    import twilio_integration.router as twilio_router_mod

    db = RecordingDB()
    app = FastAPI()
    app.state.db = db
    app.include_router(twilio_router)
    client = TestClient(app)
    monkeypatch.setattr(twilio_router_mod, "get_twilio_service", lambda: _ConfiguredTwilio())

    disp_token = AuthService.create_access_token("disp")
    acq_token = AuthService.create_access_token("acq")

    ok = client.get(
        "/api/twilio/recordings/RE-BUYER/audio",
        params={"token": disp_token},
    )
    assert ok.status_code == 200, ok.text
    assert ok.content == b"mp3-bytes"

    # Acquisition-only cannot stream buyer recording
    denied = client.get(
        "/api/twilio/recordings/RE-BUYER/audio",
        params={"token": acq_token},
    )
    assert denied.status_code == 403
    assert denied.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"

    # Buyer-only cannot stream seller (lead) recording
    denied_lead = client.get(
        "/api/twilio/recordings/RE-LEAD/audio",
        params={"token": disp_token},
    )
    assert denied_lead.status_code == 403

    # Employee cannot stream a colleague's recording
    other = client.get(
        "/api/twilio/recordings/RE-BUYER-OTHER/audio",
        params={"token": disp_token},
    )
    assert other.status_code == 404
