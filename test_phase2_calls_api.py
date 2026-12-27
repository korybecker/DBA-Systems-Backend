"""
backend/test_phase2_calls_api.py

HTTP contract tests for the Phase 2B Calls router: RFC 7807 mappings, route
ordering, static Needs Callback route not captured by /{call_id}, response
envelopes, and training/Academy exclusion.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import calls.router as calls_router_module
from calls.router import router as calls_router
from calls.service import (
    CallQueryInvalid,
    CallsForbidden,
    CallsNotFound,
)
from core.deps import _is_training_context_path, _is_training_path_allowed, get_current_user


class StubCallService:
    events = []

    def __init__(self, db):
        pass

    async def list_calls(self, current_user, **kwargs):
        StubCallService.events.append(("list", kwargs))
        return {
            "items": [],
            "total": 0,
            "page": kwargs.get("page", 1),
            "per_page": kwargs.get("per_page", 25),
            "pages": 0,
        }

    async def get_filter_options(self, current_user):
        return {
            "operators": [],
            "campaigns": [],
            "markets": [],
            "contact_types": [],
            "outcomes": [],
            "resolution_statuses": [],
            "relationship_statuses": [],
            "directions": [],
        }

    async def list_needs_callback(self, current_user, **kwargs):
        StubCallService.events.append(("needs_callback", kwargs))
        return {
            "items": [],
            "total": 0,
            "page": kwargs.get("page", 1),
            "per_page": kwargs.get("per_page", 25),
            "pages": 0,
        }

    async def get_obligation_detail(self, obligation_id, current_user):
        StubCallService.events.append(("obligation_detail", obligation_id))
        return {
            "obligation": {
                "id": obligation_id,
                "state": "needs_callback",
                "origin": "employee_created",
                "phone_key": "6155550100",
                "contact_phone": "6155550100",
                "contact_type": None,
                "contact_type_label": "Unknown caller",
                "contact_id": None,
                "contact_name": "Unknown caller",
                "context_key": "",
                "source_count": 0,
                "first_missed_at": None,
                "last_missed_at": None,
                "first_required_attention_at": "2026-01-01T00:00:00+00:00",
                "last_activity_at": None,
                "attempt_count": 0,
                "last_attempt_at": None,
                "assigned_operator_id": None,
                "assigned_operator_name": None,
                "assignment_source": None,
                "relationship_owner_id": None,
                "relationship_owner_name": None,
                "relationship_status": None,
                "scheduled_event_id": None,
                "scheduled_for": None,
                "is_overdue": False,
                "legacy_source_list_id": None,
            },
            "calls": [],
            "notes": [],
        }

    async def get_call_detail(self, call_id, current_user):
        if call_id == "missing":
            raise CallsNotFound("Call not found")
        if call_id == "forbidden":
            raise CallsForbidden("You are not authorized to view this call")
        StubCallService.events.append(("detail", call_id))
        return {
            "call": {
                "id": call_id,
                "direction": "inbound",
                "created_at": "2026-01-01T00:00:00+00:00",
                "duration": 0,
                "contact_type": None,
                "contact_type_label": "Unknown caller",
                "contact_id": None,
                "contact_name": "Unknown caller",
                "contact_phone": "6155550100",
                "contact_phone_key": "6155550100",
                "is_unknown": True,
                "relationship_status": None,
                "relationship_owner_id": None,
                "relationship_owner_name": None,
                "employee_id": None,
                "employee_name": None,
                "initiated_by_operator_id": None,
                "answered_by_operator_id": None,
                "business_outcome": None,
                "business_outcome_label": None,
                "result_code": "missed",
                "result_label": "Missed",
                "legacy_disposition": "missed",
                "provider_status": "missed",
                "meaningful_interaction": False,
                "recording_available": False,
                "recording_authorized": False,
                "recording_sid": None,
                "contact_context_restricted": False,
                "open_obligation_id": None,
                "open_obligation_state": None,
                "is_missed": True,
            },
            "contact": {
                "contact_type": None,
                "contact_id": None,
                "name": "Unknown caller",
                "phone": "6155550100",
                "phone_key": "6155550100",
                "relationship_status": None,
                "relationship_owner_id": None,
                "relationship_owner_name": None,
                "is_unknown": True,
                "restricted": False,
                "resolution": "unmatched",
                "shared_line": False,
                "candidates": [],
            },
            "notes": [],
            "obligations": [],
            "recent_calls": [],
            "recent_messages": [],
            "associated_context": {},
        }


@pytest.fixture
def client(monkeypatch):
    StubCallService.events = []
    monkeypatch.setattr(calls_router_module, "CallService", StubCallService)
    app = FastAPI()
    app.state.db = object()
    app.include_router(calls_router)
    app.dependency_overrides[get_current_user] = lambda: {
        "operator_id": "op-1",
        "role": "employee",
        "organization_id": "org-1",
        "username": "rep",
        "prospect_dialer_access": True,
        "agent_dialer_access": True,
        "buyer_dialer_access": True,
        "receives_inbound_calls": True,
    }
    return TestClient(app)


def test_calls_router_static_routes_are_not_captured_by_call_id(client):
    r = client.get("/api/calls/needs-callback")
    assert r.status_code == 200
    assert r.json()["items"] == []

    r2 = client.get("/api/calls/obligations/obl-1")
    assert r2.status_code == 200
    assert r2.json()["obligation"]["id"] == "obl-1"

    r3 = client.get("/api/calls/filter-options")
    assert r3.status_code == 200
    assert r3.json()["operators"] == []

    assert any(name == "needs_callback" for name, _ in StubCallService.events)


def test_calls_list_passes_query_params_and_returns_envelope(client):
    r = client.get(
        "/api/calls",
        params={
            "page": 2,
            "per_page": 50,
            "view": "missed",
            "responsibility": "my_calls",
            "contact_type": "agent",
            "direction": "inbound",
            "outcome": "productive_conversation",
            "resolution_status": "needs_callback",
            "campaign": "list-1",
            "market": "Nashville, TN",
            "relationship_status": "Active",
            "q": "615",
            "date_from": "2026-01-01",
            "date_to": "2026-01-31",
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert body == {
        "items": [],
        "total": 0,
        "page": 2,
        "per_page": 50,
        "pages": 0,
        "outcome_required_count": 0,
    }
    name, kwargs = StubCallService.events[-1]
    assert name == "list"
    assert kwargs["view"] == "missed"
    assert kwargs["responsibility"] == "my_calls"
    assert kwargs["market"] == "Nashville, TN"


def test_calls_error_mappings_are_rfc7807(client, monkeypatch):
    async def forbidden(*args, **kwargs):
        raise CallsForbidden("No access")

    async def invalid(*args, **kwargs):
        raise CallQueryInvalid("Bad filter")

    # detail 404
    r = client.get("/api/calls/missing")
    assert r.status_code == 404
    detail = r.json()["detail"]
    assert detail["type"] == "https://dba-system.example.com/errors/not-found"
    assert detail["status"] == 404
    assert detail["instance"] == "/api/calls/missing"

    # detail 403
    r = client.get("/api/calls/forbidden")
    assert r.status_code == 403
    assert r.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"

    # list forbidden
    monkeypatch.setattr(StubCallService, "list_calls", forbidden)
    r = client.get("/api/calls")
    assert r.status_code == 403
    assert r.json()["detail"]["status"] == 403

    # list invalid query
    monkeypatch.setattr(StubCallService, "list_calls", invalid)
    r = client.get("/api/calls")
    assert r.status_code == 422
    assert r.json()["detail"]["type"] == "https://dba-system.example.com/errors/validation-error"
    assert r.json()["detail"]["detail"] == "Bad filter"


def test_calls_surface_is_not_allowed_for_training_restricted_or_context():
    assert _is_training_path_allowed("/api/calls") is False
    assert _is_training_context_path("/api/calls") is False
    for path in ("/api/calls", "/api/calls/abc", "/api/calls/needs-callback"):
        assert _is_training_path_allowed(path) is False
        assert _is_training_context_path(path) is False
