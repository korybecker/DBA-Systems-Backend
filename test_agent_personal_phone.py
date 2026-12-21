"""
backend/test_agent_personal_phone.py

Contracts for adding a personal phone number to directory agents from the
agent power dialer:

  1. AgentPersonalPhoneRequest trims input and rejects numbers with fewer
     than 10 digits.
  2. set_personal_phone promotes the personal number to `phone` with
     phone_type='direct' and preserves the directory number as
     phone_secondary when no alternate exists (never overwriting an existing
     secondary or duplicating the same number).
  3. Both directory markers are honored: phone_type='directory' (survives
     list moves) and membership in an is_directory campaign list.
  4. Non-directory agents are rejected with a validation error; missing or
     out-of-scope agents return None (router 404).
  5. The router maps the domain outcomes to RFC 7807 responses.

Uses the in-memory asyncpg stand-in convention.

Run: pytest backend/test_agent_personal_phone.py
"""

from __future__ import annotations

import asyncio
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

for _paid in (
    "RESEND_API_KEY",
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_MESSAGING_SERVICE_SID",
):
    os.environ[_paid] = ""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from agents.router import router as agents_router
from agents.schemas import AgentPersonalPhoneRequest
from agents.service import AgentService, AgentValidationError
from core.deps import require_agent_access

ADMIN = {
    "authenticated": True,
    "sub": "admin",
    "username": "admin",
    "operator_id": "op-1",
    "role": "admin",
    "organization_id": None,
    "prospect_dialer_access": True,
    "agent_dialer_access": True,
}

DIRECTORY_AGENT = {
    "id": "a1",
    "full_name": "Pat Directory",
    "phone": "+13145550000",
    "phone_secondary": None,
    "phone_type": "directory",
    "email": None,
    "email_status": "unknown",
    "state_licensed": False,
    "license_number": None,
    "connection_status": "Cold",
    "last_contacted_at": None,
    "created_at": "2026-01-01T00:00:00+00:00",
    "updated_at": "2026-01-01T00:00:00+00:00",
    "list_id": "dir-list-1",
    "source": "Homes.com",
    "organization_id": None,
}


class PersonalPhoneDB:
    """In-memory agents/campaign_lists stand-in for the personal-phone flow."""

    def __init__(self, agent: dict | None = None, directory_list: bool = False):
        self.agent = dict(agent) if agent else None
        self.directory_list = directory_list
        self.queries: list[tuple[str, tuple]] = []
        self.executed: list[tuple[str, tuple]] = []
        self.fetchval_calls: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        self.queries.append((q, params))
        if "FROM agents" in q and self.agent:
            return dict(self.agent)
        return None

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        self.fetchval_calls.append((q, params))
        if "FROM campaign_lists" in q:
            return 1 if self.directory_list else None
        return None

    async def execute(self, query, *params):
        q = " ".join(query.split())
        self.executed.append((q, params))
        if self.agent is not None and q.startswith("UPDATE agents"):
            set_clause = q.split("SET", 1)[1].split("WHERE", 1)[0]
            for column, idx in re.findall(r"(\w+) = \$(\d+)", set_clause):
                self.agent[column] = params[int(idx) - 1]
        return "UPDATE 1"


def _run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# 1. Request schema
# ─────────────────────────────────────────────────────────────────────────────

def test_personal_phone_request_trims_and_validates():
    req = AgentPersonalPhoneRequest(phone="  (615) 555-0123  ")
    assert req.phone == "(615) 555-0123"

    with pytest.raises(ValidationError):
        AgentPersonalPhoneRequest(phone="555-1234")


# ─────────────────────────────────────────────────────────────────────────────
# 2. Service: promote personal number, preserve directory number
# ─────────────────────────────────────────────────────────────────────────────

def test_set_personal_phone_promotes_number_and_preserves_directory_phone():
    db = PersonalPhoneDB(agent=DIRECTORY_AGENT)
    result = _run(AgentService(db).set_personal_phone("a1", "(615) 555-0199"))

    assert result is not None
    assert result["phone"] == "(615) 555-0199"
    assert result["phone_type"] == "direct"
    assert result["phone_secondary"] == "+13145550000"

    query, params = db.executed[0]
    set_clause = query.split("SET", 1)[1].split("WHERE", 1)[0]
    assigned = {
        column: params[int(idx) - 1]
        for column, idx in re.findall(r"(\w+) = \$(\d+)", set_clause)
    }
    assert assigned["phone"] == "(615) 555-0199"
    assert assigned["phone_type"] == "direct"
    assert assigned["phone_secondary"] == "+13145550000"
    # phone_type='directory' short-circuits the campaign-list lookup.
    assert db.fetchval_calls == []


def test_set_personal_phone_keeps_existing_secondary():
    db = PersonalPhoneDB(
        agent={**DIRECTORY_AGENT, "phone_secondary": "+13145550111"}
    )
    result = _run(AgentService(db).set_personal_phone("a1", "(615) 555-0199"))

    assert result["phone"] == "(615) 555-0199"
    assert result["phone_type"] == "direct"
    assert result["phone_secondary"] == "+13145550111"
    query, _ = db.executed[0]
    assert "phone_secondary" not in query


def test_set_personal_phone_same_number_marks_direct_without_duplicate_secondary():
    db = PersonalPhoneDB(agent=DIRECTORY_AGENT)
    result = _run(AgentService(db).set_personal_phone("a1", "(314) 555-0000"))

    assert result["phone"] == "(314) 555-0000"
    assert result["phone_type"] == "direct"
    assert result["phone_secondary"] is None
    query, _ = db.executed[0]
    assert "phone_secondary" not in query


def test_promoted_personal_phone_becomes_agent_sms_recipient():
    from sms.service import SmsService

    db = PersonalPhoneDB(agent=DIRECTORY_AGENT)
    _run(AgentService(db).set_personal_phone("a1", "(615) 555-0199"))

    contact = _run(SmsService(db).resolve_contact("agent", "a1", None))
    assert contact is not None
    assert contact["phone"] == "(615) 555-0199"
    assert contact["row"]["phone_type"] == "direct"


# ─────────────────────────────────────────────────────────────────────────────
# 3. Directory detection: phone_type OR is_directory campaign list
# ─────────────────────────────────────────────────────────────────────────────

def test_set_personal_phone_allows_agent_in_directory_list():
    db = PersonalPhoneDB(
        agent={**DIRECTORY_AGENT, "phone_type": "direct", "list_id": "dir-list-1"},
        directory_list=True,
    )
    result = _run(AgentService(db).set_personal_phone("a1", "(615) 555-0199"))

    assert result["phone"] == "(615) 555-0199"
    assert result["phone_type"] == "direct"
    assert db.fetchval_calls, "expected a campaign_lists directory lookup"
    query, params = db.fetchval_calls[0]
    assert "FROM campaign_lists" in query
    assert "is_directory = 1" in query
    assert params == ("dir-list-1",)


def test_set_personal_phone_rejects_non_directory_agent():
    db = PersonalPhoneDB(
        agent={**DIRECTORY_AGENT, "phone_type": "direct", "list_id": "agent-nurture-list"},
        directory_list=False,
    )

    with pytest.raises(AgentValidationError) as exc:
        _run(AgentService(db).set_personal_phone("a1", "(615) 555-0199"))

    assert "directory agents" in str(exc.value)
    assert db.executed == []


def test_set_personal_phone_missing_agent_returns_none():
    db = PersonalPhoneDB(agent=None)
    assert _run(AgentService(db).set_personal_phone("missing", "(615) 555-0199")) is None
    assert db.executed == []


def test_set_personal_phone_rejects_invalid_phone_in_service():
    db = PersonalPhoneDB(agent=DIRECTORY_AGENT)
    with pytest.raises(AgentValidationError):
        _run(AgentService(db).set_personal_phone("a1", "123"))
    assert db.executed == []


# ─────────────────────────────────────────────────────────────────────────────
# 4. Router contracts
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db) -> TestClient:
    app = FastAPI()
    app.include_router(agents_router)
    app.state.db = db
    app.dependency_overrides[require_agent_access] = lambda: ADMIN
    return TestClient(app)


def test_router_personal_phone_returns_updated_agent():
    client = make_client(PersonalPhoneDB(agent=DIRECTORY_AGENT))

    res = client.post(
        "/api/agents/a1/personal-phone",
        json={"phone": "(615) 555-0199"},
    )

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["phone"] == "(615) 555-0199"
    assert body["phone_type"] == "direct"
    assert body["phone_secondary"] == "+13145550000"


def test_router_personal_phone_missing_agent_is_rfc7807_404():
    client = make_client(PersonalPhoneDB(agent=None))

    res = client.post(
        "/api/agents/missing/personal-phone",
        json={"phone": "(615) 555-0199"},
    )

    assert res.status_code == 404, res.text
    problem = res.json()["detail"]
    assert problem["type"] == "https://dba-system.example.com/errors/not-found"
    assert problem["status"] == 404
    assert problem["instance"] == "/api/agents/missing/personal-phone"


def test_router_personal_phone_non_directory_agent_is_rfc7807_422():
    db = PersonalPhoneDB(
        agent={**DIRECTORY_AGENT, "phone_type": "direct", "list_id": "agent-nurture-list"},
        directory_list=False,
    )
    client = make_client(db)

    res = client.post(
        "/api/agents/a1/personal-phone",
        json={"phone": "(615) 555-0199"},
    )

    assert res.status_code == 422, res.text
    problem = res.json()["detail"]
    assert problem["type"] == "https://dba-system.example.com/errors/validation-error"
    assert problem["status"] == 422
    assert "directory agents" in problem["detail"]


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
