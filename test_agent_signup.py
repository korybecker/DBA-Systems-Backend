"""
backend/test_agent_signup.py

Public agent self-signup (main website form, POST /api/agents/signup):

  Schemas (agents/schemas.py):
  1. AgentSignupRequest normalization: email lowercased, licensed_state
     uppercased (tn -> TN), licensed_city title-cased, blank license fields
     collapse to None

  Service (agents/service.py signup_agent):
  2. Fresh signup inserts an agent with source='Website' assigned to the
     seeded agent-website-list and attributed to the default organization
     (no-identity path, so org-scoped views can see it)
  3. Active duplicate email raises ValueError (router -> 409)
  4. Re-signup restores a soft-deleted row (re-subscription)

  Router (agents/router.py):
  5. signup: 201 AgentResponse shape
  6. duplicate email -> 409 RFC 7807 (single generic message, no enumeration)

Sync wrappers over asyncio.run so the suite runs under plain pytest.

Run: pytest backend/test_agent_signup.py
"""

from __future__ import annotations

import asyncio
import sys
import os
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")
os.environ.setdefault("TWILIO_API_KEY", "dummy")
os.environ.setdefault("TWILIO_API_SECRET", "dummy")
os.environ.setdefault("TWILIO_TWIML_APP_SID", "dummy")

import pytest
from pydantic import ValidationError
from fastapi import HTTPException

from agents.schemas import AgentSignupRequest
from agents.service import AgentService
from agents.router import signup_agent
from core.models import DEFAULT_ORG_ID


class FakeDB:
    """In-memory asyncpg stand-in for the agents signup flow."""

    def __init__(self):
        self.agents = {}    # id -> row
        self.inserts = []
        self.updates = []

    def add_agent(self, agent_id, *, email, deleted_at=None, org_id="org-1",
                  full_name="Jane Smith", phone="555-0100", source="manual",
                  list_id=None, license_number=None):
        self.agents[agent_id] = {
            "id": agent_id, "full_name": full_name, "phone": phone,
            "email": email, "state_licensed": 0,
            "license_number": license_number,
            "licensed_city": None, "licensed_state": None,
            "connection_status": "Cold", "last_contacted_at": None,
            "created_at": "2026-08-19T00:00:00+00:00",
            "updated_at": "2026-08-19T00:00:00+00:00",
            "deleted_at": deleted_at, "list_id": list_id,
            "description": None, "source": source,
            "organization_id": org_id,
        }

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # get_agent_by_email (include_deleted=True from signup_agent)
        if "SELECT * FROM agents WHERE email = $1" in q:
            for row in self.agents.values():
                if (row["email"] or "").lower() == (params[0] or "").lower():
                    return dict(row)
            return None
        # get_agent_by_id
        if "SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL" in q:
            row = self.agents.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            return dict(row)
        raise AssertionError(f"Unexpected fetchrow: {query}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if "INSERT INTO agents" in q:
            self.inserts.append(params)
            self.agents[params[0]] = {
                "id": params[0], "full_name": params[1], "phone": params[2],
                "email": params[3], "state_licensed": params[4],
                "license_number": params[5],
                "licensed_city": params[6], "licensed_state": params[7],
                "connection_status": params[8], "last_contacted_at": params[9],
                "created_at": params[10], "updated_at": params[11],
                "list_id": params[12], "source": params[13],
                "organization_id": params[14],
                "deleted_at": None, "description": None,
            }
            return "INSERT 0 1"
        if "UPDATE agents" in q:
            self.updates.append(params)
            row = self.agents[params[-1]]
            row.update(
                full_name=params[0], phone=params[1], license_number=params[2],
                licensed_city=params[3], licensed_state=params[4],
                state_licensed=params[5], source="Website",
                list_id="agent-website-list", deleted_at=None,
                updated_at=params[6],
            )
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {query}")


def _request(db):
    return SimpleNamespace(
        url=SimpleNamespace(path="/api/agents/signup"),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


# ─────────────────────────────────────────────────────────────────────────────
# 1. Schema normalization
# ─────────────────────────────────────────────────────────────────────────────

async def _schema_normalizes_contact_and_license_fields():
    req = AgentSignupRequest(
        full_name="  Jane Smith ", phone="555-0100", email="  JANE@Example.COM  ",
        licensed_city="nashville", licensed_state="tn",
        license_number="  123456  ",
    )
    assert req.email == "jane@example.com"
    assert req.full_name == "Jane Smith"
    assert req.licensed_city == "Nashville"
    assert req.licensed_state == "TN"
    assert req.license_number == "123456"


async def _schema_accepts_blank_license_fields():
    req = AgentSignupRequest(
        full_name="Jane Smith", phone="555-0100", email="jane@example.com",
        licensed_city="", licensed_state="", license_number="",
    )
    assert req.licensed_city is None
    assert req.licensed_state is None
    assert req.license_number is None


async def _schema_rejects_missing_required_fields():
    with pytest.raises(ValidationError):
        AgentSignupRequest(full_name="", phone="555-0100", email="j@e.com")


# ─────────────────────────────────────────────────────────────────────────────
# 2-4. Service (signup_agent)
# ─────────────────────────────────────────────────────────────────────────────

async def _fresh_signup_lands_in_website_list_with_default_org():
    db = FakeDB()
    agent_id = await AgentService(db).signup_agent({
        "full_name": "Web Agent", "phone": "555-0200", "email": "web@example.com",
        "licensed_city": "Nashville", "licensed_state": "TN",
        "license_number": "LIC-1",
    })

    assert agent_id
    assert db.inserts[0][4] == 1                    # state_licensed (has license #)
    assert db.inserts[0][6] == "Nashville"          # licensed_city
    assert db.inserts[0][7] == "TN"                 # licensed_state
    assert db.inserts[0][12] == "agent-website-list"
    assert db.inserts[0][13] == "Website"
    assert db.inserts[0][14] == DEFAULT_ORG_ID


async def _fresh_signup_without_license_number_is_unlicensed():
    db = FakeDB()
    await AgentService(db).signup_agent({
        "full_name": "Web Agent", "phone": "555-0200", "email": "web@example.com",
        "licensed_city": None, "licensed_state": None, "license_number": None,
    })

    assert db.inserts[0][4] == 0  # state_licensed
    assert db.inserts[0][12] == "agent-website-list"


async def _active_duplicate_email_raises_value_error():
    db = FakeDB()
    db.add_agent("a-1", email="web@example.com")
    try:
        await AgentService(db).signup_agent({
            "full_name": "Web Agent", "phone": "555-0200", "email": "web@example.com",
            "licensed_city": None, "licensed_state": None, "license_number": None,
        })
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


async def _soft_deleted_agent_is_restored_on_resign():
    db = FakeDB()
    db.add_agent("a-1", email="web@example.com", deleted_at="2026-08-18T00:00:00+00:00")
    agent_id = await AgentService(db).signup_agent({
        "full_name": "Web Agent 2", "phone": "555-0201", "email": "web@example.com",
        "licensed_city": "Memphis", "licensed_state": "TN", "license_number": "LIC-9",
    })

    assert agent_id == "a-1"
    assert db.updates and db.updates[0][0] == "Web Agent 2"
    row = await db.fetchrow("SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL", "a-1")
    assert row["deleted_at"] is None
    assert row["list_id"] == "agent-website-list"
    assert row["source"] == "Website"
    assert row["licensed_city"] == "Memphis"
    assert row["state_licensed"] == 1


# ─────────────────────────────────────────────────────────────────────────────
# 5-6. Router (RFC 7807 shapes)
# ─────────────────────────────────────────────────────────────────────────────

async def _signup_handler_201_shape():
    db = FakeDB()
    result = await signup_agent(
        _request(db),
        AgentSignupRequest(
            full_name="Web Agent", phone="555-0200", email="web@example.com",
            licensed_city="Nashville", licensed_state="TN", license_number="LIC-1",
        ),
        _limited=None,
    )

    assert result.full_name == "Web Agent"
    assert result.source == "Website"
    assert result.list_id == "agent-website-list"
    assert result.licensed_city == "Nashville"
    assert result.licensed_state == "TN"
    assert result.state_licensed is True


async def _signup_handler_duplicate_409_rfc7807():
    db = FakeDB()
    db.add_agent("a-1", email="web@example.com")
    try:
        await signup_agent(
            _request(db),
            AgentSignupRequest(
                full_name="Web Agent", phone="555-0200", email="web@example.com",
                licensed_city=None, licensed_state=None, license_number=None,
            ),
            _limited=None,
        )
        raise AssertionError("expected HTTPException")
    except HTTPException as e:
        assert e.status_code == 409
        assert e.detail["type"] == "https://dba-system.example.com/errors/duplicate-resource"
        assert e.detail["status"] == 409
        assert e.detail["detail"] == "An agent with this email already exists."
        assert "instance" in e.detail


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_schema_normalizes_contact_and_license_fields():
    asyncio.run(_schema_normalizes_contact_and_license_fields())


def test_schema_accepts_blank_license_fields():
    asyncio.run(_schema_accepts_blank_license_fields())


def test_schema_rejects_missing_required_fields():
    asyncio.run(_schema_rejects_missing_required_fields())


def test_fresh_signup_lands_in_website_list_with_default_org():
    asyncio.run(_fresh_signup_lands_in_website_list_with_default_org())


def test_fresh_signup_without_license_number_is_unlicensed():
    asyncio.run(_fresh_signup_without_license_number_is_unlicensed())


def test_active_duplicate_email_raises_value_error():
    asyncio.run(_active_duplicate_email_raises_value_error())


def test_soft_deleted_agent_is_restored_on_resign():
    asyncio.run(_soft_deleted_agent_is_restored_on_resign())


def test_signup_handler_201_shape():
    asyncio.run(_signup_handler_201_shape())


def test_signup_handler_duplicate_409_rfc7807():
    asyncio.run(_signup_handler_duplicate_409_rfc7807())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL AGENT SIGNUP SCENARIOS PASSED")
