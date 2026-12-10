"""
Regression tests for custom campaign-list creation (backend/lists/service.py).

Guarantees:
  1. A caller with the matching dialer scope can create a list; the name is
     whitespace-collapsed and the list is owned by the caller's organization.
  2. Duplicate names in the same organization + list type are rejected
     case-insensitively (409 at the HTTP layer).
  3. Soft-deleted lists do not block reuse of their name.
  4. A different organization may reuse the name.
  5. Non-admins need the dialer scope for the list type; admins bypass it.
  6. Blank names are rejected.
  7. CreateListRequest normalizes/validates the name at the schema boundary.

Run: pytest backend/test_list_creation.py
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest
from pydantic import ValidationError

from lists.schemas import CreateListRequest
from lists.service import (
    DuplicateListNameError,
    InvalidListNameError,
    ListClaimService,
    ScopeForbiddenError,
)


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-ins (pool.acquire() -> connection.transaction())
# ─────────────────────────────────────────────────────────────────────────────

class MockTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class MockConnection:
    def __init__(self, db):
        self.db = db

    def transaction(self):
        return MockTransaction()

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if "pg_advisory_xact_lock" in q:
            return "SELECT 1"
        if "INSERT INTO campaign_lists" in q:
            list_id, name, list_type, created_at, organization_id = params
            self.db.lists[list_id] = {
                "id": list_id,
                "name": name,
                "list_type": list_type,
                "created_at": created_at,
                "organization_id": organization_id,
                "deleted_at": None,
            }
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "SELECT id FROM campaign_lists" in q:
            name, list_type, organization_id = params
            for lst in self.db.lists.values():
                if (
                    lst.get("deleted_at") is None
                    and lst.get("list_type") == list_type
                    and lst.get("organization_id") == organization_id
                    and " ".join(str(lst.get("name", "")).split()).lower()
                    == " ".join(str(name).split()).lower()
                ):
                    return {"id": lst["id"]}
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")


class MockAcquire:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return MockConnection(self.db)

    async def __aexit__(self, *exc):
        return False


class MockDB:
    def __init__(self):
        self.lists = {}

    def acquire(self):
        return MockAcquire(self)

    def add_list(self, name, list_type="AGENT", organization_id="org-1", list_id=None, deleted_at=None):
        list_id = list_id or f"list-{len(self.lists) + 1}"
        self.lists[list_id] = {
            "id": list_id,
            "name": name,
            "list_type": list_type,
            "created_at": "2026-10-01T00:00:00+00:00",
            "organization_id": organization_id,
            "deleted_at": deleted_at,
        }
        return list_id


def caller(operator_id="caller-1", role="employee", prospect=True, agent=True, organization_id="org-1"):
    return {
        "operator_id": operator_id,
        "username": operator_id,
        "role": role,
        "first_name": "Test",
        "last_name": "Caller",
        "prospect_dialer_access": prospect,
        "agent_dialer_access": agent,
        "organization_id": organization_id,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Tests (async bodies + sync wrappers: no pytest-asyncio dependency)
# ─────────────────────────────────────────────────────────────────────────────

async def _creates_normalized_list_in_callers_org():
    db = MockDB()
    service = ListClaimService(db)

    result = await service.create_list("  My   Custom   List  ", "AGENT", caller())

    assert result["name"] == "My Custom List"
    assert result["list_type"] == "AGENT"
    assert result["id"] in db.lists
    stored = db.lists[result["id"]]
    assert stored["name"] == "My Custom List"
    assert stored["organization_id"] == "org-1"


async def _duplicate_name_is_rejected_case_insensitively():
    db = MockDB()
    db.add_list("Existing List")
    service = ListClaimService(db)

    with pytest.raises(DuplicateListNameError):
        await service.create_list("existing list", "AGENT", caller())


async def _duplicate_check_is_scoped_to_list_type():
    db = MockDB()
    db.add_list("Same Name", list_type="PROSPECT")
    service = ListClaimService(db)

    result = await service.create_list("Same Name", "AGENT", caller())

    assert db.lists[result["id"]]["list_type"] == "AGENT"


async def _soft_deleted_name_can_be_reused():
    db = MockDB()
    db.add_list("Gone", deleted_at="2026-10-01T00:00:00+00:00")
    service = ListClaimService(db)

    result = await service.create_list("Gone", "AGENT", caller())

    assert db.lists[result["id"]]["name"] == "Gone"
    assert db.lists[result["id"]]["deleted_at"] is None


async def _other_organizations_may_reuse_the_name():
    db = MockDB()
    db.add_list("Shared Name", organization_id="org-2")
    service = ListClaimService(db)

    result = await service.create_list(
        "Shared Name", "AGENT", caller(organization_id="org-1")
    )

    assert db.lists[result["id"]]["organization_id"] == "org-1"


async def _non_admin_needs_agent_scope():
    db = MockDB()
    service = ListClaimService(db)

    with pytest.raises(ScopeForbiddenError):
        await service.create_list("Agent List", "AGENT", caller(agent=False))


async def _non_admin_needs_prospect_scope_for_prospect_lists():
    db = MockDB()
    service = ListClaimService(db)

    with pytest.raises(ScopeForbiddenError):
        await service.create_list("Prospect List", "PROSPECT", caller(prospect=False))


async def _admin_bypasses_scope_gates():
    db = MockDB()
    service = ListClaimService(db)

    agent_result = await service.create_list(
        "Admin Agent List", "AGENT", caller(role="admin", agent=False)
    )
    prospect_result = await service.create_list(
        "Admin Prospect List", "PROSPECT", caller(role="admin", prospect=False)
    )

    assert agent_result["list_type"] == "AGENT"
    assert prospect_result["list_type"] == "PROSPECT"


async def _blank_name_is_rejected_by_the_service():
    db = MockDB()
    service = ListClaimService(db)

    with pytest.raises(InvalidListNameError):
        await service.create_list("   ", "AGENT", caller())


def test_creates_normalized_list_in_callers_org():
    asyncio.run(_creates_normalized_list_in_callers_org())


def test_duplicate_name_is_rejected_case_insensitively():
    asyncio.run(_duplicate_name_is_rejected_case_insensitively())


def test_duplicate_check_is_scoped_to_list_type():
    asyncio.run(_duplicate_check_is_scoped_to_list_type())


def test_soft_deleted_name_can_be_reused():
    asyncio.run(_soft_deleted_name_can_be_reused())


def test_other_organizations_may_reuse_the_name():
    asyncio.run(_other_organizations_may_reuse_the_name())


def test_non_admin_needs_agent_scope():
    asyncio.run(_non_admin_needs_agent_scope())


def test_non_admin_needs_prospect_scope_for_prospect_lists():
    asyncio.run(_non_admin_needs_prospect_scope_for_prospect_lists())


def test_admin_bypasses_scope_gates():
    asyncio.run(_admin_bypasses_scope_gates())


def test_blank_name_is_rejected_by_the_service():
    asyncio.run(_blank_name_is_rejected_by_the_service())


# ─────────────────────────────────────────────────────────────────────────────
# Schema normalization
# ─────────────────────────────────────────────────────────────────────────────

def test_schema_normalizes_name():
    payload = CreateListRequest(name="  New   List  ")
    assert payload.name == "New List"
    assert payload.list_type == "AGENT"


def test_schema_rejects_blank_name():
    with pytest.raises(ValidationError):
        CreateListRequest(name="   ")


def test_schema_rejects_unknown_list_type():
    # BUYER is valid since migration 073; anything else is not.
    assert CreateListRequest(name="Buyer List", list_type="BUYER").list_type == "BUYER"
    with pytest.raises(ValidationError):
        CreateListRequest(name="List", list_type="SELLER")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL LIST-CREATION SCENARIOS PASSED")
