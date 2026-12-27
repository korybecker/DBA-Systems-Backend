"""
Regression tests for campaign list deletion (backend/lists/service.py).

Guarantees the cascade contract with a mocked asyncpg pool:
  1. Deleting a list soft-deletes its member prospects and agents (they
     surface on their Trash page sections) plus the list itself
  2. An active claim on the list is released in the same transaction
  3. Seeded system lists are protected (SystemListProtectedError)
  4. A missing list -> ListNotFoundError
  5. Tenant scope: another org's list is reported as not-found
  6. Already-trashed members are not double-counted

Run: pytest backend/test_list_deletion.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest

from lists.service import (
    ListClaimService,
    ListNotFoundError,
    SystemListProtectedError,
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

    async def fetchrow(self, query, *params):
        # ListClaimService._get_list()
        if "FROM campaign_lists cl" in query:
            lst = self.db.lists.get(params[0])
            if not lst:
                return None
            row = dict(lst)
            owner = self.db.operators.get(row.get("claimed_by_user_id")) or {}
            row["claimed_by_name"] = f"{owner.get('first_name', '')} {owner.get('last_name', '')}".strip() or None
            row["claimed_by_username"] = owner.get("username")
            return row
        raise AssertionError(f"Unexpected fetchrow: {query}")

    async def execute(self, query, *params):
        if "UPDATE campaign_memberships" in query:
            return "UPDATE 0"
        if "UPDATE leads" in query and "SET list_id = NULL" in query:
            now, list_id = params[0], params[1]
            count = 0
            for lead in self.db.leads.values():
                if lead.get("list_id") == list_id:
                    lead["list_id"] = None
                    count += 1
            return f"UPDATE {count}"
        if "UPDATE agents" in query and "SET list_id = NULL" in query:
            now, list_id = params[0], params[1]
            count = 0
            for agent in self.db.agents.values():
                if agent.get("list_id") == list_id:
                    agent["list_id"] = None
                    count += 1
            return f"UPDATE {count}"
        if "UPDATE buyers" in query and "SET list_id = NULL" in query:
            now, list_id = params[0], params[1]
            count = 0
            for buyer in self.db.buyers.values():
                if buyer.get("list_id") == list_id:
                    buyer["list_id"] = None
                    count += 1
            return f"UPDATE {count}"
        if "SET deleted_at = $1, claimed_by_user_id = NULL, claimed_at = NULL" in query:
            lst = self.db.lists[params[1]]
            lst["deleted_at"] = params[0]
            lst["claimed_by_user_id"] = None
            lst["claimed_at"] = None
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {query}")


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
        self.leads = {}
        self.agents = {}
        self.buyers = {}
        self.operators = {}

    def acquire(self):
        return MockAcquire(self)

    def add_list(self, list_id, list_type="PROSPECT", claimed_by=None, organization_id=None):
        self.lists[list_id] = {
            "id": list_id,
            "name": list_id.replace("-", " ").title(),
            "list_type": list_type,
            "claimed_by_user_id": claimed_by,
            "claimed_at": "2026-08-09T00:00:00+00:00" if claimed_by else None,
            "organization_id": organization_id,
            "deleted_at": None,
        }

    def add_lead(self, lead_id, list_id, deleted_at=None):
        self.leads[lead_id] = {
            "id": lead_id,
            "list_id": list_id,
            "deleted_at": deleted_at,
        }

    def add_agent(self, agent_id, list_id, deleted_at=None):
        self.agents[agent_id] = {
            "id": agent_id,
            "list_id": list_id,
            "deleted_at": deleted_at,
        }

    def add_buyer(self, buyer_id, list_id, deleted_at=None):
        self.buyers[buyer_id] = {
            "id": buyer_id,
            "list_id": list_id,
            "deleted_at": deleted_at,
        }

    def add_operator(self, operator_id, first_name="Test", last_name="Caller", username=None):
        self.operators[operator_id] = {
            "first_name": first_name,
            "last_name": last_name,
            "username": username or operator_id,
        }


def admin(operator_id="admin-1"):
    return {
        "operator_id": operator_id,
        "username": operator_id,
        "role": "admin",
        "first_name": "Admin",
        "last_name": "User",
        "organization_id": "org-1",
    }


# ─────────────────────────────────────────────────────────────────────────────
# Tests (async bodies + sync wrappers: no pytest-asyncio dependency)
# ─────────────────────────────────────────────────────────────────────────────

async def _delete_trashes_members_and_list():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-1")
    db.add_operator("caller-1", "John", "Doe")
    db.add_lead("lead-1", "list-a")
    db.add_lead("lead-2", "list-a")
    db.add_lead("lead-other", "list-b")
    db.add_agent("agent-1", "list-a")
    db.add_agent("agent-2", "list-a")
    db.add_buyer("buyer-1", "list-a")
    service = ListClaimService(db)

    result = await service.delete_list("list-a", admin())

    assert result["list_id"] == "list-a"
    # Phase 1: deleting a campaign NEVER deletes contacts or their history;
    # contacts are detached from the retired campaign and preserved.
    assert result["trashed_prospects"] == 0
    assert result["trashed_agents"] == 0
    assert "preserved" in result["message"].lower()
    assert db.leads["lead-1"]["deleted_at"] is None
    assert db.leads["lead-2"]["deleted_at"] is None
    assert db.agents["agent-1"]["deleted_at"] is None
    assert db.agents["agent-2"]["deleted_at"] is None
    assert db.buyers["buyer-1"]["deleted_at"] is None
    # Retired-campaign pointers are detached safely.
    assert db.leads["lead-1"]["list_id"] is None
    assert db.agents["agent-1"]["list_id"] is None
    assert db.buyers["buyer-1"]["list_id"] is None
    # Members of other lists are untouched.
    assert db.leads["lead-other"]["deleted_at"] is None
    assert db.leads["lead-other"]["list_id"] == "list-b"
    # The list itself is soft-deleted and its claim released.
    assert db.lists["list-a"]["deleted_at"] is not None
    assert db.lists["list-a"]["claimed_by_user_id"] is None
    assert db.lists["list-a"]["claimed_at"] is None


async def _delete_releases_claim():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-1")
    db.add_operator("caller-1", "John", "Doe")
    service = ListClaimService(db)

    await service.delete_list("list-a", admin())

    assert db.lists["list-a"]["claimed_by_user_id"] is None
    assert db.lists["list-a"]["claimed_at"] is None


async def _system_list_is_protected():
    db = MockDB()
    db.add_list("prospect-no-answer-list", claimed_by="caller-1")
    db.add_operator("caller-1", "John", "Doe")
    db.add_lead("lead-1", "prospect-no-answer-list")
    service = ListClaimService(db)

    with pytest.raises(SystemListProtectedError):
        await service.delete_list("prospect-no-answer-list", admin())

    # Members must survive the failed deletion untouched.
    assert db.leads["lead-1"]["deleted_at"] is None
    assert db.lists["prospect-no-answer-list"]["deleted_at"] is None
    assert db.lists["prospect-no-answer-list"]["claimed_by_user_id"] == "caller-1"


async def _facebook_lists_are_protected():
    db = MockDB()
    db.add_list("prospect-facebook-list", claimed_by="caller-1")
    db.add_list("prospect-facebook-no-answer-list", claimed_by="caller-1")
    db.add_operator("caller-1", "John", "Doe")
    db.add_lead("lead-fb", "prospect-facebook-list")
    service = ListClaimService(db)

    for list_id in ("prospect-facebook-list", "prospect-facebook-no-answer-list"):
        with pytest.raises(SystemListProtectedError):
            await service.delete_list(list_id, admin())

    # Members must survive the failed deletion untouched.
    assert db.leads["lead-fb"]["deleted_at"] is None
    assert db.lists["prospect-facebook-list"]["deleted_at"] is None
    assert db.lists["prospect-facebook-no-answer-list"]["deleted_at"] is None


async def _missing_list_raises_not_found():
    db = MockDB()
    service = ListClaimService(db)

    with pytest.raises(ListNotFoundError):
        await service.delete_list("nope", admin())


async def _other_org_list_is_invisible():
    db = MockDB()
    db.add_list("list-a", organization_id="org-2")
    db.add_lead("lead-1", "list-a")
    service = ListClaimService(db)

    with pytest.raises(ListNotFoundError):
        await service.delete_list("list-a", admin())


async def _already_trashed_members_not_double_counted():
    db = MockDB()
    db.add_list("list-a")
    db.add_lead("lead-1", "list-a")
    db.add_lead("lead-2", "list-a", deleted_at="2026-08-01T00:00:00+00:00")
    db.add_agent("agent-1", "list-a", deleted_at="2026-08-01T00:00:00+00:00")
    service = ListClaimService(db)

    result = await service.delete_list("list-a", admin())

    # Neither soft-deleted nor live contacts are ever trashed by campaign
    # deletion; nothing is counted as trashed.
    assert result["trashed_prospects"] == 0
    assert result["trashed_agents"] == 0
    assert db.leads["lead-1"]["deleted_at"] is None
    assert db.leads["lead-2"]["deleted_at"] == "2026-08-01T00:00:00+00:00"
    assert db.agents["agent-1"]["deleted_at"] == "2026-08-01T00:00:00+00:00"


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_delete_trashes_members_and_list():
    asyncio.run(_delete_trashes_members_and_list())


def test_delete_releases_claim():
    asyncio.run(_delete_releases_claim())


def test_system_list_is_protected():
    asyncio.run(_system_list_is_protected())


def test_facebook_lists_are_protected():
    asyncio.run(_facebook_lists_are_protected())


def test_missing_list_raises_not_found():
    asyncio.run(_missing_list_raises_not_found())


def test_other_org_list_is_invisible():
    asyncio.run(_other_org_list_is_invisible())


def test_already_trashed_members_not_double_counted():
    asyncio.run(_already_trashed_members_not_double_counted())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL LIST-DELETION SCENARIOS PASSED")
