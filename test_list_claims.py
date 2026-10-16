"""
Regression tests for the List Claiming engine (backend/lists/service.py).

Guarantees the Phase 5A rules with a mocked asyncpg pool:
  1. Cold caller can claim an unclaimed list
  2. Claiming a list claimed by someone else -> AlreadyClaimedError (atomic)
  3. Third concurrent claim -> ClaimLimitReachedError (max 2 active lists)
  4. Cold caller without the matching dialer scope -> ScopeForbiddenError
  5. ADMINs bypass the claim limit and scope gates
  6. Owner can unclaim; non-owner non-admin -> NotClaimOwnerError
  7. ADMIN force release ("Admin Release") of another caller's list

Run: pytest backend/test_list_claims.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest

from lists.service import (
    ListClaimService,
    AlreadyClaimedError,
    ClaimLimitReachedError,
    ScopeForbiddenError,
    NotClaimOwnerError,
    ListNotFoundError,
    MAX_ACTIVE_CLAIMS,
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
        q = " ".join(query.split())
        # ListClaimService._get_list()
        if "FROM campaign_lists cl" in q:
            lst = self.db.lists.get(params[0])
            if not lst:
                return None
            row = dict(lst)
            owner = self.db.operators.get(row.get("claimed_by_user_id")) or {}
            row["claimed_by_name"] = f"{owner.get('first_name', '')} {owner.get('last_name', '')}".strip() or None
            row["claimed_by_username"] = owner.get("username")
            return row
        # Atomic claim with RETURNING (folded max-claims cap for non-admins).
        if "UPDATE campaign_lists" in q and "SET claimed_by_user_id = $1, claimed_at = $2" in q:
            operator_id = params[0]
            list_id = params[2]
            lst = self.db.lists.get(list_id)
            if not lst or lst.get("deleted_at") is not None:
                return None
            owner = lst.get("claimed_by_user_id")
            # First disjunct: unclaimed or already owned by this caller.
            if owner not in (None, operator_id):
                return None
            if owner == operator_id:
                return {"id": list_id}
            # Unclaimed: the cap subquery (present only on the non-admin path)
            # blocks the claim when this caller is already at the limit.
            if "SELECT COUNT(*)" in q:
                max_claims = params[3]
                active = sum(
                    1 for l in self.db.lists.values()
                    if l.get("claimed_by_user_id") == operator_id
                    and l.get("deleted_at") is None
                )
                if active >= max_claims:
                    return None
            lst["claimed_by_user_id"] = operator_id
            lst["claimed_at"] = params[1]
            return {"id": list_id}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        # Active-claim count for the max-2 gate
        if "SELECT COUNT(*) FROM campaign_lists WHERE claimed_by_user_id" in query:
            return sum(
                1 for lst in self.db.lists.values()
                if lst.get("claimed_by_user_id") == params[0]
            )
        raise AssertionError(f"Unexpected fetchval: {query}")

    async def execute(self, query, *params):
        if "SET claimed_by_user_id = $1, claimed_at = $2" in query:
            # Atomic claim: succeeds only while unclaimed or already owned.
            list_id = params[2]
            lst = self.db.lists[list_id]
            if lst.get("claimed_by_user_id") in (None, params[0]):
                lst["claimed_by_user_id"] = params[0]
                lst["claimed_at"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if "SET claimed_by_user_id = NULL, claimed_at = NULL" in query:
            if "WHERE id = $1" in query:
                lst = self.db.lists[params[0]]
                lst["claimed_by_user_id"] = None
                lst["claimed_at"] = None
                return "UPDATE 1"
            if "WHERE claimed_by_user_id = $1" in query:
                for lst in self.db.lists.values():
                    if lst.get("claimed_by_user_id") == params[0]:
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
        self.operators = {}

    def acquire(self):
        return MockAcquire(self)

    def add_list(self, list_id, list_type="PROSPECT", claimed_by=None):
        self.lists[list_id] = {
            "id": list_id,
            "name": list_id.replace("-", " ").title(),
            "list_type": list_type,
            "claimed_by_user_id": claimed_by,
            "claimed_at": "2026-08-09T00:00:00+00:00" if claimed_by else None,
        }

    def add_operator(self, operator_id, first_name="Test", last_name="Caller", username=None):
        self.operators[operator_id] = {
            "first_name": first_name,
            "last_name": last_name,
            "username": username or operator_id,
        }


def caller(operator_id="caller-1", role="employee", prospect=True, agent=True):
    return {
        "operator_id": operator_id,
        "username": operator_id,
        "role": role,
        "first_name": "Test",
        "last_name": "Caller",
        "prospect_dialer_access": prospect,
        "agent_dialer_access": agent,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Tests (async bodies + sync wrappers: no pytest-asyncio dependency)
# ─────────────────────────────────────────────────────────────────────────────

async def _caller_claims_unclaimed_list():
    db = MockDB()
    db.add_list("list-a")
    db.add_operator("caller-1", "John", "Doe")
    service = ListClaimService(db)

    result = await service.claim_list("list-a", caller())

    assert result["claimed_by_user_id"] == "caller-1"
    assert result["claimed_by_name"] == "Test Caller"
    assert result["claimed_at"] is not None
    assert db.lists["list-a"]["claimed_by_user_id"] == "caller-1"


async def _claiming_list_claimed_by_other_fails():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-2")
    db.add_operator("caller-2", "Jane", "Smith")
    service = ListClaimService(db)

    with pytest.raises(AlreadyClaimedError):
        await service.claim_list("list-a", caller("caller-1"))


async def _third_claim_hits_limit():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-1")
    db.add_list("list-b", claimed_by="caller-1")
    db.add_list("list-c")
    service = ListClaimService(db)

    assert MAX_ACTIVE_CLAIMS == 2
    with pytest.raises(ClaimLimitReachedError):
        await service.claim_list("list-c", caller("caller-1"))


async def _scope_gate_blocks_prospect_claim_without_access():
    db = MockDB()
    db.add_list("list-a", list_type="PROSPECT")
    service = ListClaimService(db)

    with pytest.raises(ScopeForbiddenError):
        await service.claim_list("list-a", caller(prospect=False))


async def _scope_gate_blocks_agent_claim_without_access():
    db = MockDB()
    db.add_list("list-a", list_type="AGENT")
    service = ListClaimService(db)

    with pytest.raises(ScopeForbiddenError):
        await service.claim_list("list-a", caller(agent=False))


async def _admin_bypasses_limit_and_scopes():
    db = MockDB()
    db.add_list("list-a", claimed_by="admin-1")
    db.add_list("list-b", claimed_by="admin-1")
    db.add_list("list-c", list_type="AGENT")
    service = ListClaimService(db)

    admin = caller("admin-1", role="admin", prospect=False, agent=False)
    result = await service.claim_list("list-c", admin)
    assert result["claimed_by_user_id"] == "admin-1"


async def _owner_can_unclaim():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-1")
    service = ListClaimService(db)

    result = await service.unclaim_list("list-a", caller("caller-1"))

    assert result["claimed_by_user_id"] is None
    assert db.lists["list-a"]["claimed_by_user_id"] is None


async def _non_owner_non_admin_cannot_unclaim():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-2")
    service = ListClaimService(db)

    with pytest.raises(NotClaimOwnerError):
        await service.unclaim_list("list-a", caller("caller-1"))


async def _admin_force_release():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-2")
    service = ListClaimService(db)

    result = await service.unclaim_list("list-a", caller("admin-1", role="admin"))

    assert result["claimed_by_user_id"] is None
    assert db.lists["list-a"]["claimed_by_user_id"] is None


async def _claim_missing_list_raises_not_found():
    db = MockDB()
    service = ListClaimService(db)

    with pytest.raises(ListNotFoundError):
        await service.claim_list("nope", caller())


async def _release_all_for_operator():
    db = MockDB()
    db.add_list("list-a", claimed_by="caller-1")
    db.add_list("list-b", claimed_by="caller-1")
    db.add_list("list-c", claimed_by="caller-2")
    service = ListClaimService(db)

    async with db.acquire() as conn:
        await service.release_all_for_operator(conn, "caller-1")

    assert db.lists["list-a"]["claimed_by_user_id"] is None
    assert db.lists["list-b"]["claimed_by_user_id"] is None
    assert db.lists["list-c"]["claimed_by_user_id"] == "caller-2"


async def _concurrent_claims_cannot_exceed_cap():
    # Caller already holds one list; two near-simultaneous claims for free
    # lists must not both succeed (the cap is folded into the atomic UPDATE).
    db = MockDB()
    db.add_list("owned", claimed_by="caller-1")
    db.add_list("free-a")
    db.add_list("free-b")
    service = ListClaimService(db)

    results = await asyncio.gather(
        service.claim_list("free-a", caller("caller-1")),
        service.claim_list("free-b", caller("caller-1")),
        return_exceptions=True,
    )

    successes = [r for r in results if not isinstance(r, Exception)]
    limits = [r for r in results if isinstance(r, ClaimLimitReachedError)]
    assert len(successes) == 1
    assert len(limits) == 1
    held = [l for l in db.lists.values() if l.get("claimed_by_user_id") == "caller-1"]
    assert len(held) == MAX_ACTIVE_CLAIMS


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_caller_claims_unclaimed_list():
    asyncio.run(_caller_claims_unclaimed_list())


def test_claiming_list_claimed_by_other_fails():
    asyncio.run(_claiming_list_claimed_by_other_fails())


def test_third_claim_hits_limit():
    asyncio.run(_third_claim_hits_limit())


def test_scope_gate_blocks_prospect_claim_without_access():
    asyncio.run(_scope_gate_blocks_prospect_claim_without_access())


def test_scope_gate_blocks_agent_claim_without_access():
    asyncio.run(_scope_gate_blocks_agent_claim_without_access())


def test_admin_bypasses_limit_and_scopes():
    asyncio.run(_admin_bypasses_limit_and_scopes())


def test_owner_can_unclaim():
    asyncio.run(_owner_can_unclaim())


def test_non_owner_non_admin_cannot_unclaim():
    asyncio.run(_non_owner_non_admin_cannot_unclaim())


def test_admin_force_release():
    asyncio.run(_admin_force_release())


def test_claim_missing_list_raises_not_found():
    asyncio.run(_claim_missing_list_raises_not_found())


def test_release_all_for_operator():
    asyncio.run(_release_all_for_operator())


def test_concurrent_claims_cannot_exceed_cap():
    asyncio.run(_concurrent_claims_cannot_exceed_cap())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL LIST-CLAIMING SCENARIOS PASSED")
