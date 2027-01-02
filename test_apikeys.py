"""
backend/test_apikeys.py

Tests for per-operator API keys (migration 012 + apikeys module) and the
API-key-authenticated ingest webhook:

  Service (apikeys/service.py):
  1. create_key returns the raw key once; only the hash is persisted
  2. list_keys never exposes the raw key or its hash
  3. the active-key cap raises KeyLimitExceededError
  4. revoke_key is owner-scoped and idempotent-False on replay
  5. authenticate_ingest_key fails closed: revoked / unknown / wrong
     scope / deactivated operator / non-dba prefix all return None

  Router (apikeys/router.py):
  6. create at the cap -> 422 RFC 7807; revoke unknown -> 404 RFC 7807

  Ingest webhook (leads/router.py):
  7. valid API key -> identity resolved, lead attributed to operator's org
  8. invalid API key -> 401 RFC 7807 (never a silent legacy downgrade)
  9. missing/malformed key and retired X-Ingest-Secret -> 401 RFC 7807

Exercises real handlers/services with a mocked asyncpg connection, per the
in-memory fake DB convention (see test_ingest_dedup.py).

Run: pytest backend/test_apikeys.py   (or: python test_apikeys.py)
"""
import asyncio
import hashlib
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()
os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")

from fastapi import HTTPException

from apikeys.router import create_api_key, list_api_keys, revoke_api_key
from apikeys.schemas import ApiKeyCreateRequest
from apikeys.service import ApiKeysService, KeyLimitExceededError, MAX_ACTIVE_KEYS
from leads.router import ingest_identity, ingest_lead
from leads.schemas import WebhookIngestRequest


class MockDB:
    """Minimal asyncpg stand-in backed by in-memory tables."""

    def __init__(self):
        self.operators = {}      # id -> row dict
        self.api_keys = {}       # id -> row dict
        self.leads = {}          # id -> row dict

    def add_operator(self, operator_id, username, org="org-a", is_active=1, deleted_at=None):
        self.operators[operator_id] = {
            "id": operator_id, "username": username, "role": "admin",
            "organization_id": org, "is_active": is_active, "deleted_at": deleted_at,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
        }

    async def fetchrow(self, query, *params):
        if "INSERT INTO leads" in query and "ingest_key" in query:
            # create_lead ingest path: organization_id = $20, ingest_key = $21
            ingest_key = params[20]
            organization_id = params[19]
            for row in self.leads.values():
                if (row.get("ingest_key") == ingest_key
                        and row.get("organization_id") == organization_id):
                    return None
            self.leads[params[0]] = {
                "id": params[0], "organization_id": organization_id,
                "ingest_key": ingest_key,
                "lead_source": params[7], "agent_id": params[8],
                "kanban_stage": params[17],
            }
            return {"id": params[0]}
        if "FROM leads WHERE organization_id = $1 AND ingest_key = $2" in query:
            organization_id, ingest_key = params[0], params[1]
            for row in self.leads.values():
                if (row.get("ingest_key") == ingest_key
                        and row.get("organization_id") == organization_id):
                    return {
                        "id": row["id"],
                        "kanban_stage": row.get("kanban_stage"),
                        "lead_source": row.get("lead_source"),
                        "agent_id": row.get("agent_id"),
                    }
            return None
        if "FROM operator_api_keys k" in query:
            key_hash = params[0]
            for key in self.api_keys.values():
                if key["key_hash"] == key_hash and key["revoked_at"] is None:
                    op = self.operators.get(key["operator_id"])
                    if op and op["deleted_at"] is None:
                        return {
                            "key_id": key["id"], "scopes": key["scopes"],
                            "operator_id": op["id"], "username": op["username"],
                            "role": op["role"], "organization_id": op["organization_id"],
                            "is_active": op["is_active"],
                            "prospect_dialer_access": op.get("prospect_dialer_access", 1),
                            "agent_dialer_access": op.get("agent_dialer_access", 1),
                            "organization_exists_id": (
                                op["organization_id"] if op["organization_id"] else None
                            ),
                            "organization_is_approved": (
                                1 if op["organization_id"] else None
                            ),
                        }
            return None
        raise AssertionError(f"Unexpected fetchrow: {query}")

    async def fetchval(self, query, *params):
        if "SELECT COUNT(*) FROM operator_api_keys" in query:
            return sum(
                1 for k in self.api_keys.values()
                if k["operator_id"] == params[0] and k["revoked_at"] is None
            )
        raise AssertionError(f"Unexpected fetchval: {query}")

    async def fetch(self, query, *params):
        if "FROM operator_api_keys" in query and "SELECT id, name, key_prefix" in query:
            rows = [
                {k: v for k, v in key.items()
                 if k in ("id", "name", "key_prefix", "created_at", "last_used_at", "revoked_at")}
                for key in self.api_keys.values()
                if key["operator_id"] == params[0]
            ]
            return sorted(rows, key=lambda r: r["created_at"], reverse=True)
        raise AssertionError(f"Unexpected fetch: {query}")

    async def execute(self, query, *params):
        if "INSERT INTO lead_stage_history" in query:
            return "INSERT 0 1"
        if query.strip().startswith("INSERT INTO operator_api_keys"):
            self.api_keys[params[0]] = {
                "id": params[0], "operator_id": params[1], "name": params[2],
                "key_prefix": params[3], "key_hash": params[4], "scopes": params[5],
                "created_at": params[6], "last_used_at": None, "revoked_at": None,
            }
            return "INSERT 0 1"
        if "UPDATE operator_api_keys" in query and "SET revoked_at" in query:
            for key in self.api_keys.values():
                if (key["id"] == params[1] and key["operator_id"] == params[2]
                        and key["revoked_at"] is None):
                    key["revoked_at"] = params[0]
                    return "UPDATE 1"
            return "UPDATE 0"
        if "UPDATE operator_api_keys" in query and "SET last_used_at" in query:
            self.api_keys[params[1]]["last_used_at"] = params[0]
            return "UPDATE 1"
        if query.strip().startswith("INSERT INTO leads"):
            # create_lead column order: ... organization_id = $20
            self.leads[params[0]] = {"id": params[0], "organization_id": params[19]}
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {query}")


def make_request(db, headers=None):
    return SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
        url=SimpleNamespace(path="/api/webhook/ingest"),
        headers=headers or {},
    )


def make_user(operator_id):
    return {"operator_id": operator_id, "username": "op", "role": "admin"}


def hash_of(raw_key):
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


# ─── Service: creation / listing / revocation ────────────────────────────────

async def _create_returns_raw_key_once_and_stores_hash_only():
    db = MockDB()
    db.add_operator("op-1", "alice")
    service = ApiKeysService(db)
    created = await service.create_key("op-1", "Zillow bookmarklet")

    assert created["key"].startswith("dba_"), "raw key missing dba_ prefix"
    assert created["key_prefix"] == created["key"][:12]

    stored = db.api_keys[created["id"]]
    assert stored["key_hash"] == hash_of(created["key"]), "stored hash must match the raw key"
    assert created["key"] not in str(stored), "raw key must never be persisted"


async def _list_keys_never_exposes_secret_material():
    db = MockDB()
    db.add_operator("op-1", "alice")
    service = ApiKeysService(db)
    created = await service.create_key("op-1", "key one")

    rows = await service.list_keys("op-1")
    assert len(rows) == 1
    assert rows[0]["key_prefix"] == created["key_prefix"]
    assert "key" not in rows[0] and "key_hash" not in rows[0] and "scopes" not in rows[0]


async def _active_key_cap_is_enforced():
    db = MockDB()
    db.add_operator("op-1", "alice")
    service = ApiKeysService(db)
    for i in range(MAX_ACTIVE_KEYS):
        await service.create_key("op-1", f"key {i}")

    try:
        await service.create_key("op-1", "one too many")
    except KeyLimitExceededError:
        return
    raise AssertionError("expected KeyLimitExceededError at the active-key cap")


async def _revoke_is_owner_scoped_and_not_idempotent():
    db = MockDB()
    db.add_operator("op-1", "alice")
    db.add_operator("op-2", "bob")
    service = ApiKeysService(db)
    created = await service.create_key("op-1", "alice key")

    assert await service.revoke_key(created["id"], "op-2") is False, "cross-operator revoke must fail"
    assert await service.revoke_key(created["id"], "op-1") is True
    assert await service.revoke_key(created["id"], "op-1") is False, "second revoke must be a no-op"


# ─── Service: ingest authentication fails closed ─────────────────────────────

async def _authenticate_happy_path_returns_identity():
    db = MockDB()
    db.add_operator("op-1", "alice", org="org-alice")
    service = ApiKeysService(db)
    created = await service.create_key("op-1", "bookmarklet")

    identity = await service.authenticate_ingest_key(created["key"])
    assert identity is not None
    assert identity["operator_id"] == "op-1"
    assert identity["organization_id"] == "org-alice"
    assert db.api_keys[created["id"]]["last_used_at"] is not None, "last_used_at not touched"


async def _authenticate_rejects_revoked_unknown_wrong_scope_and_inactive():
    db = MockDB()
    db.add_operator("op-1", "alice")
    db.add_operator("op-2", "inactive-bob", is_active=0)
    service = ApiKeysService(db)

    revoked = await service.create_key("op-1", "revoked")
    await service.revoke_key(revoked["id"], "op-1")
    assert await service.authenticate_ingest_key(revoked["key"]) is None

    assert await service.authenticate_ingest_key("dba_doesnotexist") is None
    assert await service.authenticate_ingest_key("not-a-dba-key") is None

    wrong_scope = await service.create_key("op-1", "wrong scope")
    db.api_keys[wrong_scope["id"]]["scopes"] = '["leads:read"]'
    assert await service.authenticate_ingest_key(wrong_scope["key"]) is None

    inactive = await service.create_key("op-2", "inactive operator")
    assert await service.authenticate_ingest_key(inactive["key"]) is None

    # Unparseable scopes fail closed rather than granting access.
    corrupt = await service.create_key("op-1", "corrupt scopes")
    db.api_keys[corrupt["id"]]["scopes"] = "{not json"
    assert await service.authenticate_ingest_key(corrupt["key"]) is None


# ─── Router: RFC 7807 error shapes ───────────────────────────────────────────

async def _create_at_cap_returns_422_problem():
    db = MockDB()
    db.add_operator("op-1", "alice")
    for i in range(MAX_ACTIVE_KEYS):
        await ApiKeysService(db).create_key("op-1", f"key {i}")

    try:
        await create_api_key(
            make_request(db), ApiKeyCreateRequest(name="too many"), make_user("op-1"))
    except HTTPException as exc:
        assert exc.status_code == 422
        body = exc.detail
        assert body["type"] == "https://dba-system.example.com/errors/validation"
        assert body["status"] == 422 and body["title"] and body["detail"]
        return
    raise AssertionError("expected 422 at the active-key cap")


async def _revoke_unknown_key_returns_404_problem():
    db = MockDB()
    db.add_operator("op-1", "alice")
    try:
        await revoke_api_key(make_request(db), "no-such-key", make_user("op-1"))
    except HTTPException as exc:
        assert exc.status_code == 404
        body = exc.detail
        assert body["type"] == "https://dba-system.example.com/errors/not-found"
        assert body["status"] == 404
        return
    raise AssertionError("expected 404 for an unknown key id")


async def _list_endpoint_returns_summaries_for_owner_only():
    db = MockDB()
    db.add_operator("op-1", "alice")
    db.add_operator("op-2", "bob")
    service = ApiKeysService(db)
    await service.create_key("op-1", "alice key")
    await service.create_key("op-2", "bob key")

    result = await list_api_keys(make_request(db), make_user("op-1"))
    assert len(result) == 1
    assert result[0].name == "alice key"
    assert not hasattr(result[0], "key_hash")


# ─── Ingest webhook: identity + organization attribution ─────────────────────

async def _ingest_with_valid_key_attributes_operator_org():
    db = MockDB()
    db.add_operator("op-1", "alice", org="org-alice")
    created = await ApiKeysService(db).create_key("op-1", "bookmarklet")

    request = make_request(db, headers={"Authorization": f"Bearer {created['key']}"})
    identity = await ingest_identity(request)
    assert identity["organization_id"] == "org-alice"

    result = await ingest_lead(
        request,
        WebhookIngestRequest(address="123 Main St, Saint Louis, MO 63111"),
        identity=identity,
    )
    assert db.leads[result.lead_id]["organization_id"] == "org-alice"


async def _ingest_with_invalid_key_is_401_never_legacy_downgrade():
    db = MockDB()
    db.add_operator("op-1", "alice")
    request = make_request(db, headers={"Authorization": "Bearer dba_forged"})
    try:
        await ingest_identity(request)
    except HTTPException as exc:
        assert exc.status_code == 401
        assert exc.detail["type"] == "https://dba-system.example.com/errors/auth-failed"
        return
    raise AssertionError("expected 401 for a forged dba_ key")


async def _ingest_legacy_and_malformed_paths_are_401():
    db = MockDB()
    db.add_operator("op-1", "alice")
    legacy_requests = [
        make_request(db),  # no credentials at all
        make_request(db, headers={"X-Ingest-Secret": "legacy-secret"}),
        make_request(db, headers={"Authorization": "Bearer not-a-dba-key"}),
        make_request(db, headers={"Authorization": "Basic dXNlcjpwYXNz"}),
        make_request(db, headers={"Authorization": "Bearer "}),
    ]
    for request in legacy_requests:
        try:
            await ingest_identity(request)
        except HTTPException as exc:
            assert exc.status_code == 401, request.headers
            assert exc.detail["type"] == "https://dba-system.example.com/errors/auth-failed"
            continue
        raise AssertionError(f"expected 401 for {request.headers!r}")

    # Direct handler calls without a resolved identity also fail closed rather
    # than falling back to a default organization.
    request = make_request(db)
    try:
        await ingest_lead(
            request,
            WebhookIngestRequest(address="456 Oak Ave, Saint Louis, MO 63111"),
        )
    except HTTPException as exc:
        assert exc.status_code == 401
        assert db.leads == {}
        return
    raise AssertionError("expected 401 when identity is the Depends sentinel")


# ─── Sync wrappers (plain pytest, no pytest-asyncio dependency) ──────────────

def test_create_returns_raw_key_once_and_stores_hash_only():
    asyncio.run(_create_returns_raw_key_once_and_stores_hash_only())


def test_list_keys_never_exposes_secret_material():
    asyncio.run(_list_keys_never_exposes_secret_material())


def test_active_key_cap_is_enforced():
    asyncio.run(_active_key_cap_is_enforced())


def test_revoke_is_owner_scoped_and_not_idempotent():
    asyncio.run(_revoke_is_owner_scoped_and_not_idempotent())


def test_authenticate_happy_path_returns_identity():
    asyncio.run(_authenticate_happy_path_returns_identity())


def test_authenticate_rejects_revoked_unknown_wrong_scope_and_inactive():
    asyncio.run(_authenticate_rejects_revoked_unknown_wrong_scope_and_inactive())


def test_create_at_cap_returns_422_problem():
    asyncio.run(_create_at_cap_returns_422_problem())


def test_revoke_unknown_key_returns_404_problem():
    asyncio.run(_revoke_unknown_key_returns_404_problem())


def test_list_endpoint_returns_summaries_for_owner_only():
    asyncio.run(_list_endpoint_returns_summaries_for_owner_only())


def test_ingest_with_valid_key_attributes_operator_org():
    asyncio.run(_ingest_with_valid_key_attributes_operator_org())


def test_ingest_with_invalid_key_is_401_never_legacy_downgrade():
    asyncio.run(_ingest_with_invalid_key_is_401_never_legacy_downgrade())


def test_ingest_legacy_and_malformed_paths_are_401():
    asyncio.run(_ingest_legacy_and_malformed_paths_are_401())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL API-KEY SCENARIOS PASSED")
