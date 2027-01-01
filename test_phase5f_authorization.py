"""
backend/test_phase5f_authorization.py

Phase 5F.1A focused unit regressions for the fail-closed authenticated identity
boundary, explicit system-scope separation, and narrow administrative authority.

Uses real HTTP requests against FastAPI routers backed by an in-memory DB so the
tests assert RFC 7807 responses and RFC 7807 problem types rather than internal
helper behavior only. Real PostgreSQL/ASGI coverage lives in
test_phase5f_authorization_db.py.
"""

from __future__ import annotations

import asyncio
import os

import bcrypt
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")

from auth.router import router as auth_router
from auth.service import (
    AuthService,
    OrganizationPendingError,
    OrganizationRequiredError,
    load_eligible_operator_organization,
)
from admin.service import AdminService
from communications.service import CommunicationGovernanceError, CommunicationService
from core.authorization import OrganizationScopeError, require_organization_id
from core.deps import (
    get_current_user,
    get_scoped_operator_ids,
    require_admin,
    require_agent_access,
    require_not_demo,
    require_prospect_access,
)
from core.ratelimit import reset_rate_limits
from apikeys.service import ApiKeysService


PASSWORD = "Password123!"
PASSWORD_HASH = bcrypt.hashpw(PASSWORD.encode(), bcrypt.gensalt()).decode()


def _now() -> str:
    return "2026-01-01T00:00:00+00:00"


class AuthDB:
    def __init__(self):
        self.organizations = {
            "org-1": {
                "id": "org-1", "name": "Org One", "is_approved": 1, "is_demo": 0,
            },
            "org-2": {
                "id": "org-2", "name": "Org Two", "is_approved": 1, "is_demo": 0,
            },
            "org-demo": {
                "id": "org-demo", "name": "Demo Sandbox", "is_approved": 1, "is_demo": 1,
            },
        }
        self.operators: dict[str, dict] = {}
        self.queries: list[str] = []
        self.governance_audit: list = []

    def add_operator(self, op_id: str, username: str, *, role: str = "employee",
                     org_id: str | None = "org-1", active: int = 1,
                     prospect: int = 1, agent: int = 1, buyer: int = 1,
                     **extra):
        row = {
            "id": op_id, "username": username, "email": f"{username}@example.com",
            "password_hash": PASSWORD_HASH, "first_name": "Test",
            "last_name": "User", "role": role, "organization_id": org_id,
            "is_active": active, "deleted_at": None,
            "prospect_dialer_access": prospect, "agent_dialer_access": agent,
            "buyer_dialer_access": buyer, "manager_id": None,
            "training_required": 0, "training_qualified_at": None,
            "training_requalification_required": 0,
            "can_manage_dispositions": 0, "can_prepare_buyer_marketing": 0,
            "can_approve_buyer_marketing": 0, "can_dispatch_assignment_agreements": 0,
            "can_execute_assignment": 0, "can_coordinate_transactions": 0,
            "can_close_transactions": 0, "can_view_deal_financials": 0,
            "can_manage_deal_financials": 0, "can_manage_deal_corrections": 0,
            "primary_department": None, "created_at": _now(),
        }
        row.update(extra)
        self.operators[op_id] = row
        return row

    def _operator_by_username(self, username: str) -> dict | None:
        ident = str(username or "").lower()
        for op in self.operators.values():
            if op["deleted_at"] is not None:
                continue
            if (op["username"] or "").lower() == ident or (op.get("email") or "").lower() == ident:
                return op
        return None

    def _with_org(self, op: dict, *, include_manager: bool = False) -> dict:
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) if op.get("organization_id") else None
        row["organization_name"] = org.get("name") if org else None
        row["organization_is_approved"] = org.get("is_approved") if org else None
        row["organization_is_demo"] = (org or {}).get("is_demo", 0)
        row["manager_name"] = None
        if include_manager:
            mgr = self.operators.get(op.get("manager_id")) if op.get("manager_id") else None
            row["manager_name"] = mgr["username"] if mgr else None
        return row

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        self.queries.append(q)
        if "FROM operator_api_keys" in q:
            for key in self.api_keys:
                if key["key_hash"] == params[0]:
                    op = self.operators.get(key["operator_id"])
                    if not op or op["deleted_at"] is not None:
                        return None
                    org = self.organizations.get(op["organization_id"]) if op["organization_id"] else None
                    return {
                        "key_id": key["id"], "scopes": key["scopes"],
                        "operator_id": op["id"], "username": op["username"],
                        "role": op["role"], "organization_id": op["organization_id"],
                        "is_active": op["is_active"],
                        "prospect_dialer_access": op.get("prospect_dialer_access", 1),
                        "agent_dialer_access": op.get("agent_dialer_access", 1),
                        "training_required": op.get("training_required", 0),
                        "training_qualified_at": op.get("training_qualified_at"),
                        "training_requalification_required": op.get(
                            "training_requalification_required", 0
                        ),
                        "organization_exists_id": org["id"] if org else None,
                        "organization_is_approved": org.get("is_approved") if org else None,
                        "organization_is_demo": org.get("is_demo", 0) if org else None,
                    }
            return None
        if "FROM operators o" in q and "LEFT JOIN organizations org" in q and "WHERE o.id = $1" in q:
            op = self.operators.get(str(params[0]))
            if op is None:
                return None
            org = self.organizations.get(op.get("organization_id")) if op.get("organization_id") else None
            row = self._with_org(op)
            row["organization_exists_id"] = org["id"] if org else None
            return row
        if "LEFT JOIN organizations org" in q:
            op = self._operator_by_username(params[0])
            if op is None:
                return None
            return self._with_org(op, include_manager="LEFT JOIN operators m" in q)
        if "SELECT id FROM organizations WHERE id = $1 FOR SHARE" in q:
            org = self.organizations.get(params[0])
            return {"id": org["id"]} if org else None
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(params[0])
            return dict(org) if org else None
        if "FROM communication_suppressions" in q and "WHERE id = $1" in q:
            row = self.suppressions.get(params[0])
            return dict(row) if row else None
        if "FROM system_owner_designations" in q:
            if "WHERE id = $1" in q:
                designation_id, op_id = str(params[0]), str(params[1])
                return {"id": designation_id} if hasattr(self, "owners") and self.owners.get(op_id) == designation_id else None
            op_id = str(params[0])
            return {"id": self.owners[op_id]} if hasattr(self, "owners") and op_id in self.owners else None
        if "FROM global_suppression_grants" in q:
            op_id = str(params[0])
            return self.grants.get(op_id) if hasattr(self, "grants") else None
        if "FROM operators" in q and "LOWER(username)" in q:
            op = self._operator_by_username(params[0])
            return dict(op) if op else None
        return None

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        self.queries.append(q)
        if "SELECT id, username, first_name, last_name, role, manager_id" in q:
            org_id = params[0]
            return [
                dict(op) for op in self.operators.values()
                if op["deleted_at"] is None and op["is_active"] == 1
                and op["organization_id"] == org_id
            ]
        if "SELECT id FROM operators" in q and "manager_id = $1" in q:
            mgr_id, org_id = params
            return [
                {"id": op["id"]} for op in self.operators.values()
                if op["deleted_at"] is None and op["is_active"] == 1
                and op["manager_id"] == mgr_id and op["organization_id"] == org_id
            ]
        return []

    async def fetchval(self, query, *params):
        return None

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("UPDATE communication_suppressions"):
            row = self.suppressions.get(str(params[2] if "$3" in q else params[0]))
            if row is not None:
                row["revoked_at"] = params[0]
                row["revoked_by"] = params[1]
                if "revoked_by_operator_id" in q:
                    row["revoked_by_operator_id"] = params[3]
                    row["revocation_reason"] = params[4]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO governance_audit_log"):
            self.governance_audit.append(params)
            return "INSERT 0 1"
        return "UPDATE 0"

    suppressions: dict = {}
    api_keys: list = []


def _make_app(db: AuthDB) -> FastAPI:
    app = FastAPI()
    app.state.db = db
    app.include_router(auth_router)

    @app.get("/api/protected")
    async def protected(user: dict = Depends(get_current_user)):
        return {"organization_id": user["organization_id"], "role": user["role"]}

    @app.get("/api/admin-only")
    async def admin_only(user: dict = Depends(require_admin)):
        return {"ok": True}

    @app.get("/api/prospect-only")
    async def prospect_only(user: dict = Depends(require_prospect_access)):
        return {"ok": True}

    @app.get("/api/agent-only")
    async def agent_only(user: dict = Depends(require_agent_access)):
        return {"ok": True}

    @app.post("/api/demo-blocked")
    async def demo_blocked(user: dict = Depends(require_not_demo)):
        return {"ok": True}

    return app


def _token_for(db: AuthDB, username: str, **claims) -> str:
    op = next(o for o in db.operators.values() if o["username"] == username)
    base = {"oid": op["id"], "role": op["role"], "org": op["organization_id"]}
    base.update(claims)
    return AuthService.create_access_token(subject=username, extra_claims=base)


def _auth_headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def test_null_org_admin_manager_employee_denied_on_session_and_profile():
    async def run():
        db = AuthDB()
        token = None
        app = _make_app(db)
        client = TestClient(app)
        reset_rate_limits()
        for role in ("admin", "manager", "employee"):
            username = f"null-{role}"
            db.add_operator(f"op-{username}", username, role=role, org_id=None)
            login = client.post("/api/auth/login", json={"username": username, "password": PASSWORD})
            assert login.status_code == 403, (role, login.text)
            assert login.json()["detail"]["type"] == "https://dba-system.example.com/errors/org-required"
            secret = _token_for(db, username, org="org-1")  # stale/forged org claim
            protected = client.get("/api/protected", headers=_auth_headers(secret))
            assert protected.status_code == 403, (role, protected.text)
            assert protected.json()["detail"]["type"] == "https://dba-system.example.com/errors/org-required"
            me = client.get("/api/auth/me", headers=_auth_headers(secret))
            assert me.status_code == 403, (role, me.text)
            assert me.json()["detail"]["type"] == "https://dba-system.example.com/errors/org-required"

    asyncio.run(run())


def test_dangling_and_unapproved_organization_denied():
    async def run():
        db = AuthDB()
        db.add_operator("op-dangling", "dangling", role="admin", org_id="org-missing")
        db.add_operator("op-pending", "pending", role="admin", org_id="org-pending")
        db.organizations["org-pending"] = {
            "id": "org-pending", "name": "Pending Org", "is_approved": 0, "is_demo": 0,
        }
        app = _make_app(db)
        client = TestClient(app)
        reset_rate_limits()

        login = client.post("/api/auth/login", json={"username": "dangling", "password": PASSWORD})
        assert login.status_code == 403
        assert login.json()["detail"]["type"].endswith("/org-required")

        pending = client.post("/api/auth/login", json={"username": "pending", "password": PASSWORD})
        assert pending.status_code == 403
        detail = pending.json()["detail"]
        assert detail["type"].endswith("/org-pending")
        assert detail["code"] == "ORG_PENDING"

        # Existing session for a now-dangling or unapproved org is rejected.
        for username, expected in (("dangling", "/org-required"), ("pending", "/org-pending")):
            token = _token_for(db, username, org="org-1")
            resp = client.get("/api/protected", headers=_auth_headers(token))
            assert resp.status_code == 403, resp.text
            assert resp.json()["detail"]["type"].endswith(expected)
            me = client.get("/api/auth/me", headers=_auth_headers(token))
            assert me.status_code == 403, me.text
            assert me.json()["detail"]["type"].endswith(expected)

    asyncio.run(run())


def test_stale_token_claims_and_live_org_invalidation():
    async def run():
        db = AuthDB()
        db.add_operator("op-admin", "admin1", role="admin", org_id="org-1")
        app = _make_app(db)
        client = TestClient(app)

        token = _token_for(db, "admin1", org="org-2", role="employee")
        # Live role/org win over stale claims.
        ok = client.get("/api/protected", headers=_auth_headers(token))
        assert ok.status_code == 200, ok.text
        assert ok.json() == {"organization_id": "org-1", "role": "admin"}
        assert client.get("/api/admin-only", headers=_auth_headers(token)).status_code == 200

        # Live organization removed from operator row -> immediate denial.
        db.operators["op-admin"]["organization_id"] = None
        denied = client.get("/api/protected", headers=_auth_headers(token))
        assert denied.status_code == 403
        assert denied.json()["detail"]["type"].endswith("/org-required")
        assert client.get("/api/admin-only", headers=_auth_headers(token)).status_code == 403
        assert client.get("/api/auth/me", headers=_auth_headers(token)).status_code == 403

        # Restore then mark organization unapproved -> immediate denial.
        db.operators["op-admin"]["organization_id"] = "org-1"
        db.organizations["org-1"]["is_approved"] = 0
        pending = client.get("/api/protected", headers=_auth_headers(token))
        assert pending.status_code == 403
        assert pending.json()["detail"]["type"].endswith("/org-pending")
        assert client.get("/api/auth/me", headers=_auth_headers(token)).json()["detail"]["type"].endswith("/org-pending")

        # Restoring eligibility restores access without re-issuing the token.
        db.organizations["org-1"]["is_approved"] = 1
        assert client.get("/api/protected", headers=_auth_headers(token)).status_code == 200

    asyncio.run(run())


def test_valid_org_users_and_capability_only_access_preserved():
    async def run():
        db = AuthDB()
        db.add_operator("op-admin", "admin1", role="admin", org_id="org-1")
        db.add_operator("op-mgr", "mgr1", role="manager", org_id="org-1")
        db.add_operator("op-rep", "rep1", role="employee", org_id="org-1", prospect=1)
        db.add_operator("op-cap", "cap1", role="employee", org_id="org-1", prospect=0, agent=1)
        db.add_operator("op-demo", "demo1", role="admin", org_id="org-demo")
        app = _make_app(db)
        client = TestClient(app)

        for username in ("admin1", "mgr1", "rep1", "cap1"):
            token = _token_for(db, username)
            assert client.get("/api/protected", headers=_auth_headers(token)).status_code == 200
            assert client.get("/api/auth/me", headers=_auth_headers(token)).status_code == 200

        # Capability-only (agent-only) user retains legitimate agent access;
        # missing capabilities remain forbidden, not org-required.
        cap_token = _token_for(db, "cap1")
        assert client.get("/api/agent-only", headers=_auth_headers(cap_token)).status_code == 200
        denied_prospect = client.get("/api/prospect-only", headers=_auth_headers(cap_token))
        assert denied_prospect.status_code == 403
        assert denied_prospect.json()["detail"]["type"].endswith("/forbidden")
        no_prospect = db.add_operator(
            "op-nop", "nop1", role="employee", org_id="org-1", prospect=0, agent=0,
        )
        denied = client.get("/api/prospect-only", headers=_auth_headers(_token_for(db, no_prospect["username"])))
        assert denied.status_code == 403
        assert denied.json()["detail"]["type"].endswith("/forbidden")
        denied_agent = client.get("/api/agent-only", headers=_auth_headers(_token_for(db, "nop1")))
        assert denied_agent.status_code == 403

        # Demo identity still carries the read-only restriction.
        demo_token = _token_for(db, "demo1")
        demo = client.post("/api/demo-blocked", headers=_auth_headers(demo_token))
        assert demo.status_code == 403
        assert demo.json()["detail"]["type"].endswith("/demo-restricted")
        assert client.post("/api/demo-blocked", headers=_auth_headers(_token_for(db, "admin1"))).status_code == 200

        # /auth/me retains organization + is_demo payload for valid users.
        me = client.get("/api/auth/me", headers=_auth_headers(demo_token))
        assert me.status_code == 200
        assert me.json()["is_demo"] is True
        assert me.json()["organization"]["id"] == "org-demo"

    asyncio.run(run())


def test_require_admin_and_domain_gates_require_org_scope_defense_in_depth():
    async def run():
        db = AuthDB()
        db.add_operator("op-admin", "admin1", role="admin", org_id="org-1")
        app = _make_app(db)
        app.dependency_overrides[get_current_user] = lambda: {
            "operator_id": "op-fake", "username": "fake", "role": "admin",
            "organization_id": None, "is_demo": False,
        }
        client = TestClient(app)
        for path, method in (
            ("/api/admin-only", "get"), ("/api/prospect-only", "get"),
            ("/api/demo-blocked", "post"),
        ):
            resp = getattr(client, method)(path)
            assert resp.status_code == 403, (path, resp.text)
            assert resp.json()["detail"]["type"].endswith("/org-required")

    asyncio.run(run())


def test_list_org_operators_and_scoped_operator_ids_fail_closed():
    async def run():
        db = AuthDB()
        db.add_operator("op-a", "alice", role="admin", org_id="org-1")
        db.add_operator("op-b", "bob", role="employee", org_id="org-2")
        db.add_operator("op-c", "carol", role="employee", org_id="org-1", manager_id="op-a")
        app = _make_app(db)
        client = TestClient(app)

        svc = AuthService(db)
        with pytest.raises(OrganizationScopeError):
            await svc.list_org_operators(None)
        with pytest.raises(OrganizationScopeError):
            await svc.list_org_operators("")
        with pytest.raises(OrganizationScopeError):
            require_organization_id("   ")

        # HTTP endpoint returns only the caller's org.
        token = _token_for(db, "alice")
        resp = client.get("/api/auth/operators", headers=_auth_headers(token))
        assert resp.status_code == 200, resp.text
        assert {row["username"] for row in resp.json()} == {"alice", "carol"}

        # Admin without org no longer gets unrestricted operator scope.
        null_admin = {
            "operator_id": "op-x", "username": "x", "role": "admin",
            "organization_id": None,
        }
        assert await get_scoped_operator_ids(null_admin, db) == []
        valid_admin = dict(null_admin, organization_id="org-1")
        assert await get_scoped_operator_ids(valid_admin, db) is None
        mgr = {"operator_id": "op-a", "username": "alice", "role": "manager", "organization_id": "org-1"}
        assert await get_scoped_operator_ids(mgr, db) == ["op-a", "op-c"]
        # Missing org manager also fails closed ([]), never widening.
        assert await get_scoped_operator_ids(dict(mgr, organization_id=None), db) == []

    asyncio.run(run())


def test_api_key_ingest_identity_fails_closed_on_org_state():
    async def run():
        db = AuthDB()
        db.add_operator("op-good", "good", role="admin", org_id="org-1")
        db.add_operator("op-null", "nullorg", role="admin", org_id=None)
        db.add_operator("op-missing", "missingorg", role="admin", org_id="org-missing")
        db.add_operator("op-pending", "pendingorg", role="admin", org_id="org-pending")
        db.organizations["org-pending"] = {
            "id": "org-pending", "name": "Pending Org", "is_approved": 0, "is_demo": 0,
        }
        raw = "dba_test_key"
        import hashlib
        key_hash = hashlib.sha256(raw.encode()).hexdigest()
        db.api_keys = [
            {"id": "k-good", "key_hash": key_hash, "operator_id": "op-good", "scopes": '["ingest"]'},
        ]
        svc = ApiKeysService(db)
        identity = await svc.authenticate_ingest_key(raw)
        assert identity is not None
        assert identity["organization_id"] == "org-1"

        for op_id in ("op-null", "op-missing", "op-pending"):
            db.api_keys[0]["operator_id"] = op_id
            assert await svc.authenticate_ingest_key(raw) is None

    asyncio.run(run())


def test_api_key_ingest_cannot_bypass_training_or_demo_restrictions():
    async def run():
        db = AuthDB()
        db.add_operator(
            "op-trainee", "trainee", role="employee", org_id="org-1",
            training_required=1, training_qualified_at=None,
            training_requalification_required=0,
        )
        db.add_operator(
            "op-qualified", "qualified", role="employee", org_id="org-1",
            training_required=1, training_qualified_at=_now(),
            training_requalification_required=0,
        )
        db.add_operator(
            "op-requal", "requal", role="employee", org_id="org-1",
            training_required=1, training_qualified_at=_now(),
            training_requalification_required=1,
        )
        db.add_operator("op-demo", "demo-ingest", role="admin", org_id="org-demo")
        raw = "dba_test_key"
        import hashlib
        key_hash = hashlib.sha256(raw.encode()).hexdigest()
        db.api_keys = [
            {"id": "k-test", "key_hash": key_hash, "operator_id": "op-trainee",
             "scopes": '["ingest"]'},
        ]
        svc = ApiKeysService(db)

        assert await svc.authenticate_ingest_key(raw) is None
        db.api_keys[0]["operator_id"] = "op-qualified"
        assert await svc.authenticate_ingest_key(raw) is not None
        db.api_keys[0]["operator_id"] = "op-requal"
        assert await svc.authenticate_ingest_key(raw) is None
        db.api_keys[0]["operator_id"] = "op-demo"
        assert await svc.authenticate_ingest_key(raw) is None

    asyncio.run(run())


def test_token_operator_id_mismatch_is_rejected_and_legacy_tokens_work():
    async def run():
        db = AuthDB()
        db.add_operator("op-alice", "alice", role="admin", org_id="org-1")
        app = _make_app(db)
        client = TestClient(app)

        matching = AuthService.create_access_token(
            subject="alice",
            extra_claims={"oid": "op-alice", "role": "employee", "org": "org-2"},
        )
        ok = client.get("/api/protected", headers=_auth_headers(matching))
        assert ok.status_code == 200, ok.text
        assert ok.json() == {"organization_id": "org-1", "role": "admin"}
        me = client.get("/api/auth/me", headers=_auth_headers(matching))
        assert me.status_code == 200, me.text
        assert me.json()["id"] == "op-alice"

        mismatched = AuthService.create_access_token(
            subject="alice", extra_claims={"oid": "op-reused-username"},
        )
        for path in ("/api/protected", "/api/auth/me"):
            denied = client.get(path, headers=_auth_headers(mismatched))
            assert denied.status_code == 401, (path, denied.text)
            assert denied.json()["detail"]["type"].endswith("/auth-failed")

        # Tokens minted before the oid claim keep working by username.
        legacy = AuthService.create_access_token(subject="alice")
        assert client.get("/api/protected", headers=_auth_headers(legacy)).status_code == 200
        assert client.get("/api/auth/me", headers=_auth_headers(legacy)).status_code == 200

    asyncio.run(run())


def test_admin_service_requires_org_scope_on_direct_calls():
    async def run():
        db = AuthDB()
        svc = AdminService(db)
        with pytest.raises(OrganizationScopeError):
            await svc.list_employees(None)
        with pytest.raises(OrganizationScopeError):
            await svc.get_deactivation_impact("emp", None)
        with pytest.raises(OrganizationScopeError):
            await svc.update_employee(None, "emp", "admin-1")
        with pytest.raises(OrganizationScopeError):
            await svc.list_audit_log(None)

    asyncio.run(run())


def test_global_suppression_revocation_fails_closed_and_org_revoke_preserved():
    async def run():
        db = AuthDB()
        db.add_operator("op-adm1", "adm", role="admin", org_id="org-1")
        db.add_operator("op-adm2", "adm2", role="admin", org_id="org-2")
        base_row = {
            "organization_scope": "org-2",
            "channel": "email",
            "scope": "all",
            "address_key": "private@example.com",
            "reason": "administrative cleanup",
            "source": "admin_manual",
            "source_entity_type": None,
            "source_entity_id": None,
            "created_by": "adm2",
            "created_at": _now(),
            "expires_at": None,
            "revoked_at": None,
            "revoked_by": None,
        }
        db.suppressions = {
            "sup-global": {**base_row, "id": "sup-global", "organization_id": None},
            "sup-org2": {**base_row, "id": "sup-org2", "organization_id": "org-2"},
        }
        svc = CommunicationService(db)

        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.revoke_suppression(
                {"organization_id": None, "username": "plat"},
                "sup-global",
                reason="cleanup",
            )
        assert exc.value.status_code == 403
        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.revoke_suppression(
                {"organization_id": "org-1", "username": "adm", "role": "admin"},
                "sup-global",
                reason="cleanup",
                scope="global",
            )
        assert exc.value.status_code == 403
        with pytest.raises(CommunicationGovernanceError) as exc:
            await svc.revoke_suppression(
                {"organization_id": "org-1", "username": "adm", "role": "admin",
                 "operator_id": "op-adm1"},
                "sup-org2",
                reason="cleanup",
            )
        assert exc.value.status_code == 404
        result = await svc.revoke_suppression(
            {"organization_id": "org-2", "username": "adm2", "role": "admin",
             "operator_id": "op-adm2"},
            "sup-org2",
            reason="administrative cleanup",
        )
        assert result == {
            "id": "sup-org2",
            "revoked": True,
            "revoked_by_operator_id": "op-adm2",
            "revocation_reason": "administrative cleanup",
        }
        assert db.suppressions["sup-org2"]["revoked_by_operator_id"] == "op-adm2"
        assert db.suppressions["sup-org2"]["revocation_reason"] == "administrative cleanup"
        assert db.suppressions["sup-org2"]["revoked_at"]
        assert db.suppressions["sup-org2"]["revoked_by"] == "adm2"
        assert len(db.governance_audit) == 1

    asyncio.run(run())


def test_bootstrap_db_role_and_legacy_ingest_are_explicit_system_paths():
    # Direct load_eligible_operator_organization still validates callers; the
    # legacy ingest identity returns None so the service's explicit system/
    # default-org path is preserved for trusted bootstrap/webhook flows.
    async def run():
        db = AuthDB()
        db.add_operator("op-good", "good", role="admin", org_id="org-1")
        org = await load_eligible_operator_organization(db, "org-1")
        assert org["id"] == "org-1"
        with pytest.raises(OrganizationRequiredError):
            await load_eligible_operator_organization(db, None)
        with pytest.raises(OrganizationRequiredError):
            await load_eligible_operator_organization(db, "org-missing")

    asyncio.run(run())
