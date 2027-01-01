"""
End-to-end HTTP tests for the Phase 5A multi-tenant + list-claiming surface.

Mounts the real routers (auth, organizations, lists, admin, prospects) on a
minimal FastAPI app backed by an in-memory asyncpg stand-in, then exercises
the full request/response contracts with FastAPI's TestClient:

  1. Public org signup -> 201 with is_approved = False (PoC global lock)
  2. Login into an unapproved org -> 403 "Organization pending activation"
  3. Login with valid credentials into an approved org -> 200 JWT
  4. Cold caller claims two lists -> 200; third claim -> 409 limit message
  5. Second caller claiming the same list -> 409 already claimed
  6. Cold caller without agent scope claiming an AGENT list -> 403
  7. Non-owner unclaim -> 403; ADMIN force release -> 200
  8. /api/prospects/lists exposes claim state (claimed_by_name)
  9. GET /api/admin/team as employee -> 403; as admin -> 200
 10. Admin creates employee -> 201; duplicate email -> 409
 11. Deactivating an employee releases their claimed lists
 12. Deactivated operator's JWT is rejected (401) on next request

Run: pytest backend/test_phase5a_api.py
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# The auth service logs with emoji; tolerate them on cp1252 Windows consoles.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from dotenv import load_dotenv
load_dotenv()

import bcrypt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from organizations.router import router as org_router
from lists.router import router as lists_router
from admin.router import router as admin_router
from prospects.router import router as prospects_router
from core.ratelimit import reset_rate_limits


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in (pool API: fetch/fetchrow/fetchval/execute/acquire)
# ─────────────────────────────────────────────────────────────────────────────

def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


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
        return await self.db.fetchrow(query, *params)

    async def fetchval(self, query, *params):
        return await self.db.fetchval(query, *params)

    async def fetch(self, query, *params):
        return await self.db.fetch(query, *params)

    async def execute(self, query, *params):
        return await self.db.execute(query, *params)

    async def executemany(self, query, rows):
        for row in rows:
            await self.db.execute(query, *row)
        return "OK"


class MockAcquire:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return MockConnection(self.db)

    async def __aexit__(self, *exc):
        return False


class MockDB:
    def __init__(self):
        self.operators = {}       # id -> row
        self.organizations = {}   # id -> row
        self.lists = {}           # id -> row
        self.audit_log = []       # admin_audit_log rows
        self.role_history = {}    # snapshot id -> operator_role_history row

    def acquire(self):
        return MockAcquire(self)

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, password, role="admin", org_id=None,
                     active=1, prospect=1, agent=1, buyer=None, email=None,
                     first_name="Test", last_name="User", manager_id=None):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash(password),
            "created_at": datetime.now(timezone.utc).isoformat(), "deleted_at": None,
            "email": email, "first_name": first_name, "last_name": last_name,
            "role": role, "organization_id": org_id, "is_active": active,
            "prospect_dialer_access": prospect, "agent_dialer_access": agent,
            "buyer_dialer_access": prospect if buyer is None else buyer,
            "receives_inbound_calls": 1,
            "manager_id": manager_id,
        }

    def add_list(self, list_id, list_type="PROSPECT", claimed_by=None):
        self.lists[list_id] = {
            "id": list_id, "name": list_id.replace("-", " ").title(),
            "list_type": list_type,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "claimed_by_user_id": claimed_by,
            "claimed_at": datetime.now(timezone.utc).isoformat() if claimed_by else None,
        }

    # ── query emulation ─────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # auth.login + auth.me + deps operator lookups
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if (op["username"] or "").lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(params[0])
            if not org:
                return None
            return {
                "id": org["id"], "name": org["name"],
                "is_approved": org.get("is_approved", 0),
                "is_demo": org.get("is_demo", 0),
            }
        # core.deps.get_current_user operator load
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (op["username"] or "").lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        # admin.service.update_employee employee-by-id lookup
        if "FROM operators WHERE id = $1" in q:
            op = self.operators.get(params[0])
            if not op or op["deleted_at"] is not None:
                return None
            if len(params) > 1 and params[1] is not None and op.get("organization_id") != params[1]:
                return None
            return dict(op)
        # core.role_history.record_role_snapshot active snapshot lookup
        if "FROM operator_role_history" in q and "effective_to IS NULL" in q:
            active = [
                row for row in self.role_history.values()
                if row.get("operator_id") == params[0] and row.get("effective_to") is None
            ]
            active.sort(key=lambda r: (r.get("effective_from") or "", r.get("created_at") or ""), reverse=True)
            return dict(active[0]) if active else None
        # admin.service.update_employee employee-by-id lookup (with manager join)
        if "FROM operators o LEFT JOIN operators m" in q and "WHERE o.id = $1" in q:
            op = self.operators.get(params[0])
            if not op or op["deleted_at"] is not None:
                return None
            if params[1] is not None and op.get("organization_id") != params[1]:
                return None
            row = dict(op)
            mgr = self.operators.get(op.get("manager_id"))
            row["manager_name"] = (
                f"{mgr['first_name'] or ''} {mgr['last_name'] or ''}".strip() if mgr else None
            )
            return row
        # lists.service._get_list
        if "FROM campaign_lists cl LEFT JOIN operators op" in q:
            lst = self.lists.get(params[0])
            if not lst:
                return None
            row = dict(lst)
            owner = self.operators.get(row.get("claimed_by_user_id")) or {}
            full = f"{owner.get('first_name', '')} {owner.get('last_name', '')}".strip()
            row["claimed_by_name"] = full or None
            row["claimed_by_username"] = owner.get("username")
            return row
        # lists.service.claim_list atomic claim (folded cap, RETURNING id)
        if "UPDATE campaign_lists SET claimed_by_user_id = $1, claimed_at = $2" in q:
            operator_id = params[0]
            list_id = params[2]
            lst = self.lists.get(list_id)
            if not lst:
                return None
            owner = lst.get("claimed_by_user_id")
            if owner not in (None, operator_id):
                return None
            if owner == operator_id:
                return {"id": list_id}
            if "SELECT COUNT(*)" in q:
                active = sum(
                    1 for l in self.lists.values()
                    if l.get("claimed_by_user_id") == operator_id
                    and l.get("deleted_at") is None
                )
                if active >= params[3]:
                    return None
            lst["claimed_by_user_id"] = operator_id
            lst["claimed_at"] = params[1]
            return {"id": list_id}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "SELECT COUNT(*) FROM campaign_lists WHERE claimed_by_user_id" in q:
            return sum(1 for l in self.lists.values() if l.get("claimed_by_user_id") == params[0])
        if "SELECT id FROM organizations WHERE LOWER(name)" in q:
            for org in self.organizations.values():
                if org["name"].lower() == (params[0] or "").lower():
                    return org["id"]
            return None
        if "SELECT id FROM operators" in q and "LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (
                    (op["username"] or "").lower() == (params[0] or "").lower()
                    or (op.get("email") or "").lower() == (params[0] or "").lower()
                ):
                    return op["id"]
            return None
        # admin.service.update_employee last-active-admin guard
        if "SELECT COUNT(*) FROM operators" in q and "role = 'admin'" in q:
            target_id, org_id = params[0], params[1]
            count = 0
            for op in self.operators.values():
                if (
                    op["deleted_at"] is None
                    and op["id"] != target_id
                    and op.get("role") == "admin"
                    and op.get("is_active")
                    and op.get("organization_id") == org_id
                ):
                    count += 1
            return count
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # prospects.service.get_campaign_lists
        if "FROM campaign_lists cl LEFT JOIN operators op" in q:
            rows = []
            for lst in self.lists.values():
                if params and lst.get("list_type") != params[0]:
                    continue
                row = dict(lst)
                owner = self.operators.get(row.get("claimed_by_user_id")) or {}
                full = f"{owner.get('first_name', '')} {owner.get('last_name', '')}".strip()
                row["claimed_by_name"] = full or None
                rows.append(row)
            return rows
        # admin.service.list_employees operator scan
        if "FROM operators o LEFT JOIN operators m" in q and "WHERE o.deleted_at IS NULL" in q:
            rows = []
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                if params and params[0] is not None and op.get("organization_id") != params[0]:
                    continue
                row = dict(op)
                mgr = self.operators.get(op.get("manager_id"))
                row["manager_name"] = (
                    f"{mgr['first_name'] or ''} {mgr['last_name'] or ''}".strip() if mgr else None
                )
                rows.append(row)
            return rows
        # admin.service.list_employees operator scan (legacy shape)
        if "FROM operators WHERE deleted_at IS NULL" in q:
            return [
                dict(op) for op in self.operators.values()
                if op["deleted_at"] is None and (not params or params[0] is None or op.get("organization_id") == params[0])
            ]
        # admin claimed-lists scans
        if "FROM campaign_lists cl WHERE cl.claimed_by_user_id IS NOT NULL" in q:
            return [dict(l) for l in self.lists.values() if l.get("claimed_by_user_id")]
        if "FROM campaign_lists WHERE claimed_by_user_id" in q:
            return [dict(l) for l in self.lists.values() if l.get("claimed_by_user_id") == params[0]]
        # admin.service.list_employees affiliations
        if "FROM operator_departments" in q or "FROM operator_responsibilities" in q:
            return []
        # core.role_history.load_role_snapshots
        if "FROM operator_role_history" in q:
            ids = set(params[0] or [])
            org_id = params[1] if len(params) > 1 else None
            rows = [
                dict(row) for row in self.role_history.values()
                if row.get("operator_id") in ids
                and (org_id is None or row.get("organization_id") == org_id)
            ]
            rows.sort(key=lambda r: (r.get("operator_id") or "", r.get("effective_from") or "", r.get("created_at") or ""))
            return rows
        # admin.service.list_audit_log
        if "FROM admin_audit_log" in q:
            org_id, target_id, limit = params[0], params[1], params[2]
            rows = [
                dict(a) for a in reversed(self.audit_log)
                if (org_id is None or a.get("organization_id") == org_id)
                and (target_id is None or a.get("target_operator_id") == target_id)
            ]
            return rows[:limit]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO organizations"):
            # Service SQL inlines is_approved = 0: params are (id, name, created_at)
            self.organizations[params[0]] = {
                "id": params[0], "name": params[1], "is_approved": 0,
                "created_at": str(params[2]),
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO operators"):
            if len(params) == 8:
                # organizations.service: role/is_active/scopes inlined in SQL
                # params: id, username, password_hash, created_at, email, first, last, org_id
                self.operators[params[0]] = {
                    "id": params[0], "username": params[1], "password_hash": params[2],
                    "created_at": str(params[3]), "deleted_at": None,
                    "email": params[4], "first_name": params[5], "last_name": params[6],
                    "role": "admin", "organization_id": params[7], "is_active": 1,
                    "prospect_dialer_access": 1, "agent_dialer_access": 1,
                    "buyer_dialer_access": 1,
                    "receives_inbound_calls": 1,
                }
            else:
                # admin.service: params id, username, password_hash, created_at,
                # email, first, last, role, org_id, prospect_access, agent_access,
                # manager_id, buyer_access
                self.operators[params[0]] = {
                    "id": params[0], "username": params[1], "password_hash": params[2],
                    "created_at": str(params[3]), "deleted_at": None,
                    "email": params[4], "first_name": params[5], "last_name": params[6],
                    "role": params[7], "organization_id": params[8], "is_active": 1,
                    "prospect_dialer_access": params[9], "agent_dialer_access": params[10],
                    "receives_inbound_calls": 1,
                    "manager_id": params[11] if len(params) > 11 else None,
                    "buyer_dialer_access": params[12] if len(params) > 12 else 0,
                }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO admin_audit_log"):
            # params: id, org_id, actor_id, actor_username, target_id,
            # target_username, action, changes_json, created_at
            self.audit_log.append({
                "id": params[0], "organization_id": params[1],
                "actor_operator_id": params[2], "actor_username": params[3],
                "target_operator_id": params[4], "target_username": params[5],
                "action": params[6], "changes": params[7], "created_at": params[8],
            })
            return "INSERT 0 1"
        if "UPDATE campaign_lists SET claimed_by_user_id = $1, claimed_at = $2" in q:
            lst = self.lists[params[2]]
            if lst.get("claimed_by_user_id") in (None, params[0]):
                lst["claimed_by_user_id"] = params[0]
                lst["claimed_at"] = params[1]
                return "UPDATE 1"
            return "UPDATE 0"
        if "UPDATE campaign_lists SET claimed_by_user_id = NULL, claimed_at = NULL" in q:
            if "WHERE id = $1" in q:
                self.lists[params[0]]["claimed_by_user_id"] = None
                self.lists[params[0]]["claimed_at"] = None
                return "UPDATE 1"
            if "WHERE claimed_by_user_id = $1" in q:
                for lst in self.lists.values():
                    if lst.get("claimed_by_user_id") == params[0]:
                        lst["claimed_by_user_id"] = None
                        lst["claimed_at"] = None
                return "UPDATE 1"
        if q.startswith("UPDATE operators SET is_active"):
            # params: new_is_active, new_role, prospect, agent, buyer,
            #         receives_calls, manager_id, id, primary_department
            op = self.operators[params[7]]
            op["is_active"] = params[0]
            op["role"] = params[1]
            op["prospect_dialer_access"] = params[2]
            op["agent_dialer_access"] = params[3]
            op["buyer_dialer_access"] = params[4]
            op["receives_inbound_calls"] = params[5]
            op["manager_id"] = params[6]
            if len(params) > 8:
                op["primary_department"] = params[8]
            return "UPDATE 1"
        if q.startswith("UPDATE operators SET primary_department"):
            op = self.operators.get(params[1])
            if op is not None:
                op["primary_department"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE operator_role_history SET effective_to = $1 WHERE id = $2"):
            row = self.role_history.get(params[1])
            if row is None:
                return "UPDATE 0"
            row["effective_to"] = params[0]
            return "UPDATE 1"
        if q.startswith("INSERT INTO operator_role_history"):
            self.role_history[params[0]] = {
                "id": params[0], "organization_id": params[1], "operator_id": params[2],
                "primary_department": params[3], "department_ids_json": params[4],
                "responsibility_ids_json": params[5], "effective_from": params[6],
                "effective_to": None, "changed_by_operator_id": params[7],
                "change_source": params[8], "created_at": params[9],
            }
            return "INSERT 0 1"
        if q.startswith("DELETE FROM operator_departments") or q.startswith(
            "DELETE FROM operator_responsibilities"
        ):
            return "DELETE 0"
        if q.startswith("INSERT INTO operator_departments") or q.startswith(
            "INSERT INTO operator_responsibilities"
        ):
            return "INSERT 0 1"
        if q.startswith("INSERT INTO employee_training_assignments"):
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")


# ─────────────────────────────────────────────────────────────────────────────
# App harness
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(org_router)
    app.include_router(lists_router)
    app.include_router(admin_router)
    app.include_router(prospects_router)
    app.state.db = db
    return TestClient(app)


def _scenario():
    """Full end-to-end Phase 5A flow against a fresh in-memory DB."""
    # The in-memory login rate limiter is shared across test modules — clear
    # it so this scenario's many logins are never throttled in a full run.
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)

    # 1. Public org signup -> PoC-locked
    r = client.post("/api/organizations/signup", json={
        "organization_name": "Example Organization",
        "first_name": "New", "last_name": "Admin",
        "email": "new@example.com", "password": "Password123!",
    })
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["is_approved"] is False
    assert body["organization_name"] == "Example Organization"

    # 2. Login into the unapproved org -> 403 org-pending
    r = client.post("/api/auth/login", json={"username": "new@example.com", "password": "Password123!"})
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["code"] == "ORG_PENDING"
    assert "pending activation" in r.json()["detail"]["detail"]

    # 3. Seed an approved org with an admin + a cold caller, then log in
    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_operator("admin-1", "admin", "Admin123!", role="admin", org_id="org-1",
                    first_name="Site", last_name="Admin")
    db.add_operator("caller-1", "caller@example.com", "Caller123!", role="employee",
                    org_id="org-1", first_name="John", last_name="Doe",
                    email="caller@example.com")

    r = client.post("/api/auth/login", json={"username": "admin", "password": "Admin123!"})
    assert r.status_code == 200, r.text
    admin_token = r.json()["access_token"]
    admin_h = {"Authorization": f"Bearer {admin_token}"}

    r = client.post("/api/auth/login", json={"username": "caller@example.com", "password": "Caller123!"})
    assert r.status_code == 200, r.text
    caller_token = r.json()["access_token"]
    caller_h = {"Authorization": f"Bearer {caller_token}"}

    # /auth/me exposes the profile
    r = client.get("/api/auth/me", headers=caller_h)
    assert r.status_code == 200, r.text
    assert r.json()["role"] == "employee"
    assert r.json()["organization"]["name"] == "Driven By Assets"

    # 4. Caller claims two lists; the third hits the max-2 limit
    db.add_list("dallas-off-market")
    db.add_list("austin-prospects")
    db.add_list("houston-prospects")

    for list_id in ("dallas-off-market", "austin-prospects"):
        r = client.post(f"/api/lists/{list_id}/claim", headers=caller_h)
        assert r.status_code == 200, r.text
        assert r.json()["claimed_by_name"] == "John Doe"

    r = client.post("/api/lists/houston-prospects/claim", headers=caller_h)
    assert r.status_code == 409, r.text
    assert r.json()["detail"]["detail"] == (
        "You have reached your limit of 2 active claimed lists. "
        "Please unclaim or finish a list before claiming a new one."
    )

    # 5. A second caller cannot claim an already-claimed list
    db.add_operator("caller-2", "caller2@example.com", "Caller123!", role="employee",
                    org_id="org-1", first_name="Jane", last_name="Roe",
                    email="caller2@example.com")
    r = client.post("/api/auth/login", json={"username": "caller2@example.com", "password": "Caller123!"})
    caller2_h = {"Authorization": f"Bearer {r.json()['access_token']}"}
    r = client.post("/api/lists/dallas-off-market/claim", headers=caller2_h)
    assert r.status_code == 409, r.text
    assert "already claimed" in r.json()["detail"]["detail"]

    # 6. Scope gate: caller without agent access cannot claim an AGENT list
    db.add_list("austin-agents", list_type="AGENT")
    db.add_operator("caller-3", "caller3@example.com", "Caller123!", role="employee",
                    org_id="org-1", agent=0, email="caller3@example.com")
    r = client.post("/api/auth/login", json={"username": "caller3@example.com", "password": "Caller123!"})
    caller3_h = {"Authorization": f"Bearer {r.json()['access_token']}"}
    r = client.post("/api/lists/austin-agents/claim", headers=caller3_h)
    assert r.status_code == 403, r.text

    # 6b. Independent buyer scope: disposition-only employee claims BUYER lists
    #     but not PROSPECT/AGENT lists; acquisition-only employee (prospect yes,
    #     buyer no) cannot claim BUYER lists.
    db.add_list("buyer-active-deals", list_type="BUYER")
    db.add_list("buyer-nurture", list_type="BUYER")
    db.add_operator("disp-1", "disp@example.com", "Disp12345!", role="employee",
                    org_id="org-1", prospect=0, agent=0, buyer=1,
                    email="disp@example.com")
    disp_h = _login_headers(client, "disp@example.com", "Disp12345!")
    r = client.get("/api/auth/me", headers=disp_h)
    assert r.status_code == 200, r.text
    assert r.json()["buyer_dialer_access"] is True
    assert r.json()["prospect_dialer_access"] is False
    assert r.json()["agent_dialer_access"] is False
    r = client.post("/api/lists/buyer-active-deals/claim", headers=disp_h)
    assert r.status_code == 200, r.text
    r = client.post("/api/lists/austin-prospects/claim", headers=disp_h)
    assert r.status_code == 403, r.text
    r = client.post("/api/lists/austin-agents/claim", headers=disp_h)
    assert r.status_code == 403, r.text

    db.add_operator("acq-1", "acq@example.com", "Acq12345!", role="employee",
                    org_id="org-1", prospect=1, agent=0, buyer=0,
                    email="acq@example.com")
    acq_h = _login_headers(client, "acq@example.com", "Acq12345!")
    r = client.post("/api/lists/buyer-nurture/claim", headers=acq_h)
    assert r.status_code == 403, r.text

    # 7. Non-owner unclaim -> 403; admin force release -> 200
    r = client.post("/api/lists/dallas-off-market/unclaim", headers=caller2_h)
    assert r.status_code == 403, r.text
    r = client.post("/api/lists/dallas-off-market/unclaim", headers=admin_h)
    assert r.status_code == 200, r.text
    assert db.lists["dallas-off-market"]["claimed_by_user_id"] is None

    # 8. Lists endpoint exposes claim state for sidebar badges
    r = client.get("/api/prospects/lists?list_type=PROSPECT", headers=caller_h)
    assert r.status_code == 200, r.text
    by_id = {l["id"]: l for l in r.json()}
    assert by_id["austin-prospects"]["claimed_by_name"] == "John Doe"
    assert by_id["dallas-off-market"]["claimed_by_user_id"] is None

    # 9. Team endpoint role gate
    r = client.get("/api/admin/team", headers=caller_h)
    assert r.status_code == 403, r.text
    r = client.get("/api/admin/team", headers=admin_h)
    assert r.status_code == 200, r.text
    team = {e["username"]: e for e in r.json()}
    claimed_names = [l["name"] for l in team["caller@example.com"]["claimed_lists"]]
    assert claimed_names == ["Austin Prospects"], claimed_names

    # 10. Admin creates an employee; duplicate email -> 409
    r = client.post("/api/admin/team", headers=admin_h, json={
        "first_name": "New", "last_name": "Caller",
        "email": "hire@example.com", "password": "Hire12345!",
        "role": "employee", "prospect_dialer_access": True, "agent_dialer_access": False,
        "primary_department": "acquisitions",
    })
    assert r.status_code == 201, r.text
    assert r.json()["role"] == "employee"
    assert r.json()["agent_dialer_access"] is False
    # Buyer access is opt-in for new accounts (not auto-granted).
    assert r.json()["buyer_dialer_access"] is False
    new_id = r.json()["id"]
    # New accounts are inbound-call-eligible by default.
    assert r.json()["receives_inbound_calls"] is True

    # 10a. Buyers scope is independently configurable + change is audited
    r = client.patch(f"/api/admin/team/{new_id}", headers=admin_h,
                     json={"buyer_dialer_access": True})
    assert r.status_code == 200, r.text
    assert r.json()["buyer_dialer_access"] is True
    r = client.get(f"/api/admin/audit-log?target_operator_id={new_id}", headers=admin_h)
    assert r.status_code == 200, r.text
    entries = r.json()
    buyer_entries = [
        e for e in entries
        if e["action"] == "employee.updated" and "buyer_dialer_access" in e["changes"]
    ]
    assert buyer_entries, entries
    assert buyer_entries[0]["changes"]["buyer_dialer_access"]["from"] is False
    assert buyer_entries[0]["changes"]["buyer_dialer_access"]["to"] is True
    assert buyer_entries[0]["actor_username"] == "admin"
    # Non-admins cannot read the audit trail.
    r = client.get("/api/admin/audit-log", headers=disp_h)
    assert r.status_code == 403, r.text

    # 10c. Last active admin cannot be demoted (lockout protection)
    r = client.patch("/api/admin/team/admin-1", headers=admin_h, json={"role": "employee"})
    assert r.status_code == 409, r.text
    assert r.json()["detail"]["type"] == "https://dba-system.example.com/errors/conflict"
    assert db.operators["admin-1"]["role"] == "admin"

    # 10b. Inbound-call eligibility can be opted out (app/ops admin case)
    r = client.patch(f"/api/admin/team/{new_id}", headers=admin_h,
                     json={"receives_inbound_calls": False})
    assert r.status_code == 200, r.text
    assert r.json()["receives_inbound_calls"] is False
    r = client.get("/api/admin/team", headers=admin_h)
    team = {e["username"]: e for e in r.json()}
    assert team["hire@example.com"]["receives_inbound_calls"] is False

    r = client.post("/api/admin/team", headers=admin_h, json={
        "first_name": "Dup", "last_name": "Caller",
        "email": "hire@example.com", "password": "Hire12345!",
        "role": "employee",
        "primary_department": "acquisitions",
    })
    assert r.status_code == 409, r.text

    # 11. Deactivating a caller releases their claimed lists
    r = client.patch(f"/api/admin/team/{db_operator_id(db, 'caller@example.com')}",
                     headers=admin_h, json={"is_active": False})
    assert r.status_code == 200, r.text
    assert db.lists["austin-prospects"]["claimed_by_user_id"] is None

    # 12. The deactivated caller's JWT is rejected on the next request
    r = client.get("/api/prospects/lists?list_type=PROSPECT", headers=caller_h)
    assert r.status_code == 401, r.text

    # Deactivated account cannot log in again
    r = client.post("/api/auth/login", json={"username": "caller@example.com", "password": "Caller123!"})
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["code"] == "ACCOUNT_DEACTIVATED"

    # New hire can log in with email + password
    r = client.post("/api/auth/login", json={"username": "hire@example.com", "password": "Hire12345!"})
    assert r.status_code == 200, r.text


def db_operator_id(db: MockDB, username: str) -> str:
    for op in db.operators.values():
        if op["username"] == username:
            return op["id"]
    raise KeyError(username)


def test_phase5a_end_to_end():
    _scenario()


def _login_headers(client: TestClient, username: str, password: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": password})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _manager_scenario():
    """Manager-employee hierarchy validation scenarios."""
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)

    db.add_org("org-1", "Driven By Assets", approved=1)
    db.add_org("org-2", "Other Org", approved=1)
    db.add_operator("admin-1", "admin", "Admin123!", role="admin", org_id="org-1",
                    first_name="Site", last_name="Admin")
    admin_h = _login_headers(client, "admin", "Admin123!")

    def create_payload(**overrides):
        payload = {
            "first_name": "New", "last_name": "Hire",
            "email": "hire@example.com", "password": "Hire12345!",
            "role": "employee",
            "primary_department": "acquisitions",
        }
        payload.update(overrides)
        return payload

    # ── Valid assignment on create -> 201 with manager_id + manager_name ────
    db.add_operator("mgr-1", "mgr@example.com", "Manager123!", role="manager", org_id="org-1",
                    first_name="Mgr", last_name="One")
    r = client.post("/api/admin/team", headers=admin_h,
                    json=create_payload(email="hire@example.com", manager_id="mgr-1"))
    assert r.status_code == 201, r.text
    assert r.json()["manager_id"] == "mgr-1"
    assert r.json()["manager_name"] == "Mgr One"
    hire_id = r.json()["id"]

    # ── Non-existent manager -> 422 ──────────────────────────────────────────
    r = client.post("/api/admin/team", headers=admin_h,
                    json=create_payload(email="hire2@example.com", manager_id="does-not-exist"))
    assert r.status_code == 422, r.text
    assert "does not exist" in r.json()["detail"]["detail"]

    # ── Manager in another organization -> 422 ───────────────────────────────
    db.add_operator("mgr-2", "mgr2@example.com", "Manager123!", role="manager", org_id="org-2",
                    first_name="Other", last_name="Org")
    r = client.post("/api/admin/team", headers=admin_h,
                    json=create_payload(email="hire3@example.com", manager_id="mgr-2"))
    assert r.status_code == 422, r.text
    assert "same organization" in r.json()["detail"]["detail"]

    # ── Inactive manager -> 422 ──────────────────────────────────────────────
    db.add_operator("mgr-3", "mgr3@example.com", "Manager123!", role="manager", org_id="org-1",
                    first_name="Inactive", last_name="Mgr", active=0)
    r = client.post("/api/admin/team", headers=admin_h,
                    json=create_payload(email="hire4@example.com", manager_id="mgr-3"))
    assert r.status_code == 422, r.text
    assert "active" in r.json()["detail"]["detail"]

    # ── Employee-role target -> 422 ──────────────────────────────────────────
    db.add_operator("emp-x", "empx@example.com", "Employee123!", role="employee", org_id="org-1",
                    first_name="Plain", last_name="Employee")
    r = client.post("/api/admin/team", headers=admin_h,
                    json=create_payload(email="hire5@example.com", manager_id="emp-x"))
    assert r.status_code == 422, r.text
    assert "manager or admin role" in r.json()["detail"]["detail"]

    # ── Valid reassignment on update -> 200 with updated manager_name ────────
    r = client.patch(f"/api/admin/team/{hire_id}", headers=admin_h, json={"manager_id": "admin-1"})
    assert r.status_code == 200, r.text
    assert r.json()["manager_id"] == "admin-1"
    assert r.json()["manager_name"] == "Site Admin"

    # ── Self-management -> 422 ───────────────────────────────────────────────
    r = client.patch(f"/api/admin/team/{db_operator_id(db, 'mgr@example.com')}",
                     headers=admin_h, json={"manager_id": "mgr-1"})
    assert r.status_code == 422, r.text
    assert "cannot manage themselves" in r.json()["detail"]["detail"]

    # ── Circular chain: mgr-b reports to mgr-1; mgr-1 cannot report to mgr-b ──
    r = client.post("/api/admin/team", headers=admin_h, json=create_payload(
        first_name="Mgr", last_name="Two", email="mgrb@example.com", role="manager"))
    assert r.status_code == 201, r.text
    mgr_b_id = r.json()["id"]
    r = client.patch(f"/api/admin/team/{mgr_b_id}", headers=admin_h, json={"manager_id": "mgr-1"})
    assert r.status_code == 200, r.text
    r = client.patch(f"/api/admin/team/{db_operator_id(db, 'mgr@example.com')}",
                     headers=admin_h, json={"manager_id": mgr_b_id})
    assert r.status_code == 422, r.text
    assert "circular" in r.json()["detail"]["detail"]

    # ── Clear the assignment via explicit null ───────────────────────────────
    r = client.patch(f"/api/admin/team/{hire_id}", headers=admin_h, json={"manager_id": None})
    assert r.status_code == 200, r.text
    assert r.json()["manager_id"] is None
    assert r.json()["manager_name"] is None

    # ── List endpoint exposes manager_id + manager_name via the join ─────────
    r = client.get("/api/admin/team", headers=admin_h)
    assert r.status_code == 200, r.text
    by_username = {e["username"]: e for e in r.json()}
    assert by_username["mgrb@example.com"]["manager_id"] == "mgr-1"
    assert by_username["mgrb@example.com"]["manager_name"] == "Mgr One"
    assert by_username["mgr@example.com"]["manager_id"] is None
    assert by_username["hire@example.com"]["manager_id"] is None
    assert "manager_id" in by_username["admin"]


def test_manager_hierarchy_validation():
    _manager_scenario()


if __name__ == "__main__":
    _scenario()
    print("ALL PHASE 5A END-TO-END SCENARIOS PASSED")
