"""
Backend tests for manager data scoping and the team-performance leaderboard.

Covers the get_scoped_operator_ids contract end-to-end:

  1. Call-log scoping (service level, via CallService.get_call_logs):
     - employee sees only calls made by themselves
     - manager sees their own calls plus their direct reports' calls, and
       NOT the other manager's reports
     - admin (unrestricted) sees every call
  2. Lead-list operator filter (HTTP, GET /api/leads?operator_id=):
     - non-admins requesting an out-of-scope operator -> 403 (RFC 7807)
     - in-scope operators and admins -> 200 with the filtered rows
  3. Team leaderboard (HTTP, GET /api/analytics/team):
     - employees -> 403
     - managers see themselves + direct reports only
     - admins see every operator in the organization

Run: pytest backend/test_team_scoping.py
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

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
from leads.router import router as leads_router
from analytics.router import router as analytics_router
from core.deps import get_scoped_operator_ids
from core.ratelimit import reset_rate_limits
from twilio_integration.service import CallService

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _ts(day_offset: int) -> str:
    """ISO timestamp `day_offset` days before now (UTC)."""
    from datetime import timedelta
    return (datetime.now(timezone.utc) - timedelta(days=day_offset)).strftime(_TS_FMT)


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


class MockAcquire:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return MockConnection(self.db)

    async def __aexit__(self, *exc):
        return False


class MockDB:
    """In-memory asyncpg stand-in for the scoping/leaderboard queries."""

    def __init__(self):
        self.organizations = {}   # id -> row
        self.operators = {}       # id -> row
        self.campaign_lists = {}  # id -> row (claimed_by_user_id, claimed_at)
        self.leads = {}           # id -> row (list_id, org, deleted_at)
        self.call_logs = []       # rows (operator_id stores username)
        self.stage_history = []   # rows (operator_id stores username)

    def acquire(self):
        return MockAcquire(self)

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, role="employee", org_id="org-1",
                     manager_id=None, active=1, prospect=1, agent=1,
                     first_name="Test", last_name="User"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash("Password123!"),
            "created_at": datetime.now(timezone.utc).isoformat(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": first_name,
            "last_name": last_name, "role": role, "organization_id": org_id,
            "is_active": active, "prospect_dialer_access": prospect,
            "agent_dialer_access": agent, "manager_id": manager_id,
        }

    def add_list(self, list_id, claimed_by=None, claimed_at=None):
        self.campaign_lists[list_id] = {
            "id": list_id, "name": list_id.replace("-", " ").title(),
            "claimed_by_user_id": claimed_by, "claimed_at": claimed_at,
        }

    def add_lead(self, lead_id, list_id, org_id="org-1", deleted_at=None,
                 created_at=None, address=None):
        now = datetime.now(timezone.utc).isoformat()
        self.leads[lead_id] = {
            "id": lead_id, "list_id": list_id, "organization_id": org_id,
            "deleted_at": deleted_at, "kanban_stage": "Prospect",
            "created_at": created_at or now, "updated_at": now,
            "address": address or f"{lead_id} Main St",
        }

    def add_call_log(self, call_id, lead_id, operator_username, duration=45,
                     direction="outbound", created_at=None, agent_id=None):
        self.call_logs.append({
            "id": call_id, "call_sid": call_id, "lead_id": lead_id,
            "agent_id": agent_id, "operator_id": operator_username,
            "direction": direction, "duration": duration,
            "created_at": created_at or _ts(0),
        })

    def add_stage_history(self, hist_id, lead_id, operator_username, to_stage,
                          changed_at=None):
        self.stage_history.append({
            "id": hist_id, "lead_id": lead_id, "operator_id": operator_username,
            "to_stage": to_stage, "changed_at": changed_at or _ts(0),
        })

    # ── helpers ─────────────────────────────────────────────────────────────
    @staticmethod
    def _display_name(op):
        full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
        return full or op.get("username") or "Unknown"

    def _usernames_for_ids(self, ids):
        return {op["username"] for op in self.operators.values() if op["id"] in ids}

    def _filtered_leads(self, q, params):
        rows = [dict(l) for l in self.leads.values() if l["deleted_at"] is None]
        if "list_id IN (SELECT id FROM campaign_lists WHERE claimed_by_user_id" in q:
            # Test scenarios pass only the operator filter (+ org), so the
            # claimed-by operator id is the first query param.
            claimed_by = params[0]
            claimed_list_ids = {
                lst["id"] for lst in self.campaign_lists.values()
                if lst["claimed_by_user_id"] == claimed_by
            }
            rows = [l for l in rows if l["list_id"] in claimed_list_ids]
        return rows

    # ── query emulation ─────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if op["username"].lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        # Phase 5F.1A: live organization eligibility lookup
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = getattr(self, "organizations", {}).get(params[0]) if params else None
            if org is not None:
                return {
                    "id": org.get("id", params[0]),
                    "name": org.get("name", "Organization"),
                    "is_approved": org.get("is_approved", 1),
                    "is_demo": org.get("is_demo", 0),
                }
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT COUNT(*)") and "FROM leads" in q:
            return len(self._filtered_leads(q, params))
        if "SELECT id FROM operators" in q and "LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return op["id"]
            return None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # get_scoped_operator_ids: manager direct reports
        if "FROM operators WHERE manager_id = $1" in q:
            org = params[1] if len(params) > 1 else None
            return [
                {"id": op["id"]} for op in self.operators.values()
                if op["manager_id"] == params[0] and op["deleted_at"] is None
                and op["is_active"] == 1 and (org is None or op.get("organization_id") == org)
            ]
        # leaderboard: scoped operator set (id = ANY($1))
        if "FROM operators" in q and "id = ANY($1)" in q:
            ids = set(params[0])
            return [
                dict(op) for op in self.operators.values()
                if op["deleted_at"] is None and op["is_active"] == 1 and op["id"] in ids
            ]
        # leaderboard: org-wide operator set (admins)
        if "FROM operators" in q and "organization_id = $1" in q:
            return [
                dict(op) for op in self.operators.values()
                if op["deleted_at"] is None and op["is_active"] == 1
                and op.get("organization_id") == params[0]
            ]
        # call-logs scoped fetch
        if "FROM call_logs WHERE lead_id = $1" in q or "FROM call_logs WHERE agent_id = $1" in q:
            key = "lead_id" if "lead_id = $1" in q else "agent_id"
            rows = [dict(c) for c in self.call_logs if c.get(key) == str(params[0])]
            if "operator_id IN (SELECT username" in q:
                allowed_usernames = self._usernames_for_ids(set(params[1]))
                rows = [c for c in rows if c.get("operator_id") in allowed_usernames]
            rows.sort(key=lambda c: c["created_at"], reverse=True)
            return rows
        # call-logs scoped fetch with no id filter (defensive)
        if "FROM call_logs WHERE" in q and "operator_id IN (SELECT username" in q:
            allowed_usernames = self._usernames_for_ids(set(params[1]))
            rows = [dict(c) for c in self.call_logs if c.get("operator_id") in allowed_usernames]
            rows.sort(key=lambda c: c["created_at"], reverse=True)
            return rows
        # leads paginated fetch with claimed-list filter
        if "FROM leads" in q and "claimed_by_user_id" in q and "ORDER BY created_at DESC" in q:
            rows = self._filtered_leads(q, params)
            # Emulate the LATERAL join: latest inbound call_logs.created_at
            # per lead (powers the "Last Callback" column).
            for row in rows:
                inbound = [
                    c["created_at"] for c in self.call_logs
                    if c.get("lead_id") == row["id"] and c.get("direction") == "inbound"
                ]
                row["last_inbound_call_at"] = max(inbound) if inbound else None
            per_page, offset = params[-2], params[-1]
            rows.sort(key=lambda l: l["created_at"], reverse=True)
            return rows[offset:offset + per_page]
        # leaderboard: dials + talk time (call_logs aggregate)
        if "FROM call_logs" in q and "direction = 'outbound'" in q and "GROUP BY operator_id" in q:
            start, end = params[0], params[1]
            # The service passes the scoped operator USERNAMES here (the
            # call_logs.operator_id column stores usernames).
            allowed_usernames = set(params[2])
            agg = {}
            for c in self.call_logs:
                if (c["direction"] == "outbound" and c.get("operator_id") in allowed_usernames
                        and start <= c["created_at"] < end):
                    entry = agg.setdefault(c["operator_id"], {"dials_count": 0, "talk_time_seconds": 0})
                    entry["dials_count"] += 1
                    entry["talk_time_seconds"] += c.get("duration") or 0
            return [
                {"operator_id": k, "dials_count": v["dials_count"],
                 "talk_time_seconds": v["talk_time_seconds"]}
                for k, v in agg.items()
            ]
        # leaderboard: conversions (lead_stage_history aggregate)
        if "FROM lead_stage_history" in q and "to_stage = 'Under Contract'" in q:
            start, end = params[0], params[1]
            allowed_usernames = set(params[2])
            agg = {}
            for h in self.stage_history:
                if (h["to_stage"] == "Under Contract" and h.get("operator_id") in allowed_usernames
                        and start <= h["changed_at"] < end):
                    agg.setdefault(h["operator_id"], set()).add(h["lead_id"])
            return [
                {"operator_id": k, "leads_converted": len(v)} for k, v in agg.items()
            ]
        # leaderboard: leads claimed (campaign_lists join)
        if "FROM campaign_lists cl" in q and "claimed_by_user_id = ANY($1)" in q:
            ids = set(params[0])
            start, end = params[1], params[2]
            agg = {}
            for lst in self.campaign_lists.values():
                claimed_at = lst.get("claimed_at")
                if (lst.get("claimed_by_user_id") in ids and claimed_at is not None
                        and start <= claimed_at < end):
                    count = sum(
                        1 for l in self.leads.values()
                        if l["deleted_at"] is None and l["list_id"] == lst["id"]
                    )
                    agg[lst["claimed_by_user_id"]] = agg.get(lst["claimed_by_user_id"], 0) + count
            return [
                {"operator_id": k, "leads_claimed": v} for k, v in agg.items()
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        raise AssertionError(f"Unexpected execute: {' '.join(query.split())}")


def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(leads_router)
    app.include_router(analytics_router)
    app.state.db = db
    return TestClient(app)


def _login_headers(client: TestClient, username: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": "Password123!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _identity(op_id: str, role: str, org_id: str = "org-1") -> dict:
    return {
        "operator_id": op_id,
        "sub": op_id,
        "role": role,
        "organization_id": org_id,
        "prospect_dialer_access": True,
        "agent_dialer_access": True,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Call-log scoping (service level)
# ─────────────────────────────────────────────────────────────────────────────

def _call_log_scenario():
    db = MockDB()
    db.add_org("org-1", "Org One", approved=1)
    # mgr-1 manages emp-1; mgr-2 (same org) manages emp-2.
    db.add_operator("mgr-1", "mgr1", role="manager", manager_id=None, first_name="Mgr", last_name="One")
    db.add_operator("mgr-2", "mgr2", role="manager", manager_id=None, first_name="Mgr", last_name="Two")
    db.add_operator("emp-1", "emp1", role="employee", manager_id="mgr-1", first_name="Emp", last_name="One")
    db.add_operator("emp-2", "emp2", role="employee", manager_id="mgr-2", first_name="Emp", last_name="Two")
    db.add_operator("adm-1", "adm1", role="admin", first_name="Adm", last_name="One")

    db.add_lead("lead-1", list_id="list-a")
    db.add_call_log("call-1", "lead-1", "emp1")
    db.add_call_log("call-2", "lead-1", "emp2")
    db.add_call_log("call-3", "lead-1", "mgr1")

    async def run():
        svc = CallService(db, twilio=object())

        # Employee: only their own calls on the shared lead.
        emp1_ids = await get_scoped_operator_ids(_identity("emp-1", "employee"), db)
        assert emp1_ids == ["emp-1"]
        emp1_logs = await svc.get_call_logs(lead_id="lead-1", agent_id=None, operator_ids=emp1_ids)
        assert [c["call_sid"] for c in emp1_logs] == ["call-1"]

        # Manager: own calls + direct reports, NOT the other manager's reports.
        mgr1_ids = await get_scoped_operator_ids(_identity("mgr-1", "manager"), db)
        assert set(mgr1_ids) == {"mgr-1", "emp-1"}
        mgr1_logs = await svc.get_call_logs(lead_id="lead-1", agent_id=None, operator_ids=mgr1_ids)
        assert {c["call_sid"] for c in mgr1_logs} == {"call-1", "call-3"}

        mgr2_ids = await get_scoped_operator_ids(_identity("mgr-2", "manager"), db)
        assert set(mgr2_ids) == {"mgr-2", "emp-2"}
        mgr2_logs = await svc.get_call_logs(lead_id="lead-1", agent_id=None, operator_ids=mgr2_ids)
        assert {c["call_sid"] for c in mgr2_logs} == {"call-2"}

        # Admin: unrestricted — every call on the lead.
        admin_ids = await get_scoped_operator_ids(_identity("adm-1", "admin"), db)
        assert admin_ids is None
        admin_logs = await svc.get_call_logs(lead_id="lead-1", agent_id=None, operator_ids=admin_ids)
        assert {c["call_sid"] for c in admin_logs} == {"call-1", "call-2", "call-3"}
        return True

    asyncio.run(run())


def test_call_log_scoping():
    _call_log_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# Lead-list operator filter + team leaderboard (HTTP level)
# ─────────────────────────────────────────────────────────────────────────────

def _http_scenario():
    # The in-memory login rate limiter is shared across test modules — clear
    # it so this scenario's three logins are never throttled in a full run.
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "adm1", role="admin", first_name="Adm", last_name="One")
    db.add_operator("mgr-1", "mgr1", role="manager", first_name="Mgr", last_name="One")
    db.add_operator("emp-1", "emp1", role="employee", manager_id="mgr-1", first_name="Emp", last_name="One")
    db.add_operator("emp-2", "emp2", role="employee", first_name="Emp", last_name="Two")

    admin_h = _login_headers(client, "adm1")
    mgr1_h = _login_headers(client, "mgr1")
    emp1_h = _login_headers(client, "emp1")

    # ── Lead operator filter ────────────────────────────────────────────────
    db.add_list("list-a", claimed_by="emp-1", claimed_at=_ts(1))
    db.add_list("list-b", claimed_by="emp-2", claimed_at=_ts(1))
    db.add_lead("lead-1", list_id="list-a")
    db.add_lead("lead-2", list_id="list-b")

    # Missed inbound callbacks on lead-1 (no operator — inbound webhooks do
    # not attribute calls). The latest one must surface as
    # last_inbound_call_at in the list payload. Capture the "latest" timestamp
    # once: recomputing _ts(1) at assertion time can cross a second boundary
    # and disagree with the stored value by one second.
    latest_inbound = _ts(1)
    db.add_call_log("cb-1", "lead-1", None, duration=0, direction="inbound", created_at=_ts(3))
    db.add_call_log("cb-2", "lead-1", None, duration=0, direction="inbound", created_at=latest_inbound)

    # Employee may query their own assignment only.
    r = client.get("/api/leads?operator_id=emp-1", headers=emp1_h)
    assert r.status_code == 200, r.text
    assert {l["id"] for l in r.json()["items"]} == {"lead-1"}
    by_id = {l["id"]: l for l in r.json()["items"]}
    assert by_id["lead-1"]["last_inbound_call_at"] == latest_inbound  # latest inbound wins
    # Lead without inbound calls carries null (no callback recorded yet).
    r = client.get("/api/leads?operator_id=emp-2", headers=admin_h)
    assert r.status_code == 200, r.text
    by_id = {l["id"]: l for l in r.json()["items"]}
    assert by_id["lead-2"]["last_inbound_call_at"] is None
    # Out-of-scope operator -> 403 RFC 7807.
    r = client.get("/api/leads?operator_id=emp-2", headers=emp1_h)
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"].endswith("/forbidden")

    # Manager may query themselves + their direct reports.
    r = client.get("/api/leads?operator_id=emp-1", headers=mgr1_h)
    assert r.status_code == 200, r.text
    assert {l["id"] for l in r.json()["items"]} == {"lead-1"}
    r = client.get("/api/leads?operator_id=mgr-1", headers=mgr1_h)
    assert r.status_code == 200, r.text
    # emp-2 is not in mgr-1's team -> 403.
    r = client.get("/api/leads?operator_id=emp-2", headers=mgr1_h)
    assert r.status_code == 403, r.text

    # Admin may query any operator.
    r = client.get("/api/leads?operator_id=emp-2", headers=admin_h)
    assert r.status_code == 200, r.text
    assert {l["id"] for l in r.json()["items"]} == {"lead-2"}

    # ── Team leaderboard ────────────────────────────────────────────────────
    # Activity inside the window so leaderboard counts are non-zero.
    db.add_lead("lead-3", list_id="list-a")
    db.add_lead("lead-4", list_id="list-a")
    db.add_lead("lead-5", list_id="list-b")
    db.add_call_log("call-1", "lead-1", "emp1", duration=60, created_at=_ts(1))
    db.add_call_log("call-2", "lead-2", "emp1", duration=30, created_at=_ts(2))
    db.add_call_log("call-3", "lead-3", "emp2", duration=45, created_at=_ts(1))
    db.add_call_log("call-4", "lead-4", "mgr1", duration=15, created_at=_ts(1))
    db.add_stage_history("h-1", "lead-1", "emp1", "Under Contract", changed_at=_ts(1))
    db.add_stage_history("h-2", "lead-3", "emp2", "Under Contract", changed_at=_ts(1))

    # Employee -> 403 (team surfaces are admin/manager only).
    r = client.get("/api/analytics/team?days=30", headers=emp1_h)
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"].endswith("/forbidden")

    # Manager -> self + direct reports only (emp-1 and mgr-1, not emp-2).
    r = client.get("/api/analytics/team?days=30", headers=mgr1_h)
    assert r.status_code == 200, r.text
    team = {o["operator_id"]: o for o in r.json()["operators"]}
    assert set(team.keys()) == {"mgr-1", "emp-1"}
    assert team["emp-1"]["dials_count"] == 2
    assert team["emp-1"]["talk_time_seconds"] == 90
    assert team["emp-1"]["leads_claimed"] == 3   # lead-1, lead-3, lead-4 in list-a
    assert team["emp-1"]["leads_converted"] == 1  # lead-1 under contract
    assert team["mgr-1"]["dials_count"] == 1
    assert "emp-2" not in team

    # Admin -> every operator in the org.
    r = client.get("/api/analytics/team?days=30", headers=admin_h)
    assert r.status_code == 200, r.text
    team = {o["operator_id"]: o for o in r.json()["operators"]}
    assert set(team.keys()) == {"adm-1", "mgr-1", "emp-1", "emp-2"}
    assert team["emp-2"]["dials_count"] == 1
    assert team["emp-2"]["leads_converted"] == 1
    assert team["adm-1"]["dials_count"] == 0
    return True


def test_lead_scoping_and_team_leaderboard():
    _http_scenario()


if __name__ == "__main__":
    _call_log_scenario()
    _http_scenario()
    print("ALL TEAM SCOPING SCENARIOS PASSED")
