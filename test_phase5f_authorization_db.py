"""
backend/test_phase5f_authorization_db.py

Real-PostgreSQL / ASGI integration regressions for Phase 5F.1A.

Exercises actual HTTP responses and database effects for:
- NULL-org administrator/manager/employee identities denied at login, on
  existing sessions, on /auth/me, and at the alternate Twilio recording
  token entry point.
- Stale token claims and live organization invalidation (cleared assignment
  or unapproved organization) rejecting existing sessions immediately.
- Cross-organization read and mutation isolation for leads and admin team.
- Ordinary valid default-organization admins/managers/representatives,
  capability-only users, demo isolation, and feature-disabled compatibility.
- Shared/global suppression visibility + enforcement, org-scoped audited
  revocation, and fail-closed global revocation.
- API-key ingest machine identity fail-closed org eligibility.
- Trusted internal background/system scope still working without opening a
  user-facing NULL-org path.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import quote

import bcrypt
import httpx
import pytest
from fastapi import FastAPI

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")

from admin.router import router as admin_router
from admin.service import AdminService
from apikeys.router import router as apikeys_router
from apikeys.service import ApiKeysService
from auth.router import router as auth_router
from auth.service import AuthService
from communications.eligibility import CommunicationEligibilityService
from communications.router import router as communications_router
from communications.service import CommunicationGovernanceError, CommunicationService
from core.authorization import OrganizationScopeError
from core.demo import DEMO_ORG_ID
from core.models import DEFAULT_ORG_ID
from leads.router import router as leads_router
from reports.service import ReportsService
from test_phase2_communication_db import Fixture, _connect
from twilio_integration.router import router as twilio_router


PASSWORD = "Password123!"
PASSWORD_HASH = bcrypt.hashpw(PASSWORD.encode(), bcrypt.gensalt()).decode()


def _run(coro):
    return asyncio.run(coro)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _ConnPool:
    """Minimal asyncpg pool-like adapter over one real connection for ASGI."""

    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)

    async def fetchrow(self, query, *params):
        return await self.conn.fetchrow(query, *params)

    async def fetch(self, query, *params):
        return await self.conn.fetch(query, *params)

    async def fetchval(self, query, *params):
        return await self.conn.fetchval(query, *params)

    async def execute(self, query, *params):
        return await self.conn.execute(query, *params)


def _make_app(db_pool) -> FastAPI:
    app = FastAPI()
    app.state.db = db_pool
    app.include_router(auth_router)
    app.include_router(leads_router)
    app.include_router(admin_router)
    app.include_router(communications_router)
    app.include_router(apikeys_router)
    app.include_router(twilio_router)
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


def _headers(token: str, **extra) -> dict:
    headers = {"Authorization": f"Bearer {token}"}
    headers.update(extra)
    return headers


async def _add_operator(
    conn, fx: Fixture, username: str, *, org_id: Optional[str],
    role: str = "employee", prospect: int = 1, agent: int = 1,
    buyer: int = 1, training_required: int = 0,
) -> str:
    op_id = _op_id(username)
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            training_required
        ) VALUES ($1,$2,$3,$4,'Test','User',$5,$6,1,$7,$8,$9,0,$10)
        """,
        op_id, username, PASSWORD_HASH, _now(), role, org_id,
        prospect, agent, buyer, training_required,
    )
    return op_id


def _op_id(username: str) -> str:
    return f"p5f-{username}"


def _token(username: str, *, org: Optional[str] = None, role: str = "employee") -> str:
    return AuthService.create_access_token(
        subject=username,
        extra_claims={"role": role, "org": org},
    )


def test_null_org_identities_denied_at_login_session_profile_and_twilio_entry():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        try:
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                for role in ("admin", "manager", "employee"):
                    username = f"nullorg-{role}-{fx.tag}"
                    op_id = await _add_operator(
                        conn, fx, username, org_id=None, role=role,
                        prospect=1,
                    )
                    extra_ops.append(op_id)

                    login = await client.post(
                        "/api/auth/login",
                        json={"username": username, "password": PASSWORD},
                    )
                    assert login.status_code == 403, (role, login.text)
                    assert login.json()["detail"]["type"].endswith("/org-required")

                    # Forge a token carrying the fixture org claim: live DB
                    # identity still has NULL organization -> denied.
                    stale = _token(username, org=fx.org_id, role=role)
                    targets = ["/api/auth/me", "/api/leads"]
                    if role == "admin":
                        targets.append("/api/admin/team")
                    for path in targets:
                        resp = await client.get(path, headers=_headers(stale))
                        assert resp.status_code == 403, (role, path, resp.text)
                        assert resp.json()["detail"]["type"].endswith("/org-required")

                    rec = await client.get(
                        f"/api/twilio/recordings/RE-NOT-FOUND/audio?token={quote(stale)}"
                    )
                    assert rec.status_code == 403, rec.text
                    assert rec.json()["detail"]["type"].endswith("/org-required")

                # Existing foreign-key integrity prevents dangling org ids;
                # unapproved organization assignment still fails closed.
                await conn.execute(
                    "UPDATE organizations SET is_approved = 0 WHERE id = $1", fx.org2_id
                )
                try:
                    pending_user = f"pending-{fx.tag}"
                    pending_id = await _add_operator(
                        conn, fx, pending_user, org_id=fx.org2_id, role="admin"
                    )
                    extra_ops.append(pending_id)
                    resp = await client.post(
                        "/api/auth/login",
                        json={"username": pending_user, "password": PASSWORD},
                    )
                    assert resp.status_code == 403
                    assert resp.json()["detail"]["type"].endswith("/org-pending")
                    stale = _token(pending_user, org=fx.org2_id)
                    assert (await client.get("/api/auth/me", headers=_headers(stale))).status_code == 403
                finally:
                    await conn.execute(
                        "UPDATE organizations SET is_approved = 1 WHERE id = $1", fx.org2_id
                    )
        finally:
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1)", extra_ops)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_live_invalidation_stale_claims_and_cross_org_isolation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        try:
            app = _make_app(_ConnPool(conn))
            admin_user = f"p5f-admin-{fx.tag}"
            mgr_user = f"p5f-mgr-{fx.tag}"
            rep_user = f"p5f-rep-{fx.tag}"
            await _add_operator(conn, fx, admin_user, org_id=fx.org_id, role="admin")
            await _add_operator(conn, fx, mgr_user, org_id=fx.org_id, role="manager")
            await _add_operator(conn, fx, rep_user, org_id=fx.org_id, role="employee")

            lead_org1 = await fx.add_lead("org1c", owner=fx.operator_ids["rep-a"])
            lead_org2 = await fx.add_lead("org2c", org=fx.org2_id, owner=fx.operator_ids["other"])
            other_id = fx.operator_ids["other"]

            async with _client(app) as client:
                # Token carries stale role/org claims: live role is admin and
                # live org is fx.org_id.
                admin_token = _token(
                    admin_user, org=fx.org2_id, role="employee"
                )
                me = await client.get("/api/auth/me", headers=_headers(admin_token))
                assert me.status_code == 200, me.text
                assert me.json()["role"] == "admin"
                assert me.json()["organization"]["id"] == fx.org_id

                # Cross-org read isolation: org1 sees only its own lead.
                resp = await client.get("/api/leads", headers=_headers(admin_token))
                assert resp.status_code == 200, resp.text
                items = resp.json().get("items", [])
                ids = {item["id"] for item in items}
                assert lead_org1 in ids
                assert lead_org2 not in ids

                # Cross-org mutation isolation: 404 and DB row unchanged.
                before = dict(await conn.fetchrow(
                    "SELECT owner_name FROM leads WHERE id = $1", lead_org2
                ))
                patch = await client.patch(
                    f"/api/leads/{lead_org2}",
                    json={"owner_name": "Cross Org Tamper"},
                    headers=_headers(admin_token),
                )
                assert patch.status_code == 404, patch.text
                after = dict(await conn.fetchrow(
                    "SELECT owner_name FROM leads WHERE id = $1", lead_org2
                ))
                assert after["owner_name"] == before["owner_name"]

                # Admin team listing and mutation isolation.
                team = await client.get("/api/admin/team", headers=_headers(admin_token))
                assert team.status_code == 200, team.text
                team_ids = {row["id"] for row in team.json()}
                assert other_id not in team_ids
                other_before = dict(await conn.fetchrow(
                    "SELECT is_active FROM operators WHERE id = $1", other_id
                ))
                tamper = await client.patch(
                    f"/api/admin/team/{other_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                assert tamper.status_code == 404, tamper.text
                other_after = dict(await conn.fetchrow(
                    "SELECT is_active FROM operators WHERE id = $1", other_id
                ))
                assert other_after["is_active"] == other_before["is_active"]

                # Existing session after live organization assignment cleared.
                admin_id = _op_id(admin_user)
                await conn.execute(
                    "UPDATE operators SET organization_id = NULL WHERE id = $1", admin_id
                )
                try:
                    for path in ("/api/auth/me", "/api/leads", "/api/admin/team"):
                        denied = await client.get(path, headers=_headers(admin_token))
                        assert denied.status_code == 403, (path, denied.text)
                        assert denied.json()["detail"]["type"].endswith("/org-required")
                    twilio_denied = await client.get(
                        f"/api/twilio/recordings/RE-X/audio?token={quote(admin_token)}"
                    )
                    assert twilio_denied.status_code == 403
                    assert twilio_denied.json()["detail"]["type"].endswith("/org-required")
                finally:
                    await conn.execute(
                        "UPDATE operators SET organization_id = $1 WHERE id = $2",
                        fx.org_id, admin_id,
                    )

                # Existing session after live organization approval revoked.
                await conn.execute(
                    "UPDATE organizations SET is_approved = 0 WHERE id = $1", fx.org_id
                )
                try:
                    for path in ("/api/auth/me", "/api/leads"):
                        pending = await client.get(path, headers=_headers(admin_token))
                        assert pending.status_code == 403, (path, pending.text)
                        assert pending.json()["detail"]["type"].endswith("/org-pending")
                finally:
                    await conn.execute(
                        "UPDATE organizations SET is_approved = 1 WHERE id = $1", fx.org_id
                    )
                # Access restored without re-issuing the token.
                assert (await client.get("/api/leads", headers=_headers(admin_token))).status_code == 200

                # Valid manager and rep remain functional.
                for username in (mgr_user, rep_user):
                    token = _token(username, org=fx.org_id)
                    assert (await client.get("/api/auth/me", headers=_headers(token))).status_code == 200
                    assert (await client.get("/api/leads", headers=_headers(token))).status_code == 200
        finally:
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1)", extra_ops)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_default_org_capability_only_demo_and_feature_disabled_compatibility(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        demo_org_created = False
        default_org_created = False
        default_was_approved = None
        try:
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                default_org = await conn.fetchrow(
                    "SELECT id, is_approved FROM organizations WHERE id = $1", DEFAULT_ORG_ID
                )
                if default_org is None:
                    await conn.execute(
                        "INSERT INTO organizations (id, name, created_at, is_approved) "
                        "VALUES ($1,'Driven By Assets',$2,1)",
                        DEFAULT_ORG_ID, _now(),
                    )
                    default_org_created = True
                else:
                    default_was_approved = default_org["is_approved"]
                    if not default_was_approved:
                        await conn.execute(
                            "UPDATE organizations SET is_approved = 1 WHERE id = $1",
                            DEFAULT_ORG_ID,
                        )
                try:
                    d_admin = f"dadmin-{fx.tag}"
                    d_mgr = f"dmgr-{fx.tag}"
                    d_rep = f"drep-{fx.tag}"
                    await _add_operator(conn, fx, d_admin, org_id=DEFAULT_ORG_ID, role="admin")
                    await _add_operator(conn, fx, d_mgr, org_id=DEFAULT_ORG_ID, role="manager")
                    await _add_operator(conn, fx, d_rep, org_id=DEFAULT_ORG_ID, role="employee")
                    extra_ops.extend([_op_id(d_admin), _op_id(d_mgr), _op_id(d_rep)])

                    admin_token = _token(d_admin, org=DEFAULT_ORG_ID, role="admin")
                    mgr_token = _token(d_mgr, org=DEFAULT_ORG_ID, role="manager")
                    rep_token = _token(d_rep, org=DEFAULT_ORG_ID, role="employee")

                    r = await client.get("/api/admin/team", headers=_headers(admin_token))
                    assert r.status_code == 200, r.text
                    assert _op_id(d_rep) in {row["id"] for row in r.json()}
                    assert (await client.get("/api/auth/me", headers=_headers(mgr_token))).status_code == 200
                    assert (await client.get("/api/leads", headers=_headers(rep_token))).status_code == 200

                    # Capability-only (agent-only) user retains auth/profile but
                    # lacks unrelated prospect-directory access.
                    cap_user = f"dagent-{fx.tag}"
                    await _add_operator(
                        conn, fx, cap_user, org_id=DEFAULT_ORG_ID,
                        role="employee", prospect=0, agent=1,
                    )
                    extra_ops.append(_op_id(cap_user))
                    cap_token = _token(cap_user, org=DEFAULT_ORG_ID)
                    assert (await client.get("/api/auth/me", headers=_headers(cap_token))).status_code == 200
                    denied = await client.get("/api/leads", headers=_headers(cap_token))
                    assert denied.status_code == 403
                    assert denied.json()["detail"]["type"].endswith("/forbidden")

                    # Feature-disabled compatibility: auth boundary and normal
                    # org-scoped endpoints are unaffected by Phase 5D/5E flags.
                    monkeypatch.setenv("PHASE5D_ENABLED", "false")
                    monkeypatch.setenv("PHASE5E_ENABLED", "false")
                    assert (await client.get("/api/leads", headers=_headers(rep_token))).status_code == 200
                    assert (await client.get("/api/admin/team", headers=_headers(admin_token))).status_code == 200
                    null_admin = f"dnull-{fx.tag}"
                    await _add_operator(conn, fx, null_admin, org_id=None, role="admin")
                    extra_ops.append(_op_id(null_admin))
                    denied_login = await client.post(
                        "/api/auth/login",
                        json={"username": null_admin, "password": PASSWORD},
                    )
                    assert denied_login.status_code == 403
                    assert denied_login.json()["detail"]["type"].endswith("/org-required")
                finally:
                    if default_was_approved is not None and not default_was_approved:
                        await conn.execute(
                            "UPDATE organizations SET is_approved = 0 WHERE id = $1",
                            DEFAULT_ORG_ID,
                        )

                # Demo organization isolation: read-only side-effect block and
                # exclusion of shared global suppressions from demo listings.
                existing_demo = await conn.fetchrow(
                    "SELECT id FROM organizations WHERE id = $1", DEMO_ORG_ID
                )
                if existing_demo is None:
                    await conn.execute(
                        "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
                        "VALUES ($1,'Demo Sandbox',$2,1,1)",
                        DEMO_ORG_ID, _now(),
                    )
                    demo_org_created = True
                demo_user = f"demo-{fx.tag}"
                await _add_operator(conn, fx, demo_user, org_id=DEMO_ORG_ID, role="admin")
                extra_ops.append(_op_id(demo_user))
                demo_token = _token(demo_user, org=DEMO_ORG_ID, role="admin")
                demo_me = await client.get("/api/auth/me", headers=_headers(demo_token))
                assert demo_me.status_code == 200, demo_me.text
                assert demo_me.json()["is_demo"] is True
                blocked = await client.post(
                    "/api/api-keys",
                    json={"name": "demo-key"},
                    headers=_headers(demo_token),
                )
                assert blocked.status_code == 403
                assert blocked.json()["detail"]["type"].endswith("/demo-restricted")

                # Shared global suppression visible to normal org, hidden from demo.
                global_sup = f"sup-global-{fx.tag}"
                await conn.execute(
                    """
                    INSERT INTO communication_suppressions (
                        id, organization_id, organization_scope, channel, scope,
                        address_key, reason, source, created_at
                    ) VALUES ($1, NULL, '', 'email', 'marketing', $2, 'opt_out', 'test', $3)
                    """,
                    global_sup, f"global-{fx.tag}@example.com", _now(),
                )
                try:
                    normal_list = await client.get(
                        "/api/communications/suppressions", headers=_headers(admin_token)
                    )
                    assert normal_list.status_code == 200, normal_list.text
                    assert global_sup in {row["id"] for row in normal_list.json()["items"]}
                    demo_list = await client.get(
                        "/api/communications/suppressions", headers=_headers(demo_token)
                    )
                    assert demo_list.status_code == 200, demo_list.text
                    assert global_sup not in {row["id"] for row in demo_list.json()["items"]}
                finally:
                    await conn.execute(
                        "DELETE FROM communication_suppressions WHERE id = $1", global_sup
                    )

                # Training-restricted employee remains blocked from production
                # surfaces but can load /auth/me and keeps isolation.
                train_user = f"train-{fx.tag}"
                await _add_operator(
                    conn, fx, train_user, org_id=fx.org_id, role="employee",
                    training_required=1,
                )
                extra_ops.append(_op_id(train_user))
                train_token = _token(train_user, org=fx.org_id)
                train_me = await client.get("/api/auth/me", headers=_headers(train_token))
                assert train_me.status_code == 200, train_me.text
                assert train_me.json()["training_restricted"] is True
                blocked_train = await client.get("/api/leads", headers=_headers(train_token))
                assert blocked_train.status_code == 403
                assert blocked_train.json()["detail"]["type"].endswith("/training-required")
        finally:
            if extra_ops:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE operator_id = ANY($1)", extra_ops
                )
                await conn.execute("DELETE FROM operators WHERE id = ANY($1)", extra_ops)
            if demo_org_created:
                await conn.execute("DELETE FROM organizations WHERE id = $1", DEMO_ORG_ID)
            if default_org_created:
                await conn.execute("DELETE FROM organizations WHERE id = $1", DEFAULT_ORG_ID)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_shared_suppression_enforcement_audited_revoke_and_global_fail_closed():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        admin_user = f"commadmin-{fx.tag}"
        other_user = f"commother-{fx.tag}"
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        try:
            await _add_operator(conn, fx, admin_user, org_id=fx.org_id, role="admin")
            await _add_operator(conn, fx, other_user, org_id=fx.org2_id, role="admin")
            extra_ops = [_op_id(admin_user), _op_id(other_user)]

            app = _make_app(_ConnPool(conn))
            admin_token = _token(admin_user, org=fx.org_id, role="admin")
            other_token = _token(other_user, org=fx.org2_id, role="admin")

            now = _now()
            sup_org1 = f"sup-o1-{fx.tag}"
            sup_org2 = f"sup-o2-{fx.tag}"
            sup_global = f"sup-g-{fx.tag}"
            for sid, org_id, address in (
                (sup_org1, fx.org_id, f"o1-{fx.tag}@example.com"),
                (sup_org2, fx.org2_id, f"o2-{fx.tag}@example.com"),
                (sup_global, None, f"global-enforced-{fx.tag}@example.com"),
            ):
                suppression_ids.append(sid)
                await conn.execute(
                    """
                    INSERT INTO communication_suppressions (
                        id, organization_id, organization_scope, channel, scope,
                        address_key, reason, source, created_at
                    ) VALUES ($1,$2,'',$3,'marketing',$4,'opt_out','test',$5)
                    """,
                    sid, org_id,
                    "all" if org_id is None else "email",
                    address, now,
                )
                if org_id is None:
                    await conn.execute(
                        "UPDATE communication_suppressions SET channel = 'all' WHERE id = $1",
                        sid,
                    )

            async with _client(app) as client:
                # Shared/global visibility intact for normal org.
                listed = await client.get(
                    "/api/communications/suppressions", headers=_headers(admin_token)
                )
                assert listed.status_code == 200, listed.text
                ids = {row["id"] for row in listed.json()["items"]}
                assert sup_org1 in ids and sup_global in ids and sup_org2 not in ids

                # Cross-org mutation denied with no DB change.
                cross = await client.post(
                    f"/api/communications/suppressions/{sup_org2}/revoke",
                    headers=_headers(admin_token),
                )
                assert cross.status_code == 404, cross.text
                row = dict(await conn.fetchrow(
                    "SELECT revoked_at FROM communication_suppressions WHERE id = $1", sup_org2
                ))
                assert row["revoked_at"] is None

                # Global revocation fails closed (no implicit platform bypass)
                # and the shared suppression remains active/enforced.
                blocked_global = await client.post(
                    f"/api/communications/suppressions/{sup_global}/revoke",
                    headers=_headers(admin_token),
                )
                assert blocked_global.status_code == 403, blocked_global.text
                row = dict(await conn.fetchrow(
                    "SELECT revoked_at FROM communication_suppressions WHERE id = $1", sup_global
                ))
                assert row["revoked_at"] is None

                eligibility = CommunicationEligibilityService(conn)
                result = await eligibility.evaluate(
                    channel="email",
                    purpose="promotional",
                    organization_id=fx.org2_id,
                    email=f"global-enforced-{fx.tag}@example.com",
                )
                assert result.eligible is False
                assert result.reason == "suppressed"

                # Own-org revocation succeeds and is audited on the row.
                revoked = await client.post(
                    f"/api/communications/suppressions/{sup_org1}/revoke",
                    headers=_headers(admin_token),
                )
                assert revoked.status_code == 200, revoked.text
                assert revoked.json()["revoked"] is True
                row = dict(await conn.fetchrow(
                    "SELECT revoked_at, revoked_by FROM communication_suppressions WHERE id = $1",
                    sup_org1,
                ))
                assert row["revoked_at"] is not None
                assert row["revoked_by"] == admin_user

                # Internal/global trusted scope still sees only global records
                # (shared visibility, not unrestricted user access).
                svc = CommunicationService(conn)
                global_rows = await svc.list_suppressions(None)
                global_ids = {r["id"] for r in global_rows}
                assert sup_global in global_ids
                assert sup_org1 not in global_ids and sup_org2 not in global_ids
                org_rows = await svc.list_suppressions(fx.org_id)
                assert sup_org1 not in {r["id"] for r in org_rows}  # revoked hidden
                assert sup_global in {r["id"] for r in org_rows}

                # Direct service authorization is also fail closed.
                with pytest.raises(CommunicationGovernanceError) as exc:
                    await svc.revoke_suppression({"organization_id": None}, sup_global)
                assert exc.value.status_code == 403
        finally:
            if suppression_ids:
                await conn.execute(
                    "DELETE FROM communication_suppressions WHERE id = ANY($1)",
                    suppression_ids,
                )
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1)", extra_ops)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_api_key_machine_identity_and_internal_system_scope():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        key_ids: list[str] = []
        try:
            ingest_user = f"ingest-{fx.tag}"
            await _add_operator(conn, fx, ingest_user, org_id=fx.org_id, role="admin")
            extra_ops = [_op_id(ingest_user)]
            svc = ApiKeysService(conn)
            created = await svc.create_key(_op_id(ingest_user), "phase5f test")
            key_ids.append(created["id"])

            identity = await svc.authenticate_ingest_key(created["key"])
            assert identity is not None
            assert identity["organization_id"] == fx.org_id

            # Live org invalidation fails the machine identity closed.
            await conn.execute(
                "UPDATE operators SET organization_id = NULL WHERE id = $1",
                _op_id(ingest_user),
            )
            assert await svc.authenticate_ingest_key(created["key"]) is None
            await conn.execute(
                "UPDATE operators SET organization_id = $1 WHERE id = $2",
                fx.org_id, _op_id(ingest_user),
            )
            await conn.execute(
                "UPDATE organizations SET is_approved = 0 WHERE id = $1", fx.org_id
            )
            try:
                assert await svc.authenticate_ingest_key(created["key"]) is None
            finally:
                await conn.execute(
                    "UPDATE organizations SET is_approved = 1 WHERE id = $1", fx.org_id
                )
            assert await svc.authenticate_ingest_key(created["key"]) is not None

            # Trusted internal/service callers with explicit org scope work,
            # while the same missing-org call through a user-facing service
            # fails closed instead of widening.
            admin_svc = AdminService(conn)
            employees = await admin_svc.list_employees(fx.org_id)
            assert any(row["id"] == fx.operator_ids["admin"] for row in employees)
            with pytest.raises(OrganizationScopeError):
                await admin_svc.list_employees(None)
            with pytest.raises(OrganizationScopeError):
                await admin_svc.list_audit_log(None)
            with pytest.raises(OrganizationScopeError):
                await admin_svc.get_deactivation_impact(fx.operator_ids["rep-a"], None)

            # Trusted scheduled-report global defaults path (organization_id
            # None = platform-wide default subscriptions) still works for
            # internal callers while user-facing org-less admin is denied.
            report_svc = ReportsService(conn)
            global_subs = await report_svc.get_subscriptions(None)
            assert isinstance(global_subs, list)
        finally:
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1)", key_ids
                )
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1)", extra_ops)
            await fx.cleanup()
            await conn.close()

    _run(run())
