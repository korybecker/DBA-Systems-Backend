"""
backend/test_phase5f_global_governance_db.py

Real-PostgreSQL / ASGI regressions for Phase 5F.1B.3:
- Default-denied owner/global authority and owner provisioning procedure.
- Ordinary-admin self-escalation / indirect escalation denial.
- Owner grant/revoke lifecycle, delegate non-delegation, live revocation,
  concurrent grant/revoke races, ineligible targets.
- Protected suppression policy across org/global paths, generic consent
  bypass denial, legitimate resubscription preservation and enforcement.
- Cross-organization, demo/training/unapproved/inactive/deleted isolation.
- Atomic audit persistence, append-only trigger and history preservation.
- Fresh migration and 120 -> head upgrade compatibility (including 121 -> 122).
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import quote, urlparse, urlunparse

import asyncpg
import bcrypt
import httpx
import pytest
from fastapi import FastAPI

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")

from admin.router import router as admin_router
from auth.router import router as auth_router
from auth.service import AuthService
from communications.eligibility import CommunicationEligibilityService
from communications.router import router as communications_router
from communications.service import CommunicationService
from core.demo import DEMO_ORG_ID
from governance.authority import (
    deprovision_system_owner,
    provision_system_owner,
    resolve_actor_global_authority,
)
from governance.errors import GovernanceError, ProvisioningError
from governance.router import router as governance_router
from governance.service import GovernanceService
from marketing.router import router as marketing_router
from marketing.service import (
    MarketingService,
    build_unsubscribe_token,
)
from test_phase2_communication_db import Fixture, _connect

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

    async def executemany(self, query, args):
        for params in args:
            await self.conn.execute(query, *params)


def _make_app(db_pool) -> FastAPI:
    app = FastAPI()
    app.state.db = db_pool
    app.include_router(auth_router)
    app.include_router(admin_router)
    app.include_router(communications_router)
    app.include_router(governance_router)
    app.include_router(marketing_router)
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


def _headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _op_id(username: str) -> str:
    return f"p5fg-{username}"


async def _add_op(
    conn,
    username: str,
    org_id: Optional[str],
    *,
    role: str = "employee",
    training_required: int = 0,
    is_active: int = 1,
    deleted_at: Optional[str] = None,
    op_id_override: Optional[str] = None,
) -> str:
    op_id = op_id_override or _op_id(username)
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            training_required, deleted_at
        ) VALUES ($1,$2,$3,$4,'Test','User',$5,$6,$7,1,1,1,0,$8,$9)
        """,
        op_id, username, PASSWORD_HASH, _now(), role, org_id,
        is_active, training_required, deleted_at,
    )
    return op_id


def _token(username: str, op_id: str, org_id: str, role: str = "employee") -> str:
    return AuthService.create_access_token(
        subject=username,
        extra_claims={"role": role, "org": org_id, "oid": op_id},
    )


def _actor(op_id: str, username: str, org_id: str, role: str = "employee") -> dict:
    return {
        "operator_id": op_id,
        "id": op_id,
        "username": username,
        "organization_id": org_id,
        "role": role,
        "is_training_context": False,
        "is_demo": False,
    }


async def _insert_suppression(
    conn,
    suppression_id: str,
    organization_id: Optional[str],
    address: str,
    *,
    source: str,
    reason: str,
    channel: str = "email",
    scope: str = "all",
) -> None:
    await conn.execute(
        """
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        """,
        suppression_id,
        organization_id,
        organization_id or "",
        channel,
        scope,
        address.strip().lower(),
        reason,
        source,
        _now(),
    )


async def _cleanup(
    conn,
    *,
    operator_ids: list[str],
    suppression_ids: list[str],
    emails: Optional[list[str]] = None,
    fixture: Optional[Fixture] = None,
    extra_org_ids: Optional[list[str]] = None,
) -> None:
    emails = [e.strip().lower() for e in (emails or [])]
    await conn.execute(
        "DELETE FROM global_suppression_grants "
        "WHERE delegate_operator_id = ANY($1) OR granted_by_operator_id = ANY($1) "
        "OR revoked_by_operator_id = ANY($1)",
        operator_ids,
    )
    await conn.execute(
        "DELETE FROM system_owner_designations WHERE operator_id = ANY($1)",
        operator_ids,
    )
    if suppression_ids or emails:
        await conn.execute(
            "DELETE FROM communication_suppressions "
            "WHERE id = ANY($1) OR address_key = ANY($2)",
            suppression_ids, emails,
        )
        await conn.execute(
            "DELETE FROM communication_consents "
            "WHERE address_key = ANY($1)",
            emails,
        )
        await conn.execute(
            "DELETE FROM email_unsubscribes WHERE email = ANY($1)", emails
        )
    await conn.execute(
        "ALTER TABLE governance_audit_log "
        "DISABLE TRIGGER trg_governance_audit_log_append_only"
    )
    try:
        await conn.execute(
            "DELETE FROM governance_audit_log "
            "WHERE actor_operator_id = ANY($1) OR target_operator_id = ANY($1) "
            "OR target_id = ANY($2)",
            operator_ids, operator_ids + suppression_ids,
        )
    finally:
        await conn.execute(
            "ALTER TABLE governance_audit_log "
            "ENABLE TRIGGER trg_governance_audit_log_append_only"
        )
    if operator_ids:
        await conn.execute("DELETE FROM operators WHERE id = ANY($1)", operator_ids)
    if extra_org_ids:
        await conn.execute("DELETE FROM organizations WHERE id = ANY($1)", extra_org_ids)
    if fixture is not None:
        await fixture.cleanup()


def test_default_denied_owner_provisioning_and_global_revocation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        emails: list[str] = []
        try:
            admin_user = f"gov-admin-{fx.tag}"
            owner_user = f"gov-owner-{fx.tag}"
            owner2_user = f"gov-owner2-{fx.tag}"
            admin_id = await _add_op(conn, admin_user, fx.org_id, role="admin")
            owner_id = await _add_op(conn, owner_user, fx.org_id, role="employee")
            owner2_id = await _add_op(conn, owner2_user, fx.org_id, role="employee")
            extra_ops.extend([admin_id, owner_id, owner2_id])
            admin_token = _token(admin_user, admin_id, fx.org_id, "admin")
            owner_token = _token(owner_user, owner_id, fx.org_id)
            owner2_token = _token(owner2_user, owner2_id, fx.org_id)

            # Default: no designated owners -> capabilities false and all
            # owner-only governance endpoints denied.
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                me = await client.get("/api/auth/me", headers=_headers(admin_token))
                assert me.status_code == 200, me.text
                assert me.json()["is_system_owner"] is False
                assert me.json()["can_manage_global_suppressions"] is False
                for method, path, payload in (
                    ("get", "/api/governance/owners", None),
                    ("get", "/api/governance/global-suppression-grants", None),
                    ("post", "/api/governance/global-suppression-grants",
                     {"delegate_operator_id": admin_id, "reason": "self"}),
                    ("get", "/api/governance/audit", None),
                ):
                    resp = await getattr(client, method)(
                        path, headers=_headers(admin_token),
                        **({"json": payload} if payload is not None else {}),
                    )
                    assert resp.status_code == 403, (path, resp.text)
                    assert resp.json()["detail"]["type"].endswith("/forbidden")

                raw_address = f"owner-global-{fx.tag}@example.com"
                emails.append(raw_address)
                sid = f"sup-g-{fx.tag}"
                suppression_ids.append(sid)
                await _insert_suppression(
                    conn, sid, None, raw_address,
                    source="admin_manual", reason="administrative cleanup",
                )
                blocked = await client.post(
                    f"/api/communications/suppressions/{sid}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(admin_token),
                )
                assert blocked.status_code == 403, blocked.text
                assert (await conn.fetchrow(
                    "SELECT revoked_at FROM communication_suppressions WHERE id=$1", sid
                ))["revoked_at"] is None

                # Controlled out-of-band provisioning using immutable operator id.
                designated = await provision_system_owner(
                    conn,
                    target_operator_id=owner_id,
                    actor_identity=f"procedure-{fx.tag}",
                    reason="Business owner designation",
                    evidence_reference=f"CHG-{fx.tag}",
                )
                assert designated["operator_id"] == owner_id
                second = await provision_system_owner(
                    conn,
                    target_operator_id=owner2_id,
                    actor_identity=f"procedure-{fx.tag}",
                    reason="Second business owner designation",
                    evidence_reference=f"CHG2-{fx.tag}",
                )
                assert second["operator_id"] == owner2_id
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM system_owner_designations "
                    "WHERE removed_at IS NULL AND operator_id = ANY($1)",
                    [owner_id, owner2_id],
                ) == 2
                audit_designation = await conn.fetchrow(
                    "SELECT action, actor_identity, target_operator_id, target_identity, "
                    "reason, previous_state, new_state, evidence "
                    "FROM governance_audit_log "
                    "WHERE action='system_owner.designated' AND target_id=$1",
                    owner_id,
                )
                assert audit_designation["actor_identity"] == f"procedure-{fx.tag}"
                assert audit_designation["target_operator_id"] == owner_id
                assert audit_designation["target_identity"] == owner_user
                assert audit_designation["reason"] == "Business owner designation"
                assert json.loads(audit_designation["evidence"])["evidence_reference"] == f"CHG-{fx.tag}"
                assert json.loads(audit_designation["new_state"])["active"] is True

                owner_me = await client.get("/api/auth/me", headers=_headers(owner_token))
                assert owner_me.status_code == 200, owner_me.text
                assert owner_me.json()["is_system_owner"] is True
                assert owner_me.json()["can_manage_global_suppressions"] is True
                # Owner authority is independent of the administrator role.
                team_resp = await client.get(
                    "/api/admin/team", headers=_headers(owner_token)
                )
                assert team_resp.status_code == 403
                owner2_me = await client.get("/api/auth/me", headers=_headers(owner2_token))
                assert owner2_me.json()["is_system_owner"] is True

                owners_resp = await client.get(
                    "/api/governance/owners", headers=_headers(owner_token)
                )
                assert owners_resp.status_code == 200, owners_resp.text
                assert {o["operator_id"] for o in owners_resp.json()["items"]} >= {
                    owner_id, owner2_id,
                }

                # Explicit global revocation requires scope='global' and an
                # eligible owner/delegate; then succeeds atomically with audit.
                missing_scope = await client.post(
                    f"/api/communications/suppressions/{sid}/revoke",
                    json={"reason": "administrative cleanup"},
                    headers=_headers(owner_token),
                )
                assert missing_scope.status_code == 403, missing_scope.text
                revoked = await client.post(
                    f"/api/communications/suppressions/{sid}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(owner_token),
                )
                assert revoked.status_code == 200, revoked.text
                assert revoked.json()["revoked"] is True
                row = dict(await conn.fetchrow(
                    "SELECT revoked_at, revoked_by FROM communication_suppressions WHERE id=$1",
                    sid,
                ))
                assert row["revoked_at"] is not None
                assert row["revoked_by"] == owner_user
                audit_row = await conn.fetchrow(
                    "SELECT action, actor_operator_id, actor_identity, target_id, "
                    "organization_id, previous_state, new_state, evidence "
                    "FROM governance_audit_log WHERE action='suppression.revoked' "
                    "AND target_id=$1",
                    sid,
                )
                assert audit_row["actor_operator_id"] == owner_id
                assert audit_row["actor_identity"] == owner_user
                assert audit_row["organization_id"] is None
                evidence = json.loads(audit_row["evidence"])
                assert evidence["suppression_scope"] == "global"
                assert evidence["provenance_classification"] == "administrative_manual"
                assert evidence["actor_authority"] == "owner"
                assert evidence["masked_address"] != raw_address
                assert raw_address not in json.dumps(json.loads(audit_row["evidence"]))
                assert json.loads(audit_row["previous_state"])["revoked"] is False
                assert json.loads(audit_row["new_state"])["revoked"] is True
                # Historical suppression record is preserved, not deleted.
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM communication_suppressions WHERE id=$1", sid
                ) == 1

                audit_list = await client.get(
                    "/api/governance/audit", headers=_headers(owner_token)
                )
                assert audit_list.status_code == 200, audit_list.text
                actions = {item["action"] for item in audit_list.json()["items"]}
                assert {"system_owner.designated", "suppression.revoked"} <= actions
                assert raw_address not in audit_list.text

                # Owner designation removal via controlled procedure is audited
                # and takes effect immediately for that owner only.
                removed = await deprovision_system_owner(
                    conn,
                    target_operator_id=owner_id,
                    actor_identity=f"procedure-{fx.tag}",
                    reason="Ownership ended",
                    evidence_reference=f"CHG-END-{fx.tag}",
                )
                assert removed["removed_at"] is not None
                assert await conn.fetchrow(
                    "SELECT id FROM governance_audit_log "
                    "WHERE action='system_owner.removed' AND target_id=$1",
                    owner_id,
                ) is not None
                owner_me_after = await client.get(
                    "/api/auth/me", headers=_headers(owner_token)
                )
                # Token still authenticates but capability is live-derived false.
                assert owner_me_after.json()["is_system_owner"] is False
                denied = await client.get(
                    "/api/governance/owners", headers=_headers(owner_token)
                )
                assert denied.status_code == 403
                owner2_still = await client.get(
                    "/api/governance/owners", headers=_headers(owner2_token)
                )
                assert owner2_still.status_code == 200
                # Duplicate active designation and ineligible target fail closed.
                with pytest.raises(ProvisioningError):
                    await provision_system_owner(
                        conn, target_operator_id=owner2_id,
                        actor_identity="proc", reason="duplicate",
                    )
                with pytest.raises(ProvisioningError):
                    await provision_system_owner(
                        conn, target_operator_id=admin_user,
                        actor_identity="proc", reason="username is not immutable id",
                    )
        finally:
            await _cleanup(
                conn,
                operator_ids=extra_ops,
                suppression_ids=suppression_ids,
                emails=emails,
                fixture=fx,
            )
            await conn.close()

    _run(run())


def test_admin_escalation_denied_and_identity_reactivation_safety():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        extra_orgs: list[str] = []
        try:
            admin_user = f"esc-admin-{fx.tag}"
            owner_user = f"esc-owner-{fx.tag}"
            marker_user = f"esc-marker-{fx.tag}"
            admin_id = await _add_op(conn, admin_user, fx.org_id, role="admin")
            owner_id = await _add_op(conn, owner_user, fx.org_id, role="employee")
            marker_id = await _add_op(conn, marker_user, fx.org_id, role="employee")
            extra_ops.extend([admin_id, owner_id, marker_id])
            admin_token = _token(admin_user, admin_id, fx.org_id, "admin")
            owner_token = _token(owner_user, owner_id, fx.org_id)
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )

            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                # Ordinary admin cannot grant authority to self or others.
                for target in (admin_id, marker_id):
                    resp = await client.post(
                        "/api/governance/global-suppression-grants",
                        json={"delegate_operator_id": target, "reason": "self escalation"},
                        headers=_headers(admin_token),
                    )
                    assert resp.status_code == 403, resp.text
                    assert resp.json()["detail"]["type"].endswith("/forbidden")
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM global_suppression_grants WHERE delegate_operator_id = ANY($1)",
                    [admin_id, marker_id],
                ) == 0

                # Ordinary admin creating an account via team management cannot
                # grant system-owner or delegated authority.
                created = await client.post(
                    "/api/admin/team",
                    json={
                        "first_name": "New",
                        "last_name": "User",
                        "email": f"new-{fx.tag}@example.com",
                        "password": PASSWORD,
                        "role": "admin",
                        "primary_department": "administration",
                        "prospect_dialer_access": True,
                        "agent_dialer_access": True,
                    },
                    headers=_headers(admin_token),
                )
                assert created.status_code == 201, created.text
                new_id = created.json()["id"]
                extra_ops.append(new_id)
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM system_owner_designations WHERE operator_id=$1",
                    new_id,
                ) == 0
                new_token = _token(f"new-{fx.tag}@example.com", new_id, fx.org_id, "admin")
                new_me = await client.get("/api/auth/me", headers=_headers(new_token))
                assert new_me.status_code == 200, new_me.text
                assert new_me.json()["is_system_owner"] is False
                assert new_me.json()["can_manage_global_suppressions"] is False

                # Deactivation immediately fails closed for owner authority.
                deactivated = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                assert deactivated.status_code == 200, deactivated.text
                assert await resolve_actor_global_authority(
                    conn, _actor(owner_id, owner_user, fx.org_id)
                ) is None
                reactivated = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": True},
                    headers=_headers(admin_token),
                )
                assert reactivated.status_code == 200, reactivated.text

                # After formal removal, reactivation cannot restore authority.
                await deprovision_system_owner(
                    conn, target_operator_id=owner_id,
                    actor_identity=f"proc-{fx.tag}", reason="removed",
                )
                await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": True},
                    headers=_headers(admin_token),
                )
                me_after = await client.get("/api/auth/me", headers=_headers(owner_token))
                assert me_after.json()["is_system_owner"] is False
                assert (await client.get(
                    "/api/governance/owners", headers=_headers(owner_token)
                )).status_code == 403

                # Identity change does not transfer authority: authority is bound
                # to immutable operator id, not username/snapshot.
                await provision_system_owner(
                    conn, target_operator_id=owner_id,
                    actor_identity=f"proc-{fx.tag}", reason="re-designated",
                )
                old_username = owner_user
                renamed = f"esc-renamed-{fx.tag}"
                await conn.execute(
                    "UPDATE operators SET username=$1 WHERE id=$2", renamed, owner_id
                )
                impostor_id = await _add_op(
                    conn, old_username, fx.org_id, role="admin",
                    op_id_override=f"p5fg-impostor-{fx.tag}",
                )
                extra_ops.append(impostor_id)
                impostor_token = _token(old_username, impostor_id, fx.org_id, "admin")
                impostor_me = await client.get(
                    "/api/auth/me", headers=_headers(impostor_token)
                )
                assert impostor_me.json()["is_system_owner"] is False
                assert (await client.get(
                    "/api/governance/owners", headers=_headers(impostor_token)
                )).status_code == 403
                owner_renamed_token = _token(renamed, owner_id, fx.org_id)
                owner_me = await client.get(
                    "/api/auth/me", headers=_headers(owner_renamed_token)
                )
                assert owner_me.json()["is_system_owner"] is True
                # Audit/list preserves historical identity snapshot.
                owners_resp = await client.get(
                    "/api/governance/owners", headers=_headers(owner_renamed_token)
                )
                active = [
                    o for o in owners_resp.json()["items"] if o["active"]
                ]
                assert active[0]["operator_id"] == owner_id
                assert active[0]["operator_identity"] == old_username
        finally:
            await _cleanup(
                conn, operator_ids=extra_ops, suppression_ids=[],
                fixture=fx, extra_org_ids=extra_orgs,
            )
            await conn.close()

    _run(run())


def test_delegation_lifecycle_live_revocation_and_concurrency():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        connectors = [conn]
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        emails: list[str] = []
        try:
            owner_user = f"del-owner-{fx.tag}"
            owner2_user = f"del-owner2-{fx.tag}"
            delegate_user = f"del-delegate-{fx.tag}"
            delegate2_user = f"del-delegate2-{fx.tag}"
            owner_id = await _add_op(conn, owner_user, fx.org_id)
            owner2_id = await _add_op(conn, owner2_user, fx.org_id)
            delegate_id = await _add_op(conn, delegate_user, fx.org_id)
            delegate2_id = await _add_op(conn, delegate2_user, fx.org_id)
            extra_ops.extend([owner_id, owner2_id, delegate_id, delegate2_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner1",
            )
            await provision_system_owner(
                conn, target_operator_id=owner2_id,
                actor_identity=f"proc-{fx.tag}", reason="owner2",
            )
            owner_actor = _actor(owner_id, owner_user, fx.org_id)
            delegate_actor = _actor(delegate_id, delegate_user, fx.org_id)
            owner_token = _token(owner_user, owner_id, fx.org_id)
            delegate_token = _token(delegate_user, delegate_id, fx.org_id)

            svc = GovernanceService(conn)
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                # Self-grant rejected; delegate cannot grant themselves/others.
                self_grant = await client.post(
                    "/api/governance/global-suppression-grants",
                    json={"delegate_operator_id": owner_id, "reason": "self"},
                    headers=_headers(owner_token),
                )
                assert self_grant.status_code == 422, self_grant.text
                grant = await client.post(
                    "/api/governance/global-suppression-grants",
                    json={"delegate_operator_id": delegate_id, "reason": "approved delegate"},
                    headers=_headers(owner_token),
                )
                assert grant.status_code == 201, grant.text
                grant_id = grant.json()["id"]
                assert grant.json()["active"] is True

                duplicate = await client.post(
                    "/api/governance/global-suppression-grants",
                    json={"delegate_operator_id": delegate_id, "reason": "duplicate"},
                    headers=_headers(owner_token),
                )
                assert duplicate.status_code == 409, duplicate.text
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM global_suppression_grants "
                    "WHERE delegate_operator_id=$1 AND revoked_at IS NULL",
                    delegate_id,
                ) == 1

                delegate_me = await client.get(
                    "/api/auth/me", headers=_headers(delegate_token)
                )
                assert delegate_me.json()["is_system_owner"] is False
                assert delegate_me.json()["can_manage_global_suppressions"] is True
                # Delegates have only global suppression authority, never the
                # owner-only governance APIs.
                for method, path, payload in (
                    ("get", "/api/governance/owners", None),
                    ("get", "/api/governance/global-suppression-grants", None),
                    ("post", "/api/governance/global-suppression-grants",
                     {"delegate_operator_id": delegate2_id, "reason": "nope"}),
                    ("post", f"/api/governance/global-suppression-grants/{grant_id}/revoke",
                     {"reason": "nope"}),
                    ("get", "/api/governance/audit", None),
                ):
                    resp = await getattr(client, method)(
                        path, headers=_headers(delegate_token),
                        **({"json": payload} if payload is not None else {}),
                    )
                    assert resp.status_code == 403, (path, resp.text)
                with pytest.raises(GovernanceError) as exc:
                    await svc.grant_delegated_authority(
                        delegate_actor, delegate_operator_id=delegate2_id,
                        reason="delegate cannot delegate",
                    )
                assert exc.value.status_code == 403

                # Delegate can revoke an eligible global suppression; audit
                # records delegate authority and grant id.
                raw_address = f"delegate-global-{fx.tag}@example.com"
                emails.append(raw_address)
                sid = f"sup-del-{fx.tag}"
                suppression_ids.append(sid)
                await _insert_suppression(
                    conn, sid, None, raw_address,
                    source="admin_manual", reason="administrative cleanup",
                )
                revoked = await client.post(
                    f"/api/communications/suppressions/{sid}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(delegate_token),
                )
                assert revoked.status_code == 200, revoked.text
                audit_evidence = await conn.fetchval(
                    "SELECT evidence FROM governance_audit_log "
                    "WHERE action='suppression.revoked' AND target_id=$1", sid
                )
                ev = json.loads(audit_evidence)
                assert ev["actor_authority"] == "delegate"
                assert ev["grant_id"] == grant_id

                # Live revocation takes effect immediately and is audited once.
                revoke = await client.post(
                    f"/api/governance/global-suppression-grants/{grant_id}/revoke",
                    json={"reason": "no longer needed"},
                    headers=_headers(owner_token),
                )
                assert revoke.status_code == 200, revoke.text
                assert revoke.json()["active"] is False
                assert revoke.json()["revoked_by_operator_id"] == owner_id
                delegate_me_after = await client.get(
                    "/api/auth/me", headers=_headers(delegate_token)
                )
                assert delegate_me_after.json()["can_manage_global_suppressions"] is False
                sid2 = f"sup-del2-{fx.tag}"
                suppression_ids.append(sid2)
                raw2 = f"delegate-global2-{fx.tag}@example.com"
                emails.append(raw2)
                await _insert_suppression(
                    conn, sid2, None, raw2,
                    source="admin_manual", reason="administrative cleanup",
                )
                denied = await client.post(
                    f"/api/communications/suppressions/{sid2}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(delegate_token),
                )
                assert denied.status_code == 403, denied.text

                # History preserved: revoked grant remains listed with reason,
                # actor and revocation data; re-grant inserts a new row.
                grants_list = await client.get(
                    "/api/governance/global-suppression-grants?active_only=false",
                    headers=_headers(owner_token),
                )
                assert grants_list.status_code == 200, grants_list.text
                history = [
                    g for g in grants_list.json()["items"]
                    if g["delegate_operator_id"] == delegate_id
                ]
                assert len(history) == 1
                assert history[0]["active"] is False
                assert history[0]["granted_by_operator_id"] == owner_id
                assert history[0]["revocation_reason"] == "no longer needed"

                regrant = await client.post(
                    "/api/governance/global-suppression-grants",
                    json={"delegate_operator_id": delegate_id, "reason": "re-approved"},
                    headers=_headers(owner_token),
                )
                assert regrant.status_code == 201, regrant.text
                assert regrant.json()["id"] != grant_id
                regrant_id = regrant.json()["id"]

                # Granting owner removal makes their delegations ineffective
                # even while the grant row remains active.
                grant2 = await client.post(
                    "/api/governance/global-suppression-grants",
                    json={"delegate_operator_id": delegate2_id, "reason": "by owner2"},
                    headers=_headers(_token(owner2_user, owner2_id, fx.org_id)),
                )
                assert grant2.status_code == 201, grant2.text
                await deprovision_system_owner(
                    conn, target_operator_id=owner2_id,
                    actor_identity=f"proc-{fx.tag}", reason="owner2 removed",
                )
                assert await resolve_actor_global_authority(
                    conn, _actor(delegate2_id, delegate2_user, fx.org_id)
                ) is None
                delegate2_token = _token(delegate2_user, delegate2_id, fx.org_id)
                delegate2_me = await client.get(
                    "/api/auth/me", headers=_headers(delegate2_token)
                )
                assert delegate2_me.json()["can_manage_global_suppressions"] is False
                assert (await client.post(
                    f"/api/communications/suppressions/{sid2}/revoke",
                    json={"reason": "cleanup", "scope": "global"},
                    headers=_headers(delegate2_token),
                )).status_code == 403

                # Ineligible grant targets fail closed.
                demo_org = f"demo-org-{fx.tag}"
                training_org = f"training-sandbox-test-{fx.tag}"
                await conn.execute(
                    "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
                    "VALUES ($1,'Demo',$2,1,1)",
                    demo_org, _now(),
                )
                await conn.execute(
                    "INSERT INTO organizations (id, name, created_at, is_approved) "
                    "VALUES ($1,'Training',$2,1)",
                    training_org, _now(),
                )
                ineligible = {}
                for label, org, kwargs in (
                    ("demo", demo_org, {}),
                    ("training_org", training_org, {}),
                    ("inactive", fx.org_id, {"is_active": 0}),
                    ("deleted", fx.org_id, {"deleted_at": _now()}),
                    ("training", fx.org_id, {"training_required": 1}),
                ):
                    uname = f"del-inelig-{label}-{fx.tag}"
                    oid = await _add_op(conn, uname, org, **kwargs)
                    ineligible[label] = oid
                    extra_ops.append(oid)
                for _label, oid in ineligible.items():
                    resp = await client.post(
                        "/api/governance/global-suppression-grants",
                        json={"delegate_operator_id": oid, "reason": "ineligible"},
                        headers=_headers(owner_token),
                    )
                    assert resp.status_code == 422, (_label, resp.text)

            # Concurrent grant and revoke operations serialize with one active
            # grant and a single revocation audit entry.
            conn2 = await _connect()
            conn3 = await _connect()
            connectors.extend([conn2, conn3])
            race_user = f"del-race-{fx.tag}"
            race_id = await _add_op(conn, race_user, fx.org_id)
            extra_ops.append(race_id)
            svc_a = GovernanceService(conn2)
            svc_b = GovernanceService(conn3)
            results = await asyncio.gather(
                svc_a.grant_delegated_authority(
                    owner_actor, delegate_operator_id=race_id, reason="race grant a"
                ),
                svc_b.grant_delegated_authority(
                    owner_actor, delegate_operator_id=race_id, reason="race grant b"
                ),
                return_exceptions=True,
            )
            successes = [r for r in results if isinstance(r, dict)]
            conflicts = [
                r for r in results
                if isinstance(r, GovernanceError) and r.status_code == 409
            ]
            assert len(successes) == 1
            assert len(conflicts) == 1
            race_grant_id = successes[0]["id"]
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM global_suppression_grants "
                "WHERE delegate_operator_id=$1 AND revoked_at IS NULL",
                race_id,
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM governance_audit_log "
                "WHERE action='global_suppression_grant.granted' AND target_id=$1",
                race_id,
            ) == 1

            revoke_results = await asyncio.gather(
                svc_a.revoke_delegated_authority(
                    owner_actor, grant_id=race_grant_id, reason="race revoke a"
                ),
                svc_b.revoke_delegated_authority(
                    owner_actor, grant_id=race_grant_id, reason="race revoke b"
                ),
                return_exceptions=True,
            )
            assert all(isinstance(r, dict) and r["active"] is False for r in revoke_results)
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM governance_audit_log "
                "WHERE action='global_suppression_grant.revoked' AND target_id=$1",
                race_id,
            ) == 1
        finally:
            for c in connectors:
                if c is not conn:
                    await c.close()
            await _cleanup(
                conn, operator_ids=extra_ops, suppression_ids=suppression_ids,
                emails=emails, fixture=fx,
                extra_org_ids=[f"demo-org-{fx.tag}", f"training-sandbox-test-{fx.tag}"],
            )
            await conn.close()

    _run(run())


def test_protected_policy_all_paths_resubscribe_consent_and_enforcement():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        emails: list[str] = []
        try:
            admin_user = f"prot-admin-{fx.tag}"
            owner_user = f"prot-owner-{fx.tag}"
            delegate_user = f"prot-delegate-{fx.tag}"
            admin_id = await _add_op(conn, admin_user, fx.org_id, role="admin")
            owner_id = await _add_op(conn, owner_user, fx.org_id)
            delegate_id = await _add_op(conn, delegate_user, fx.org_id)
            extra_ops.extend([admin_id, owner_id, delegate_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            await GovernanceService(conn).grant_delegated_authority(
                _actor(owner_id, owner_user, fx.org_id),
                delegate_operator_id=delegate_id,
                reason="delegate",
            )
            admin_token = _token(admin_user, admin_id, fx.org_id, "admin")
            owner_token = _token(owner_user, owner_id, fx.org_id)
            delegate_token = _token(delegate_user, delegate_id, fx.org_id)

            protected_cases = [
                ("sms_inbound", "sms_opt_out"),
                ("email_unsubscribe", "email_unsubscribe"),
                ("legacy_backfill", "do_not_contact"),
                ("manual_dnc", "do_not_contact"),
                ("phase2d_call_outcome", "do_not_contact"),
                ("email_unsubscribes_backfill", "email_unsubscribe"),
                ("sms_conversations_backfill", "sms_opt_out"),
                ("admin_manual", "recipient requested opt-out"),
                ("phone_request", "requested"),
                ("mystery_source", "cleanup"),
            ]
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                # Organization-scoped protected/ambiguous suppressions cannot be
                # revoked by an org admin, even with a reason.
                for idx, (source, reason) in enumerate(protected_cases):
                    addr = f"protected-{idx}-{fx.tag}@example.com"
                    emails.append(addr)
                    sid = f"sup-prot-{idx}-{fx.tag}"
                    suppression_ids.append(sid)
                    await _insert_suppression(
                        conn, sid, fx.org_id, addr, source=source, reason=reason
                    )
                    resp = await client.post(
                        f"/api/communications/suppressions/{sid}/revoke",
                        json={"reason": "administrative cleanup"},
                        headers=_headers(admin_token),
                    )
                    assert resp.status_code == 403, (source, reason, resp.text)
                    row = dict(await conn.fetchrow(
                        "SELECT revoked_at FROM communication_suppressions WHERE id=$1",
                        sid,
                    ))
                    assert row["revoked_at"] is None
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM governance_audit_log "
                        "WHERE action='suppression.revoked' AND target_id=$1",
                        sid,
                    ) == 0
                    # Global owner/delegate path enforces the same policy.
                    gsid = f"sup-gprot-{idx}-{fx.tag}"
                    gaddr = f"gprotected-{idx}-{fx.tag}@example.com"
                    emails.append(gaddr)
                    suppression_ids.append(gsid)
                    await _insert_suppression(
                        conn, gsid, None, gaddr, source=source, reason=reason
                    )
                    for tok in (owner_token, delegate_token):
                        gresp = await client.post(
                            f"/api/communications/suppressions/{gsid}/revoke",
                            json={"reason": "administrative cleanup", "scope": "global"},
                            headers=_headers(tok),
                        )
                        assert gresp.status_code == 403, (source, reason, gresp.text)
                    assert (await conn.fetchrow(
                        "SELECT revoked_at FROM communication_suppressions WHERE id=$1",
                        gsid,
                    ))["revoked_at"] is None

                # Admin-manual administrative restriction remains revocable in
                # org scope with audit; global admin-manual restriction remains
                # revocable by owner/delegate.
                ok_addr = f"admin-ok-{fx.tag}@example.com"
                ok_sid = f"sup-ok-{fx.tag}"
                emails.append(ok_addr)
                suppression_ids.append(ok_sid)
                await _insert_suppression(
                    conn, ok_sid, fx.org_id, ok_addr,
                    source="admin_manual", reason="administrative cleanup",
                )
                ok = await client.post(
                    f"/api/communications/suppressions/{ok_sid}/revoke",
                    json={"reason": "administrative cleanup"},
                    headers=_headers(admin_token),
                )
                assert ok.status_code == 200, ok.text

                # Missing reason rejected by validation, no mutation.
                noreason = await client.post(
                    f"/api/communications/suppressions/{ok_sid}/revoke",
                    json={"scope": "organization"},
                    headers=_headers(admin_token),
                )
                assert noreason.status_code == 422, noreason.text

                # Generic consent recording cannot bypass protected suppression.
                consent_email = f"consent-{fx.tag}@example.com"
                emails.append(consent_email)
                csid = f"sup-consent-{fx.tag}"
                suppression_ids.append(csid)
                await _insert_suppression(
                    conn, csid, fx.org_id, consent_email,
                    source="email_unsubscribe", reason="email_unsubscribe",
                )
                consent_resp = await client.post(
                    "/api/communications/consents",
                    json={
                        "channel": "email",
                        "status": "granted",
                        "email": consent_email,
                        "source": "admin_manual_consent",
                        "evidence": "admin entered grant",
                    },
                    headers=_headers(admin_token),
                )
                assert consent_resp.status_code == 201, consent_resp.text
                eligibility = CommunicationEligibilityService(conn)
                blocked_eval = await eligibility.evaluate(
                    channel="email", purpose="promotional",
                    organization_id=fx.org_id, email=consent_email,
                )
                assert blocked_eval.eligible is False
                assert blocked_eval.reason in ("suppressed", "unsubscribed")
                consent_revoke = await client.post(
                    f"/api/communications/suppressions/{csid}/revoke",
                    json={"reason": "administrative cleanup"},
                    headers=_headers(admin_token),
                )
                assert consent_revoke.status_code == 403

                # Legitimate recipient-driven marketing resubscribe workflow is
                # preserved (token-gated public endpoint), revokes opt-out and
                # records verified consent evidence; suppression enforcement is
                # active before resubscribe and lifted after.
                resub_email = f"resub-{fx.tag}@example.com"
                emails.append(resub_email)
                await MarketingService(conn).record_unsubscribe(
                    resub_email, reason="recipient_request"
                )
                before_rows = await conn.fetch(
                    "SELECT id, source, reason FROM communication_suppressions "
                    "WHERE address_key=$1 AND revoked_at IS NULL",
                    resub_email,
                )
                assert len(before_rows) == 1
                assert before_rows[0]["source"] == "email_unsubscribe"
                suppression_ids.append(before_rows[0]["id"])
                before_eval = await eligibility.evaluate(
                    channel="email", purpose="promotional",
                    organization_id=fx.org_id, email=resub_email,
                )
                assert before_eval.eligible is False
                assert before_eval.reason in ("suppressed", "unsubscribed")
                token = build_unsubscribe_token(resub_email)
                resub = await client.post(
                    f"/api/marketing/resubscribe?e={quote(resub_email)}&t={quote(token)}"
                )
                assert resub.status_code == 200, resub.text
                after_rows = await conn.fetch(
                    "SELECT revoked_at, revoked_by FROM communication_suppressions "
                    "WHERE address_key=$1 ORDER BY created_at DESC",
                    resub_email,
                )
                assert any(row["revoked_at"] is not None for row in after_rows)
                consent = await conn.fetchrow(
                    "SELECT status, source FROM communication_consents "
                    "WHERE address_key=$1 ORDER BY created_at DESC LIMIT 1",
                    resub_email,
                )
                assert consent["status"] == "granted"
                assert consent["source"] == "resubscribe_link"
                after_eval = await eligibility.evaluate(
                    channel="email", purpose="promotional",
                    organization_id=fx.org_id, email=resub_email,
                )
                assert after_eval.eligible is True
        finally:
            await _cleanup(
                conn, operator_ids=extra_ops, suppression_ids=suppression_ids,
                emails=emails, fixture=fx,
            )
            await conn.close()

    _run(run())


def test_cross_org_demo_training_isolation_and_ineligibility_fail_closed():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        emails: list[str] = []
        extra_orgs: list[str] = []
        try:
            demo_org = f"demo-iso-{fx.tag}"
            training_org = f"training-sandbox-iso-{fx.tag}"
            unapproved_org = f"pending-iso-{fx.tag}"
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
                "VALUES ($1,'Demo',$2,1,1)",
                demo_org, _now(),
            )
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) "
                "VALUES ($1,'Training',$2,1)",
                training_org, _now(),
            )
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) "
                "VALUES ($1,'Pending',$2,0)",
                unapproved_org, _now(),
            )
            extra_orgs.extend([demo_org, training_org, unapproved_org])

            org1_admin = f"iso-admin1-{fx.tag}"
            org2_admin = f"iso-admin2-{fx.tag}"
            demo_admin = f"iso-demo-{fx.tag}"
            org1_admin_id = await _add_op(conn, org1_admin, fx.org_id, role="admin")
            org2_admin_id = await _add_op(conn, org2_admin, fx.org2_id, role="admin")
            demo_admin_id = await _add_op(conn, demo_admin, demo_org, role="admin")
            extra_ops.extend([org1_admin_id, org2_admin_id, demo_admin_id])

            # Ineligible identities that hold a designation/grant row directly
            # (simulating legacy/manual pollution) still fail closed live.
            ineligible_specs = [
                ("demo", demo_org, {}),
                ("training_org", training_org, {}),
                ("unapproved", unapproved_org, {}),
                ("inactive", fx.org_id, {"is_active": 0}),
                ("deleted", fx.org_id, {"deleted_at": _now()}),
                ("training", fx.org_id, {"training_required": 1}),
            ]
            ineligible_ids: dict[str, str] = {}
            for idx, (label, org, kwargs) in enumerate(ineligible_specs):
                uname = f"iso-inelig-{label}-{fx.tag}"
                oid = await _add_op(conn, uname, org, **kwargs)
                ineligible_ids[label] = oid
                extra_ops.append(oid)
                await conn.execute(
                    "INSERT INTO system_owner_designations ("
                    "id, operator_id, operator_identity, designated_by_identity, "
                    "designated_at, reason) VALUES ($1,$2,$3,'polluted',$4,'legacy')",
                    f"des-polluted-{idx}-{fx.tag}", oid, uname, _now(),
                )
                await conn.execute(
                    "INSERT INTO global_suppression_grants ("
                    "id, delegate_operator_id, delegate_identity, "
                    "granted_by_operator_id, granted_by_identity, granted_at, reason) "
                    "VALUES ($1,$2,$3,$4,'polluted',$5,'legacy')",
                    f"grant-polluted-{idx}-{fx.tag}", oid, uname,
                    org1_admin_id, _now(),
                )
                assert await resolve_actor_global_authority(
                    conn, _actor(oid, uname, org)
                ) is None, label

            # Real owner for demo/training/cross-org checks.
            owner_user = f"iso-owner-{fx.tag}"
            owner_id = await _add_op(conn, owner_user, fx.org_id)
            extra_ops.append(owner_id)
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            owner_token = _token(owner_user, owner_id, fx.org_id)
            org1_token = _token(org1_admin, org1_admin_id, fx.org_id, "admin")
            org2_token = _token(org2_admin, org2_admin_id, fx.org2_id, "admin")
            demo_token = _token(demo_admin, demo_admin_id, demo_org, "admin")

            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                # Demo capability false and governance endpoints denied.
                demo_me = await client.get("/api/auth/me", headers=_headers(demo_token))
                assert demo_me.status_code == 200, demo_me.text
                assert demo_me.json()["is_demo"] is True
                assert demo_me.json()["is_system_owner"] is False
                assert demo_me.json()["can_manage_global_suppressions"] is False
                assert (await client.get(
                    "/api/governance/owners", headers=_headers(demo_token)
                )).status_code == 403

                # Cross-org: org1 admin cannot view/revoke org2 suppression.
                org2_addr = f"iso-org2-{fx.tag}@example.com"
                org2_sid = f"sup-iso-org2-{fx.tag}"
                emails.append(org2_addr)
                suppression_ids.append(org2_sid)
                await _insert_suppression(
                    conn, org2_sid, fx.org2_id, org2_addr,
                    source="admin_manual", reason="administrative cleanup",
                )
                assert (await client.post(
                    f"/api/communications/suppressions/{org2_sid}/revoke",
                    json={"reason": "cleanup"},
                    headers=_headers(org1_token),
                )).status_code == 404
                assert (await client.post(
                    f"/api/communications/suppressions/{org2_sid}/revoke",
                    json={"reason": "cleanup", "scope": "global"},
                    headers=_headers(owner_token),
                )).status_code == 422
                assert (await client.post(
                    f"/api/communications/suppressions/{org2_sid}/revoke",
                    json={"reason": "cleanup"},
                    headers=_headers(owner_token),
                )).status_code == 403

                # Demo and training admins cannot revoke global suppressions.
                global_addr = f"iso-global-{fx.tag}@example.com"
                global_sid = f"sup-iso-global-{fx.tag}"
                emails.append(global_addr)
                suppression_ids.append(global_sid)
                await _insert_suppression(
                    conn, global_sid, None, global_addr,
                    source="admin_manual", reason="administrative cleanup",
                )
                for tok in (demo_token, org2_token):
                    resp = await client.post(
                        f"/api/communications/suppressions/{global_sid}/revoke",
                        json={"reason": "cleanup", "scope": "global"},
                        headers=_headers(tok),
                    )
                    assert resp.status_code == 403, resp.text

                # Global owner revocation is allowed (cross-org global scope).
                ok = await client.post(
                    f"/api/communications/suppressions/{global_sid}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(owner_token),
                )
                assert ok.status_code == 200, ok.text
        finally:
            await _cleanup(
                conn, operator_ids=extra_ops, suppression_ids=suppression_ids,
                emails=emails, fixture=fx, extra_org_ids=extra_orgs,
            )
            await conn.close()

    _run(run())


def test_atomic_audit_append_only_and_history_preservation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        suppression_ids: list[str] = []
        emails: list[str] = []
        try:
            owner_user = f"atomic-owner-{fx.tag}"
            other_user = f"atomic-other-{fx.tag}"
            owner_id = await _add_op(conn, owner_user, fx.org_id)
            other_id = await _add_op(conn, other_user, fx.org_id)
            extra_ops.extend([owner_id, other_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            owner_actor = _actor(owner_id, owner_user, fx.org_id)
            owner_token = _token(owner_user, owner_id, fx.org_id)

            await GovernanceService(conn).grant_delegated_authority(
                owner_actor, delegate_operator_id=other_id, reason="delegate"
            )

            raw_addr = f"atomic-{fx.tag}@example.com"
            emails.append(raw_addr)
            sid = f"sup-atomic-{fx.tag}"
            suppression_ids.append(sid)
            await _insert_suppression(
                conn, sid, None, raw_addr,
                source="admin_manual", reason="administrative cleanup",
            )

            # Simulate an audit insertion failure: suppression revoke must roll
            # back atomically and leave no partial audit state.
            await conn.execute(
                """
                CREATE OR REPLACE FUNCTION test_fail_audit_insert()
                RETURNS trigger AS $$
                BEGIN
                    IF NEW.target_id = '""" + sid + """' THEN
                        RAISE EXCEPTION 'simulated governance audit failure';
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """
            )
            await conn.execute(
                "CREATE TRIGGER trg_test_fail_audit_insert "
                "BEFORE INSERT ON governance_audit_log "
                "FOR EACH ROW EXECUTE FUNCTION test_fail_audit_insert()"
            )
            try:
                with pytest.raises(Exception):
                    await CommunicationService(conn).revoke_suppression(
                        owner_actor, sid,
                        reason="administrative cleanup", scope="global",
                    )
                row = dict(await conn.fetchrow(
                    "SELECT revoked_at FROM communication_suppressions WHERE id=$1", sid
                ))
                assert row["revoked_at"] is None
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM governance_audit_log WHERE target_id=$1", sid
                ) == 0
            finally:
                await conn.execute(
                    "DROP TRIGGER IF EXISTS trg_test_fail_audit_insert ON governance_audit_log"
                )
                await conn.execute(
                    "DROP FUNCTION IF EXISTS test_fail_audit_insert()"
                )

            # Successful revoke produces suppression update + audit row together.
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                ok = await client.post(
                    f"/api/communications/suppressions/{sid}/revoke",
                    json={"reason": "administrative cleanup", "scope": "global"},
                    headers=_headers(owner_token),
                )
                assert ok.status_code == 200, ok.text
                supp = dict(await conn.fetchrow(
                    "SELECT revoked_at, revoked_by, source, reason "
                    "FROM communication_suppressions WHERE id=$1", sid
                ))
                assert supp["revoked_at"] is not None
                assert supp["revoked_by"] == owner_user
                assert supp["source"] == "admin_manual"
                audit = dict(await conn.fetchrow(
                    "SELECT id, actor_identity, target_id, reason, previous_state, "
                    "new_state, evidence, created_at FROM governance_audit_log "
                    "WHERE target_id=$1 AND action='suppression.revoked'", sid
                ))
                assert audit["actor_identity"] == owner_user
                assert audit["created_at"]
                assert json.loads(audit["previous_state"])["revoked"] is False
                assert json.loads(audit["new_state"])["revoked"] is True
                assert json.loads(audit["evidence"])["suppression_id"] == sid

            # Append-only storage rejects UPDATE and DELETE at the database.
            with pytest.raises(asyncpg.PostgresError):
                await conn.execute(
                    "UPDATE governance_audit_log SET reason='tampered' WHERE id=$1",
                    audit["id"],
                )
            with pytest.raises(asyncpg.PostgresError):
                await conn.execute(
                    "DELETE FROM governance_audit_log WHERE id=$1", audit["id"]
                )
            preserved = await conn.fetchrow(
                "SELECT reason FROM governance_audit_log WHERE id=$1", audit["id"]
            )
            assert preserved["reason"] == "administrative cleanup"
            # Historical suppression record still exists after revocation.
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_suppressions WHERE id=$1", sid
            ) == 1

            # Historical identity snapshots remain after account identity changes.
            await conn.execute(
                "UPDATE operators SET username=$1 WHERE id=$2",
                f"atomic-owner-renamed-{fx.tag}", owner_id,
            )
            old_audit = await conn.fetchrow(
                "SELECT actor_identity, target_identity FROM governance_audit_log "
                "WHERE target_id=$1 AND action='suppression.revoked'", sid
            )
            assert old_audit["actor_identity"] == owner_user
            owners = await GovernanceService(conn).list_owners(owner_actor)
            active_owner = [
                o for o in owners["items"]
                if o["operator_id"] == owner_id and o["active"]
            ][0]
            assert active_owner["operator_identity"] == owner_user
        finally:
            await _cleanup(
                conn, operator_ids=extra_ops, suppression_ids=suppression_ids,
                emails=emails, fixture=fx,
            )
            await conn.close()

    _run(run())


def test_migration_122_121_to_122_upgrade_preserves_historical_suppressions():
    async def run():
        base_dsn = os.environ["DATABASE_URL"]
        if not base_dsn:
            pytest.skip("DATABASE_URL not configured")
        tag = uuid.uuid4().hex[:10]
        upgrade_db = f"testdb_up121_{tag}"
        admin = await asyncpg.connect(_maintenance_dsn())
        previous_dsn = os.environ.get("DATABASE_URL")
        from db.connection import init_database

        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
            await admin.execute(f'CREATE DATABASE "{upgrade_db}"')
            os.environ["DATABASE_URL"] = _db_dsn(base_dsn, upgrade_db)
            await init_database(max_migration_version=121)
            up_conn = await asyncpg.connect(os.environ["DATABASE_URL"])
            try:
                assert await up_conn.fetchval("SELECT MAX(version) FROM _migrations") == 121
                await up_conn.execute(
                    "INSERT INTO organizations (id, name, created_at, is_approved) "
                    "VALUES ($1,'Legacy Org',$2,1)",
                    f"legacy-org-{tag}", _now(),
                )
                await up_conn.execute(
                    """
                    INSERT INTO communication_suppressions (
                        id, organization_id, organization_scope, channel, scope,
                        address_key, reason, source, created_at, revoked_at, revoked_by
                    ) VALUES ($1,NULL,'','email','all',$2,'administrative cleanup',
                              'admin_manual',$3,$4,'legacy-admin')
                    """,
                    f"legacy-revoked-{tag}", f"legacy-{tag}@example.com",
                    _now(), _now(),
                )
                await up_conn.execute(
                    """
                    INSERT INTO operators (id, username, password_hash, created_at,
                        first_name, last_name, role, organization_id, is_active)
                    VALUES ($1,$2,'x',$3,'Legacy','Owner','admin',$4,1)
                    """,
                    f"legacy-op-{tag}", f"legacy-op-{tag}", _now(),
                    f"legacy-org-{tag}",
                )
                await up_conn.execute(
                    """
                    INSERT INTO system_owner_designations (
                        id, operator_id, operator_identity, designated_by_identity,
                        designated_at, reason
                    ) VALUES ($1,$2,$3,'legacy-proc',$4,'legacy designation')
                    """,
                    f"legacy-des-{tag}", f"legacy-op-{tag}", f"legacy-op-{tag}",
                    _now(),
                )
            finally:
                await up_conn.close()

            await init_database()
            up_conn = await asyncpg.connect(os.environ["DATABASE_URL"])
            try:
                assert await up_conn.fetchval("SELECT MAX(version) FROM _migrations") == 123
                row = await up_conn.fetchrow(
                    "SELECT reason, source, revoked_at, revoked_by, "
                    "revoked_by_operator_id, revocation_reason "
                    "FROM communication_suppressions WHERE id=$1",
                    f"legacy-revoked-{tag}",
                )
                assert row["reason"] == "administrative cleanup"
                assert row["source"] == "admin_manual"
                assert row["revoked_at"] is not None
                assert row["revoked_by"] == "legacy-admin"
                # Historical revocation evidence is not rewritten.
                assert row["revoked_by_operator_id"] is None
                assert row["revocation_reason"] is None
                # Migration does not designate owners or re-bind legacy grants.
                des = await up_conn.fetchrow(
                    "SELECT suspended_at, suspension_reason "
                    "FROM system_owner_designations WHERE id=$1",
                    f"legacy-des-{tag}",
                )
                assert des["suspended_at"] is None
                assert await up_conn.fetchval(
                    "SELECT COUNT(*) FROM global_suppression_grants"
                ) == 0
            finally:
                await up_conn.close()
        finally:
            if previous_dsn is not None:
                os.environ["DATABASE_URL"] = previous_dsn
            try:
                await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
            finally:
                await admin.close()

    _run(run())


def _maintenance_dsn() -> str:
    dsn = os.environ["DATABASE_URL"]
    parsed = urlparse(dsn)
    return urlunparse(parsed._replace(path="/postgres"))


def _db_dsn(base_dsn: str, db_name: str) -> str:
    parsed = urlparse(base_dsn)
    return urlunparse(parsed._replace(path=f"/{db_name}"))


def test_migration_122_fresh_and_120_to_122_upgrade():
    async def run():
        base_dsn = os.environ["DATABASE_URL"]
        if not base_dsn:
            pytest.skip("DATABASE_URL not configured")
        tag = uuid.uuid4().hex[:10]
        fresh_db = f"testdb_fresh_{tag}"
        upgrade_db = f"testdb_upgrade_{tag}"
        admin = await asyncpg.connect(_maintenance_dsn())
        previous_dsn = os.environ.get("DATABASE_URL")
        from db.connection import init_database

        try:
            # Fresh database at head 123 (migration 122 governance compatibility + migration 123).
            await admin.execute(f'DROP DATABASE IF EXISTS "{fresh_db}" WITH (FORCE)')
            await admin.execute(f'CREATE DATABASE "{fresh_db}"')
            os.environ["DATABASE_URL"] = _db_dsn(base_dsn, fresh_db)
            await init_database()
            fresh_conn = await asyncpg.connect(os.environ["DATABASE_URL"])
            try:
                assert await fresh_conn.fetchval("SELECT MAX(version) FROM _migrations") == 123
                for table in (
                    "system_owner_designations",
                    "global_suppression_grants",
                    "governance_audit_log",
                ):
                    assert await fresh_conn.fetchval(
                        "SELECT to_regclass($1) IS NOT NULL", f"public.{table}"
                    ) is True
                assert await fresh_conn.fetchval(
                    "SELECT COUNT(*) FROM system_owner_designations"
                ) == 0
                assert await fresh_conn.fetchval(
                    "SELECT COUNT(*) FROM global_suppression_grants"
                ) == 0
                for table, column in (
                    ("communication_suppressions", "revoked_by_operator_id"),
                    ("communication_suppressions", "revocation_reason"),
                    ("governance_audit_log", "actor_organization_id"),
                    ("system_owner_designations", "suspended_at"),
                    ("system_owner_designations", "suspension_reason"),
                    ("global_suppression_grants", "granted_by_designation_id"),
                    ("global_suppression_grants", "suspended_at"),
                    ("global_suppression_grants", "suspension_reason"),
                ):
                    assert await fresh_conn.fetchval(
                        "SELECT to_regclass('public.communication_suppressions') IS NOT NULL"
                    ) is True
                    assert await fresh_conn.fetchval(
                        "SELECT COUNT(*) FROM information_schema.columns "
                        "WHERE table_name=$1 AND column_name=$2",
                        table, column,
                    ) == 1, (table, column)
                for trigger_name in (
                    "trg_governance_operators_suspend",
                    "trg_governance_organizations_suspend",
                ):
                    assert await fresh_conn.fetchval(
                        "SELECT tgname FROM pg_trigger WHERE tgname=$1",
                        trigger_name,
                    ) == trigger_name
                await init_database()  # idempotent
                assert await fresh_conn.fetchval("SELECT MAX(version) FROM _migrations") == 123
            finally:
                await fresh_conn.close()

            # 120 -> head upgrade preserves existing legacy suppression data and
            # grants no owners/authority.
            await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
            await admin.execute(f'CREATE DATABASE "{upgrade_db}"')
            os.environ["DATABASE_URL"] = _db_dsn(base_dsn, upgrade_db)
            await init_database(max_migration_version=120)
            up_conn = await asyncpg.connect(os.environ["DATABASE_URL"])
            try:
                assert await up_conn.fetchval("SELECT MAX(version) FROM _migrations") == 120
                assert await up_conn.fetchval(
                    "SELECT to_regclass('public.governance_audit_log') IS NOT NULL"
                ) is False
                await up_conn.execute(
                    "INSERT INTO organizations (id, name, created_at, is_approved) "
                    "VALUES ($1,'Legacy Org',$2,1)",
                    f"legacy-org-{tag}", _now(),
                )
                await up_conn.execute(
                    "INSERT INTO operators (id, username, password_hash, created_at, "
                    "first_name, last_name, role, organization_id, is_active) "
                    "VALUES ($1,$2,'x',$3,'Legacy','Owner','admin',$4,1)",
                    f"legacy-op-{tag}", f"legacy-{tag}", _now(), f"legacy-org-{tag}",
                )
                await up_conn.execute(
                    """
                    INSERT INTO communication_suppressions (
                        id, organization_id, organization_scope, channel, scope,
                        address_key, reason, source, created_at
                    ) VALUES ($1,NULL,'','email','marketing',$2,'email_unsubscribe',
                              'email_unsubscribe',$3)
                    """,
                    f"legacy-sup-{tag}", f"legacy-{tag}@example.com", _now(),
                )
                await up_conn.execute("DROP TABLE IF EXISTS _migrations_120_marker")
            finally:
                await up_conn.close()

            await init_database()
            up_conn = await asyncpg.connect(os.environ["DATABASE_URL"])
            try:
                assert await up_conn.fetchval("SELECT MAX(version) FROM _migrations") == 123
                legacy = await up_conn.fetchrow(
                    "SELECT reason, source, revoked_at FROM communication_suppressions "
                    "WHERE id=$1", f"legacy-sup-{tag}"
                )
                assert legacy["reason"] == "email_unsubscribe"
                assert legacy["source"] == "email_unsubscribe"
                assert legacy["revoked_at"] is None
                assert await up_conn.fetchval(
                    "SELECT COUNT(*) FROM system_owner_designations"
                ) == 0
                assert await up_conn.fetchval(
                    "SELECT COUNT(*) FROM global_suppression_grants"
                ) == 0
                assert await up_conn.fetchval(
                    "SELECT COUNT(*) FROM governance_audit_log"
                ) == 0
                trigger = await up_conn.fetchval(
                    "SELECT tgname FROM pg_trigger "
                    "WHERE tgname='trg_governance_audit_log_append_only'"
                )
                assert trigger == "trg_governance_audit_log_append_only"
            finally:
                await up_conn.close()
        finally:
            if previous_dsn is not None:
                os.environ["DATABASE_URL"] = previous_dsn
            try:
                await admin.execute(f'DROP DATABASE IF EXISTS "{fresh_db}" WITH (FORCE)')
                await admin.execute(f'DROP DATABASE IF EXISTS "{upgrade_db}" WITH (FORCE)')
            finally:
                await admin.close()

    _run(run())
