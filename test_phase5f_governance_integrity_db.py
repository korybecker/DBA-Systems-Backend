"""
backend/test_phase5f_governance_integrity_db.py

Real-PostgreSQL / ASGI regressions for Phase 5F.1B.3 integrity corrections:
- Protected suppression provenance lifecycle across actual repository writers
  (email unsubscribe, SMS STOP) and administrative writers/revocation races.
- Authority restoration lifecycle: designation-bound delegation, durable
  suspension on eligibility changes, controlled recovery, transactional
  consistency with concurrent eligibility/designation changes.
- Governance audit actor/target organization distinction and immutable
  administrative revocation operator id + reason.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Optional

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
from communications.service import CommunicationGovernanceError, CommunicationService
from communications.suppression_policy import classify_suppression_revocation
from governance.authority import (
    deprovision_system_owner,
    provision_system_owner,
    resolve_actor_global_authority,
    resolve_operator_global_authority,
)
from governance.router import router as governance_router
from governance.service import GovernanceService
from marketing.router import router as marketing_router
from marketing.service import MarketingService
from sms.service import SmsService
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
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def _headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _token(username: str, op_id: str, org_id: str, role: str = "admin") -> str:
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


async def _add_op(
    conn,
    tag: str,
    username: str,
    org_id: Optional[str],
    *,
    role: str = "employee",
    is_active: int = 1,
) -> str:
    op_id = f"p5fi-{tag}-{username}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            training_required, deleted_at
        ) VALUES ($1,$2,$3,$4,'Test','User',$5,$6,$7,1,1,1,0,0,NULL)
        """,
        op_id, username, PASSWORD_HASH, _now(), role, org_id, is_active,
    )
    return op_id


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
    expires_at: Optional[str] = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO communication_suppressions (
            id, organization_id, organization_scope, channel, scope,
            address_key, reason, source, created_at, expires_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
        """,
        suppression_id, organization_id, organization_id or "", channel,
        scope, address.strip().lower(), reason, source, _now(), expires_at,
    )


async def _cleanup(
    conn,
    *,
    operator_ids: list[str],
    suppression_ids: list[str],
    emails: Optional[list[str]] = None,
    addresses: Optional[list[str]] = None,
    fixture: Optional[Fixture] = None,
) -> None:
    emails = [e.strip().lower() for e in (emails or [])]
    addresses = list(emails) + [a.strip().lower() for a in (addresses or [])]
    if operator_ids:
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
    if suppression_ids or addresses:
        await conn.execute(
            "DELETE FROM communication_suppressions "
            "WHERE id = ANY($1) OR address_key = ANY($2)",
            suppression_ids, addresses,
        )
        await conn.execute(
            "DELETE FROM communication_consents WHERE address_key = ANY($1)", addresses
        )
    if emails:
        await conn.execute(
            "DELETE FROM email_unsubscribes WHERE LOWER(email) = ANY($1)", emails
        )
    await conn.execute(
        "ALTER TABLE governance_audit_log "
        "DISABLE TRIGGER trg_governance_audit_log_append_only"
    )
    try:
        await conn.execute(
            "DELETE FROM governance_audit_log "
            "WHERE actor_operator_id = ANY($1) OR target_operator_id = ANY($1) "
            "OR target_id = ANY($2) OR target_id = ANY($1)",
            operator_ids, suppression_ids,
        )
    finally:
        await conn.execute(
            "ALTER TABLE governance_audit_log "
            "ENABLE TRIGGER trg_governance_audit_log_append_only"
        )
    if operator_ids:
        await conn.execute("DELETE FROM operators WHERE id = ANY($1)", operator_ids)
    if fixture is not None:
        await fixture.cleanup()


# ── Correction A ─────────────────────────────────────────────────────────────

def test_protected_unsubscribe_not_concealed_by_admin_suppression():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        sids: list[str] = []
        emails: list[str] = []
        try:
            admin_id = await _add_op(conn, fx.tag, f"prot-a-{fx.tag}", fx.org_id, role="admin")
            ops.append(admin_id)
            admin_token = _token(f"prot-a-{fx.tag}", admin_id, fx.org_id, "admin")

            # Pre-existing administrative suppression (all scope, expiring).
            email1 = f"prot-all-{fx.tag}@example.com"
            emails.append(email1)
            s1 = f"sup-pa-{fx.tag}"
            sids.append(s1)
            await _insert_suppression(
                conn, s1, None, email1,
                source="admin_manual", reason="administrative cleanup",
                channel="email", scope="all",
                expires_at="2000-01-01T00:00:00+00:00",
            )
            # Actual repository email-unsubscribe writer (marketing scope,
            # global org scope, indefinite).
            await MarketingService(conn).record_unsubscribe(email1, reason="recipient_request")
            row = dict(await conn.fetchrow(
                "SELECT id, source, reason, scope, expires_at, revoked_at "
                "FROM communication_suppressions WHERE id=$1", s1
            ))
            assert row["source"] == "email_unsubscribe"
            assert row["reason"] == "recipient_request"
            assert row["scope"] == "all"
            assert row["expires_at"] is None
            assert row["revoked_at"] is None
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_suppressions "
                "WHERE address_key=$1 AND revoked_at IS NULL", email1
            ) == 1
            # Protected provenance cannot be administratively revoked.
            assert classify_suppression_revocation(row).allowed is False
            with pytest.raises(CommunicationGovernanceError) as exc:
                await CommunicationService(conn).revoke_suppression(
                    _actor(admin_id, f"prot-a-{fx.tag}", fx.org_id, "admin"),
                    s1, reason="administrative cleanup",
                )
            assert exc.value.status_code == 403
            # Canonical eligibility is blocked (not expired/hidden).
            decision = await CommunicationEligibilityService(conn).evaluate(
                channel="email", purpose="promotional",
                organization_id=fx.org_id, email=email1,
            )
            assert decision.eligible is False
            assert decision.reason in ("suppressed", "unsubscribed")

            # Marketing-to-marketing transition: pre-existing admin marketing
            # row upgraded to protected, non-expiring.
            email2 = f"prot-mkt-{fx.tag}@example.com"
            emails.append(email2)
            s2 = f"sup-pm-{fx.tag}"
            sids.append(s2)
            await _insert_suppression(
                conn, s2, None, email2,
                source="admin_manual", reason="administrative cleanup",
                channel="email", scope="marketing",
                expires_at="2000-01-01T00:00:00+00:00",
            )
            await MarketingService(conn).record_unsubscribe(email2, reason="recipient_request")
            row2 = dict(await conn.fetchrow(
                "SELECT source, reason, scope, expires_at FROM communication_suppressions "
                "WHERE id=$1", s2
            ))
            assert row2["source"] == "email_unsubscribe"
            assert row2["reason"] == "recipient_request"
            assert row2["scope"] == "marketing"
            assert row2["expires_at"] is None
            assert classify_suppression_revocation(row2).allowed is False

            # Subsequent administrative write cannot downgrade protected
            # provenance or provenance semantics.
            await CommunicationEligibilityService(conn).record_suppression(
                channel="email", address=email1,
                reason="administrative cleanup", source="admin_manual",
                scope="all", organization_id=None,
                created_by="admin",
            )
            still = dict(await conn.fetchrow(
                "SELECT source, reason FROM communication_suppressions WHERE id=$1", s1
            ))
            assert still["source"] == "email_unsubscribe"
            assert still["reason"] == "recipient_request"
            assert classify_suppression_revocation(still).allowed is False
        finally:
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           emails=emails, fixture=fx)
            await conn.close()

    _run(run())


def test_sms_stop_not_concealed_by_admin_suppression():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        sids: list[str] = []
        try:
            admin_id = await _add_op(conn, fx.tag, f"stop-a-{fx.tag}", fx.org_id, role="admin")
            ops.append(admin_id)
            lead_id = await fx.add_lead("stop-target", phone="+13145558877")
            now = _now()
            conv_id = f"conv-stop-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    contact_name, status, last_message_at, created_at
                ) VALUES ($1,$2,'prospect',$3,$4,'Stop Target','open',$5,$5)
                """,
                conv_id, fx.org_id, lead_id, "+13145558877", now,
            )
            for channel in ("sms", "call"):
                sid = f"sup-stop-{channel}-{fx.tag}"
                sids.append(sid)
                await _insert_suppression(
                    conn, sid, fx.org_id, "+13145558877",
                    source="admin_manual", reason="administrative cleanup",
                    channel=channel, scope="marketing",
                    expires_at="2000-01-01T00:00:00+00:00",
                )
            # Actual SMS STOP writer.
            await SmsService(conn)._apply_opt_out(
                "prospect", lead_id, conv_id, now,
                from_number="+13145558877", organization_id=fx.org_id, keyword="STOP",
            )
            rows = await conn.fetch(
                "SELECT id, channel, source, reason, scope, expires_at "
                "FROM communication_suppressions WHERE address_key=$1 "
                "AND revoked_at IS NULL ORDER BY channel",
                "3145558877",
            )
            assert len(rows) == 2
            for row in rows:
                assert row["source"] == "sms_inbound"
                assert row["reason"] == "sms_opt_out"
                assert row["scope"] == "all"
                assert row["expires_at"] is None
                assert classify_suppression_revocation(dict(row)).allowed is False
                with pytest.raises(CommunicationGovernanceError) as exc:
                    await CommunicationService(conn).revoke_suppression(
                        _actor(admin_id, f"stop-a-{fx.tag}", fx.org_id, "admin"),
                        row["id"], reason="administrative cleanup",
                    )
                assert exc.value.status_code == 403
            decision = await CommunicationEligibilityService(conn).evaluate(
                channel="sms", purpose="promotional",
                organization_id=fx.org_id, entity_type="prospect", entity_id=lead_id,
            )
            assert decision.eligible is False
        finally:
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           addresses=["3145558877"], fixture=fx)
            await conn.close()

    _run(run())


def test_concurrent_suppression_creation_and_revocation_lifecycle():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        conns = [conn]
        ops: list[str] = []
        sids: list[str] = []
        emails: list[str] = []
        try:
            admin_id = await _add_op(conn, fx.tag, f"race-a-{fx.tag}", fx.org_id, role="admin")
            ops.append(admin_id)
            admin_actor = _actor(admin_id, f"race-a-{fx.tag}", fx.org_id, "admin")

            # Concurrent creation of the same suppression key: one protected,
            # one administrative. Every returned id must exist and protected
            # provenance must win.
            email = f"race-create-{fx.tag}@example.com"
            emails.append(email)
            conn2 = await _connect()
            conns.append(conn2)
            svc_a = CommunicationEligibilityService(conn)
            svc_b = CommunicationEligibilityService(conn2)
            results = await asyncio.gather(
                svc_a.record_suppression(
                    channel="email", address=email,
                    reason="administrative cleanup", source="admin_manual",
                    scope="all", organization_id=None, created_by="admin",
                ),
                svc_b.record_suppression(
                    channel="email", address=email,
                    reason="recipient opt-out", source="email_unsubscribe",
                    scope="marketing", organization_id=None,
                    created_by="public_unsubscribe",
                ),
                return_exceptions=True,
            )
            for result in results:
                assert isinstance(result, dict), result
                sids.append(result["id"])
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM communication_suppressions WHERE id=$1",
                    result["id"],
                ) == 1
            active = await conn.fetch(
                "SELECT * FROM communication_suppressions "
                "WHERE address_key=$1 AND revoked_at IS NULL", email
            )
            assert len(active) == 1
            assert classify_suppression_revocation(dict(active[0])).allowed is False

            # Concurrent admin revocation vs protected opt-out recording must
            # never discard the protected restriction.
            email2 = f"race-revoke-{fx.tag}@example.com"
            emails.append(email2)
            admin_sid = f"sup-race-{fx.tag}"
            sids.append(admin_sid)
            await _insert_suppression(
                conn, admin_sid, None, email2,
                source="admin_manual", reason="administrative cleanup",
                channel="email", scope="all",
            )
            conn3 = await _connect()
            conns.append(conn3)

            # Org-scoped race: slow the revocation UPDATE so a protected
            # opt-out write overlaps it.
            email3 = f"race-revoke-org-{fx.tag}@example.com"
            emails.append(email3)
            org_sid = f"sup-race-org-{fx.tag}"
            sids.append(org_sid)
            await _insert_suppression(
                conn, org_sid, fx.org_id, email3,
                source="admin_manual", reason="administrative cleanup",
                channel="email", scope="all",
            )
            await conn.execute(
                """
                CREATE OR REPLACE FUNCTION test_slow_suppression_update()
                RETURNS trigger AS $$
                BEGIN
                    IF NEW.id = '""" + org_sid + """' THEN
                        PERFORM pg_sleep(0.3);
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """
            )
            await conn.execute(
                "CREATE TRIGGER trg_test_slow_suppression_update "
                "BEFORE UPDATE ON communication_suppressions "
                "FOR EACH ROW EXECUTE FUNCTION test_slow_suppression_update()"
            )
            try:
                revoke_task = asyncio.create_task(
                    CommunicationService(conn3).revoke_suppression(
                        admin_actor, org_sid,
                        reason="administrative cleanup",
                    )
                )
                await asyncio.sleep(0.05)
                protected_task = asyncio.create_task(
                    svc_a.record_suppression(
                        channel="email", address=email3,
                        reason="recipient_request", source="email_unsubscribe",
                        scope="marketing", organization_id=fx.org_id,
                        created_by="public_unsubscribe",
                    )
                )
                await asyncio.gather(revoke_task, protected_task, return_exceptions=True)
            finally:
                await conn.execute(
                    "DROP TRIGGER IF EXISTS trg_test_slow_suppression_update "
                    "ON communication_suppressions"
                )
                await conn.execute(
                    "DROP FUNCTION IF EXISTS test_slow_suppression_update()"
                )
            active_org = await conn.fetch(
                "SELECT * FROM communication_suppressions "
                "WHERE address_key=$1 AND revoked_at IS NULL", email3
            )
            assert len(active_org) == 1
            assert active_org[0]["source"] == "email_unsubscribe"
            assert classify_suppression_revocation(dict(active_org[0])).allowed is False
        finally:
            for c in conns:
                if c is not conn:
                    await c.close()
            try:
                await conn.execute(
                    "DROP TRIGGER IF EXISTS trg_test_slow_suppression_update "
                    "ON communication_suppressions"
                )
                await conn.execute(
                    "DROP FUNCTION IF EXISTS test_slow_suppression_update()"
                )
            except Exception:
                pass
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           emails=emails, fixture=fx)
            await conn.close()

    _run(run())


# ── Correction B ─────────────────────────────────────────────────────────────

def test_redesignated_owner_does_not_reactivate_old_delegations():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        sids: list[str] = []
        emails: list[str] = []
        try:
            owner_user = f"regrant-owner-{fx.tag}"
            owner2_user = f"regrant-owner2-{fx.tag}"
            delegate_user = f"regrant-delegate-{fx.tag}"
            owner_id = await _add_op(conn, fx.tag, owner_user, fx.org_id)
            owner2_id = await _add_op(conn, fx.tag, owner2_user, fx.org_id)
            delegate_id = await _add_op(conn, fx.tag, delegate_user, fx.org_id)
            ops.extend([owner_id, owner2_id, delegate_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            await provision_system_owner(
                conn, target_operator_id=owner2_id,
                actor_identity=f"proc-{fx.tag}", reason="owner2",
            )
            svc = GovernanceService(conn)
            grant = await svc.grant_delegated_authority(
                _actor(owner_id, owner_user, fx.org_id),
                delegate_operator_id=delegate_id, reason="delegate",
            )
            assert await resolve_operator_global_authority(
                conn, delegate_id
            ) is not None

            await deprovision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner removed",
            )
            # Re-designating the same operator must not revive grants issued
            # under the prior designation.
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner re-designated",
            )
            assert await resolve_operator_global_authority(
                conn, delegate_id
            ) is None
            # Delegate cannot revoke a global suppression.
            email = f"regrant-{fx.tag}@example.com"
            emails.append(email)
            sid = f"sup-regrant-{fx.tag}"
            sids.append(sid)
            await _insert_suppression(
                conn, sid, None, email,
                source="admin_manual", reason="administrative cleanup",
            )
            with pytest.raises(CommunicationGovernanceError) as exc:
                await CommunicationService(conn).revoke_suppression(
                    _actor(delegate_id, delegate_user, fx.org_id),
                    sid, reason="administrative cleanup", scope="global",
                )
            assert exc.value.status_code == 403

            # Explicit renewed authorization works after revoking the stale
            # grant.
            await svc.revoke_delegated_authority(
                _actor(owner_id, owner_user, fx.org_id),
                grant_id=grant["id"], reason="stale after re-designation",
            )
            fresh = await svc.grant_delegated_authority(
                _actor(owner_id, owner_user, fx.org_id),
                delegate_operator_id=delegate_id, reason="renewed",
            )
            assert fresh["id"] != grant["id"]
            assert await resolve_operator_global_authority(conn, delegate_id) is not None
            # Second owner remains unaffected throughout.
            assert await resolve_operator_global_authority(conn, owner2_id) is not None
        finally:
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           emails=emails, fixture=fx)
            await conn.close()

    _run(run())


def test_ordinary_reactivation_and_eligibility_changes_require_controlled_recovery():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        try:
            admin_user = f"susp-admin-{fx.tag}"
            owner_user = f"susp-owner-{fx.tag}"
            delegate_user = f"susp-delegate-{fx.tag}"
            admin_id = await _add_op(conn, fx.tag, admin_user, fx.org_id, role="admin")
            owner_id = await _add_op(conn, fx.tag, owner_user, fx.org_id)
            delegate_id = await _add_op(conn, fx.tag, delegate_user, fx.org_id)
            ops.extend([admin_id, owner_id, delegate_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            await GovernanceService(conn).grant_delegated_authority(
                _actor(owner_id, owner_user, fx.org_id),
                delegate_operator_id=delegate_id, reason="delegate",
            )
            admin_token = _token(admin_user, admin_id, fx.org_id, "admin")
            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                # Deactivation + ordinary reactivation must not restore owner
                # or delegate authority.
                resp = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                assert await resolve_operator_global_authority(conn, owner_id) is None
                resp = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": True},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                assert await resolve_operator_global_authority(conn, owner_id) is None
                # Delegate deactivation/reactivation likewise requires explicit
                # renewed authorization.
                resp = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                # Recover owner through controlled procedure (remove + designate).
                await deprovision_system_owner(
                    conn, target_operator_id=owner_id,
                    actor_identity=f"proc-{fx.tag}", reason="recover owner",
                )
                resp = await client.patch(
                    f"/api/admin/team/{owner_id}",
                    json={"is_active": True},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                await provision_system_owner(
                    conn, target_operator_id=owner_id,
                    actor_identity=f"proc-{fx.tag}", reason="recovered",
                )
                assert await resolve_operator_global_authority(conn, owner_id) is not None

                # Delegate suspension: deactivate delegate, reactivate delegate;
                # old grant remains suspended until owner revokes and re-grants.
                grant_rows = await conn.fetch(
                    "SELECT id FROM global_suppression_grants "
                    "WHERE delegate_operator_id=$1 AND revoked_at IS NULL",
                    delegate_id,
                )
                assert len(grant_rows) == 1
                grant_id = grant_rows[0]["id"]
                # Grant is bound to the new designation, so recreate it via
                # renewed authorization first.
                await GovernanceService(conn).revoke_delegated_authority(
                    _actor(owner_id, owner_user, fx.org_id),
                    grant_id=grant_id, reason="renew after owner recovery",
                )
                refreshed = await GovernanceService(conn).grant_delegated_authority(
                    _actor(owner_id, owner_user, fx.org_id),
                    delegate_operator_id=delegate_id, reason="renewed delegate",
                )
                assert await resolve_operator_global_authority(conn, delegate_id) is not None
                resp = await client.patch(
                    f"/api/admin/team/{delegate_id}",
                    json={"is_active": False},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                resp = await client.patch(
                    f"/api/admin/team/{delegate_id}",
                    json={"is_active": True},
                    headers=_headers(admin_token),
                )
                assert resp.status_code == 200, resp.text
                assert await resolve_operator_global_authority(conn, delegate_id) is None
                # Identity change / credential recovery does not restore it.
                await conn.execute(
                    "UPDATE operators SET username=$1, password_hash=$2 WHERE id=$3",
                    f"susp-delegate-renamed-{fx.tag}", PASSWORD_HASH, delegate_id,
                )
                assert await resolve_operator_global_authority(conn, delegate_id) is None
                await GovernanceService(conn).revoke_delegated_authority(
                    _actor(owner_id, owner_user, fx.org_id),
                    grant_id=refreshed["id"], reason="renew after delegate suspension",
                )
                renewed = await GovernanceService(conn).grant_delegated_authority(
                    _actor(owner_id, owner_user, fx.org_id),
                    delegate_operator_id=delegate_id, reason="renewed after suspension",
                )
                assert renewed["id"] != refreshed["id"]
                assert await resolve_operator_global_authority(conn, delegate_id) is not None
        finally:
            await _cleanup(conn, operator_ids=ops, suppression_ids=[], fixture=fx)
            await conn.close()

    _run(run())


def test_training_and_organization_eligibility_suspension_requires_recovery():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        try:
            owner_user = f"elig-owner-{fx.tag}"
            owner_id = await _add_op(conn, fx.tag, owner_user, fx.org_id)
            ops.append(owner_id)
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            assert await resolve_operator_global_authority(conn, owner_id) is not None

            # Training eligibility change (ordinary path) durably suspends;
            # restoring qualification does not silently restore authority.
            await conn.execute(
                "UPDATE operators SET training_required=1, "
                "training_qualified_at=NULL WHERE id=$1", owner_id,
            )
            assert await resolve_operator_global_authority(conn, owner_id) is None
            await conn.execute(
                "UPDATE operators SET training_required=0, "
                "training_qualified_at=$2 WHERE id=$1", owner_id, _now(),
            )
            assert await resolve_operator_global_authority(conn, owner_id) is None
            await deprovision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="recover",
            )
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="recovered",
            )
            assert await resolve_operator_global_authority(conn, owner_id) is not None

            # Organization approval change likewise suspends durably.
            await conn.execute(
                "UPDATE organizations SET is_approved=0 WHERE id=$1", fx.org_id
            )
            assert await resolve_operator_global_authority(conn, owner_id) is None
            await conn.execute(
                "UPDATE organizations SET is_approved=1 WHERE id=$1", fx.org_id
            )
            assert await resolve_operator_global_authority(conn, owner_id) is None
        finally:
            await conn.execute(
                "UPDATE organizations SET is_approved=1 WHERE id=$1", fx.org_id
            )
            await _cleanup(conn, operator_ids=ops, suppression_ids=[], fixture=fx)
            await conn.close()

    _run(run())


def test_privileged_mutation_concurrency_with_eligibility_change():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        conns = [conn]
        ops: list[str] = []
        sids: list[str] = []
        emails: list[str] = []
        try:
            owner_user = f"concur-owner-{fx.tag}"
            owner_id = await _add_op(conn, fx.tag, owner_user, fx.org_id)
            ops.append(owner_id)
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )
            email = f"concur-{fx.tag}@example.com"
            emails.append(email)
            sid = f"sup-concur-{fx.tag}"
            sids.append(sid)
            await _insert_suppression(
                conn, sid, None, email,
                source="admin_manual", reason="administrative cleanup",
            )
            conn2 = await _connect()
            conns.append(conn2)
            conn3 = await _connect()
            conns.append(conn3)

            # Start an uncommitted ordinary deactivation, then attempt a
            # privileged global suppression revocation as the owner. The
            # revocation must serialize with the eligibility change and must
            # not succeed while the operator is becoming ineligible.
            async def deactivate():
                async with conn2.transaction():
                    await conn2.execute(
                        "UPDATE operators SET is_active=0 WHERE id=$1", owner_id
                    )
                    await asyncio.sleep(0.3)

            deact_task = asyncio.create_task(deactivate())
            await asyncio.sleep(0.05)
            with pytest.raises(CommunicationGovernanceError) as exc:
                await CommunicationService(conn3).revoke_suppression(
                    _actor(owner_id, owner_user, fx.org_id),
                    sid, reason="administrative cleanup", scope="global",
                )
            assert exc.value.status_code == 403
            await deact_task
            assert await conn.fetchval(
                "SELECT revoked_at FROM communication_suppressions WHERE id=$1", sid
            ) is None

            # Restore eligibility (controlled recovery) then test concurrent
            # owner designation removal.
            await conn.execute(
                "UPDATE operators SET is_active=1 WHERE id=$1", owner_id
            )
            await deprovision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="reset",
            )
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="recovered",
            )
            async def remove_owner():
                async with conn2.transaction():
                    await conn2.execute(
                        "UPDATE system_owner_designations SET removed_at=$2, "
                        "removed_by_identity='concurrent', removal_reason='concurrent removal' "
                        "WHERE operator_id=$1 AND removed_at IS NULL",
                        owner_id, _now(),
                    )
                    await asyncio.sleep(0.3)

            removal_task = asyncio.create_task(remove_owner())
            await asyncio.sleep(0.05)
            with pytest.raises(CommunicationGovernanceError) as exc:
                await CommunicationService(conn3).revoke_suppression(
                    _actor(owner_id, owner_user, fx.org_id),
                    sid, reason="administrative cleanup", scope="global",
                )
            assert exc.value.status_code == 403
            await removal_task
        finally:
            for c in conns:
                if c is not conn:
                    await c.close()
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           emails=emails, fixture=fx)
            await conn.close()

    _run(run())


# ── Correction C ─────────────────────────────────────────────────────────────

def test_audit_distinguishes_actor_and_target_org_and_records_revocation_evidence():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        ops: list[str] = []
        sids: list[str] = []
        emails: list[str] = []
        try:
            admin_user = f"audit-admin-{fx.tag}"
            owner_user = f"audit-owner-{fx.tag}"
            admin_id = await _add_op(conn, fx.tag, admin_user, fx.org_id, role="admin")
            owner_id = await _add_op(conn, fx.tag, owner_user, fx.org2_id)
            ops.extend([admin_id, owner_id])
            await provision_system_owner(
                conn, target_operator_id=owner_id,
                actor_identity=f"proc-{fx.tag}", reason="owner",
            )

            org_email = f"audit-org-{fx.tag}@example.com"
            emails.append(org_email)
            org_sid = f"sup-audit-org-{fx.tag}"
            sids.append(org_sid)
            await _insert_suppression(
                conn, org_sid, fx.org_id, org_email,
                source="admin_manual", reason="administrative cleanup",
            )
            await CommunicationService(conn).revoke_suppression(
                _actor(admin_id, admin_user, fx.org_id, "admin"),
                org_sid, reason="organization cleanup",
            )
            org_row = await conn.fetchrow(
                "SELECT revoked_at, revoked_by, revoked_by_operator_id, revocation_reason "
                "FROM communication_suppressions WHERE id=$1", org_sid
            )
            assert org_row["revoked_by_operator_id"] == admin_id
            assert org_row["revocation_reason"] == "organization cleanup"
            org_audit = await conn.fetchrow(
                "SELECT organization_id, actor_organization_id, reason "
                "FROM governance_audit_log WHERE action='suppression.revoked' "
                "AND target_id=$1", org_sid
            )
            assert org_audit["organization_id"] == fx.org_id
            assert org_audit["actor_organization_id"] == fx.org_id
            assert org_audit["reason"] == "organization cleanup"

            # Global target: target organization is NULL; acting operator's
            # organization is preserved separately.
            global_email = f"audit-global-{fx.tag}@example.com"
            emails.append(global_email)
            global_sid = f"sup-audit-global-{fx.tag}"
            sids.append(global_sid)
            await _insert_suppression(
                conn, global_sid, None, global_email,
                source="admin_manual", reason="administrative cleanup",
            )
            await CommunicationService(conn).revoke_suppression(
                _actor(owner_id, owner_user, fx.org2_id),
                global_sid, reason="global cleanup", scope="global",
            )
            global_row = await conn.fetchrow(
                "SELECT revoked_by, revoked_by_operator_id, revocation_reason "
                "FROM communication_suppressions WHERE id=$1", global_sid
            )
            assert global_row["revoked_by_operator_id"] == owner_id
            assert global_row["revocation_reason"] == "global cleanup"
            global_audit = await conn.fetchrow(
                "SELECT organization_id, actor_organization_id, reason, evidence, "
                "previous_state, new_state FROM governance_audit_log "
                "WHERE action='suppression.revoked' AND target_id=$1", global_sid
            )
            assert global_audit["organization_id"] is None
            assert global_audit["actor_organization_id"] == fx.org2_id
            assert global_audit["reason"] == "global cleanup"
            # Immutable revocation evidence survives identity changes.
            await conn.execute(
                "UPDATE operators SET username=$1 WHERE id=$2",
                f"audit-owner-renamed-{fx.tag}", owner_id,
            )
            assert await conn.fetchval(
                "SELECT revoked_by_operator_id FROM communication_suppressions WHERE id=$1",
                global_sid,
            ) == owner_id
            # No raw recipient address or secrets in audit state/evidence.
            audit_blob = json.dumps({
                "evidence": str(global_audit["evidence"]),
                "previous": str(global_audit["previous_state"]),
                "new": str(global_audit["new_state"]),
            })
            assert global_email not in audit_blob
            assert "password" not in audit_blob.lower()
        finally:
            await _cleanup(conn, operator_ids=ops, suppression_ids=sids,
                           emails=emails, fixture=fx)
            await conn.close()

    _run(run())
