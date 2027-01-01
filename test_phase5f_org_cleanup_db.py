"""
backend/test_phase5f_org_cleanup_db.py

Real-PostgreSQL / ASGI regressions for Phase 5F.1B.1 (public organization
signup removal), run against the isolated local/CI test database.

Covers:
- POST /api/organizations/signup returns 404 on the real application with zero
  organization/operator rows created.
- Existing organization eligibility still blocks unapproved orgs and allows
  approved org logins.
- Bootstrap operator seeding still assigns the default organization.
- Internal admin employee creation remains functional.
- Demo tenant seeding/login remains functional and demo-isolated.
- DBA Academy per-employee training sandbox provisioning remains intact.
"""

from __future__ import annotations

import asyncio
from typing import Optional

import httpx
import pytest

from test_phase2_communication_db import Fixture, _connect

from admin.service import AdminService
from auth.service import AuthService, OrganizationPendingError
from core.demo import DEMO_ORG_ID, DEMO_PASSWORD_ENV_VAR, DEMO_USERNAME
from core.departments import PRESET_ACQUISITIONS_APPOINTMENT_SETTER
from core.training import training_org_id
from db import demo_seed, seed as seed_module, training_seed
import main as app_main


PASSWORD = "Password123!"
PASSWORD_HASH = AuthService.hash_password(PASSWORD)
SIGNUP_PAYLOAD = {
    "organization_name": "Public Attempt LLC",
    "first_name": "Public",
    "last_name": "Attempt",
    "email": "public-attempt@example.com",
    "password": PASSWORD,
}


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _ConnPool:
    """Minimal asyncpg pool-like adapter over one real connection."""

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


async def _add_operator(
    conn,
    username: str,
    *,
    organization_id: Optional[str],
    role: str = "admin",
) -> str:
    op_id = f"cleanup-{username}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            training_required
        ) VALUES ($1,$2,$3,$4,'Cleanup','Tester',$5,$6,1,1,1,1,0,0)
        """,
        op_id,
        username,
        PASSWORD_HASH,
        "2026-01-01T00:00:00+00:00",
        role,
        organization_id,
    )
    return op_id


def test_removed_signup_endpoint_returns_404_without_creating_records():
    async def run():
        conn = await _connect()
        try:
            before_organizations = await conn.fetchval(
                "SELECT COUNT(*) FROM organizations"
            )
            before_operators = await conn.fetchval(
                "SELECT COUNT(*) FROM operators"
            )
            before_named_org = await conn.fetchval(
                "SELECT COUNT(*) FROM organizations WHERE LOWER(name) = LOWER($1)",
                SIGNUP_PAYLOAD["organization_name"],
            )
            before_email = await conn.fetchval(
                "SELECT COUNT(*) FROM operators WHERE LOWER(username) = LOWER($1) "
                "OR LOWER(email) = LOWER($1)",
                SIGNUP_PAYLOAD["email"],
            )

            transport = httpx.ASGITransport(app=app_main.app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                response = await client.post(
                    "/api/organizations/signup", json=SIGNUP_PAYLOAD
                )

            assert response.status_code == 404, response.text
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM organizations"
            ) == before_organizations
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM operators"
            ) == before_operators
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM organizations WHERE LOWER(name) = LOWER($1)",
                SIGNUP_PAYLOAD["organization_name"],
            ) == before_named_org
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM operators WHERE LOWER(username) = LOWER($1) "
                "OR LOWER(email) = LOWER($1)",
                SIGNUP_PAYLOAD["email"],
            ) == before_email
        finally:
            await conn.close()

    asyncio.run(run())


def test_eligibility_bootstrap_employee_demo_and_training_provisioning_remain(monkeypatch):
    async def run():
        conn = await _connect()
        tx = conn.transaction()
        await tx.start()
        try:
            fx = await Fixture(conn).setup()

            # Existing approved-org eligibility/login remains functional.
            approved_username = f"cleanup-approved-{fx.tag}"
            await _add_operator(
                conn, approved_username, organization_id=fx.org_id
            )
            approved = await AuthService(conn).authenticate_user(
                approved_username, PASSWORD
            )
            assert approved is not None
            assert approved["organization_id"] == fx.org_id

            # Existing unapproved-org eligibility remains fail-closed.
            pending_org = f"org-pending-{fx.tag}"
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) "
                "VALUES ($1,$2,$3,0)",
                pending_org,
                f"Pending {fx.tag}",
                "2026-01-01T00:00:00+00:00",
            )
            pending_username = f"cleanup-pending-{fx.tag}"
            await _add_operator(
                conn, pending_username, organization_id=pending_org
            )
            with pytest.raises(OrganizationPendingError):
                await AuthService(conn).authenticate_user(
                    pending_username, PASSWORD
                )

            # Bootstrap seeding still assigns the default organization.
            bootstrap_username = f"cleanup-bootstrap-{fx.tag}"
            monkeypatch.setattr(
                seed_module, "SEED_USERNAMES", (bootstrap_username,)
            )
            monkeypatch.setattr(
                seed_module, "SEED_ROLES", {bootstrap_username: "admin"}
            )
            monkeypatch.setattr(
                seed_module,
                "SEED_PASSWORD_ENV_VARS",
                {bootstrap_username: "CLEANUP_BOOTSTRAP_PASSWORD"},
            )
            monkeypatch.setenv(
                "CLEANUP_BOOTSTRAP_PASSWORD", "BootstrapTest123!"
            )
            await seed_module.seed_operators(conn)
            seeded = await conn.fetchrow(
                "SELECT organization_id, role FROM operators WHERE username=$1",
                bootstrap_username,
            )
            assert seeded is not None
            assert seeded["organization_id"] == seed_module.DEFAULT_ORG_ID
            assert seeded["role"] == "admin"

            # Internal admin employee creation remains functional/scoped.
            created = await AdminService(_ConnPool(conn)).create_employee(
                fx.org_id,
                "Cleanup",
                "Employee",
                f"cleanup-employee-{fx.tag}@example.com",
                PASSWORD,
                "employee",
                True,
                True,
                responsibility_preset=PRESET_ACQUISITIONS_APPOINTMENT_SETTER,
            )
            employee_row = await conn.fetchrow(
                "SELECT organization_id, role, is_active FROM operators WHERE id=$1",
                created["id"],
            )
            assert employee_row is not None
            assert employee_row["organization_id"] == fx.org_id
            assert employee_row["role"] == "employee"
            assert employee_row["is_active"] == 1

            # Demo tenant provisioning and login remain functional/isolated.
            demo_password = "LocalDemoTest123!"
            monkeypatch.setenv(DEMO_PASSWORD_ENV_VAR, demo_password)
            await demo_seed.seed_demo_tenant(conn)
            demo_org = await conn.fetchrow(
                "SELECT is_approved, is_demo FROM organizations WHERE id=$1",
                DEMO_ORG_ID,
            )
            assert demo_org is not None
            assert demo_org["is_approved"] == 1
            assert demo_org["is_demo"] == 1
            demo_login = await AuthService(conn).authenticate_user(
                DEMO_USERNAME, demo_password
            )
            assert demo_login is not None
            assert demo_login["organization_id"] == DEMO_ORG_ID
            assert demo_login["organization_is_demo"] == 1

            # DBA Academy per-employee sandbox provisioning remains intact.
            env = await training_seed.ensure_training_environment(
                conn, created["id"], fx.org_id
            )
            sandbox_org = training_org_id(created["id"])
            assert env["sandbox_organization_id"] == sandbox_org
            assert sandbox_org != fx.org_id
            sandbox_row = await conn.fetchrow(
                "SELECT id, is_approved FROM organizations WHERE id=$1",
                sandbox_org,
            )
            assert sandbox_row is not None
            assert sandbox_row["id"] == sandbox_org
            sandbox_lists = await conn.fetchval(
                "SELECT COUNT(*) FROM campaign_lists WHERE organization_id=$1",
                sandbox_org,
            )
            assert sandbox_lists == len(training_seed.SANDBOX_LISTS)
        finally:
            await tx.rollback()
            await conn.close()

    asyncio.run(run())
