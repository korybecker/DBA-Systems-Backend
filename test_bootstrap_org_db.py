"""Fresh-bootstrap organization ownership and isolation regression tests."""

from __future__ import annotations

import asyncio
import uuid

from admin.service import AdminService
from db.seed import DEFAULT_ORG_ID, seed_operators
from test_phase2_communication_db import _connect


def test_seed_operators_assigns_default_org_and_org_listing_is_scoped(monkeypatch):
    async def run():
        conn = await _connect()
        tx = conn.transaction()
        await tx.start()
        try:
            suffix = uuid.uuid4().hex[:8]
            username = f"bootstrap-org-{suffix}"
            other_org = f"org-other-{suffix}"
            other_user = f"other-org-user-{suffix}"

            monkeypatch.setattr("db.seed.SEED_USERNAMES", (username,))
            monkeypatch.setattr("db.seed.SEED_ROLES", {username: "admin"})
            monkeypatch.setattr(
                "db.seed.SEED_PASSWORD_ENV_VARS",
                {username: "BOOTSTRAP_ORG_TEST_PASSWORD"},
            )
            monkeypatch.setenv("BOOTSTRAP_ORG_TEST_PASSWORD", "LocalTestOnly!123")

            await seed_operators(conn)

            seeded = await conn.fetchrow(
                "SELECT username, role, organization_id FROM operators WHERE username=$1",
                username,
            )
            assert seeded is not None
            assert seeded["organization_id"] == DEFAULT_ORG_ID

            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) VALUES ($1,$2,$3,1)",
                other_org,
                f"Other {suffix}",
                "2026-01-01T00:00:00+00:00",
            )
            await conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, deleted_at, role, organization_id
                ) VALUES ($1,$2,$3,$4,NULL,'admin',$5)
                """,
                str(uuid.uuid4()),
                other_user,
                "not-used",
                "2026-01-01T00:00:00+00:00",
                other_org,
            )

            service = AdminService(conn)
            default_rows = await service.list_employees(DEFAULT_ORG_ID)
            default_usernames = {row["username"] for row in default_rows}
            assert username in default_usernames
            assert other_user not in default_usernames

            other_rows = await service.list_employees(other_org)
            other_usernames = {row["username"] for row in other_rows}
            assert other_usernames
            assert other_user in other_usernames
            assert username not in other_usernames
        finally:
            await tx.rollback()
            await conn.close()

    asyncio.run(run())


def test_bootstrap_default_org_reference_is_driven_by_assets():
    assert DEFAULT_ORG_ID == "org-driven-by-assets"
