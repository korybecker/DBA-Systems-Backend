"""
backend/test_phase5f_ingest_auth_db.py

Real-PostgreSQL / ASGI regressions for Phase 5F.1B.2 — retirement of legacy
unauthenticated and shared-secret ingestion in favour of canonical
operator-scoped API keys on both bookmarklet ingestion endpoints
(POST /api/webhook/ingest and POST /api/webhook/ingest/directory-agents).

Covers:
- Valid API keys with server-side organization/operator attribution.
- Missing, malformed, invalid, revoked, and wrong-scope keys.
- Legacy X-Ingest-Secret (even when INGEST_WEBHOOK_SECRET is set) and
  unauthenticated requests rejected with the generic 401.
- Cross-organization payload manipulation ignored in favour of key identity.
- Inactive operators, live organization approval revocation, live training /
  requalification restrictions, demo organizations, and training sandboxes.
- Zero database mutations on every rejected request.
- Duplicate-ingestion idempotency and directory-list inventory consistency.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from typing import Optional

import pytest

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")

from apikeys.service import ApiKeysService
from core.ratelimit import reset_rate_limits
from test_phase2_communication_db import Fixture, _connect
from test_phase5f_authorization_db import (
    PASSWORD_HASH,
    _ConnPool,
    _add_operator,
    _client,
    _make_app,
    _op_id,
)


class _Pool(_ConnPool):
    """_ConnPool with the executemany method notifications rely on."""

    async def executemany(self, query, args):
        return await self.conn.executemany(query, args)


def _run(coro):
    return asyncio.run(coro)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _snapshot(conn, orgs: list[str]) -> dict[str, int]:
    """Row counts for the ingest-side tables scoped to the fixture orgs."""
    tables = {
        "leads": "SELECT COUNT(*) FROM leads WHERE organization_id = ANY($1::TEXT[])",
        "agents": "SELECT COUNT(*) FROM agents WHERE organization_id = ANY($1::TEXT[])",
        "campaign_lists": (
            "SELECT COUNT(*) FROM campaign_lists WHERE organization_id = ANY($1::TEXT[])"
        ),
        "acquisition": (
            "SELECT COUNT(*) FROM contact_acquisition_events "
            "WHERE organization_id = ANY($1::TEXT[])"
        ),
        "memberships": (
            "SELECT COUNT(*) FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])"
        ),
    }
    return {name: int(await conn.fetchval(sql, orgs)) for name, sql in tables.items()}


async def _mint_key(svc: ApiKeysService, op_id: str, name: str) -> dict:
    return await svc.create_key(op_id, name)


def test_ingest_lead_endpoint_requires_canonical_api_key_and_preserves_behavior():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        extra_orgs: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        old_secret = os.environ.get("INGEST_WEBHOOK_SECRET")
        try:
            os.environ["INGEST_WEBHOOK_SECRET"] = "legacy-shared-secret"
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)

            ingest_user = f"ing-{fx.tag}"
            other_user = f"ing2-{fx.tag}"
            op1 = await _add_operator(conn, fx, ingest_user, org_id=fx.org_id, role="employee")
            op2 = await _add_operator(conn, fx, other_user, org_id=fx.org2_id, role="employee")
            extra_ops.extend([op1, op2])

            key1 = await _mint_key(svc, op1, "phase5f ingest valid")
            key2 = await _mint_key(svc, op2, "phase5f ingest other org")
            revoked = await _mint_key(svc, op1, "phase5f ingest revoked")
            wrong_scope = await _mint_key(svc, op1, "phase5f ingest wrong scope")
            key_ids.extend([key1["id"], key2["id"], revoked["id"], wrong_scope["id"]])
            await svc.revoke_key(revoked["id"], op1)
            await conn.execute(
                "UPDATE operator_api_keys SET scopes = $1 WHERE id = $2",
                '["leads:read"]', wrong_scope["id"],
            )

            # Training sandbox operator with a real approved organization.
            sandbox_org = f"training-sandbox-{fx.tag}"
            extra_orgs.append(sandbox_org)
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) "
                "VALUES ($1,$2,$3,1)",
                sandbox_org, f"Sandbox {sandbox_org}", _now(),
            )
            sandbox_user = f"sandbox-{fx.tag}"
            sandbox_op = await _add_operator(
                conn, fx, sandbox_user, org_id=sandbox_org, role="employee"
            )
            extra_ops.append(sandbox_op)
            sandbox_key = await _mint_key(svc, sandbox_op, "phase5f sandbox")
            key_ids.append(sandbox_key["id"])

            # Inactive operator with a key minted while active.
            inactive_user = f"inactive-{fx.tag}"
            inactive_op = await _add_operator(
                conn, fx, inactive_user, org_id=fx.org_id, role="employee"
            )
            extra_ops.append(inactive_op)
            inactive_key = await _mint_key(svc, inactive_op, "phase5f inactive")
            key_ids.append(inactive_key["id"])
            await conn.execute(
                "UPDATE operators SET is_active = 0 WHERE id = $1", inactive_op
            )

            async with _client(app) as client:
                async def denied(path: str, body: dict, headers: Optional[dict]) -> None:
                    before = await _snapshot(conn, orgs)
                    reset_rate_limits()
                    response = await client.post(path, json=body, headers=headers or {})
                    assert response.status_code == 401, (path, headers, response.text)
                    detail = response.json()["detail"]
                    assert detail["type"].endswith("/auth-failed")
                    assert detail["detail"] == "Invalid, revoked, or expired API key."
                    assert await _snapshot(conn, orgs) == before, (
                        "rejected ingest must not mutate the database", headers
                    )

                path = "/api/webhook/ingest"
                key_headers = {"Authorization": f"Bearer {key1['key']}"}

                # Missing, malformed, invalid, legacy shared-secret, and
                # revoked/wrong-scope keys all fail closed.
                await denied(path, {"address": f"201 Missing {fx.tag}", "source": "Zillow"}, {})
                await denied(
                    path,
                    {"address": f"202 Malformed {fx.tag}", "source": "Zillow"},
                    {"Authorization": "Token abc"},
                )
                await denied(
                    path,
                    {"address": f"203 NonDba {fx.tag}", "source": "Zillow"},
                    {"Authorization": "Bearer not-a-dba-key"},
                )
                await denied(
                    path,
                    {"address": f"204 Legacy {fx.tag}", "source": "Zillow"},
                    {"X-Ingest-Secret": "legacy-shared-secret"},
                )
                await denied(
                    path,
                    {"address": f"205 Forged {fx.tag}", "source": "Zillow"},
                    {"Authorization": "Bearer dba_not_a_real_key"},
                )
                await denied(
                    path,
                    {"address": f"206 Revoked {fx.tag}", "source": "Zillow"},
                    {"Authorization": f"Bearer {revoked['key']}"},
                )
                await denied(
                    path,
                    {"address": f"207 Scope {fx.tag}", "source": "Zillow"},
                    {"Authorization": f"Bearer {wrong_scope['key']}"},
                )
                await denied(
                    path,
                    {"address": f"208 Inactive {fx.tag}", "source": "Zillow"},
                    {"Authorization": f"Bearer {inactive_key['key']}"},
                )
                await denied(
                    path,
                    {"address": f"209 Sandbox {fx.tag}", "source": "Zillow"},
                    {"Authorization": f"Bearer {sandbox_key['key']}"},
                )

                # Live organization approval revocation blocks an existing key.
                await conn.execute(
                    "UPDATE organizations SET is_approved = 0 WHERE id = $1", fx.org_id
                )
                try:
                    await denied(
                        path,
                        {"address": f"210 Pending {fx.tag}", "source": "Zillow"},
                        key_headers,
                    )
                finally:
                    await conn.execute(
                        "UPDATE organizations SET is_approved = 1 WHERE id = $1", fx.org_id
                    )

                # Live demo flag blocks ingestion.
                await conn.execute(
                    "UPDATE organizations SET is_demo = 1 WHERE id = $1", fx.org_id
                )
                try:
                    await denied(
                        path,
                        {"address": f"211 Demo {fx.tag}", "source": "Zillow"},
                        key_headers,
                    )
                finally:
                    await conn.execute(
                        "UPDATE organizations SET is_demo = 0 WHERE id = $1", fx.org_id
                    )

                # Live training restriction / requalification blocks the key;
                # qualifying re-enables it.
                await conn.execute(
                    "UPDATE operators SET training_required = 1, "
                    "training_qualified_at = NULL, "
                    "training_requalification_required = 0 WHERE id = $1",
                    op1,
                )
                await denied(
                    path,
                    {"address": f"212 Trainee {fx.tag}", "source": "Zillow"},
                    key_headers,
                )
                await conn.execute(
                    "UPDATE operators SET training_qualified_at = $1 WHERE id = $2",
                    _now(), op1,
                )
                reset_rate_limits()
                qualified_addr = f"213 Qualified {fx.tag}, Saint Louis, MO 63111"
                ok = await client.post(
                    path,
                    json={"address": qualified_addr, "source": "Zillow"},
                    headers=key_headers,
                )
                assert ok.status_code == 201, ok.text
                await conn.execute(
                    "UPDATE operators SET training_requalification_required = 1 WHERE id = $1",
                    op1,
                )
                await denied(
                    path,
                    {"address": f"214 Requal {fx.tag}", "source": "Zillow"},
                    key_headers,
                )
                await conn.execute(
                    "UPDATE operators SET training_required = 0, "
                    "training_qualified_at = NULL, "
                    "training_requalification_required = 0 WHERE id = $1",
                    op1,
                )

                # Valid bookmarklet ingestion attributes lead, resolved agent
                # and acquisition event to the authenticated operator/org.
                reset_rate_limits()
                address = f"220 Ingest {fx.tag} St, Saint Louis, MO 63111"
                payload = {
                    "source_url": f"https://www.zillow.com/homedetails/{fx.tag}",
                    "address": address,
                    "listed_price": 250000.0,
                    "kanban_stage": "Agent Listing",
                    "source": "Zillow",
                    "lead_source": "Zillow",
                    "agent_name": f"Agent {fx.tag}",
                    "agent_phone": "314-555-0147",
                    "agent_email": f"agent.{fx.tag}@example.com",
                }
                first = await client.post(path, json=payload, headers=key_headers)
                assert first.status_code == 201, first.text
                body = first.json()
                assert body["lead_created"] is True
                assert body["agent_created"] is True
                lead_row = dict(await conn.fetchrow(
                    "SELECT organization_id FROM leads WHERE id = $1", body["lead_id"]
                ))
                assert lead_row["organization_id"] == fx.org_id
                agent_row = dict(await conn.fetchrow(
                    "SELECT organization_id FROM agents WHERE id = $1", body["agent_id"]
                ))
                assert agent_row["organization_id"] == fx.org_id
                acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    body["lead_id"],
                )
                assert acq is not None
                assert acq["organization_id"] == fx.org_id
                assert acq["acquired_by_operator_id"] == op1
                last_used = await conn.fetchval(
                    "SELECT last_used_at FROM operator_api_keys WHERE id = $1", key1["id"]
                )
                assert last_used is not None

                # Duplicate re-delivery is idempotent: same lead, no new agent.
                reset_rate_limits()
                second = await client.post(path, json=payload, headers=key_headers)
                assert second.status_code == 201, second.text
                second_body = second.json()
                assert second_body["lead_id"] == body["lead_id"]
                assert second_body["lead_created"] is False
                assert second_body["agent_id"] == body["agent_id"]
                assert second_body["agent_created"] is False
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE address = $1", address
                ) == 1
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE id = $1", body["agent_id"]
                ) == 1

                # Caller-supplied organization/operator identifiers are never
                # trusted: another org's key stays attributed to that org and
                # operator even when the payload tries to forge org1/op1.
                reset_rate_limits()
                cross_addr = f"221 Cross {fx.tag} St, Saint Louis, MO 63111"
                cross = await client.post(
                    path,
                    json={
                        "address": cross_addr,
                        "source": "Zillow",
                        "organization_id": fx.org_id,
                        "organizationId": fx.org_id,
                        "operator_id": op1,
                        "acquired_by_operator_id": op1,
                    },
                    headers={"Authorization": f"Bearer {key2['key']}"},
                )
                assert cross.status_code == 201, cross.text
                cross_id = cross.json()["lead_id"]
                cross_org = await conn.fetchval(
                    "SELECT organization_id FROM leads WHERE id = $1", cross_id
                )
                assert cross_org == fx.org2_id
                cross_acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    cross_id,
                )
                assert cross_acq["organization_id"] == fx.org2_id
                assert cross_acq["acquired_by_operator_id"] == op2
        finally:
            if old_secret is None:
                os.environ.pop("INGEST_WEBHOOK_SECRET", None)
            else:
                os.environ["INGEST_WEBHOOK_SECRET"] = old_secret
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await conn.execute(
                "UPDATE agents SET list_id = NULL, original_campaign_list_id = NULL "
                "WHERE organization_id = ANY($1::TEXT[])", [*orgs, *extra_orgs],
            )
            await conn.execute(
                "UPDATE leads SET list_id = NULL WHERE organization_id = ANY($1::TEXT[])",
                [*orgs, *extra_orgs],
            )
            await conn.execute(
                "DELETE FROM campaign_lists WHERE organization_id = ANY($1::TEXT[])",
                [*orgs, *extra_orgs],
            )
            await fx.cleanup()
            if extra_ops:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", extra_ops
                )
            if extra_orgs:
                await conn.execute(
                    "DELETE FROM organizations WHERE id = ANY($1::TEXT[])", extra_orgs
                )
            await conn.close()

    _run(run())


def test_directory_agents_endpoint_requires_canonical_api_key_and_preserves_behavior():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        extra_orgs: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        old_secret = os.environ.get("INGEST_WEBHOOK_SECRET")
        try:
            os.environ["INGEST_WEBHOOK_SECRET"] = "legacy-shared-secret"
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)

            op1 = await _add_operator(
                conn, fx, f"dir-{fx.tag}", org_id=fx.org_id, role="employee"
            )
            op2 = await _add_operator(
                conn, fx, f"dir2-{fx.tag}", org_id=fx.org2_id, role="employee"
            )
            extra_ops.extend([op1, op2])

            key1 = await _mint_key(svc, op1, "phase5f directory valid")
            key2 = await _mint_key(svc, op2, "phase5f directory other org")
            revoked = await _mint_key(svc, op1, "phase5f directory revoked")
            wrong_scope = await _mint_key(svc, op2, "phase5f directory wrong scope")
            key_ids.extend([key1["id"], key2["id"], revoked["id"], wrong_scope["id"]])
            await svc.revoke_key(revoked["id"], op1)
            await conn.execute(
                "UPDATE operator_api_keys SET scopes = $1 WHERE id = $2",
                '["reports:read"]', wrong_scope["id"],
            )

            async with _client(app) as client:
                async def denied(headers: Optional[dict], index: int) -> None:
                    body = {
                        "source": "Homes.com",
                        "source_url": f"https://www.homes.com/real-estate-agents/d-{fx.tag}/",
                        "market_city": f"City{index}",
                        "market_state": "MO",
                        "agents": [{
                            "name": f"Denied Agent {index} {fx.tag}",
                            "phone": f"+1314555{index:04d}",
                        }],
                        "organization_id": fx.org_id,
                        "operator_id": op1,
                    }
                    before = await _snapshot(conn, orgs)
                    reset_rate_limits()
                    response = await client.post(
                        "/api/webhook/ingest/directory-agents",
                        json=body,
                        headers=headers or {},
                    )
                    assert response.status_code == 401, (headers, response.text)
                    detail = response.json()["detail"]
                    assert detail["type"].endswith("/auth-failed")
                    assert detail["detail"] == "Invalid, revoked, or expired API key."
                    assert await _snapshot(conn, orgs) == before, (
                        "rejected directory ingest must not mutate the database", headers
                    )

                key_headers = {"Authorization": f"Bearer {key1['key']}"}
                await denied(None, 1)
                await denied({"X-Ingest-Secret": "legacy-shared-secret"}, 2)
                await denied({"Authorization": "Bearer not-a-dba-key"}, 3)
                await denied({"Authorization": "Bearer dba_not_a_real_key"}, 4)
                await denied({"Authorization": f"Bearer {revoked['key']}"}, 5)
                await denied({"Authorization": f"Bearer {wrong_scope['key']}"}, 6)

                # Live restriction mirrors the single-lead endpoint.
                await conn.execute(
                    "UPDATE organizations SET is_demo = 1 WHERE id = $1", fx.org_id
                )
                try:
                    await denied(key_headers, 7)
                finally:
                    await conn.execute(
                        "UPDATE organizations SET is_demo = 0 WHERE id = $1", fx.org_id
                    )

                await conn.execute(
                    "UPDATE operators SET is_active = 0 WHERE id = $1", op1
                )
                await denied(key_headers, 8)
                await conn.execute(
                    "UPDATE operators SET is_active = 1 WHERE id = $1", op1
                )

                # Valid directory batch creates agents in a directory list
                # owned by the authenticated operator's organization.
                directory = {
                    "source": "Homes.com",
                    "source_url": f"https://www.homes.com/real-estate-agents/sl-{fx.tag}/",
                    "market_city": f"Saint Louis {fx.tag}",
                    "market_state": "MO",
                    "agents": [{
                        "name": f"Directory Agent {fx.tag}",
                        "phone": "+13145550199",
                        "brokerage": "Directory Realty",
                        "profile_url": f"https://www.homes.com/agent/{fx.tag}/",
                    }],
                    "organization_id": fx.org2_id,
                    "operator_id": op2,
                }
                reset_rate_limits()
                created = await client.post(
                    "/api/webhook/ingest/directory-agents",
                    json=directory,
                    headers=key_headers,
                )
                assert created.status_code == 201, created.text
                created_body = created.json()
                assert created_body["created"] == 1
                assert created_body["existing"] == 0
                list_id = created_body["list_id"]
                assert list_id
                list_row = await conn.fetchrow(
                    "SELECT organization_id FROM campaign_lists WHERE id = $1", list_id
                )
                assert list_row["organization_id"] == fx.org_id
                agent_id = created_body["results"][0]["agent_id"]
                agent_row = await conn.fetchrow(
                    "SELECT organization_id, list_id FROM agents WHERE id = $1", agent_id
                )
                assert agent_row["organization_id"] == fx.org_id
                assert agent_row["list_id"] == list_id
                acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'agent' AND entity_id = $1",
                    agent_id,
                )
                assert acq is not None
                assert acq["organization_id"] == fx.org_id
                assert acq["acquired_by_operator_id"] == op1
                membership = await conn.fetchrow(
                    "SELECT organization_id FROM campaign_memberships "
                    "WHERE entity_type = 'agent' AND entity_id = $1 AND campaign_list_id = $2",
                    agent_id, list_id,
                )
                assert membership is not None
                assert membership["organization_id"] == fx.org_id

                # Re-posting the same directory page is idempotent: existing
                # agent reported, no duplicate row or new list.
                reset_rate_limits()
                again = await client.post(
                    "/api/webhook/ingest/directory-agents",
                    json=directory,
                    headers=key_headers,
                )
                assert again.status_code == 201, again.text
                again_body = again.json()
                assert again_body["created"] == 0
                assert again_body["existing"] == 1
                assert again_body["results"][0]["agent_id"] == agent_id
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE organization_id = $1",
                    fx.org_id,
                ) == 1
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM campaign_lists WHERE organization_id = $1 "
                    "AND is_directory = 1",
                    fx.org_id,
                ) == 1

                # Another organization's key stays isolated in its own org.
                reset_rate_limits()
                other_directory = dict(
                    directory,
                    market_city=f"Other {fx.tag}",
                    agents=[{
                        "name": f"Other Agent {fx.tag}",
                        "phone": "+13145550299",
                        "brokerage": "Other Realty",
                    }],
                )
                other = await client.post(
                    "/api/webhook/ingest/directory-agents",
                    json=other_directory,
                    headers={"Authorization": f"Bearer {key2['key']}"},
                )
                assert other.status_code == 201, other.text
                other_body = other.json()
                other_agent_id = other_body["results"][0]["agent_id"]
                other_agent_org = await conn.fetchval(
                    "SELECT organization_id FROM agents WHERE id = $1", other_agent_id
                )
                assert other_agent_org == fx.org2_id
                other_list_org = await conn.fetchval(
                    "SELECT organization_id FROM campaign_lists WHERE id = $1",
                    other_body["list_id"],
                )
                assert other_list_org == fx.org2_id
                other_acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'agent' AND entity_id = $1",
                    other_agent_id,
                )
                assert other_acq["organization_id"] == fx.org2_id
                assert other_acq["acquired_by_operator_id"] == op2
        finally:
            if old_secret is None:
                os.environ.pop("INGEST_WEBHOOK_SECRET", None)
            else:
                os.environ["INGEST_WEBHOOK_SECRET"] = old_secret
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await conn.execute(
                "UPDATE agents SET list_id = NULL, original_campaign_list_id = NULL "
                "WHERE organization_id = ANY($1::TEXT[])", [*orgs, *extra_orgs],
            )
            await conn.execute(
                "UPDATE leads SET list_id = NULL WHERE organization_id = ANY($1::TEXT[])",
                [*orgs, *extra_orgs],
            )
            await conn.execute(
                "DELETE FROM campaign_lists WHERE organization_id = ANY($1::TEXT[])",
                [*orgs, *extra_orgs],
            )
            await fx.cleanup()
            if extra_ops:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", extra_ops
                )
            if extra_orgs:
                await conn.execute(
                    "DELETE FROM organizations WHERE id = ANY($1::TEXT[])", extra_orgs
                )
            await conn.close()

    _run(run())
