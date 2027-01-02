"""
backend/test_phase5f_ingest_corrections_db.py

Real-PostgreSQL / ASGI regressions for the Phase 5F.1B.2 independent-review
correction pass:

A. Live departmental authorization
- Agent-only, prospect-only, multi-responsibility, manager, and administrator
  workflows across both bookmarklet ingestion routes.
- API-key creation restricted to live agent acquisition access while existing
  keys remain listable/revocable.
- Live permission revocation on an already-minted key, with generic 401s.
- Payload attempts (kanban_stage Agent Listing / agent fields) cannot bypass
  the route's agent-domain permission.

B. Organization-scoped ingestion deduplication
- Two approved organizations ingest the identical address + source URL and
  receive separate leads/agents/evidence without cross-organization leaks.
- Same-organization retries and concurrent deduplication stay idempotent.
- Directory-agent deduplication is organization-scoped for the same payload.

C. Explicit agent reference authorization
- Valid same-organization explicit agent_id associations are preserved.
- Missing, cross-organization, deleted, and empty references return the same
  opaque 400 before any lead/agent/evidence/membership/notification mutation.

D. Ingestion acquisition-domain authorization
- Agent-only credentials cannot create seller-domain records through the
  lead ingestion API (canonical seller classification), with no mutations.
- Valid agent listing ingestion remains functional for agent-only operators,
  including listings without extracted agent contact details.
- Seller-domain ingestion requires live prospect-domain authorization and is
  linked to the real-time permission state.
- Agent-track payloads matching an existing seller-track ingestion key are
  denied against the existing record's acquisition domain (including during
  concurrent conflict resolution), without returning its id or mutating
  supplementary acquisition evidence.

All denied paths assert a content fingerprint (not just row counts), and
valid paths assert relationship integrity (organization, operator, agent,
campaign-list, membership, and notification ownership).
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import urlparse

import asyncpg
import pytest

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")

from apikeys.service import ApiKeysService
from core.ratelimit import reset_rate_limits
from test_phase2_communication_db import Fixture, _connect, _dsn
from test_phase5f_authorization_db import (
    _ConnPool,
    _add_operator,
    _client,
    _make_app,
    _token,
)


class _Pool(_ConnPool):
    """_ConnPool adapter that also exposes executemany (notifications)."""

    async def executemany(self, query, args):
        return await self.conn.executemany(query, args)


def _run(coro):
    return asyncio.run(coro)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def _mint_key(svc: ApiKeysService, op_id: str, name: str) -> dict:
    return await svc.create_key(op_id, name)


async def _fingerprint(conn, orgs: list[str]) -> dict[str, str]:
    """Content digest across ingest-side tables scoped to the fixture orgs."""
    queries = {
        "leads": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM leads t WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "agents": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM agents t WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "campaign_lists": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM campaign_lists t WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "acquisition": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM contact_acquisition_events t "
            "WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "memberships": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM campaign_memberships t "
            "WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "notifications": (
            "SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t.id)), '') "
            "FROM notifications t WHERE t.organization_id = ANY($1::TEXT[])"
        ),
        "stage_history": (
            "SELECT COALESCE(md5(string_agg(h::text, '|' ORDER BY h.id)), '') "
            "FROM lead_stage_history h JOIN leads l ON l.id = h.lead_id "
            "WHERE l.organization_id = ANY($1::TEXT[])"
        ),
    }
    return {
        name: str(await conn.fetchval(sql, orgs)) for name, sql in queries.items()
    }


async def _cleanup_org_data(conn, fx: Fixture, orgs: list[str]) -> None:
    await conn.execute(
        "UPDATE agents SET list_id = NULL, original_campaign_list_id = NULL "
        "WHERE organization_id = ANY($1::TEXT[])", orgs,
    )
    await conn.execute(
        "UPDATE leads SET list_id = NULL WHERE organization_id = ANY($1::TEXT[])", orgs,
    )
    await conn.execute(
        "DELETE FROM campaign_lists WHERE organization_id = ANY($1::TEXT[])", orgs
    )
    await fx.cleanup()


def _problem_detail(response) -> dict:
    body = response.json()
    return body.get("detail", body)


async def _wait_for_ingest_insert_blocked(conn, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        blocked = await conn.fetchval(
            """
            SELECT COUNT(*) FROM pg_stat_activity
            WHERE datname = current_database()
              AND state = 'active'
              AND wait_event_type IS NOT NULL
              AND query ILIKE '%INSERT INTO leads%'
            """
        )
        if blocked:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(
        "concurrent ingest insert did not block on the uncommitted ingest key"
    )


# ══════════════════════════════════════════════════════════════════════════════
# A. Live departmental authorization
# ══════════════════════════════════════════════════════════════════════════════


def test_departmental_permissions_key_creation_and_live_revocation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        op_ids: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        try:
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)

            accounts = {
                "agent_only": dict(role="employee", prospect=0, agent=1),
                "prospect_only": dict(role="employee", prospect=1, agent=0),
                "multi": dict(role="employee", prospect=1, agent=1),
                "manager_agent": dict(role="manager", prospect=0, agent=1),
                "admin_no_agent": dict(role="admin", prospect=0, agent=0),
            }
            ops: dict[str, str] = {}
            tokens: dict[str, str] = {}
            for label, flags in accounts.items():
                username = f"{label}-{fx.tag}"
                op_id = await _add_operator(
                    conn, fx, username, org_id=fx.org_id,
                    role=flags["role"], prospect=flags["prospect"], agent=flags["agent"],
                )
                op_ids.append(op_id)
                ops[label] = op_id
                tokens[label] = _token(
                    username, org=fx.org_id, role=flags["role"], oid=op_id
                )

            async with _client(app) as client:
                def auth(label: str) -> dict:
                    return {"Authorization": f"Bearer {tokens[label]}"}

                # Prospect-only operator has a pre-existing key (minted while
                # eligible or legacy) and can still inspect/revoke it, but
                # cannot mint new ingestion keys.
                legacy_prospect_key = await _mint_key(
                    svc, ops["prospect_only"], "legacy prospect key"
                )
                key_ids.append(legacy_prospect_key["id"])
                before_keys = await conn.fetchval(
                    "SELECT COUNT(*) FROM operator_api_keys WHERE operator_id = $1",
                    ops["prospect_only"],
                )
                denied_create = await client.post(
                    "/api/api-keys", json={"name": "prospect-only new"},
                    headers=auth("prospect_only"),
                )
                assert denied_create.status_code == 403, denied_create.text
                detail = _problem_detail(denied_create)
                assert detail["type"].endswith("/forbidden")
                assert "agent dialer access" in detail["detail"]
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM operator_api_keys WHERE operator_id = $1",
                    ops["prospect_only"],
                ) == before_keys

                listed = await client.get("/api/api-keys", headers=auth("prospect_only"))
                assert listed.status_code == 200, listed.text
                assert {row["id"] for row in listed.json()} == {legacy_prospect_key["id"]}
                revoked = await client.delete(
                    f"/api/api-keys/{legacy_prospect_key['id']}",
                    headers=auth("prospect_only"),
                )
                assert revoked.status_code == 204, revoked.text

                # Agent-only, multi-responsibility, manager-with-agent, and
                # administrator (canonical bypass) can create ingestion keys.
                created_keys: dict[str, dict] = {}
                for label in ("agent_only", "multi", "manager_agent", "admin_no_agent"):
                    response = await client.post(
                        "/api/api-keys",
                        json={"name": f"phase5f correction {label}"},
                        headers=auth(label),
                    )
                    assert response.status_code == 201, (label, response.text)
                    created_keys[label] = response.json()
                    assert created_keys[label]["key"].startswith("dba_")
                    key_ids.append(created_keys[label]["id"])

                # A second pre-existing key for the prospect-only operator is
                # minted directly through the service to model a credential
                # that existed before the operator lost agent access.
                stale_prospect_key = await _mint_key(
                    svc, ops["prospect_only"], "stale prospect ingest key"
                )
                key_ids.append(stale_prospect_key["id"])

                listing_body = {
                    "source_url": f"https://www.zillow.com/homedetails/perm-{fx.tag}",
                    "address": f"700 Permission {fx.tag} St, Saint Louis, MO 63111",
                    "kanban_stage": "Agent Listing",
                    "source": "Zillow",
                    "agent_name": f"Perm Agent {fx.tag}",
                    "agent_phone": "314-555-0177",
                }
                directory_body = {
                    "source": "Homes.com",
                    "source_url": f"https://www.homes.com/real-estate-agents/perm-{fx.tag}/",
                    "market_city": f"Perm {fx.tag}",
                    "market_state": "MO",
                    "agents": [{
                        "name": f"Perm Directory {fx.tag}",
                        "phone": "+13145550188",
                    }],
                }

                # Payload fields (Agent Listing stage, agent details) cannot
                # bypass the agent-domain permission for a prospect-only key.
                base = await _fingerprint(conn, orgs)
                for path, body in (
                    ("/api/webhook/ingest", listing_body),
                    ("/api/webhook/ingest/directory-agents", directory_body),
                ):
                    reset_rate_limits()
                    response = await client.post(
                        path, json=body,
                        headers={"Authorization": f"Bearer {stale_prospect_key['key']}"},
                    )
                    assert response.status_code == 401, (path, response.text)
                    problem = _problem_detail(response)
                    assert problem["type"].endswith("/auth-failed")
                    assert problem["detail"] == "Invalid, revoked, or expired API key."
                assert await _fingerprint(conn, orgs) == base

                # Legitimate authorized acquisition workflows:
                # agent-only, multi-responsibility, manager-with-agent, admin.
                async def accepted(label: str, key: str, address: str) -> dict:
                    reset_rate_limits()
                    response = await client.post(
                        "/api/webhook/ingest",
                        json={
                            "source_url": f"https://www.zillow.com/homedetails/{address}",
                            "address": address,
                            "kanban_stage": "Agent Listing",
                            "source": "Zillow",
                            "agent_name": f"Agent {address[:18]}",
                            "agent_phone": "314-555-0190",
                        },
                        headers={"Authorization": f"Bearer {key}"},
                    )
                    assert response.status_code == 201, (label, response.text)
                    body = response.json()
                    lead = await conn.fetchrow(
                        "SELECT organization_id, agent_id FROM leads WHERE id = $1",
                        body["lead_id"],
                    )
                    assert lead["organization_id"] == fx.org_id
                    acq = await conn.fetchrow(
                        "SELECT organization_id, acquired_by_operator_id "
                        "FROM contact_acquisition_events "
                        "WHERE entity_type = 'lead' AND entity_id = $1",
                        body["lead_id"],
                    )
                    assert acq["organization_id"] == fx.org_id
                    assert acq["acquired_by_operator_id"] == ops[label]
                    agent = await conn.fetchrow(
                        "SELECT organization_id FROM agents WHERE id = $1", body["agent_id"]
                    )
                    assert agent["organization_id"] == fx.org_id
                    return body

                await accepted(
                    "agent_only", created_keys["agent_only"]["key"],
                    f"710 AgentOnly {fx.tag} St, Saint Louis, MO 63111",
                )
                await accepted(
                    "multi", created_keys["multi"]["key"],
                    f"711 Multi {fx.tag} St, Saint Louis, MO 63111",
                )
                await accepted(
                    "manager_agent", created_keys["manager_agent"]["key"],
                    f"712 Manager {fx.tag} St, Saint Louis, MO 63111",
                )
                await accepted(
                    "admin_no_agent", created_keys["admin_no_agent"]["key"],
                    f"713 Admin {fx.tag} St, Saint Louis, MO 63111",
                )

                # Directory ingestion works for agent-only and multi-domain.
                for idx, label in enumerate(("agent_only", "multi")):
                    reset_rate_limits()
                    response = await client.post(
                        "/api/webhook/ingest/directory-agents",
                        json={
                            "source": "Homes.com",
                            "source_url": (
                                f"https://www.homes.com/real-estate-agents/"
                                f"{label}-{fx.tag}/"
                            ),
                            "market_city": f"Dir {label} {fx.tag}",
                            "market_state": "MO",
                            "agents": [{
                                "name": f"Directory {label} {fx.tag}",
                                "phone": f"+1314555021{idx}",
                            }],
                        },
                        headers={"Authorization": f"Bearer {created_keys[label]['key']}"},
                    )
                    assert response.status_code == 201, (label, response.text)
                    result = response.json()
                    assert result["created"] == 1
                    list_org = await conn.fetchval(
                        "SELECT organization_id FROM campaign_lists WHERE id = $1",
                        result["list_id"],
                    )
                    assert list_org == fx.org_id
                    acq = await conn.fetchrow(
                        "SELECT organization_id, acquired_by_operator_id "
                        "FROM contact_acquisition_events "
                        "WHERE entity_type = 'agent' AND entity_id = $1",
                        result["results"][0]["agent_id"],
                    )
                    assert acq["organization_id"] == fx.org_id
                    assert acq["acquired_by_operator_id"] == ops[label]

                # Live permission revocation invalidates an already-minted key
                # on both routes with zero mutations; restoring access makes
                # the same key valid again.
                await conn.execute(
                    "UPDATE operators SET agent_dialer_access = 0 WHERE id = $1",
                    ops["agent_only"],
                )
                agent_key = created_keys["agent_only"]["key"]
                base = await _fingerprint(conn, orgs)
                for path, body in (
                    (
                        "/api/webhook/ingest",
                        {
                            "address": f"720 Revoked {fx.tag} St, Saint Louis, MO 63111",
                            "source": "Zillow",
                            "agent_name": f"Revoked Agent {fx.tag}",
                            "agent_phone": "314-555-0191",
                        },
                    ),
                    (
                        "/api/webhook/ingest/directory-agents",
                        {
                            "source": "Homes.com",
                            "source_url": f"https://www.homes.com/revoked-{fx.tag}/",
                            "market_city": f"Revoked {fx.tag}",
                            "market_state": "MO",
                            "agents": [{
                                "name": f"Revoked Dir {fx.tag}",
                                "phone": "+13145550300",
                            }],
                        },
                    ),
                ):
                    reset_rate_limits()
                    response = await client.post(
                        path, json=body,
                        headers={"Authorization": f"Bearer {agent_key}"},
                    )
                    assert response.status_code == 401, (path, response.text)
                    problem = _problem_detail(response)
                    assert problem["type"].endswith("/auth-failed")
                    assert problem["detail"] == "Invalid, revoked, or expired API key."
                assert await _fingerprint(conn, orgs) == base

                await conn.execute(
                    "UPDATE operators SET agent_dialer_access = 1 WHERE id = $1",
                    ops["agent_only"],
                )
                await accepted(
                    "agent_only", agent_key,
                    f"721 Restored {fx.tag} St, Saint Louis, MO 63111",
                )
        finally:
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await _cleanup_org_data(conn, fx, orgs)
            if op_ids:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids
                )
            await conn.close()

    _run(run())


# ══════════════════════════════════════════════════════════════════════════════
# B. Organization-scoped ingestion deduplication
# ══════════════════════════════════════════════════════════════════════════════


def test_org_scoped_ingestion_dedup_and_cross_org_isolation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        op_ids: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        pool = None
        try:
            svc = ApiKeysService(conn)
            op1 = await _add_operator(
                conn, fx, f"dedup1-{fx.tag}", org_id=fx.org_id, role="employee"
            )
            op2 = await _add_operator(
                conn, fx, f"dedup2-{fx.tag}", org_id=fx.org2_id, role="employee"
            )
            op_ids.extend([op1, op2])
            key1 = await _mint_key(svc, op1, "dedup org1")
            key2 = await _mint_key(svc, op2, "dedup org2")
            key_ids.extend([key1["id"], key2["id"]])
            h1 = {"Authorization": f"Bearer {key1['key']}"}
            h2 = {"Authorization": f"Bearer {key2['key']}"}

            app = _make_app(_Pool(conn))
            async with _client(app) as client:
                shared_url = f"https://www.zillow.com/homedetails/shared-{fx.tag}"
                shared_address = f"500 Shared {fx.tag} St, Saint Louis, MO 63111"
                listing_payload = {
                    "source_url": shared_url,
                    "address": shared_address,
                    "listed_price": 200000.0,
                    "kanban_stage": "Agent Listing",
                    "source": "Zillow",
                    "agent_name": f"Shared Listing Agent {fx.tag}",
                    "agent_phone": "314-555-0161",
                }
                reset_rate_limits()
                r1 = await client.post("/api/webhook/ingest", json=listing_payload, headers=h1)
                assert r1.status_code == 201, r1.text
                b1 = r1.json()
                assert b1["lead_created"] is True
                reset_rate_limits()
                r2 = await client.post("/api/webhook/ingest", json=listing_payload, headers=h2)
                assert r2.status_code == 201, r2.text
                b2 = r2.json()
                assert b2["lead_created"] is True
                assert b1["lead_id"] != b2["lead_id"]
                assert b1["agent_id"] and b2["agent_id"]
                assert b1["agent_id"] != b2["agent_id"]

                # Each lead/agent/evidence is owned by its caller's org and
                # operator; relationship integrity is verified by content.
                for body, org_id, op_id in ((b1, fx.org_id, op1), (b2, fx.org2_id, op2)):
                    lead = await conn.fetchrow(
                        "SELECT organization_id, agent_id, ingest_key, address, "
                        "kanban_stage, lead_source FROM leads WHERE id = $1",
                        body["lead_id"],
                    )
                    assert lead["organization_id"] == org_id
                    assert lead["agent_id"] == body["agent_id"]
                    assert lead["address"] == shared_address
                    assert lead["ingest_key"]
                    assert lead["kanban_stage"] == "Agent Listing"
                    agent = await conn.fetchrow(
                        "SELECT organization_id, full_name, phone_key "
                        "FROM agents WHERE id = $1",
                        body["agent_id"],
                    )
                    assert agent["organization_id"] == org_id
                    assert agent["full_name"] == f"Shared Listing Agent {fx.tag}"
                    assert agent["phone_key"]
                    lead_acq = await conn.fetchrow(
                        "SELECT organization_id, acquired_by_operator_id, evidence_key "
                        "FROM contact_acquisition_events "
                        "WHERE entity_type = 'lead' AND entity_id = $1",
                        body["lead_id"],
                    )
                    assert lead_acq["organization_id"] == org_id
                    assert lead_acq["acquired_by_operator_id"] == op_id
                    assert lead_acq["evidence_key"] == lead["ingest_key"]
                    agent_acq = await conn.fetchrow(
                        "SELECT organization_id, acquired_by_operator_id "
                        "FROM contact_acquisition_events "
                        "WHERE entity_type = 'agent' AND entity_id = $1",
                        body["agent_id"],
                    )
                    assert agent_acq["organization_id"] == org_id
                    assert agent_acq["acquired_by_operator_id"] == op_id
                    notifications = await conn.fetch(
                        "SELECT organization_id, entity_id, recipient_operator_id "
                        "FROM notifications WHERE entity_id = $1",
                        body["lead_id"],
                    )
                    assert notifications, "expected an in-app ingest notification"
                    assert all(row["organization_id"] == org_id for row in notifications)
                    assert all(row["entity_id"] == body["lead_id"] for row in notifications)
                    memberships = await conn.fetch(
                        "SELECT organization_id FROM campaign_memberships "
                        "WHERE entity_type = 'agent' AND entity_id = $1",
                        body["agent_id"],
                    )
                    assert memberships
                    assert all(row["organization_id"] == org_id for row in memberships)

                # No cross-organization evidence was written for the shared
                # listing/agent identifiers.
                cross_evidence = await conn.fetch(
                    "SELECT organization_id, entity_type, entity_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_id = ANY($1::TEXT[])",
                    [b1["lead_id"], b1["agent_id"], b2["lead_id"], b2["agent_id"]],
                )
                entity_org = {
                    b1["lead_id"]: fx.org_id, b1["agent_id"]: fx.org_id,
                    b2["lead_id"]: fx.org2_id, b2["agent_id"]: fx.org2_id,
                }
                assert all(row["organization_id"] == entity_org[row["entity_id"]]
                           for row in cross_evidence)
                notification_owner = await conn.fetch(
                    "SELECT organization_id, entity_id FROM notifications "
                    "WHERE entity_id = ANY($1::TEXT[])",
                    [b1["lead_id"], b2["lead_id"]],
                )
                assert all(row["organization_id"] == entity_org[row["entity_id"]]
                           for row in notification_owner)
                # Exactly one lead and one scraped agent per organization.
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE address = $1", shared_address
                ) == 2
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE full_name = $1",
                    f"Shared Listing Agent {fx.tag}",
                ) == 2

                # Same-organization retry is idempotent and stays within org1.
                notifications_before = await conn.fetchval(
                    "SELECT COUNT(*) FROM notifications WHERE entity_id = $1",
                    b1["lead_id"],
                )
                reset_rate_limits()
                retry = await client.post(
                    "/api/webhook/ingest", json=listing_payload, headers=h1
                )
                assert retry.status_code == 201, retry.text
                rb = retry.json()
                assert rb["lead_id"] == b1["lead_id"]
                assert rb["lead_created"] is False
                assert rb["agent_id"] == b1["agent_id"]
                assert rb["agent_created"] is False
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE address = $1", shared_address
                ) == 2
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    b1["lead_id"],
                ) == 1
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM notifications WHERE entity_id = $1",
                    b1["lead_id"],
                ) == notifications_before

                # Directory-agent deduplication is also organization-scoped:
                # the identical directory page creates independent agents and
                # directory lists per organization.
                directory = {
                    "source": "Homes.com",
                    "source_url": f"https://www.homes.com/real-estate-agents/shared-{fx.tag}/",
                    "market_city": f"Shared City {fx.tag}",
                    "market_state": "MO",
                    "agents": [{
                        "name": f"Shared Directory Agent {fx.tag}",
                        "phone": "+13145550400",
                    }],
                }
                reset_rate_limits()
                d1 = await client.post(
                    "/api/webhook/ingest/directory-agents", json=directory, headers=h1
                )
                assert d1.status_code == 201, d1.text
                db1 = d1.json()
                reset_rate_limits()
                d2 = await client.post(
                    "/api/webhook/ingest/directory-agents", json=directory, headers=h2
                )
                assert d2.status_code == 201, d2.text
                db2 = d2.json()
                assert db1["created"] == 1 and db2["created"] == 1
                assert db1["existing"] == 0 and db2["existing"] == 0
                assert db1["list_id"] != db2["list_id"]
                assert db1["results"][0]["agent_id"] != db2["results"][0]["agent_id"]
                for body, org_id, op_id in (
                    (db1, fx.org_id, op1), (db2, fx.org2_id, op2)
                ):
                    d_agent_id = body["results"][0]["agent_id"]
                    d_agent = await conn.fetchrow(
                        "SELECT organization_id, list_id FROM agents WHERE id = $1",
                        d_agent_id,
                    )
                    assert d_agent["organization_id"] == org_id
                    assert d_agent["list_id"] == body["list_id"]
                    d_list = await conn.fetchrow(
                        "SELECT organization_id FROM campaign_lists WHERE id = $1",
                        body["list_id"],
                    )
                    assert d_list["organization_id"] == org_id
                    d_acq = await conn.fetchrow(
                        "SELECT organization_id, acquired_by_operator_id "
                        "FROM contact_acquisition_events "
                        "WHERE entity_type = 'agent' AND entity_id = $1",
                        d_agent_id,
                    )
                    assert d_acq["organization_id"] == org_id
                    assert d_acq["acquired_by_operator_id"] == op_id
                    membership = await conn.fetchrow(
                        "SELECT organization_id FROM campaign_memberships "
                        "WHERE entity_type = 'agent' AND entity_id = $1 "
                        "AND campaign_list_id = $2",
                        d_agent_id, body["list_id"],
                    )
                    assert membership["organization_id"] == org_id
                reset_rate_limits()
                d_retry = await client.post(
                    "/api/webhook/ingest/directory-agents", json=directory, headers=h1
                )
                assert d_retry.status_code == 201, d_retry.text
                assert d_retry.json()["existing"] == 1
                assert d_retry.json()["results"][0]["agent_id"] == db1["results"][0]["agent_id"]
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE full_name = $1",
                    f"Shared Directory Agent {fx.tag}",
                ) == 2

            # Concurrent same-organization deduplication through real ASGI
            # with a multi-connection pool so each request has its own conn.
            dsn = _dsn()
            assert dsn, "PostgreSQL DSN required"
            pool = await asyncpg.create_pool(
                dsn, min_size=2, max_size=4, statement_cache_size=0
            )
            pool_app = _make_app(pool)
            concurrent_address = f"501 Concurrent {fx.tag} St, Saint Louis, MO 63111"
            concurrent_payload = {
                "source_url": (
                    f"https://www.zillow.com/homedetails/concurrent-{fx.tag}"
                ),
                "address": concurrent_address,
                "kanban_stage": "Agent Listing",
                "source": "Zillow",
                "agent_id": b1["agent_id"],
            }
            reset_rate_limits()
            async with _client(pool_app) as client:
                responses = await asyncio.gather(
                    client.post("/api/webhook/ingest", json=concurrent_payload, headers=h1),
                    client.post("/api/webhook/ingest", json=concurrent_payload, headers=h1),
                )
            assert [r.status_code for r in responses] == [201, 201], [
                r.text for r in responses
            ]
            bodies = [r.json() for r in responses]
            assert bodies[0]["lead_id"] == bodies[1]["lead_id"]
            assert sorted(body["lead_created"] for body in bodies) == [False, True]
            concurrent_lead_id = bodies[0]["lead_id"]
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM leads WHERE address = $1", concurrent_address
            ) == 1
            lead_row = await conn.fetchrow(
                "SELECT organization_id, agent_id, ingest_key FROM leads WHERE id = $1",
                concurrent_lead_id,
            )
            assert lead_row["organization_id"] == fx.org_id
            assert lead_row["agent_id"] == b1["agent_id"]
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM contact_acquisition_events "
                "WHERE entity_type = 'lead' AND entity_id = $1",
                concurrent_lead_id,
            ) == 1
            conc_notifications = await conn.fetch(
                "SELECT organization_id, recipient_operator_id FROM notifications "
                "WHERE entity_id = $1",
                concurrent_lead_id,
            )
            assert conc_notifications
            assert all(row["organization_id"] == fx.org_id for row in conc_notifications)
            assert len({row["recipient_operator_id"] for row in conc_notifications}) == len(
                conc_notifications
            )

            # Database-level uniqueness is per organization: an insert for the
            # same ingest_key in the other organization succeeds, while a
            # duplicate within the same organization is rejected.
            shared_ingest_key = lead_row["ingest_key"]
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM leads WHERE ingest_key = $1", shared_ingest_key
            ) == 1
            with pytest.raises(asyncpg.UniqueViolationError):
                await conn.execute(
                    """
                    INSERT INTO leads (id, address, kanban_stage, created_at, updated_at,
                                       organization_id, ingest_key)
                    VALUES ($1, $2, 'Agent Listing', $3, $3, $4, $5)
                    """,
                    f"dup-{fx.tag}", f"Dupe {fx.tag}", _now(), fx.org_id, shared_ingest_key,
                )
        finally:
            if pool is not None:
                await pool.close()
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await _cleanup_org_data(conn, fx, orgs)
            if op_ids:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids
                )
            await conn.close()

    _run(run())


# ══════════════════════════════════════════════════════════════════════════════
# C. Explicit agent reference authorization
# ══════════════════════════════════════════════════════════════════════════════


def test_explicit_agent_reference_authorization():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        op_ids: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        try:
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)
            op1 = await _add_operator(
                conn, fx, f"ref1-{fx.tag}", org_id=fx.org_id, role="employee"
            )
            op2 = await _add_operator(
                conn, fx, f"ref2-{fx.tag}", org_id=fx.org2_id, role="employee"
            )
            op_ids.extend([op1, op2])
            key1 = await _mint_key(svc, op1, "ref org1")
            key2 = await _mint_key(svc, op2, "ref org2")
            key_ids.extend([key1["id"], key2["id"]])
            h1 = {"Authorization": f"Bearer {key1['key']}"}
            h2 = {"Authorization": f"Bearer {key2['key']}"}

            agent1 = f"agent-ref1-{fx.tag}"
            agent2 = f"agent-ref2-{fx.tag}"
            for agent_id, org_id, name in (
                (agent1, fx.org_id, f"Ref Agent One {fx.tag}"),
                (agent2, fx.org2_id, f"Ref Agent Two {fx.tag}"),
            ):
                await conn.execute(
                    """
                    INSERT INTO agents (
                        id, full_name, phone, phone_type, created_at,
                        updated_at, source, organization_id, connection_status,
                        is_scraped
                    ) VALUES ($1,$2,$3,'direct',$4,$4,'manual',$5,'Cold',1)
                    """,
                    agent_id, name, "314-555-0181", _now(), org_id,
                )

            async with _client(app) as client:
                # Valid same-organization explicit agent reference creates a
                # lead associated with that agent without creating a new one.
                reset_rate_limits()
                valid_address = f"800 ValidRef {fx.tag} St, Saint Louis, MO 63111"
                valid = await client.post(
                    "/api/webhook/ingest",
                    json={
                        "source_url": f"https://www.zillow.com/homedetails/ref-{fx.tag}",
                        "address": valid_address,
                        "kanban_stage": "Agent Listing",
                        "source": "Zillow",
                        "agent_id": agent1,
                    },
                    headers=h1,
                )
                assert valid.status_code == 201, valid.text
                vb = valid.json()
                assert vb["agent_id"] == agent1
                assert vb["lead_created"] is True
                assert vb["agent_created"] is False
                lead = await conn.fetchrow(
                    "SELECT organization_id, agent_id FROM leads WHERE id = $1",
                    vb["lead_id"],
                )
                assert lead["organization_id"] == fx.org_id
                assert lead["agent_id"] == agent1
                lead_acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    vb["lead_id"],
                )
                assert lead_acq["organization_id"] == fx.org_id
                assert lead_acq["acquired_by_operator_id"] == op1
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE organization_id = $1",
                    fx.org_id,
                ) == 1

                # Cross-organization, missing, deleted, and empty references
                # are rejected with the same opaque problem before any
                # mutation — even when the payload also carries new scraped
                # agent details that would otherwise trigger resolution.
                async def rejected(
                    headers: dict, agent_ref: str, address: str, *, extra: Optional[dict] = None
                ) -> dict:
                    payload = {
                        "source_url": f"https://www.zillow.com/homedetails/{address}",
                        "address": address,
                        "kanban_stage": "Agent Listing",
                        "source": "Zillow",
                        "agent_id": agent_ref,
                        "agent_name": f"Should Not Resolve {fx.tag}",
                        "agent_phone": "314-555-0182",
                    }
                    if extra:
                        payload.update(extra)
                    before = await _fingerprint(conn, orgs)
                    reset_rate_limits()
                    response = await client.post(
                        "/api/webhook/ingest", json=payload, headers=headers
                    )
                    assert response.status_code == 400, (agent_ref, response.text)
                    problem = _problem_detail(response)
                    assert problem["type"].endswith("/invalid-agent-reference")
                    assert problem["title"] == "Invalid Agent Reference"
                    assert (
                        problem["detail"]
                        == "The referenced agent is not available in this organization."
                    )
                    assert agent1 not in response.text and agent2 not in response.text
                    assert await _fingerprint(conn, orgs) == before
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM leads WHERE address = $1", address
                    ) == 0
                    return problem

                cross_problem = await rejected(
                    h2, agent1,
                    f"801 CrossRef {fx.tag} St, Saint Louis, MO 63111",
                )
                missing_problem = await rejected(
                    h1, f"missing-agent-{fx.tag}",
                    f"802 MissingRef {fx.tag} St, Saint Louis, MO 63111",
                )
                assert cross_problem == missing_problem

                # Empty-string reference is rejected the same way.
                await rejected(
                    h1, "",
                    f"803 EmptyRef {fx.tag} St, Saint Louis, MO 63111",
                )

                # Soft-deleted (ineligible) same-organization agent is rejected.
                await conn.execute(
                    "UPDATE agents SET deleted_at = $1 WHERE id = $2", _now(), agent1
                )
                try:
                    await rejected(
                        h1, agent1,
                        f"804 DeletedRef {fx.tag} St, Saint Louis, MO 63111",
                    )
                finally:
                    await conn.execute(
                        "UPDATE agents SET deleted_at = NULL WHERE id = $1", agent1
                    )
                # Still exactly the two fixture agents; no rejected payload
                # created leads, agents, evidence, memberships, or notifications.
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE full_name = $1",
                    f"Should Not Resolve {fx.tag}",
                ) == 0
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE organization_id = ANY($1::TEXT[])",
                    orgs,
                ) == 1
        finally:
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await _cleanup_org_data(conn, fx, orgs)
            await conn.execute(
                "DELETE FROM agents WHERE id = ANY($1::TEXT[])",
                [f"agent-ref1-{fx.tag}", f"agent-ref2-{fx.tag}"],
            )
            if op_ids:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids
                )
            await conn.close()

    _run(run())


# ══════════════════════════════════════════════════════════════════════════════
# D. Ingestion acquisition-domain authorization
# ══════════════════════════════════════════════════════════════════════════════

CANONICAL_ACQUISITION_TRACK_SQL = """
    SELECT CASE
        WHEN COALESCE(l.buyer_intent, 0) = 1
          OR COALESCE(cl.is_buyer_list, 0) = 1 THEN 'excluded'
        WHEN l.kanban_stage = 'Agent Listing'
          OR l.lead_source IN ('Zillow', 'Agent Listing')
          OR l.agent_id IS NOT NULL THEN 'listing'
        ELSE 'seller'
    END
    FROM leads l
    LEFT JOIN campaign_lists cl ON cl.id = l.list_id
    WHERE l.id = $1
"""


def test_ingestion_domain_authorization_blocks_seller_domain_payloads():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        op_ids: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        try:
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)

            accounts = {
                "agent_only": dict(role="employee", prospect=0, agent=1),
                "multi": dict(role="employee", prospect=1, agent=1),
            }
            ops: dict[str, str] = {}
            keys: dict[str, str] = {}
            for label, flags in accounts.items():
                username = f"domain-{label}-{fx.tag}"
                op_id = await _add_operator(
                    conn, fx, username, org_id=fx.org_id,
                    role=flags["role"], prospect=flags["prospect"], agent=flags["agent"],
                )
                op_ids.append(op_id)
                ops[label] = op_id
                minted = await _mint_key(svc, op_id, f"domain {label}")
                key_ids.append(minted["id"])
                keys[label] = minted["key"]

            async with _client(app) as client:
                def headers(label: str) -> dict:
                    return {"Authorization": f"Bearer {keys[label]}"}

                seller_payloads = [
                    {
                        "source_url": f"https://www.zillow.com/homedetails/seller-a-{fx.tag}",
                        "address": f"900 SellerA {fx.tag} St, Saint Louis, MO 63111",
                        "owner_name": "Seller One",
                        "owner_phone": "314-555-0201",
                    },
                    {
                        "source_url": f"https://www.zillow.com/homedetails/seller-b-{fx.tag}",
                        "address": f"901 SellerB {fx.tag} St, Saint Louis, MO 63111",
                        "kanban_stage": "Ingested",
                        "lead_source": "Referral",
                        "owner_name": "Seller Two",
                        "owner_phone": "314-555-0202",
                    },
                    {
                        "source_url": f"https://www.zillow.com/homedetails/seller-c-{fx.tag}",
                        "address": f"902 SellerC {fx.tag} St, Saint Louis, MO 63111",
                        "owner_name": "Seller Three",
                        "owner_phone": "314-555-0203",
                        "agent_name": f"Unusable Agent Name {fx.tag}",
                    },
                ]

                # Agent-only credentials must not create seller-domain records.
                # Every variant lands on the canonical seller track when it is
                # not an Agent Listing / listing source / agent-associated row.
                base = await _fingerprint(conn, orgs)
                for payload in seller_payloads:
                    reset_rate_limits()
                    response = await client.post(
                        "/api/webhook/ingest", json=payload, headers=headers("agent_only")
                    )
                    assert response.status_code == 403, (payload, response.text)
                    problem = _problem_detail(response)
                    assert problem["type"].endswith("/forbidden")
                    assert problem["status"] == 403
                    assert "prospect dialer access" in problem["detail"]
                    assert await _fingerprint(conn, orgs) == base
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM leads WHERE address = $1",
                        payload["address"],
                    ) == 0

                # Valid agent listing ingestion remains functional for
                # agent-only operators, including a legitimate property
                # listing where no agent contact information was extracted.
                reset_rate_limits()
                listing_address = f"910 Listing {fx.tag} St, Saint Louis, MO 63111"
                listing = await client.post(
                    "/api/webhook/ingest",
                    json={
                        "source_url": (
                            f"https://www.zillow.com/homedetails/listing-{fx.tag}"
                        ),
                        "address": listing_address,
                        "listed_price": 250000.0,
                        "kanban_stage": "Agent Listing",
                        "source": "Zillow",
                    },
                    headers=headers("agent_only"),
                )
                assert listing.status_code == 201, listing.text
                listing_body = listing.json()
                assert listing_body["lead_created"] is True
                assert listing_body["agent_id"] is None
                listing_row = await conn.fetchrow(
                    "SELECT organization_id, kanban_stage, lead_source, agent_id "
                    "FROM leads WHERE id = $1",
                    listing_body["lead_id"],
                )
                assert listing_row["organization_id"] == fx.org_id
                assert listing_row["kanban_stage"] == "Agent Listing"
                assert listing_row["lead_source"] == "Zillow"
                assert listing_row["agent_id"] is None
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, listing_body["lead_id"]
                ) == "listing"

                # Multi-responsibility operator with live prospect access may
                # use seller-domain ingestion; the result is canonically a
                # seller record attributed to the authenticated identity.
                reset_rate_limits()
                seller_payload = seller_payloads[0]
                seller = await client.post(
                    "/api/webhook/ingest",
                    json=seller_payload,
                    headers=headers("multi"),
                )
                assert seller.status_code == 201, seller.text
                seller_body = seller.json()
                assert seller_body["lead_created"] is True
                seller_row = await conn.fetchrow(
                    "SELECT organization_id, kanban_stage, lead_source, agent_id "
                    "FROM leads WHERE id = $1",
                    seller_body["lead_id"],
                )
                assert seller_row["organization_id"] == fx.org_id
                assert seller_row["kanban_stage"] == "Ingested"
                assert seller_row["lead_source"] is None
                assert seller_row["agent_id"] is None
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, seller_body["lead_id"]
                ) == "seller"
                seller_acq = await conn.fetchrow(
                    "SELECT organization_id, acquired_by_operator_id "
                    "FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    seller_body["lead_id"],
                )
                assert seller_acq["organization_id"] == fx.org_id
                assert seller_acq["acquired_by_operator_id"] == ops["multi"]

                # Live revocation of prospect access blocks seller-domain
                # ingestion even while agent access and the key remain valid.
                await conn.execute(
                    "UPDATE operators SET prospect_dialer_access = 0 WHERE id = $1",
                    ops["multi"],
                )
                base = await _fingerprint(conn, orgs)
                for payload in (
                    seller_payloads[1],
                    # Re-delivery of the existing seller row must not modify it.
                    seller_payloads[0],
                ):
                    reset_rate_limits()
                    denied = await client.post(
                        "/api/webhook/ingest", json=payload, headers=headers("multi")
                    )
                    assert denied.status_code == 403, (payload, denied.text)
                    problem = _problem_detail(denied)
                    assert problem["type"].endswith("/forbidden")
                    assert problem["status"] == 403
                    assert "prospect dialer access" in problem["detail"]
                    assert await _fingerprint(conn, orgs) == base

                # Restoring prospect access allows seller-domain ingestion
                # again, proving the check uses live departmental state.
                await conn.execute(
                    "UPDATE operators SET prospect_dialer_access = 1 WHERE id = $1",
                    ops["multi"],
                )
                reset_rate_limits()
                restored = await client.post(
                    "/api/webhook/ingest",
                    json=seller_payloads[1],
                    headers=headers("multi"),
                )
                assert restored.status_code == 201, restored.text
                restored_body = restored.json()
                assert restored_body["lead_created"] is True
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, restored_body["lead_id"]
                ) == "seller"
        finally:
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await _cleanup_org_data(conn, fx, orgs)
            if op_ids:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids
                )
            await conn.close()

    _run(run())


def test_cross_track_ingest_conflict_authorization():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        op_ids: list[str] = []
        key_ids: list[str] = []
        orgs = [fx.org_id, fx.org2_id]
        pool = None
        tx_conn = None
        try:
            app = _make_app(_Pool(conn))
            svc = ApiKeysService(conn)
            accounts = {
                "multi": dict(
                    org_id=fx.org_id, role="employee", prospect=1, agent=1
                ),
                "agent_only": dict(
                    org_id=fx.org_id, role="employee", prospect=0, agent=1
                ),
                "agent_only_org2": dict(
                    org_id=fx.org2_id, role="employee", prospect=0, agent=1
                ),
            }
            ops: dict[str, str] = {}
            keys: dict[str, str] = {}
            for label, cfg in accounts.items():
                username = f"cross-{label}-{fx.tag}"
                op_id = await _add_operator(
                    conn, fx, username, org_id=cfg["org_id"],
                    role=cfg["role"], prospect=cfg["prospect"], agent=cfg["agent"],
                )
                op_ids.append(op_id)
                ops[label] = op_id
                minted = await _mint_key(svc, op_id, f"cross {label}")
                key_ids.append(minted["id"])
                keys[label] = minted["key"]

            async with _client(app) as client:
                def headers(label: str) -> dict:
                    return {"Authorization": f"Bearer {keys[label]}"}

                seller_url = f"https://www.zillow.com/homedetails/cross-seller-{fx.tag}"
                seller_address = (
                    f"920 CrossSeller {fx.tag} St, Saint Louis, MO 63111"
                )
                seller_payload = {
                    "source_url": seller_url,
                    "address": seller_address,
                    "owner_name": "Cross Track Seller",
                    "owner_phone": "314-555-0301",
                }
                reset_rate_limits()
                seller_resp = await client.post(
                    "/api/webhook/ingest",
                    json=seller_payload,
                    headers=headers("multi"),
                )
                assert seller_resp.status_code == 201, seller_resp.text
                seller_body = seller_resp.json()
                seller_id = seller_body["lead_id"]
                assert seller_body["lead_created"] is True
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, seller_id
                ) == "seller"
                seller_events_before = await conn.fetchval(
                    "SELECT COUNT(*) FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    seller_id,
                )
                assert seller_events_before == 1

                cross_track_payloads = [
                    {
                        "source_url": seller_url,
                        "address": seller_address,
                        "kanban_stage": "Agent Listing",
                        "source": "Zillow",
                    },
                    {
                        "source_url": seller_url,
                        "address": seller_address,
                        "kanban_stage": "Agent Listing",
                        "source": "Zillow",
                        "agent_name": f"Cross Track Agent {fx.tag}",
                        "agent_phone": "314-555-0302",
                    },
                    {
                        "source_url": seller_url,
                        "address": seller_address,
                        "lead_source": "Zillow",
                    },
                ]
                base = await _fingerprint(conn, orgs)
                for payload in cross_track_payloads:
                    reset_rate_limits()
                    denied = await client.post(
                        "/api/webhook/ingest",
                        json=payload,
                        headers=headers("agent_only"),
                    )
                    assert denied.status_code == 403, (payload, denied.text)
                    problem = _problem_detail(denied)
                    assert problem["type"].endswith("/forbidden")
                    assert problem["status"] == 403
                    assert "prospect dialer access" in problem["detail"]
                    assert seller_id not in denied.text
                    assert await _fingerprint(conn, orgs) == base
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM leads "
                        "WHERE organization_id = $1 AND address = $2",
                        fx.org_id, seller_address,
                    ) == 1
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM contact_acquisition_events "
                        "WHERE entity_type = 'lead' AND entity_id = $1",
                        seller_id,
                    ) == seller_events_before
                    assert await conn.fetchval(
                        "SELECT COUNT(*) FROM agents "
                        "WHERE organization_id = $1 AND full_name = $2",
                        fx.org_id, f"Cross Track Agent {fx.tag}",
                    ) == 0

                # Legitimate same-track retries remain idempotent.
                reset_rate_limits()
                seller_retry = await client.post(
                    "/api/webhook/ingest",
                    json=seller_payload,
                    headers=headers("multi"),
                )
                assert seller_retry.status_code == 201, seller_retry.text
                seller_retry_body = seller_retry.json()
                assert seller_retry_body["lead_id"] == seller_id
                assert seller_retry_body["lead_created"] is False
                assert await _fingerprint(conn, orgs) == base

                listing_payload = {
                    "source_url": (
                        f"https://www.zillow.com/homedetails/cross-listing-{fx.tag}"
                    ),
                    "address": (
                        f"921 CrossListing {fx.tag} St, Saint Louis, MO 63111"
                    ),
                    "kanban_stage": "Agent Listing",
                    "source": "Zillow",
                }
                reset_rate_limits()
                listing_first = await client.post(
                    "/api/webhook/ingest",
                    json=listing_payload,
                    headers=headers("agent_only"),
                )
                assert listing_first.status_code == 201, listing_first.text
                listing_body = listing_first.json()
                assert listing_body["lead_created"] is True
                after_listing = await _fingerprint(conn, orgs)
                reset_rate_limits()
                listing_retry = await client.post(
                    "/api/webhook/ingest",
                    json=listing_payload,
                    headers=headers("agent_only"),
                )
                assert listing_retry.status_code == 201, listing_retry.text
                listing_retry_body = listing_retry.json()
                assert listing_retry_body["lead_id"] == listing_body["lead_id"]
                assert listing_retry_body["lead_created"] is False
                assert await _fingerprint(conn, orgs) == after_listing

                # Organization isolation: the same agent-track payload in
                # another organization creates a separate listing lead and does
                # not resolve the first organization's seller record.
                reset_rate_limits()
                org2_resp = await client.post(
                    "/api/webhook/ingest",
                    json=cross_track_payloads[0],
                    headers=headers("agent_only_org2"),
                )
                assert org2_resp.status_code == 201, org2_resp.text
                org2_body = org2_resp.json()
                assert org2_body["lead_created"] is True
                assert org2_body["lead_id"] != seller_id
                assert await conn.fetchval(
                    "SELECT organization_id FROM leads WHERE id = $1",
                    org2_body["lead_id"],
                ) == fx.org2_id
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, org2_body["lead_id"]
                ) == "listing"
                assert await conn.fetchval(
                    "SELECT organization_id FROM leads WHERE id = $1", seller_id
                ) == fx.org_id
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE address = $1",
                    seller_address,
                ) == 2
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, seller_id
                ) == "seller"

            # Concurrent conflict resolution: an uncommitted seller row is
            # invisible to the initial existence check, so the agent-track
            # request must be re-authorized when its INSERT resolves the
            # conflict after the seller transaction commits.
            dsn = _dsn()
            assert dsn, "PostgreSQL DSN required"
            pool = await asyncpg.create_pool(
                dsn, min_size=2, max_size=4, statement_cache_size=0
            )
            pool_app = _make_app(pool)
            concurrent_url = (
                f"https://www.zillow.com/homedetails/cross-concurrent-{fx.tag}"
            )
            concurrent_address = (
                f"922 CrossConcurrent {fx.tag} St, Saint Louis, MO 63111"
            )
            concurrent_seller_id = f"cross-seller-{fx.tag}"
            concurrent_agent_name = f"Cross Concurrent Agent {fx.tag}"
            concurrent_agent_email = (
                f"cross-concurrent-agent-{fx.tag}@example.com"
            )
            concurrent_agent_phone = "314-555-0399"
            concurrent_ingest_key = hashlib.sha256(
                (
                    f"{' '.join(concurrent_address.strip().lower().split())}"
                    f"|{concurrent_url}"
                ).encode()
            ).hexdigest()
            pre_concurrent = await _fingerprint(conn, orgs)
            tx_conn = await _connect()
            tx = tx_conn.transaction()
            await tx.start()
            committed = False
            try:
                await tx_conn.execute(
                    """
                    INSERT INTO leads (
                        id, address, source_url, kanban_stage, lead_source,
                        agent_id, created_at, updated_at, organization_id,
                        ingest_key
                    ) VALUES ($1, $2, $3, 'Ingested', NULL, NULL, $4, $4, $5, $6)
                    """,
                    concurrent_seller_id, concurrent_address, concurrent_url,
                    _now(), fx.org_id, concurrent_ingest_key,
                )
                expected_seller_row = dict(await tx_conn.fetchrow(
                    "SELECT acquisition_method, acquisition_source, "
                    "acquired_by_operator_id, acquisition_metadata, acquired_at, "
                    "referring_operator_id, referring_external, kanban_stage, "
                    "lead_source, agent_id FROM leads WHERE id = $1",
                    concurrent_seller_id,
                ))
                concurrent_payload = {
                    "source_url": concurrent_url,
                    "address": concurrent_address,
                    "kanban_stage": "Agent Listing",
                    "source": "Zillow",
                    "agent_name": concurrent_agent_name,
                    "agent_email": concurrent_agent_email,
                    "agent_phone": concurrent_agent_phone,
                }
                async with _client(pool_app) as client:
                    reset_rate_limits()
                    task = asyncio.create_task(client.post(
                        "/api/webhook/ingest",
                        json=concurrent_payload,
                        headers={
                            "Authorization": f"Bearer {keys['agent_only']}",
                        },
                    ))
                    try:
                        await _wait_for_ingest_insert_blocked(conn)
                        await tx.commit()
                        committed = True
                    except Exception:
                        await tx.rollback()
                        task.cancel()
                        raise
                    denied = await task
                assert denied.status_code == 403, denied.text
                problem = _problem_detail(denied)
                assert problem["type"].endswith("/forbidden")
                assert problem["status"] == 403
                assert "prospect dialer access" in problem["detail"]
                assert concurrent_seller_id not in denied.text
                seller_row_after = dict(await conn.fetchrow(
                    "SELECT acquisition_method, acquisition_source, "
                    "acquired_by_operator_id, acquisition_metadata, acquired_at, "
                    "referring_operator_id, referring_external, kanban_stage, "
                    "lead_source, agent_id FROM leads WHERE id = $1",
                    concurrent_seller_id,
                ))
                assert seller_row_after == expected_seller_row
                assert await conn.fetchval(
                    CANONICAL_ACQUISITION_TRACK_SQL, concurrent_seller_id
                ) == "seller"
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE address = $1",
                    concurrent_address,
                ) == 1
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM contact_acquisition_events "
                    "WHERE entity_type = 'lead' AND entity_id = $1",
                    concurrent_seller_id,
                ) == 0
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM lead_stage_history WHERE lead_id = $1",
                    concurrent_seller_id,
                ) == 0
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM notifications WHERE entity_id = $1",
                    concurrent_seller_id,
                ) == 0
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents "
                    "WHERE organization_id = $1 AND full_name = $2",
                    fx.org_id, f"Cross Track Agent {fx.tag}",
                ) == 0
                # The denied request carried scraped-agent contact details,
                # which would have created an agent, campaign list,
                # acquisition evidence, and membership before the blocked
                # lead insert. None of those mutations may persist.
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM agents "
                    "WHERE organization_id = $1 AND (full_name = $2 OR email = $3)",
                    fx.org_id, concurrent_agent_name, concurrent_agent_email,
                ) == 0
                post_concurrent = await _fingerprint(conn, orgs)
                assert {
                    key: value
                    for key, value in post_concurrent.items()
                    if key != "leads"
                } == {
                    key: value
                    for key, value in pre_concurrent.items()
                    if key != "leads"
                }
            finally:
                if not committed:
                    try:
                        await tx.rollback()
                    except Exception:
                        pass
        finally:
            if tx_conn is not None:
                await tx_conn.close()
            if pool is not None:
                await pool.close()
            if key_ids:
                await conn.execute(
                    "DELETE FROM operator_api_keys WHERE id = ANY($1::TEXT[])", key_ids
                )
            await _cleanup_org_data(conn, fx, orgs)
            if op_ids:
                await conn.execute(
                    "DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids
                )
            await conn.close()

    _run(run())
