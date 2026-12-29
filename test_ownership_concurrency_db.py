"""
backend/test_ownership_concurrency_db.py

Real-database integration tests for relationship ownership, contact-level
dialer reservations, follow-up attribution, and ownership-aware SMS inbox
routing.

These tests run against PostgreSQL whenever DATABASE_URL is reachable (the
local dev stack uses DOTENV_FILE=.env.test -> testdb). In CI without a
database they skip cleanly so the mocked unit suite still passes everywhere.
They intentionally exercise genuine concurrent allocation with two asyncpg
connections rather than sequential calls against a fake DB.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def _configure_test_environment() -> None:
    """
    Force app modules to load .env.test (never .env / production) before any
    db.connection import calls load_dotenv. If .env.test is absent, poison
    DATABASE_URL so tests skip instead of touching production.
    """
    env_path = ROOT / ".env.test"
    dsn = None
    if env_path.exists():
        # Local/dev runs always target the Docker test DB — never whatever
        # DATABASE_URL another test module's .env import may have populated.
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("DATABASE_URL="):
                dsn = line.split("=", 1)[1].strip()
                break
    elif os.getenv("RUN_DB_INTEGRATION_TESTS") == "1":
        # Opt-in CI path: only when the environment explicitly enables DB
        # integration tests (prevents accidentally touching production from a
        # developer .env file).
        dsn = os.getenv("DATABASE_URL") or None
    if dsn:
        os.environ["DOTENV_FILE"] = ".env.test"
        os.environ["DATABASE_URL"] = dsn
        os.environ.setdefault("DB_SSL", "disable")
        # Tests explicitly identify as the test environment; the DB target
        # guard still refuses production-like or ambiguous hosts/databases.
        os.environ.setdefault("APP_ENV", "test")
    else:
        os.environ["DATABASE_URL"] = ""


_configure_test_environment()

import asyncpg  # noqa: E402
import pytest  # noqa: E402

from agents.service import AgentService  # noqa: E402
from buyers.service import BuyerService  # noqa: E402
from core.ownership import (  # noqa: E402
    ENTITY_AGENT,
    ENTITY_BUYER,
    OwnershipForbiddenError,
    OwnershipTargetInvalidError,
)
from dialer.service import DialerQueueService  # noqa: E402
from events.schemas import CreateEventRequest, UpdateEventRequest  # noqa: E402
from events.service import EventService  # noqa: E402
from sms.service import SmsService  # noqa: E402


def _dsn() -> str | None:
    dsn = os.getenv("DATABASE_URL")
    return dsn or None


async def _connect() -> asyncpg.Connection:
    dsn = _dsn()
    if not dsn:
        pytest.skip("DATABASE_URL not configured; skipping PostgreSQL integration test")
    # Fail closed before any connection attempt: missing/misconfigured APP_ENV
    # or a production-looking target must never be reached by test fixtures.
    from db.environment import assert_safe_database_environment

    assert_safe_database_environment("write")
    try:
        return await asyncpg.connect(dsn, statement_cache_size=0, timeout=4)
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"PostgreSQL unreachable: {exc}")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Fixture:
    """Creates a unique org, operators, and contacts, cleaned up afterwards."""

    def __init__(self, conn: asyncpg.Connection):
        self.conn = conn
        self.tag = uuid.uuid4().hex[:8]
        self.org_id = f"org-{self.tag}"
        self.org2_id = f"org2-{self.tag}"
        self.list_id = f"list-{self.tag}"
        self.operator_ids = {}

    async def setup(self, operator_specs=None):
        now = _now()
        for org_id in (self.org_id, self.org2_id):
            await self.conn.execute(
                "INSERT INTO organizations (id, name, created_at) VALUES ($1, $2, $3)",
                org_id, f"Org {org_id}", now,
            )
        await self.conn.execute(
            """
            INSERT INTO campaign_lists (id, name, created_at, organization_id)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (id) DO NOTHING
            """,
            self.list_id, f"Campaign {self.tag}", now, self.org_id,
        )
        specs = operator_specs or [
            ("rep-a", self.org_id, "employee"),
            ("rep-b", self.org_id, "employee"),
            ("mgr", self.org_id, "manager"),
            ("admin", self.org_id, "admin"),
            ("other", self.org2_id, "employee"),
        ]
        for username, org_id, role in specs:
            op_id = f"op-{username}-{self.tag}"
            self.operator_ids[username] = op_id
            await self.conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name,
                    last_name, role, organization_id, is_active,
                    prospect_dialer_access, agent_dialer_access,
                    buyer_dialer_access
                ) VALUES ($1, $2, 'x', $3, $4, $5, $6, $7, 1, 1, 1, 1)
                """,
                op_id,
                f"{username}-{self.tag}",
                now,
                username.title(),
                "Tester",
                role,
                org_id,
            )
        return self

    def user(self, username: str, org: str | None = None) -> dict:
        op_id = self.operator_ids[username]
        return {
            "sub": f"{username}-{self.tag}",
            "username": f"{username}-{self.tag}",
            "operator_id": op_id,
            "role": "admin" if username == "admin" else (
                "manager" if username == "mgr" else "employee"
            ),
            "organization_id": org or (
                self.org2_id if username == "other" else self.org_id
            ),
            "prospect_dialer_access": True,
            "agent_dialer_access": True,
            "buyer_dialer_access": True,
        }

    async def add_agent(self, suffix: str, *, list_id=None, owner=None, org=None):
        agent_id = f"agent-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, created_at, updated_at, source,
                organization_id, list_id, connection_status, do_not_contact,
                owner_operator_id
            ) VALUES ($1, $2, $3, $4, $4, 'manual', $5, $6, 'Cold', 0, $7)
            """,
            agent_id, f"Agent {suffix}", f"5550{suffix[:3]}",
            _now(), org or self.org_id, list_id or self.list_id, owner,
        )
        return agent_id

    async def add_buyer(self, suffix: str, *, list_id=None, owner=None, org=None):
        buyer_id = f"buyer-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source, created_at,
                updated_at, list_id, assigned_representative_id, do_not_contact
            ) VALUES ($1, $2, $3, $4, 'manual', $5, $5, $6, $7, 0)
            """,
            buyer_id, org or self.org_id, f"Buyer {suffix}", f"5560{suffix[:3]}",
            _now(), list_id or self.list_id, owner,
        )
        return buyer_id

    async def add_lead(self, suffix: str, *, list_id=None, org=None, agent_id=None):
        lead_id = f"lead-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, kanban_stage, created_at, updated_at,
                organization_id, list_id, buyer_intent, do_not_contact, agent_id
            ) VALUES ($1, 'https://example.test/listing', $2, 'Prospect', $3, $3,
                      $4, $5, 0, 0, $6)
            """,
            lead_id, f"{suffix} Main St, Nashville, TN",
            _now(), org or self.org_id, list_id or self.list_id, agent_id,
        )
        return lead_id

    async def cleanup(self):
        orgs = [self.org_id, self.org2_id]
        # Delete in FK-safe order, scoped to this test's unique organizations.
        statements = [
            "DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM allocation_batches WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_work_state WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM event_assignment_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM events WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM relationship_status_history WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_meaningful_interactions WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM active_call_sessions WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM call_logs WHERE agent_id IN (SELECT id FROM agents WHERE organization_id = ANY($1::TEXT[])) OR buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[])) OR lead_id IN (SELECT id FROM leads WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM sms_conversation_assignment_history WHERE conversation_id IN (SELECT id FROM sms_conversations WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM sms_messages WHERE conversation_id IN (SELECT id FROM sms_conversations WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM sms_conversations WHERE organization_id = ANY($1::TEXT[])",
            "UPDATE leads SET agent_id = NULL WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM leads WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM buyer_markets WHERE buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM agents WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM buyers WHERE organization_id = ANY($1::TEXT[])",
        ]
        for stmt in statements:
            try:
                await self.conn.execute(stmt, orgs)
            except Exception:
                pass
        await self.conn.execute("DELETE FROM campaign_lists WHERE id = $1", self.list_id)
        await self.conn.execute(
            "DELETE FROM operators WHERE organization_id = ANY($1::TEXT[])", orgs
        )
        await self.conn.execute(
            "DELETE FROM organizations WHERE id = ANY($1::TEXT[])", orgs
        )


def _run(coro):
    return asyncio.run(coro)


# ── Concurrent shared queue allocation ─────────────────────────────────────

def test_concurrent_shared_queue_allocation_against_database():
    async def run():
        conn = await _connect()
        fx = Fixture(conn).setup()
        fx = await fx
        other_conn = await _connect()
        try:
            for i in range(5):
                await fx.add_agent(f"a{i}")
            user_a = fx.user("rep-a")
            user_b = fx.user("rep-b")

            async def allocate(conn_x, user):
                return await DialerQueueService(conn_x).acquire_next(
                    current_user=user,
                    entity_type="agent",
                    list_id=fx.list_id,
                    mode="shared",
                )

            results = await asyncio.gather(
                allocate(conn, user_a),
                allocate(other_conn, user_b),
            )
            ids = [r["contact"]["id"] for r in results]
            assert all(ids)
            assert len(set(ids)) == 2, "Two reps received the same contact"
            holders = {r["reservation"]["operator_id"] for r in results}
            assert holders == {user_a["operator_id"], user_b["operator_id"]}

            # Overlapping selection mode (ad-hoc market) cannot bypass the
            # active contact-level reservations.
            res = await DialerQueueService(conn).acquire_next(
                current_user=user_a,
                entity_type="agent",
                market="Nashville, TN",
                mode="shared",
                ad_hoc=True,
            )
            # market matching is property-address based; if no property rows
            # exist this returns None, but the reserved contacts remain blocked.
            if res:
                assert res["contact"]["id"] not in ids

            await asyncio.gather(
                DialerQueueService(conn).release_reservation(
                    results[0]["reservation"]["id"],
                    operator_id=user_a["operator_id"],
                ),
                DialerQueueService(other_conn).release_reservation(
                    results[1]["reservation"]["id"],
                    operator_id=user_b["operator_id"],
                ),
            )
        finally:
            await fx.cleanup()
            await other_conn.close()
            await conn.close()

    _run(run())


def test_overlapping_lists_and_expired_active_call_protection():
    async def run():
        conn = await _connect()
        other_conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_shared = await fx.add_agent("x1")
            await fx.add_agent("x2")
            user_a = fx.user("rep-a")
            user_b = fx.user("rep-b")
            queue_a = DialerQueueService(conn)
            queue_b = DialerQueueService(other_conn)

            # Acquisition via the shared list reserves the contact globally.
            first = await queue_a.acquire_next(
                current_user=user_a,
                entity_type="agent",
                list_id=fx.list_id,
                mode="shared",
            )
            assert first is not None
            acquired_id = first["contact"]["id"]

            # Another list context (ad-hoc, same org) must not allocate it.
            second = await queue_b.acquire_next(
                current_user=user_b,
                entity_type="agent",
                ad_hoc=True,
                mode="shared",
            )
            assert second is not None
            assert second["contact"]["id"] != acquired_id

            # Simulate an expired reservation while the first call is active:
            # even after expires_at passes, active_call_sessions protects it.
            past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            await conn.execute(
                "UPDATE contact_reservations SET expires_at = $1 WHERE id = $2",
                past, first["reservation"]["id"],
            )
            await conn.execute(
                """
                INSERT INTO active_call_sessions (
                    id, operator_id, organization_id, agent_call_sid,
                    agent_id, lead_type, status, started_at
                ) VALUES ($1, $2, $3, $4, $5, 'agent', 'active', $6)
                """,
                f"call-{fx.tag}", user_a["operator_id"], fx.org_id,
                f"CA{fx.tag}", acquired_id, _now(),
            )
            # Release the other rep's contact so only the protected one remains.
            await conn.execute(
                "DELETE FROM contact_reservations WHERE entity_id = $1",
                agent_shared if agent_shared != acquired_id else second["contact"]["id"],
            )
            await conn.execute(
                "DELETE FROM contact_reservations WHERE entity_id = $1",
                second["contact"]["id"],
            )
            blocked = await queue_b.acquire_next(
                current_user=user_b,
                entity_type="agent",
                list_id=fx.list_id,
                mode="shared",
            )
            assert blocked is None or blocked["contact"]["id"] != acquired_id

            # End the active call: stale reservation is reclaimed and the
            # contact becomes available again.
            await conn.execute(
                "UPDATE active_call_sessions SET status = 'ended', ended_at = $1 WHERE ID = $2",
                _now(), f"call-{fx.tag}",
            )
            reclaimed = await queue_b.acquire_next(
                current_user=user_b,
                entity_type="agent",
                list_id=fx.list_id,
                mode="shared",
            )
            assert reclaimed is not None
            assert reclaimed["contact"]["id"] == acquired_id
        finally:
            await fx.cleanup()
            await other_conn.close()
            await conn.close()

    _run(run())


def test_retry_protection_after_unsuccessful_call():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_id = await fx.add_agent("r1")
            user_a = fx.user("rep-a")
            user_b = fx.user("rep-b")
            queue = DialerQueueService(conn)
            first = await queue.acquire_next(
                current_user=user_a, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert first["contact"]["id"] == agent_id
            await queue.release_reservation(
                first["reservation"]["id"], operator_id=user_a["operator_id"],
                reason="disposition",
            )
            # Completed unsuccessful call blocks immediate re-allocation.
            await conn.execute(
                """
                INSERT INTO call_logs (id, call_sid, agent_id, direction, disposition, created_at, operator_id)
                VALUES ($1, $2, $3, 'outbound', 'No Answer', $4, $5)
                """,
                f"cl-{fx.tag}", f"CA-{fx.tag}", agent_id, _now(),
                user_a["username"],
            )
            blocked = await queue.acquire_next(
                current_user=user_b, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert blocked is None

            # After the retry interval, a legitimate future attempt resolves.
            from dialer.eligibility_policy import DEFAULT_RETRY_INTERVAL_MINUTES

            old = (
                datetime.now(timezone.utc)
                - timedelta(minutes=DEFAULT_RETRY_INTERVAL_MINUTES + 60)
            ).isoformat()
            await conn.execute(
                "UPDATE call_logs SET created_at = $1 WHERE id = $2",
                old, f"cl-{fx.tag}",
            )
            available = await queue.acquire_next(
                current_user=user_b, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert available is not None
            assert available["contact"]["id"] == agent_id
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


# ── Relationship ownership ────────────────────────────────────────────────

def test_agent_ownership_auto_manual_history_and_authorization():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_auto = await fx.add_agent("o1")
            agent_manual = await fx.add_agent("o2")
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            admin = fx.user("admin")
            other = fx.user("other")
            agents = AgentService(conn)

            # Dialing/no-answer does nothing (no actor_operator_id path).
            await agents.record_no_answer(agent_auto, organization_id=fx.org_id)
            row = await conn.fetchrow("SELECT owner_operator_id FROM agents WHERE id=$1", agent_auto)
            assert row["owner_operator_id"] is None

            # Nurture establishes ownership for an unassigned agent.
            await agents.update_agent(
                agent_auto, {"connection_status": "Nurture"}, operator_id=rep_a["username"],
                organization_id=fx.org_id, actor_operator_id=rep_a["operator_id"],
            )
            row = await conn.fetchrow("SELECT owner_operator_id, notes_updated_by_operator_id FROM agents WHERE id=$1", agent_auto)
            assert row["owner_operator_id"] == rep_a["operator_id"]

            # Another meaningful action from rep B never overwrites rep A.
            await agents.update_agent(
                agent_auto, {"connection_status": "Active Deals"}, operator_id=rep_b["username"],
                organization_id=fx.org_id, actor_operator_id=rep_b["operator_id"],
            )
            row = await conn.fetchrow("SELECT owner_operator_id FROM agents WHERE id=$1", agent_auto)
            assert row["owner_operator_id"] == rep_a["operator_id"]

            # Employee cannot reassign another rep's ownership.
            with pytest.raises(OwnershipForbiddenError):
                await agents.update_agent_ownership(
                    agent_auto, rep_b["operator_id"],
                    actor_operator_id=rep_b["operator_id"], actor_role="employee",
                    organization_id=fx.org_id, scoped_operator_ids=[rep_b["operator_id"]],
                )

            # Manager can reassign and history records previous/new/actor.
            await agents.update_agent_ownership(
                agent_auto, rep_b["operator_id"],
                actor_operator_id=mgr["operator_id"], actor_role="manager",
                organization_id=fx.org_id,
                scoped_operator_ids=[mgr["operator_id"], rep_a["operator_id"], rep_b["operator_id"]],
                reason="Reassigning for territory coverage",
            )
            history = await agents.get_agent_ownership_history(agent_auto, fx.org_id)
            latest = history[0]
            assert latest["previous_owner_operator_id"] == rep_a["operator_id"]
            assert latest["new_owner_operator_id"] == rep_b["operator_id"]
            assert latest["changed_by_operator_id"] == mgr["operator_id"]
            assert latest["created_at"]

            # Admin can remove ownership; employee can take unassigned.
            await agents.update_agent_ownership(
                agent_auto, None, actor_operator_id=admin["operator_id"],
                actor_role="admin", organization_id=fx.org_id,
                reason="Returning relationship to unassigned pool",
            )
            taken = await agents.update_agent_ownership(
                agent_auto, rep_a["operator_id"],
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
                organization_id=fx.org_id, scoped_operator_ids=[rep_a["operator_id"]],
            )
            assert taken["owner_operator_id"] == rep_a["operator_id"]

            # Cross-org owner rejected.
            with pytest.raises(OwnershipTargetInvalidError):
                await agents.update_agent_ownership(
                    agent_manual, other["operator_id"],
                    actor_operator_id=admin["operator_id"], actor_role="admin",
                    organization_id=fx.org_id,
                )

            # Notes attribution stored by operator id.
            await agents.update_agent(
                agent_manual, {"description": "Called seller"}, operator_id=rep_b["username"],
                organization_id=fx.org_id, actor_operator_id=rep_b["operator_id"],
            )
            row = await conn.fetchrow("SELECT notes_updated_by_operator_id FROM agents WHERE id=$1", agent_manual)
            assert row["notes_updated_by_operator_id"] == rep_b["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_buyer_ownership_reuses_assigned_representative_field():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            buyer_id = await fx.add_buyer("b1")
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            buyers = BuyerService(conn)

            # Phase 1: a generic list move has NO relationship lifecycle side
            # effects — it must not assign ownership or qualify the buyer.
            moved = await buyers.move_buyer(
                buyer_id, "buyer-nurture-list", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"],
            )
            assert moved["assigned_representative_id"] is None
            assert moved["relationship_status"] == "Cold"
            assert moved["qualification_status"] != "qualified"

            # Explicitly establishing a Nurture relationship auto-owns an
            # unassigned relationship and preserves qualification independence.
            nurtured = await buyers.update_buyer_relationship(
                buyer_id, "Nurture",
                organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"],
                actor_role="employee",
            )
            assert nurtured["assigned_representative_id"] == rep_a["operator_id"]
            assert nurtured["relationship_status"] == "Nurture"
            assert nurtured["qualification_status"] != "qualified"
            assert nurtured["purchasing_availability"] != "qualified"

            # Reassign by employee forbidden.
            with pytest.raises(OwnershipForbiddenError):
                await buyers.update_buyer_ownership(
                    buyer_id, rep_b["operator_id"],
                    actor_operator_id=rep_b["operator_id"], actor_role="employee",
                    organization_id=fx.org_id, scoped_operator_ids=[rep_b["operator_id"]],
                    reason="attempted takeover",
                )

            # Admin reassigns (reason required) and history records.
            updated = await buyers.update_buyer_ownership(
                buyer_id, rep_b["operator_id"],
                actor_operator_id=fx.user("admin")["operator_id"], actor_role="admin",
                organization_id=fx.org_id,
                reason="Coverage handoff",
            )
            assert updated["assigned_representative_id"] == rep_b["operator_id"]
            history = await buyers.get_buyer_ownership_history(buyer_id, fx.org_id)
            assert history[0]["previous_owner_operator_id"] == rep_a["operator_id"]
            assert history[0]["new_owner_operator_id"] == rep_b["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_follow_up_attribution_and_auto_ownership():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_id = await fx.add_agent("f1", owner=None)
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            rep_c = fx.user("rep-b")  # reuse valid operator for reassignment
            events = EventService(conn)

            created = await events.create_event(
                CreateEventRequest(
                    agent_id=agent_id,
                    event_time="2026-12-26T10:00:00",
                    notes="Call seller",
                    assigned_operator_id=rep_b["operator_id"],
                ),
                operator_id=rep_a["username"],
                organization_id=fx.org_id,
                assigned_operator_id=rep_b["operator_id"],
                actor_operator_id=rep_a["operator_id"],
            )
            assert created["operator_id"] == rep_a["username"]
            assert created["assigned_operator_id"] == rep_b["operator_id"]
            assert created["assigned_by_operator_id"] == rep_a["operator_id"]
            assert created["assigned_by_operator_name"] == "Rep-A Tester"
            assert created["assigned_operator_name"] == "Rep-B Tester"
            assert created["assigned_at"]

            # Phase 1: scheduling a follow-up NEVER establishes ownership.
            owner = await conn.fetchval("SELECT owner_operator_id FROM agents WHERE id=$1", agent_id)
            assert owner is None

            # B completes: Completed By=B, Assigned By remains A.
            completed = await events.update_event(
                created["id"],
                UpdateEventRequest(status="Completed"),
                organization_id=fx.org_id,
                actor_operator_id=rep_b["operator_id"],
            )
            assert completed["completed_by_operator_id"] == rep_b["operator_id"]
            assert completed["completed_by_operator_name"] == "Rep-B Tester"
            assert completed["assigned_by_operator_id"] == rep_a["operator_id"]
            assert completed["operator_id"] == rep_a["username"]

            # Reassignment by B to C (same operator allowed) keeps creator A
            # and logs history with previous/new/actor.
            admin = fx.user("admin")
            reassigned = await events.update_event(
                created["id"],
                UpdateEventRequest(assigned_operator_id=admin["operator_id"]),
                organization_id=fx.org_id,
                actor_operator_id=rep_b["operator_id"],
            )
            assert reassigned["assigned_operator_id"] == admin["operator_id"]
            assert reassigned["assigned_by_operator_id"] == rep_b["operator_id"]
            assert reassigned["operator_id"] == rep_a["username"]
            hist = await conn.fetch(
                "SELECT * FROM event_assignment_history WHERE event_id = $1 ORDER BY assigned_at ASC, id ASC",
                created["id"],
            )
            # Initial assignment (previous NULL -> rep B by rep A) plus the
            # explicit reassignment to admin by rep B.
            assert len(hist) == 2
            assert hist[0]["previous_assignee_operator_id"] is None
            assert hist[0]["new_assignee_operator_id"] == rep_b["operator_id"]
            assert hist[0]["assigned_by_operator_id"] == rep_a["operator_id"]
            assert hist[1]["previous_assignee_operator_id"] == rep_b["operator_id"]
            assert hist[1]["new_assignee_operator_id"] == admin["operator_id"]
            assert hist[1]["assigned_by_operator_id"] == rep_b["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_ownership_aware_sms_inbox_and_attribution():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            mgr = fx.user("mgr")
            owned_buyer = await fx.add_buyer("s1", owner=rep_a["operator_id"])
            unowned_buyer = await fx.add_buyer("s2", owner=None)
            sms = SmsService(conn)
            now = _now()

            conv_owned = f"conv-{fx.tag}-a"
            conv_unowned = f"conv-{fx.tag}-b"
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    contact_name, status, last_message_at, created_at
                ) VALUES ($1, $2, 'buyer', $3, '5551110000', 'Owned Buyer',
                          'open', $4, $4)
                """,
                conv_owned, fx.org_id, owned_buyer, now,
            )
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    contact_name, status, last_message_at, created_at
                ) VALUES ($1, $2, 'buyer', $3, '5551110001', 'Unowned Buyer',
                          'open', $4, $4)
                """,
                conv_unowned, fx.org_id, unowned_buyer, now,
            )
            await conn.execute(
                """
                INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, operator_id)
                VALUES ($1, $2, 'inbound', 'Hi there', 'delivered', $3, NULL),
                       ($4, $2, 'outbound', 'Hello!', 'sent', $3, $5),
                       ($6, $7, 'inbound', 'Hi (unowned)', 'delivered', $3, NULL)
                """,
                f"msg1-{fx.tag}", conv_owned, now,
                f"msg2-{fx.tag}", rep_a["username"],
                f"msg3-{fx.tag}", conv_unowned,
            )

            # Effective ownership: buyer relationship owner receives the thread.
            mine_a, _ = await sms.list_sms_conversations(
                rep_a["operator_id"], fx.org_id, inbox_filter=rep_a["operator_id"],
            )
            assert [c["id"] for c in mine_a] == [conv_owned]
            assert mine_a[0]["assigned_operator_id"] == rep_a["operator_id"]
            assert mine_a[0]["assignment_source"] == "relationship"
            assert mine_a[0]["assigned_operator_name"] == "Rep-A Tester"

            # Unassigned inbox contains the unowned thread only.
            unassigned, _ = await sms.list_sms_conversations(
                rep_b["operator_id"], fx.org_id, inbox_filter="__unassigned__",
            )
            assert [c["id"] for c in unassigned] == [conv_unowned]
            assert unassigned[0]["assignment_source"] == "unassigned"

            # Messages carry outbound operator attribution and null inbound.
            messages_result = await sms.get_sms_messages(
                conv_owned, rep_a["operator_id"], fx.org_id, 1, 50
            )
            messages, _ = messages_result
            by_direction = {m["direction"]: m for m in messages}
            assert by_direction["inbound"]["operator_id"] is None
            assert by_direction["outbound"]["operator_id"] == rep_a["username"]
            assert by_direction["outbound"]["operator_name"] == "Rep-A Tester"

            # Conversation assignment is an override: does NOT touch buyer owner.
            assigned = await sms.assign_conversation(
                conv_unowned, rep_b["operator_id"],
                actor_operator_id=mgr["operator_id"], actor_role="manager",
                organization_id=fx.org_id,
            )
            assert assigned["assigned_operator_id"] == rep_b["operator_id"]
            assert assigned["assignment_source"] == "conversation"
            buyer_row = await conn.fetchrow(
                "SELECT assigned_representative_id FROM buyers WHERE id=$1",
                unowned_buyer,
            )
            assert buyer_row["assigned_representative_id"] is None

            # Employee cannot steal another rep's explicit conversation.
            with pytest.raises(OwnershipForbiddenError):
                await sms.assign_conversation(
                    conv_unowned, rep_a["operator_id"],
                    actor_operator_id=rep_a["operator_id"], actor_role="employee",
                    organization_id=fx.org_id,
                    scoped_operator_ids=[rep_a["operator_id"]],
                )

            # Clearing the override falls back to relationship owner (unowned).
            cleared = await sms.assign_conversation(
                conv_unowned, None,
                actor_operator_id=mgr["operator_id"], actor_role="manager",
                organization_id=fx.org_id,
            )
            assert cleared["assigned_operator_id"] is None
            assert cleared["assignment_source"] == "unassigned"
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_buyer_queue_modes_and_market_filter_without_ownership_transfer():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            owned = await fx.add_buyer("q1", owner=rep_a["operator_id"])
            shared = await fx.add_buyer("q2", owner=None)
            for buyer_id in (owned, shared):
                await conn.execute(
                    "INSERT INTO buyer_markets (id, buyer_id, city, state, provenance, created_at) "
                    "VALUES ($1, $2, 'Nashville', 'TN', 'legacy_inference', $3)",
                    f"bm-{buyer_id}", buyer_id, _now(),
                )
            queue = DialerQueueService(conn)

            first = await queue.acquire_next(
                current_user=rep_b,
                entity_type="buyer",
                list_id=fx.list_id,
                market="Nashville, TN",
                mode="shared",
            )
            assert first is not None
            assert first["contact"]["id"] == shared
            assert first["contact"]["assigned_representative_id"] is None

            mine = await queue.acquire_next(
                current_user=rep_a,
                entity_type="buyer",
                list_id=fx.list_id,
                mode="mine",
            )
            assert mine is not None
            assert mine["contact"]["id"] == owned

            # Coverage: rep B works rep A's queue; relationship owner unchanged.
            await queue.release_reservation(
                mine["reservation"]["id"], operator_id=rep_a["operator_id"]
            )
            coverage = await queue.acquire_next(
                current_user=rep_b,
                entity_type="buyer",
                list_id=fx.list_id,
                mode="owner",
                owner_operator_id=rep_a["operator_id"],
            )
            assert coverage is not None
            assert coverage["contact"]["id"] == owned
            owner_row = await conn.fetchrow(
                "SELECT assigned_representative_id FROM buyers WHERE id=$1", owned
            )
            assert owner_row["assigned_representative_id"] == rep_a["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_lead_queue_allocates_eligible_prospect_and_respects_reservation():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            lead_a = await fx.add_lead("l1")
            lead_b = await fx.add_lead("l2")
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            queue = DialerQueueService(conn)

            first = await queue.acquire_next(
                current_user=rep_a,
                entity_type="lead",
                list_id=fx.list_id,
                mode="shared",
            )
            assert first is not None
            assert first["contact"]["id"] in (lead_a, lead_b)
            second = await queue.acquire_next(
                current_user=rep_b,
                entity_type="lead",
                list_id=fx.list_id,
                mode="shared",
            )
            assert second is not None
            assert second["contact"]["id"] != first["contact"]["id"]
            none = await queue.acquire_next(
                current_user=rep_a,
                entity_type="lead",
                list_id=fx.list_id,
                mode="mine",
            )
            assert none is None
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
