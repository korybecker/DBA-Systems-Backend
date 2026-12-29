"""
backend/test_phase2e_sms_foundations_db.py

PostgreSQL-backed verification for Phase 2E-1 SMS safety, canonical identity,
idempotent outbound dispatch, monotonic delivery evidence, obligation wiring,
and deactivation release. Runs only against the isolated local test DB.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest

ROOT = Path(__file__).resolve().parent


def _configure_test_environment() -> None:
    dsn = None
    env_path = ROOT / ".env.test"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("DATABASE_URL="):
                dsn = line.split("=", 1)[1].strip()
                break
    if dsn:
        os.environ["APP_ENV"] = "test"
        os.environ["DOTENV_FILE"] = ".env.test"
        os.environ["DATABASE_URL"] = dsn
        os.environ.setdefault("DB_SSL", "disable")
    os.environ.pop("ALLOW_PRODUCTION_DATABASE_WRITES", None)


_configure_test_environment()

from communications.identity import CommunicationOrganizationService  # noqa: E402
from core.phone import phone_key  # noqa: E402
from db.environment import assert_safe_database_environment  # noqa: E402
from sms.assignment import release_conversations_for_deactivated_operator  # noqa: E402
from sms.service import SmsService  # noqa: E402


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _dsn() -> str:
    dsn = os.getenv("DATABASE_URL")
    assert dsn, "DATABASE_URL not configured for isolated integration tests"
    return dsn


async def _pool() -> asyncpg.Pool:
    assert_safe_database_environment("write")
    return await asyncpg.create_pool(_dsn(), min_size=1, max_size=4)


def _run(coro):
    return asyncio.run(coro)


class Seed:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool
        self.tag = uuid.uuid4().hex[:8]
        self.org_a = f"org-a-{self.tag}"
        self.org_b = f"org-b-{self.tag}"
        self.ops: dict[str, str] = {}
        self.usernames: dict[str, str] = {}
        digits = str(int(self.tag[:6], 16) % 1000000).zfill(6)
        self.num_a = f"+1555{digits}"

    async def setup(self):
        now = _now()
        async with self.pool.acquire() as c:
            for org in (self.org_a, self.org_b):
                await c.execute(
                    "INSERT INTO organizations (id,name,created_at,is_approved) VALUES ($1,$2,$3,1)",
                    org, f"Org {org}", now,
                )
            for key, org, role in (
                ("admin_a", self.org_a, "admin"),
                ("rep_a", self.org_a, "employee"),
                ("rep_a2", self.org_a, "employee"),
                ("admin_b", self.org_b, "admin"),
                ("rep_b", self.org_b, "employee"),
            ):
                op_id = f"op-{key}-{self.tag}"
                username = f"{key}-{self.tag}"
                self.ops[key] = op_id
                self.usernames[key] = username
                await c.execute(
                    """
                    INSERT INTO operators (
                        id, username, password_hash, created_at, first_name, last_name,
                        role, organization_id, is_active, prospect_dialer_access,
                        agent_dialer_access, buyer_dialer_access, receives_inbound_calls
                    ) VALUES ($1,$2,'x',$3,'Test','User',$4,$5,1,1,1,1,0)
                    """,
                    op_id, username, now, role, org,
                )
            await c.execute(
                """
                INSERT INTO organization_communication_numbers (
                    id, organization_id, phone, phone_key, messaging_service_sid,
                    is_active, created_at
                ) VALUES ($1,$2,$3,$4,NULL,1,$5)
                """,
                f"num-a-{self.tag}", self.org_a, self.num_a,
                phone_key(self.num_a), now,
            )
        return self

    async def cleanup(self):
        orgs = [self.org_a, self.org_b]
        async with self.pool.acquire() as c:
            convs = [
                r["id"] for r in await c.fetch(
                    "SELECT id FROM sms_conversations WHERE organization_id = ANY($1::text[])", orgs
                )
            ]
            if convs:
                await c.execute(
                    "DELETE FROM sms_message_media WHERE message_id IN (SELECT id FROM sms_messages WHERE conversation_id = ANY($1::text[]))",
                    convs,
                )
                await c.execute("DELETE FROM sms_message_status_events WHERE conversation_id = ANY($1::text[])", convs)
                await c.execute("DELETE FROM sms_messages WHERE conversation_id = ANY($1::text[])", convs)
                await c.execute("DELETE FROM sms_conversation_reads WHERE conversation_id = ANY($1::text[])", convs)
                await c.execute("DELETE FROM sms_conversation_identity_history WHERE conversation_id = ANY($1::text[])", convs)
                await c.execute("DELETE FROM sms_conversation_assignment_history WHERE conversation_id = ANY($1::text[])", convs)
            await c.execute(
                "DELETE FROM communication_obligation_events WHERE obligation_id IN (SELECT id FROM communication_obligations WHERE organization_id = ANY($1::text[]))",
                orgs,
            )
            await c.execute(
                "DELETE FROM communication_obligation_sources WHERE obligation_id IN (SELECT id FROM communication_obligations WHERE organization_id = ANY($1::text[]))",
                orgs,
            )
            for table in (
                "communication_obligations", "communication_notes",
                "sms_conversation_commitments", "sms_batch_recipients",
                "sms_batches", "sms_conversations", "notification_reads",
                "notifications",
            ):
                try:
                    if table == "notification_reads":
                        await c.execute(
                            "DELETE FROM notification_reads WHERE notification_id IN (SELECT id FROM notifications WHERE organization_id = ANY($1::text[]))",
                            orgs,
                        )
                    elif table == "notifications":
                        await c.execute("DELETE FROM notifications WHERE organization_id = ANY($1::text[])", orgs)
                    else:
                        await c.execute(f"DELETE FROM {table} WHERE organization_id = ANY($1::text[])", orgs)
                except Exception:
                    pass
            for table in ("events", "call_logs"):
                try:
                    await c.execute(f"DELETE FROM {table} WHERE organization_id = ANY($1::text[])", orgs)
                except Exception:
                    pass
            for table in (
                "communication_intake_exceptions", "communication_suppressions",
                "communication_consents", "organization_communication_numbers",
                "communication_phone_classifications", "contact_meaningful_interactions",
                "sms_response_settings",
            ):
                try:
                    await c.execute(f"DELETE FROM {table} WHERE organization_id = ANY($1::text[])", orgs)
                except Exception:
                    pass
            await c.execute(
                "DELETE FROM communication_intake_exceptions WHERE provider_sid LIKE $1",
                f"%{self.tag}%",
            )
            for table in ("contact_reservations", "active_call_sessions"):
                try:
                    await c.execute(f"DELETE FROM {table} WHERE organization_id = ANY($1::text[])", orgs)
                except Exception:
                    pass
            await c.execute(
                "DELETE FROM buyer_markets WHERE buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::text[]))",
                orgs,
            )
            for table in ("leads", "buyers", "agents", "operators"):
                await c.execute(f"DELETE FROM {table} WHERE organization_id = ANY($1::text[])", orgs)
            await c.execute("DELETE FROM campaign_lists WHERE organization_id = ANY($1::text[])", orgs)
            await c.execute(
                "UPDATE operators SET manager_id = NULL WHERE manager_id IN (SELECT id FROM operators WHERE organization_id = ANY($1::text[]))",
                orgs,
            )
            await c.execute("DELETE FROM organizations WHERE id = ANY($1::text[])", orgs)

    async def lead(self, suffix: str, phone: str, *, org=None, owner=None, agent_id=None, list_id=None):
        lead_id = f"lead-{suffix}-{self.tag}"
        async with self.pool.acquire() as c:
            await c.execute(
                """
                INSERT INTO leads (
                    id, source_url, address, owner_name, owner_phone, kanban_stage,
                    created_at, updated_at, organization_id, list_id, buyer_intent,
                    do_not_contact, agent_id, assigned_representative_id, city, state
                ) VALUES ($1,'https://example.test',$2,$3,$4,'Prospect',$5,$5,$6,$7,0,0,$8,$9,'Nashville','TN')
                """,
                lead_id, f"{suffix} Main St", f"Owner {suffix}", phone,
                _now(), org or self.org_a, list_id, agent_id, owner,
            )
        return lead_id

    async def agent(self, suffix: str, phone: str, *, org=None, owner=None, phone_secondary=None):
        agent_id = f"agent-{suffix}-{self.tag}"
        async with self.pool.acquire() as c:
            await c.execute(
                """
                INSERT INTO agents (
                    id, full_name, phone, phone_secondary, phone_type, created_at,
                    updated_at, source, organization_id, connection_status,
                    do_not_contact, owner_operator_id, licensed_city, licensed_state
                ) VALUES ($1,$2,$3,$4,'direct',$5,$5,'manual',$6,'Cold',0,$7,'Nashville','TN')
                """,
                agent_id, f"Agent {suffix}", phone, phone_secondary,
                _now(), org or self.org_a, owner,
            )
        return agent_id

    async def buyer(self, suffix: str, phone: str, *, org=None, owner=None):
        buyer_id = f"buyer-{suffix}-{self.tag}"
        async with self.pool.acquire() as c:
            await c.execute(
                """
                INSERT INTO buyers (
                    id, organization_id, full_name, phone, source, created_at,
                    updated_at, assigned_representative_id, relationship_status,
                    do_not_contact
                ) VALUES ($1,$2,$3,$4,'manual',$5,$5,$6,'Cold',0)
                """,
                buyer_id, org or self.org_a, f"Buyer {suffix}", phone,
                _now(), owner,
            )
            await c.execute(
                "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) "
                "VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
                f"bm-{buyer_id}", buyer_id, _now(),
            )
        return buyer_id


class FakeTwilio:
    def __init__(self, from_number="+15551110001"):
        self.calls: list[dict] = []
        self.from_number = from_number
        self.last_message_from = None
        self.last_message_provider_status = None

    async def send_sms_async(self, to, body="", *, media_urls=None, client=None, from_number=None):
        await asyncio.sleep(0.03)
        self.calls.append({"to": to, "body": body, "from_number": from_number})
        self.last_message_from = from_number or self.from_number
        self.last_message_provider_status = "sent"
        return f"SM-out-{uuid.uuid4().hex[:12]}"


def test_inbound_org_resolution_prevents_cross_tenant_and_maps_number(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        with patch.object(SmsService, "_emit", new=AsyncMock()), patch.object(
            SmsService, "_best_effort_reply", new=AsyncMock()
        ):
            lead_id = await seed.lead("alpha", "+13145550111", owner=seed.ops["rep_a"])
            # Two approved orgs + unknown receiving number -> must NOT default.
            await svc.handle_inbound_sms(
                from_number="+13145550111",
                body="Is this still available?",
                message_sid=f"SM-unmapped-{seed.tag}",
                to_number="+19990000000",
            )
            async with pool.acquire() as c:
                exc = await c.fetchrow(
                    "SELECT * FROM communication_intake_exceptions WHERE provider_sid=$1",
                    f"SM-unmapped-{seed.tag}",
                )
                conv_count = await c.fetchval(
                    "SELECT COUNT(*) FROM sms_conversations WHERE organization_id = ANY($1::text[])",
                    [seed.org_a, seed.org_b],
                )
            assert exc is not None and exc["channel"] == "sms"
            assert conv_count == 0

            # Mapped receiving number routes to the right org + canonical lead.
            await svc.handle_inbound_sms(
                from_number="+13145550111",
                body="Yes I am interested, please call me.",
                message_sid=f"SM-mapped-{seed.tag}",
                to_number=seed.num_a,
            )

        async with pool.acquire() as c:
            conv = await c.fetchrow(
                "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                seed.org_a, lead_id,
            )
            msg = await c.fetchrow(
                "SELECT * FROM sms_messages WHERE message_sid=$1",
                f"SM-mapped-{seed.tag}",
            )
            ob = await c.fetchrow(
                "SELECT * FROM communication_obligations WHERE conversation_id=$1 AND kind='message_response'",
                conv["id"],
            )
            lead = await c.fetchrow("SELECT list_id FROM leads WHERE id=$1", lead_id)
        assert conv["entity_kind"] == "prospect"
        assert conv["organization_id"] == seed.org_a
        assert msg["from_phone"] == "+13145550111"
        assert msg["to_phone"] == seed.num_a
        assert msg["company_number"] == seed.num_a
        assert msg["classification"] == "human"
        assert msg["organization_id"] == seed.org_a
        assert ob["state"] == "needs_response"
        assert ob["relationship_owner_id"] == seed.ops["rep_a"]
        assert lead["list_id"] is None
        await seed.cleanup()
        await pool.close()

    _run(scenario())


def test_ambiguous_shared_phone_goes_to_unknown_triage(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        with patch.object(SmsService, "_emit", new=AsyncMock()):
            await seed.lead("shared-one", "+13145550222")
            await seed.lead("shared-two", "+13145550222")
            await svc.handle_inbound_sms(
                from_number="+13145550222",
                body="Which property are you asking about?",
                message_sid=f"SM-shared-{seed.tag}",
                to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                convs = await c.fetch(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND contact_phone_key=$2 AND deleted_at IS NULL",
                    seed.org_a, phone_key("+13145550222"),
                )
            assert len(convs) == 1
            assert convs[0]["entity_kind"] == "unknown"
            assert convs[0]["entity_id"] is None
        await seed.cleanup()
        await pool.close()

    _run(scenario())


def test_responsibility_uses_assigned_rep_and_deactivation_releases(monkeypatch):
    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        async with pool.acquire() as c:
            lead_id = await seed.lead("seller", "+13145550333", owner=seed.ops["rep_a2"])
            # Linked agent owned by rep_a, but seller prospect assigned rep is rep_a2.
            agent_id = await seed.agent("linked", "+13145550334", owner=seed.ops["rep_a"])
            await c.execute("UPDATE leads SET agent_id=$1 WHERE id=$2", agent_id, lead_id)
            buyer_id = await seed.buyer("b", "+13145550335", owner=seed.ops["rep_a2"])
            agent_id2 = await seed.agent("a", "+13145550336", owner=seed.ops["rep_a"])

            conv_lead = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="prospect", entity_id=lead_id,
                contact_phone="+13145550333", contact_name="Owner seller", last_message_at=_now(),
            )
            conv_buyer = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="buyer", entity_id=buyer_id,
                contact_phone="+13145550335", contact_name="Buyer b", last_message_at=_now(),
            )
            conv_agent = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="agent", entity_id=agent_id2,
                contact_phone="+13145550336", contact_name="Agent a", last_message_at=_now(),
            )
            assert await svc._conversation_inbox_owner_id(conv_lead["id"]) == seed.ops["rep_a2"]
            assert await svc._conversation_inbox_owner_id(conv_buyer["id"]) == seed.ops["rep_a2"]
            assert await svc._conversation_inbox_owner_id(conv_agent["id"]) == seed.ops["rep_a"]

            # Explicitly assign the agent conversation to rep_a2, then deactivate.
            await c.execute(
                "UPDATE sms_conversations SET assigned_operator_id=$1, assigned_at=$2, assigned_by_operator_id=$3 WHERE id=$4",
                seed.ops["rep_a2"], _now(), seed.ops["admin_a"], conv_agent["id"],
            )
            assert await svc._conversation_inbox_owner_id(conv_agent["id"]) == seed.ops["rep_a2"]

        async with pool.acquire() as conn:
            async with conn.transaction():
                released = await release_conversations_for_deactivated_operator(
                    conn, operator_id=seed.ops["rep_a2"], organization_id=seed.org_a,
                    actor_operator_id=seed.ops["admin_a"],
                )
        assert [r["id"] for r in released] == [conv_agent["id"]]
        async with pool.acquire() as c:
            row = await c.fetchrow("SELECT assigned_operator_id FROM sms_conversations WHERE id=$1", conv_agent["id"])
            hist = await c.fetchrow(
                "SELECT assignment_reason FROM sms_conversation_assignment_history WHERE conversation_id=$1",
                conv_agent["id"],
            )
        assert row["assigned_operator_id"] is None
        assert hist["assignment_reason"] == "operator_deactivated"
        assert await svc._conversation_inbox_owner_id(conv_agent["id"]) == seed.ops["rep_a"]
        await seed.cleanup()
        await pool.close()

    _run(scenario())


def test_idempotent_send_snapshots_attribution_status_and_failure_reopen(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        fake = FakeTwilio()
        svc.twilio = fake
        lead_id = await seed.lead("send", "+13145550444", owner=seed.ops["rep_a"])
        with patch.object(SmsService, "_emit", new=AsyncMock()):
            # Inbound creates Needs Response first.
            await svc.handle_inbound_sms(
                from_number="+13145550444",
                body="Can you send me details?",
                message_sid=f"SM-in-{seed.tag}",
                to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                )
                ob_before = await c.fetchrow(
                    "SELECT * FROM communication_obligations WHERE conversation_id=$1",
                    conv["id"],
                )
            assert ob_before["state"] == "needs_response"
            original_cycle = ob_before["cycle_started_at"]

            # Concurrent double-submit with same idempotency key -> ONE dispatch.
            req_id = f"req-{seed.tag}"
            r1, r2 = await asyncio.gather(
                svc.send_message(
                    kind="prospect", entity_id=lead_id, body="Sending details now.",
                    operator_id=seed.usernames["rep_a"], organization_id=seed.org_a,
                    client_request_id=req_id, sender_operator_id=seed.ops["rep_a"],
                ),
                svc.send_message(
                    kind="prospect", entity_id=lead_id, body="Sending details now.",
                    operator_id=seed.usernames["rep_a"], organization_id=seed.org_a,
                    client_request_id=req_id, sender_operator_id=seed.ops["rep_a"],
                ),
            )
            assert len(fake.calls) == 1
            assert r1["id"] == r2["id"]
            replay = await svc.send_message(
                kind="prospect", entity_id=lead_id, body="Sending details now.",
                operator_id=seed.usernames["rep_a"], organization_id=seed.org_a,
                client_request_id=req_id, sender_operator_id=seed.ops["rep_a"],
            )
            assert replay.get("idempotent_replay") is True
            assert len(fake.calls) == 1

            async with pool.acquire() as c:
                msgs = await c.fetch(
                    "SELECT * FROM sms_messages WHERE conversation_id=$1 AND direction='outbound'",
                    conv["id"],
                )
                ob_after = await c.fetchrow(
                    "SELECT * FROM communication_obligations WHERE conversation_id=$1",
                    conv["id"],
                )
            assert len(msgs) == 1
            m = msgs[0]
            assert m["sender_operator_id"] == seed.ops["rep_a"]
            # Reply defaults to the company number that received the latest inbound.
            assert m["from_phone"] == seed.num_a
            assert m["company_number"] == seed.num_a
            assert m["to_phone"] == "+13145550444"
            assert m["origin"] == "manual"
            assert m["client_request_id"] == req_id
            assert ob_after["state"] == "awaiting_reply"
            assert ob_after["first_addressed_by_operator_id"] == seed.ops["rep_a"]
            assert ob_after["first_response_message_id"] == m["id"]
            assert ob_after["cycle_started_at"] == original_cycle
            sid = m["message_sid"]

            # Delivery first, then an out-of-order sent callback: status must
            # remain delivered and both provider events must be auditable.
            await svc.update_message_status(sid, "delivered")
            await svc.update_message_status(sid, "sent")
            await svc.update_message_status(sid, "delivered")
            async with pool.acquire() as c:
                after_delivery = await c.fetchrow("SELECT status, provider_status FROM sms_messages WHERE id=$1", m["id"])
                events = await c.fetch(
                    "SELECT provider_status FROM sms_message_status_events WHERE message_id=$1 ORDER BY received_at",
                    m["id"],
                )
            assert after_delivery["status"] == "delivered"
            assert [e["provider_status"] for e in events].count("delivered") == 1

            # Separate failed attempt: failed/undelivered reply reopens the
            # obligation, preserves the original deadline, clears addressed.
            await svc.handle_inbound_sms(
                from_number="+13145550444",
                body="Did you send it?",
                message_sid=f"SM-in2-{seed.tag}",
                to_number=seed.num_a,
            )
            failed_req = f"req-fail-{seed.tag}"
            failed_msg = await svc.send_message(
                kind="prospect", entity_id=lead_id, body="Here are the details.",
                operator_id=seed.usernames["rep_a"], organization_id=seed.org_a,
                client_request_id=failed_req, sender_operator_id=seed.ops["rep_a"],
            )
            async with pool.acquire() as c:
                ob_mid = await c.fetchrow("SELECT * FROM communication_obligations WHERE conversation_id=$1", conv["id"])
            assert ob_mid["state"] == "awaiting_reply"
            cycle_before_fail = ob_mid["cycle_started_at"]
            await svc.update_message_status(failed_msg["message_sid"], "undelivered", "30005")
            async with pool.acquire() as c:
                ob_reopened = await c.fetchrow("SELECT * FROM communication_obligations WHERE conversation_id=$1", conv["id"])
                failed_row = await c.fetchrow("SELECT status, provider_status, error_code FROM sms_messages WHERE id=$1", failed_msg["id"])
            assert failed_row["status"] == "failed"
            assert failed_row["provider_status"] == "undelivered"
            assert ob_reopened["state"] == "needs_response"
            assert ob_reopened["first_addressed_at"] is None
            assert ob_reopened["first_response_message_id"] is None
            assert ob_reopened["cycle_started_at"] == cycle_before_fail

        await seed.cleanup()
        await pool.close()

    _run(scenario())
