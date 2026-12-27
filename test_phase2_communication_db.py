"""
backend/test_phase2_communication_db.py

Real-PostgreSQL integration tests for Phase 2A communication foundations and
Phase 2B Calls visibility/query behavior. Skips cleanly when no test database
is configured/reachable.

Covers:
- Organization resolution, mappings, intake exceptions.
- Canonical phone resolver (primary, secondary, ambiguous, associations,
  broker exclusion, cross-org isolation).
- Obligation create/merge concurrency, assignment, attempts, resolve/dismiss/
  reopen, message-response states, and append-only audit.
- Conservative idempotent legacy callback-list backfill.
- Global Calls pagination, visibility for employees/managers/admins/inbound-
  only users, domain/org restrictions, filters, details, recording auth,
  contact candidates, and recent activity.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def _configure_test_environment() -> None:
    env_path = ROOT / ".env.test"
    dsn = None
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("DATABASE_URL="):
                dsn = line.split("=", 1)[1].strip()
                break
    elif os.getenv("RUN_DB_INTEGRATION_TESTS") == "1":
        dsn = os.getenv("DATABASE_URL") or None
    if dsn:
        os.environ["DOTENV_FILE"] = ".env.test"
        os.environ["DATABASE_URL"] = dsn
        os.environ.setdefault("DB_SSL", "disable")
    else:
        os.environ["DATABASE_URL"] = ""


_configure_test_environment()

import importlib.util  # noqa: E402
import asyncpg  # noqa: E402
import pytest  # noqa: E402

from calls.service import (  # noqa: E402
    CallQueryInvalid,
    CallService,
    CallsForbidden,
    CallsNotFound,
)
from communications.identity import (  # noqa: E402
    CommunicationOrganizationService,
    PhoneIdentityService,
)
from communications.notes import CommunicationNoteService  # noqa: E402
from communications.obligations import (  # noqa: E402
    CommunicationObligationService,
    ObligationConflict,
    ObligationForbidden,
    ObligationInvalid,
)
from core.phone import phone_key  # noqa: E402
from twilio_integration.service import CallService as TwilioCallService  # noqa: E402

_mig094_spec = importlib.util.spec_from_file_location(
    "phase2_mig094",
    ROOT / "db" / "migrations" / "094_communication_identity_and_attribution.py",
)
mig094 = importlib.util.module_from_spec(_mig094_spec)
_mig094_spec.loader.exec_module(mig094)

_mig095_spec = importlib.util.spec_from_file_location(
    "phase2_mig095",
    ROOT / "db" / "migrations" / "095_communication_obligations.py",
)
mig095 = importlib.util.module_from_spec(_mig095_spec)
_mig095_spec.loader.exec_module(mig095)


def _dsn() -> str | None:
    dsn = os.getenv("DATABASE_URL")
    return dsn or None


async def _connect() -> asyncpg.Connection:
    dsn = _dsn()
    if not dsn:
        pytest.skip("DATABASE_URL not configured; skipping PostgreSQL integration test")
    from db.environment import assert_safe_database_environment

    assert_safe_database_environment("write")
    try:
        return await asyncpg.connect(dsn, statement_cache_size=0, timeout=4)
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"PostgreSQL unreachable: {exc}")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _ago(days: int = 0, minutes: int = 0) -> str:
    return (
        datetime.now(timezone.utc)
        - timedelta(days=days, minutes=minutes)
    ).isoformat()


class Fixture:
    def __init__(self, conn: asyncpg.Connection):
        self.conn = conn
        self.tag = uuid.uuid4().hex[:8]
        self.org_id = f"org-{self.tag}"
        self.org2_id = f"org2-{self.tag}"
        self.list_id = f"list-{self.tag}"
        self.list2_id = f"list2-{self.tag}"
        self.operator_ids: dict[str, str] = {}
        self.operator_meta: dict[str, dict] = {}

    async def setup(self):
        now = _now()
        for org_id in (self.org_id, self.org2_id):
            await self.conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) "
                "VALUES ($1,$2,$3,1)",
                org_id, f"Org {org_id}", now,
            )
        for lid, name in ((self.list_id, f"Campaign {self.tag}"), (self.list2_id, f"Campaign2 {self.tag}")):
            await self.conn.execute(
                """
                INSERT INTO campaign_lists (id, name, created_at, organization_id)
                VALUES ($1,$2,$3,$4)
                """,
                lid, name, now, self.org_id,
            )

        specs = [
            ("rep-a", self.org_id, "employee", 1, 1, 1, 0),
            ("rep-b", self.org_id, "employee", 1, 1, 1, 0),
            ("inbound", self.org_id, "employee", 0, 0, 0, 1),
            ("agentonly", self.org_id, "employee", 0, 1, 0, 0),
            ("mgr", self.org_id, "manager", 1, 1, 1, 1),
            ("admin", self.org_id, "admin", 1, 1, 1, 1),
            ("other", self.org2_id, "employee", 1, 1, 1, 1),
        ]
        for username, org_id, role, prospect, agent, buyer, inbound in specs:
            op_id = f"op-{username}-{self.tag}"
            self.operator_ids[username] = op_id
            self.operator_meta[username] = {
                "role": role,
                "org": org_id,
                "prospect": prospect,
                "agent": agent,
                "buyer": buyer,
                "inbound": inbound,
            }
            await self.conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, prospect_dialer_access,
                    agent_dialer_access, buyer_dialer_access, receives_inbound_calls
                ) VALUES ($1,$2,'x',$3,$4,$5,$6,$7,1,$8,$9,$10,$11)
                """,
                op_id,
                f"{username}-{self.tag}",
                now,
                username.title(),
                "Tester",
                role,
                org_id,
                prospect,
                agent,
                buyer,
                inbound,
            )
        mgr_id = self.operator_ids["mgr"]
        for username in ("rep-a", "rep-b", "inbound", "agentonly"):
            await self.conn.execute(
                "UPDATE operators SET manager_id = $1 WHERE id = $2",
                mgr_id, self.operator_ids[username],
            )
        return self

    def user(self, username: str) -> dict:
        op_id = self.operator_ids[username]
        meta = self.operator_meta[username]
        return {
            "sub": f"{username}-{self.tag}",
            "username": f"{username}-{self.tag}",
            "operator_id": op_id,
            "role": meta["role"],
            "organization_id": meta["org"],
            "prospect_dialer_access": bool(meta["prospect"]),
            "agent_dialer_access": bool(meta["agent"]),
            "buyer_dialer_access": bool(meta["buyer"]),
            "receives_inbound_calls": bool(meta["inbound"]),
        }

    async def add_agent(
        self, suffix: str, *, phone=None, phone_secondary=None, phone_type="direct",
        owner=None, org=None, list_id=None, status="Cold", phone_deleted=False,
    ):
        agent_id = f"agent-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO agents (
                id, full_name, phone, phone_secondary, phone_type, created_at,
                updated_at, source, organization_id, list_id, connection_status,
                do_not_contact, owner_operator_id, licensed_city, licensed_state
            ) VALUES ($1,$2,$3,$4,$5,$6,$6,'manual',$7,$8,$9,0,$10,'Nashville','TN')
            """,
            agent_id,
            f"Agent {suffix}",
            phone or f"615555{suffix[:4].zfill(4)}",
            phone_secondary,
            phone_type,
            _now(),
            org or self.org_id,
            list_id or self.list_id,
            status,
            owner,
        )
        return agent_id

    async def add_buyer(
        self, suffix: str, *, phone=None, owner=None, org=None, list_id=None,
        status="Cold",
    ):
        buyer_id = f"buyer-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, source, created_at,
                updated_at, list_id, assigned_representative_id, relationship_status,
                do_not_contact
            ) VALUES ($1,$2,$3,$4,'manual',$5,$5,$6,$7,$8,0)
            """,
            buyer_id,
            org or self.org_id,
            f"Buyer {suffix}",
            phone or f"629555{suffix[:4].zfill(4)}",
            _now(),
            list_id or self.list_id,
            owner,
            status,
        )
        await self.conn.execute(
            "INSERT INTO buyer_markets (id, buyer_id, city, state, provenance, created_at) "
            "VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
            f"bm-{buyer_id}", buyer_id, _now(),
        )
        return buyer_id

    async def add_lead(
        self, suffix: str, *, phone=None, owner=None, org=None, list_id=None,
        agent_id=None, potential_contacts=None,
    ):
        lead_id = f"lead-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, list_id, buyer_intent,
                do_not_contact, agent_id, assigned_representative_id, city, state,
                potential_contacts
            ) VALUES ($1,'https://example.test/listing',$2,$3,$4,'Prospect',$5,$5,
                      $6,$7,0,0,$8,$9,'Nashville','TN',$10)
            """,
            lead_id,
            f"{suffix} Main St, Nashville, TN",
            f"Owner {suffix}",
            phone or f"615555{suffix[:4].zfill(4)}",
            _now(),
            org or self.org_id,
            list_id or self.list_id,
            agent_id,
            owner,
            json.dumps(potential_contacts) if potential_contacts else None,
        )
        return lead_id

    async def add_call(
        self,
        *,
        direction="outbound",
        contact_type=None,
        contact_id=None,
        created_at=None,
        duration=0,
        disposition=None,
        provider_status=None,
        business_outcome=None,
        operator_id=None,
        initiated_by=None,
        answered_by=None,
        owner_at_call=None,
        recording_sid=None,
        org=None,
        contact_phone=None,
        contact_name=None,
        from_phone=None,
        to_phone=None,
        context_list_id=None,
        call_sid=None,
    ):
        call_id = f"call-{uuid.uuid4().hex[:10]}-{self.tag}"
        call_sid = call_sid or f"CA-{call_id}"
        lead_id = contact_id if contact_type == "lead" else None
        agent_id = contact_id if contact_type == "agent" else None
        buyer_id = contact_id if contact_type == "buyer" else None
        await self.conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
                disposition, created_at, operator_id, organization_id,
                contact_phone, contact_phone_key, contact_name_snapshot,
                from_phone_key, to_phone_key, provider_status,
                initiated_by_operator_id, answered_by_operator_id,
                relationship_owner_operator_id_at_call, business_outcome,
                recording_sid, context_list_id
            ) VALUES (
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,
                $12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23
            )
            """,
            call_id, call_sid, lead_id, agent_id, buyer_id, direction, duration,
            disposition, created_at or _now(), operator_id, org or self.org_id,
            contact_phone, phone_key(contact_phone) if contact_phone else None,
            contact_name,
            phone_key(from_phone) if from_phone else None,
            phone_key(to_phone) if to_phone else None,
            provider_status, initiated_by, answered_by, owner_at_call,
            business_outcome, recording_sid, context_list_id,
        )
        return call_id

    async def add_conversation(
        self, suffix: str, *, contact_type=None, contact_id=None, phone=None,
        assigned_operator_id=None,
    ):
        conv_id = f"conv-{suffix}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                contact_name, status, last_message_at, created_at,
                assigned_operator_id
            ) VALUES ($1,$2,$3,$4,$5,$6,'open',$7,$7,$8)
            """,
            conv_id, self.org_id, contact_type, contact_id,
            phone or f"615555{suffix[:4].zfill(4)}", f"Conversation {suffix}",
            _now(), assigned_operator_id,
        )
        return conv_id

    async def add_message(self, conversation_id: str, direction: str, body: str = "Hi"):
        msg_id = f"msg-{uuid.uuid4().hex[:10]}-{self.tag}"
        await self.conn.execute(
            """
            INSERT INTO sms_messages (
                id, conversation_id, direction, body, status, created_at, operator_id
            ) VALUES ($1,$2,$3,$4,'delivered',$5,NULL)
            """,
            msg_id, conversation_id, direction, body, _now(),
        )
        return msg_id

    async def cleanup(self):
        orgs = [self.org_id, self.org2_id]
        statements = [
            "DELETE FROM communication_notes WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_obligation_events WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_obligation_sources WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_legacy_review WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_phone_associations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_phone_classifications WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM communication_intake_exceptions WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM organization_communication_numbers WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM call_logs WHERE organization_id = ANY($1::TEXT[]) OR agent_id IN (SELECT id FROM agents WHERE organization_id = ANY($1::TEXT[])) OR buyer_id IN (SELECT id FROM buyers WHERE organization_id = ANY($1::TEXT[])) OR lead_id IN (SELECT id FROM leads WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM event_assignment_history WHERE event_id IN (SELECT id FROM events WHERE organization_id = ANY($1::TEXT[]))",
            "DELETE FROM events WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM relationship_status_history WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM relationship_ownership_history WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_acquisition_events WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_meaningful_interactions WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])",
            "DELETE FROM active_call_sessions WHERE organization_id = ANY($1::TEXT[])",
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
        await self.conn.execute(
            "DELETE FROM campaign_lists WHERE id = ANY($1::TEXT[])",
            [self.list_id, self.list2_id],
        )
        await self.conn.execute(
            "DELETE FROM operators WHERE organization_id = ANY($1::TEXT[])", orgs
        )
        await self.conn.execute(
            "DELETE FROM organizations WHERE id = ANY($1::TEXT[])", orgs
        )


def _run(coro):
    return asyncio.run(coro)


# ── Phase 2A: identity / org resolution ───────────────────────────────────


def test_migration_094_and_095_ddl_is_idempotent():
    async def run():
        conn = await _connect()
        try:
            for statement in [*mig094.get_migration_sql(), *mig095.get_migration_sql()]:
                if statement.strip().upper().startswith("WITH"):
                    continue
                await conn.execute(statement)
            for table in (
                "organization_communication_numbers",
                "contact_phone_associations",
                "communication_phone_classifications",
                "communication_intake_exceptions",
                "communication_obligations",
                "communication_obligation_sources",
                "communication_obligation_events",
                "communication_legacy_review",
                "communication_notes",
            ):
                exists = await conn.fetchval(
                    "SELECT to_regclass($1) IS NOT NULL", table
                )
                assert exists, table
        finally:
            await conn.close()

    _run(run())


def test_phone_resolver_primary_secondary_ambiguous_associations_and_broker_exclusion():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            # Unique primary + secondary matching
            agent_primary = await fx.add_agent(
                "1001", phone="(615) 555-0101", owner=rep_a
            )
            agent_secondary = await fx.add_agent(
                "1002", phone="6155550201", phone_secondary="615-555-0102", owner=rep_a
            )
            # Brokerage line must be excluded.
            await fx.add_agent("1003", phone="6155550103", phone_type="broker", owner=rep_a)
            # Shared number across agent + buyer -> ambiguous, no priority pick.
            await fx.add_agent("1004", phone="6155550104", owner=rep_a)
            buyer_shared = await fx.add_buyer("1004", phone="6155550104", owner=rep_a)
            # Manual association to a lead
            lead_id = await fx.add_lead(
                "assoc", phone="6155550199", owner=rep_a,
                potential_contacts=[{"name": "Alternate Contact", "phones": ["6155550198"]}],
            )
            await conn.execute(
                """
                INSERT INTO contact_phone_associations (
                    id, organization_id, phone_key, phone, entity_type, entity_id,
                    label, source, created_by_operator_id, created_at
                ) VALUES ($1,$2,$3,$4,'lead',$5,'assoc','manual',$6,$7)
                """,
                f"assoc-{fx.tag}", fx.org_id, "6155550197", "6155550197",
                lead_id, rep_a, _now(),
            )
            # Cross-org duplicate number must not leak.
            await fx.add_agent("2001", phone="6155550101", org=fx.org2_id, owner=fx.operator_ids["other"])

            resolver = PhoneIdentityService(conn)
            unique = await resolver.resolve("6155550101", fx.org_id)
            assert unique["resolution"] == "unique"
            assert unique["selected"]["entity_id"] == agent_primary
            assert unique["selected"]["match_sources"] == ["primary"]

            secondary = await resolver.resolve("6155550102", fx.org_id)
            assert secondary["selected"]["entity_id"] == agent_secondary
            assert "secondary" in secondary["selected"]["match_sources"]

            # Shared agent+buyer number is ambiguous; explicit context selects.
            ambiguous = await resolver.resolve("6155550104", fx.org_id)
            assert ambiguous["resolution"] == "ambiguous"
            assert ambiguous["selected"] is None
            assert len(ambiguous["matches"]) == 2
            ctx = await resolver.resolve(
                "6155550104", fx.org_id, context_entity=("buyer", buyer_shared)
            )
            assert ctx["selected"]["entity_id"] == buyer_shared
            assert ctx["resolution"] == "context"

            # Broker exclusion
            broker = await resolver.resolve("6155550103", fx.org_id)
            assert broker["resolution"] == "unmatched"

            # Potential contact match
            potential = await resolver.resolve("6155550198", fx.org_id)
            assert any(m["entity_type"] == "lead" and m["entity_id"] == lead_id for m in potential["matches"])
            assert "potential_contact" in next(
                m for m in potential["matches"] if m["entity_id"] == lead_id
            )["match_sources"]

            # Manual association match
            assoc = await resolver.resolve("6155550197", fx.org_id)
            assert assoc["selected"]["entity_id"] == lead_id
            assert "manual_association" in assoc["selected"]["match_sources"]

            # Cross-org isolation: org1 sees its one agent; org2 sees its own.
            org2 = await resolver.resolve("6155550101", fx.org2_id)
            assert len(org2["matches"]) == 1
            assert org2["matches"][0]["organization_id"] == fx.org2_id
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_organization_resolution_mapping_conflict_and_idempotent_exception():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            svc = CommunicationOrganizationService(conn)
            # Two non-demo orgs exist in this fixture (+ platform default orgs),
            # so an unmapped inbound number cannot safely fall back.
            assert await svc.resolve_inbound("6155550190") is None

            exc1 = await svc.record_intake_exception(
                channel="call", reason="organization_unresolved",
                provider_sid="CA-unknown-1", from_phone="6155550190",
                to_phone="6155550000",
            )
            exc2 = await svc.record_intake_exception(
                channel="call", reason="organization_unresolved",
                provider_sid="CA-unknown-1", from_phone="6155550190",
                to_phone="6155550000",
            )
            assert exc1 == exc2
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM communication_intake_exceptions WHERE id=$1", exc1
            )
            assert count == 1

            await conn.execute(
                """
                INSERT INTO organization_communication_numbers (
                    id, organization_id, phone, phone_key, messaging_service_sid,
                    label, is_active, created_at
                ) VALUES ($1,$2,'6155550000',$3,'MG-test',$4,1,$5)
                """,
                f"num-{fx.tag}", fx.org_id, phone_key("6155550000"), "Main", _now(),
            )
            assert await svc.resolve_inbound("6155550000") == fx.org_id
            assert await svc.resolve_inbound(None, "MG-test") == fx.org_id

            # Conflicting phone/service mappings refuse to pick a side.
            await conn.execute(
                """
                INSERT INTO organization_communication_numbers (
                    id, organization_id, phone, phone_key, messaging_service_sid,
                    label, is_active, created_at
                ) VALUES ($1,$2,'6155550001',$3,'MG-other',$4,1,$5)
                """,
                f"num2-{fx.tag}", fx.org2_id, phone_key("6155550001"), "Other", _now(),
            )
            assert await svc.resolve_inbound("6155550000", "MG-other") is None
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


# ── Phase 2A: obligations / notes / audit ─────────────────────────────────


def test_obligation_merge_assignment_attempts_resolution_concurrency_and_reopen():
    async def run():
        conn = await _connect()
        other_conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            rep_c = fx.user("admin")
            buyer_id = await fx.add_buyer("ob1", phone="6155550301", owner=rep_a["operator_id"])
            oldest_ts = _ago(days=4)
            call1 = await fx.add_call(
                direction="inbound", contact_type="buyer", contact_id=buyer_id,
                disposition="missed", provider_status="missed", created_at=oldest_ts,
                org=fx.org_id, contact_phone="6155550301", owner_at_call=rep_a["operator_id"],
            )
            call2 = await fx.add_call(
                direction="inbound", contact_type="buyer", contact_id=buyer_id,
                disposition="missed", provider_status="missed", created_at=_ago(days=2),
                org=fx.org_id, contact_phone="6155550301", owner_at_call=rep_a["operator_id"],
            )
            svc = CommunicationObligationService(conn)
            first = await svc.create_or_merge_callback(
                organization_id=fx.org_id,
                phone="6155550301",
                context_key=f"buyer:{buyer_id}",
                contact_type="buyer",
                contact_id=buyer_id,
                origin="missed_inbound_call",
                assigned_operator_id=rep_a["operator_id"],
                assignment_source="relationship_owner",
                actor_operator_id=rep_a["operator_id"],
                first_required_attention_at=oldest_ts,
                sources=[
                    {"source_type": "call_log", "source_id": call1, "source_role": "missed_call"},
                    {"source_type": "call_log", "source_id": call2, "source_role": "missed_call"},
                ],
            )
            assert first["state"] == "needs_callback"
            assert first["source_count"] == 2
            assert first["first_required_attention_at"] == oldest_ts
            original_clock = first["first_required_attention_at"]

            call3 = await fx.add_call(
                direction="inbound", contact_type="buyer", contact_id=buyer_id,
                disposition="missed", provider_status="missed", created_at=_ago(days=1),
                org=fx.org_id, contact_phone="6155550301",
            )
            merged = await svc.create_or_merge_callback(
                organization_id=fx.org_id,
                phone="6155550301",
                context_key=f"buyer:{buyer_id}",
                contact_type="buyer",
                contact_id=buyer_id,
                origin="missed_inbound_call",
                actor_operator_id=rep_a["operator_id"],
                sources=[{"source_type": "call_log", "source_id": call3, "source_role": "missed_call"}],
            )
            assert merged["id"] == first["id"]
            assert merged["source_count"] == 3
            assert merged["first_required_attention_at"] == original_clock

            # Distinct context for a shared number creates a separate obligation.
            other_ctx = await svc.create_or_merge_callback(
                organization_id=fx.org_id,
                phone="6155550301",
                context_key=f"lead:other-{fx.tag}",
                origin="employee_created",
                actor_operator_id=rep_a["operator_id"],
            )
            assert other_ctx["id"] != first["id"]

            # Employee can release/claim own or unassigned; cannot steal another's.
            released = await svc.assign(
                first["id"], organization_id=fx.org_id, new_assignee_operator_id=None,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
                scoped_operator_ids=[rep_a["operator_id"]], reason="Shift ended",
            )
            assert released["assigned_operator_id"] is None
            claimed = await svc.assign(
                first["id"], organization_id=fx.org_id,
                new_assignee_operator_id=rep_b["operator_id"],
                actor_operator_id=rep_b["operator_id"], actor_role="employee",
                scoped_operator_ids=[rep_b["operator_id"]],
            )
            assert claimed["assigned_operator_id"] == rep_b["operator_id"]
            with pytest.raises(ObligationForbidden):
                await svc.assign(
                    first["id"], organization_id=fx.org_id,
                    new_assignee_operator_id=rep_a["operator_id"],
                    actor_operator_id=rep_a["operator_id"], actor_role="employee",
                    scoped_operator_ids=[rep_a["operator_id"]],
                )
            # Manager may reassign within team.
            reassigned = await svc.assign(
                first["id"], organization_id=fx.org_id,
                new_assignee_operator_id=rep_a["operator_id"],
                actor_operator_id=rep_a["operator_id"], actor_role="manager",
                scoped_operator_ids=[rep_a["operator_id"], rep_b["operator_id"]],
                reason="Coverage",
            )
            assert reassigned["assigned_operator_id"] == rep_a["operator_id"]

            # Attempt recording updates counters/timestamps without resolving.
            attempted = await svc.record_attempt(
                first["id"], organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], source_call_id=call3,
            )
            assert attempted["attempt_count"] == 1
            assert attempted["first_addressed_at"] is not None
            assert attempted["first_successful_contact_at"] is None
            assert attempted["state"] == "needs_callback"

            # Simulated scheduled obligation returns to needs_callback on
            # unsuccessful attempt, clearing the stale schedule.
            await conn.execute(
                """
                UPDATE communication_obligations
                SET state='scheduled', scheduled_for=$2, scheduled_event_id=NULL
                WHERE id=$1
                """,
                other_ctx["id"], _ago(days=-1),
            )
            back = await svc.record_attempt(
                other_ctx["id"], organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], clear_schedule=True,
            )
            assert back["state"] == "needs_callback"
            assert back["scheduled_for"] is None

            # Concurrent resolution: first wins, second conflicts.
            async def do_resolve(conn_x):
                return await CommunicationObligationService(conn_x).resolve(
                    first["id"], organization_id=fx.org_id,
                    actor_operator_id=rep_a["operator_id"],
                    reason="productive_conversation", successful_contact=True,
                )

            results = await asyncio.gather(
                do_resolve(conn), do_resolve(other_conn), return_exceptions=True
            )
            successes = [r for r in results if isinstance(r, dict)]
            conflicts = [r for r in results if isinstance(r, ObligationConflict)]
            assert len(successes) == 1
            assert len(conflicts) == 1
            resolved = successes[0]
            assert resolved["state"] == "resolved"
            assert resolved["resolved_at"] is not None
            assert resolved["first_successful_contact_at"] is not None

            # Dismiss validation + reopen audit.
            with pytest.raises(ObligationInvalid):
                await svc.dismiss(
                    other_ctx["id"], organization_id=fx.org_id,
                    actor_operator_id=rep_a["operator_id"], reason="other", notes=" ",
                )
            dismissed = await svc.dismiss(
                other_ctx["id"], organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], reason="spam",
            )
            assert dismissed["state"] == "dismissed"
            reopened = await svc.reopen(
                other_ctx["id"], organization_id=fx.org_id,
                actor_operator_id=rep_b["operator_id"], reason="Mistaken dismissal",
            )
            assert reopened["state"] == "needs_callback"
            assert reopened["reopened_count"] == 1
            assert reopened["dismissed_at"] is None

            # Audit + notes + role guard for admin.
            event_types = [
                r["event_type"] for r in await conn.fetch(
                    "SELECT event_type FROM communication_obligation_events WHERE obligation_id=$1 ORDER BY created_at, id",
                    first["id"],
                )
            ]
            for expected in ("created", "assigned", "released", "reassigned", "attempt_recorded", "resolved"):
                assert expected in event_types
            notes = CommunicationNoteService(conn)
            note = await notes.create_note(
                organization_id=fx.org_id,
                author_operator_id=rep_a["operator_id"],
                body="Caller asked for a morning callback.",
                call_log_id=call1,
                obligation_id=first["id"],
                contact_type="buyer",
                contact_id=buyer_id,
            )
            assert note["author_name"] == "Rep-A Tester"
            assert len(await notes.list_for_call(call1, fx.org_id)) == 1
        finally:
            await fx.cleanup()
            await other_conn.close()
            await conn.close()

    _run(run())


def test_message_response_obligation_lifecycle_keeps_conversation_assignment_authoritative():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            buyer_id = await fx.add_buyer("m1", phone="6155550401", owner=rep_a["operator_id"])
            conv_id = await fx.add_conversation(
                "m1", contact_type="buyer", contact_id=buyer_id,
                phone="6155550401", assigned_operator_id=rep_a["operator_id"],
            )
            msg1 = await fx.add_message(conv_id, "inbound", "Are you still buying?")
            svc = CommunicationObligationService(conn)
            first = await svc.record_inbound_message(
                organization_id=fx.org_id, conversation_id=conv_id, message_id=msg1,
            )
            assert first["kind"] == "message_response"
            assert first["state"] == "needs_response"
            assert first["assigned_operator_id"] is None  # conversation owns responsibility

            msg2 = await fx.add_message(conv_id, "outbound", "Yes, let's talk.")
            awaiting = await svc.record_outbound_message(
                organization_id=fx.org_id, conversation_id=conv_id, message_id=msg2,
            )
            assert awaiting["state"] == "awaiting_reply"
            assert awaiting["first_addressed_at"] is not None

            msg3 = await fx.add_message(conv_id, "inbound", "Call me tomorrow.")
            needs_again = await svc.record_inbound_message(
                organization_id=fx.org_id, conversation_id=conv_id, message_id=msg3,
            )
            assert needs_again["id"] == first["id"]
            assert needs_again["state"] == "needs_response"

            resolved = await svc.resolve(
                first["id"], organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], reason="manual",
            )
            assert resolved["state"] == "resolved"
            msg4 = await fx.add_message(conv_id, "inbound", "One more question")
            reopened = await svc.record_inbound_message(
                organization_id=fx.org_id, conversation_id=conv_id, message_id=msg4,
            )
            assert reopened["id"] != first["id"]
            assert reopened["state"] == "needs_response"
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_legacy_callback_list_migration_is_conservative_and_idempotent():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            # 1) Reliable unresolved missed call -> obligation with sources.
            agent_ok = await fx.add_agent(
                "legacy1", phone="6155550501", owner=rep_a,
                list_id="agent-callbacks-list",
            )
            missed1 = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=agent_ok,
                created_at=_ago(days=3), org=fx.org_id, contact_phone="6155550501",
                disposition="missed", provider_status="missed",
            )
            missed2 = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=agent_ok,
                created_at=_ago(days=2), org=fx.org_id, contact_phone="6155550501",
                disposition="missed", provider_status="missed",
            )
            # 2) Missed call addressed afterward -> no obligation.
            buyer_done = await fx.add_buyer(
                "legacy2", phone="6155550502", owner=rep_a,
                list_id="buyer-callbacks-list",
            )
            await fx.add_call(
                direction="inbound", contact_type="buyer", contact_id=buyer_done,
                created_at=_ago(days=4), org=fx.org_id, contact_phone="6155550502",
                disposition="missed", provider_status="missed",
            )
            await fx.add_call(
                direction="outbound", contact_type="buyer", contact_id=buyer_done,
                created_at=_ago(days=1), duration=120, org=fx.org_id,
                contact_phone="6155550502", disposition="Answered",
            )
            # 3) Legacy list entry without missed-call evidence -> review.
            lead_review = await fx.add_lead(
                "legacy3", phone="6155550503", owner=rep_a,
                list_id="prospect-callbacks-list",
            )
            # 4) Missing phone -> review.
            lead_nophone = await fx.add_lead(
                "legacy4", phone="", owner=rep_a,
                list_id="prospect-callbacks-list",
            )
            await fx.add_call(
                direction="inbound", contact_type="lead", contact_id=lead_nophone,
                created_at=_ago(days=2), org=fx.org_id,
                disposition="missed", provider_status="missed",
            )

            # Re-execute the idempotent backfill portion without dropping tables.
            for statement in mig095.get_migration_sql():
                if statement.strip().upper().startswith(("CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE")):
                    continue
                await conn.execute(statement)

            rows = await conn.fetch(
                "SELECT * FROM communication_obligations WHERE organization_id=$1 AND origin='legacy_callback_list'",
                fx.org_id,
            )
            assert len(rows) == 1
            obligation = dict(rows[0])
            assert obligation["contact_id"] == agent_ok
            assert obligation["source_count"] == 2
            assert obligation["assigned_operator_id"] == rep_a
            sources = await conn.fetch(
                "SELECT source_id FROM communication_obligation_sources WHERE obligation_id=$1",
                obligation["id"],
            )
            assert {r["source_id"] for r in sources} == {missed1, missed2}

            reviews = await conn.fetch(
                "SELECT entity_id, reason FROM communication_legacy_review WHERE organization_id=$1",
                fx.org_id,
            )
            review_map = {r["entity_id"]: r["reason"] for r in reviews}
            assert review_map.get(lead_review) == "legacy_list_without_missed_call"
            assert review_map.get(lead_nophone) == "legacy_list_phone_missing"
            assert buyer_done not in review_map

            # Second run creates nothing new.
            for statement in mig095.get_migration_sql():
                if statement.strip().upper().startswith(("CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE")):
                    continue
                await conn.execute(statement)
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_obligations WHERE organization_id=$1 AND origin='legacy_callback_list'",
                fx.org_id,
            ) == 1
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM communication_legacy_review WHERE organization_id=$1",
                fx.org_id,
            ) == len(review_map)
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


# ── Phase 2B: Calls workspace visibility / filters / details ──────────────


def test_calls_visibility_across_employee_manager_admin_inbound_only_and_orgs():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            inbound = fx.user("inbound")
            mgr = fx.user("mgr")
            admin = fx.user("admin")
            other = fx.user("other")

            agent_a = await fx.add_agent("vis1", phone="6155550601", owner=rep_a["operator_id"], status="Active")
            buyer_a = await fx.add_buyer("vis2", phone="6155550602", owner=rep_a["operator_id"])
            lead_a = await fx.add_lead("vis3", phone="6155550603", owner=rep_b["operator_id"])

            # Owned by rep A, missed inbound, unassigned operator -> assigned obligation to A.
            old_missed_ts = _ago(days=45)
            missed_old_call = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=agent_a,
                created_at=old_missed_ts, disposition="missed", provider_status="missed",
                org=fx.org_id, contact_phone="6155550601",
                recording_sid="RE-agent-a",
            )
            missed_recent_call = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=agent_a,
                created_at=_ago(days=2), disposition="missed", provider_status="missed",
                org=fx.org_id, contact_phone="6155550601",
            )
            # Another rep handles a call on rep A's owned buyer -> A sees My Relationships.
            buyer_call_by_b = await fx.add_call(
                direction="outbound", contact_type="buyer", contact_id=buyer_a,
                created_at=_ago(days=1), duration=90, disposition="Answered",
                operator_id=rep_b["username"], initiated_by=rep_b["operator_id"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
                contact_phone="6155550602",
            )
            # Rep B's own lead call (owned by B) -> A should not see.
            b_own_call = await fx.add_call(
                direction="outbound", contact_type="lead", contact_id=lead_a,
                created_at=_ago(days=1), duration=30, disposition="Answered",
                operator_id=rep_b["username"], initiated_by=rep_b["operator_id"],
                owner_at_call=rep_b["operator_id"], org=fx.org_id,
                contact_phone="6155550603",
            )
            # Unknown inbound missed, org1, no contact.
            unknown_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                created_at=_ago(days=1), disposition="missed", provider_status="missed",
                org=fx.org_id, contact_phone="6155550699",
            )
            # Old call outside 30-day default window.
            old_call = await fx.add_call(
                direction="outbound", contact_type="buyer", contact_id=buyer_a,
                created_at=_ago(days=45), duration=60, disposition="Answered",
                operator_id=rep_a["username"], initiated_by=rep_a["operator_id"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
                contact_phone="6155550602",
            )
            # Cross-org call
            other_agent = await fx.add_agent("vis-other", phone="6155550611", owner=other["operator_id"], org=fx.org2_id)
            other_call = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=other_agent,
                created_at=_ago(days=1), disposition="missed", provider_status="missed",
                org=fx.org2_id, contact_phone="6155550611",
            )

            svc = CallService(conn)
            ob_svc = CommunicationObligationService(conn)
            assigned_ob = await ob_svc.create_or_merge_callback(
                organization_id=fx.org_id, phone="6155550601",
                context_key=f"agent:{agent_a}", contact_type="agent", contact_id=agent_a,
                origin="missed_inbound_call", assigned_operator_id=rep_a["operator_id"],
                assignment_source="relationship_owner", actor_operator_id=rep_a["operator_id"],
                first_required_attention_at=old_missed_ts,
                sources=[
                    {"source_type": "call_log", "source_id": missed_old_call, "source_role": "missed_call"},
                    {"source_type": "call_log", "source_id": missed_recent_call, "source_role": "missed_call"},
                ],
            )
            unassigned_ob = await ob_svc.create_or_merge_callback(
                organization_id=fx.org_id, phone="6155550699",
                context_key="", origin="missed_inbound_call", actor_operator_id=admin["operator_id"],
                first_required_attention_at=_ago(days=1),
                sources=[{"source_type": "call_log", "source_id": unknown_call, "source_role": "missed_call"}],
            )

            # Rep A: own assigned work, owned relationship call, unassigned agent
            # work via scope, not B's own lead call, not unknown (not inbound eligible),
            # not cross-org, and old call excluded by default date.
            a_list = await svc.list_calls(rep_a)
            a_ids = {i["id"] for i in a_list["items"]}
            assert missed_recent_call in a_ids
            assert buyer_call_by_b in a_ids
            assert b_own_call not in a_ids
            assert unknown_call not in a_ids
            assert old_call not in a_ids
            assert missed_old_call not in a_ids
            assert other_call not in a_ids
            # Unassigned unknown has contact_type=None, so A's domain-only scope
            # does not grant it; A should not see it.
            assert unassigned_ob["id"] not in {i["open_obligation_id"] for i in a_list["items"]}

            # Rep A with explicit old date sees old calls.
            a_old = await svc.list_calls(rep_a, date_from=_ago(days=60), date_to=_now())
            assert old_call in {i["id"] for i in a_old["items"]}
            assert missed_old_call in {i["id"] for i in a_old["items"]}

            # Inbound-only sees unknown call (all unidentified inbound work) and
            # its unassigned obligation, but not general agent/buyer calls.
            inb_list = await svc.list_calls(inbound)
            inb_ids = {i["id"] for i in inb_list["items"]}
            assert unknown_call in inb_ids
            assert missed_recent_call not in inb_ids
            assert buyer_call_by_b not in inb_ids
            assert other_call not in inb_ids
            # If inbound-only handled a buyer call, they retain own activity but
            # contact/recording context is restricted (no buyer scope).
            handled = await fx.add_call(
                direction="inbound", contact_type="buyer", contact_id=buyer_a,
                created_at=_ago(days=1), duration=20, disposition="Answered",
                operator_id=inbound["username"], answered_by=inbound["operator_id"],
                owner_at_call=rep_a["operator_id"], org=fx.org_id,
                contact_phone="6155550602", recording_sid="RE-inbound-handled",
            )
            inb_with_own = await svc.list_calls(inbound)
            own_row = next(i for i in inb_with_own["items"] if i["id"] == handled)
            assert own_row["contact_context_restricted"] is True
            assert own_row["recording_available"] is True
            assert own_row["recording_authorized"] is False
            assert own_row["recording_sid"] is None

            # Manager sees self + direct reports' own/owned/assigned work, but
            # not other-org calls.
            mgr_list = await svc.list_calls(mgr)
            mgr_ids = {i["id"] for i in mgr_list["items"]}
            assert {missed_recent_call, buyer_call_by_b, b_own_call, unknown_call}.issubset(mgr_ids)
            assert other_call not in mgr_ids

            # Admin sees organization-wide, not cross-org.
            admin_list = await svc.list_calls(admin)
            admin_ids = {i["id"] for i in admin_list["items"]}
            assert {missed_recent_call, buyer_call_by_b, b_own_call, unknown_call}.issubset(admin_ids)
            assert other_call not in admin_ids

            # Other-org user never sees org1 rows.
            other_list = await svc.list_calls(other)
            assert {i["id"] for i in other_list["items"]} == {other_call}

            # Responsibility filters
            my_calls_a = await svc.list_calls(
                rep_a, responsibility="my_calls", date_from=_ago(days=60)
            )
            own_ids = {i["id"] for i in my_calls_a["items"]}
            assert own_ids == {old_call}
            # Missed inbound has no operator attribution and is not "My Calls".
            assert missed_recent_call not in own_ids

            rel_a = await svc.list_calls(rep_a, responsibility="my_relationships", date_from=_ago(days=60))
            rel_ids = {i["id"] for i in rel_a["items"]}
            assert {buyer_call_by_b, old_call, missed_old_call, missed_recent_call}.issubset(rel_ids)
            assert b_own_call not in rel_ids

            assigned_a = await svc.list_calls(rep_a, responsibility="assigned_to_me")
            assert {i["id"] for i in assigned_a["items"]} == {missed_recent_call}

            # Inbound unassigned visible only to inbound handler/admin, not A.
            unassigned_inb = await svc.list_calls(inbound, responsibility="unassigned")
            assert {i["id"] for i in unassigned_inb["items"]} == {unknown_call}

            team_mgr = await svc.list_calls(mgr, responsibility="team")
            team_ids = {i["id"] for i in team_mgr["items"]}
            assert {missed_recent_call, buyer_call_by_b, b_own_call}.issubset(team_ids)

            employee_filter = await svc.list_calls(
                mgr, responsibility="employee", operator_id=rep_b["operator_id"]
            )
            assert {i["id"] for i in employee_filter["items"]} == {buyer_call_by_b, b_own_call}

            # Out-of-scope employee filter is forbidden.
            with pytest.raises(CallsForbidden):
                await svc.list_calls(rep_a, responsibility="employee", operator_id=rep_b["operator_id"])

            # Needs Callback is grouped and includes >30-day outstanding work
            # without an explicit date filter; repeated missed calls merged into
            # the same obligation and the original response clock was preserved.
            needs = await svc.list_needs_callback(rep_a)
            assert needs["total"] == 1
            assert needs["items"][0]["id"] == assigned_ob["id"]
            assert needs["items"][0]["source_count"] == 2
            assert needs["items"][0]["first_required_attention_at"] == old_missed_ts

            inb_needs = await svc.list_needs_callback(inbound)
            assert {i["id"] for i in inb_needs["items"]} == {unassigned_ob["id"]}

            # Domain filter restrictions and invalid queries.
            with pytest.raises(CallsForbidden):
                await CallService(conn).list_calls(fx.user("agentonly"), contact_type="buyer")
            with pytest.raises(CallQueryInvalid):
                await svc.list_calls(rep_a, view="bogus")
            with pytest.raises(CallsNotFound):
                await svc.get_call_detail("missing-call", rep_a)
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_call_filters_details_contact_candidates_notes_messages_and_recording_auth():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            admin = fx.user("admin")
            # Shared phone on agent and buyer -> ambiguous contact candidates.
            agent_id = await fx.add_agent(
                "det1", phone="6155550701", owner=rep_a["operator_id"],
                status="Nurture", list_id=fx.list_id,
            )
            buyer_id = await fx.add_buyer(
                "det1b", phone="6155550701", owner=rep_b["operator_id"],
                status="Active", list_id=fx.list2_id,
            )
            call_id = await fx.add_call(
                direction="inbound", contact_type="agent", contact_id=agent_id,
                created_at=_ago(days=1), duration=0, disposition="missed",
                provider_status="missed", org=fx.org_id, contact_phone="6155550701",
                contact_name="Agent det1", recording_sid="RE-detail-1",
                context_list_id=fx.list_id,
            )
            # Recent call on same entity and recent SMS conversation/message.
            recent_call = await fx.add_call(
                direction="outbound", contact_type="agent", contact_id=agent_id,
                created_at=_ago(days=0, minutes=30), duration=45,
                disposition="Answered", operator_id=rep_a["username"],
                initiated_by=rep_a["operator_id"], owner_at_call=rep_a["operator_id"],
                org=fx.org_id, contact_phone="6155550701",
                recording_sid="RE-recent-authorized",
            )
            conv_id = await fx.add_conversation(
                "detail", contact_type="agent", contact_id=agent_id, phone="6155550701",
            )
            await fx.add_message(conv_id, "inbound", "Recent inbound message")
            msg_service = CommunicationNoteService(conn)
            await msg_service.create_note(
                organization_id=fx.org_id, author_operator_id=rep_a["operator_id"],
                body="Existing call note", call_log_id=call_id,
                contact_type="agent", contact_id=agent_id,
            )

            svc = CallService(conn)
            detail = await svc.get_call_detail(call_id, rep_a)
            assert detail["call"]["id"] == call_id
            assert detail["contact"]["resolution"] == "context"
            assert detail["contact"]["shared_line"] is False
            assert {c["entity_id"] for c in detail["contact"]["candidates"]} == {agent_id, buyer_id}
            assert len(detail["notes"]) == 1
            assert detail["notes"][0]["body"] == "Existing call note"
            assert recent_call in {c["id"] for c in detail["recent_calls"]}
            assert detail["recent_messages"][0]["body"] == "Recent inbound message"
            assert detail["associated_context"]["brokerage"] is None  # not set in fixture default
            # Rep A owns the agent but did not handle the missed inbound call;
            # existing operator-based recording authorization must deny it.
            assert detail["call"]["recording_available"] is True
            assert detail["call"]["recording_authorized"] is False
            assert detail["call"]["recording_sid"] is None

            # On the outbound call Rep A personally handled, recording access
            # is authorized and the SID is exposed.
            detail_own = await svc.get_call_detail(recent_call, rep_a)
            assert detail_own["call"]["recording_available"] is True
            assert detail_own["call"]["recording_authorized"] is True
            assert detail_own["call"]["recording_sid"] == "RE-recent-authorized"

            # Rep B does not handle this call and does not own the agent, but is
            # the buyer candidate's owner. Row visibility stays scoped; if the
            # call is assigned to B explicitly, B can view it, while recording
            # remains denied by the existing operator-based rule.
            ob_svc = CommunicationObligationService(conn)
            ob = await ob_svc.create_or_merge_callback(
                organization_id=fx.org_id, phone="6155550701",
                context_key=f"agent:{agent_id}", contact_type="agent", contact_id=agent_id,
                origin="missed_inbound_call", assigned_operator_id=rep_b["operator_id"],
                assignment_source="manual", actor_operator_id=admin["operator_id"],
                sources=[{"source_type": "call_log", "source_id": call_id, "source_role": "missed_call"}],
            )
            detail_b = await svc.get_call_detail(call_id, rep_b)
            assert detail_b["call"]["recording_authorized"] is False
            assert detail_b["call"]["recording_sid"] is None

            # Admin can access unknown/unlinked recordings; non-admin cannot.
            unknown_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                created_at=_ago(days=1), disposition="missed", provider_status="missed",
                org=fx.org_id, contact_phone="6155550799", recording_sid="RE-unknown",
            )
            detail_admin = await svc.get_call_detail(unknown_call, admin)
            assert detail_admin["call"]["recording_authorized"] is True
            inb = fx.user("inbound")
            detail_inb = await svc.get_call_detail(unknown_call, inb)
            assert detail_inb["call"]["recording_available"] is True
            assert detail_inb["call"]["recording_authorized"] is False

            # Recording authorization service mirrors detail behavior.
            assert await svc.authorize_recording("RE-unknown", inb) == {}
            assert (await svc.authorize_recording("RE-unknown", admin) or {}).get("id") == unknown_call

            # Filters: view missed/unknown, outcome requires recorded outcome,
            # campaign snapshot, market, relationship status, search, resolution.
            # Move the contact's current list so the historical call_id only
            # matches Campaign 1 through its context snapshot, while recent_call
            # falls back to current membership in Campaign 2.
            await conn.execute(
                "UPDATE agents SET list_id = $1 WHERE id = $2", fx.list2_id, agent_id
            )
            await conn.execute(
                "UPDATE call_logs SET business_outcome='productive_conversation' WHERE id=$1",
                recent_call,
            )
            missed = await svc.list_calls(rep_a, view="missed")
            assert {i["id"] for i in missed["items"]} == {call_id}
            unknown = await svc.list_calls(admin, view="unknown")
            assert unknown_call in {i["id"] for i in unknown["items"]}
            outcome = await svc.list_calls(rep_a, outcome="productive_conversation")
            assert {i["id"] for i in outcome["items"]} == {recent_call}
            campaign = await svc.list_calls(admin, campaign=fx.list_id)
            assert {i["id"] for i in campaign["items"]} == {call_id}
            campaign2 = await svc.list_calls(admin, campaign=fx.list2_id)
            assert recent_call in {i["id"] for i in campaign2["items"]}
            market = await svc.list_calls(admin, market="Nashville, TN")
            assert {call_id, recent_call}.issubset({i["id"] for i in market["items"]})
            rel_status = await svc.list_calls(admin, relationship_status="Nurture")
            assert {call_id, recent_call}.issubset({i["id"] for i in rel_status["items"]})
            search = await svc.list_calls(admin, q="Agent det1")
            assert {call_id, recent_call}.issubset({i["id"] for i in search["items"]})
            phone_search = await svc.list_calls(admin, q="6155550701")
            assert {call_id, recent_call}.issubset({i["id"] for i in phone_search["items"]})
            resolution = await svc.list_calls(admin, resolution_status="needs_callback")
            assert {i["id"] for i in resolution["items"]} == {call_id}

            # Pagination envelope
            paged = await svc.list_calls(admin, page=1, per_page=1, date_from=_ago(days=30))
            assert paged["page"] == 1 and paged["per_page"] == 1
            assert paged["total"] >= 2 and paged["pages"] >= 2
            assert len(paged["items"]) == 1

            # Filter options respect employee scope.
            opts = await svc.get_filter_options(rep_a)
            assert "agent" in {t["value"] for t in opts["contact_types"]}
            assert "unknown" in {t["value"] for t in opts["contact_types"]}
            assert "Nashville, TN" in opts["markets"]
            assert any(c["id"] == fx.list_id for c in opts["campaigns"])
            # Specific-employee options for employee are limited to self.
            assert {o["id"] for o in opts["operators"]} == {rep_a["operator_id"]}
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_inbound_missed_fallback_captures_disposition_provider_status_and_snapshot():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            agent_id = await fx.add_agent(
                "inb1", phone="6155550901", owner=rep_a["operator_id"], status="Active"
            )
            sms = TwilioCallService(conn)
            await sms.handle_voice_fallback(
                call_sid="CA-inbound-missed-test",
                from_number="6155550901",
                to_number="6155550000",
                dial_status="no-answer",
            )
            row = await conn.fetchrow(
                "SELECT * FROM call_logs WHERE call_sid = $1",
                "CA-inbound-missed-test",
            )
            assert row is not None
            assert row["direction"] == "inbound"
            assert row["disposition"] == "missed"
            assert row["provider_status"] == "missed"
            assert row["agent_id"] == agent_id
            assert row["organization_id"] == fx.org_id
            assert row["contact_phone_key"] == phone_key("6155550901")
            assert row["from_phone_key"] == phone_key("6155550901")
            assert row["relationship_owner_operator_id_at_call"] == rep_a["operator_id"]
            assert row["contact_name_snapshot"] == "Agent inb1"
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_twilio_mock_call_captures_phase2a_snapshot_fields():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.user("rep-a")
            buyer_id = await fx.add_buyer("snap", phone="6155550801", owner=rep_a["operator_id"])
            sms = TwilioCallService(conn)
            result = await sms.initiate_mock_call(
                buyer_id=buyer_id,
                operator_id=rep_a["username"],
            )
            row = await conn.fetchrow(
                "SELECT * FROM call_logs WHERE id = $1", result["id"]
            )
            assert row["organization_id"] == fx.org_id
            assert row["contact_phone_key"] == phone_key("6155550801")
            assert row["contact_name_snapshot"] == "Buyer snap"
            assert row["provider_status"] == "initiated"
            assert row["initiated_by_operator_id"] == rep_a["operator_id"]
            assert row["relationship_owner_operator_id_at_call"] == rep_a["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())
