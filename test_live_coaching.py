"""
Backend tests for live-call monitoring and Twilio Conference coaching.

Covers the manager/admin surfaces end-to-end:

  1. GET /api/dialer/active-calls — employees 403; managers see themselves +
     their direct reports only (never another manager's reports); admins see
     every active call in the org.
  2. POST /api/dialer/coaching/join — employees 403; managers may join their
     team's calls and get a WebRTC token + conference details; out-of-scope,
     cross-org, unknown, and ended calls are rejected; invalid modes -> 422.
  3. Service level — prepare_outbound_call now bridges through a Twilio
     Conference (conf_{call_id}) and records the active session; the coaching
     TwiML maps listen/whisper/barge to the correct conference attributes.

Run: pytest backend/test_live_coaching.py
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from dotenv import load_dotenv
load_dotenv()

import bcrypt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
import dialer.service as dialer_service_module
from dialer.router import router as dialer_router
from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE
from twilio_integration.service import CallService

_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _ts(day_offset: int = 0) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=day_offset)).strftime(_TS_FMT)


class FakeTwilio:
    """Stand-in for TwilioService: no credentials, deterministic tokens."""

    def __init__(self):
        self.caller_id = "+15551234567"

    def get_active_caller_ids(self) -> list[str]:
        return [self.caller_id]

    def get_next_caller_id(self) -> str:
        return self.caller_id

    def generate_voice_token(self, identity: str) -> str:
        return f"fake-token-{identity}"

    def is_configured(self) -> bool:
        # No real credentials: skip the live Twilio REST dial in tests.
        return False


class _RecordingParticipants:
    """Captures participants.create(**params) kwargs for assertion."""

    def __init__(self):
        self.created_params = None

    def create(self, **params):
        self.created_params = params


class _RecordingConferences:
    """conferences(name) -> .participants chain recorder."""

    def __init__(self):
        self.participants = _RecordingParticipants()


class _RecordingConferencesRoot:
    """conferences(conference_name) -> .participants chain."""

    def __init__(self):
        self._by_name = {}

    def __call__(self, name):
        return self._by_name.setdefault(name, _RecordingConferences())


class _RecordingClient:
    """Top-level mock: client.conferences(name).participants.create(**params)."""

    def __init__(self):
        self.conferences = _RecordingConferencesRoot()


class FakeTwilioConfigured(FakeTwilio):
    """TwilioService with is_configured()=True and a recording REST client
    so we can assert the conference_status_callback is set on the first
    participant (the customer leg dial)."""

    def __init__(self):
        super().__init__()
        self.client = _RecordingClient()

    def is_configured(self) -> bool:
        return True


class MockDB:
    """In-memory asyncpg stand-in for the dialer/coaching queries."""

    def __init__(self):
        self.organizations = {}    # id -> row
        self.operators = {}        # id -> row
        self.leads = {}            # id -> row
        self.agents = {}           # id -> row
        self.active_sessions = {}  # call_id -> row

    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, role="employee", org_id="org-1",
                     manager_id=None, active=1, first_name="Test", last_name="User"):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash("Password123!"),
            "created_at": datetime.now(timezone.utc).isoformat(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": first_name,
            "last_name": last_name, "role": role, "organization_id": org_id,
            "is_active": active, "manager_id": manager_id,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
        }

    def add_lead(self, lead_id, owner_name="Jane Owner", owner_phone="+15550101",
                 assigned_caller_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "owner_name": owner_name, "owner_phone": owner_phone,
            "assigned_caller_id": assigned_caller_id,
        }

    def add_agent(self, agent_id, full_name="Bob Agent", phone="+15550202"):
        self.agents[agent_id] = {
            "id": agent_id, "full_name": full_name, "phone": phone,
        }

    def add_session(self, call_id, operator_id, org_id="org-1", agent_call_sid=None,
                    lead_id=None, agent_id=None, buyer_id=None, lead_type="prospect",
                    status="active", conference_sid=None, customer_call_sid=None,
                    started_at=None):
        self.active_sessions[call_id] = {
            "id": call_id, "conference_sid": conference_sid,
            "operator_id": operator_id, "organization_id": org_id,
            "agent_call_sid": agent_call_sid, "customer_call_sid": customer_call_sid,
            "lead_id": lead_id, "agent_id": agent_id, "buyer_id": buyer_id,
            "lead_type": lead_type,
            "status": status, "started_at": started_at or _ts(),
            "ended_at": None, "deleted_at": None,
        }

    # ── helpers ─────────────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    @staticmethod
    def _display_name(row):
        full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
        return full or row.get("username") or "Unknown"

    # ── query emulation ─────────────────────────────────────────────────────
    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "owner_email AS email, owner_phone AS phone FROM leads WHERE id = $1"
        ):
            row = self.leads.get(str(params[0]))
            if not row:
                return None
            return {
                "id": row.get("id", str(params[0])),
                "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("owner_email"),
                "phone": row.get("owner_phone"),
            }
        if q.startswith(
            "SELECT id, organization_id, do_not_contact, deleted_at, "
            "email, phone, email_status FROM agents WHERE id = $1"
        ):
            row = self.agents.get(str(params[0]))
            if not row:
                return None
            return {
                "id": row.get("id", str(params[0])),
                "organization_id": row.get("organization_id"),
                "do_not_contact": row.get("do_not_contact", 0),
                "deleted_at": row.get("deleted_at"),
                "email": row.get("email"),
                "phone": row.get("phone"),
            }
        if (
            "SELECT id, organization_id, do_not_contact, email_subscribed" in q
            or "FROM communication_consents" in q
            or "communication_suppressions" in q
        ):
            return None
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if op["username"].lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        # Phase 5F.1A: live organization eligibility lookup
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = getattr(self, "organizations", {}).get(params[0]) if params else None
            if org is not None:
                return {
                    "id": org.get("id", params[0]),
                    "name": org.get("name", "Organization"),
                    "is_approved": org.get("is_approved", 1),
                    "is_demo": org.get("is_demo", 0),
                }
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        if "FROM operators WHERE (id = $1 OR LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (
                    op["id"] == params[0] or op["username"].lower() == (params[0] or "").lower()
                ):
                    return dict(op)
            return None
        if "FROM leads WHERE id = $1" in q:
            lead = self.leads.get(params[0])
            return dict(lead) if lead else None
        if "FROM active_call_sessions WHERE id = $1" in q:
            session = self.active_sessions.get(params[0])
            if not session or session.get("deleted_at") is not None:
                return None
            if "status = 'active'" in q and session.get("status") != "active":
                return None
            return dict(session)
        if "SELECT call_recordings_enabled FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            # Missing org (or missing column) counts as enabled — the
            # pre-toggle default (migration 016 DEFAULT 1).
            return {"call_recordings_enabled": org.get("call_recordings_enabled", 1)} if org else None
        if "SELECT auto_tts_voicemail_enabled, voicemail_tts_message FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            if not org:
                return None
            # Missing columns count as the pre-toggle defaults (migration 032).
            return {
                "auto_tts_voicemail_enabled": org.get("auto_tts_voicemail_enabled", 1),
                "voicemail_tts_message": org.get(
                    "voicemail_tts_message", DEFAULT_VOICEMAIL_TTS_MESSAGE
                ),
            }
        # Phase 2A entity snapshot helper.
        if "relationship_owner_operator_id" in q and (
            "FROM leads l LEFT JOIN agents la" in q
            or "FROM agents WHERE id = $1" in q
            or "FROM buyers WHERE id = $1" in q
        ):
            if "FROM leads l" in q:
                lead = self.leads.get(str(params[0]))
                if not lead:
                    return None
                return {
                    "organization_id": lead.get("organization_id"),
                    "relationship_owner_operator_id": None,
                    "contact_phone": lead.get("owner_phone"),
                    "contact_name": lead.get("owner_name") or lead.get("address"),
                }
            return None
        if "FROM communication_phone_classifications" in q:
            return None
        if "FROM contact_reservations" in q and q.startswith("SELECT"):
            return None
        if q.startswith("SELECT id FROM communication_obligations"):
            return None
        if q.startswith("SELECT 1 FROM active_call_sessions"):
            for session in self.active_sessions.values():
                if (
                    session.get("status") == "active"
                    and session.get("deleted_at") is None
                    and session.get("lead_id") == params[0]
                ):
                    return {"exists": 1}
            return None
        if q.startswith("INSERT INTO contact_reservations"):
            return {
                "id": str(params[0]), "organization_id": params[1],
                "entity_type": params[2], "entity_id": params[3],
                "phone_key": params[4], "operator_id": params[5],
                "call_sid": None, "status": "active", "acquired_at": params[6],
                "expires_at": params[7], "purpose": params[8],
                "obligation_id": params[9], "confirmed_at": None,
            }
        if "UPDATE contact_reservations" in q and "RETURNING *" in q:
            return {
                "id": str(params[0]) if params else "res", "status": "active",
                "phone_key": None, "entity_type": None, "entity_id": None,
                "operator_id": None, "call_sid": params[0] if params else None,
                "confirmed_at": params[1] if len(params) > 1 else datetime.now(timezone.utc).isoformat(),
                "purpose": "direct", "obligation_id": None,
            }
        if "FROM leads WHERE owner_phone = $1" in q or "FROM agents WHERE phone = $1" in q:
            return None
        if "FROM call_logs WHERE call_sid = $1" in q:
            return None
        if q.startswith("INSERT INTO call_logs"):
            return {"id": str(params[0])}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "SELECT 1 FROM email_unsubscribes" in q:
            return None
        if "contact_reservations" in q or "operator_call_occupancy" in q:
            return None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        if (
            "SELECT id, organization_id, channel, scope, reason, source," in q
            or "do_not_contact FROM leads WHERE owner_phone_key" in q
            or "do_not_contact FROM agents WHERE phone_key" in q
            or "do_not_contact FROM buyers WHERE phone_key" in q
            or "FROM leads WHERE LOWER(owner_email)" in q
            or "FROM agents WHERE LOWER(email)" in q
            or "FROM buyers WHERE LOWER(email)" in q
        ):
            return []
        # get_scoped_operator_ids: manager direct reports
        if "FROM operators WHERE manager_id = $1" in q:
            org = params[1] if len(params) > 1 else None
            return [
                {"id": op["id"]} for op in self.operators.values()
                if op["manager_id"] == params[0] and op["deleted_at"] is None
                and op["is_active"] == 1 and (org is None or op.get("organization_id") == org)
            ]
        # CallService.list_active_calls join
        if "FROM active_call_sessions a" in q and "LEFT JOIN operators o" in q:
            rows = []
            for s in self.active_sessions.values():
                if s.get("status") != "active" or s.get("deleted_at") is not None:
                    continue
                if "a.operator_id = ANY($1)" in q and s["operator_id"] not in set(params[0]):
                    continue
                org_param = params[1] if "a.operator_id = ANY($1)" in q else params[0]
                if org_param is not None and s.get("organization_id") != org_param:
                    continue
                op = self.operators.get(s["operator_id"]) or {}
                lead = self.leads.get(s.get("lead_id")) or {}
                agent = self.agents.get(s.get("agent_id")) or {}
                row = dict(s)
                row["call_id"] = s["id"]
                row["username"] = op.get("username")
                row["first_name"] = op.get("first_name")
                row["last_name"] = op.get("last_name")
                if s.get("lead_type") == "agent":
                    row["lead_name"] = agent.get("full_name")
                    row["lead_phone"] = agent.get("phone")
                else:
                    row["lead_name"] = lead.get("owner_name")
                    row["lead_phone"] = lead.get("owner_phone")
                rows.append(row)
            rows.sort(key=lambda r: r["started_at"], reverse=True)
            return rows
        if "FROM contact_reservations" in q or "FROM operator_call_occupancy" in q or "FROM active_call_sessions" in q:
            return []
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO call_logs"):
            return "INSERT 0 1"
        if q.startswith("UPDATE call_logs"):
            return "UPDATE 1"
        if q.startswith("INSERT INTO active_call_sessions"):
            # params: call_id, operator_id, org, agent_call_sid, lead_id,
            # agent_id, buyer_id, lead_type, started_at
            self.add_session(
                call_id=params[0], operator_id=params[1], org_id=params[2],
                agent_call_sid=params[3], lead_id=params[4], agent_id=params[5],
                buyer_id=params[6],
                lead_type=params[7], started_at=params[8],
            )
            return "INSERT 0 1"
        if q.startswith("UPDATE active_call_sessions SET conference_sid"):
            session = self.active_sessions.get(params[1])
            if session:
                session["conference_sid"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE active_call_sessions SET customer_call_sid"):
            session = self.active_sessions.get(params[1])
            if session and session.get("customer_call_sid") is None:
                session["customer_call_sid"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE active_call_sessions SET status = 'ended'") and "started_at < $2" in q:
            # _sweep_stale_active_calls: close every active session whose
            # started_at predates the cutoff (a missed conference-end webhook
            # would otherwise strand the row as 'active' forever).
            ended_at, cutoff = params[0], params[1]
            try:
                cutoff_dt = datetime.fromisoformat(cutoff.replace("Z", "+00:00"))
            except ValueError:
                cutoff_dt = None
            closed = 0
            for s in self.active_sessions.values():
                if s.get("status") != "active" or s.get("deleted_at") is not None:
                    continue
                started = s.get("started_at")
                if not started or cutoff_dt is None:
                    continue
                try:
                    started_dt = datetime.fromisoformat(started.replace("Z", "+00:00"))
                except ValueError:
                    continue
                if started_dt < cutoff_dt:
                    s["status"] = "ended"
                    s["ended_at"] = ended_at
                    closed += 1
            return f"UPDATE {closed}"
        if q.startswith("UPDATE active_call_sessions SET status = 'ended'"):
            session = self.active_sessions.get(params[1])
            if session and session.get("status") == "active":
                session["status"] = "ended"
                session["ended_at"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE leads SET assigned_caller_id") or q.startswith("UPDATE agents SET assigned_caller_id"):
            return "UPDATE 1"
        if "operator_call_occupancy" in q or "contact_reservations" in q or "active_call_sessions" in q:
            return "UPDATE 0"
        raise AssertionError(f"Unexpected execute: {q}")


# ---------------------------------------------------------------------------
# Service level: conference bridging + coaching TwiML
# ---------------------------------------------------------------------------

def _service_scenario():
    db = MockDB()
    db.add_operator("emp-1", "emp1", role="employee", first_name="Emp", last_name="One")
    db.add_lead("lead-1", assigned_caller_id="+15551234567")
    svc = CallService(db, twilio=FakeTwilioConfigured())

    async def run():
        xml = await svc.prepare_outbound_call(
            lead_id="lead-1", agent_id=None, to_number="+15559990000",
            operator_id="emp1", call_sid="CA-agent-leg",
        )
        assert "<Conference" in xml and "conf_" in xml
        # The customer leg is dialed via the Twilio REST API (not inline
        # TwiML), so the browser TwiML only bridges the conference. The
        # statusCallback carries the call_id the conference-end webhook uses
        # to close the session — the very path the staleness sweep backs up.
        assert "statusCallback" in xml and "call_id=" in xml
        assert "startConferenceOnEnter=\"true\"" in xml
        assert "endConferenceOnExit=\"true\"" in xml
        # No Twilio hold music while the customer leg connects.
        assert 'waitUrl=""' in xml
        assert 'beep="false"' in xml

        # Session recorded with the resolved operator id + lead info.
        assert len(db.active_sessions) == 1
        session = next(iter(db.active_sessions.values()))
        assert session["operator_id"] == "emp-1"
        assert session["lead_id"] == "lead-1"
        assert session["lead_type"] == "prospect"
        assert session["agent_call_sid"] == "CA-agent-leg"
        assert session["status"] == "active"

        # Coaching TwiML per mode (coach leaves without ending the room).
        listen = svc.build_coaching_twiml("listen", "conf_x", "CA-agent-leg")
        assert 'muted="true"' in listen and 'coach="CA-agent-leg"' in listen
        assert 'waitUrl=""' in listen and 'endConferenceOnExit="false"' in listen
        whisper = svc.build_coaching_twiml("whisper", "conf_x", "CA-agent-leg")
        assert 'muted="false"' in whisper and 'coach="CA-agent-leg"' in whisper
        assert 'waitUrl=""' in whisper and 'startConferenceOnEnter="false"' in whisper
        barge = svc.build_coaching_twiml("barge", "conf_x", "CA-agent-leg")
        assert 'muted="false"' in barge and "coach=" not in barge
        assert 'waitUrl=""' in barge and 'beep="false"' in barge
        assert svc.build_coaching_twiml("yell", "conf_x", None) == "<Response></Response>"

        # Conference-status events keep the session current.
        db.add_session("conf_x", "emp-1", agent_call_sid="CA-agent-leg")
        await svc.handle_conference_event("conf_x", "conference-start", None, "CF-conf")
        await svc.handle_conference_event("conf_x", "participant-join", "CA-customer", None)
        assert db.active_sessions["conf_x"]["conference_sid"] == "CF-conf"
        assert db.active_sessions["conf_x"]["customer_call_sid"] == "CA-customer"
        await svc.handle_conference_event("conf_x", "conference-end", None, None)
        assert db.active_sessions["conf_x"]["status"] == "ended"
        return True

    asyncio.run(run())


def test_conference_bridging_and_coaching_twiml():
    _service_scenario()


def test_stale_active_calls_self_heal():
    """A session stranded 'active' by a missed conference-end webhook must be
    auto-closed once it outlives MAX_ACTIVE_CALL_DURATION, so the live-calls
    list never shows ghost calls that ended long ago."""
    from twilio_integration.service import MAX_ACTIVE_CALL_DURATION

    db = MockDB()
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("emp-1", "emp1", role="employee", first_name="Emp", last_name="One")
    db.add_lead("lead-1", assigned_caller_id="+15551234567")

    # A genuinely live call (started moments ago) — must stay active.
    db.add_session("call-live", "emp-1", agent_call_sid="CA-live", lead_id="lead-1")
    # A ghost: 'active' in the DB but started days ago because the
    # conference-end webhook was dropped. This is the bug — it must never
    # surface as a live call.
    db.add_session("call-ghost", "emp-1", agent_call_sid="CA-ghost", lead_id="lead-1",
                   started_at=_ts(day_offset=1))

    svc = CallService(db, twilio=FakeTwilio())

    async def run():
        calls = await svc.list_active_calls(operator_ids=None, organization_id="org-1")
        by_id = {c["call_id"]: c for c in calls}
        # Ghost is gone (auto-closed); the genuinely live call remains.
        assert "call-ghost" not in by_id, "stale ghost call should be auto-closed"
        assert "call-live" in by_id, "genuinely live call must remain"
        # The ghost row was flipped to 'ended' in the DB; the live one stayed.
        assert db.active_sessions["call-ghost"]["status"] == "ended"
        assert db.active_sessions["call-live"]["status"] == "active"
        # The threshold is the Twilio max-duration ceiling, so a long but
        # real call stays tracked while anything past the ceiling is a ghost.
        assert MAX_ACTIVE_CALL_DURATION == timedelta(hours=4)
        return True

    asyncio.run(run())


def test_conference_status_callback_on_first_participant():
    """The customer leg (REST-API participants.create) is the FIRST
    participant to join the conference, so it must set
    conference_status_callback — otherwise Twilio ignores the browser leg's
    statusCallback and the conference-end webhook never fires, stranding
    sessions as 'active' forever (the dashboard ghost-calls bug)."""
    db = MockDB()
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("emp-1", "emp1", role="employee", first_name="Emp", last_name="One")
    db.add_lead("lead-1", assigned_caller_id="+15551234567")
    twilio = FakeTwilioConfigured()
    svc = CallService(db, twilio=twilio)

    async def run():
        xml = await svc.prepare_outbound_call(
            lead_id="lead-1", agent_id=None, to_number="+15559990000",
            operator_id="emp1", call_sid="CA-agent-leg",
        )
        # The REST dial captured the participant creation params.
        assert twilio.client.conferences._by_name, "expected a REST participant create call"
        conf_name, conf_obj = next(iter(twilio.client.conferences._by_name.items()))
        assert conf_name.startswith("conf_")
        params = conf_obj.participants.created_params
        assert params is not None, "participants.create was never called"

        # The fix: conference_status_callback is set on the FIRST participant.
        assert "conference_status_callback" in params
        assert "/api/twilio/webhooks/conference" in params["conference_status_callback"]
        assert "call_id=" in params["conference_status_callback"]

        assert "conference_status_callback_event" in params
        assert set(params["conference_status_callback_event"]) == {
            "start", "end", "join", "leave",
        }

        # The TwiML statusCallback is now absolute too (not a bare relative path).
        assert 'statusCallback="http' in xml, "statusCallback URL should be absolute"
        return True

    asyncio.run(run())


# ---------------------------------------------------------------------------
# HTTP level: active-calls + coaching/join scoping
# ---------------------------------------------------------------------------

def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(dialer_router)
    app.state.db = db
    return TestClient(app)


def _login_headers(client: TestClient, username: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": "Password123!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _http_scenario():
    from core.ratelimit import reset_rate_limits
    reset_rate_limits()

    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_org("org-2", "Org Two", approved=1)

    db.add_operator("adm-1", "adm1", role="admin", first_name="Adm", last_name="One")
    db.add_operator("mgr-1", "mgr1", role="manager", first_name="Mgr", last_name="One")
    db.add_operator("mgr-2", "mgr2", role="manager", first_name="Mgr", last_name="Two")
    db.add_operator("emp-1", "emp1", role="employee", manager_id="mgr-1", first_name="Emp", last_name="One")
    db.add_operator("emp-2", "emp2", role="employee", manager_id="mgr-2", first_name="Emp", last_name="Two")

    db.add_lead("lead-1", owner_name="Jane Owner", owner_phone="+15550101")
    db.add_agent("agent-1", full_name="Bob Agent", phone="+15550202")

    # Live sessions: emp-1 (mgr-1's report), mgr-1 (self), emp-2 (mgr-2's report).
    db.add_session("call-a", "emp-1", agent_call_sid="CA-a", lead_id="lead-1",
                   lead_type="prospect")
    db.add_session("call-b", "mgr-1", agent_call_sid="CA-b", agent_id="agent-1",
                   lead_type="agent")
    db.add_session("call-c", "emp-2", agent_call_sid="CA-c", lead_id="lead-1",
                   lead_type="prospect")
    # Ended session — never listed, not joinable.
    db.add_session("call-d", "emp-1", agent_call_sid="CA-d", lead_id="lead-1",
                   status="ended")

    admin_h = _login_headers(client, "adm1")
    mgr1_h = _login_headers(client, "mgr1")
    emp1_h = _login_headers(client, "emp1")

    # ── Active calls list ────────────────────────────────────────────────────
    # Employee -> 403 (manager/admin surface).
    r = client.get("/api/dialer/active-calls", headers=emp1_h)
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"].endswith("/forbidden")

    # Manager sees self + direct reports only.
    r = client.get("/api/dialer/active-calls", headers=mgr1_h)
    assert r.status_code == 200, r.text
    by_id = {c["call_id"]: c for c in r.json()}
    assert set(by_id.keys()) == {"call-a", "call-b"}
    assert by_id["call-a"]["operator_name"] == "Emp One"
    assert by_id["call-a"]["lead_name"] == "Jane Owner"
    assert by_id["call-a"]["lead_phone"] == "+15550101"
    assert by_id["call-b"]["lead_name"] == "Bob Agent"
    assert by_id["call-b"]["lead_type"] == "agent"
    assert "call-c" not in by_id
    assert "call-d" not in by_id
    assert isinstance(by_id["call-a"]["duration_seconds"], int)

    # Admin sees every live call in the org.
    r = client.get("/api/dialer/active-calls", headers=admin_h)
    assert r.status_code == 200, r.text
    assert {c["call_id"] for c in r.json()} == {"call-a", "call-b", "call-c"}

    # ── Coaching join ────────────────────────────────────────────────────────
    # Employee -> 403.
    r = client.post("/api/dialer/coaching/join", headers=emp1_h,
                    json={"call_id": "call-a", "mode": "listen"})
    assert r.status_code == 403, r.text

    # Manager joins their direct report's call -> token + conference details.
    r = client.post("/api/dialer/coaching/join", headers=mgr1_h,
                    json={"call_id": "call-a", "mode": "whisper"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["conference"] == "conf_call-a"
    assert body["coach_call_sid"] == "CA-a"
    assert body["mode"] == "whisper"
    assert body["token"].startswith("fake-token-mgr1")

    # Manager joins their own live call.
    r = client.post("/api/dialer/coaching/join", headers=mgr1_h,
                    json={"call_id": "call-b", "mode": "barge"})
    assert r.status_code == 200, r.text

    # Out-of-scope: another manager's report -> 403.
    r = client.post("/api/dialer/coaching/join", headers=mgr1_h,
                    json={"call_id": "call-c", "mode": "listen"})
    assert r.status_code == 403, r.text
    assert "your team" in r.json()["detail"]["detail"]

    # Admin joins any call.
    r = client.post("/api/dialer/coaching/join", headers=admin_h,
                    json={"call_id": "call-c", "mode": "listen"})
    assert r.status_code == 200, r.text
    assert r.json()["conference"] == "conf_call-c"

    # Unknown / ended call -> 404.
    r = client.post("/api/dialer/coaching/join", headers=admin_h,
                    json={"call_id": "nope", "mode": "listen"})
    assert r.status_code == 404, r.text
    r = client.post("/api/dialer/coaching/join", headers=admin_h,
                    json={"call_id": "call-d", "mode": "listen"})
    assert r.status_code == 404, r.text

    # Invalid mode -> 422 (Pydantic Literal).
    r = client.post("/api/dialer/coaching/join", headers=admin_h,
                    json={"call_id": "call-a", "mode": "yell"})
    assert r.status_code == 422, r.text
    return True


def test_active_calls_and_coaching_scoping():
    # Patch the telephony singleton inside dialer.service so HTTP tests never
    # touch real Twilio credentials.
    dialer_service_module.get_twilio_service = lambda: FakeTwilio()
    _http_scenario()


if __name__ == "__main__":
    _service_scenario()
    test_conference_status_callback_on_first_participant()
    dialer_service_module.get_twilio_service = lambda: FakeTwilio()
    _http_scenario()
    print("ALL LIVE-COACHING SCENARIOS PASSED")
