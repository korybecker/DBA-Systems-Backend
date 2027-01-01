"""
Backend tests for offline call forwarding + WebRTC presence.

Covers the "no one online -> forward the missed call to the owner's cell"
feature end to end:

  1. CallService presence:
     - set_presence upserts one row per operator; a later heartbeat overwrites
     - has_online_operator is true only for a FRESH online heartbeat in the
       requested org (stale / offline / other-org rows do not count)
  2. CallService offline-forward TwiML (handle_inbound_voice):
     - no operator online + a configured offline_forward_number -> the call is
       dialed straight to that PSTN cell, callerId = the Twilio number the
       caller dialed, and NO <Client> nouns are emitted
     - an operator online -> the normal <Client> ring (no forward)
     - no configured number -> the normal <Client> ring
     - a stale heartbeat counts as offline -> forward
     - the forward number is org-scoped; a blank/default row disables it
  3. Admin settings HTTP surface: set / validate / clear offline_forward_number
  4. Presence HTTP endpoint: POST /api/twilio/presence upserts the operator row

Run: pytest backend/test_offline_forward.py
"""
import asyncio
import json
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
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from admin.router import router as admin_router
from twilio_integration.router import router as twilio_router
from core.ratelimit import reset_rate_limits
from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE
from db.seed import DEFAULT_ORG_ID
from twilio_integration.service import CallService, PRESENCE_TTL_SECONDS


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _iso_ago(seconds: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()


class MockDB:
    """In-memory asyncpg stand-in for the presence + offline-forward queries."""

    def __init__(self):
        self.organizations = {}
        self.operators = {}
        self.leads = {}
        self.agents = {}
        self.presence = {}  # operator_id -> row

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name="Org", approved=1, record_calls=1,
                auto_tts_voicemail=1,
                voicemail_message=DEFAULT_VOICEMAIL_TTS_MESSAGE,
                sms_numbers="[]", offline_forward_number=None):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "call_recordings_enabled": record_calls,
            "auto_tts_voicemail_enabled": auto_tts_voicemail,
            "voicemail_tts_message": voicemail_message,
            "facebook_lead_sms_numbers": sms_numbers,
            "offline_forward_number": offline_forward_number,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def add_operator(self, op_id, username, role="employee", org_id="org-1",
                     is_active=1, receives_calls=1):
        self.operators[op_id] = {
            "id": op_id, "username": username,
            "password_hash": _hash("Password123!"),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "deleted_at": None, "email": f"{username}@example.com",
            "first_name": "Test", "last_name": "User", "role": role,
            "organization_id": org_id, "is_active": is_active,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
            "receives_inbound_calls": receives_calls,
        }

    def add_lead(self, lead_id, owner_phone=None, organization_id=None,
                 assigned_caller_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "owner_phone": owner_phone,
            "organization_id": organization_id,
            "assigned_caller_id": assigned_caller_id, "deleted_at": None,
        }

    def add_presence(self, op_id, org_id, online=True, last_seen_at=None):
        self.presence[op_id] = {
            "operator_id": op_id, "organization_id": org_id,
            "is_online": 1 if online else 0,
            "last_seen_at": last_seen_at or datetime.now(timezone.utc).isoformat(),
        }

    # ── query emulation ─────────────────────────────────────────────────────
    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) if op.get("organization_id") else None
        row["organization_name"] = org.get("name") if org else None
        row["organization_is_approved"] = org.get("is_approved") if org else 1
        return row

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # Login / profile load (auth service)
        if "FROM operators o LEFT JOIN organizations org" in q:
            ident = (params[0] or "").lower()
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                if op["username"].lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        # get_current_user (core deps): live operator reload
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
        # Admin full settings read (all five columns)
        if "offline_forward_number FROM organizations WHERE id = $1" in q and "call_recordings_enabled," in q:
            org = self.organizations.get(str(params[0]))
            return dict(org) if org else None
        # CallService._offline_forward_number
        if "SELECT offline_forward_number FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            return {"offline_forward_number": org.get("offline_forward_number")} if org else None
        # CallService._recordings_enabled
        if "SELECT call_recordings_enabled FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            return {"call_recordings_enabled": org["call_recordings_enabled"]} if org else None
        # handle_inbound_voice entity resolution by caller phone
        if "SELECT id FROM agents WHERE phone = $1" in q:
            for agent in self.agents.values():
                if agent.get("deleted_at") is None and agent.get("phone") == str(params[0]):
                    return {"id": agent["id"]}
            return None
        if "SELECT id FROM leads WHERE owner_phone = $1" in q:
            for lead in self.leads.values():
                if lead.get("deleted_at") is None and lead.get("owner_phone") == str(params[0]):
                    return {"id": lead["id"]}
            return None
        # Buyer resolution (migration 073); this fixture has no buyers, so the
        # caller continues down the prospect/agent/forward path.
        if "FROM buyers WHERE phone_key = $1" in q:
            return None
        # handle_inbound_voice org resolution
        if "SELECT organization_id FROM leads WHERE id = $1" in q:
            lead = self.leads.get(str(params[0]))
            return {"organization_id": lead.get("organization_id")} if lead else None
        # Phase 2A entity snapshot helper.
        if "FROM leads l LEFT JOIN agents la" in q and "relationship_owner_operator_id" in q:
            lead = self.leads.get(str(params[0]))
            if not lead:
                return None
            return {
                "organization_id": lead.get("organization_id"),
                "relationship_owner_operator_id": None,
                "contact_phone": lead.get("owner_phone"),
                "contact_name": lead.get("owner_name") or lead.get("address"),
            }
        if "relationship_owner_operator_id" in q and "FROM agents WHERE id = $1" in q:
            agent = self.agents.get(str(params[0]))
            if not agent:
                return None
            return {
                "organization_id": agent.get("organization_id"),
                "relationship_owner_operator_id": None,
                "contact_phone": agent.get("phone"),
                "contact_name": agent.get("full_name"),
            }
        if "relationship_owner_operator_id" in q and "FROM buyers WHERE id = $1" in q:
            return None
        if "SELECT organization_id FROM agents WHERE id = $1" in q:
            agent = self.agents.get(str(params[0]))
            return {"organization_id": agent.get("organization_id")} if agent else None
        # handle_inbound_voice sticky caller-id lock
        if "SELECT assigned_caller_id FROM leads WHERE id = $1" in q:
            lead = self.leads.get(str(params[0]))
            return {"assigned_caller_id": lead.get("assigned_caller_id")} if lead else None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        # CallService.has_online_operator — only inbound-eligible operators count
        if "SELECT 1 FROM operator_presence" in q:
            org_id, cutoff = str(params[0]), str(params[1])
            for row in self.presence.values():
                if not (row["organization_id"] == org_id and row["is_online"]
                        and row["last_seen_at"] > cutoff):
                    continue
                op = self.operators.get(row["operator_id"], {})
                if (op.get("deleted_at") is None
                        and op.get("is_active", 1)
                        and op.get("receives_inbound_calls", 1)):
                    return 1
            return None
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # _inbound_client_dial_targets — only inbound-eligible operators ring
        if "SELECT username FROM operators" in q:
            org_id = str(params[0])
            rows = [
                {"username": op["username"]}
                for op in self.operators.values()
                if op.get("deleted_at") is None and op.get("is_active")
                and op.get("receives_inbound_calls", 1)
                and op.get("organization_id") == org_id
            ]
            rows.sort(key=lambda r: r["username"])
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        # Presence upsert (CallService.set_presence)
        if "INSERT INTO operator_presence" in q:
            op_id = str(params[0])
            self.presence[op_id] = {
                "operator_id": op_id, "organization_id": params[1],
                "is_online": int(params[2]), "last_seen_at": params[3],
            }
            return "INSERT 0 1"
        # Inbound call_logs row
        if "INSERT INTO call_logs" in q:
            return "INSERT 0 1"
        # Inbound sticky caller-id lock
        if q.startswith("UPDATE leads SET assigned_caller_id = $1"):
            lead = self.leads.get(str(params[1]))
            if lead is not None:
                lead["assigned_caller_id"] = params[0]
            return "UPDATE 1"
        # Admin org settings upsert
        if "INSERT INTO organizations" in q and "ON CONFLICT (id) DO UPDATE" in q:
            org_id = str(params[0])
            record, auto, message = params[3], params[4], params[5]
            default_message = params[6]
            sms_numbers = params[7]
            forward_number = params[8]
            org = self.organizations.get(org_id)
            if org is None:
                self.add_org(
                    org_id,
                    record_calls=1 if record is None else record,
                    auto_tts_voicemail=1 if auto is None else auto,
                    voicemail_message=message or default_message,
                    sms_numbers=sms_numbers or "[]",
                    offline_forward_number=forward_number,
                )
            else:
                if record is not None:
                    org["call_recordings_enabled"] = record
                if auto is not None:
                    org["auto_tts_voicemail_enabled"] = auto
                if message is not None:
                    org["voicemail_tts_message"] = message
                if sms_numbers is not None:
                    org["facebook_lead_sms_numbers"] = sms_numbers
                if forward_number is not None:
                    org["offline_forward_number"] = forward_number
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")


class FakeTwilioService:
    def __init__(self):
        self.caller_ids = ["+15005550001", "+15005550002"]
        self._index = 0

    def is_configured(self):
        return True

    def get_active_caller_ids(self):
        return list(self.caller_ids)

    def get_next_caller_id(self):
        num = self.caller_ids[self._index % len(self.caller_ids)]
        self._index += 1
        return num


# ─────────────────────────────────────────────────────────────────────────────
# Service-level: presence + offline forwarding
# ─────────────────────────────────────────────────────────────────────────────

async def _run_presence_scenario():
    db = MockDB()
    db.add_org("org-1")
    db.add_org("org-2")
    svc = CallService(db, twilio=FakeTwilioService())

    # No rows yet -> nobody online.
    assert await svc.has_online_operator("org-1") is False

    # A fresh online heartbeat makes the org "online".
    await svc.set_presence("op-1", "org-1", True)
    assert await svc.has_online_operator("org-1") is True
    # Org-scoped: another org is unaffected.
    assert await svc.has_online_operator("org-2") is False

    # A later offline heartbeat flips it back off.
    await svc.set_presence("op-1", "org-1", False)
    assert await svc.has_online_operator("org-1") is False

    # A STALE online heartbeat (older than the TTL) does not count as online.
    db.add_presence("op-stale", "org-1", online=True,
                    last_seen_at=_iso_ago(PRESENCE_TTL_SECONDS + 30))
    assert await svc.has_online_operator("org-1") is False

    # A fresh heartbeat from any operator counts.
    db.add_presence("op-fresh", "org-1", online=True, last_seen_at=_iso_ago(5))
    assert await svc.has_online_operator("org-1") is True

    # Unknown org resolves to the default org's presence.
    db.add_org(DEFAULT_ORG_ID)
    db.add_presence("op-def", DEFAULT_ORG_ID, online=True, last_seen_at=_iso_ago(5))
    assert await svc.has_online_operator(None) is True
    return True


async def _run_forwarding_scenario():
    db = MockDB()
    svc = CallService(db, twilio=FakeTwilioService())

    # ── No forward configured -> normal <Client> ring, even with no one online
    db.add_org("org-1", offline_forward_number=None)
    db.add_operator("op-1", "op1", org_id="org-1")
    db.add_lead("lead-1", owner_phone="+15550001111", organization_id="org-1")
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-1",
    )
    assert "<Client>" in twiml
    assert "<Number>" not in twiml

    # ── Forward configured + nobody online -> dial the cell, callerId = dialed #
    partner = "+15559990000"
    db.organizations["org-1"]["offline_forward_number"] = partner
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-2",
    )
    assert "<Client>" not in twiml
    assert f"<Number>{partner}</Number>" in twiml
    assert 'callerId="+15005550001"' in twiml, "forwarded leg must show the dialed business number"
    assert 'action="/api/twilio/webhooks/voice/fallback"' in twiml

    # ── Same org now has an online operator -> back to the normal client ring
    await svc.set_presence("op-1", "org-1", True)
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-3",
    )
    assert "<Client>" in twiml
    assert "<Number>" not in twiml

    # ── Only a STALE online heartbeat -> treated as offline -> forward
    db.presence["op-1"]["last_seen_at"] = _iso_ago(PRESENCE_TTL_SECONDS + 60)
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-4",
    )
    assert "<Client>" not in twiml
    assert f"<Number>{partner}</Number>" in twiml

    # ── Org scoping: an operator online in ANOTHER org does not block forwarding
    db.presence["op-1"]["is_online"] = 0
    db.add_org("org-2", offline_forward_number="+15551112222")
    db.add_operator("op-2", "op2", org_id="org-2")
    await svc.set_presence("op-2", "org-2", True)
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-5",
    )
    assert f"<Number>{partner}</Number>" in twiml  # org-1 still forwards

    # ── Unknown caller (no CRM match) uses the DEFAULT org's overflow setting
    db.add_org(DEFAULT_ORG_ID, offline_forward_number="+15553334444")
    db.organizations[DEFAULT_ORG_ID]["offline_forward_number"] = "+15553334444"
    twiml = await svc.handle_inbound_voice(
        from_number="+15557778888", to_number="+15005550001", call_sid="CA-6",
    )
    assert "<Number>+15553334444</Number>" in twiml
    assert 'callerId="+15005550001"' in twiml

    return True


async def _run_eligibility_scenario():
    """
    Only operators with receives_inbound_calls = 1 are rung and counted as
    online. An app/ops admin who opts out never blocks the forward.
    """
    db = MockDB()
    svc = CallService(db, twilio=FakeTwilioService())
    partner = "+15559990000"
    db.add_org("org-1", offline_forward_number=partner)
    db.add_operator("op-admin", "appadmin", role="admin", org_id="org-1",
                    receives_calls=0)
    db.add_operator("op-partner", "partner", role="admin", org_id="org-1",
                    receives_calls=1)
    db.add_lead("lead-1", owner_phone="+15550001111", organization_id="org-1")

    # App admin online, partner offline -> presence ignored -> forward.
    db.add_presence("op-admin", "org-1", online=True, last_seen_at=_iso_ago(5))
    assert await svc.has_online_operator("org-1") is False
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-E1",
    )
    assert f"<Number>{partner}</Number>" in twiml
    assert "<Client>" not in twiml

    # Partner comes online -> normal ring, and ONLY the partner is rung.
    db.add_presence("op-partner", "org-1", online=True, last_seen_at=_iso_ago(5))
    assert await svc.has_online_operator("org-1") is True
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-E2",
    )
    assert "<Client>partner</Client>" in twiml
    assert "appadmin" not in twiml
    assert f"<Number>{partner}</Number>" not in twiml

    # Partner drops while the app admin stays online -> forward again.
    db.presence["op-partner"]["last_seen_at"] = _iso_ago(PRESENCE_TTL_SECONDS + 10)
    assert await svc.has_online_operator("org-1") is False
    twiml = await svc.handle_inbound_voice(
        from_number="+15550001111", to_number="+15005550001", call_sid="CA-E3",
    )
    assert f"<Number>{partner}</Number>" in twiml

    return True


# ─────────────────────────────────────────────────────────────────────────────
# HTTP surfaces: admin settings + presence endpoint
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(admin_router)
    app.include_router(twilio_router)
    app.state.db = db
    return TestClient(app)


def _login_headers(client: TestClient, username: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": "Password123!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _run_settings_http_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "adm1", role="admin", org_id="org-1")
    admin_h = _login_headers(client, "adm1")

    # Defaults: no overflow configured.
    r = client.get("/api/admin/settings", headers=admin_h)
    assert r.status_code == 200, r.text
    assert r.json()["offline_forward_number"] == ""

    # Set a number (partial PATCH leaves the other settings untouched).
    r = client.patch(
        "/api/admin/settings",
        json={"offline_forward_number": "+1 (555) 999-0000"},
        headers=admin_h,
    )
    assert r.status_code == 200, r.text
    assert r.json()["offline_forward_number"] == "+1 (555) 999-0000"
    assert db.organizations["org-1"]["offline_forward_number"] == "+1 (555) 999-0000"

    # Read-back is stable.
    r = client.get("/api/admin/settings", headers=admin_h)
    assert r.json()["offline_forward_number"] == "+1 (555) 999-0000"

    # Too-short number -> 422.
    r = client.patch(
        "/api/admin/settings", json={"offline_forward_number": "123"}, headers=admin_h
    )
    assert r.status_code == 422, r.text

    # Empty string clears the overflow.
    r = client.patch(
        "/api/admin/settings", json={"offline_forward_number": ""}, headers=admin_h
    )
    assert r.status_code == 200, r.text
    assert r.json()["offline_forward_number"] == ""
    return True


def _run_presence_http_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1")
    db.add_operator("op-1", "op1", role="employee", org_id="org-1")
    h = _login_headers(client, "op1")

    r = client.post("/api/twilio/presence", json={"online": True}, headers=h)
    assert r.status_code == 204, r.text
    assert db.presence["op-1"]["is_online"] == 1
    assert db.presence["op-1"]["organization_id"] == "org-1"

    r = client.post("/api/twilio/presence", json={"online": False}, headers=h)
    assert r.status_code == 204, r.text
    assert db.presence["op-1"]["is_online"] == 0

    # Unauthenticated -> 401.
    r = client.post("/api/twilio/presence", json={"online": True})
    assert r.status_code == 401, r.text
    return True


def test_presence_service():
    asyncio.run(_run_presence_scenario())


def test_offline_forwarding_service():
    asyncio.run(_run_forwarding_scenario())


def test_inbound_call_eligibility():
    asyncio.run(_run_eligibility_scenario())


def test_offline_forward_settings_http():
    _run_settings_http_scenario()


def test_presence_endpoint_http():
    _run_presence_http_scenario()


if __name__ == "__main__":
    asyncio.run(_run_presence_scenario())
    asyncio.run(_run_forwarding_scenario())
    asyncio.run(_run_eligibility_scenario())
    _run_settings_http_scenario()
    _run_presence_http_scenario()
    print("ALL OFFLINE-FORWARD / PRESENCE SCENARIOS PASSED")
