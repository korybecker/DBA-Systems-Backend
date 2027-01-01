"""
Backend tests for the org-level call-recording and voicemail-drop toggles.

Covers the recording-only switch and the auto-TTS voicemail drop end to end:

  1. Admin settings HTTP surface (GET/PATCH /api/admin/settings):
     - admin reads the org's current recording + voicemail settings
     - admin flips recording off and on
     - admin disables auto-TTS and stores a custom script (partial PATCH)
     - empty / oversized scripts -> 422
     - non-admin -> 403 RFC 7807
     - org-less (platform) admins read/write the default org's row
  2. CallService recording gating:
     - _recordings_enabled: default-on for missing rows, org-scoped otherwise
     - outbound conference participant: record + recordingStatusCallback only
       while enabled
     - inbound <Dial>: record="record-from-answer" + callback only while
       enabled; the call still bridges with the attributes omitted
     - voicemail: <Record> verb only while enabled
  3. CallService voicemail-drop gating:
     - _voicemail_drop_settings: default-on + default script for missing rows
     - outbound dial: AMD (machine_detection + amd_status_callback) only while
       the org's auto-TTS drop is enabled; the customer participant is dialed
       with end_conference_on_exit=false + a completed status callback while
       the drop is armed (so the drop cannot tear the conference/<Say> down)
       and end_conference_on_exit=true with no status callback when disabled
     - handle_amd: auto on -> list move + configured script + VM-drop
       disposition written against the BROWSER leg (resolved via the active
       session, with a fallback to the callback CallSid); auto off -> live call
       left untouched so the operator can leave the voicemail; the stored
       script is XML-escaped into the TwiML
     - handle_customer_call_status: only 'completed' acts — capture the
       customer leg and end the conference to release the operator
  4. AMD (answering-machine) No-Answer list routing — A4 §6

Run: pytest backend/test_call_recordings.py
"""
import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timezone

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
from admin.router import router as admin_router
from core.ratelimit import reset_rate_limits
from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE
from db.seed import DEFAULT_ORG_ID
from twilio_integration.service import CallService


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


class MockTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class MockConnection:
    def __init__(self, db):
        self.db = db

    def transaction(self):
        return MockTransaction()

    async def fetchrow(self, query, *params):
        return await self.db.fetchrow(query, *params)

    async def fetchval(self, query, *params):
        return await self.db.fetchval(query, *params)

    async def fetch(self, query, *params):
        return await self.db.fetch(query, *params)

    async def execute(self, query, *params):
        return await self.db.execute(query, *params)


class MockAcquire:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return MockConnection(self.db)

    async def __aexit__(self, *exc):
        return False


class MockDB:
    """
    In-memory asyncpg stand-in scoped to the settings/toggle queries.
    Every operator/org row stores call_recordings_enabled-style state so the
    admin settings endpoints and CallService reads agree on one source.
    """

    def __init__(self):
        self.organizations = {}   # id -> row (call_recordings_enabled, ...)
        self.operators = {}       # id -> row
        self.leads = {}           # id -> row (AMD list routing)
        self.agents = {}          # id -> row (AMD list routing)
        self.active_call_sessions = {}  # id -> row (browser/customer leg mapping)
        self.call_logs = {}            # call_sid -> row (recording attribution)
        self.work_states = {}          # (entity_type, entity_id) -> contact_work_state row
        self.work_call_events = {}     # source_key -> work_state_call_events row
        self.disposition_updates = []  # call_sids flipped to 'No Answer (VM Drop)'
        self.duration_updates = []     # (duration, call_sid) talk-time captures
        self.pruned_lists = []        # market list ids auto-pruned after a move

    def acquire(self):
        return MockAcquire(self)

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

    def add_active_call_session(self, call_id, agent_call_sid="CA-browser",
                                customer_call_sid=None, conference_sid="CF-1",
                                started_at=None, operator_id=None):
        self.active_call_sessions[call_id] = {
            "id": call_id, "agent_call_sid": agent_call_sid,
            "operator_id": operator_id,
            "customer_call_sid": customer_call_sid,
            "conference_sid": conference_sid,
            "started_at": started_at or datetime.now(timezone.utc).isoformat(),
            "status": "active", "deleted_at": None,
        }

    def add_call_log(self, call_sid, operator_id=None, recording_sid=None,
                     duration=0, lead_id=None, agent_id=None, buyer_id=None,
                     organization_id=None, call_context="queue"):
        self.call_logs[call_sid] = {
            "id": call_sid, "call_sid": call_sid, "recording_sid": recording_sid,
            "recording_url": None, "duration": duration,
            "lead_id": lead_id, "agent_id": agent_id, "buyer_id": buyer_id,
            "direction": "outbound",
            "operator_id": operator_id, "disposition": None,
            "organization_id": organization_id,
            "call_context": call_context,
            "outcome_state": "required",
            "business_outcome": None, "business_outcome_source": None,
            "outcome_recorded_at": None, "outcome_recorded_by_operator_id": None,
        }

    def add_lead(self, lead_id, list_id=None, organization_id=None):
        self.leads[lead_id] = {
            "id": lead_id, "list_id": list_id,
            "organization_id": organization_id, "deleted_at": None,
        }

    def add_agent(self, agent_id, list_id=None, organization_id=None,
                  assigned_caller_id=None):
        self.agents[agent_id] = {
            "id": agent_id, "list_id": list_id,
            "organization_id": organization_id, "deleted_at": None,
            "assigned_caller_id": assigned_caller_id,
        }

    def add_operator(self, op_id, username, role="employee", org_id="org-1"):
        self.operators[op_id] = {
            "id": op_id, "username": username,
            "password_hash": _hash("Password123!"),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "deleted_at": None, "email": f"{username}@example.com",
            "first_name": "Test", "last_name": "User", "role": role,
            "organization_id": org_id, "is_active": 1,
            "prospect_dialer_access": 1, "agent_dialer_access": 1,
            "buyer_dialer_access": 1,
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
        # Outbound sticky-caller resolution by phone (no metadata IDs passed)
        if "SELECT id, assigned_caller_id FROM leads WHERE owner_phone" in q:
            return None
        if "SELECT id, assigned_caller_id FROM agents WHERE phone" in q:
            return None
        # SMS DNC backstop phone lookup (prepare_outbound_call): the mock has
        # no leads/agents/buyers rows, so nothing resolves -> falls through to
        # the normal bridge (do_not_contact=0 default).
        if q.startswith("SELECT do_not_contact FROM") and "phone_key = $1" in q:
            return None
        # Outbound operator row (org attribution for the recording toggle +
        # the live-call display name; column list widened by the notification
        # emit in prepare_outbound_call)
        if "FROM operators WHERE (id = $1 OR LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (
                    op["id"] == str(params[0]) or op["username"].lower() == str(params[0]).lower()
                ):
                    return dict(op)
            return None
        # Org telephony setting (admin service + CallService._recordings_enabled)
        if "SELECT call_recordings_enabled FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            return {"call_recordings_enabled": org["call_recordings_enabled"]} if org else None
        # Org voicemail-drop setting (admin get + CallService._voicemail_drop_settings)
        if "SELECT auto_tts_voicemail_enabled, voicemail_tts_message FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            if not org:
                return None
            return {
                "auto_tts_voicemail_enabled": org["auto_tts_voicemail_enabled"],
                "voicemail_tts_message": org["voicemail_tts_message"],
            }
        # Admin full settings read (all five columns)
        if "offline_forward_number FROM organizations WHERE id = $1" in q and "call_recordings_enabled," in q:
            org = self.organizations.get(str(params[0]))
            return dict(org) if org else None
        # CallService._offline_forward_number (inbound offline overflow)
        if "SELECT offline_forward_number FROM organizations WHERE id = $1" in q:
            org = self.organizations.get(str(params[0]))
            return {"offline_forward_number": org.get("offline_forward_number")} if org else None
        # handle_amd org resolution for the voicemail-drop toggle
        if "SELECT organization_id FROM leads WHERE id = $1" in q:
            lead = self.leads.get(str(params[0]))
            return {"organization_id": lead.get("organization_id")} if lead else None
        # Phase 2A entity snapshot helper (lead + linked agent owner).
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
        if "SELECT organization_id FROM agents WHERE id = $1" in q or (
            "SELECT organization_id, list_id FROM agents WHERE id = $1" in q
        ):
            agent = self.agents.get(str(params[0]))
            if not agent:
                return None
            return {
                "organization_id": agent.get("organization_id"),
                "list_id": agent.get("list_id"),
            }
        # handle_recording: resolve both the browser leg and the caller's
        # username from the live session so the recording lands on the row the
        # caller's scoped call history can see.
        if "SELECT s.agent_call_sid, o.username AS operator_username" in q:
            matches = [
                s for s in self.active_call_sessions.values()
                if s.get("customer_call_sid") == str(params[0]) and s.get("deleted_at") is None
            ]
            if not matches:
                return None
            matches.sort(key=lambda s: s.get("started_at") or "", reverse=True)
            session = matches[0]
            operator = self.operators.get(session.get("operator_id"))
            return {
                "agent_call_sid": session.get("agent_call_sid"),
                "operator_username": operator["username"] if operator else None,
            }
        # handle_amd disposition target: resolve the browser leg from the
        # customer leg stored on the live session.
        if "SELECT agent_call_sid FROM active_call_sessions WHERE customer_call_sid = $1" in q:
            matches = [
                s for s in self.active_call_sessions.values()
                if s.get("customer_call_sid") == str(params[0]) and s.get("deleted_at") is None
            ]
            if not matches:
                return None
            matches.sort(key=lambda s: s.get("started_at") or "", reverse=True)
            return {"agent_call_sid": matches[0]["agent_call_sid"]}
        # handle_customer_call_status session lookup
        if "SELECT * FROM active_call_sessions WHERE id = $1" in q:
            session = self.active_call_sessions.get(str(params[0]))
            if not session or session.get("deleted_at") is not None:
                return None
            return dict(session)
        # handle_voice_fallback entity resolution by caller phone.
        if "FROM agents WHERE phone = $1" in q:
            for agent in self.agents.values():
                if agent.get("deleted_at") is None and agent.get("phone") == str(params[0]):
                    return dict(agent)
            return None
        if "FROM leads WHERE owner_phone = $1" in q:
            for lead in self.leads.values():
                if lead.get("deleted_at") is None and lead.get("owner_phone") == str(params[0]):
                    return dict(lead)
            return None
        # handle_voice_fallback / prepare_outbound_call: buyer lookup. This
        # fixture has no buyers; returning None keeps the seller/agent routes.
        if "FROM buyers WHERE phone_key = $1" in q or "FROM buyers WHERE phone = $1" in q:
            return None
        # prepare_outbound_call: agent sticky caller id (by metadata id).
        if "SELECT assigned_caller_id FROM agents WHERE id = $1" in q:
            agent = self.agents.get(str(params[0]))
            return {"assigned_caller_id": agent.get("assigned_caller_id")} if agent else None
        # prepare_outbound_call: agent DNC backstop (agents.id path).
        if "SELECT do_not_contact FROM agents WHERE id = $1" in q:
            agent = self.agents.get(str(params[0]))
            return {"do_not_contact": 0} if agent else None
        # prepare_outbound_call: dial-time domain-scope backstop.
        if "SELECT role, prospect_dialer_access, agent_dialer_access" in q and "FROM operators" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and (
                    op["id"] == str(params[0]) or op["username"].lower() == str(params[0]).lower()
                ):
                    return {
                        "role": op["role"],
                        "prospect_dialer_access": op["prospect_dialer_access"],
                        "agent_dialer_access": op["agent_dialer_access"],
                        "buyer_dialer_access": op.get("buyer_dialer_access", 0),
                        "organization_id": op.get("organization_id"),
                        "is_active": op.get("is_active", 1),
                    }
            return None
        # central communication eligibility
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
        if "FROM communication_phone_classifications" in q:
            return None
        if "FROM contact_reservations" in q and q.startswith("SELECT"):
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
                "confirmed_at": params[1] if len(params) > 1 else _now().isoformat(),
                "purpose": "direct", "obligation_id": None,
            }
        if "FROM communication_obligations" in q and q.startswith("SELECT id FROM communication_obligations"):
            return None
        if "FROM contact_reservations cr" in q:
            return None
        if q.startswith("SELECT 1 FROM active_call_sessions"):
            return None
        if q.startswith("SELECT 1 FROM call_logs"):
            return None
        if q.startswith("SELECT id FROM operators WHERE id = $1 OR LOWER(username) = LOWER($1)"):
            match = self.operators.get(str(params[0]))
            if match is None:
                match = next((op for op in self.operators.values() if str(op.get("username", "")).lower() == str(params[0]).lower()), None)
            return {"id": match["id"]} if match else None
        if q.startswith("SELECT * FROM contact_work_state WHERE entity_type = $1 AND entity_id = $2"):
            state = self.work_states.get((params[0], params[1]))
            return dict(state) if state else None
        if q in (
            "SELECT * FROM leads WHERE id = $1",
            "SELECT * FROM agents WHERE id = $1",
            "SELECT * FROM buyers WHERE id = $1",
        ):
            table = q.split(" FROM ")[1].split(" WHERE")[0]
            return getattr(self, table).get(str(params[0]))
        if q.startswith("SELECT * FROM call_logs WHERE call_sid = $1"):
            row = self.call_logs.get(str(params[0]))
            return dict(row) if row else None
        if q.startswith("SELECT id, list_id FROM leads WHERE id = $1"):
            return self.leads.get(str(params[0]))
        if q.startswith("SELECT id, list_id FROM agents WHERE id = $1"):
            return self.agents.get(str(params[0]))
        if "SELECT id, organization_id FROM call_logs WHERE call_sid" in q:
            row = self.call_logs.get(str(params[0]))
            if row:
                return {"id": row.get("id", str(params[0])), "organization_id": row.get("organization_id")}
            return None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        if "SELECT 1 FROM email_unsubscribes" in q:
            return None
        if "contact_reservations" in q or "operator_call_occupancy" in q:
            return None
        if "SELECT 1 FROM events WHERE" in q:
            return None
        if "SELECT 1 FROM contact_work_state WHERE entity_type=$1 AND entity_id=$2 AND parked_at" in q:
            state = self.work_states.get((params[0], params[1]))
            return 1 if state and state.get("parked_at") else None
        if q.startswith("SELECT COUNT(*) FROM work_state_call_events WHERE entity_type = $1 AND entity_id = $2"):
            return sum(
                1 for row in self.work_call_events.values()
                if row.get("entity_type") == params[0] and row.get("entity_id") == params[1]
            )
        if q.startswith("DELETE FROM work_state_call_events WHERE source_key = $1"):
            return "1" if self.work_call_events.pop(str(params[0]), None) else None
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
            or "FROM contact_reservations" in q
            or "FROM operator_call_occupancy" in q
            or "FROM active_call_sessions" in q
        ):
            return []
        if q.startswith("SELECT id FROM operators WHERE deleted_at IS NULL"):
            return []
        if q.startswith("SELECT outcome, counted_no_contact, completed_at FROM work_state_call_events"):
            events = [
                row for row in self.work_call_events.values()
                if row.get("entity_type") == params[0] and row.get("entity_id") == params[1]
            ]
            events.sort(key=lambda r: (r.get("completed_at") or "", r.get("updated_at") or "", r.get("id") or ""), reverse=True)
            return events
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("INSERT INTO contact_work_state"):
            key = (params[0], params[1])
            if key in self.work_states:
                return "INSERT 0 0"
            self.work_states[key] = {
                "entity_type": params[0],
                "entity_id": params[1],
                "organization_id": params[2],
                "created_at": params[3],
                "updated_at": params[3],
                "first_outreach_completed_at": None,
                "last_completed_attempt_at": None,
                "last_completed_outcome": None,
                "no_contact_attempt_count": 0,
                "last_attempt_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("INSERT INTO work_state_call_events"):
            row = {
                "id": params[0],
                "source_key": params[1],
                "source_call_log_id": params[2],
                "organization_id": params[3],
                "entity_type": params[4],
                "entity_id": params[5],
                "outcome": params[6],
                "counted_no_contact": params[7],
                "completed_at": params[8],
                "created_at": params[9],
                "updated_at": params[9],
            }
            self.work_call_events[str(params[1])] = row
            return "INSERT 0 1"
        if q.startswith("UPDATE contact_work_state") and "last_completed_outcome = $5" in q:
            state = self.work_states.get((params[0], params[6]))
            if state is not None:
                first_at = state.get("first_outreach_completed_at")
                state["first_outreach_completed_at"] = (
                    params[2] if first_at is None or first_at > params[2] else first_at
                )
                last_at = state.get("last_completed_attempt_at")
                state["last_completed_attempt_at"] = (
                    params[3] if last_at is None or last_at < params[3] else last_at
                )
                state["last_completed_outcome"] = params[4]
                state["no_contact_attempt_count"] = params[5]
                last_attempt = state.get("last_attempt_at")
                state["last_attempt_at"] = (
                    params[3] if last_attempt is None or last_attempt < params[3] else last_attempt
                )
                state["updated_at"] = params[1]
            return "UPDATE 1"
        if q.startswith("UPDATE contact_work_state") and "last_attempt_at = CASE" in q:
            state = self.work_states.get((params[0], params[1]))
            if state is not None:
                last_attempt = state.get("last_attempt_at")
                state["last_attempt_at"] = (
                    params[2] if last_attempt is None or last_attempt < params[2] else last_attempt
                )
                state["updated_at"] = params[3]
            return "UPDATE 1"
        if q.startswith("UPDATE contact_work_state") and "WHERE entity_type = $1 AND entity_id = $2" in q:
            state = self.work_states.get((params[0], params[1]))
            if state is not None:
                state["updated_at"] = params[-1]
            return "UPDATE 1"
        if "INSERT INTO organizations" in q and "ON CONFLICT (id) DO UPDATE" in q:
            # params: id, name, created_at, record_bit, auto_bit, message,
            # default_message, sms_numbers_json (None = leave unchanged via
            # COALESCE).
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
        if "INSERT INTO active_call_sessions" in q:
            return "INSERT 0 1"
        if q.startswith("UPDATE active_call_sessions SET customer_call_sid"):
            session = self.active_call_sessions.get(str(params[1]))
            if session and session.get("customer_call_sid") is None:
                session["customer_call_sid"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE active_call_sessions SET conference_sid"):
            session = self.active_call_sessions.get(str(params[1]))
            if session:
                session["conference_sid"] = params[0]
            return "UPDATE 1"
        if q.startswith("UPDATE active_call_sessions SET status = 'ended'"):
            session = self.active_call_sessions.get(str(params[1]))
            if session:
                session["status"] = "ended"
            return "UPDATE 1"
        # ── AMD list routing (A4 §6) ─────────────────────────────────────
        # Emulate the atomic read-free CASE: Facebook queues fold into the
        # dialable Facebook no-answer list, everything else -> generic list.
        if q.startswith("UPDATE leads SET list_id = CASE"):
            lead = self.leads.get(str(params[0]))
            if lead is None or lead.get("deleted_at"):
                return "UPDATE 0"
            facebook_list, facebook_no_answer, generic_no_answer = (
                params[2], params[3], params[4],
            )
            if lead.get("list_id") in (facebook_list, facebook_no_answer):
                lead["list_id"] = facebook_no_answer
            else:
                lead["list_id"] = generic_no_answer
            lead["updated_at"] = params[1]
            return "UPDATE 1"
        if q.startswith("UPDATE agents SET list_id = 'agent-no-answer-list'"):
            agent = self.agents.get(str(params[0]))
            if agent is None or agent.get("deleted_at"):
                return "UPDATE 0"
            agent["list_id"] = "agent-no-answer-list"
            agent["last_contacted_at"] = params[1]
            agent["updated_at"] = params[1]
            return "UPDATE 1"
        # handle_voice_fallback: known agent -> move to the Callbacks list.
        if q.startswith("UPDATE agents SET list_id = 'agent-callbacks-list'"):
            agent = self.agents.get(str(params[0]))
            if agent is None or agent.get("deleted_at"):
                return "UPDATE 0"
            agent["list_id"] = "agent-callbacks-list"
            agent["last_contacted_at"] = params[1]
            agent["updated_at"] = params[1]
            return "UPDATE 1"
        # agents.service.prune_empty_auto_list: record the market list id.
        if "UPDATE campaign_lists" in q and "auto_prune = 1" in q:
            self.pruned_lists.append(str(params[1]))
            return "UPDATE 1"
        if q.startswith("INSERT INTO lead_stage_history"):
            return "INSERT 0 1"
        # handle_voice_fallback: unmatched inbound caller -> create the Prospect
        # on the Callbacks Unknown queue (org-scoped, so scoped reads see it).
        if q.startswith("INSERT INTO leads"):
            self.leads[str(params[0])] = {
                "id": str(params[0]),
                "address": params[1],
                "owner_phone": params[2],
                "owner_name": None,
                "list_id": params[3],
                "assigned_caller_id": params[4],
                "organization_id": params[5],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        # Phase 2D automatic technical outcome persistence.
        if q.startswith("UPDATE call_logs SET business_outcome = $2"):
            for row in self.call_logs.values():
                if row.get("id") == str(params[0]) or row.get("call_sid") == str(params[0]):
                    row["business_outcome"] = params[1]
                    row["business_outcome_source"] = params[2]
                    row["outcome_state"] = "recorded"
                    row["outcome_recorded_at"] = params[3]
                    row["disposition"] = params[4]
                    if params[4] == "No Answer (VM Drop)":
                        self.disposition_updates.append(row["call_sid"])
                    return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("UPDATE agents SET list_id = $2, last_contacted_at = $3"):
            agent = self.agents.get(str(params[0]))
            if agent is None or agent.get("deleted_at"):
                return "UPDATE 0"
            agent["list_id"] = params[1]
            agent["last_contacted_at"] = params[2]
            agent["updated_at"] = params[2]
            return "UPDATE 1"
        # Phase 2A missed/busy fallback snapshot update.
        if q.startswith("UPDATE call_logs SET disposition = $1, provider_status = $2"):
            sid = str(params[13])
            row = self.call_logs.get(sid)
            if row is None:
                return "UPDATE 0"
            row["disposition"] = params[0]
            row["provider_status"] = params[1]
            return "UPDATE 1"
        # handle_voice_fallback: known entity -> move to a callbacks list.
        if q.startswith("UPDATE leads SET list_id = $2"):
            lead = self.leads.get(str(params[0]))
            if lead is None or lead.get("deleted_at"):
                return "UPDATE 0"
            lead["list_id"] = params[1]
            lead["updated_at"] = params[2]
            return "UPDATE 1"
        if q.startswith("UPDATE call_logs SET disposition = 'No Answer (VM Drop)'"):
            self.disposition_updates.append(str(params[0]))
            return "UPDATE 1"
        # handle_recording: attach the recording to the resolved browser leg.
        if q.startswith("UPDATE call_logs SET recording_sid = $1"):
            target = str(params[6])
            row = self.call_logs.get(target)
            if row is None:
                return "UPDATE 0"
            row["recording_sid"] = params[0]
            row["recording_url"] = params[1]
            if int(params[2]) > 0:
                row["duration"] = int(params[2])
            if row.get("lead_id") is None:
                row["lead_id"] = params[3]
            if row.get("agent_id") is None:
                row["agent_id"] = params[4]
            if row.get("buyer_id") is None:
                row["buyer_id"] = params[5]
            return "UPDATE 1"
        # handle_recording fallback insert (browser row was missing).
        if q.startswith("INSERT INTO call_logs") and "recording_sid" in q:
            sid = str(params[1])
            row = self.call_logs.get(sid)
            if row is None:
                row = {
                    "call_sid": sid, "recording_sid": None,
                    "recording_url": None, "duration": 0,
                    "lead_id": None, "agent_id": None, "buyer_id": None,
                    "direction": "outbound", "operator_id": None,
                    "disposition": None,
                }
                self.call_logs[sid] = row
            row["recording_sid"] = params[2]
            row["lead_id"] = row.get("lead_id") or params[3]
            row["agent_id"] = row.get("agent_id") or params[4]
            row["buyer_id"] = row.get("buyer_id") or params[5]
            if int(params[6]) > 0:
                row["duration"] = int(params[6])
            row["recording_url"] = params[7]
            if row.get("operator_id") is None:
                row["operator_id"] = params[8]
            return "INSERT 0 1"
        # Phase 2A call log inserts (initiation / fallback).
        if q.startswith("INSERT INTO call_logs"):
            sid = str(params[1])
            row = self.call_logs.get(sid)
            if row is None:
                row = {
                    "call_sid": sid, "recording_sid": None,
                    "recording_url": None, "duration": 0,
                    "lead_id": None, "agent_id": None, "buyer_id": None,
                    "direction": "outbound", "operator_id": None,
                    "disposition": None,
                }
                self.call_logs[sid] = row
            return "INSERT 0 1"
        if q.startswith("UPDATE call_logs SET outbound_dispatch_state"):
            return "UPDATE 1"
        # Real talk-time capture (handle_customer_call_status for outbound,
        # handle_voice_fallback for an answered inbound call): record the
        # (duration, call_sid) pair so tests can assert it.
        if q.startswith("UPDATE call_logs SET duration"):
            self.duration_updates.append((int(params[0]), str(params[1])))
            return "UPDATE 1"
        # Phase 2C reservation lifecycle statements are no-ops in this fake.
        if (
            "operator_call_occupancy" in q
            or "contact_reservations" in q
            or "active_call_sessions" in q and ("UPDATE" in q or "INSERT" in q or "DELETE" in q)
        ):
            return "UPDATE 0"
        # prepare_outbound_call: agent sticky caller-id assignment.
        if q.startswith("UPDATE agents SET assigned_caller_id"):
            agent = self.agents.get(str(params[1]))
            if agent is not None:
                agent["assigned_caller_id"] = params[0]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")


# ─────────────────────────────────────────────────────────────────────────────
# Fake Twilio REST client for the outbound participant-create path
# ─────────────────────────────────────────────────────────────────────────────

class FakeTwilioClient:
    def __init__(self):
        self.participant_calls = []
        self.call_updates = []  # calls(call_sid).update(**kwargs) recorders
        self.conference_updates = []  # conferences(sid).update(**kwargs) recorders

    def conferences(self, name):
        return FakeConferences(self, name)

    def calls(self, call_sid):
        return FakeCallResource(self.call_updates)


class FakeCallResource:
    """Stand-in for the Twilio Call REST resource (AMD voicemail redirect).
    Records every update() kwargs so tests can assert the dropped TwiML."""

    def __init__(self, sink):
        self._sink = sink

    def update(self, **kwargs):
        self._sink.append(kwargs)
        return object()


class FakeConferences:
    def __init__(self, client, name):
        self._client = client
        self._name = name

    @property
    def participants(self):
        return FakeParticipants(self._client, self._name)

    def update(self, **kwargs):
        self._client.conference_updates.append({"conference_sid": self._name, **kwargs})
        return object()


class FakeParticipants:
    def __init__(self, client, conference):
        self._client = client
        self._conference = conference

    def create(self, **kwargs):
        self._client.participant_calls.append({"conference": self._conference, **kwargs})
        return object()


class FakeTwilioService:
    def __init__(self):
        self.caller_ids = ["+15005550001"]
        self._index = 0
        self.client = FakeTwilioClient()

    def is_configured(self):
        return True

    def get_active_caller_ids(self):
        return list(self.caller_ids)

    def get_next_caller_id(self):
        num = self.caller_ids[self._index % len(self.caller_ids)]
        self._index += 1
        return num


# ─────────────────────────────────────────────────────────────────────────────
# Admin settings HTTP surface
# ─────────────────────────────────────────────────────────────────────────────

def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(admin_router)
    app.state.db = db
    return TestClient(app)


def _login_headers(client: TestClient, username: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": "Password123!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _settings_http_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1, record_calls=1)
    db.add_operator("adm-1", "adm1", role="admin", org_id="org-1")
    db.add_operator("emp-1", "emp1", role="employee", org_id="org-1")

    admin_h = _login_headers(client, "adm1")
    emp_h = _login_headers(client, "emp1")

    # Admin reads the org's defaults (recording + auto-TTS voicemail on).
    expected = {
        "call_recordings_enabled": True,
        "auto_tts_voicemail_enabled": True,
        "voicemail_tts_message": DEFAULT_VOICEMAIL_TTS_MESSAGE,
        "facebook_lead_sms_numbers": [],
        "offline_forward_number": "",
    }
    r = client.get("/api/admin/settings", headers=admin_h)
    assert r.status_code == 200, r.text
    assert r.json() == expected

    # Admin flips recording off, then back on — voicemail fields survive.
    r = client.patch("/api/admin/settings", json={"call_recordings_enabled": False}, headers=admin_h)
    assert r.status_code == 200, r.text
    assert r.json() == {**expected, "call_recordings_enabled": False}
    assert db.organizations["org-1"]["call_recordings_enabled"] == 0

    r = client.get("/api/admin/settings", headers=admin_h)
    assert r.json() == {**expected, "call_recordings_enabled": False}

    r = client.patch("/api/admin/settings", json={"call_recordings_enabled": True}, headers=admin_h)
    assert r.status_code == 200, r.text
    assert db.organizations["org-1"]["call_recordings_enabled"] == 1

    # Admin disables the auto-TTS drop and sets a custom script — the omitted
    # recording field is untouched (PATCH partial semantics).
    custom = "Hi, this is Driven By Assets. Please call us back. Thanks!"
    r = client.patch(
        "/api/admin/settings",
        json={"auto_tts_voicemail_enabled": False, "voicemail_tts_message": custom},
        headers=admin_h,
    )
    assert r.status_code == 200, r.text
    assert r.json() == {
        "call_recordings_enabled": True,
        "auto_tts_voicemail_enabled": False,
        "voicemail_tts_message": custom,
        "facebook_lead_sms_numbers": [],
        "offline_forward_number": "",
    }
    assert db.organizations["org-1"]["auto_tts_voicemail_enabled"] == 0
    assert db.organizations["org-1"]["voicemail_tts_message"] == custom

    # Empty / oversized scripts are rejected by schema validation.
    r = client.patch("/api/admin/settings", json={"voicemail_tts_message": ""}, headers=admin_h)
    assert r.status_code == 422, r.text
    r = client.patch(
        "/api/admin/settings", json={"voicemail_tts_message": "x" * 1001}, headers=admin_h
    )
    assert r.status_code == 422, r.text

    # Meta/Facebook lead SMS alert numbers: set, validate, then clear.
    r = client.patch(
        "/api/admin/settings",
        json={"facebook_lead_sms_numbers": ["5555555555", "4444444444"]},
        headers=admin_h,
    )
    assert r.status_code == 200, r.text
    assert r.json()["facebook_lead_sms_numbers"] == ["5555555555", "4444444444"]
    assert db.organizations["org-1"]["facebook_lead_sms_numbers"] == json.dumps(
        ["5555555555", "4444444444"]
    )

    r = client.patch(
        "/api/admin/settings",
        json={"facebook_lead_sms_numbers": ["123"]},
        headers=admin_h,
    )
    assert r.status_code == 422, r.text

    r = client.patch(
        "/api/admin/settings",
        json={"facebook_lead_sms_numbers": []},
        headers=admin_h,
    )
    assert r.status_code == 200, r.text
    assert r.json()["facebook_lead_sms_numbers"] == []
    assert db.organizations["org-1"]["facebook_lead_sms_numbers"] == "[]"

    # Non-admin -> 403 RFC 7807.
    r = client.get("/api/admin/settings", headers=emp_h)
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"].endswith("/forbidden")

    r = client.patch("/api/admin/settings", json={"call_recordings_enabled": False}, headers=emp_h)
    assert r.status_code == 403, r.text

    # Phase 5F.1A: an org-less (legacy platform) admin no longer reads or
    # writes the default org's settings via the authenticated boundary.
    db.add_operator("plat-adm", "platadm", role="admin", org_id=None)
    r = client.post(
        "/api/auth/login",
        json={"username": "platadm", "password": "Password123!"},
    )
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"] == "https://dba-system.example.com/errors/org-required"
    assert db.organizations.get(DEFAULT_ORG_ID, {}).get("call_recordings_enabled", 1) != 0
    return True


def test_settings_http_surface():
    _settings_http_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# CallService recording gating (service level)
# ─────────────────────────────────────────────────────────────────────────────

async def _run_service_scenario():
    # Missing org row -> enabled (pre-toggle default).
    db = MockDB()
    svc = CallService(db, twilio=FakeTwilioService())
    assert await svc._recordings_enabled(None) is True
    assert await svc._recordings_enabled("missing-org") is True

    # Org-scoped: disabled flag honored for that org only.
    db.add_org("org-1", record_calls=0)
    db.add_org("org-2", record_calls=1)
    assert await svc._recordings_enabled("org-1") is False
    assert await svc._recordings_enabled("org-2") is True

    # ── Outbound: participant create gated on the operator's org ────────────
    db.add_operator("op-1", "op1", role="admin", org_id="org-1")  # org-1 disabled
    db.add_operator("op-2", "op2", role="admin", org_id="org-2")  # org-2 enabled
    db.add_org(DEFAULT_ORG_ID, record_calls=1)

    # Recording disabled (org-1): no record kwargs, everything else intact.
    svc = CallService(db, twilio=FakeTwilioService())
    twiml = await svc.prepare_outbound_call(
        lead_id=None, agent_id=None, to_number="+15005550111",
        operator_id="op-1", call_sid=None,
    )
    assert "<Response>" in twiml  # the call still bridges
    assert svc.twilio.client.participant_calls, "participant must be dialed"
    dial = svc.twilio.client.participant_calls[0]
    assert "record" not in dial
    assert "recording_status_callback" not in dial
    assert dial["to"] == "+15005550111"
    assert dial["machine_detection"] == "DetectMessageEnd"
    assert dial["amd_status_callback"]  # AMD unchanged
    # Auto-TTS armed: the customer leg must be free to leave the conference for
    # the drop without ending it, and its completion releases the operator.
    assert dial["end_conference_on_exit"] is False
    assert "/api/twilio/webhooks/call-status?call_id=" in dial["status_callback"]
    assert dial["status_callback_event"] == ["completed"]

    # Recording enabled (org-2): record + callback present.
    svc = CallService(db, twilio=FakeTwilioService())
    await svc.prepare_outbound_call(
        lead_id=None, agent_id=None, to_number="+15005550111",
        operator_id="op-2", call_sid=None,
    )
    dial = svc.twilio.client.participant_calls[0]
    assert dial["record"] is True
    assert dial["recording_status_callback"].endswith("/api/twilio/webhooks/recording")

    # Untracked/legacy caller (no operator_id): default org decides -> enabled.
    svc = CallService(db, twilio=FakeTwilioService())
    await svc.prepare_outbound_call(
        lead_id=None, agent_id=None, to_number="+15005550111",
        operator_id=None, call_sid=None,
    )
    dial = svc.twilio.client.participant_calls[0]
    assert dial["record"] is True

    # ── Voicemail drop toggle gates AMD on the outbound dial ────────────────
    # Missing org row -> pre-toggle default: auto-TTS on, default script.
    svc = CallService(db, twilio=FakeTwilioService())
    enabled, msg = await svc._voicemail_drop_settings(None)
    assert enabled is True
    assert msg == DEFAULT_VOICEMAIL_TTS_MESSAGE

    # Auto-TTS off for the org -> AMD is not armed, so the operator stays on
    # the line and leaves the voicemail themselves.
    db.add_org("org-vm-off", record_calls=1, auto_tts_voicemail=0)
    enabled, msg = await svc._voicemail_drop_settings("org-vm-off")
    assert enabled is False
    assert msg == DEFAULT_VOICEMAIL_TTS_MESSAGE

    db.add_operator("op-vm-off", "opvmoff", role="admin", org_id="org-vm-off")
    svc = CallService(db, twilio=FakeTwilioService())
    await svc.prepare_outbound_call(
        lead_id=None, agent_id=None, to_number="+15005550111",
        operator_id="op-vm-off", call_sid=None,
    )
    dial = svc.twilio.client.participant_calls[0]
    assert "machine_detection" not in dial
    assert "amd_status_callback" not in dial
    # Drop disabled: a customer leaving still ends the call (original
    # behavior). The customer-leg status callback is STILL armed regardless of
    # the drop — it is the only source of real outbound talk time
    # (CallDuration); its conference-end action is a no-op here because
    # end_conference_on_exit has already ended the room.
    assert dial["end_conference_on_exit"] is True
    assert "/api/twilio/webhooks/call-status?call_id=" in dial["status_callback"]
    assert dial["status_callback_event"] == ["completed"]

    # ── Agent/brokerage calls NEVER arm AMD ─────────────────────────────────
    # Agent lists are IVR-heavy (brokerage main lines, team CRMs, showing
    # desks): a "press 1 for..." menu ends its greeting and waits silently,
    # which DetectMessageEnd reports as machine_end_silence. Arming AMD there
    # would hijack the live call with a TTS drop + <Hangup/> as the caller
    # reaches for the keypad — so AMD is gated to prospect calls only, even
    # when the org's auto-TTS drop is on. The customer leg is dialed like a
    # normal call and a customer leaving ends it.
    db.add_org("org-agent-amd", record_calls=1, auto_tts_voicemail=1)
    db.add_operator("op-agent-amd", "opagentamd", role="employee", org_id="org-agent-amd")
    db.add_agent("agent-amd", list_id="agent-active-deals-list", organization_id="org-agent-amd")
    svc = CallService(db, twilio=FakeTwilioService())
    await svc.prepare_outbound_call(
        lead_id=None, agent_id="agent-amd", to_number="+15005550111",
        operator_id="op-agent-amd", call_sid=None,
    )
    dial = svc.twilio.client.participant_calls[0]
    assert "machine_detection" not in dial
    assert "amd_status_callback" not in dial
    assert dial["end_conference_on_exit"] is True
    # The talk-time status callback is armed independently of AMD.
    assert "/api/twilio/webhooks/call-status?call_id=" in dial["status_callback"]
    assert dial["status_callback_event"] == ["completed"]

    # ── Inbound: <Dial> record attribute gated on the caller's org ──────────
    # Unknown caller (no org) while the default org has recording off.
    db.organizations[DEFAULT_ORG_ID]["call_recordings_enabled"] = 0
    svc = CallService(db, twilio=FakeTwilioService())
    twiml = await svc.handle_inbound_voice(from_number=None, to_number=None, call_sid=None)
    assert "record=" not in twiml
    assert 'action="/api/twilio/webhooks/voice/fallback"' in twiml  # fallback intact

    db.organizations[DEFAULT_ORG_ID]["call_recordings_enabled"] = 1
    svc = CallService(db, twilio=FakeTwilioService())
    twiml = await svc.handle_inbound_voice(from_number=None, to_number=None, call_sid=None)
    assert 'record="record-from-answer"' in twiml
    assert "recordingStatusCallback=" in twiml

    # ── Voicemail: <Record> verb gated the same way ─────────────────────────
    db.organizations[DEFAULT_ORG_ID]["call_recordings_enabled"] = 0
    svc = CallService(db, twilio=FakeTwilioService())
    twiml = await svc.handle_voice_fallback(
        from_number=None, to_number=None, call_sid=None, dial_status="no-answer"
    )
    assert "<Record" not in twiml
    assert "<Say>" in twiml  # the greeting itself is still played

    db.organizations[DEFAULT_ORG_ID]["call_recordings_enabled"] = 1
    svc = CallService(db, twilio=FakeTwilioService())
    twiml = await svc.handle_voice_fallback(
        from_number=None, to_number=None, call_sid=None, dial_status="no-answer"
    )
    assert "<Record" in twiml
    return True


def test_call_recording_gating():
    asyncio.run(_run_service_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# Unknown-caller routing — missed inbound calls with no CRM match
# ─────────────────────────────────────────────────────────────────────────────

async def _run_unknown_caller_routing_scenario():
    db = MockDB()
    db.add_org(DEFAULT_ORG_ID, record_calls=1)
    svc = CallService(db, twilio=FakeTwilioService())

    # Unmatched caller -> new org-scoped Prospect on the Callbacks Unknown queue.
    await svc.handle_voice_fallback(
        from_number="+15551234567",
        to_number="+15005550001",
        call_sid="CA-unknown",
        dial_status="no-answer",
    )
    assert len(db.leads) == 1
    created = next(iter(db.leads.values()))
    assert created["list_id"] == "prospect-callbacks-unknown-list"
    assert created["organization_id"] == DEFAULT_ORG_ID, (
        "unmatched-caller leads must be org-scoped or scoped reads hide them "
        "(the notification's /leads/{id} link 404'd)"
    )
    assert created["owner_phone"] == "+15551234567"

    # Repeat missed call from the same number stays on Callbacks Unknown — it
    # must not be silently promoted to the known-prospect Callbacks list.
    await svc.handle_voice_fallback(
        from_number="+15551234567",
        to_number="+15005550001",
        call_sid="CA-unknown-2",
        dial_status="busy",
    )
    assert created["list_id"] == "prospect-callbacks-unknown-list"

    # A caller matching an existing prospect still moves to System: Callbacks.
    db.add_lead("lead-known", list_id=None)
    db.leads["lead-known"]["owner_phone"] = "+15559998888"
    db.leads["lead-known"]["owner_name"] = "Known Seller"
    await svc.handle_voice_fallback(
        from_number="+15559998888",
        to_number="+15005550001",
        call_sid="CA-known",
        dial_status="no-answer",
    )
    assert db.leads["lead-known"]["list_id"] == "prospect-callbacks-list"

    # A known agent missed call moves to Callbacks and prunes the market list
    # it left when that was its last live member.
    db.add_agent("agent-market", list_id="Nashville, TN", organization_id=DEFAULT_ORG_ID)
    db.agents["agent-market"]["phone"] = "+15557770000"
    await svc.handle_voice_fallback(
        from_number="+15557770000",
        to_number="+15005550001",
        call_sid="CA-agent",
        dial_status="no-answer",
    )
    assert db.agents["agent-market"]["list_id"] == "agent-callbacks-list"
    assert "Nashville, TN" in db.pruned_lists
    return True


def test_unknown_caller_routing():
    asyncio.run(_run_unknown_caller_routing_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# AMD (answering-machine) No-Answer list routing — A4 §6
# ─────────────────────────────────────────────────────────────────────────────

async def _run_amd_routing_scenario():
    db = MockDB()
    db.add_org(DEFAULT_ORG_ID, record_calls=1)
    svc = CallService(db, twilio=FakeTwilioService())

    # 1. Inbound Facebook lead hits voicemail -> DIALABLE Facebook no-answer list.
    db.add_lead("lead-fb", list_id="prospect-facebook-list")
    db.add_call_log("CA1", lead_id="lead-fb", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA1", "lead-fb", None)
    assert db.leads["lead-fb"]["list_id"] == "prospect-facebook-no-answer-list"

    # 2. Already on the Facebook redial queue -> idempotent (stays put).
    db.add_call_log("CA2", lead_id="lead-fb", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA2", "lead-fb", None)
    assert db.leads["lead-fb"]["list_id"] == "prospect-facebook-no-answer-list"

    # 3. Any other prospect list -> generic No Answer list (unchanged).
    db.add_lead("lead-plain", list_id="prospect-callbacks-list")
    db.add_call_log("CA3", lead_id="lead-plain", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA3", "lead-plain", None)
    assert db.leads["lead-plain"]["list_id"] == "prospect-no-answer-list"

    # A lead with no list at all also routes to the generic list.
    db.add_lead("lead-none", list_id=None)
    db.add_call_log("CA4", lead_id="lead-none", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA4", "lead-none", None)
    assert db.leads["lead-none"]["list_id"] == "prospect-no-answer-list"

    # 4. Agent branch: routing target unchanged (agent no-answer list).
    db.add_agent("agent-1", list_id="agent-nurture-list")
    db.add_call_log("CA5", agent_id="agent-1", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA5", None, "agent-1")
    assert db.agents["agent-1"]["list_id"] == "agent-no-answer-list"

    # AMD is a dial-out too: an agent on a market list moves to No Answer and
    # the emptied City/State list is pruned (system lists above are exempt).
    db.add_agent("agent-market", list_id="Austin, TX")
    db.add_call_log("CA7", agent_id="agent-market", call_context="queue")
    await svc.handle_amd("machine_end_silence", "CA7", None, "agent-market")
    assert db.agents["agent-market"]["list_id"] == "agent-no-answer-list"
    assert "Austin, TX" in db.pruned_lists

    # 5. Human answer is a no-op — list routing untouched.
    db.add_lead("lead-human", list_id="prospect-facebook-list")
    await svc.handle_amd("human", "CA6", "lead-human", None)
    assert db.leads["lead-human"]["list_id"] == "prospect-facebook-list"
    return True


def test_amd_routing():
    asyncio.run(_run_amd_routing_scenario())


async def _run_amd_adhoc_preserves_lists_scenario():
    """
    Ad-hoc filtered queues pass dial_mode='adhoc' in the AMD callback. The
    voicemail drop and disposition must still happen, but list membership is
    left alone so a machine answer cannot pull a contact out of Active Deals,
    Nurture, or any other existing list.
    """
    db = MockDB()
    db.add_org(DEFAULT_ORG_ID, record_calls=1)
    svc = CallService(db, twilio=FakeTwilioService())

    db.add_lead("lead-adhoc", list_id="prospect-callbacks-list")
    db.add_call_log("CA-browser-adhoc", lead_id="lead-adhoc", call_context="adhoc")
    db.add_active_call_session(
        "call-adhoc", agent_call_sid="CA-browser-adhoc", customer_call_sid="CA-adhoc",
    )
    await svc.handle_amd(
        "machine_end_beep", "CA-adhoc", "lead-adhoc", None, dial_mode="adhoc",
    )
    assert db.leads["lead-adhoc"]["list_id"] == "prospect-callbacks-list"
    assert db.disposition_updates == ["CA-browser-adhoc"]
    assert svc.twilio.client.call_updates, "expected the voicemail drop to still play"

    # Agent path is normally AMD-off, but the guard is domain-agnostic.
    db.add_agent("agent-adhoc", list_id="agent-active-deals-list")
    db.add_call_log("CA-browser-adhoc-2", agent_id="agent-adhoc", call_context="adhoc")
    db.add_active_call_session(
        "call-adhoc-agent", agent_call_sid="CA-browser-adhoc-2", customer_call_sid="CA-adhoc-2",
    )
    await svc.handle_amd(
        "machine_end_beep", "CA-adhoc-2", None, "agent-adhoc", dial_mode="adhoc",
    )
    assert db.agents["agent-adhoc"]["list_id"] == "agent-active-deals-list"
    assert "agent-active-deals-list" not in db.pruned_lists
    return True


def test_amd_adhoc_preserves_list_membership():
    asyncio.run(_run_amd_adhoc_preserves_lists_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# Voicemail-drop toggle — auto-TTS on/off + configurable script
# ─────────────────────────────────────────────────────────────────────────────

async def _run_amd_voicemail_toggle_scenario():
    # Auto-TTS ON (default): machine result -> list move + configured script
    # dropped into the live call + VM-drop disposition.
    db = MockDB()
    custom = "Custom drop script for the default org."
    db.add_org(DEFAULT_ORG_ID, record_calls=1, voicemail_message=custom)
    svc = CallService(db, twilio=FakeTwilioService())
    db.add_lead("lead-on", list_id="prospect-callbacks-list")
    db.add_call_log("CA-browser-on", lead_id="lead-on", call_context="queue")
    # Live session maps the customer leg (AMD callback) to the browser leg
    # (the row call_logs actually stores) — the drop disposition must land on
    # the browser leg.
    db.add_active_call_session(
        "call-on", agent_call_sid="CA-browser-on", customer_call_sid="CA-on",
    )
    await svc.handle_amd("machine_end_beep", "CA-on", "lead-on", None)
    assert db.leads["lead-on"]["list_id"] == "prospect-no-answer-list"
    assert db.disposition_updates == ["CA-browser-on"]
    assert svc.twilio.client.call_updates, "expected a live-call TTS redirect"
    on_twiml = svc.twilio.client.call_updates[-1]["twiml"]
    assert custom in on_twiml
    assert "<Hangup/>" in on_twiml

    # Auto-TTS OFF: the live call is left untouched — no redirect, no list
    # move, no disposition — so the operator can leave the voicemail.
    db2 = MockDB()
    db2.add_org(DEFAULT_ORG_ID, record_calls=1, auto_tts_voicemail=0)
    svc2 = CallService(db2, twilio=FakeTwilioService())
    db2.add_lead("lead-off", list_id="prospect-callbacks-list")
    await svc2.handle_amd("machine_end_beep", "CA-off", "lead-off", None)
    assert db2.leads["lead-off"]["list_id"] == "prospect-callbacks-list"
    assert svc2.twilio.client.call_updates == []
    assert db2.disposition_updates == []

    # The stored script is XML-escaped before it reaches the TwiML text node.
    db3 = MockDB()
    db3.add_org(DEFAULT_ORG_ID, record_calls=1, voicemail_message="Call <us> & ask for A > B")
    svc3 = CallService(db3, twilio=FakeTwilioService())
    db3.add_agent("agent-x", list_id="agent-nurture-list")
    db3.add_call_log("CA-esc", agent_id="agent-x", call_context="queue")
    await svc3.handle_amd("machine_end_silence", "CA-esc", None, "agent-x")
    assert db3.agents["agent-x"]["list_id"] == "agent-no-answer-list"
    esc_twiml = svc3.twilio.client.call_updates[-1]["twiml"]
    assert "&lt;us&gt; &amp; ask for A &gt; B" in esc_twiml
    # No session mapping (legacy/untracked) -> falls back to the callback's own
    # CallSid rather than dropping the disposition entirely.
    assert db3.disposition_updates == ["CA-esc"]
    return True


def test_amd_voicemail_toggle():
    asyncio.run(_run_amd_voicemail_toggle_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# Customer-leg status callback — releases the operator after the drop
# ─────────────────────────────────────────────────────────────────────────────

async def _run_customer_call_status_scenario():
    db = MockDB()
    db.add_org(DEFAULT_ORG_ID, record_calls=1)
    db.add_active_call_session(
        "call-1", agent_call_sid="CA-browser", conference_sid="CF-1",
    )
    svc = CallService(db, twilio=FakeTwilioService())

    # Non-completed events are ignored (no conference teardown, no capture).
    await svc.handle_customer_call_status("call-1", "CA-cust", "in-progress")
    assert svc.twilio.client.conference_updates == []
    assert db.active_call_sessions["call-1"]["customer_call_sid"] is None

    # Completed (human hangup or the drop's <Hangup/>): capture the customer
    # leg and end the conference to release the operator. Safe here because the
    # customer call is already done. The completed status callback carries the
    # real talk time (CallDuration), persisted onto the browser-leg call_logs
    # row (keyed by agent_call_sid) so analytics talk-time is non-zero even
    # with recording off.
    await svc.handle_customer_call_status("call-1", "CA-cust", "completed", call_duration=142)
    assert db.active_call_sessions["call-1"]["customer_call_sid"] == "CA-cust"
    assert db.duration_updates == [(142, "CA-browser")]
    assert svc.twilio.client.conference_updates == [
        {"conference_sid": "CF-1", "status": "completed"}
    ]

    # Idempotent: a missing session and a session with no conference yet are
    # both no-ops. A CallDuration of 0 (declined/missed) never writes talk time.
    await svc.handle_customer_call_status("call-missing", "CA-x", "completed")
    db.add_active_call_session("call-2", agent_call_sid="CA-b2", conference_sid=None)
    await svc.handle_customer_call_status("call-2", "CA-x", "completed", call_duration=0)
    assert db.duration_updates == [(142, "CA-browser")]
    assert svc.twilio.client.conference_updates == [
        {"conference_sid": "CF-1", "status": "completed"}
    ]
    return True


def test_customer_call_status():
    asyncio.run(_run_customer_call_status_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# Answered inbound call: the <Dial> action reports DialCallDuration → talk time
# ─────────────────────────────────────────────────────────────────────────────

async def _run_inbound_fallback_duration_scenario():
    from twilio_integration.service import EMPTY_TWIML

    db = MockDB()
    db.add_org(DEFAULT_ORG_ID, record_calls=0)
    svc = CallService(db, twilio=FakeTwilioService())

    # A completed DialCallStatus means the client answered and the leg already
    # ended; the action callback is the only place an answered inbound call's
    # duration is available, so it must be persisted as talk time.
    twiml = await svc.handle_voice_fallback(
        from_number="+15550001", to_number="+15550002",
        call_sid="CA-in", dial_status="completed", dial_duration=77,
    )
    assert twiml == EMPTY_TWIML
    assert db.duration_updates == [(77, "CA-in")]
    return True


def test_inbound_fallback_captures_talk_time():
    asyncio.run(_run_inbound_fallback_duration_scenario())


# ─────────────────────────────────────────────────────────────────────────────
# Outbound recording attribution: the callback carries the CUSTOMER leg's
# CallSid, so it must land on the browser-leg row the caller can see.
# ─────────────────────────────────────────────────────────────────────────────

async def _run_recording_attribution_scenario():
    db = MockDB()
    db.add_operator("op-1", "caller")
    db.add_active_call_session(
        "call-1", agent_call_sid="CA-browser",
        customer_call_sid="CA-customer", operator_id="op-1",
    )
    db.add_call_log("CA-browser", operator_id="caller")
    svc = CallService(db, twilio=FakeTwilioService())

    await svc.handle_recording(
        "CA-customer", "RE-1", "https://api.twilio.com/rec", 42,
        lead_id=None, agent_id="agent-1",
    )

    # One row only, keyed by the browser leg, carrying the recording.
    assert set(db.call_logs) == {"CA-browser"}
    row = db.call_logs["CA-browser"]
    assert row["recording_sid"] == "RE-1"
    assert row["recording_url"] == "https://api.twilio.com/rec.mp3"
    assert row["duration"] == 42
    assert row["agent_id"] == "agent-1"

    # If the browser row is missing, the fallback insert must inherit the
    # session's operator attribution so scoped call history still sees it.
    db.add_active_call_session(
        "call-2", agent_call_sid="CA-browser-2",
        customer_call_sid="CA-customer-2", operator_id="op-1",
    )
    await svc.handle_recording(
        "CA-customer-2", "RE-2", "https://api.twilio.com/rec2", 7,
        lead_id=None, agent_id="agent-1",
    )
    assert db.call_logs["CA-browser-2"]["operator_id"] == "caller"
    assert db.call_logs["CA-browser-2"]["recording_sid"] == "RE-2"
    assert "CA-customer" not in db.call_logs
    assert "CA-customer-2" not in db.call_logs
    return True


def test_recording_attribution_uses_browser_leg():
    asyncio.run(_run_recording_attribution_scenario())


if __name__ == "__main__":
    _settings_http_scenario()
    asyncio.run(_run_service_scenario())
    asyncio.run(_run_amd_routing_scenario())
    asyncio.run(_run_amd_voicemail_toggle_scenario())
    asyncio.run(_run_customer_call_status_scenario())
    asyncio.run(_run_inbound_fallback_duration_scenario())
    asyncio.run(_run_recording_attribution_scenario())
    print("ALL CALL-RECORDING / VOICEMAIL-DROP SCENARIOS PASSED")
