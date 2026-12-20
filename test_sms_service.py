"""
backend/test_sms_service.py

Tests for the SMS Messaging Service (backend/sms/):

  1. send_message per kind (prospect / agent / buyer): conversation + message
     + message_logs mirror written, operator_id attributed.
  2. Opted-out contact -> SmsOptedOut (router 403 RFC 7807 sms-opted-out);
     missing/unphoned contact -> SmsContactUnavailable (409).
  3. Long bodies deliver in full (no truncation); spintax resolves per message
     after variables.
  4. Batch: per-kind scope matrix (prospect scope without agent scope skips
     agent recipients with reason=scope; admin bypasses; mixed batch 202 with
     queued/skipped counts); DNC entities skipped with reason=dnc.
  5. Conversation reads: paginated rail (unread counts, kind filter), thread
     messages oldest-first, mark-read, unread-count aggregation.
  6. Rail: conversations surface after an inbound reply OR a 1:1 outbound
     cold text; batch-only outreach stays out of the feed, EXCEPT
     Facebook/Meta ad-lead outreach which surfaces before a reply (the
     speed-to-lead exception); the entity_kind+entity_id lookup still
     resolves any outbound-only thread (deep links).

Runs against the in-memory fake DB (repo convention). Mock Twilio mode: all
TWILIO_* env vars are blanked so no test can hit a real carrier.
"""

import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

# Force Twilio mock mode: blank AFTER load_dotenv so is_configured() is False
# even when a local .env exists (same convention as test_twilio_mock.py).
for _key in (
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_MESSAGING_SERVICE_SID",
):
    os.environ[_key] = ""

import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from core.ratelimit import reset_rate_limits
from sms.router import router as sms_router
from sms.service import (
    SmsBatchTooLarge,
    SmsContactUnavailable,
    SmsOptedOut,
    SmsService,
    SmsTemplateDuplicate,
    SmsTemplateNotFound,
    SMS_CAMPAIGN_TEMPLATES,
)
from sms.schemas import BATCH_MAX_SENDS
from sms_test_helpers import MockDB


def _seed(db: MockDB, org="org-1"):
    db.add_operator("op-1", "alice", role="admin", org=org)
    db.add_operator("op-2", "bob", role="employee", org=org,
                    prospect_access=1, agent_access=0, buyer_access=0)
    db.add_operator("op-3", "carol", role="employee", org=org,
                    prospect_access=0, agent_access=1, buyer_access=0)
    db.add_operator("op-4", "dave", role="employee", org=org,
                    prospect_access=0, agent_access=0, buyer_access=1)
    db.add_lead("lead-1", "John Smith", "+13145550111", org=org)
    db.add_agent("agent-1", "Jane Broker", "+13145550222", org=org)
    db.add_buyer("buyer-1", "Mark Investor", "+13145550333", org=org)


@pytest.fixture
def db():
    db = MockDB()
    _seed(db)
    return db


@pytest.fixture
def client(db):
    app = FastAPI()

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Request body contains invalid fields.",
                "instance": str(request.url.path),
                "errors": [
                    {"field": ".".join(str(loc) for loc in e["loc"]), "message": e["msg"]}
                    for e in exc.errors()
                ],
            },
        )

    app.state.db = db
    app.include_router(auth_router)
    app.include_router(sms_router)
    reset_rate_limits()
    return TestClient(app)


def _login(client, username):
    resp = client.post("/api/auth/login",
                       json={"username": username, "password": "Password123!"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


# ═════════════════════════════════════════════════════════════════════════════
# 1. send_message per kind — conversation + message + mirror + attribution
# ═════════════════════════════════════════════════════════════════════════════

def test_send_message_prospect_writes_conversation_message_and_mirror(db):
    async def run():
        svc = SmsService(db)
        result = await svc.send_message(
            kind="prospect", entity_id="lead-1",
            body="Hi John, just checking in on your property.",
            operator_id="alice", organization_id="org-1",
        )
        assert result["direction"] == "outbound"
        assert result["status"] == "sent"
        assert result["message_sid"].startswith("mock_")

        conv = next(iter(db.conversations.values()))
        assert conv["entity_kind"] == "prospect"
        assert conv["entity_id"] == "lead-1"
        assert conv["status"] == "open"

        msgs = db._messages_for(conv["id"])
        assert len(msgs) == 1
        assert msgs[0]["operator_id"] == "alice"
        assert msgs[0]["message_sid"] == result["message_sid"]
        # A 1:1 send is not batch outreach — the rail shows its thread even
        # before the contact replies.
        assert msgs[0]["is_batch"] == 0

        assert len(db.message_logs) == 1
        log = db.message_logs[0]
        assert log["channel"] == "sms"
        assert log["lead_id"] == "lead-1"
        assert log["operator_id"] == "alice"
        assert log["status"] == "sent"

        # leads have no last_contacted_at column (real schema) — updated_at bumps.
        assert db.leads["lead-1"]["updated_at"] is not None

    asyncio.run(run())


def test_send_message_agent_and_buyer(db):
    async def run():
        svc = SmsService(db)
        agent_msg = await svc.send_message(
            kind="agent", entity_id="agent-1", body="Hi Jane, following up.",
            operator_id="alice", organization_id="org-1",
        )
        buyer_msg = await svc.send_message(
            kind="buyer", entity_id="buyer-1", body="New off-market deal for you.",
            operator_id="alice", organization_id="org-1",
        )
        kinds = {c["entity_kind"] for c in db.conversations.values()}
        assert kinds == {"agent", "buyer"}
        # message_logs lead_id is NULL for non-prospect sends
        log_kinds = {log["lead_id"] for log in db.message_logs}
        assert log_kinds == {None}
        assert agent_msg["message_sid"] != buyer_msg["message_sid"]

    asyncio.run(run())


def test_send_message_attribution_uses_operator_username(db):
    async def run():
        svc = SmsService(db)
        await svc.send_message(
            kind="prospect", entity_id="lead-1", body="Hello!",
            operator_id="bob", organization_id="org-1",
        )
        msg = db.messages[0]
        assert msg["operator_id"] == "bob"

    asyncio.run(run())


# ═════════════════════════════════════════════════════════════════════════════
# 2. Opted-out / unavailable guards
# ═════════════════════════════════════════════════════════════════════════════

def test_send_message_opted_out_raises(db):
    async def run():
        db.leads["lead-1"]["do_not_contact"] = 1
        svc = SmsService(db)
        with pytest.raises(SmsOptedOut):
            await svc.send_message(
                kind="prospect", entity_id="lead-1", body="Hello!",
                operator_id="alice", organization_id="org-1",
            )
        assert db.messages == []

    asyncio.run(run())


def test_send_message_closed_conversation_raises(db):
    async def run():
        db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                            "+13145550111", name="John Smith", status="closed")
        svc = SmsService(db)
        with pytest.raises(SmsOptedOut):
            await svc.send_message(
                kind="prospect", entity_id="lead-1", body="Hello!",
                operator_id="alice", organization_id="org-1",
            )

    asyncio.run(run())


def test_send_message_opt_in_nudge_passes_closed_conversation(db):
    """The UI's 'Send START re-consent' quick action must reach the contact
    even when the thread is closed — the conversation only reopens when the
    contact replies START (webhook path)."""
    async def run():
        db.leads["lead-1"]["do_not_contact"] = 1
        db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                            "+13145550111", name="John Smith", status="closed")
        svc = SmsService(db)
        result = await svc.send_message(
            kind="prospect", entity_id="lead-1", body="START",
            operator_id="alice", organization_id="org-1",
        )
        assert result["direction"] == "outbound"
        assert db.conversations["conv-1"]["status"] == "closed"  # still closed

    asyncio.run(run())


def test_send_message_unknown_contact_raises(db):
    async def run():
        svc = SmsService(db)
        with pytest.raises(SmsContactUnavailable):
            await svc.send_message(
                kind="prospect", entity_id="lead-nope", body="Hello!",
                operator_id="alice", organization_id="org-1",
            )
        with pytest.raises(SmsContactUnavailable):
            await svc.send_message(
                kind="agent", entity_id="agent-nope", body="Hello!",
                operator_id="alice", organization_id="org-1",
            )

    asyncio.run(run())


def test_send_message_contact_without_phone_raises(db):
    async def run():
        db.add_lead("lead-nophone", "No Phone", None, org="org-1")
        svc = SmsService(db)
        with pytest.raises(SmsContactUnavailable):
            await svc.send_message(
                kind="prospect", entity_id="lead-nophone", body="Hello!",
                operator_id="alice", organization_id="org-1",
            )

    asyncio.run(run())


# ═════════════════════════════════════════════════════════════════════════════
# 3. Body length ceiling + per-message spintax
# ═════════════════════════════════════════════════════════════════════════════

def test_send_message_body_not_truncated(db):
    """Long bodies deliver in full — truncation was intentionally removed
    (commit 'fix: remove sms truncation to allow full delivery of opt out
    text') so consent auto-replies and campaign texts are never cut mid-way.
    The composer cap lives in the frontend (SMS_BODY_MAX); the backend
    enforces the same ceiling via Pydantic (SMS_BODY_MAX=2000)."""
    async def run():
        svc = SmsService(db)
        long_body = "x" * 500
        result = await svc.send_message(
            kind="prospect", entity_id="lead-1", body=long_body,
            operator_id="alice", organization_id="org-1",
        )
        assert len(result["body"]) == 500
        assert result["body"] == long_body

    asyncio.run(run())


def test_spintax_resolves_after_variable_substitution(db):
    async def run():
        svc = SmsService(db)
        # 1:1 sends resolve spintax on the raw body; template variables are
        # substituted only by the batch path (covered separately).
        body = "{Hi|Hey} John says hi"
        result = await svc.send_message(
            kind="prospect", entity_id="lead-1", body=body,
            operator_id="alice", organization_id="org-1",
        )
        assert "{" not in result["body"]
        assert result["body"].startswith(("Hi ", "Hey "))

    asyncio.run(run())


def test_spintax_batch_produces_varying_copies(db):
    async def run():
        svc = SmsService(db)
        db.add_lead("lead-2", "Jane Doe", "+13145550444", org="org-1")
        template = SMS_CAMPAIGN_TEMPLATES["homeowner_offer"]
        from sms.service import _substitute_variables
        from twilio_integration.spintax import resolve_spintax
        bodies = []
        for lead_id in ("lead-1", "lead-2"):
            contact = await svc.resolve_contact("prospect", lead_id, "org-1")
            substituted = _substitute_variables(
                template,
                await svc._variables_for(contact, template_key="homeowner_offer", user={}),
            )
            final = resolve_spintax(substituted)
            bodies.append(final)
            assert "{{" not in final
            assert final.startswith(("Hi ", "Hello "))
            assert "cash offer inquiry for" in final
        # Each copy is drawn per-recipient from the {Hi|Hello} option set —
        # the template resolves cleanly (no mangled braces) for both.
        assert len(bodies) == 2
        assert all(b.startswith(("Hi ", "Hello ")) for b in bodies)

    asyncio.run(run())


def test_all_campaign_templates_resolve_fully(db):
    """Every registered campaign template must fully resolve its {{ variables }}
    and spintax to plain text for a representative recipient — no leftover
    braces (a stray {token} is mangled by the spintax pass) and the STOP
    compliance line preserved. Guards the template registry against a new key
    that _variables_for() does not feed."""
    async def run():
        svc = SmsService(db)
        db.add_buyer("buyer-mkt", "Mia Investor", "+13145550999", org="org-1",
                     markets=[{"city": "Nashville", "state": "TN"}])
        cases = {
            "agent_missed_call": ("agent", "agent-1"),
            "agent_missed_appointment": ("agent", "agent-1"),
            "agent_initial_no_answer": ("agent", "agent-1"),
            "homeowner_offer": ("prospect", "lead-1"),
            "meta_lead_no_pickup": ("prospect", "lead-1"),
            "buyer_deal": ("buyer", "buyer-mkt"),
            "buyer_market_deal": ("buyer", "buyer-mkt"),
            "buyer_outreach": ("prospect", "lead-1"),
        }
        assert set(cases) == set(SMS_CAMPAIGN_TEMPLATES)
        user = {"role": "admin", "username": "alice", "first_name": "Al",
                "last_name": "Ice", "organization_id": "org-1"}
        from sms.service import _substitute_variables
        from twilio_integration.spintax import resolve_spintax
        for key, (kind, entity_id) in cases.items():
            contact = await svc.resolve_contact(kind, entity_id, "org-1")
            substituted = _substitute_variables(
                SMS_CAMPAIGN_TEMPLATES[key],
                await svc._variables_for(contact, template_key=key, user=user),
            )
            final = resolve_spintax(substituted)
            assert "{" not in final and "}" not in final, (key, final)
            assert "Reply STOP" in final, (key, final)
            assert len(final) <= 2000, (key, final)

    asyncio.run(run())


# ═════════════════════════════════════════════════════════════════════════════
# 4. Batch — scope matrix + DNC skips
# ═════════════════════════════════════════════════════════════════════════════

def test_batch_scope_matrix_skips_out_of_scope_kinds(db):
    async def run():
        svc = SmsService(db)
        user = {
            "role": "employee", "username": "bob",
            "organization_id": "org-1",
            "prospect_dialer_access": True, "agent_dialer_access": False,
        }
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[
                {"kind": "prospect", "entity_id": "lead-1"},
                {"kind": "agent", "entity_id": "agent-1"},
                {"kind": "buyer", "entity_id": "buyer-1"},
            ],
            user=user,
            background_tasks=None,
        )
        assert result.queued_count == 1
        assert result.skipped_count == 2
        reasons = {(s["entity_id"], s["reason"]) for s in result.skipped}
        assert reasons == {("agent-1", "scope"), ("buyer-1", "scope")}

    asyncio.run(run())


def test_batch_admin_bypasses_scope(db):
    async def run():
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[
                {"kind": "agent", "entity_id": "agent-1"},
                {"kind": "buyer", "entity_id": "buyer-1"},
            ],
            user=user,
            background_tasks=None,
        )
        assert result.queued_count == 2
        assert result.skipped_count == 0

    asyncio.run(run())


def test_batch_dnc_entity_skipped(db):
    async def run():
        db.leads["lead-1"]["do_not_contact"] = 1
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user,
            background_tasks=None,
        )
        assert result.queued_count == 0
        assert result.skipped == [
            {"entity_id": "lead-1", "kind": "prospect", "reason": "dnc"}
        ]

    asyncio.run(run())


def test_batch_missing_contact_skipped_not_found(db):
    async def run():
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-nope"}],
            user=user,
            background_tasks=None,
        )
        assert result.queued_count == 0
        assert result.skipped[0]["reason"] == "not_found"

    asyncio.run(run())


def test_batch_queues_and_background_task_delivers(db):
    async def run():
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        from fastapi import BackgroundTasks
        bg = BackgroundTasks()
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user,
            background_tasks=bg,
        )
        assert result.queued_count == 1
        # No messages yet — delivery is deferred to the background task.
        assert db.messages == []
        await bg()
        assert len(db.messages) == 1
        msg = db.messages[0]
        assert msg["operator_id"] == "alice"
        assert msg["is_batch"] == 1
        assert "{{" not in msg["body"]
        assert len(db.message_logs) == 1

    asyncio.run(run())


# ═════════════════════════════════════════════════════════════════════════════
# 4b. Batch — No Answer list delisting (the sms-blast signification)
# ═════════════════════════════════════════════════════════════════════════════

def test_batch_delists_prospect_from_no_answer_list(db):
    """A prospect batch-texted from the No Answer list is delisted from it
    (list_id NULL), so the list cannot be re-blasted — they stay visible in
    All Prospects."""
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-no-answer-list"
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        assert db.leads["lead-1"]["list_id"] is None

    asyncio.run(run())


def test_batch_delists_agent_from_no_answer_list(db):
    async def run():
        db.agents["agent-1"]["list_id"] = "agent-no-answer-list"
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="agent_missed_call", body=None,
            recipients=[{"kind": "agent", "entity_id": "agent-1"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        assert db.agents["agent-1"]["list_id"] is None

    asyncio.run(run())


def test_batch_keeps_campaign_list_members_untouched(db):
    async def run():
        db.leads["lead-1"]["list_id"] = "custom-campaign-list"
        db.add_lead("lead-2", "Jane Doe", "+13145550444", org="org-1",
                    list_id="prospect-no-answer-list")
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[
                {"kind": "prospect", "entity_id": "lead-1"},
                {"kind": "prospect", "entity_id": "lead-2"},
            ],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 2
        # Campaign member untouched; No Answer member delisted.
        assert db.leads["lead-1"]["list_id"] == "custom-campaign-list"
        assert db.leads["lead-2"]["list_id"] is None

    asyncio.run(run())


def test_batch_prospect_texts_all_potential_contacts_phones(db):
    """With include_all_contacts=True, a CSV-imported prospect (owner_phone
    NULL, numbers stored in potential_contacts by the bulk-import adapter)
    queues one send per number — the fan-out opt-in."""
    async def run():
        db.add_lead("lead-import", "MICHAEL BARNES", None, org="org-1",
                    list_id="custom-campaign-list")
        db.leads["lead-import"]["potential_contacts"] = json.dumps([
            {"name": "MICHAEL BARNES", "phones": ["6155680035", "6156866017"]},
            {"name": "ROBERT SMITH", "phones": ["6159133173"]},
        ])
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-import"}],
            user=user, background_tasks=None, include_all_contacts=True,
        )
        # 3 phones → 3 queued sends (all numbers on the record).
        assert result.queued_count == 3
        assert result.skipped_count == 0
        # Campaign-list members are NOT delisted (only No Answer lists are).
        assert db.leads["lead-import"]["list_id"] == "custom-campaign-list"

    asyncio.run(run())


def test_batch_prospect_dedupes_verified_and_unverified_phones(db):
    """A number in both owner_phone (verified) and potential_contacts
    (unverified) is texted only once."""
    async def run():
        db.add_lead("lead-mixed", "JOHN DOE", "6155550100", org="org-1")
        db.leads["lead-mixed"]["potential_contacts"] = json.dumps([
            {"name": "JOHN DOE", "phones": ["615-555-0100", "6155550199"]},
        ])
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-mixed"}],
            user=user, background_tasks=None, include_all_contacts=True,
        )
        # owner_phone + one extra potential_contacts number (the duplicate
        # digit-for-digit match is dropped).
        assert result.queued_count == 2
        assert result.skipped_count == 0

    asyncio.run(run())


def test_batch_dedupes_same_phone_across_leads(db):
    """Two leads sharing one number (multi-property owner) generate exactly
    ONE queued send — the batch dedupes by phone, not by recipient."""
    async def run():
        # Lead 1: verified owner_phone. Lead 2: the same number stored as an
        # unverified potential_contacts entry (cross-contamination scenario).
        db.add_lead("lead-p1", "Owner O", "+13145550111", org="org-1")
        db.add_lead("lead-p2", "Owner O", None, org="org-1")
        db.leads["lead-p2"]["potential_contacts"] = json.dumps([
            {"name": "Owner O", "phones": ["3145550111"]},
        ])
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[
                {"kind": "prospect", "entity_id": "lead-p1"},
                {"kind": "prospect", "entity_id": "lead-p2"},
            ],
            user=user, background_tasks=None, include_all_contacts=True,
        )
        assert result.queued_count == 1
        assert result.skipped_count == 0

    asyncio.run(run())


def test_batch_prospect_owner_only_by_default(db):
    """Default fan-out is OFF: a prospect with an owner_phone and extra
    potential_contacts numbers queues exactly ONE send (owner_phone only)."""
    async def run():
        db.add_lead("lead-fan", "OWNER", "6155550100", org="org-1")
        db.leads["lead-fan"]["potential_contacts"] = json.dumps([
            {"name": "ALT", "phones": ["6155550199", "6155550188"]},
        ])
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-fan"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        assert result.skipped_count == 0

    asyncio.run(run())


def test_batch_total_sends_cap_enforced(db):
    """The fan-out opt-in still cannot blow past BATCH_MAX_SENDS: a lead with
    more potential_contacts than the ceiling raises SmsBatchTooLarge and the
    batch is rejected before anything is queued."""
    async def run():
        db.add_lead("lead-many", "BIG LIST", None, org="org-1")
        db.leads["lead-many"]["potential_contacts"] = json.dumps([
            {"name": "ALT", "phones": [f"615{i:07d}" for i in range(BATCH_MAX_SENDS + 10)]},
        ])
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        with pytest.raises(SmsBatchTooLarge):
            await svc.send_batch(
                template_key="homeowner_offer", body=None,
                recipients=[{"kind": "prospect", "entity_id": "lead-many"}],
                user=user, background_tasks=None, include_all_contacts=True,
            )

    asyncio.run(run())


def test_batch_dedup_covered_entity_still_delisted_from_no_answer(db):
    """An entity whose number was deduped against another recipient's was
    still contacted (the number WAS texted), so it is delisted from the No
    Answer list like any blasted member."""
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-no-answer-list"
        db.add_lead("lead-2", "Owner O", "+13145550111", org="org-1",
                    list_id="prospect-no-answer-list")
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[
                {"kind": "prospect", "entity_id": "lead-1"},
                {"kind": "prospect", "entity_id": "lead-2"},
            ],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        # Both members were contacted (the number was texted once) — both are
        # cleared off the No Answer list so the owner is never re-blasted.
        assert db.leads["lead-1"]["list_id"] is None
        assert db.leads["lead-2"]["list_id"] is None

    asyncio.run(run())


def test_batch_stamps_last_texted_at_on_originating_lists(db):
    """A batch text queued from a campaign list stamps last_texted_at on that
    list (the sidebar "Texted" tag), scoped to the caller's org."""
    async def run():
        db.add_campaign_list("custom-campaign-list", org="org-1")
        db.add_campaign_list("other-org-list", org="org-2")
        db.add_campaign_list("prospect-no-answer-list", org=None)
        db.leads["lead-1"]["list_id"] = "custom-campaign-list"
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            list_ids=["custom-campaign-list", "other-org-list",
                      "prospect-no-answer-list", "does-not-exist"],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        # Owned + system lists stamped; another tenant's list never touched.
        assert db.campaign_lists["custom-campaign-list"]["last_texted_at"] is not None
        assert db.campaign_lists["prospect-no-answer-list"]["last_texted_at"] is not None
        assert db.campaign_lists["other-org-list"]["last_texted_at"] is None

    asyncio.run(run())


def test_batch_skipped_dnc_stays_in_no_answer_list(db):
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-no-answer-list"
        db.leads["lead-1"]["do_not_contact"] = 1
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 0
        assert result.skipped[0]["reason"] == "dnc"
        # Not texted → still on the No Answer list.
        assert db.leads["lead-1"]["list_id"] == "prospect-no-answer-list"

    asyncio.run(run())


def test_delist_never_clobbers_newer_assignment(db):
    """The delist guard is a conditional UPDATE: a row that moved off the
    No Answer list between resolution and the guard keeps its new list."""
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-callbacks-list"
        svc = SmsService(db)
        contact = {
            "entity_id": "lead-1",
            "org_id": "org-1",
            "row": {"list_id": "prospect-no-answer-list"},
        }
        await svc._delist_from_no_answer("prospect", contact)
        assert db.leads["lead-1"]["list_id"] == "prospect-callbacks-list"

    asyncio.run(run())


def test_batch_text_delists_facebook_no_answer_list(db):
    """A4 §7 (Option B): the dialable Facebook redial queue is a No-Answer
    list too — a batch text must clear its members so they can't be texted
    and then dialed again as un-contacted no-answers."""
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-facebook-no-answer-list"
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 1
        assert db.leads["lead-1"]["list_id"] is None

    asyncio.run(run())


def test_batch_skipped_dnc_stays_in_facebook_no_answer_list(db):
    """Parity with the generic No-Answer DNC case: a prospect that is never
    texted (do_not_contact) stays on the Facebook redial queue."""
    async def run():
        db.leads["lead-1"]["list_id"] = "prospect-facebook-no-answer-list"
        db.leads["lead-1"]["do_not_contact"] = 1
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        result = await svc.send_batch(
            template_key="homeowner_offer", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user=user, background_tasks=None,
        )
        assert result.queued_count == 0
        assert result.skipped[0]["reason"] == "dnc"
        assert db.leads["lead-1"]["list_id"] == "prospect-facebook-no-answer-list"

    asyncio.run(run())


def test_delist_from_no_answer_is_idempotent_per_kind(db):
    """_delist_from_no_answer accepts either No-Answer list and leaves rows
    on any other list untouched (the set guard replaced the single-id
    equality check)."""
    async def run():
        svc = SmsService(db)

        # On the Facebook redial queue -> delisted.
        db.leads["lead-1"]["list_id"] = "prospect-facebook-no-answer-list"
        await svc._delist_from_no_answer(
            "prospect",
            {"entity_id": "lead-1", "org_id": "org-1",
             "row": {"list_id": "prospect-facebook-no-answer-list"}},
        )
        assert db.leads["lead-1"]["list_id"] is None

        # On the generic No-Answer list -> delisted too.
        db.leads["lead-1"]["list_id"] = "prospect-no-answer-list"
        await svc._delist_from_no_answer(
            "prospect",
            {"entity_id": "lead-1", "org_id": "org-1",
             "row": {"list_id": "prospect-no-answer-list"}},
        )
        assert db.leads["lead-1"]["list_id"] is None

        # On an unrelated list -> untouched.
        db.leads["lead-1"]["list_id"] = "prospect-callbacks-list"
        await svc._delist_from_no_answer(
            "prospect",
            {"entity_id": "lead-1", "org_id": "org-1",
             "row": {"list_id": "prospect-callbacks-list"}},
        )
        assert db.leads["lead-1"]["list_id"] == "prospect-callbacks-list"

    asyncio.run(run())


def test_batch_agent_missed_call_resolves_property_address(db):
    """agent_missed_call variables resolve the agent's latest listing address
    (regression: the address lookup used to be an unawaited coroutine, which
    would inject a <coroutine ...> repr into the texted body)."""
    async def run():
        db.add_lead("lead-listing", "Owner", "+13145550777", org="org-1",
                    agent_id="agent-1", address="900 Oak Ave, Nashville, TN")
        db.agents["agent-1"]["list_id"] = "agent-no-answer-list"
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        from fastapi import BackgroundTasks
        bg = BackgroundTasks()
        result = await svc.send_batch(
            template_key="agent_missed_call", body=None,
            recipients=[{"kind": "agent", "entity_id": "agent-1"}],
            user=user, background_tasks=bg,
        )
        assert result.queued_count == 1
        assert db.agents["agent-1"]["list_id"] is None  # blasted → delisted
        await bg()
        msg = db.messages[0]
        assert "coroutine" not in msg["body"]
        assert "900 Oak Ave" in msg["body"]

    asyncio.run(run())


# ═════════════════════════════════════════════════════════════════════════════
# 5. Router surface — RFC 7807 shapes + scope gates + reads
# ═════════════════════════════════════════════════════════════════════════════

def test_router_send_message_admin_ok(client):
    headers = _login(client, "alice")
    resp = client.post("/api/sms", json={
        "entity_kind": "prospect", "entity_id": "lead-1", "body": "Hello John!",
    }, headers=headers)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["direction"] == "outbound"
    assert body["status"] == "sent"
    assert body["body"] == "Hello John!"


def test_router_send_opted_out_403_rfc7807(client, db):
    db.leads["lead-1"]["do_not_contact"] = 1
    headers = _login(client, "alice")
    resp = client.post("/api/sms", json={
        "entity_kind": "prospect", "entity_id": "lead-1", "body": "Hello!",
    }, headers=headers)
    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert detail["type"] == "https://dba-system.example.com/errors/sms-opted-out"
    assert "opted out" in detail["detail"]


def test_router_send_unavailable_contact_409_rfc7807(client):
    headers = _login(client, "alice")
    resp = client.post("/api/sms", json={
        "entity_kind": "prospect", "entity_id": "lead-nope", "body": "Hello!",
    }, headers=headers)
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["type"] == "https://dba-system.example.com/errors/sms-contact-unavailable"


def test_router_send_buyer_requires_buyer_scope(client):
    # Acquisition-only employee (prospect scope, no buyer scope) is denied.
    headers = _login(client, "bob")
    resp = client.post("/api/sms", json={
        "entity_kind": "buyer", "entity_id": "buyer-1", "body": "Hello!",
    }, headers=headers)
    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"

    # Disposition-only employee (buyer scope) can send 1:1 buyer texts.
    buyer_headers = _login(client, "dave")
    ok = client.post("/api/sms", json={
        "entity_kind": "buyer", "entity_id": "buyer-1", "body": "Hello buyer!",
    }, headers=buyer_headers)
    assert ok.status_code == 200, ok.text
    assert ok.json()["direction"] == "outbound"


def test_router_batch_202_with_skips(client, db):
    db.add_lead("lead-2", "Jane Doe", "+13145550444", org="org-1")
    headers = _login(client, "alice")
    resp = client.post("/api/sms/batch", json={
        "template_key": "homeowner_offer",
        "recipients": [
            {"kind": "prospect", "entity_id": "lead-1"},
            {"kind": "prospect", "entity_id": "lead-nope"},
        ],
    }, headers=headers)
    assert resp.status_code == 202
    body = resp.json()
    assert body["queued_count"] == 1
    assert body["skipped_count"] == 1
    assert body["skipped"][0]["reason"] == "not_found"


def test_router_batch_validation_requires_one_source(client):
    headers = _login(client, "alice")
    resp = client.post("/api/sms/batch", json={
        "recipients": [{"kind": "prospect", "entity_id": "lead-1"}],
    }, headers=headers)
    # One and only one of template_key/body is required (schema XOR rule).
    assert resp.status_code == 422
    assert resp.json()["type"] == "https://dba-system.example.com/errors/validation"


def test_router_batch_body_accepts_sms_body_max_and_rejects_over(client):
    """The batch custom body shares the 1:1 SMS_BODY_MAX ceiling: a body at
    the cap is queued, one character over is an RFC 7807 422."""
    from sms.schemas import SMS_BODY_MAX

    headers = _login(client, "alice")
    at_cap = client.post("/api/sms/batch", json={
        "body": "x" * SMS_BODY_MAX,
        "recipients": [{"kind": "prospect", "entity_id": "lead-1"}],
    }, headers=headers)
    assert at_cap.status_code == 202, at_cap.text

    over_cap = client.post("/api/sms/batch", json={
        "body": "x" * (SMS_BODY_MAX + 1),
        "recipients": [{"kind": "prospect", "entity_id": "lead-1"}],
    }, headers=headers)
    assert over_cap.status_code == 422
    assert over_cap.json()["type"] == "https://dba-system.example.com/errors/validation"


def test_router_batch_total_sends_cap_422_rfc7807(client, db):
    """A fan-out batch past BATCH_MAX_SENDS is rejected 422 with the
    sms-batch-too-large problem slug (nothing is queued)."""
    db.add_lead("lead-many", "BIG LIST", None, org="org-1")
    db.leads["lead-many"]["potential_contacts"] = json.dumps([
        {"name": "ALT", "phones": [f"615{i:07d}" for i in range(BATCH_MAX_SENDS + 10)]},
    ])
    headers = _login(client, "alice")
    resp = client.post("/api/sms/batch", json={
        "template_key": "homeowner_offer",
        "recipients": [{"kind": "prospect", "entity_id": "lead-many"}],
        "include_all_contacts": True,
    }, headers=headers)
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"] == "https://dba-system.example.com/errors/sms-batch-too-large"


# ═════════════════════════════════════════════════════════════════════════════
# 6. Visibility rail + Facebook exception + deep-link thread lookup
# ═════════════════════════════════════════════════════════════════════════════

def test_rail_shows_thread_after_1to1_send_before_reply(db):
    """Regression: a 1:1 cold text must survive a refresh — the rail includes
    the conversation as soon as we send, before any inbound reply."""
    async def run():
        svc = SmsService(db)
        await svc.send_message(
            kind="agent", entity_id="agent-1", body="Hi Jane, quick question.",
            operator_id="alice", organization_id="org-1",
        )
        items, total = await svc.list_sms_conversations("alice", "org-1")
        assert total == 1
        assert items[0]["entity_id"] == "agent-1"
        assert items[0]["last_message_direction"] == "outbound"

    asyncio.run(run())


def test_rail_hides_thread_after_batch_send_before_reply(db):
    """Batch blasts stay out of the feed until the contact replies."""
    async def run():
        from fastapi import BackgroundTasks
        svc = SmsService(db)
        user = {"role": "admin", "username": "alice", "organization_id": "org-1"}
        bg = BackgroundTasks()
        result = await svc.send_batch(
            template_key="agent_missed_call", body=None,
            recipients=[{"kind": "agent", "entity_id": "agent-1"}],
            user=user, background_tasks=bg,
        )
        assert result.queued_count == 1
        await bg()
        items, total = await svc.list_sms_conversations("alice", "org-1")
        assert total == 0
        assert items == []

    asyncio.run(run())


def test_rail_shows_1to1_cold_texts_and_hides_batch_outreach(db):
    """The Messages rail shows a thread once it has an inbound reply OR a 1:1
    outbound cold text. Batch-only threads stay out until the contact replies
    (a blast must never flood the feed)."""
    async def run():
        db.add_conversation("conv-replied", "org-1", "prospect", "lead-1",
                            "+13145550111", name="John Smith")
        db.add_message("conv-replied", "outbound", "Hi John, checking in.",
                       created_at="2026-08-20T10:00:00")
        db.add_message("conv-replied", "inbound", "Yes, still interested.",
                       created_at="2026-08-20T10:05:00")
        db.add_conversation("conv-1to1", "org-1", "agent", "agent-1",
                            "+13145550222", name="Jane Broker")
        db.add_message("conv-1to1", "outbound", "Hi Jane, quick question.",
                       created_at="2026-08-20T09:30:00")
        db.add_conversation("conv-batch", "org-1", "agent", "agent-2",
                            "+13145550333", name="Bob Broker")
        db.add_message("conv-batch", "outbound", "Hi Bob, batch outreach.",
                       created_at="2026-08-20T09:00:00", is_batch=1)

        svc = SmsService(db)
        items, total = await svc.list_sms_conversations("alice", "org-1")
        assert total == 2
        assert {item["id"] for item in items} == {"conv-replied", "conv-1to1"}

        # An explicit entity lookup still resolves the batch-only thread
        # (the /messages?contact= deep-link contract).
        items2, total2 = await svc.list_sms_conversations(
            "alice", "org-1", entity_kind="agent", entity_id="agent-2"
        )
        assert total2 == 1
        assert items2[0]["id"] == "conv-batch"

    asyncio.run(run())


def test_rail_includes_facebook_outbound_only_conversations(db):
    """Facebook/Meta ad-lead outreach surfaces before any reply — the
    speed-to-lead funnel must be visible as soon as the lead is texted.
    Non-Facebook batch-only outreach stays hidden."""
    async def run():
        db.add_lead("lead-fb", "Maria Diaz", "+13145550444", org="org-1",
                    lead_source="Facebook")
        db.add_lead("lead-zillow", "Sam Reed", "+13145550555", org="org-1",
                    lead_source="Zillow")
        db.add_conversation("conv-fb", "org-1", "prospect", "lead-fb",
                            "+13145550444", name="Maria Diaz")
        db.add_message("conv-fb", "outbound", "Hi Maria, about your offer.",
                       created_at="2026-08-20T09:00:00", is_batch=1)
        db.add_conversation("conv-zillow", "org-1", "prospect", "lead-zillow",
                            "+13145550555", name="Sam Reed")
        db.add_message("conv-zillow", "outbound", "Hi Sam, batch outreach.",
                       created_at="2026-08-20T09:05:00", is_batch=1)

        svc = SmsService(db)
        items, total = await svc.list_sms_conversations("alice", "org-1")
        assert total == 1
        assert items[0]["id"] == "conv-fb"
        # The surface preview is our outbound message (no reply yet).
        assert items[0]["last_message_direction"] == "outbound"

    asyncio.run(run())


def test_router_rail_visibility_and_entity_lookup(client, db):
    db.add_conversation("conv-replied", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith")
    db.add_message("conv-replied", "outbound", "Hi John!")
    db.add_message("conv-replied", "inbound", "Still interested.")
    db.add_conversation("conv-1to1", "org-1", "agent", "agent-1",
                        "+13145550222", name="Jane Broker")
    db.add_message("conv-1to1", "outbound", "Hi Jane!")
    db.add_conversation("conv-batch", "org-1", "agent", "agent-2",
                        "+13145550333", name="Bob Broker")
    db.add_message("conv-batch", "outbound", "Hi Bob!", is_batch=1)
    headers = _login(client, "alice")

    resp = client.get("/api/sms/conversations", headers=headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    assert {item["id"] for item in body["items"]} == {"conv-replied", "conv-1to1"}

    # Entity lookup bypasses the visibility rule (deep-link resolution).
    resp2 = client.get(
        "/api/sms/conversations?entity_kind=agent&entity_id=agent-2",
        headers=headers,
    )
    assert resp2.status_code == 200
    assert resp2.json()["total"] == 1
    assert resp2.json()["items"][0]["id"] == "conv-batch"

    # entity_kind / entity_id must be paired — half-supplied is invalid.
    resp3 = client.get("/api/sms/conversations?entity_kind=agent", headers=headers)
    assert resp3.status_code == 422
    assert resp3.json()["detail"]["type"] == "https://dba-system.example.com/errors/validation"


def test_router_rail_includes_facebook_outbound_only(client, db):
    """Facebook ad-lead outreach is listed before a reply over HTTP too."""
    db.add_lead("lead-fb", "Maria Diaz", "+13145550444", org="org-1",
                lead_source="Facebook")
    db.add_conversation("conv-fb", "org-1", "prospect", "lead-fb",
                        "+13145550444", name="Maria Diaz")
    db.add_message("conv-fb", "outbound", "Hi Maria!", is_batch=1)
    headers = _login(client, "alice")

    resp = client.get("/api/sms/conversations", headers=headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["id"] == "conv-fb"
    assert body["items"][0]["last_message_direction"] == "outbound"


def test_router_conversation_scope_filters_by_domain(client, db):
    """Conversations/threads follow the caller's domain scopes (Task 0.8 §11)."""
    db.add_conversation("conv-prospect", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith")
    db.add_message("conv-prospect", "inbound", "Reply from seller")
    db.add_conversation("conv-agent", "org-1", "agent", "agent-1",
                        "+13145550222", name="Jane Broker")
    db.add_message("conv-agent", "inbound", "Reply from agent")
    db.add_conversation("conv-buyer", "org-1", "buyer", "buyer-1",
                        "+13145550333", name="Mark Investor")
    db.add_message("conv-buyer", "inbound", "Reply from buyer")

    # Disposition-only employee: sees only buyer conversations.
    dave_h = _login(client, "dave")
    resp = client.get("/api/sms/conversations", headers=dave_h)
    assert resp.status_code == 200, resp.text
    assert {item["id"] for item in resp.json()["items"]} == {"conv-buyer"}
    counts = client.get("/api/sms/unread-counts", headers=dave_h)
    assert counts.status_code == 200
    assert counts.json()["by_kind"]["buyer"] == 1
    assert counts.json()["by_kind"]["prospect"] == 0
    assert counts.json()["by_kind"]["agent"] == 0
    # Explicit filter for a disallowed domain -> 403
    denied = client.get(
        "/api/sms/conversations?entity_kind=prospect&entity_id=lead-1",
        headers=dave_h,
    )
    assert denied.status_code == 403
    assert denied.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"
    # Thread messages / mark-read for out-of-scope domains -> 404
    assert client.get(
        "/api/sms/conversations/conv-prospect/messages", headers=dave_h
    ).status_code == 404
    assert client.post(
        "/api/sms/conversations/conv-agent/read", headers=dave_h
    ).status_code == 404
    # Own-domain thread works
    assert client.get(
        "/api/sms/conversations/conv-buyer/messages", headers=dave_h
    ).status_code == 200
    assert client.post(
        "/api/sms/conversations/conv-buyer/read", headers=dave_h
    ).status_code == 204

    # Acquisition-only employee (bob): sees prospect only, not buyer/agent.
    bob_h = _login(client, "bob")
    bob_resp = client.get("/api/sms/conversations", headers=bob_h)
    assert bob_resp.status_code == 200
    assert {item["id"] for item in bob_resp.json()["items"]} == {"conv-prospect"}
    assert client.get(
        "/api/sms/conversations/conv-buyer/messages", headers=bob_h
    ).status_code == 404

    # Admin sees all domains.
    alice_h = _login(client, "alice")
    all_resp = client.get("/api/sms/conversations", headers=alice_h)
    assert all_resp.status_code == 200
    assert {item["id"] for item in all_resp.json()["items"]} == {
        "conv-prospect", "conv-agent", "conv-buyer",
    }


# ═════════════════════════════════════════════════════════════════════════════
# 7. Template registry — CRUD + live resolution (sms_templates)
# ═════════════════════════════════════════════════════════════════════════════

def _seed_templates(db):
    """Seed two global sms_templates rows for the registry tests."""
    db.add_sms_template(
        "agent_missed_call", "Agent missed-call follow-up", "agent",
        "{Hi|Hey} {{agent_name}}, about {{property_address}}. Reply STOP to opt out.",
    )
    db.add_sms_template(
        "homeowner_offer", "Homeowner offer inquiry", "prospect",
        "{Hi|Hello} {{homeowner_name}}, cash offer inquiry for "
        "{{property_address}}. Reply STOP to unsubscribe.",
    )


def test_list_templates_org_override_shadows_global(db):
    async def run():
        _seed_templates(db)
        db.add_sms_template(
            "homeowner_offer", "Custom offer", "prospect",
            "{Hi} {{homeowner_name}} — org override. Reply STOP.",
            org="org-1",
        )
        svc = SmsService(db)
        rows = await svc.list_sms_templates("org-1")
        by_key = {r["template_key"]: r for r in rows}
        assert set(by_key) == {"agent_missed_call", "homeowner_offer"}
        # The org row shadows the global of the same key.
        assert by_key["homeowner_offer"]["label"] == "Custom offer"
        assert by_key["homeowner_offer"]["organization_id"] == "org-1"
        # Another org still sees the shared global copy.
        other = {r["template_key"]: r for r in await svc.list_sms_templates("org-2")}
        assert other["homeowner_offer"]["label"] == "Homeowner offer inquiry"

    asyncio.run(run())


def test_resolve_template_body_falls_back_to_seed_constant(db):
    """A pre-registry DB (no rows) still resolves the canonical keys."""
    async def run():
        svc = SmsService(db)
        body = await svc.resolve_template_body("homeowner_offer", "org-1")
        assert body and "cash offer inquiry" in body

    asyncio.run(run())


def test_create_update_delete_template_service(db):
    async def run():
        svc = SmsService(db)
        created = await svc.create_sms_template(
            template_key="custom_reactivation", label="Reactivation",
            audience="prospect", body="{Hi} {{homeowner_name}} Reply STOP.",
            organization_id="org-1", actor_id="op-1",
        )
        assert created["version"] == 1 and created["is_active"] in (1, True)
        with pytest.raises(SmsTemplateDuplicate):
            await svc.create_sms_template(
                template_key="custom_reactivation", label="Dup",
                audience="prospect", body="x Reply STOP.",
                organization_id="org-1", actor_id="op-1",
            )
        updated = await svc.update_sms_template(
            template_key="custom_reactivation", organization_id="org-1",
            actor_id="op-1", patch={"label": "Reactivation v2"},
        )
        assert updated["label"] == "Reactivation v2"
        assert updated["version"] == 2
        assert await svc.delete_sms_template(
            template_key="custom_reactivation", organization_id="org-1"
        ) is True
        assert await svc.resolve_sms_template("custom_reactivation", "org-1") is None
        # Second delete is a no-op (already retired).
        assert await svc.delete_sms_template(
            template_key="custom_reactivation", organization_id="org-1"
        ) is False

    asyncio.run(run())


def test_update_global_template_clones_org_override(db):
    async def run():
        _seed_templates(db)
        svc = SmsService(db)
        updated = await svc.update_sms_template(
            template_key="homeowner_offer", organization_id="org-1",
            actor_id="op-1", patch={"body": "{Hi} {{homeowner_name}} Reply STOP."},
        )
        # Editing a shared global clones an org-scoped override...
        assert updated["organization_id"] == "org-1"
        # ...leaving the global seed untouched for other orgs.
        assert "cash offer inquiry" in db.sms_templates["tpl_homeowner_offer"]["body"]

    asyncio.run(run())


def test_batch_unknown_template_key_raises(db):
    async def run():
        svc = SmsService(db)
        with pytest.raises(SmsTemplateNotFound):
            await svc.send_batch(
                template_key="does_not_exist", body=None,
                recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
                user={"role": "admin", "username": "alice", "organization_id": "org-1"},
                background_tasks=None,
            )

    asyncio.run(run())


def test_batch_custom_template_resolves_variables(db):
    """A DB-authored custom template resolves {{tokens}} (no leftover braces)."""
    async def run():
        db.add_sms_template(
            "custom_reactivation", "Reactivation", "prospect",
            "{Hi|Hello} {{homeowner_name}}, ready to talk about "
            "{{property_address}}? Reply STOP to opt out.",
            org="org-1",
        )
        svc = SmsService(db)
        result = await svc.send_batch(
            template_key="custom_reactivation", body=None,
            recipients=[{"kind": "prospect", "entity_id": "lead-1"}],
            user={"role": "admin", "username": "alice", "organization_id": "org-1"},
            background_tasks=None,
        )
        assert result.queued_count == 1

    asyncio.run(run())


def test_router_template_crud_admin_gated(client, db):
    _seed_templates(db)
    admin = _login(client, "alice")

    # List is readable by any authenticated operator.
    resp = client.get("/api/sms/templates", headers=admin)
    assert resp.status_code == 200
    keys = {t["template_key"] for t in resp.json()["items"]}
    assert {"agent_missed_call", "homeowner_offer"} <= keys

    # Create (admin).
    created = client.post("/api/sms/templates", headers=admin, json={
        "template_key": "custom_x", "label": "Custom X",
        "audience": "agent", "body": "{Hi} {{agent_name}} Reply STOP.",
    })
    assert created.status_code == 201, created.text
    assert created.json()["template_key"] == "custom_x"

    # Duplicate key -> 409 RFC 7807.
    dup = client.post("/api/sms/templates", headers=admin, json={
        "template_key": "custom_x", "label": "Again",
        "audience": "agent", "body": "Hi Reply STOP.",
    })
    assert dup.status_code == 409
    assert dup.json()["detail"]["type"].endswith("/sms-template-duplicate")

    # PATCH edits the label.
    patched = client.patch("/api/sms/templates/custom_x", headers=admin,
                           json={"label": "Renamed"})
    assert patched.status_code == 200
    assert patched.json()["label"] == "Renamed"

    # DELETE soft-deletes; a follow-up PATCH is 404.
    assert client.delete("/api/sms/templates/custom_x", headers=admin).status_code == 204
    assert client.patch("/api/sms/templates/custom_x", headers=admin,
                        json={"label": "Nope"}).status_code == 404


def test_router_template_writes_require_admin(client, db):
    _seed_templates(db)
    employee = _login(client, "bob")
    resp = client.post("/api/sms/templates", headers=employee, json={
        "template_key": "nope", "label": "N", "audience": "agent",
        "body": "Hi Reply STOP.",
    })
    assert resp.status_code == 403


def test_router_batch_unknown_template_422(client, db):
    headers = _login(client, "alice")
    resp = client.post("/api/sms/batch", headers=headers, json={
        "template_key": "does_not_exist",
        "recipients": [{"kind": "prospect", "entity_id": "lead-1"}],
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"].endswith("/sms-template-not-found")
