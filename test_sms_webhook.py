"""
backend/test_sms_webhook.py

Tests for the SMS inbound webhook (POST /api/twilio/webhooks/sms — the route
REGISTERED in the Twilio Messaging Service) and the status callback
(POST /api/twilio/webhooks/sms-status):

  1. A fresh inbound SMS creates the conversation + message and emits
     sms.received (bell parity with call.missed).
  2. STOP / STOPALL / UNSUBSCRIBE / CANCEL / END / QUIT -> do_not_contact=1
     on the resolved lead/agent/buyer, conversation closed + opted_out_at,
     opt-out confirmation sent best-effort, sms.opt_out emitted.
  3. START / YES / UNSTOP -> do_not_contact cleared, conversation reopened,
     resubscribe confirmation.
  4. HELP -> HELP auto-reply, DNC unchanged.
  5. Exact-match only: "STOP please" is NORMAL inbound, not an opt-out.
  6. Unknown sender -> entity_kind=unknown conversation under DEFAULT_ORG_ID.
  7. Duplicate MessageSid replay -> a single message row (replay guard).
  8. Status callback: failed/undelivered -> status=failed + sms.failed to the
     outbound operator; delivered -> delivered.

All requests are signed with a dummy TWILIO_AUTH_TOKEN (verify_twilio_signature
requires it); Twilio account SID stays blank so sends remain in mock mode.
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from twilio.request_validator import RequestValidator

from auth.router import router as auth_router
from core.ratelimit import reset_rate_limits
from twilio_integration.router import router as twilio_router
from twilio_integration.service import get_twilio_service
from sms_test_helpers import MockDB, _now


class FakeNotificationService:
    """Records emits instead of writing rows; keeps the best-effort contract."""

    emits: list[dict] = []

    def __init__(self, db):
        self.db = db

    async def emit(self, **kwargs):
        FakeNotificationService.emits.append(kwargs)
        return 1


@pytest.fixture
def client(db, monkeypatch):
    # Signature verification requires an auth token; the account SID stays
    # blank so send_sms_async remains in mock mode. Set per-test so the full
    # suite's env blanking (test_twilio_mock imports last) cannot affect us.
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", "test-twilio-auth-token")
    monkeypatch.setenv("TWILIO_ACCOUNT_SID", "")
    monkeypatch.setenv("TWILIO_MESSAGING_SERVICE_SID", "")

    app = FastAPI()
    app.state.db = db
    app.include_router(auth_router)
    app.include_router(twilio_router)
    reset_rate_limits()

    # Intercept notifications + record auto-reply sends.
    import notifications.service as notifications_module
    monkeypatch.setattr(notifications_module, "NotificationService", FakeNotificationService)
    FakeNotificationService.emits = []

    sent: list[tuple[str, str]] = []
    twilio = get_twilio_service()

    async def fake_send_sms(to: str, body: str) -> str:
        sent.append((to, body))
        return f"mock_{len(sent)}"

    monkeypatch.setattr(twilio, "send_sms_async", fake_send_sms)
    client = TestClient(app)
    client._sent_sms = sent
    return client


@pytest.fixture
def db():
    db = MockDB()
    db.add_lead("lead-1", "John Smith", "+13145550111",
                address="123 Main St, Nashville, TN 37201", org="org-1")
    db.add_agent("agent-1", "Jane Broker", "+13145550222", org="org-1")
    db.add_buyer("buyer-1", "Mark Investor", "+13145550333", org="org-1")
    return db


def _post_sms(client, from_number, body, sid="SM-inbound-1"):
    """POST a signed Twilio SMS webhook payload."""
    url = "http://testserver/api/twilio/webhooks/sms"
    params = {"From": from_number, "Body": body, "MessageSid": sid}
    signature = RequestValidator(os.environ["TWILIO_AUTH_TOKEN"]).compute_signature(url, params)
    return client.post(
        "/api/twilio/webhooks/sms",
        data=params,
        headers={"X-Twilio-Signature": signature},
    )


def _post_status(client, sid, status):
    """POST a signed Twilio status-callback payload."""
    url = "http://testserver/api/twilio/webhooks/sms-status"
    params = {"MessageSid": sid, "MessageStatus": status}
    signature = RequestValidator(os.environ["TWILIO_AUTH_TOKEN"]).compute_signature(url, params)
    return client.post(
        "/api/twilio/webhooks/sms-status",
        data=params,
        headers={"X-Twilio-Signature": signature},
    )


def _png_bytes(size=(64, 64)) -> bytes:
    import io as _io
    from PIL import Image

    buf = _io.BytesIO()
    Image.new("RGB", size, (10, 20, 30)).save(buf, format="PNG")
    return buf.getvalue()


def _media_url(message_sid: str, media_sid: str) -> str:
    return (
        f"https://api.twilio.com/2010-04-01/Accounts/ACtest"
        f"/Messages/{message_sid}/Media/{media_sid}"
    )


def _post_mms(client, from_number, body, media_url, content_type, sid="SM-mms-1"):
    """POST a signed Twilio MMS webhook payload (one attachment)."""
    url = "http://testserver/api/twilio/webhooks/sms"
    params = {
        "From": from_number,
        "Body": body,
        "MessageSid": sid,
        "NumMedia": "1",
        "MediaUrl0": media_url,
        "MediaContentType0": content_type,
    }
    signature = RequestValidator(os.environ["TWILIO_AUTH_TOKEN"]).compute_signature(url, params)
    return client.post(
        "/api/twilio/webhooks/sms",
        data=params,
        headers={"X-Twilio-Signature": signature},
    )


def _conv_for(db, kind, entity_id):
    return next(
        c for c in db.conversations.values()
        if c["entity_kind"] == kind and c["entity_id"] == entity_id
    )


# ═════════════════════════════════════════════════════════════════════════════
# 1. Fresh inbound -> conversation + message + sms.received
# ═════════════════════════════════════════════════════════════════════════════

def test_inbound_creates_conversation_and_emits_received(client, db):
    resp = _post_sms(client, "+13145550111", "Hi, is this still available?")
    assert resp.status_code == 200
    assert resp.text == "<Response></Response>"

    conv = _conv_for(db, "prospect", "lead-1")
    assert conv["status"] == "open"
    msgs = db._messages_for(conv["id"])
    assert len(msgs) == 1
    assert msgs[0]["direction"] == "inbound"
    assert msgs[0]["body"] == "Hi, is this still available?"

    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.received"]
    assert len(emits) == 1
    assert emits[0]["entity_id"] == "SM-inbound-1"
    assert emits[0]["link"] == f"/messages?conversation={conv['id']}"
    assert "John Smith" in emits[0]["title"]


# ═════════════════════════════════════════════════════════════════════════════
# 2. Opt-out keywords
# ═════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("keyword", ["STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT"])
def test_opt_out_keywords_close_lead_and_send_confirmation(client, db, keyword):
    resp = _post_sms(client, "+13145550111", keyword)
    assert resp.status_code == 200

    assert db.leads["lead-1"]["do_not_contact"] == 1
    conv = _conv_for(db, "prospect", "lead-1")
    assert conv["status"] == "closed"
    assert conv["opted_out_at"] is not None

    # Best-effort confirmation was sent to the sender.
    assert len(client._sent_sms) == 1
    to, body = client._sent_sms[0]
    assert to == "+13145550111"
    assert "unsubscribed" in body

    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.opt_out"]
    assert len(emits) == 1


def test_opt_out_agent_and_buyer(client, db):
    _post_sms(client, "+13145550222", "STOP", sid="SM-opt-agent")
    _post_sms(client, "+13145550333", "QUIT", sid="SM-opt-buyer")
    assert db.agents["agent-1"]["do_not_contact"] == 1
    assert db.buyers["buyer-1"]["do_not_contact"] == 1
    assert _conv_for(db, "agent", "agent-1")["status"] == "closed"
    assert _conv_for(db, "buyer", "buyer-1")["status"] == "closed"


# ═════════════════════════════════════════════════════════════════════════════
# 3. Opt-in keywords
# ═════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("keyword", ["START", "YES", "UNSTOP"])
def test_opt_in_keywords_reopen_conversation(client, db, keyword):
    # Pre-close the conversation and set DNC, then verify the keyword flips it.
    db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith", status="closed")
    db.leads["lead-1"]["do_not_contact"] = 1

    resp = _post_sms(client, "+13145550111", keyword)
    assert resp.status_code == 200
    assert db.leads["lead-1"]["do_not_contact"] == 0
    assert db.conversations["conv-1"]["status"] == "open"
    assert db.conversations["conv-1"]["opted_in_at"] is not None
    assert len(client._sent_sms) == 1
    assert "resubscribed" in client._sent_sms[0][1]


# ═════════════════════════════════════════════════════════════════════════════
# 4. HELP
# ═════════════════════════════════════════════════════════════════════════════

def test_help_sends_help_reply_and_does_not_flip_dnc(client, db):
    db.leads["lead-1"]["do_not_contact"] = 1  # pre-existing opt-out
    resp = _post_sms(client, "+13145550111", "HELP")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["do_not_contact"] == 1  # unchanged
    assert len(client._sent_sms) == 1
    assert "support@drivenbyassets.com" in client._sent_sms[0][1]


# ═════════════════════════════════════════════════════════════════════════════
# 5. Exact-match only
# ═════════════════════════════════════════════════════════════════════════════

def test_non_exact_keyword_is_normal_inbound(client, db):
    resp = _post_sms(client, "+13145550111", "please STOP texting me")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["do_not_contact"] == 0
    conv = _conv_for(db, "prospect", "lead-1")
    assert conv["status"] == "open"
    # No auto-reply was sent.
    assert client._sent_sms == []
    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.received"]
    assert len(emits) == 1


# ═════════════════════════════════════════════════════════════════════════════
# 5b. Texted-back interrupt — an inbound reply pulls an agent off the
#     No-Answer queue onto the dedicated Texted Back list.
# ═════════════════════════════════════════════════════════════════════════════

def test_inbound_reply_moves_agent_off_no_answer_to_texted_back(client, db):
    db.agents["agent-1"]["list_id"] = "agent-no-answer-list"
    resp = _post_sms(client, "+13145550222", "Yes, please call me")
    assert resp.status_code == 200
    assert db.agents["agent-1"]["list_id"] == "agent-texted-back-list"


def test_opt_in_reply_moves_agent_off_no_answer_to_texted_back(client, db):
    db.agents["agent-1"]["list_id"] = "agent-no-answer-list"
    resp = _post_sms(client, "+13145550222", "START", sid="SM-start-na")
    assert resp.status_code == 200
    assert db.agents["agent-1"]["list_id"] == "agent-texted-back-list"


def test_stop_leaves_agent_on_no_answer_list(client, db):
    # STOP is handled by consent logic (DNC blocks further contact) and must
    # NOT relocate the agent — the user asked to leave STOP where it is.
    db.agents["agent-1"]["list_id"] = "agent-no-answer-list"
    resp = _post_sms(client, "+13145550222", "STOP", sid="SM-stop-na")
    assert resp.status_code == 200
    assert db.agents["agent-1"]["list_id"] == "agent-no-answer-list"


def test_inbound_reply_moves_prospect_off_no_answer_to_texted_back(client, db):
    db.leads["lead-1"]["list_id"] = "prospect-no-answer-list"
    resp = _post_sms(client, "+13145550111", "Yes, call me")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["list_id"] == "prospect-texted-back-list"


def test_inbound_reply_moves_buyer_lead_from_source_list_to_texted_back(client, db):
    # Buyer leads are the point of the prospect Texted Back queue: an engaged
    # buyer leaves the sourced/buyer list even though it is not a No-Answer
    # queue, so a caller can work the reply deliberately.
    db.leads["lead-1"]["list_id"] = "buyer-list-1"
    db.leads["lead-1"]["buyer_intent"] = 1
    resp = _post_sms(client, "+13145550111", "Interested, send details")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["list_id"] == "prospect-texted-back-list"
    assert db.leads["lead-1"]["buyer_intent"] == 1


def test_inbound_reply_moves_delisted_prospect_to_texted_back(client, db):
    # Batch texting the No-Answer list delists members (list_id = NULL). A
    # reply after that still needs a work queue; the prospect path is not
    # guarded on the current list.
    db.leads["lead-1"]["list_id"] = None
    resp = _post_sms(client, "+13145550111", "Who is this?")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["list_id"] == "prospect-texted-back-list"


def test_stop_leaves_prospect_on_source_list(client, db):
    db.leads["lead-1"]["list_id"] = "buyer-list-1"
    resp = _post_sms(client, "+13145550111", "STOP")
    assert resp.status_code == 200
    assert db.leads["lead-1"]["list_id"] == "buyer-list-1"


# ═════════════════════════════════════════════════════════════════════════════
# 6. Unknown sender
# ═════════════════════════════════════════════════════════════════════════════

def test_unknown_sender_creates_unknown_conversation_in_resolved_org(client, db):
    resp = _post_sms(client, "+19998887777", "Who is this?")
    assert resp.status_code == 200
    conv = next(c for c in db.conversations.values() if c["entity_kind"] == "unknown")
    # Phase 2E safety: unknown senders are never defaulted to an arbitrary org;
    # this fixture has one approved org (org-1), so organization resolution is
    # unambiguous and the unknown thread belongs to that resolved org.
    assert conv["organization_id"] == "org-1"
    assert conv["entity_id"] is None
    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.received"]
    assert len(emits) == 1


# ═════════════════════════════════════════════════════════════════════════════
# 7. Replay guard
# ═════════════════════════════════════════════════════════════════════════════

def test_duplicate_message_sid_replay_is_idempotent(client, db):
    first = _post_sms(client, "+13145550111", "Hello", sid="SM-replay")
    second = _post_sms(client, "+13145550111", "Hello again", sid="SM-replay")
    assert first.status_code == 200
    assert second.status_code == 200
    conv = _conv_for(db, "prospect", "lead-1")
    msgs = db._messages_for(conv["id"])
    assert len(msgs) == 1
    assert msgs[0]["body"] == "Hello"
    # The replay does not re-notify.
    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.received"]
    assert len(emits) == 1


def test_replayed_stop_after_crash_still_applies_opt_out(client, db):
    """
    Compliance regression (R-1): if the first STOP delivery stored the message
    and then crashed before _apply_opt_out, Twilio's retry hits the replay guard
    (message_id is None) — the consent must still be applied by the replay, with
    no duplicate auto-reply and no duplicate opt-out notification.
    """
    # First delivery stored the inbound message but never applied consent.
    db.add_conversation("conv-replay", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith", status="open")
    db.add_message("conv-replay", "inbound", "STOP", status="sent",
                   message_sid="SM-replay-stop")
    assert db.leads["lead-1"]["do_not_contact"] == 0

    resp = _post_sms(client, "+13145550111", "STOP", sid="SM-replay-stop")
    assert resp.status_code == 200

    # Consent is repaired by the replay...
    assert db.leads["lead-1"]["do_not_contact"] == 1
    assert db.conversations["conv-replay"]["status"] == "closed"
    assert db.conversations["conv-replay"]["opted_out_at"] is not None
    # ...without a second message row, auto-reply, or notification.
    assert len(db._messages_for("conv-replay")) == 1
    assert client._sent_sms == []
    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.opt_out"]
    assert emits == []


# ═════════════════════════════════════════════════════════════════════════════
# 8. Status callback
# ═════════════════════════════════════════════════════════════════════════════

def test_status_callback_failed_updates_message_and_notifies_sender(client, db):
    # Seed an outbound message attributed to a real operator.
    db.add_operator("op-1", "alice", role="admin", org="org-1")
    db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith")
    db.add_message("conv-1", "outbound", "Hello!", status="sent",
                   message_sid="SM-outbound-1", operator_id="alice")

    resp = _post_status(client, "SM-outbound-1", "failed")
    assert resp.status_code == 200
    msg = next(m for m in db.messages if m["message_sid"] == "SM-outbound-1")
    assert msg["status"] == "failed"

    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.failed"]
    assert len(emits) == 1
    assert emits[0]["recipient_operator_ids"] == ["op-1"]


def test_status_callback_delivered_updates_message(client, db):
    db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith")
    db.add_message("conv-1", "outbound", "Hello!", status="sent",
                   message_sid="SM-outbound-2", operator_id=None)

    resp = _post_status(client, "SM-outbound-2", "delivered")
    assert resp.status_code == 200
    msg = next(m for m in db.messages if m["message_sid"] == "SM-outbound-2")
    assert msg["status"] == "delivered"
    assert FakeNotificationService.emits == []


def test_status_callback_undelivered_maps_to_failed(client, db):
    db.add_conversation("conv-1", "org-1", "prospect", "lead-1",
                        "+13145550111", name="John Smith")
    db.add_message("conv-1", "outbound", "Hello!", status="sent",
                   message_sid="SM-outbound-3", operator_id=None)
    resp = _post_status(client, "SM-outbound-3", "undelivered")
    assert resp.status_code == 200
    msg = next(m for m in db.messages if m["message_sid"] == "SM-outbound-3")
    assert msg["status"] == "failed"


def test_status_callback_unknown_sid_is_noop(client, db):
    resp = _post_status(client, "SM-nope", "failed")
    assert resp.status_code == 200
    assert db.messages == []


# ═════════════════════════════════════════════════════════════════════════════
# 9. Inbound MMS — download -> store -> link -> purge -> notify
# ═════════════════════════════════════════════════════════════════════════════

def test_inbound_mms_downloads_stores_purges_and_notifies(client, db, monkeypatch):
    twilio = get_twilio_service()
    fetched: list[str] = []
    deleted: list[tuple[str, str]] = []

    async def fake_fetch(url):
        fetched.append(url)
        return ("image/png", _png_bytes())

    async def fake_delete(message_sid, media_sid):
        deleted.append((message_sid, media_sid))
        return True

    monkeypatch.setattr(twilio, "fetch_media", fake_fetch)
    monkeypatch.setattr(twilio, "delete_media", fake_delete)

    media_sid = "ME1234567890abcdef1234567890abcdef"
    url = _media_url("SM-mms-1", media_sid)
    resp = _post_mms(client, "+13145550111", "", url, "image/png", sid="SM-mms-1")
    assert resp.status_code == 200

    conv = _conv_for(db, "prospect", "lead-1")
    msgs = db._messages_for(conv["id"])
    assert len(msgs) == 1
    assert msgs[0]["num_media"] == 1

    # The attachment was downloaded once, stored in R2, and linked to the row.
    assert fetched == [url]
    assert len(db.sms_message_media) == 1
    stored = db.sms_message_media[0]
    # RGB PNG is re-compressed to JPEG by the image pipeline (browser-safe).
    assert stored["content_type"] in ("image/png", "image/jpeg")
    assert stored["r2_key"].startswith("organizations/org-1/sms/")

    # The Twilio copy is purged immediately after a successful store.
    assert deleted == [("SM-mms-1", media_sid)]

    emits = [e for e in FakeNotificationService.emits if e["event_type"] == "sms.received"]
    assert len(emits) == 1
    assert emits[0]["entity_id"] == "SM-mms-1"
    assert emits[0]["body"].endswith("[Photo]")


def test_inbound_mms_replay_does_not_refetch(client, db, monkeypatch):
    twilio = get_twilio_service()
    calls: list[str] = []

    async def fake_fetch(url):
        calls.append(url)
        return ("image/png", _png_bytes())

    async def fake_delete(message_sid, media_sid):
        return True

    monkeypatch.setattr(twilio, "fetch_media", fake_fetch)
    monkeypatch.setattr(twilio, "delete_media", fake_delete)

    url = _media_url("SM-mms-replay", "MEaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    _post_mms(client, "+13145550111", "", url, "image/png", sid="SM-mms-replay")
    _post_mms(client, "+13145550111", "", url, "image/png", sid="SM-mms-replay")

    # Replay guard: one message, one download, one media row.
    assert len(calls) == 1
    assert len(db.sms_message_media) == 1
