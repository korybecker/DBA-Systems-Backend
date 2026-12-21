"""
backend/test_sms_directory_agent_attribution.py

Directory-agent SMS attribution (Unknown -> Agent):

Directory agents are dialed at their public directory/tracking number, but
their replies (carrier auto-replies and manual texts) arrive from the agent's
real phone, which is not stored on the agent row. These contracts pin:

  1. Live inbound resolution attributes an unresolved sender to a directory
     agent via the message body (full name, or first name + distinctive
     brokerage token among agents called in the prior 72h) before falling back
     to the outbound call that was live / had just started when the message
     arrived (duration window, 2-minute floor).
  2. Both directory markers count: phone_type='directory' and membership in an
     is_directory campaign list. Non-directory agents and lead-only calls are
     never attributed.
  3. Agents are also resolved by a unique non-broker phone_secondary match
     (old directory numbers / previously-seen reply numbers); ambiguous
     secondary matches return None.
  4. handle_inbound_sms creates the thread as entity_kind='agent', and an
     existing Unknown thread is promoted in place (no duplicate conversation)
     once a later message resolves to the agent.
  5. backfill_unknown_agent_conversations relinks historical Unknown threads
     with the same rules, skips ambiguous/unmatched/conflicting rows, and is
     idempotent on re-run.

Run: pytest backend/test_sms_directory_agent_attribution.py
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

for _paid in (
    "RESEND_API_KEY",
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "TWILIO_API_KEY",
    "TWILIO_API_SECRET",
    "TWILIO_TWIML_APP_SID",
    "TWILIO_MESSAGING_SERVICE_SID",
):
    os.environ[_paid] = ""

from sms.service import (
    SmsService,
    backfill_unknown_agent_conversations,
)
from sms_test_helpers import MockDB


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _now_dt() -> datetime:
    return datetime.now(timezone.utc)


class _FakeNotifications:
    """Best-effort emit stub so handle_inbound_sms never touches notifications."""

    emits: list[dict] = []

    def __init__(self, db):
        self.db = db

    async def emit(self, **kwargs):
        _FakeNotifications.emits.append(kwargs)
        return 1


def _patch_notifications(monkeypatch):
    import notifications.service as notifications_module

    _FakeNotifications.emits = []
    monkeypatch.setattr(notifications_module, "NotificationService", _FakeNotifications)


def _directory_db(*, list_marker: bool = False) -> MockDB:
    db = MockDB()
    db.add_agent(
        "agent-rob",
        "Rob Noerper",
        "+13145554113",
        org="org-1",
        phone_type=None if list_marker else "directory",
        brokerage="Benchmark Realty",
        list_id="dir-list-1" if list_marker else None,
    )
    if list_marker:
        db.add_campaign_list("dir-list-1", "Nashville, TN", org="org-1")
        db.campaign_lists["dir-list-1"]["is_directory"] = 1
    return db


# ─────────────────────────────────────────────────────────────────────────────
# 1/2. Live inbound resolution — call window and body hints
# ─────────────────────────────────────────────────────────────────────────────

def test_live_inbound_attributes_during_outbound_call_window():
    now = _now_dt()
    db = _directory_db()
    db.add_call_log("agent-rob", _iso(now - timedelta(seconds=30)), duration=50)

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155550500",
            body="I can't answer. Can you text me?",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "agent"
    assert sender["entity_id"] == "agent-rob"
    assert sender["name"] == "Rob Noerper"
    assert sender["organization_id"] == "org-1"


def test_live_inbound_attributes_directory_list_membership_marker():
    now = _now_dt()
    db = _directory_db(list_marker=True)
    db.add_call_log("agent-rob", _iso(now - timedelta(seconds=25)), duration=45)

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155550500",
            body="Sorry, I can't talk right now.",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "agent"
    assert sender["entity_id"] == "agent-rob"


def test_live_inbound_name_hint_beats_active_other_call():
    now = _now_dt()
    db = MockDB()
    db.add_agent(
        "agent-kelli",
        "Kelli Bjork",
        "+16155552695",
        org="org-1",
        phone_type="directory",
        brokerage="Keller Williams Realty",
    )
    db.add_agent(
        "agent-hunter",
        "Hunter McDonald",
        "+16155553962",
        org="org-1",
        phone_type="directory",
        brokerage="Compass",
    )
    # Kelli was called 20 minutes ago (reply arrives during Hunter's active call).
    db.add_call_log("agent-kelli", _iso(now - timedelta(minutes=20)), duration=60)
    db.add_call_log("agent-hunter", _iso(now - timedelta(seconds=30)), duration=60)

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155551197",
            body="Hi this is Kelli Bjork. Is now a good time to talk?",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "agent"
    assert sender["entity_id"] == "agent-kelli"


def test_live_inbound_first_name_and_brokerage_hint():
    now = _now_dt()
    db = MockDB()
    db.add_agent(
        "agent-sheri",
        "Sheri Ma",
        "+16155559670",
        org="org-1",
        phone_type="directory",
        brokerage="MM Realty & Management",
    )
    db.add_call_log("agent-sheri", _iso(now - timedelta(minutes=18)), duration=40)

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155554758",
            body="Hello, This is Sheri, broker of MM Realty and Management. Just had a missed call from you.",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "agent"
    assert sender["entity_id"] == "agent-sheri"


def test_live_inbound_does_not_attribute_non_directory_agent_or_lead_call():
    now = _now_dt()
    db = MockDB()
    db.add_agent(
        "agent-regular",
        "Regular Agent",
        "+16155550222",
        org="org-1",
        phone_type="direct",
        brokerage="Realty",
    )
    db.add_call_log("agent-regular", _iso(now - timedelta(seconds=20)), duration=45)
    db.call_logs.append({
        "id": "lead-call",
        "agent_id": None,
        "lead_id": "lead-x",
        "direction": "outbound",
        "created_at": _iso(now - timedelta(seconds=15)),
        "duration": 30,
    })

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155559999",
            body="Sorry, I can't talk right now.",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "unknown"


def test_live_inbound_call_outside_response_window_stays_unknown():
    now = _now_dt()
    db = _directory_db()
    # Started 5 minutes ago with a 30s duration — outside the 120s floor.
    db.add_call_log("agent-rob", _iso(now - timedelta(minutes=5)), duration=30)

    sender = asyncio.run(
        SmsService(db).resolve_inbound_sender(
            "+16155550500",
            body="Sorry, I can't talk right now.",
            received_at=_iso(now),
        )
    )

    assert sender["kind"] == "unknown"


# ─────────────────────────────────────────────────────────────────────────────
# 3. Secondary phone lookup
# ─────────────────────────────────────────────────────────────────────────────

def test_live_inbound_matches_unique_agent_secondary_phone():
    db = MockDB()
    db.add_agent(
        "agent-dir",
        "Dana Directory",
        "+13145550000",
        org="org-1",
        phone_type="directory",
        phone_secondary="(615) 555-0199",
    )

    sender = asyncio.run(SmsService(db).resolve_inbound_sender("+16155550199"))

    assert sender["kind"] == "agent"
    assert sender["entity_id"] == "agent-dir"


def test_live_inbound_ambiguous_or_broker_secondary_is_not_matched():
    db = MockDB()
    db.add_agent(
        "agent-a",
        "Alpha Agent",
        "+13145550001",
        org="org-1",
        phone_type="directory",
        phone_secondary="+16155550111",
    )
    db.add_agent(
        "agent-b",
        "Beta Agent",
        "+13145550002",
        org="org-1",
        phone_type="directory",
        phone_secondary="+16155550111",
    )
    db.add_agent(
        "agent-broker",
        "Broker Office",
        "+13145550003",
        org="org-1",
        phone_type="broker",
        phone_secondary="+16155550222",
    )

    ambiguous = asyncio.run(SmsService(db).resolve_inbound_sender("+16155550111"))
    broker = asyncio.run(SmsService(db).resolve_inbound_sender("+16155550222"))

    assert ambiguous["kind"] == "unknown"
    assert broker["kind"] == "unknown"


# ─────────────────────────────────────────────────────────────────────────────
# 4. handle_inbound_sms end-to-end + unknown-thread promotion
# ─────────────────────────────────────────────────────────────────────────────

def test_handle_inbound_sms_creates_agent_thread_for_directory_reply(monkeypatch):
    _patch_notifications(monkeypatch)
    now = _now_dt()
    db = _directory_db()
    db.add_call_log("agent-rob", _iso(now - timedelta(seconds=20)), duration=45)

    asyncio.run(
        SmsService(db).handle_inbound_sms(
            "+16155550500",
            "Sorry, I can't talk right now.",
            "SM-dir-reply-1",
        )
    )

    convs = list(db.conversations.values())
    assert len(convs) == 1
    assert convs[0]["entity_kind"] == "agent"
    assert convs[0]["entity_id"] == "agent-rob"
    assert convs[0]["contact_name"] == "Rob Noerper"
    assert convs[0]["organization_id"] == "org-1"
    assert len(db.messages) == 1
    assert db.messages[0]["conversation_id"] == convs[0]["id"]


def test_handle_inbound_sms_promotes_existing_unknown_thread_in_place(monkeypatch):
    _patch_notifications(monkeypatch)
    now = _now_dt()
    db = _directory_db()
    db.add_call_log("agent-rob", _iso(now - timedelta(seconds=20)), duration=45)
    db.add_conversation(
        "conv-unknown",
        "org-1",
        "unknown",
        None,
        "+16155550500",
    )
    db.add_message("conv-unknown", "inbound", "Who is this?", created_at=_iso(now - timedelta(hours=1)))

    asyncio.run(
        SmsService(db).handle_inbound_sms(
            "+16155550500",
            "Hi this is Rob Noerper - you left me a voicemail.",
            "SM-dir-reply-2",
        )
    )

    assert list(db.conversations.keys()) == ["conv-unknown"]
    conv = db.conversations["conv-unknown"]
    assert conv["entity_kind"] == "agent"
    assert conv["entity_id"] == "agent-rob"
    assert conv["contact_name"] == "Rob Noerper"
    assert len([m for m in db.messages if m["conversation_id"] == "conv-unknown"]) == 2


# ─────────────────────────────────────────────────────────────────────────────
# 5. Backfill of existing Unknown threads (same rules, idempotent)
# ─────────────────────────────────────────────────────────────────────────────

def test_backfill_relinks_unknown_threads_and_is_idempotent():
    db = MockDB()
    db.add_agent(
        "agent-rob",
        "Rob Noerper",
        "+13145554113",
        org="org-1",
        phone_type="directory",
        brokerage="Benchmark Realty",
    )
    db.add_agent(
        "agent-sheri",
        "Sheri Ma",
        "+13145559670",
        org="org-1",
        phone_type="directory",
        brokerage="MM Realty & Management",
    )
    db.add_agent(
        "agent-shared",
        "Shared Conflict",
        "+13145550077",
        org="org-1",
        phone_type="directory",
        brokerage="Compass",
    )
    db.add_agent(
        "agent-regular",
        "Regular Agent",
        "+13145550088",
        org="org-1",
        phone_type="direct",
    )

    base = datetime(2026, 12, 19, 21, 35, 26, tzinfo=timezone.utc)

    # 1. Auto-reply sent 33s into Rob's 47s call (no name in body).
    db.add_call_log("agent-rob", _iso(base), duration=47)
    db.add_conversation("conv-call", "org-1", "unknown", None, "+16155550500")
    db.add_message("conv-call", "inbound", "I can't answer. Can you text me?", created_at=_iso(base + timedelta(seconds=33)))

    # 2. Delayed manual reply 18 minutes after Sheri's call, naming her + brokerage.
    sheri_call = base + timedelta(minutes=10)
    db.add_call_log("agent-sheri", _iso(sheri_call), duration=45)
    db.add_conversation("conv-name", "org-1", "unknown", None, "+16155554758")
    db.add_message(
        "conv-name",
        "inbound",
        "Hello, This is Sheri, broker of MM Realty and Management. Just had a missed call from you.",
        created_at=_iso(sheri_call + timedelta(minutes=18)),
    )

    # 3. Non-directory agent's call is ignored.
    db.add_call_log("agent-regular", _iso(sheri_call + timedelta(hours=2)), duration=60)
    db.add_conversation("conv-regular", "org-1", "unknown", None, "+16155550099")
    db.add_message("conv-regular", "inbound", "Sorry, I can't talk right now.", created_at=_iso(sheri_call + timedelta(hours=2, seconds=20)))

    # 4. Conflict: Shared Conflict already has an agent conversation -> skip.
    db.add_call_log("agent-shared", _iso(base + timedelta(hours=5)), duration=60)
    db.add_conversation("conv-shared-existing", "org-1", "agent", "agent-shared", "+13145550077", name="Shared Conflict")
    db.add_conversation("conv-conflict", "org-1", "unknown", None, "+16155550066")
    db.add_message("conv-conflict", "inbound", "Sorry, I can't talk right now.", created_at=_iso(base + timedelta(hours=5, seconds=25)))

    # 5. Unknown with no inbound messages is left untouched.
    db.add_conversation("conv-empty", "org-1", "unknown", None, "+16155550055")

    summary = asyncio.run(backfill_unknown_agent_conversations(db))

    assert summary == {"scanned": 5, "updated": 2, "skipped": 3}
    assert db.conversations["conv-call"]["entity_kind"] == "agent"
    assert db.conversations["conv-call"]["entity_id"] == "agent-rob"
    assert db.conversations["conv-call"]["contact_name"] == "Rob Noerper"
    assert db.conversations["conv-call"]["organization_id"] == "org-1"
    assert db.conversations["conv-name"]["entity_kind"] == "agent"
    assert db.conversations["conv-name"]["entity_id"] == "agent-sheri"
    assert db.conversations["conv-name"]["contact_name"] == "Sheri Ma"
    assert db.conversations["conv-regular"]["entity_kind"] == "unknown"
    assert db.conversations["conv-conflict"]["entity_kind"] == "unknown"
    assert db.conversations["conv-empty"]["entity_kind"] == "unknown"

    # Second pass: nothing left to relink, safely idempotent.
    second = asyncio.run(backfill_unknown_agent_conversations(db))
    assert second["updated"] == 0
    assert second["scanned"] == 3


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
