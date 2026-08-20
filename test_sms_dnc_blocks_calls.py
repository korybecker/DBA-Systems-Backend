"""
backend/test_sms_dnc_blocks_calls.py

Tests that an SMS opt-out ALSO blocks outbound calling (the DNC fail-closed
backstop in CallService.prepare_outbound_call):

  1. A do_not_contact lead -> the DNC-blocked TwiML, never the bridge.
  2. A do_not_contact agent (by id) -> DNC-blocked TwiML.
  3. A phone-resolved (to_number) do_not_contact entity -> DNC-blocked TwiML.
  4. A normal (do_not_contact=0) lead -> the normal conference bridge.
  5. Missing entities fall through to the normal bridge (unknown rows).

TWILIO_CALLER_IDS is set to a dummy so caller-ID resolution works; the
account SID stays blank so no Twilio REST call can be made.
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

import pytest

from twilio_integration.service import CallService, DNC_BLOCKED_TWIML
from sms_test_helpers import MockDB


@pytest.fixture(autouse=True)
def _twilio_env(monkeypatch):
    """Dummy caller ID for caller-ID resolution; account SID blank so no
    Twilio REST call can be made. Set per-test (monkeypatch) so the full
    suite's env blanking cannot leak into this file."""
    monkeypatch.setenv("TWILIO_CALLER_IDS", "+15550001111")
    monkeypatch.setenv("TWILIO_ACCOUNT_SID", "")
    monkeypatch.setenv("TWILIO_AUTH_TOKEN", "")
    monkeypatch.setenv("TWILIO_MESSAGING_SERVICE_SID", "")


@pytest.fixture
def db():
    db = MockDB()
    db.add_lead("lead-1", "John Smith", "+13145550111", org="org-1")
    db.add_agent("agent-1", "Jane Broker", "+13145550222", org="org-1")
    return db


async def _prepare(db, **kwargs):
    return await CallService(db).prepare_outbound_call(
        lead_id=kwargs.get("lead_id"),
        agent_id=kwargs.get("agent_id"),
        to_number=kwargs.get("to_number"),
        operator_id=None,
        call_sid=None,
    )


def test_dnc_lead_returns_blocked_twiml(db):
    async def run():
        db.leads["lead-1"]["do_not_contact"] = 1
        xml = await _prepare(db, lead_id="lead-1")
        assert xml == DNC_BLOCKED_TWIML
        assert "opted out" in xml

    asyncio.run(run())


def test_dnc_agent_returns_blocked_twiml(db):
    async def run():
        db.agents["agent-1"]["do_not_contact"] = 1
        xml = await _prepare(db, agent_id="agent-1")
        assert xml == DNC_BLOCKED_TWIML

    asyncio.run(run())


def test_dnc_phone_resolved_lead_returns_blocked_twiml(db):
    async def run():
        db.leads["lead-1"]["do_not_contact"] = 1
        xml = await _prepare(db, to_number="+13145550111")
        assert xml == DNC_BLOCKED_TWIML

    asyncio.run(run())


def test_normal_lead_bridges_conference(db):
    async def run():
        xml = await _prepare(db, lead_id="lead-1")
        assert xml != DNC_BLOCKED_TWIML
        assert "<Conference" in xml

    asyncio.run(run())


def test_missing_entity_falls_through_to_bridge(db):
    async def run():
        xml = await _prepare(db, lead_id="lead-nope")
        assert xml != DNC_BLOCKED_TWIML
        assert "<Conference" in xml

    asyncio.run(run())
