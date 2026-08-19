"""
backend/test_agent_source_lists.py

Agent source -> system-list auto-assignment (Facebook / Referral / Website).

Manually-added agents with those sources land in the matching seeded
system list (agent-facebook-list / agent-referral-list / agent-website-list)
so they appear on the Agents page sidebar and are power-dialable; an
explicit list_id always wins over the source default (webhook scrapes pass
their market list).
"""

from __future__ import annotations

import asyncio

from agents.service import AgentService, SOURCE_TO_SYSTEM_LIST


class MockDB:
    def __init__(self):
        self.inserts = []

    async def execute(self, query, *params):
        if "INSERT INTO agents" in query:
            self.inserts.append(params)
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {query}")


def make_data(**overrides):
    data = {
        "full_name": "Jane Smith",
        "email": "jane@example.com",
        "phone": "(314) 555-1234",
        "connection_status": "Cold",
    }
    data.update(overrides)
    return data


# ─────────────────────────────────────────────────────────────────────────────
# Tests (async bodies + sync wrappers: no pytest-asyncio dependency)
# ─────────────────────────────────────────────────────────────────────────────

async def _facebook_source_defaults_to_facebook_list():
    db = MockDB()
    agent_id = await AgentService(db).create_agent(make_data(source="Facebook"))

    assert agent_id
    assert SOURCE_TO_SYSTEM_LIST["Facebook"] == "agent-facebook-list"
    assert db.inserts[0][12] == "agent-facebook-list"  # $13 list_id
    assert db.inserts[0][13] == "Facebook"             # $14 source


async def _referral_source_defaults_to_referral_list():
    db = MockDB()
    await AgentService(db).create_agent(make_data(source="Referral"))

    assert db.inserts[0][12] == "agent-referral-list"
    assert db.inserts[0][13] == "Referral"


async def _website_source_defaults_to_website_list():
    db = MockDB()
    await AgentService(db).create_agent(make_data(source="Website"))

    assert SOURCE_TO_SYSTEM_LIST["Website"] == "agent-website-list"
    assert db.inserts[0][12] == "agent-website-list"
    assert db.inserts[0][13] == "Website"


async def _other_source_keeps_no_list():
    db = MockDB()
    await AgentService(db).create_agent(make_data(source="Zillow"))

    assert db.inserts[0][12] is None


async def _explicit_list_id_wins_over_source():
    db = MockDB()
    await AgentService(db).create_agent(
        make_data(source="Facebook", list_id="custom-market-list")
    )

    assert db.inserts[0][12] == "custom-market-list"
    assert db.inserts[0][13] == "Facebook"


async def _source_default_applies_without_explicit_list_id():
    db = MockDB()
    await AgentService(db).create_agent(make_data(source="Facebook", list_id=None))

    assert db.inserts[0][12] == "agent-facebook-list"


# Sync wrappers so the tests run under plain pytest (no pytest-asyncio dependency)
def test_facebook_source_defaults_to_facebook_list():
    asyncio.run(_facebook_source_defaults_to_facebook_list())


def test_referral_source_defaults_to_referral_list():
    asyncio.run(_referral_source_defaults_to_referral_list())


def test_website_source_defaults_to_website_list():
    asyncio.run(_website_source_defaults_to_website_list())


def test_other_source_keeps_no_list():
    asyncio.run(_other_source_keeps_no_list())


def test_explicit_list_id_wins_over_source():
    asyncio.run(_explicit_list_id_wins_over_source())


def test_source_default_applies_without_explicit_list_id():
    asyncio.run(_source_default_applies_without_explicit_list_id())


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL AGENT SOURCE-LIST SCENARIOS PASSED")
