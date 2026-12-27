"""
backend/test_vocabulary_parity.py

Vocabulary parity tests (audit PR 4 §2, §12).

Each vocabulary now has ONE canonical home; these tests assert the remaining
copies (DB CHECK text, frontend constants, sibling migration defaults) agree,
so drift fails CI. Cross-repo checks skip gracefully when the sibling
`frontend/` clone is absent (e.g. backend-only CI).

Run: pytest backend/test_vocabulary_parity.py
"""

from __future__ import annotations

import importlib.util
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

import pytest

_BACKEND = os.path.dirname(os.path.abspath(__file__))
_DB = os.path.join(_BACKEND, "db")
_MIGRATIONS = os.path.join(_DB, "migrations")
_FRONTEND = os.path.abspath(os.path.join(_BACKEND, "..", "frontend"))


def _read(path: str) -> str:
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def _load_migration(filename: str):
    path = os.path.join(_MIGRATIONS, filename)
    spec = importlib.util.spec_from_file_location(filename[:-3], path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ─────────────────────────────────────────────────────────────────────────────
# Kanban stages
# ─────────────────────────────────────────────────────────────────────────────

def test_kanban_vocabularies_are_identical():
    from leads.constants import (
        BOARD_KANBAN_STAGES,
        STAGE_ORDER,
        VALID_KANBAN_STAGES,
    )
    from leads.schemas import VALID_KANBAN_STAGES as SCHEMA_STAGES
    from leads.service import STAGE_ORDER as SERVICE_ORDER
    from analytics.service import STAGE_ORDER as ANALYTICS_ORDER

    # Derived from the same tuple -> can never drift.
    assert set(VALID_KANBAN_STAGES) == set(STAGE_ORDER)
    assert SCHEMA_STAGES is VALID_KANBAN_STAGES
    assert tuple(SERVICE_ORDER) == tuple(STAGE_ORDER)
    assert tuple(ANALYTICS_ORDER) == tuple(STAGE_ORDER)
    assert len(STAGE_ORDER) == len(set(STAGE_ORDER)), "duplicate stages"
    assert set(BOARD_KANBAN_STAGES) <= set(STAGE_ORDER)
    assert "Prospect" not in BOARD_KANBAN_STAGES
    assert "Drip Follow-up" not in VALID_KANBAN_STAGES

    # DB CHECK (re-created by migration 054) must list exactly these stages.
    conn_sql = _read(os.path.join(_DB, "connection.py"))
    match = re.search(r"kanban_stage\s+TEXT\s+NOT NULL\s+DEFAULT 'Prospect'\s+CHECK \(kanban_stage IN \(([^)]*)\)", conn_sql)
    assert match, "leads.kanban_stage CHECK not found in connection.py"
    check_values = {v.strip().strip("'") for v in match.group(1).split(",")}
    assert check_values == set(STAGE_ORDER)


# ─────────────────────────────────────────────────────────────────────────────
# System list registry
# ─────────────────────────────────────────────────────────────────────────────

def test_system_list_registry_is_single_source():
    from db.system_lists import SYSTEM_LIST_IDS

    assert len(SYSTEM_LIST_IDS) == len({e[0] for e in SYSTEM_LIST_IDS}), "duplicate list ids"
    by_id = {e[0]: e for e in SYSTEM_LIST_IDS}
    for expected in (
        "prospect-no-answer-list",
        "prospect-callbacks-unknown-list",
        "prospect-nurture-list",
        "prospect-call-again-list",
        "prospect-texted-back-list",
        "agent-no-answer-list",
        "agent-website-list",
        "agent-call-again-list",
        "prospect-facebook-list",
        "prospect-facebook-no-answer-list",
    ):
        assert expected in by_id, expected
    assert by_id["agent-website-list"][2] == "AGENT"
    assert by_id["prospect-facebook-list"][2] == "PROSPECT"
    for expected in (
        "prospect-nurture-list",
        "prospect-call-again-list",
        "prospect-texted-back-list",
    ):
        assert by_id[expected][2] == "PROSPECT"
    for expected in (
        "buyer-active-deals-list",
        "buyer-nurture-list",
        "buyer-no-answer-list",
        "buyer-call-again-list",
        "buyer-texted-back-list",
        "buyer-callbacks-list",
    ):
        assert by_id[expected][2] == "BUYER"

    # Both bootstrap paths must iterate the canonical registry, not hardcode.
    conn_sql = _read(os.path.join(_DB, "connection.py"))
    seed_sql = _read(os.path.join(_DB, "seed.py"))
    assert "SYSTEM_LIST_IDS" in conn_sql
    assert "SYSTEM_LIST_IDS" in seed_sql
    # The old seed-only 5-entry tuple must be gone.
    assert "'prospect-facebook-no-answer-list', 'Facebook: No Answer'" not in seed_sql


def test_no_answer_lists_use_slug_ids():
    from db.system_lists import SYSTEM_LIST_IDS

    ids = {e[0] for e in SYSTEM_LIST_IDS}
    assert "prospect-no-answer-list" in ids
    assert not any(re.match(r"^[0-9a-f-]{36}$", i) for i in ids), (
        "system list IDs must be readable slugs, not UUIDs"
    )


# ─────────────────────────────────────────────────────────────────────────────
# Offer types
# ─────────────────────────────────────────────────────────────────────────────

def test_offer_types_match_db_check():
    from marketing.schemas import VALID_OFFER_TYPES

    assert tuple(VALID_OFFER_TYPES) == ("Cash", "Subject-To", "Seller Finance")

    conn_sql = _read(os.path.join(_DB, "connection.py"))
    assert "offer_type IN ('Cash', 'Subject-To', 'Seller Finance')" in conn_sql
    for offer in VALID_OFFER_TYPES:
        assert f"'{offer}'" in conn_sql


def test_offer_type_literal_matches_tuple():
    from marketing.schemas import OfferType, VALID_OFFER_TYPES
    from typing import get_args

    assert set(get_args(OfferType)) == set(VALID_OFFER_TYPES)


# ─────────────────────────────────────────────────────────────────────────────
# Event status / buyer type + source
# ─────────────────────────────────────────────────────────────────────────────

def test_event_status_matches_db_check():
    from events.schemas import VALID_EVENT_STATUSES

    assert set(VALID_EVENT_STATUSES) == {"Pending", "Completed", "Canceled", "No Show"}
    conn_sql = _read(os.path.join(_DB, "connection.py"))
    assert "status IN ('Pending', 'Completed', 'Canceled', 'No Show')" in conn_sql
    m102 = _load_migration("102_phase2d_post_call_outcomes.py")
    sql102 = " ".join(m102.get_migration_sql())
    assert "'No Show'" in sql102


def test_buyer_type_and_source_match_checks():
    from buyers.schemas import VALID_BUYER_SOURCES, VALID_BUYER_TYPES

    assert set(VALID_BUYER_TYPES) == {"buyer", "developer"}
    assert set(VALID_BUYER_SOURCES) == {
        "manual", "public_form", "dialer", "facebook", "import"
    }

    m042 = _load_migration("042_buyer_type_nationwide.py")
    m046 = _load_migration("046_buyer_facebook_source.py")
    m073 = _load_migration("073_buyer_dialer_lists.py")
    sql042 = " ".join(m042.get_migration_sql())
    sql046 = " ".join(m046.get_migration_sql())
    sql073 = " ".join(m073.get_migration_sql())
    for t in VALID_BUYER_TYPES:
        assert f"'{t}'" in sql042
    for s in ("manual", "public_form", "dialer", "facebook"):
        assert f"'{s}'" in sql046
    assert "'import'" in sql073


# ─────────────────────────────────────────────────────────────────────────────
# Voicemail TTS default (core/models.py <-> migration 032)
# ─────────────────────────────────────────────────────────────────────────────

def test_voicemail_default_matches_migration_032():
    from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE

    m032 = _load_migration("032_org_voicemail_drop.py")
    assert m032.DEFAULT_VOICEMAIL_TTS_MESSAGE == DEFAULT_VOICEMAIL_TTS_MESSAGE
    assert DEFAULT_VOICEMAIL_TTS_MESSAGE in " ".join(m032.get_migration_sql())


# ─────────────────────────────────────────────────────────────────────────────
# Lead sources (canonical backend set incl. the Propwire Buyer export value)
# ─────────────────────────────────────────────────────────────────────────────

def test_lead_source_vocabulary_includes_export_values():
    from leads.constants import VALID_LEAD_SOURCES

    assert "Propwire Buyer" in VALID_LEAD_SOURCES
    assert "Propwire" in VALID_LEAD_SOURCES


@pytest.mark.skipif(
    not os.path.exists(os.path.join(_FRONTEND, "src", "hooks", "useLeads.ts")),
    reason="sibling frontend clone not present",
)
def test_frontend_lead_sources_are_subset_of_backend():
    from leads.constants import VALID_LEAD_SOURCES

    ts = _read(os.path.join(_FRONTEND, "src", "hooks", "useLeads.ts"))
    block = re.search(r"LEAD_SOURCES\s*=\s*\[(.*?)\]", ts, re.S)
    assert block, "LEAD_SOURCES not found in useLeads.ts"
    values = set(re.findall(r"'([^']+)'", block.group(1)))
    assert values == set(VALID_LEAD_SOURCES) - {"Propwire Buyer"}, (
        f"frontend LEAD_SOURCES drifted: {values ^ (set(VALID_LEAD_SOURCES) - {'Propwire Buyer'})}"
    )


# ─────────────────────────────────────────────────────────────────────────────
# SMS limits (backend <-> frontend mirror)
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.skipif(
    not os.path.exists(os.path.join(_FRONTEND, "src", "lib", "smsLimits.ts")),
    reason="sibling frontend clone not present",
)
def test_sms_limits_match_frontend_mirror():
    from sms.schemas import (
        SMS_BODY_MAX,
        SMS_MEDIA_MAX_ATTACHMENTS,
        SMS_MEDIA_MAX_BYTES,
    )

    ts = _read(os.path.join(_FRONTEND, "src", "lib", "smsLimits.ts"))
    assert f"SMS_BODY_MAX = {SMS_BODY_MAX}" in ts
    # The TS mirror expresses the byte cap as an arithmetic expression.
    assert f"SMS_MEDIA_MAX_BYTES = {5 * 1024 * 1024 // (1024 * 1024)} * 1024 * 1024" in ts
    assert f"SMS_MEDIA_MAX_ATTACHMENTS = {SMS_MEDIA_MAX_ATTACHMENTS}" in ts


# ─────────────────────────────────────────────────────────────────────────────
# Migration 057 — durable phone key columns
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_057_generated_columns_and_indexes():
    m057 = _load_migration("057_phone_key_columns.py")
    assert m057.MIGRATION_VERSION == 57
    assert m057.MIGRATION_NAME == "phone_key_columns"
    sql = " ".join(" ".join(s.split()) for s in m057.get_migration_sql())

    for table, key_col, source, index_name in (
        ("leads", "owner_phone_key", "owner_phone", "idx_leads_owner_phone_key_btree"),
        ("agents", "phone_key", "phone", "idx_agents_phone_key_btree"),
        ("buyers", "phone_key", "phone", "idx_buyers_phone_key_btree"),
        (
            "sms_conversations",
            "contact_phone_key",
            "contact_phone",
            "idx_sms_conversations_phone_key_btree",
        ),
    ):
        assert f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {key_col} TEXT GENERATED ALWAYS AS" in sql
        assert f"regexp_replace({source}," in sql
        assert f"CREATE INDEX IF NOT EXISTS {index_name} ON {table}({key_col})" in sql

    # PR 1 interim expression indexes are retired.
    for interim in (
        "idx_leads_owner_phone_key",
        "idx_agents_phone_key",
        "idx_buyers_phone_key",
        "idx_sms_conversations_phone_key",
    ):
        assert f"DROP INDEX IF EXISTS {interim}" in sql


def test_every_057_statement_is_safely_re_runnable():
    m057 = _load_migration("057_phone_key_columns.py")
    for statement in m057.get_migration_sql():
        normalized = " ".join(statement.split()).upper()
        assert "IF NOT EXISTS" in normalized or "IF EXISTS" in normalized, statement


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
