"""
backend/test_integrity_indexes.py

Contract tests for migration 055 (integrity_indexes) — audit PR 1.

Pins the migration runner contract and the pieces PR 2 depends on:
  - MIGRATION_VERSION == 55 / MIGRATION_NAME == "integrity_indexes";
  - the agents.list_id DDL gap is closed;
  - the phone expression indexes use the exact parsed expression the queries
    already issue (verified against the live SQL the services send);
  - the LOWER() auth indexes and the §5 composite indexes exist;
  - marketing_sends.claimed_at and the blast_queue / events partial unique
    indexes are declared, with dedupe pre-steps before the unique builds.

Every statement must be safely re-runnable (IF NOT EXISTS, or a guarded
UPDATE/DELETE that changes nothing on a second run).

Run: pytest backend/test_integrity_indexes.py
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

from agents.service import AgentService
from leads.service import LeadService

_BACKEND = os.path.dirname(os.path.abspath(__file__))
_MIGRATION_PATH = os.path.join(
    _BACKEND, "db", "migrations", "055_integrity_indexes.py"
)

# The exact expression the phone lookups issue, single-backslash '\D'.
LEADS_PHONE_EXPR = "right(regexp_replace(owner_phone, '\\D', '', 'g'), 10)"
AGENTS_PHONE_EXPR = "right(regexp_replace(phone, '\\D', '', 'g'), 10)"


def _load_migration():
    spec = importlib.util.spec_from_file_location("migration_055", _MIGRATION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _statements() -> list[str]:
    return _load_migration().get_migration_sql()


def _sql_text() -> str:
    return " ".join(" ".join(s.split()) for s in _statements())


# ─────────────────────────────────────────────────────────────────────────────
# Runner contract + idempotency
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_exposes_runner_contract():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 55
    assert migration.MIGRATION_NAME == "integrity_indexes"
    sql = migration.get_migration_sql()
    assert isinstance(sql, list) and sql


def test_every_statement_is_safely_re_runnable():
    for statement in _statements():
        normalized = " ".join(statement.split()).upper()
        assert (
            "IF NOT EXISTS" in normalized
            or normalized.startswith("UPDATE")
            or normalized.startswith("DELETE")
        ), f"statement is not safely re-runnable: {statement}"


# ─────────────────────────────────────────────────────────────────────────────
# Workstream 2 — agents.list_id
# ─────────────────────────────────────────────────────────────────────────────

def test_declares_agents_list_id_and_index():
    sql = _sql_text()
    assert "ALTER TABLE agents ADD COLUMN IF NOT EXISTS list_id TEXT REFERENCES campaign_lists(id)" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_agents_list_id ON agents(list_id)" in sql


# ─────────────────────────────────────────────────────────────────────────────
# Workstream 3 — SARGable phone lookups
# ─────────────────────────────────────────────────────────────────────────────

def test_phone_expression_indexes_exist():
    sql = _sql_text()
    assert LEADS_PHONE_EXPR in sql
    assert AGENTS_PHONE_EXPR in sql
    assert "idx_leads_owner_phone_key" in sql
    assert "idx_agents_phone_key" in sql
    assert "idx_buyers_phone_key" in sql
    assert "idx_sms_conversations_phone_key" in sql


class _CapturingDB:
    def __init__(self):
        self.queries: list[str] = []

    async def fetchrow(self, query, *params):
        self.queries.append(" ".join(query.split()))
        return None


def test_lead_phone_lookup_uses_generated_key_column():
    # PR 1 shipped the interim expression index; PR 4 (§5) replaced the lookup
    # with the persisted owner_phone_key generated column. The service must now
    # issue a plain equality against that column (the interim expression
    # indexes are dropped by migration 057).
    db = _CapturingDB()
    asyncio.run(LeadService(db).get_lead_by_phone("+1 314 555 1234"))
    assert "owner_phone_key = $1" in db.queries[0]
    assert "regexp_replace(owner_phone" not in db.queries[0]


def test_agent_phone_lookup_uses_generated_key_column():
    db = _CapturingDB()
    asyncio.run(AgentService(db).get_agent_by_phone("+1 314 555 1234"))
    assert "phone_key = $1" in db.queries[0]
    assert "regexp_replace(phone" not in db.queries[0]


# ─────────────────────────────────────────────────────────────────────────────
# Workstream 4 — auth + composite indexes
# ─────────────────────────────────────────────────────────────────────────────

def test_auth_lower_indexes_exist():
    sql = _sql_text()
    assert "CREATE INDEX IF NOT EXISTS idx_operators_username_lower ON operators (LOWER(username))" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_operators_email_lower ON operators (LOWER(email))" in sql


def test_composite_indexes_exist():
    sql = _sql_text()
    for name in (
        "idx_leads_org_stage_created",
        "idx_leads_org_created",
        "idx_leads_draft_sent_at",
        "idx_leads_verbal_offer_given_at",
        "idx_leads_documenso_document_id",
        "idx_leads_address",
        "idx_call_logs_operator_created",
        "idx_call_logs_created",
        "idx_call_logs_lead_dir_created",
        "idx_agents_last_contacted_at",
        "idx_events_operator_id",
        "idx_events_status",
        "idx_events_created_at",
        "idx_stage_history_operator",
        "idx_agent_status_operator",
        "idx_message_logs_status",
        "idx_message_logs_operator",
        "idx_buyers_email_lower",
        "idx_buyer_markets_state_city",
    ):
        assert name in sql, name


# ─────────────────────────────────────────────────────────────────────────────
# Workstream 6 — idempotency-supporting schema (used by PR 2)
# ─────────────────────────────────────────────────────────────────────────────

def test_marketing_sends_claimed_at_is_added():
    sql = _sql_text()
    assert "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS claimed_at TEXT" in sql


def test_blast_queue_partial_unique_index_with_dedupe():
    sql = _sql_text()
    assert "UPDATE blast_queue SET status = 'failed'" in sql
    assert "ROW_NUMBER() OVER (PARTITION BY lead_id" in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS idx_blast_queue_active_lead" in sql
    assert "WHERE status IN ('pending', 'in_progress') AND lead_id IS NOT NULL" in sql


def test_events_recurrence_partial_unique_index_with_dedupe():
    sql = _sql_text()
    assert "DELETE FROM events a USING events b" in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_recurrence_occurrence_unique" in sql
    assert (
        "WHERE recurrence_id IS NOT NULL AND recurrence_occurrence_date IS NOT NULL" in sql
    )


if __name__ == "__main__":
    import pytest

    pytest.main([__file__, "-v"])
