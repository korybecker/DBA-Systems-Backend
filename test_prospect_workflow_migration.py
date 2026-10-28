"""
backend/test_prospect_workflow_migration.py

Contract for migrations 067 and 068 (prospect buyer-sourcing parity).

067 must repair the agent source-list types that migration 031 missed, backfill
lead-level buyer_intent from the current buyer lists, and add the list_type
guardrail. 068 must seed the prospect-audience buyer outreach template used by
the buyer-list batch composer.
"""

from __future__ import annotations

import importlib


def test_067_backfills_buyer_intent_and_repairs_list_types():
    migration = importlib.import_module(
        "db.migrations.067_prospect_workflow_and_buyer_intent"
    )
    assert migration.MIGRATION_VERSION == 67
    sql = "\n".join(migration.get_migration_sql())
    assert "ADD COLUMN IF NOT EXISTS buyer_intent" in sql
    assert "SET buyer_intent = 1" in sql
    assert "cl.is_buyer_list = 1" in sql
    for list_id in (
        "agent-facebook-list",
        "agent-referral-list",
        "agent-website-list",
        "agent-call-again-list",
    ):
        assert list_id in sql
    assert "SET list_type = 'PROSPECT' WHERE list_type IS NULL" in sql
    assert "CHECK (list_type IN ('PROSPECT', 'AGENT'))" in sql


def test_068_seeds_buyer_outreach_template():
    migration = importlib.import_module("db.migrations.068_buyer_outreach_template")
    assert migration.MIGRATION_VERSION == 68
    sql = "\n".join(migration.get_migration_sql())
    assert "'buyer_outreach'" in sql
    assert "'prospect'" in sql
    assert "ON CONFLICT (id) DO NOTHING" in sql
