"""
backend/db/migrations/057_phone_key_columns.py

Durable phone lookups (audit PR 4 §5).

PR 1 shipped *interim* expression indexes to make phone lookups SARGable:
`ON leads (right(regexp_replace(owner_phone, '\\D', '', 'g'), 10))`. Those only
match when the query predicate is the exact same parsed expression, so a single
reformat silently reverts to a sequential scan — and the five query copies
stayed duplicated.

This migration replaces them with persisted `GENERATED ALWAYS AS (...) STORED`
key columns plus plain B-tree indexes, so lookups become a plain equality
(`WHERE owner_phone_key = $1`) that Postgres maintains on write — no write-path
change. The generated expression is IMMUTABLE (right/regexp_replace), which is
required for a stored generated column.

Every statement is idempotent / re-runnable (IF NOT EXISTS / IF EXISTS).
"""

from __future__ import annotations

MIGRATION_VERSION = 57
MIGRATION_NAME = "phone_key_columns"

# (table, source_column, key_column)
_GENERATED_COLUMNS = (
    ("leads", "owner_phone", "owner_phone_key"),
    ("agents", "phone", "phone_key"),
    ("buyers", "phone", "phone_key"),
    ("sms_conversations", "contact_phone", "contact_phone_key"),
)

# The PR 1 interim expression indexes retired here (superseded by the B-tree
# indexes on the generated key columns).
_INTERIM_INDEXES = (
    "idx_leads_owner_phone_key",
    "idx_agents_phone_key",
    "idx_buyers_phone_key",
    "idx_sms_conversations_phone_key",
)

_BTREE_INDEXES = (
    "idx_leads_owner_phone_key_btree",
    "idx_agents_phone_key_btree",
    "idx_buyers_phone_key_btree",
    "idx_sms_conversations_phone_key_btree",
)


def get_migration_sql() -> list[str]:
    statements: list[str] = []

    # 1. Persisted key columns (maintained by Postgres on every write).
    for table, source_col, key_col in _GENERATED_COLUMNS:
        statements.append(
            f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {key_col} TEXT "
            f"GENERATED ALWAYS AS (right(regexp_replace({source_col}, '\\D', '', 'g'), 10)) STORED"
        )

    # 2. Plain B-tree indexes on the key columns.
    for (table, _source, key_col), index_name in zip(_GENERATED_COLUMNS, _BTREE_INDEXES):
        statements.append(
            f"CREATE INDEX IF NOT EXISTS {index_name} ON {table}({key_col})"
        )

    # 3. Retire the PR 1 interim expression indexes.
    for index_name in _INTERIM_INDEXES:
        statements.append(f"DROP INDEX IF EXISTS {index_name}")

    return statements
