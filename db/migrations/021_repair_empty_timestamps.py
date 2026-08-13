"""
backend/db/migrations/021_repair_empty_timestamps.py

Migration 021: Repair empty-string timestamps to NULL.

Timestamp columns are TEXT (ISO-8601 UTC) per the schema conventions, but a
handful of legacy rows hold '' instead of NULL. The analytics funnel/sources
speed queries cast these columns to timestamptz for percentile math, and a
single '' row makes every cast fail with `invalid input syntax for type
timestamp with time zone: ""` — a 500 on the whole endpoint. The queries are
also hardened with NULLIF(col, '') guards (analytics/service.py), but this
migration removes the dirty data at the source so every window filter
('' sorts before any bound, making those rows invisible to range queries)
sees consistent NULL semantics instead.

Idempotent: each UPDATE only touches rows that still contain '', so re-runs
are no-ops. Only columns read by analytics window/cast queries are repaired
(leads milestone timestamps, lead/agent audit trails, call logs).
"""

from __future__ import annotations

MIGRATION_VERSION = 21
MIGRATION_NAME = "repair_empty_timestamps"

# (table, column) pairs holding ISO-8601 TEXT timestamps consumed by the
# analytics aggregation queries (funnel, sources, activity).
_TARGETS = [
    ("leads", "created_at"),
    ("leads", "updated_at"),
    ("leads", "draft_sent_at"),
    ("leads", "offer_submitted_at"),
    ("leads", "contract_signed_at"),
    ("call_logs", "created_at"),
    ("lead_stage_history", "changed_at"),
    ("agent_status_history", "changed_at"),
]


def get_migration_sql() -> list[str]:
    return [
        f"UPDATE {table} SET {column} = NULL WHERE {column} = ''"
        for table, column in _TARGETS
    ]
