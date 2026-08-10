"""
backend/db/migrations/008_normalize_timestamps.py

Migration 008: Normalize legacy NOW()::text timestamps to ISO-8601 UTC.

Rows written by the Twilio webhook handlers used NOW()::text, which renders
as 'YYYY-MM-DD HH:MM:SS.ffffff+00' (space separator, session TimeZone wall
clock). The analytics/dashboard window filters compare ISO strings
lexicographically ('YYYY-MM-DDTHH:MM:SSZ'), and a space sorts before 'T',
so those rows were invisible to every windowed query (dials, conversations,
operator leaderboard, source ROI).

The stored offset makes the timestamptz cast safe even if the DB session was
not UTC. Idempotent: converted rows no longer contain a space, so re-runs
are no-ops. Only columns that ever received NOW()::text writes are touched
(call_logs.created_at; leads.created_at/updated_at; agents.updated_at).
"""

MIGRATION_VERSION = 8
MIGRATION_NAME = "008_normalize_timestamps"

# Renders e.g. 2026-08-10T21:05:30.123456Z — lexicographically compatible
# with the '%Y-%m-%dT%H:%M:%SZ' window bounds used by the analytics queries.
_ISO_EXPR = "to_char({col}::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')"


def _normalize(table: str, column: str) -> str:
    expr = _ISO_EXPR.format(col=column)
    return (
        f"UPDATE {table} SET {column} = {expr} "
        f"WHERE {column} IS NOT NULL AND position(' ' IN {column}) > 0"
    )


def get_migration_sql() -> list[str]:
    return [
        _normalize("call_logs", "created_at"),
        _normalize("leads", "created_at"),
        _normalize("leads", "updated_at"),
        _normalize("agents", "updated_at"),
    ]
