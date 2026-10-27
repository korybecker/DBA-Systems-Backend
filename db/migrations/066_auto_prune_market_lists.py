"""
backend/db/migrations/066_auto_prune_market_lists.py

Migration 066: backfill auto-prune for pre-058 City/State market lists.

Migration 058 introduced `campaign_lists.auto_prune`, but only market lists
created by the Zillow ingest helper after that point carry `auto_prune = 1`.
Every market list created before 058 stayed at the DEFAULT 0 and is therefore
permanently exempt from the empty-list prune, so dialing those lists out leaves
empty City/State entries in the Agents sidebar forever.

This backfill marks existing AGENT market lists as auto-prunable and
soft-deletes the ones that are already empty. The market shape is exactly what
`leads.service.resolve_scraped_agent_id` produces ("City, ST"), plus the
fallback "Agent List - Unknown Market" bucket. Seeded system lists never match
the shape; hand-made lists that use the same City/State shape are included,
because the product invariant is "a City, State list only exists while it still
has agents to dial".

Every statement is idempotent / re-runnable.
"""

from __future__ import annotations

MIGRATION_VERSION = 66
MIGRATION_NAME = "066_auto_prune_market_lists"

# "City, ST" — the shape built by resolve_scraped_agent_id. The fallback
# unknown-market bucket is named explicitly.
_MARKET_NAME_PATTERN = "^[^,]+,[[:space:]]*[A-Z]{2}$"

# ISO-8601 UTC TEXT, matching datetime.now(timezone.utc).isoformat(). NOW()
# ::text renders with a space separator and breaks lexicographic UTC filters
# (migration 008 repaired rows written that way).
_DELETED_AT = (
    "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')"
)


def get_migration_sql() -> list[str]:
    market_name = (
        f"(name ~ '{_MARKET_NAME_PATTERN}' OR name = 'Agent List - Unknown Market')"
    )
    market_name_qualified = (
        f"(cl.name ~ '{_MARKET_NAME_PATTERN}' OR cl.name = 'Agent List - Unknown Market')"
    )
    return [
        # 1. Adopt historical market lists into the prune lifecycle. Only live
        #    rows are touched; already-deleted lists keep their existing state.
        f"""
        UPDATE campaign_lists
        SET auto_prune = 1
        WHERE list_type = 'AGENT'
          AND auto_prune = 0
          AND deleted_at IS NULL
          AND {market_name}
        """,
        # 2. Soft-delete the historical market lists that are already empty —
        #    the same guarded prune the runtime applies after the last member
        #    is dialed out or trashed.
        f"""
        UPDATE campaign_lists cl
        SET deleted_at = {_DELETED_AT}
        WHERE cl.list_type = 'AGENT'
          AND cl.auto_prune = 1
          AND cl.deleted_at IS NULL
          AND {market_name_qualified}
          AND NOT EXISTS (
              SELECT 1 FROM agents a
              WHERE a.list_id = cl.id AND a.deleted_at IS NULL
          )
        """,
    ]
