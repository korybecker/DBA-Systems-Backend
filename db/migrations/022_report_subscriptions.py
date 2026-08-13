"""
backend/db/migrations/022_report_subscriptions.py

Migration 022: Per-organization email report subscriptions.

Replaces the single organizations.daily_briefing_emails column (migration 007)
with a normalized report_subscriptions table: one row per (organization,
report_type), each carrying its own recipient list, schedule, enabled flag,
and last_sent_at. Global default rows (organization_id IS NULL) hold the
platform-wide default recipients for a report type, shadowed by org rows —
the same global-plus-overlay pattern as contract_templates (migration 015).

Backfill: every approved organization with a non-empty daily_briefing_emails
value gets a daily_briefing subscription row whose recipients_json is the
comma-split list. Idempotent via ON CONFLICT DO NOTHING (partial unique
index on (organization_id, report_type) WHERE deleted_at IS NULL). The old
column is intentionally left in place and retired in code; see the known
drift register.

report_type has no CHECK constraint: new report types are registered in the
app-layer REPORT_CATALOG (backend/reports/schemas.py) instead of requiring a
migration per type (documents/router.py VALID_TEMPLATE_KEYS precedent).
"""

from __future__ import annotations

MIGRATION_VERSION = 22
MIGRATION_NAME = "report_subscriptions"

# Report types seeded as global (organization_id IS NULL) default rows.
# Recipients start empty: an org with no subscription of its own falls back
# to the global default, and an empty default means "no recipients".
_SEED_TYPES = (
    "daily_briefing",
    "monthly_financial_summary",
    "weekly_team_performance",
)


def get_migration_sql() -> list[str]:
    seed_placeholder = ", ".join(f"'{t}'" for t in _SEED_TYPES)
    seed_array_literal = "ARRAY[" + seed_placeholder + "]"
    return [
        # ── Subscription table ───────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS report_subscriptions (
            id TEXT PRIMARY KEY,
            organization_id TEXT REFERENCES organizations(id),
            report_type TEXT NOT NULL,
            recipients_json TEXT NOT NULL DEFAULT '[]',
            schedule TEXT NOT NULL DEFAULT 'daily',
            enabled INTEGER NOT NULL DEFAULT 1,
            last_sent_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        )
        """,
        # One active subscription per (org, report_type); NULL org = the
        # global default row for that type.
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_report_subscriptions_org_type
        ON report_subscriptions (organization_id, report_type)
        WHERE deleted_at IS NULL
        """,
        "CREATE INDEX IF NOT EXISTS idx_report_subscriptions_deleted_at "
        "ON report_subscriptions(deleted_at)",
        "CREATE INDEX IF NOT EXISTS idx_report_subscriptions_org "
        "ON report_subscriptions(organization_id)",

        # ── Backfill: organizations.daily_briefing_emails → subscriptions ───
        # Comma-split the legacy TEXT list into a JSON array via a correlated
        # subquery (unnest + array_agg — valid on every supported PG, unlike
        # the aggregate FROM-syntax). ON CONFLICT (partial unique index above)
        # makes re-runs no-ops.
        """
        INSERT INTO report_subscriptions (
            id, organization_id, report_type, recipients_json, schedule,
            enabled, created_at, updated_at
        )
        SELECT
            'sub_backfill_' || o.id,
            o.id,
            'daily_briefing',
            COALESCE(
                (
                    SELECT to_jsonb(array_agg(trim(email)))
                    FROM unnest(string_to_array(o.daily_briefing_emails, ',')) AS email
                    WHERE trim(email) != ''
                )::text,
                '[]'
            ),
            'daily',
            1,
            NOW()::text,
            NOW()::text
        FROM organizations o
        WHERE o.is_approved = 1
          AND o.daily_briefing_emails IS NOT NULL
          AND o.daily_briefing_emails != ''
        ON CONFLICT DO NOTHING
        """,

        # ── Seed global default rows (empty recipients = no default target) ──
        # NOT EXISTS guard instead of ON CONFLICT: PG unique indexes treat
        # NULLs as distinct, so (NULL, report_type) rows never conflict and
        # a conflict-target insert would duplicate on re-runs.
        f"""
        INSERT INTO report_subscriptions (
            id, organization_id, report_type, recipients_json, schedule,
            enabled, created_at, updated_at
        )
        SELECT
            'sub_global_default_' || t,
            NULL,
            t,
            '[]',
            CASE t
                WHEN 'monthly_financial_summary' THEN 'monthly'
                WHEN 'weekly_team_performance' THEN 'weekly'
                ELSE 'daily'
            END,
            1,
            NOW()::text,
            NOW()::text
        FROM unnest({seed_array_literal}) AS t
        WHERE NOT EXISTS (
            SELECT 1 FROM report_subscriptions s
            WHERE s.organization_id IS NULL
              AND s.report_type = t
              AND s.deleted_at IS NULL
        )
        """,
    ]
