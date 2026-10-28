"""
backend/db/migrations/067_prospect_workflow_and_buyer_intent.py

Migration 067: prospect workflow parity + durable buyer intent.

The Prospects page is now a buyer-sourcing surface. Two data problems blocked
copying the agent workflow:

1. campaign_lists.list_type drifted on the three agent source lists
   (agent-facebook/referral/website). Migration 031 only backfilled NULL rows,
   so rows that already carried the default 'PROSPECT' were never corrected and
   appeared in the Prospects "Campaign Lists" sidebar. Repair those IDs and add
   a CHECK so future rows cannot drift.
2. buyers were identified only by the current list's is_buyer_list flag. Moving
   a buyer lead to No Answer / Nurture / Call Again dropped that flag, which
   hid "Qualify to Buyer" and misclassified the lead as a seller in analytics.
   leads.buyer_intent makes the intent survive every list move.

The buyer_intent backfill runs against the current list state, before any of the
new workflow moves exist, so it captures today's buyer-list population. Later
imports/sourcing set the flag at insert time and list moves only preserve it.
"""

from __future__ import annotations

MIGRATION_VERSION = 67
MIGRATION_NAME = "prospect_workflow_and_buyer_intent"


def get_migration_sql() -> list[str]:
    return [
        # ── buyer intent ────────────────────────────────────────────────────
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS buyer_intent INTEGER NOT NULL DEFAULT 0",
        """
        UPDATE leads AS l
           SET buyer_intent = 1
          FROM campaign_lists AS cl
         WHERE l.list_id = cl.id
           AND cl.is_buyer_list = 1
           AND l.buyer_intent = 0
        """,
        "CREATE INDEX IF NOT EXISTS idx_leads_buyer_intent ON leads(buyer_intent)",
        # ── list type repair + guardrail ────────────────────────────────────
        """
        UPDATE campaign_lists
           SET list_type = 'AGENT'
         WHERE id IN (
             'agent-facebook-list',
             'agent-referral-list',
             'agent-website-list',
             'agent-call-again-list'
         )
           AND list_type IS DISTINCT FROM 'AGENT'
        """,
        # Legacy imports inserted an explicit NULL (the Python caller passed
        # list_type=None), which bypassed the column default. Treat those as
        # PROSPECT, matching the intended bulk-import default.
        "UPDATE campaign_lists SET list_type = 'PROSPECT' WHERE list_type IS NULL",
        """
        UPDATE campaign_lists
           SET list_type = UPPER(TRIM(list_type))
         WHERE list_type IS NOT NULL
           AND list_type <> UPPER(TRIM(list_type))
        """,
        "ALTER TABLE campaign_lists ALTER COLUMN list_type SET DEFAULT 'PROSPECT'",
        "ALTER TABLE campaign_lists ALTER COLUMN list_type SET NOT NULL",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM pg_constraint
                 WHERE conname = 'campaign_lists_list_type_check'
            ) THEN
                ALTER TABLE campaign_lists
                    ADD CONSTRAINT campaign_lists_list_type_check
                    CHECK (list_type IN ('PROSPECT', 'AGENT'));
            END IF;
        END
        $$;
        """,
    ]
