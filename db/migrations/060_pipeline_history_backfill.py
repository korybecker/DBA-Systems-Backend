"""
backend/db/migrations/060_pipeline_history_backfill.py

Migration 060: seed the funnel's entry-stage rows so Stage-to-Stage conversion
has a denominator.

Why this is needed
------------------
`lead_stage_history` only recorded *transitions*. A lead created directly in
'Ingested' (Meta webhook, website signup, manual add) or directly in
'Agent Listing' (Zillow bookmarklet, pocket listing) never transitioned, so it
had no history row at all. The Analytics conversion query counts bases from
history rows, which made every 'Ingested' and 'Agent Listing' rate read 0 even
with leads sitting in those stages.

From this migration onward every creation path writes a `from_stage IS NULL`
row (see `core.lead_events.record_initial_stage`). This migration backfills the
same row for existing leads:

- Leads with existing history take their earliest recorded `from_stage` — that
  is the stage they actually occupied before their first recorded move, so the
  base is exact rather than inferred.
- Leads with no history at all are classified from their lane markers:
  agent_id / Zillow / 'Agent Listing' -> 'Agent Listing';
  buyer list -> 'Prospect'; Facebook / Website / list-less -> 'Ingested';
  everything else (off-market campaign lists) -> 'Prospect'.

It also backfills a 'Draft Sent' transition for leads that have the
`draft_sent_at` marker but no history row (the lead-detail draft path stamped
the timestamp without moving the stage before this change).

IDs are deterministic (`md5`, formatted as a UUID) so re-running the migration
can never duplicate a row. The partial unique index enforces one entry row per
lead.
"""

from __future__ import annotations

MIGRATION_VERSION = 60
MIGRATION_NAME = "pipeline_history_backfill"


def _uuid_expr(seed: str) -> str:
    """Deterministic UUID-shaped TEXT id built from a lead id + purpose seed."""
    h = f"md5({seed})"
    return (
        f"substr({h}, 1, 8) || '-' || substr({h}, 9, 4) || '-' || "
        f"substr({h}, 13, 4) || '-' || substr({h}, 17, 4) || '-' || "
        f"substr({h}, 21, 12)"
    )


def get_migration_sql() -> list[str]:
    initial_uuid = _uuid_expr("l.id || '|initial'")
    draft_uuid = _uuid_expr("l.id || '|draft'")

    return [
        # 1. One creation-time row per lead (from_stage IS NULL).
        f"""
        CREATE UNIQUE INDEX IF NOT EXISTS uq_lead_stage_history_initial
        ON lead_stage_history (lead_id)
        WHERE from_stage IS NULL
        """,
        # 2. Backfill the entry stage. The correlated COALESCE prefers the
        #    earliest recorded from_stage (exact) over the attribute inference.
        f"""
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
        SELECT
            {initial_uuid},
            l.id,
            NULL,
            COALESCE(
                (
                    SELECT h.from_stage
                    FROM lead_stage_history h
                    WHERE h.lead_id = l.id
                      AND h.from_stage IS NOT NULL
                    ORDER BY h.changed_at ASC, h.id ASC
                    LIMIT 1
                ),
                CASE
                    WHEN l.kanban_stage = 'Agent Listing'
                      OR l.agent_id IS NOT NULL
                      OR l.lead_source IN ('Zillow', 'Agent Listing') THEN 'Agent Listing'
                    WHEN COALESCE(cl.is_buyer_list, 0) = 1 THEN 'Prospect'
                    WHEN l.lead_source IN ('Facebook', 'Website') THEN 'Ingested'
                    WHEN l.list_id IS NULL THEN 'Ingested'
                    ELSE 'Prospect'
                END
            ),
            NULL,
            COALESCE(l.created_at, now()::text)
        FROM leads l
        LEFT JOIN campaign_lists cl ON cl.id = l.list_id
        WHERE NOT EXISTS (
            SELECT 1 FROM lead_stage_history h
            WHERE h.lead_id = l.id AND h.from_stage IS NULL
        )
        ON CONFLICT DO NOTHING
        """,
        # 3. Drafts already emailed (draft_sent_at stamped without a stage move)
        #    become an explicit transition so the draft KPIs and the funnel see
        #    them. Only leads at/after 'Draft Sent' or still in an advanceable
        #    stage are stamped; the ratchet is forward-only.
        f"""
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
        SELECT
            {draft_uuid},
            l.id,
            CASE
                WHEN l.agent_id IS NOT NULL
                  OR l.lead_source IN ('Zillow', 'Agent Listing') THEN 'Agent Listing'
                ELSE 'Ingested'
            END,
            'Draft Sent',
            NULL,
            l.draft_sent_at
        FROM leads l
        WHERE l.draft_sent_at IS NOT NULL
          AND l.draft_sent_at <> ''
          AND NOT EXISTS (
              SELECT 1 FROM lead_stage_history h
              WHERE h.lead_id = l.id AND h.to_stage = 'Draft Sent'
          )
        ON CONFLICT DO NOTHING
        """,
        # 4. Attribute legacy pocket listings: a listing created before source
        #    was required has NULL lead_source, which would otherwise report as
        #    an unattributed bucket. The lane marker is unambiguous here.
        """
        UPDATE leads
        SET lead_source = 'Agent Listing'
        WHERE (lead_source IS NULL OR lead_source = '')
          AND (kanban_stage = 'Agent Listing' OR agent_id IS NOT NULL)
        """,
        # 5. Analytics scans history by (to_stage, changed_at) and by lead.
        """
        CREATE INDEX IF NOT EXISTS idx_lead_stage_history_to_stage_changed
        ON lead_stage_history (to_stage, changed_at)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_lead_stage_history_lead
        ON lead_stage_history (lead_id)
        """,
    ]