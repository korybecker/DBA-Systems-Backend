"""
backend/db/migrations/055_integrity_indexes.py

Migration 055: schema & data-integrity hotfixes (PR 1 of the CRM audit).

Closes the pure schema/vocabulary defects that do not require touching
concurrency code:

  1. agents.list_id DDL gap — the column is written/filtered by
     agents/service.py but was never declared in DDL, so it is absent on a
     freshly bootstrapped database. (The inline baseline in db/connection.py
     also adds it so a fresh DB has it before migrations run.)
  2. SARGable phone lookups — expression indexes matching the *exact* parsed
     expression the inbound-SMS / inbound-call / Meta-ingest / public-signup
     queries already use, so those hot paths stop sequential-scanning. These
     are the interim hotfix; PR 4 replaces them with persisted GENERATED
     STORED key columns, so do not build downstream code on top of them.
  3. Auth-index — the per-request LOWER(username) = LOWER($1) operator reload
     (core/deps.py) defeats the username UNIQUE index on every authenticated
     request; mirror the same pattern for LOWER(email).
  4. Composite indexes for the real filter+sort combinations the app runs.
  5. Idempotency-supporting schema used by PR 2: marketing_sends.claimed_at,
     a partial unique index gating one active blast per lead, and a partial
     unique index preventing double-materialized recurrence occurrences.

Every statement is safely re-runnable: all DDL uses IF NOT EXISTS and the
dedupe pre-steps are guarded UPDATE/DELETE that change nothing on a second run.
"""

from __future__ import annotations

MIGRATION_VERSION = 55
MIGRATION_NAME = "integrity_indexes"


def get_migration_sql() -> list[str]:
    return [
        # ======================================================================
        # 1. agents.list_id — the undeclared column
        # ======================================================================
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS list_id TEXT REFERENCES campaign_lists(id)",
        "CREATE INDEX IF NOT EXISTS idx_agents_list_id ON agents(list_id)",

        # ======================================================================
        # 2. SARGable phone lookups (interim expression indexes)
        #
        # The literal text must match the queries character-for-character (the
        # same regex, the same 'g' flag): an expression index is only used when
        # the predicate parses to the same expression. Reformatting either side
        # silently falls back to a sequential scan.
        # ======================================================================
        r"""
        CREATE INDEX IF NOT EXISTS idx_leads_owner_phone_key
          ON leads (right(regexp_replace(owner_phone, '\D', '', 'g'), 10))
        """,
        r"""
        CREATE INDEX IF NOT EXISTS idx_agents_phone_key
          ON agents (right(regexp_replace(phone, '\D', '', 'g'), 10))
        """,
        r"""
        CREATE INDEX IF NOT EXISTS idx_buyers_phone_key
          ON buyers (right(regexp_replace(phone, '\D', '', 'g'), 10))
        """,
        r"""
        CREATE INDEX IF NOT EXISTS idx_sms_conversations_phone_key
          ON sms_conversations (right(regexp_replace(contact_phone, '\D', '', 'g'), 10))
        """,

        # ======================================================================
        # 3. Auth-index — the LOWER() operator lookups
        # ======================================================================
        "CREATE INDEX IF NOT EXISTS idx_operators_username_lower ON operators (LOWER(username))",
        "CREATE INDEX IF NOT EXISTS idx_operators_email_lower    ON operators (LOWER(email))",

        # ======================================================================
        # 4. Composite indexes for real filter + sort combinations
        # ======================================================================
        # Leads list/board: org + soft-delete + stage, ordered created_at DESC.
        "CREATE INDEX IF NOT EXISTS idx_leads_org_stage_created "
        "ON leads (organization_id, deleted_at, kanban_stage, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_leads_org_created "
        "ON leads (organization_id, deleted_at, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_leads_draft_sent_at ON leads (draft_sent_at)",
        "CREATE INDEX IF NOT EXISTS idx_leads_verbal_offer_given_at ON leads (verbal_offer_given_at)",
        "CREATE INDEX IF NOT EXISTS idx_leads_documenso_document_id ON leads (documenso_document_id)",
        "CREATE INDEX IF NOT EXISTS idx_leads_address ON leads (address)",

        # call_logs: analytics/team scoping + the leads/agents LATERAL aggregates.
        "CREATE INDEX IF NOT EXISTS idx_call_logs_operator_created "
        "ON call_logs (operator_id, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_created ON call_logs (created_at)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_lead_dir_created "
        "ON call_logs (lead_id, direction, created_at DESC)",

        # agents: dialer list filter + default/rotation order.
        "CREATE INDEX IF NOT EXISTS idx_agents_last_contacted_at ON agents (last_contacted_at)",

        # events: agenda/analytics.
        "CREATE INDEX IF NOT EXISTS idx_events_operator_id ON events (operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_status ON events (status)",
        "CREATE INDEX IF NOT EXISTS idx_events_created_at ON events (created_at)",

        # Funnel audit tables (team stats).
        "CREATE INDEX IF NOT EXISTS idx_stage_history_operator "
        "ON lead_stage_history (operator_id, changed_at)",
        "CREATE INDEX IF NOT EXISTS idx_agent_status_operator "
        "ON agent_status_history (operator_id, changed_at)",

        # Analytics sms_sent / sms_failed.
        "CREATE INDEX IF NOT EXISTS idx_message_logs_status ON message_logs (status)",
        "CREATE INDEX IF NOT EXISTS idx_message_logs_operator ON message_logs (operator_id)",

        # Buyer suppression / market lookups.
        "CREATE INDEX IF NOT EXISTS idx_buyers_email_lower ON buyers (LOWER(email))",
        "CREATE INDEX IF NOT EXISTS idx_buyer_markets_state_city "
        "ON buyer_markets (state, LOWER(city))",

        # ======================================================================
        # 5. Idempotency-supporting schema (used by PR 2)
        # ======================================================================

        # 5a. marketing_sends.claimed_at — PR 2 claims each send atomically
        # before dispatch. A claim column avoids altering the existing status
        # CHECK constraint.
        "ALTER TABLE marketing_sends ADD COLUMN IF NOT EXISTS claimed_at TEXT",

        # 5b. blast_queue: only one pending/in_progress blast per lead. The
        # docstring of migration 017 documents this as the idempotency gate,
        # but nothing enforced it at the DB level — two concurrent Documenso
        # completions could both insert a pending blast. Resolve pre-existing
        # duplicates (keep the newest) first so the unique index can build.
        """
        UPDATE blast_queue SET status = 'failed', error = 'deduped: superseded active blast'
        WHERE id IN (
            SELECT id FROM (
                SELECT id, ROW_NUMBER() OVER (PARTITION BY lead_id ORDER BY created_at DESC) AS rn
                FROM blast_queue
                WHERE status IN ('pending', 'in_progress') AND lead_id IS NOT NULL
            ) t WHERE t.rn > 1
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_blast_queue_active_lead
          ON blast_queue(lead_id)
          WHERE status IN ('pending', 'in_progress') AND lead_id IS NOT NULL
        """,

        # 5c. events recurrence uniqueness: lazy expansion is a read-then-insert
        # with no unique guard, so concurrent reads can double-insert an
        # occurrence. Keep the earliest row per (recurrence_id, occurrence date)
        # so the partial unique index can build.
        """
        DELETE FROM events a USING events b
        WHERE a.recurrence_id = b.recurrence_id
          AND a.recurrence_occurrence_date = b.recurrence_occurrence_date
          AND a.created_at > b.created_at
          AND a.recurrence_id IS NOT NULL AND a.recurrence_occurrence_date IS NOT NULL
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_events_recurrence_occurrence_unique
          ON events(recurrence_id, recurrence_occurrence_date)
          WHERE recurrence_id IS NOT NULL AND recurrence_occurrence_date IS NOT NULL
        """,
    ]
