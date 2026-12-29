"""
backend/db/migrations/102_phase2d_post_call_outcomes.py

Phase 2D additive schema: outcome lifecycle state and call context on
call_logs, coordinated submission audit/idempotency, event purpose/appointment
attribution/reschedule/no-show fields, and callback vocabulary extensions for
requested-callback creation and do-not-contact dismissal.

Additive and idempotent only; historical rows are not retroactively classified
as outcomes or appointments.
"""

from __future__ import annotations

MIGRATION_VERSION = 102
MIGRATION_NAME = "phase2d_post_call_outcomes"

CALL_OUTCOMES_SQL = (
    "'no_answer', 'voicemail', 'busy', 'failed', 'wrong_number', "
    "'brief_contact', 'productive_conversation', 'requested_callback', "
    "'not_interested', 'do_not_contact'"
)


def get_migration_sql() -> list[str]:
    return [
        # ── call_logs outcome lifecycle + call context ────────────────────
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS outcome_state TEXT NOT NULL DEFAULT 'not_required'",
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'call_logs_outcome_state_check'
            ) THEN
                ALTER TABLE call_logs ADD CONSTRAINT call_logs_outcome_state_check
                CHECK (outcome_state IN ('not_required', 'required', 'recorded'));
            END IF;
        END $$;
        """,
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS call_context TEXT NOT NULL DEFAULT 'direct'",
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'call_logs_call_context_check'
            ) THEN
                ALTER TABLE call_logs ADD CONSTRAINT call_logs_call_context_check
                CHECK (call_context IN ('direct', 'queue', 'adhoc', 'callback', 'inbound'));
            END IF;
        END $$;
        """,
        # Historical rows with an already-recorded outcome become recorded;
        # historical unclassified calls are not retroactively marked required.
        """
        UPDATE call_logs
        SET outcome_state = 'recorded'
        WHERE business_outcome IS NOT NULL AND outcome_state = 'not_required'
        """,
        "CREATE INDEX IF NOT EXISTS idx_call_logs_outcome_state ON call_logs(outcome_state)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_org_outcome_state "
        "ON call_logs(organization_id, outcome_state)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_call_context ON call_logs(call_context)",

        # ── Coordinated outcome submission idempotency + audit ────────────
        """
        CREATE TABLE IF NOT EXISTS call_outcome_submissions (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            call_log_id TEXT NOT NULL REFERENCES call_logs(id) ON DELETE CASCADE,
            call_sid TEXT,
            idempotency_key TEXT NOT NULL,
            submission_type TEXT NOT NULL DEFAULT 'submission'
                CHECK (submission_type IN ('submission', 'correction')),
            actor_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            business_outcome TEXT NOT NULL
                CHECK (business_outcome IN (""" + CALL_OUTCOMES_SQL + """)),
            previous_outcome TEXT,
            previous_outcome_source TEXT,
            correction_reason TEXT,
            meaningful_confirmed INTEGER NOT NULL DEFAULT 0
                CHECK (meaningful_confirmed IN (0, 1)),
            payload_json TEXT NOT NULL,
            result_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_call_outcome_submissions_idempotency "
        "ON call_outcome_submissions(COALESCE(organization_id, ''), idempotency_key)",
        "CREATE INDEX IF NOT EXISTS idx_call_outcome_submissions_call "
        "ON call_outcome_submissions(call_log_id, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_call_outcome_submissions_actor "
        "ON call_outcome_submissions(actor_operator_id, created_at DESC)",

        # ── Events: purpose, source call, booking/reschedule/no-show ──────
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS event_purpose TEXT NOT NULL DEFAULT 'follow_up'",
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'events_event_purpose_check'
            ) THEN
                ALTER TABLE events ADD CONSTRAINT events_event_purpose_check
                CHECK (event_purpose IN ('follow_up', 'appointment', 'callback'));
            END IF;
        END $$;
        """,
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS source_call_log_id TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS booked_by_operator_id TEXT "
        "REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS booked_at TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS rescheduled_at TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS reschedule_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS no_show_at TEXT",
        "ALTER TABLE events DROP CONSTRAINT IF EXISTS events_status_check",
        "ALTER TABLE events ADD CONSTRAINT events_status_check "
        "CHECK (status IN ('Pending', 'Completed', 'Canceled', 'No Show'))",
        "CREATE INDEX IF NOT EXISTS idx_events_source_call_log_id ON events(source_call_log_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_event_purpose ON events(event_purpose)",
        "CREATE INDEX IF NOT EXISTS idx_events_booked_by ON events(booked_by_operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_purpose_status_time "
        "ON events(event_purpose, status, event_time)",

        # ── Relationship status history source call linkage ───────────────
        "ALTER TABLE relationship_status_history ADD COLUMN IF NOT EXISTS source_call_log_id TEXT",
        "CREATE INDEX IF NOT EXISTS idx_relationship_status_history_source_call "
        "ON relationship_status_history(source_call_log_id)",

        # ── Callback vocabulary extensions for post-call outcomes ─────────
        "ALTER TABLE communication_obligation_sources "
        "DROP CONSTRAINT IF EXISTS communication_obligation_sources_source_role_check",
        """
        ALTER TABLE communication_obligation_sources
        ADD CONSTRAINT communication_obligation_sources_source_role_check
        CHECK (source_role IN (
            'missed_call', 'callback_attempt', 'inbound_message', 'outbound_message',
            'scheduled_event', 'resolution', 'manual', 'forwarded_call',
            'inbound_answered', 'requested_callback'
        ))
        """,
        "ALTER TABLE communication_obligations "
        "DROP CONSTRAINT IF EXISTS communication_obligations_dismissal_reason_check",
        """
        ALTER TABLE communication_obligations
        ADD CONSTRAINT communication_obligations_dismissal_reason_check
        CHECK (dismissal_reason IS NULL OR dismissal_reason IN (
            'duplicate', 'spam', 'wrong_number', 'vendor',
            'already_handled', 'no_action_required', 'other', 'do_not_contact'
        ))
        """,
    ]
