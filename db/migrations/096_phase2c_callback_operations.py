"""
backend/db/migrations/096_phase2c_callback_operations.py

Phase 2C callback operations schema:
- call-log handling classification + recording duration separation
- callback attribution/resolution/scheduling columns and constraints
- phone-level contact reservation support for unknown/shared callers
- operator call occupancy for availability routing
- expanded obligation audit/source vocabularies and legacy review reasons

Additive only; migrations 094 and 095 are never edited. Every statement is
safe to re-run.
"""

from __future__ import annotations

MIGRATION_VERSION = 96
MIGRATION_NAME = "phase2c_callback_operations"


def get_migration_sql() -> list[str]:
    return [
        # ── 1. Call classification and duration separation ─────────────────
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS recording_duration INTEGER",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS inbound_handling TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS forward_reviewed_at TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS forward_reviewed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS runtime_routing_stage TEXT",
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS inbound_primary_username TEXT",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'call_logs_inbound_handling_check'
            ) THEN
                ALTER TABLE call_logs
                ADD CONSTRAINT call_logs_inbound_handling_check
                CHECK (inbound_handling IS NULL OR inbound_handling IN (
                    'answered_employee', 'forwarded_unconfirmed',
                    'forwarded_confirmed', 'missed', 'voicemail'
                ));
            END IF;
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS idx_call_logs_inbound_handling ON call_logs(inbound_handling)",
        "CREATE INDEX IF NOT EXISTS idx_call_logs_forward_review ON call_logs(inbound_handling, created_at DESC) WHERE inbound_handling = 'forwarded_unconfirmed'",

        # ── 2. Obligation attribution/scheduling columns ───────────────────
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS first_addressed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS first_successful_contact_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS last_attempt_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS scheduled_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS resolution_channel TEXT",
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS merged_into_obligation_id TEXT REFERENCES communication_obligations(id) ON DELETE SET NULL",
        # Historical/current relationship owner relevant to the callback. Kept
        # as an explicit column so delegated work remains visible to the owner
        # and "relationship owner at call" attribution is not lost.
        "ALTER TABLE communication_obligations ADD COLUMN IF NOT EXISTS relationship_owner_id TEXT REFERENCES operators(id) ON DELETE SET NULL",
        """
        UPDATE communication_obligations o
        SET relationship_owner_id = owner.owner_operator_id
        FROM (
            SELECT o2.id,
                   CASE
                       WHEN o2.contact_type = 'agent' THEN a.owner_operator_id
                       WHEN o2.contact_type = 'buyer' THEN b.assigned_representative_id
                       WHEN o2.contact_type = 'lead' THEN COALESCE(
                           NULLIF(l.assigned_representative_id, ''), la.owner_operator_id
                       )
                       ELSE NULL
                   END AS owner_operator_id
            FROM communication_obligations o2
            LEFT JOIN agents a ON o2.contact_type = 'agent' AND a.id = o2.contact_id
            LEFT JOIN buyers b ON o2.contact_type = 'buyer' AND b.id = o2.contact_id
            LEFT JOIN leads l ON o2.contact_type = 'lead' AND l.id = o2.contact_id
            LEFT JOIN agents la ON la.id = l.agent_id
        ) owner
        WHERE o.id = owner.id
          AND o.relationship_owner_id IS NULL
          AND owner.owner_operator_id IS NOT NULL
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_relationship_owner "
        "ON communication_obligations(relationship_owner_id, state)",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'communication_obligations_resolution_channel_check'
            ) THEN
                ALTER TABLE communication_obligations
                ADD CONSTRAINT communication_obligations_resolution_channel_check
                CHECK (resolution_channel IS NULL OR resolution_channel IN (
                    'call', 'sms', 'email', 'internal', 'in_person', 'other', 'manual'
                ));
            END IF;
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_open_phone "
        "ON communication_obligations(organization_id, phone_key) "
        "WHERE kind = 'callback' AND state IN ('needs_callback', 'scheduled')",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_scheduled_due "
        "ON communication_obligations(scheduled_for) "
        "WHERE kind = 'callback' AND state = 'scheduled' AND overdue_notified_at IS NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_obligations_active_scheduled_event "
        "ON communication_obligations(scheduled_event_id) "
        "WHERE scheduled_event_id IS NOT NULL AND state = 'scheduled'",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_merged_into "
        "ON communication_obligations(merged_into_obligation_id) WHERE merged_into_obligation_id IS NOT NULL",

        # ── 3. Expand source/event/review vocabularies ─────────────────────
        """
        ALTER TABLE communication_obligation_sources
        DROP CONSTRAINT IF EXISTS communication_obligation_sources_source_role_check
        """,
        """
        ALTER TABLE communication_obligation_sources
        ADD CONSTRAINT communication_obligation_sources_source_role_check
        CHECK (source_role IN (
            'missed_call', 'callback_attempt', 'inbound_message', 'outbound_message',
            'scheduled_event', 'resolution', 'manual', 'forwarded_call',
            'inbound_answered'
        ))
        """,
        """
        ALTER TABLE communication_obligation_events
        DROP CONSTRAINT IF EXISTS communication_obligation_events_event_type_check
        """,
        """
        ALTER TABLE communication_obligation_events
        ADD CONSTRAINT communication_obligation_events_event_type_check
        CHECK (event_type IN (
            'created', 'state_changed', 'assigned', 'reassigned', 'released',
            'acknowledged', 'attempt_recorded', 'scheduled', 'rescheduled',
            'resolved', 'dismissed', 'reopened', 'source_linked',
            'notification_emitted', 'contact_associated', 'contact_corrected',
            'classification_applied', 'classification_cleared', 'schedule_cleared',
            'merged', 'forward_reviewed'
        ))
        """,
        """
        ALTER TABLE communication_legacy_review
        DROP CONSTRAINT IF EXISTS communication_legacy_review_reason_check
        """,
        """
        ALTER TABLE communication_legacy_review
        ADD CONSTRAINT communication_legacy_review_reason_check
        CHECK (reason IN (
            'legacy_list_without_missed_call',
            'legacy_list_phone_missing',
            'legacy_list_organization_missing',
            'legacy_list_ambiguous',
            'legacy_already_addressed',
            'legacy_secondary_phone_evidence',
            'legacy_conflicting_evidence'
        ))
        """,

        # ── 4. Generalize contact_reservations to support phone locks ─────
        "ALTER TABLE contact_reservations ALTER COLUMN entity_type DROP NOT NULL",
        "ALTER TABLE contact_reservations ALTER COLUMN entity_id DROP NOT NULL",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS phone_key TEXT",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS purpose TEXT NOT NULL DEFAULT 'contact'",
        "ALTER TABLE contact_reservations ADD COLUMN IF NOT EXISTS obligation_id TEXT REFERENCES communication_obligations(id) ON DELETE SET NULL",
        "ALTER TABLE contact_reservations DROP CONSTRAINT IF EXISTS contact_reservations_entity_type_check",
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'contact_reservations_subject_check'
            ) THEN
                ALTER TABLE contact_reservations
                ADD CONSTRAINT contact_reservations_subject_check
                CHECK (
                    (entity_type IN ('lead', 'agent', 'buyer') AND entity_id IS NOT NULL)
                    OR (entity_type IS NULL AND entity_id IS NULL AND phone_key IS NOT NULL)
                );
            END IF;
        END $$;
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'contact_reservations_purpose_check'
            ) THEN
                ALTER TABLE contact_reservations
                ADD CONSTRAINT contact_reservations_purpose_check
                CHECK (purpose IN ('contact', 'campaign', 'callback', 'inbound', 'direct'));
            END IF;
        END $$;
        """,
        # Backfill phone keys on reservations that are still active.
        """
        UPDATE contact_reservations cr
        SET phone_key = x.phone_key
        FROM (
            SELECT cr2.id,
                   CASE cr2.entity_type
                       WHEN 'lead' THEN l.owner_phone_key
                       WHEN 'agent' THEN a.phone_key
                       WHEN 'buyer' THEN b.phone_key
                   END AS phone_key
            FROM contact_reservations cr2
            LEFT JOIN leads l ON cr2.entity_type = 'lead' AND l.id = cr2.entity_id
            LEFT JOIN agents a ON cr2.entity_type = 'agent' AND a.id = cr2.entity_id
            LEFT JOIN buyers b ON cr2.entity_type = 'buyer' AND b.id = cr2.entity_id
            WHERE cr2.status = 'active' AND cr2.phone_key IS NULL
        ) x
        WHERE cr.id = x.id AND x.phone_key IS NOT NULL
        """,
        # If historical duplicates exist for the same phone, keep the oldest
        # active reservation and release newer duplicates before the unique index.
        """
        UPDATE contact_reservations cr
        SET status = 'released',
            released_at = COALESCE(released_at, TO_CHAR(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')),
            release_reason = 'duplicate_phone_reservation_migration'
        WHERE cr.id IN (
            SELECT id FROM (
                SELECT cr2.id,
                       ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(cr2.organization_id, ''), cr2.phone_key
                           ORDER BY cr2.acquired_at ASC, cr2.id ASC
                       ) AS rn
                FROM contact_reservations cr2
                WHERE cr2.status = 'active' AND cr2.phone_key IS NOT NULL
            ) ranked
            WHERE rn > 1
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_contact_reservations_active_phone "
        "ON contact_reservations(COALESCE(organization_id, ''), phone_key) "
        "WHERE status = 'active' AND phone_key IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_phone "
        "ON contact_reservations(phone_key, status)",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_obligation "
        "ON contact_reservations(obligation_id) WHERE obligation_id IS NOT NULL",

        # ── 5. Operator call occupancy for availability routing ───────────
        """
        CREATE TABLE IF NOT EXISTS operator_call_occupancy (
            operator_id TEXT PRIMARY KEY REFERENCES operators(id) ON DELETE CASCADE,
            organization_id TEXT,
            call_sid TEXT NOT NULL,
            direction TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
            occupied_at TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_operator_call_occupancy_call_sid "
        "ON operator_call_occupancy(call_sid)",
        "CREATE INDEX IF NOT EXISTS idx_operator_call_occupancy_expiry "
        "ON operator_call_occupancy(expires_at)",

        # ── 6. Intake exception admin alert index ─────────────────────────
        "CREATE INDEX IF NOT EXISTS idx_comm_intake_exceptions_org_status "
        "ON communication_intake_exceptions(organization_id, status, created_at DESC)",
    ]
