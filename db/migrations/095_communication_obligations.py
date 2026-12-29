"""
backend/db/migrations/095_communication_obligations.py

Migration 095: Phase 2A shared communication obligations, audit, notes, and
conservative legacy callback-list backfill.

Why:
- Outstanding communication work must be independent of campaign membership
  and historical call records. One open callback obligation per organization,
  normalized caller number, and contact context groups repeated missed calls
  while preserving every underlying call.
- Messages keep sms_conversations as the single responsibility source; a
  message_response obligation links the conversation and never duplicates its
  assignee.
- Phase 2A prepares assignment/resolution/audit infrastructure without
  activating runtime obligation creation, callback routing, or new dialing
  behavior. The only obligations created here come from a conservative,
  idempotent backfill of legacy callback-list entries with reliable missed-call
  evidence.

What this migration does:
- Creates communication_obligations, obligation sources, append-only event
  audit, communication notes, and a legacy review queue.
- Backfills obligations only when a callback-list contact has a missed inbound
  call not demonstrably addressed afterward. Ambiguous entries are preserved
  in communication_legacy_review; addressed entries are skipped; Call Again and
  Texted Back lists are untouched.

Head: 094.
"""

from __future__ import annotations

MIGRATION_VERSION = 95
MIGRATION_NAME = "095_communication_obligations"

NOW_SQL = (
    "TO_CHAR(clock_timestamp() AT TIME ZONE 'UTC', "
    "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')"
)


def get_migration_sql() -> list[str]:
    return [
        # ── Shared obligations ─────────────────────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS communication_obligations (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            kind TEXT NOT NULL CHECK (kind IN ('callback', 'message_response')),
            channel TEXT NOT NULL CHECK (channel IN ('call', 'sms')),
            state TEXT NOT NULL,
            phone_key TEXT NOT NULL,
            context_key TEXT NOT NULL DEFAULT '',
            contact_type TEXT CHECK (contact_type IS NULL OR contact_type IN ('agent', 'buyer', 'lead')),
            contact_id TEXT,
            conversation_id TEXT REFERENCES sms_conversations(id) ON DELETE SET NULL,
            origin TEXT NOT NULL CHECK (origin IN (
                'missed_inbound_call', 'requested_callback', 'employee_created',
                'legacy_callback_list', 'inbound_message'
            )),
            legacy_source_list_id TEXT,
            assigned_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            assignment_source TEXT CHECK (assignment_source IS NULL OR assignment_source IN (
                'relationship_owner', 'assigned_representative', 'manual', 'delegated', 'queue', 'system'
            )),
            assigned_at TEXT,
            assigned_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            first_required_attention_at TEXT NOT NULL,
            acknowledged_at TEXT,
            acknowledged_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            first_addressed_at TEXT,
            first_successful_contact_at TEXT,
            last_activity_at TEXT,
            source_count INTEGER NOT NULL DEFAULT 0 CHECK (source_count >= 0),
            first_source_at TEXT,
            last_source_at TEXT,
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            last_attempt_at TEXT,
            scheduled_event_id TEXT REFERENCES events(id) ON DELETE SET NULL,
            scheduled_for TEXT,
            overdue_notified_at TEXT,
            resolved_at TEXT,
            resolved_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            resolution_reason TEXT,
            dismissed_at TEXT,
            dismissed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            dismissal_reason TEXT CHECK (dismissal_reason IS NULL OR dismissal_reason IN (
                'duplicate', 'spam', 'wrong_number', 'vendor',
                'already_handled', 'no_action_required', 'other'
            )),
            dismissal_notes TEXT,
            reopened_count INTEGER NOT NULL DEFAULT 0 CHECK (reopened_count >= 0),
            last_reopened_at TEXT,
            created_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            CHECK (
                (kind = 'callback' AND channel = 'call'
                 AND state IN ('needs_callback', 'scheduled', 'resolved', 'dismissed'))
                OR
                (kind = 'message_response' AND channel = 'sms'
                 AND state IN ('needs_response', 'awaiting_reply', 'resolved', 'dismissed'))
            ),
            CHECK (kind <> 'message_response' OR conversation_id IS NOT NULL),
            CHECK (kind <> 'message_response' OR assigned_operator_id IS NULL),
            CHECK (state <> 'resolved' OR resolved_at IS NOT NULL),
            CHECK (state <> 'dismissed' OR (dismissed_at IS NOT NULL AND dismissal_reason IS NOT NULL)),
            CHECK (dismissal_reason <> 'other' OR LENGTH(BTRIM(COALESCE(dismissal_notes, ''))) > 0),
            CHECK (state <> 'scheduled' OR scheduled_event_id IS NOT NULL OR scheduled_for IS NOT NULL)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_org_state "
        "ON communication_obligations(organization_id, state)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_org_phone "
        "ON communication_obligations(organization_id, phone_key)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_assigned "
        "ON communication_obligations(assigned_operator_id, state)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_contact "
        "ON communication_obligations(contact_type, contact_id)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_conversation "
        "ON communication_obligations(conversation_id)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_first_attention "
        "ON communication_obligations(first_required_attention_at)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligations_activity "
        "ON communication_obligations(last_activity_at DESC)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_obligations_open_callback "
        "ON communication_obligations(organization_id, phone_key, context_key) "
        "WHERE kind = 'callback' AND state IN ('needs_callback', 'scheduled')",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_obligations_open_message "
        "ON communication_obligations(organization_id, conversation_id) "
        "WHERE kind = 'message_response' AND state IN ('needs_response', 'awaiting_reply')",

        # ── Evidence linking underlying communications ────────────────────
        """
        CREATE TABLE IF NOT EXISTS communication_obligation_sources (
            id TEXT PRIMARY KEY,
            obligation_id TEXT NOT NULL
                REFERENCES communication_obligations(id) ON DELETE CASCADE,
            organization_id TEXT NOT NULL,
            source_type TEXT NOT NULL
                CHECK (source_type IN ('call_log', 'sms_message', 'event', 'legacy_list_entry', 'manual')),
            source_id TEXT NOT NULL,
            source_role TEXT NOT NULL
                CHECK (source_role IN (
                    'missed_call', 'callback_attempt', 'inbound_message', 'outbound_message',
                    'scheduled_event', 'resolution', 'manual'
                )),
            occurred_at TEXT,
            linked_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_obligation_sources_obligation "
        "ON communication_obligation_sources(obligation_id)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligation_sources_source "
        "ON communication_obligation_sources(source_type, source_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_obligation_sources_source "
        "ON communication_obligation_sources(source_type, source_id, source_role)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_obligation_sources_obligation_source "
        "ON communication_obligation_sources(obligation_id, source_type, source_id, source_role)",

        # ── Append-only transition/assignment/resolution audit ────────────
        """
        CREATE TABLE IF NOT EXISTS communication_obligation_events (
            id TEXT PRIMARY KEY,
            obligation_id TEXT NOT NULL
                REFERENCES communication_obligations(id) ON DELETE CASCADE,
            organization_id TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (event_type IN (
                'created', 'state_changed', 'assigned', 'reassigned', 'released',
                'acknowledged', 'attempt_recorded', 'scheduled', 'rescheduled',
                'resolved', 'dismissed', 'reopened', 'source_linked',
                'notification_emitted'
            )),
            from_state TEXT,
            to_state TEXT,
            actor_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            previous_assignee_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            new_assignee_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            source_type TEXT,
            source_id TEXT,
            reason TEXT,
            metadata TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_obligation_events_obligation "
        "ON communication_obligation_events(obligation_id, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_comm_obligation_events_org "
        "ON communication_obligation_events(organization_id, created_at DESC)",

        # ── Conservative legacy review queue ──────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS communication_legacy_review (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            legacy_list_id TEXT NOT NULL,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('agent', 'buyer', 'lead')),
            entity_id TEXT NOT NULL,
            contact_name TEXT,
            contact_phone TEXT,
            latest_missed_at TEXT,
            last_addressed_at TEXT,
            reason TEXT NOT NULL CHECK (reason IN (
                'legacy_list_without_missed_call',
                'legacy_list_phone_missing',
                'legacy_list_organization_missing',
                'legacy_list_ambiguous'
            )),
            evidence TEXT,
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'converted', 'dismissed')),
            reviewed_by_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            reviewed_at TEXT,
            obligation_id TEXT REFERENCES communication_obligations(id) ON DELETE SET NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_legacy_review_org_status "
        "ON communication_legacy_review(organization_id, status)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_comm_legacy_review_entry "
        "ON communication_legacy_review("
        "COALESCE(organization_id, ''), legacy_list_id, entity_type, entity_id, reason)",

        # ── Append-only communication notes ───────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS communication_notes (
            id TEXT PRIMARY KEY,
            organization_id TEXT NOT NULL,
            author_operator_id TEXT REFERENCES operators(id) ON DELETE SET NULL,
            body TEXT NOT NULL CHECK (LENGTH(BTRIM(body)) > 0),
            call_log_id TEXT REFERENCES call_logs(id) ON DELETE SET NULL,
            conversation_id TEXT REFERENCES sms_conversations(id) ON DELETE SET NULL,
            obligation_id TEXT REFERENCES communication_obligations(id) ON DELETE SET NULL,
            contact_type TEXT CHECK (contact_type IS NULL OR contact_type IN ('agent', 'buyer', 'lead')),
            contact_id TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_comm_notes_org_created "
        "ON communication_notes(organization_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_comm_notes_call "
        "ON communication_notes(call_log_id)",
        "CREATE INDEX IF NOT EXISTS idx_comm_notes_conversation "
        "ON communication_notes(conversation_id)",
        "CREATE INDEX IF NOT EXISTS idx_comm_notes_obligation "
        "ON communication_notes(obligation_id)",

        # ── Conservative legacy callback-list backfill ────────────────────
        f"""
        WITH legacy_candidates AS (
            SELECT
                'agent'::TEXT AS entity_type,
                a.id AS entity_id,
                a.organization_id,
                a.full_name AS contact_name,
                a.phone AS contact_phone,
                a.owner_operator_id AS owner_candidate,
                'relationship_owner'::TEXT AS owner_source,
                'agent-callbacks-list'::TEXT AS legacy_list_id
            FROM agents a
            WHERE a.deleted_at IS NULL
              AND a.list_id = 'agent-callbacks-list'

            UNION ALL

            SELECT
                'buyer'::TEXT,
                b.id,
                b.organization_id,
                b.full_name,
                b.phone,
                b.assigned_representative_id,
                'assigned_representative'::TEXT,
                'buyer-callbacks-list'::TEXT
            FROM buyers b
            WHERE b.deleted_at IS NULL
              AND b.list_id = 'buyer-callbacks-list'

            UNION ALL

            SELECT
                'lead'::TEXT,
                l.id,
                l.organization_id,
                COALESCE(NULLIF(l.owner_name, ''), l.address),
                l.owner_phone,
                COALESCE(l.assigned_representative_id, la.owner_operator_id),
                CASE
                    WHEN l.assigned_representative_id IS NOT NULL
                    THEN 'assigned_representative'::TEXT
                    ELSE 'relationship_owner'::TEXT
                END,
                CASE
                    WHEN l.list_id = 'prospect-callbacks-unknown-list'
                    THEN 'prospect-callbacks-unknown-list'::TEXT
                    ELSE 'prospect-callbacks-list'::TEXT
                END
            FROM leads l
            LEFT JOIN agents la ON la.id = l.agent_id AND la.deleted_at IS NULL
            WHERE l.deleted_at IS NULL
              AND l.list_id IN ('prospect-callbacks-list', 'prospect-callbacks-unknown-list')
        ),
        candidate_phones AS (
            SELECT
                lc.*,
                CASE
                    WHEN LENGTH(REGEXP_REPLACE(COALESCE(lc.contact_phone, ''), '[^0-9]', '', 'g')) >= 10
                    THEN RIGHT(REGEXP_REPLACE(COALESCE(lc.contact_phone, ''), '[^0-9]', '', 'g'), 10)
                    ELSE NULL
                END AS phone_key,
                CASE
                    WHEN lc.owner_candidate IS NOT NULL
                     AND EXISTS (
                        SELECT 1 FROM operators o
                        WHERE o.id = lc.owner_candidate
                          AND o.organization_id = lc.organization_id
                          AND o.is_active = 1
                          AND o.deleted_at IS NULL
                     )
                    THEN lc.owner_candidate
                    ELSE NULL
                END AS assignee
            FROM legacy_candidates lc
        ),
        missed_calls AS (
            SELECT 'agent'::TEXT AS entity_type, cl.agent_id AS entity_id,
                   cl.id AS call_id, cl.created_at, cl.organization_id
            FROM call_logs cl
            WHERE cl.agent_id IS NOT NULL
              AND cl.direction = 'inbound'
              AND (
                cl.provider_status = 'missed'
                OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
              )
            UNION ALL
            SELECT 'buyer'::TEXT, cl.buyer_id, cl.id, cl.created_at, cl.organization_id
            FROM call_logs cl
            WHERE cl.buyer_id IS NOT NULL
              AND cl.direction = 'inbound'
              AND (
                cl.provider_status = 'missed'
                OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
              )
            UNION ALL
            SELECT 'lead'::TEXT, cl.lead_id, cl.id, cl.created_at, cl.organization_id
            FROM call_logs cl
            WHERE cl.lead_id IS NOT NULL
              AND cl.direction = 'inbound'
              AND (
                cl.provider_status = 'missed'
                OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
              )
        ),
        addressed_calls AS (
            SELECT 'agent'::TEXT AS entity_type, cl.agent_id AS entity_id, cl.created_at AS addressed_at
            FROM call_logs cl
            WHERE cl.agent_id IS NOT NULL
              AND NOT (
                cl.direction = 'inbound'
                AND (
                    cl.provider_status = 'missed'
                    OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
                )
              )
              AND (
                COALESCE(cl.duration, 0) > 0
                OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed')
                OR COALESCE(cl.meaningful_interaction, 0) = 1
              )
            UNION ALL
            SELECT 'buyer'::TEXT, cl.buyer_id, cl.created_at
            FROM call_logs cl
            WHERE cl.buyer_id IS NOT NULL
              AND NOT (
                cl.direction = 'inbound'
                AND (
                    cl.provider_status = 'missed'
                    OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
                )
              )
              AND (
                COALESCE(cl.duration, 0) > 0
                OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed')
                OR COALESCE(cl.meaningful_interaction, 0) = 1
              )
            UNION ALL
            SELECT 'lead'::TEXT, cl.lead_id, cl.created_at
            FROM call_logs cl
            WHERE cl.lead_id IS NOT NULL
              AND NOT (
                cl.direction = 'inbound'
                AND (
                    cl.provider_status = 'missed'
                    OR COALESCE(cl.disposition, '') IN ('missed', 'busy')
                )
              )
              AND (
                COALESCE(cl.duration, 0) > 0
                OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed')
                OR COALESCE(cl.meaningful_interaction, 0) = 1
              )
        ),
        meaningful_activity AS (
            SELECT entity_type, entity_id, occurred_at AS addressed_at
            FROM contact_meaningful_interactions
            WHERE entity_type IN ('agent', 'buyer', 'lead')
        ),
        last_addressed AS (
            SELECT entity_type, entity_id, MAX(addressed_at) AS addressed_at
            FROM (
                SELECT * FROM addressed_calls
                UNION ALL
                SELECT * FROM meaningful_activity
            ) activity
            GROUP BY entity_type, entity_id
        ),
        missed_summary AS (
            SELECT entity_type, entity_id,
                   MIN(created_at) AS first_missed_at,
                   MAX(created_at) AS last_missed_at,
                   COUNT(*)::INTEGER AS missed_count
            FROM missed_calls
            GROUP BY entity_type, entity_id
        ),
        classified AS (
            SELECT
                cp.*,
                ms.first_missed_at,
                ms.last_missed_at,
                ms.missed_count,
                la.addressed_at AS last_addressed_at,
                CASE
                    WHEN cp.organization_id IS NULL THEN 'legacy_list_organization_missing'
                    WHEN ms.last_missed_at IS NULL THEN 'legacy_list_without_missed_call'
                    WHEN la.addressed_at IS NOT NULL AND la.addressed_at > ms.last_missed_at THEN NULL
                    WHEN cp.phone_key IS NULL THEN 'legacy_list_phone_missing'
                    ELSE NULL
                END AS review_reason
            FROM candidate_phones cp
            LEFT JOIN missed_summary ms
              ON ms.entity_type = cp.entity_type AND ms.entity_id = cp.entity_id
            LEFT JOIN last_addressed la
              ON la.entity_type = cp.entity_type AND la.entity_id = cp.entity_id
        ),
        open_obligations AS (
            SELECT
                c.*,
                CASE
                    WHEN c.last_addressed_at IS NOT NULL
                    THEN c.last_addressed_at
                    ELSE ''::TEXT
                END AS cutoff_at
            FROM classified c
            WHERE c.review_reason IS NULL
        ),
        open_calls AS (
            SELECT oo.*, mc.call_id, mc.created_at AS call_at
            FROM open_obligations oo
            JOIN missed_calls mc
              ON mc.entity_type = oo.entity_type
             AND mc.entity_id = oo.entity_id
             AND mc.created_at > oo.cutoff_at
        ),
        obligation_rows AS (
            SELECT
                oo.entity_type,
                oo.entity_id,
                oo.organization_id,
                oo.contact_name,
                oo.phone_key,
                oo.legacy_list_id,
                oo.assignee,
                oo.owner_source,
                MIN(oc.call_at) AS first_missed_at,
                MAX(oc.call_at) AS last_missed_at,
                COUNT(*)::INTEGER AS open_missed_count
            FROM open_obligations oo
            JOIN open_calls oc
              ON oc.entity_type = oo.entity_type AND oc.entity_id = oo.entity_id
            GROUP BY
                oo.entity_type, oo.entity_id, oo.organization_id, oo.contact_name,
                oo.phone_key, oo.legacy_list_id, oo.assignee, oo.owner_source
        ),
        inserted AS (
            INSERT INTO communication_obligations (
                id, organization_id, kind, channel, state, phone_key, context_key,
                contact_type, contact_id, origin, legacy_source_list_id,
                assigned_operator_id, assignment_source, assigned_at,
                first_required_attention_at, last_activity_at,
                source_count, first_source_at, last_source_at,
                attempt_count, created_at, updated_at
            )
            SELECT
                'obl-legacy-' || MD5(
                    organization_id || '|' || phone_key || '|' ||
                    entity_type || ':' || entity_id
                ),
                organization_id,
                'callback',
                'call',
                'needs_callback',
                phone_key,
                entity_type || ':' || entity_id,
                entity_type,
                entity_id,
                'legacy_callback_list',
                legacy_list_id,
                assignee,
                CASE WHEN assignee IS NOT NULL THEN owner_source ELSE NULL END,
                CASE WHEN assignee IS NOT NULL THEN {NOW_SQL} ELSE NULL END,
                first_missed_at,
                last_missed_at,
                open_missed_count,
                first_missed_at,
                last_missed_at,
                0,
                {NOW_SQL},
                {NOW_SQL}
            FROM obligation_rows
            ON CONFLICT DO NOTHING
            RETURNING id, organization_id, context_key, created_at
        )
        INSERT INTO communication_obligation_sources (
            id, obligation_id, organization_id, source_type, source_id,
            source_role, occurred_at, linked_by_operator_id, created_at
        )
        SELECT
            'oblsrc-' || MD5(
                i.id || '|call_log|' || oc.call_id || '|missed_call'
            ),
            i.id,
            i.organization_id,
            'call_log',
            oc.call_id,
            'missed_call',
            oc.call_at,
            NULL,
            {NOW_SQL}
        FROM inserted i
        JOIN open_calls oc
          ON i.context_key = oc.entity_type || ':' || oc.entity_id
         AND i.organization_id = oc.organization_id
        ON CONFLICT DO NOTHING
        """,
        f"""
        WITH created_obligations AS (
            SELECT id, organization_id
            FROM communication_obligations
            WHERE origin = 'legacy_callback_list'
              AND NOT EXISTS (
                SELECT 1 FROM communication_obligation_events e
                WHERE e.obligation_id = communication_obligations.id
                  AND e.event_type = 'created'
              )
        )
        INSERT INTO communication_obligation_events (
            id, obligation_id, organization_id, event_type, from_state, to_state,
            actor_operator_id, previous_assignee_operator_id, new_assignee_operator_id,
            source_type, source_id, reason, metadata, created_at
        )
        SELECT
            'oblevent-' || MD5(co.id || '|created'),
            co.id,
            co.organization_id,
            'created',
            NULL,
            'needs_callback',
            NULL,
            NULL,
            NULL,
            'legacy_list_entry',
            co.id,
            'legacy_callback_list_backfill',
            '{{"origin":"legacy_callback_list","phase":"2A"}}',
            {NOW_SQL}
        FROM created_obligations co
        ON CONFLICT DO NOTHING
        """,
        # Review rows for entries that cannot be converted safely. Addressed
        # entries have review_reason NULL and are intentionally skipped.
        f"""
        WITH legacy_candidates AS (
            SELECT
                'agent'::TEXT AS entity_type,
                a.id AS entity_id,
                a.organization_id,
                a.full_name AS contact_name,
                a.phone AS contact_phone,
                'agent-callbacks-list'::TEXT AS legacy_list_id
            FROM agents a
            WHERE a.deleted_at IS NULL AND a.list_id = 'agent-callbacks-list'

            UNION ALL

            SELECT 'buyer'::TEXT, b.id, b.organization_id, b.full_name, b.phone,
                   'buyer-callbacks-list'::TEXT
            FROM buyers b
            WHERE b.deleted_at IS NULL AND b.list_id = 'buyer-callbacks-list'

            UNION ALL

            SELECT 'lead'::TEXT, l.id, l.organization_id,
                   COALESCE(NULLIF(l.owner_name, ''), l.address), l.owner_phone,
                   CASE
                       WHEN l.list_id = 'prospect-callbacks-unknown-list'
                       THEN 'prospect-callbacks-unknown-list'::TEXT
                       ELSE 'prospect-callbacks-list'::TEXT
                   END
            FROM leads l
            WHERE l.deleted_at IS NULL
              AND l.list_id IN ('prospect-callbacks-list', 'prospect-callbacks-unknown-list')
        ),
        candidate_phones AS (
            SELECT lc.*,
                CASE
                    WHEN LENGTH(REGEXP_REPLACE(COALESCE(lc.contact_phone, ''), '[^0-9]', '', 'g')) >= 10
                    THEN RIGHT(REGEXP_REPLACE(COALESCE(lc.contact_phone, ''), '[^0-9]', '', 'g'), 10)
                    ELSE NULL
                END AS phone_key
            FROM legacy_candidates lc
        ),
        missed_summary AS (
            SELECT entity_type, entity_id, MAX(created_at) AS last_missed_at
            FROM (
                SELECT 'agent'::TEXT AS entity_type, cl.agent_id AS entity_id, cl.created_at
                FROM call_logs cl
                WHERE cl.agent_id IS NOT NULL AND cl.direction = 'inbound'
                  AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy'))
                UNION ALL
                SELECT 'buyer'::TEXT, cl.buyer_id, cl.created_at
                FROM call_logs cl
                WHERE cl.buyer_id IS NOT NULL AND cl.direction = 'inbound'
                  AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy'))
                UNION ALL
                SELECT 'lead'::TEXT, cl.lead_id, cl.created_at
                FROM call_logs cl
                WHERE cl.lead_id IS NOT NULL AND cl.direction = 'inbound'
                  AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy'))
            ) m
            GROUP BY entity_type, entity_id
        ),
        last_addressed AS (
            SELECT entity_type, entity_id, MAX(addressed_at) AS addressed_at
            FROM (
                SELECT 'agent'::TEXT AS entity_type, cl.agent_id AS entity_id, cl.created_at AS addressed_at
                FROM call_logs cl
                WHERE cl.agent_id IS NOT NULL
                  AND NOT (cl.direction = 'inbound' AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy')))
                  AND (COALESCE(cl.duration, 0) > 0 OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed') OR COALESCE(cl.meaningful_interaction, 0) = 1)
                UNION ALL
                SELECT 'buyer'::TEXT, cl.buyer_id, cl.created_at
                FROM call_logs cl
                WHERE cl.buyer_id IS NOT NULL
                  AND NOT (cl.direction = 'inbound' AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy')))
                  AND (COALESCE(cl.duration, 0) > 0 OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed') OR COALESCE(cl.meaningful_interaction, 0) = 1)
                UNION ALL
                SELECT 'lead'::TEXT, cl.lead_id, cl.created_at
                FROM call_logs cl
                WHERE cl.lead_id IS NOT NULL
                  AND NOT (cl.direction = 'inbound' AND (cl.provider_status = 'missed' OR COALESCE(cl.disposition, '') IN ('missed', 'busy')))
                  AND (COALESCE(cl.duration, 0) > 0 OR COALESCE(cl.disposition, '') IN ('Answered', 'completed', 'Completed') OR COALESCE(cl.meaningful_interaction, 0) = 1)
                UNION ALL
                SELECT entity_type, entity_id, occurred_at FROM contact_meaningful_interactions
                WHERE entity_type IN ('agent', 'buyer', 'lead')
            ) a
            GROUP BY entity_type, entity_id
        ),
        review_rows AS (
            SELECT
                cp.*,
                ms.last_missed_at,
                la.addressed_at AS last_addressed_at,
                CASE
                    WHEN cp.organization_id IS NULL THEN 'legacy_list_organization_missing'
                    WHEN ms.last_missed_at IS NULL THEN 'legacy_list_without_missed_call'
                    WHEN la.addressed_at IS NOT NULL AND la.addressed_at > ms.last_missed_at THEN NULL
                    WHEN cp.phone_key IS NULL THEN 'legacy_list_phone_missing'
                    ELSE NULL
                END AS reason
            FROM candidate_phones cp
            LEFT JOIN missed_summary ms
              ON ms.entity_type = cp.entity_type AND ms.entity_id = cp.entity_id
            LEFT JOIN last_addressed la
              ON la.entity_type = cp.entity_type AND la.entity_id = cp.entity_id
        )
        INSERT INTO communication_legacy_review (
            id, organization_id, legacy_list_id, entity_type, entity_id,
            contact_name, contact_phone, latest_missed_at, last_addressed_at,
            reason, evidence, status, created_at, updated_at
        )
        SELECT
            'legacyreview-' || MD5(
                COALESCE(organization_id, '') || '|' || legacy_list_id || '|' ||
                entity_type || '|' || entity_id || '|' || reason
            ),
            organization_id,
            legacy_list_id,
            entity_type,
            entity_id,
            contact_name,
            contact_phone,
            last_missed_at,
            last_addressed_at,
            reason,
            '{{"phase":"2A","source":"callback_list"}}',
            'pending',
            {NOW_SQL},
            {NOW_SQL}
        FROM review_rows
        WHERE reason IS NOT NULL
        ON CONFLICT DO NOTHING
        """,
    ]
