"""
backend/db/migrations/089_relationship_ownership_dialing_attribution.py

Migration 089: relationship ownership, contact-level dialer reservations,
activity/follow-up attribution, and ownership-aware communications.

What this migration does:

1. Relationship ownership
   - Agents gain `owner_operator_id` (buyers reuse the existing
     `assigned_representative_id` column from migration 084 — no competing
     buyer ownership field).
   - `relationship_ownership_history` records previous owner, new owner,
     the operator who made the change, the action, and the timestamp.

2. Concurrent power dialing
   - `contact_reservations` holds an atomic, contact-level reservation for a
     single representative. A partial unique index on (entity_type, entity_id)
     WHERE status = 'active' guarantees two representatives can never hold the
     same contact simultaneously, even across overlapping campaign lists.
   - Operations mark expired reservations `expired` before allocating; the
     active_call_sessions check in the service prevents an expired reservation
     from being reclaimed while the original call is still live.

3. Follow-up attribution
   - events gains assigned_by_operator_id / assigned_at (who assigned and
     when), and completed_by_operator_id / completed_at (who completed).
   - event_assignment_history keeps the reassignment actor and timestamp
     while preserving the original creator in events.operator_id.

4. Conversation responsibility (separate from relationship ownership)
   - sms_conversations gains assigned_operator_id / assigned_at /
     assigned_by_operator_id. When NULL, the inbox falls back to the
     relationship owner; assigning a conversation never mutates the agent's
     or buyer's relationship owner.
   - sms_conversation_assignment_history records the accountability trail.

5. Notes attribution
   - leads, agents, and buyers gain notes_updated_by_operator_id /
     notes_updated_at so existing note fields show who last edited them.
     Legacy rows stay NULL (never fabricated).

All statements are additive/idempotent; no existing ownership is backfilled or
assigned automatically. Head: 088.
"""

from __future__ import annotations

MIGRATION_VERSION = 89
MIGRATION_NAME = "089_relationship_ownership_dialing_attribution"


def get_migration_sql() -> list[str]:
    return [
        # ── 1. Relationship ownership ───────────────────────────────────────
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS owner_operator_id TEXT REFERENCES operators(id)",
        "CREATE INDEX IF NOT EXISTS idx_agents_owner_operator_id ON agents(owner_operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_agents_org_owner ON agents(organization_id, owner_operator_id)",
        # Buyers reuse assigned_representative_id (migration 084); add a
        # supporting index for ownership filters without adding a field.
        "CREATE INDEX IF NOT EXISTS idx_buyers_assigned_representative_id "
        "ON buyers(assigned_representative_id)",
        "CREATE INDEX IF NOT EXISTS idx_buyers_org_representative "
        "ON buyers(organization_id, assigned_representative_id)",
        """
        CREATE TABLE IF NOT EXISTS relationship_ownership_history (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('agent', 'buyer')),
            entity_id TEXT NOT NULL,
            previous_owner_operator_id TEXT,
            new_owner_operator_id TEXT,
            changed_by_operator_id TEXT,
            action TEXT NOT NULL
                CHECK (action IN ('assigned', 'reassigned', 'removed', 'auto_assigned')),
            trigger_source TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_relationship_ownership_history_entity "
        "ON relationship_ownership_history(entity_type, entity_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_relationship_ownership_history_org "
        "ON relationship_ownership_history(organization_id, created_at DESC)",

        # ── 2. Contact-level dialer reservations ────────────────────────────
        """
        CREATE TABLE IF NOT EXISTS contact_reservations (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            entity_type TEXT NOT NULL CHECK (entity_type IN ('lead', 'agent', 'buyer')),
            entity_id TEXT NOT NULL,
            list_id TEXT,
            operator_id TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'released', 'expired', 'completed')),
            call_sid TEXT,
            acquired_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            released_at TEXT,
            release_reason TEXT
        )
        """,
        # One active reservation per contact across every list/queue.
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_contact_reservations_active "
        "ON contact_reservations(entity_type, entity_id) WHERE status = 'active'",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_operator "
        "ON contact_reservations(operator_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_expiry "
        "ON contact_reservations(status, expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_contact_reservations_entity "
        "ON contact_reservations(entity_type, entity_id)",

        # ── 3. Follow-up attribution ────────────────────────────────────────
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS assigned_by_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS assigned_at TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS completed_by_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS completed_at TEXT",
        "CREATE INDEX IF NOT EXISTS idx_events_completed_by_operator_id "
        "ON events(completed_by_operator_id)",
        """
        CREATE TABLE IF NOT EXISTS event_assignment_history (
            id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            previous_assignee_operator_id TEXT,
            new_assignee_operator_id TEXT,
            assigned_by_operator_id TEXT,
            assigned_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_event_assignment_history_event "
        "ON event_assignment_history(event_id, assigned_at DESC)",

        # ── 4. Conversation responsibility (shared inbox) ───────────────────
        "ALTER TABLE sms_conversations ADD COLUMN IF NOT EXISTS assigned_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE sms_conversations ADD COLUMN IF NOT EXISTS assigned_at TEXT",
        "ALTER TABLE sms_conversations ADD COLUMN IF NOT EXISTS assigned_by_operator_id TEXT REFERENCES operators(id)",
        "CREATE INDEX IF NOT EXISTS idx_sms_conversations_assigned_operator "
        "ON sms_conversations(organization_id, assigned_operator_id)",
        """
        CREATE TABLE IF NOT EXISTS sms_conversation_assignment_history (
            id TEXT PRIMARY KEY,
            conversation_id TEXT NOT NULL REFERENCES sms_conversations(id) ON DELETE CASCADE,
            previous_operator_id TEXT,
            new_operator_id TEXT,
            assigned_by_operator_id TEXT,
            assigned_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_conversation_assignment_history_conv "
        "ON sms_conversation_assignment_history(conversation_id, assigned_at DESC)",

        # ── 5. Notes attribution ────────────────────────────────────────────
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS notes_updated_by_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS notes_updated_at TEXT",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS notes_updated_by_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS notes_updated_at TEXT",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS notes_updated_by_operator_id TEXT REFERENCES operators(id)",
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS notes_updated_at TEXT",
    ]
