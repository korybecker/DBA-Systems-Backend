"""
backend/db/migrations/081_buyer_events.py

Migration 081 (Task 0.6): first-class buyer follow-ups on the existing events
table.

Buyers are first-class dialer entities (migration 073) but the shared event
calendar was historically polymorphic between leads and agents only. This
migration adds `buyer_id` so buyer callbacks, recurring relationship reminders
and buyer-profile follow-ups reuse the existing recurrence, lifecycle, trash and
notification infrastructure instead of building a second calendar.

Polymorphic integrity:
- Every contact-specific event belongs to exactly one of lead / agent / buyer.
  The CHECK constraint below forbids referencing more than one owner; the
  Pydantic schema and EventService enforce exactly one for all new events.
- Legacy non-contact rows (all three owner columns NULL) remain valid so this
  migration cannot fail on existing data and does not break any supported
  non-contact event type.

Soft-delete semantics (mirrored by EventService/CalendarService):
- Buyer soft-delete never mutates or deletes events. Buyer-owned events stay
  attached by `buyer_id` but are hidden from calendar/agenda/notifications and
  new buyer events are rejected while the buyer is unavailable. Restoring the
  buyer makes the existing events visible again automatically.
- Moving a buyer between campaign lists only updates `buyers.list_id`; the
  event stays associated because it keys on `buyer_id`, never on list_id.

Head: 080.
"""

from __future__ import annotations

MIGRATION_VERSION = 81
MIGRATION_NAME = "081_buyer_events"


def get_migration_sql() -> list[str]:
    return [
        # Buyer owner column. The buyers table is created by migration 017, so
        # the FK is safe here (and deliberately absent from the baseline
        # events DDL, which runs before migration 017 on a fresh database).
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS buyer_id TEXT REFERENCES buyers(id)",
        "CREATE INDEX IF NOT EXISTS idx_events_buyer_id ON events(buyer_id)",
        "CREATE INDEX IF NOT EXISTS idx_events_buyer_event_time ON events(buyer_id, event_time)",
        # At most one contact owner: forbids lead+agent, buyer+lead,
        # buyer+agent, and all-three rows. Zero-owner (non-contact) rows are
        # preserved, matching the legacy table shape.
        "ALTER TABLE events DROP CONSTRAINT IF EXISTS events_polymorphic_owner_check",
        "ALTER TABLE events ADD CONSTRAINT events_polymorphic_owner_check "
        "CHECK (num_nonnulls(lead_id, agent_id, buyer_id) <= 1)",
    ]
