"""
backend/db/migrations/115_phase5c_integrity_pass.py

Final Phase 5C integrity pass:
- Distinguish administrative retargeting/reassignment of an existing handoff
  attempt from an ordinary new handoff attempt that merely links history via
  previous_handoff_id. Analytics can then count legitimate later attempts
  without suppressing them or double-counting retargets.
- Record whether acceptance actually changed the linked appointment's assignee,
  so returns/reassignments do not move an appointment that was already
  independently assigned to the receiver before acceptance.

Additive only; migrations 001-114 remain immutable.
"""

from __future__ import annotations

MIGRATION_VERSION = 115
MIGRATION_NAME = "115_phase5c_integrity_pass"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS "
        "retargeted_from_handoff_id TEXT REFERENCES opportunity_handoffs(id) ON DELETE SET NULL",
        "ALTER TABLE opportunity_handoffs ADD COLUMN IF NOT EXISTS "
        "appointment_transferred_on_accept INTEGER NOT NULL DEFAULT 0",
        "CREATE INDEX IF NOT EXISTS idx_opportunity_handoffs_retargeted_from "
        "ON opportunity_handoffs (retargeted_from_handoff_id) "
        "WHERE retargeted_from_handoff_id IS NOT NULL",
        # Backfill retarget lineage for rows created by the pending-reassign
        # path (child and parent share the same creation/close instant).
        """
        UPDATE opportunity_handoffs child
           SET retargeted_from_handoff_id = child.previous_handoff_id
          FROM opportunity_handoffs parent
         WHERE child.retargeted_from_handoff_id IS NULL
           AND child.previous_handoff_id = parent.id
           AND parent.status = 'reassigned'
           AND child.created_at = parent.closed_at
        """,
        # Backfill linked-appointment provenance for already accepted handoffs
        # where acceptance actually held an expected assignee different from
        # the receiving representative and the appointment is on the receiver.
        """
        UPDATE opportunity_handoffs h
           SET appointment_transferred_on_accept = 1
          FROM events e
         WHERE h.appointment_transferred_on_accept = 0
           AND h.appointment_id = e.id
           AND h.status IN ('accepted','returned','reassigned')
           AND h.expected_appointment_assignee_operator_id IS NOT NULL
           AND h.expected_appointment_assignee_operator_id <> h.to_operator_id
           AND e.assigned_operator_id = h.to_operator_id
        """,
    ]
