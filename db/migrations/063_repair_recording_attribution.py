"""
backend/db/migrations/063_repair_recording_attribution.py

Migration 063: repair outbound recording attribution.

Participant recordings are created on the CUSTOMER conference leg, so the
recording status callback carries that leg's CallSid. `handle_recording` used
to UPDATE `call_logs` by that CallSid, missed the browser-leg row the dialer
created, and fell back to inserting an unattributed duplicate row. Admins saw
the duplicate (and the recording); operator-scoped call history
(employees/managers) did not, so the Agent Details modal showed no
"Load recording" button for their own calls.

This backfill moves each orphaned recording onto the browser-leg row recorded
in `active_call_sessions`, then deletes the duplicate. Rows with no live
session (pre-session legacy calls) are left untouched. Both steps are
idempotent: after the merge the orphan is deleted, so a re-run is a no-op.
"""

from __future__ import annotations

MIGRATION_VERSION = 63
MIGRATION_NAME = "repair_recording_attribution"


def get_migration_sql() -> list[str]:
    return [
        # 1. Copy the recording onto the browser-leg row (the row scoped call
        #    history can see). COALESCE keeps an existing recording if one was
        #    already attached by a later callback.
        """
        WITH mapped AS (
            SELECT s.agent_call_sid AS browser_sid,
                   c.recording_sid,
                   c.recording_url,
                   c.duration,
                   c.disposition
            FROM call_logs c
            JOIN active_call_sessions s
              ON s.customer_call_sid = c.call_sid
             AND s.agent_call_sid IS NOT NULL
             AND s.deleted_at IS NULL
            WHERE c.recording_sid IS NOT NULL
              AND c.operator_id IS NULL
              AND c.call_sid <> s.agent_call_sid
              AND EXISTS (
                  SELECT 1 FROM call_logs b WHERE b.call_sid = s.agent_call_sid
              )
        )
        UPDATE call_logs AS b
        SET recording_sid = COALESCE(b.recording_sid, m.recording_sid),
            recording_url = COALESCE(b.recording_url, m.recording_url),
            duration = CASE WHEN m.duration > 0 THEN m.duration
                            ELSE COALESCE(b.duration, 0) END,
            disposition = COALESCE(NULLIF(b.disposition, ''), m.disposition)
        FROM mapped m
        WHERE b.call_sid = m.browser_sid
        """,
        # 2. Drop the orphan only after its recording_sid landed on the
        #    browser row, so a partially applied run cannot lose the audio.
        """
        DELETE FROM call_logs AS c
        USING active_call_sessions s, call_logs b
        WHERE s.customer_call_sid = c.call_sid
          AND s.agent_call_sid = b.call_sid
          AND s.deleted_at IS NULL
          AND c.recording_sid IS NOT NULL
          AND c.operator_id IS NULL
          AND c.call_sid <> b.call_sid
          AND b.recording_sid = c.recording_sid
        """,
    ]
