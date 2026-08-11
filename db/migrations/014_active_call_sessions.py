"""
backend/db/migrations/014_active_call_sessions.py

Migration 014: active-call session tracking for live coaching.

Every outbound dialer call now executes inside a Twilio Conference room
(conf_{call_id}); this table records the session so managers/admins can
monitor live calls and join them (listen / whisper / barge):

- id: internal call_id (the conference friendly name is `conf_{id}`).
- conference_sid: populated when the conference actually starts (Twilio
  conference-status webhook).
- operator_id: the calling operator's operators.id (NOT the JWT username —
  the active-calls scoping compares against get_scoped_operator_ids, which
  returns operators.id values).
- agent_call_sid: the browser (WebRTC) leg's Twilio CallSid, used as the
  `coach` target so the manager can whisper only to the agent.
- customer_call_sid: the PSTN leg, captured from a participant-join event.
- lead_type: prospect | agent — decides which entity join provides the
  display name/phone on the live monitor.
- status: active | ended — soft lifecycle; ended rows stay for audit.

Every statement is idempotent per the migration contract (CREATE IF NOT
EXISTS + guarded index creates); the CHECK constraints mirror the
VALID_COACHING_MODES constant in dialer/schemas.py and the lead_type
vocabulary used across the app.
"""

MIGRATION_VERSION = 14
MIGRATION_NAME = "014_active_call_sessions"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS active_call_sessions (
            id TEXT PRIMARY KEY,
            conference_sid TEXT,
            operator_id TEXT NOT NULL,
            organization_id TEXT,
            agent_call_sid TEXT,
            customer_call_sid TEXT,
            lead_id TEXT,
            agent_id TEXT,
            lead_type TEXT NOT NULL DEFAULT 'prospect'
                CHECK (lead_type IN ('prospect', 'agent')),
            status TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'ended')),
            started_at TEXT NOT NULL,
            ended_at TEXT,
            deleted_at TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_active_call_sessions_operator_id ON active_call_sessions(operator_id)",
        "CREATE INDEX IF NOT EXISTS idx_active_call_sessions_status ON active_call_sessions(status)",
        "CREATE INDEX IF NOT EXISTS idx_active_call_sessions_deleted_at ON active_call_sessions(deleted_at)",
    ]
