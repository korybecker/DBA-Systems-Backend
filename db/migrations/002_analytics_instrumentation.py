"""
backend/db/migrations/002_analytics_instrumentation.py

Migration 002: Analytics & KPI instrumentation.

- operator_id attribution on call_logs and events
- offer economics on leads (offer_price, offer_sent_at)
- lead_stage_history / agent_status_history funnel audit tables
- message_logs for SMS send tracking
"""

MIGRATION_VERSION = 2
MIGRATION_NAME = "002_analytics_instrumentation"


def get_migration_sql() -> list[str]:
    return [
        # Per-operator attribution
        "ALTER TABLE call_logs ADD COLUMN IF NOT EXISTS operator_id TEXT",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS operator_id TEXT",

        # Offer economics (persisted at official envelope dispatch)
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS offer_price INTEGER",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS offer_sent_at TEXT",

        # Lead funnel audit trail
        """
        CREATE TABLE IF NOT EXISTS lead_stage_history (
            id TEXT PRIMARY KEY,
            lead_id TEXT NOT NULL REFERENCES leads(id) ON DELETE CASCADE,
            from_stage TEXT,
            to_stage TEXT NOT NULL,
            operator_id TEXT,
            changed_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_stage_history_lead ON lead_stage_history(lead_id)",
        "CREATE INDEX IF NOT EXISTS idx_stage_history_changed ON lead_stage_history(changed_at)",

        # Agent connection-status audit trail
        """
        CREATE TABLE IF NOT EXISTS agent_status_history (
            id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
            from_status TEXT,
            to_status TEXT NOT NULL,
            operator_id TEXT,
            changed_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_agent_status_history_agent ON agent_status_history(agent_id)",
        "CREATE INDEX IF NOT EXISTS idx_agent_status_history_changed ON agent_status_history(changed_at)",

        # SMS send logging
        """
        CREATE TABLE IF NOT EXISTS message_logs (
            id TEXT PRIMARY KEY,
            lead_id TEXT REFERENCES leads(id) ON DELETE CASCADE,
            channel TEXT NOT NULL DEFAULT 'sms',
            template_key TEXT,
            message_sid TEXT,
            status TEXT NOT NULL DEFAULT 'sent',
            operator_id TEXT,
            created_at TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_message_logs_created ON message_logs(created_at)",
        "CREATE INDEX IF NOT EXISTS idx_message_logs_lead ON message_logs(lead_id)",
    ]
