"""
backend/db/migrations/045_sms_templates.py

Migration 045: DB-backed SMS campaign templates (CRUD).

Campaign text templates used to live only as a code constant
(backend/templates/sms_campaigns.json + the in-code fallback in
sms/service.py). There was no way for an admin to create, edit, retarget, or
retire a template. This migration moves the registry into the database so the
new /api/sms/templates CRUD endpoints (sms/router.py) can manage it.

Shape mirrors contract_templates (migration 015): a global row
(organization_id IS NULL) is seeded here and an org row shadows it when the
admin edits a template, so one tenant's copy never leaks into another's.

- sms_templates holds template_key (stable slug stored on sms_messages /
  message_logs), label, audience (agent|prospect|buyer), the spintax body,
  a monotonically bumped version, is_active, and soft-delete columns.
- The seven canonical templates are seeded as global rows with the exact
  bodies from templates/sms_campaigns.json, mirroring the label/audience pairs
  the frontend shipped in lib/smsTemplates.ts. ON CONFLICT (id) DO NOTHING
  keeps every re-run idempotent (never clobbers an admin edit).
"""

from __future__ import annotations

MIGRATION_VERSION = 45
MIGRATION_NAME = "sms_templates"


def get_migration_sql() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS sms_templates (
            id TEXT PRIMARY KEY,
            organization_id TEXT,
            template_key TEXT NOT NULL,
            label TEXT NOT NULL,
            audience TEXT NOT NULL,
            body TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            is_active INTEGER NOT NULL DEFAULT 1,
            created_by TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT,
            CHECK (audience IN ('agent', 'prospect', 'buyer'))
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_sms_templates_organization_id ON sms_templates(organization_id)",
        "CREATE INDEX IF NOT EXISTS idx_sms_templates_template_key ON sms_templates(template_key)",
        "CREATE INDEX IF NOT EXISTS idx_sms_templates_is_active ON sms_templates(is_active)",
        "CREATE INDEX IF NOT EXISTS idx_sms_templates_deleted_at ON sms_templates(deleted_at)",
        # Seed the seven canonical templates as global rows. Bodies are byte
        # for byte the spintax sources in templates/sms_campaigns.json (single
        # quotes doubled for the SQL literal); labels + audiences mirror
        # frontend/src/lib/smsTemplates.ts.
        """
        INSERT INTO sms_templates (id, organization_id, template_key, label, audience, body, version, is_active, created_at, updated_at)
        VALUES
            ('tpl_sms_agent_missed_call', NULL, 'agent_missed_call', 'Agent missed-call follow-up', 'agent', '{Hi|Hello|Hey} {{agent_name}}, {this is|it''s} {{operator_name}} with Driven By Assets {following up on|reaching out about} our missed call {regarding|about} {{property_address}}. Are you the primary listing agent? Reply STOP to opt out.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_homeowner_offer', NULL, 'homeowner_offer', 'Homeowner offer inquiry', 'prospect', '{Hi|Hello} {{homeowner_name}}, Driven By Assets {here|checking in} regarding your cash offer inquiry for {{property_address}}. {Are you available for|Do you have time for} a brief 5-minute call today? Reply STOP to unsubscribe.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_buyer_deal', NULL, 'buyer_deal', 'Buyer network deal notification', 'buyer', 'Driven By Assets: {We have|We''ve got} a new off-market property {available|listed} in {{city_state}} matching your buy box ({{beds}}/{{baths}}, {{price}}). {View details here|More info}: https://drivenbyassets.com. Reply STOP to opt out.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_meta_lead_no_pickup', NULL, 'meta_lead_no_pickup', 'Meta lead - no pickup follow-up', 'prospect', '{Good morning|Good afternoon|Hi} {{homeowner_name}}, {this is|it''s} Diego with Swiftly Sell Homebuyers. I was calling about a form you submitted {looking to|to} receive a cash offer for your property? Reply STOP to end.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_agent_missed_appointment', NULL, 'agent_missed_appointment', 'Agent missed appointment', 'agent', '{Hey|Hi} {{agent_name}}, it''s Diego. I was following up about our call we planned to talk about some of your properties. {When''s|When is} a good time to reconnect? Reply STOP to opt-out.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_agent_initial_no_answer', NULL, 'agent_initial_no_answer', 'Agent - no answer to first call', 'agent', '{Hey|Hi} {{agent_name}}, Diego Britt here. I was calling about a listing. {Was wondering|Wondering} if you ever worked with investors before on your properties? {Would love to|Love to} connect. Reply STOP to end.', 1, 1, NOW()::text, NOW()::text),
            ('tpl_sms_buyer_market_deal', NULL, 'buyer_market_deal', 'Buyer - contract in their market', 'buyer', 'Diego Britt reaching out. {New deal|New property} under contract in {{city_state}}. Still buying there? Reply YES for details. Reply STOP to end.', 1, 1, NOW()::text, NOW()::text)
        ON CONFLICT (id) DO NOTHING
        """,
    ]
