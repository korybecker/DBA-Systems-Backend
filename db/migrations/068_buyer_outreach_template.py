"""
backend/db/migrations/068_buyer_outreach_template.py

Migration 068: prospect-audience buyer outreach SMS template.

Buyer leads live in the leads table until they are qualified, so they are
texted as the "prospect" recipient kind. The existing buyer templates
(buyer_deal / buyer_market_deal) are audience='buyer' and therefore hidden from
the prospect batch composer. This row gives buyer-list prospects a buyer-focused
message without changing the audience picker or borrowing seller copy.
"""

from __future__ import annotations

MIGRATION_VERSION = 68
MIGRATION_NAME = "buyer_outreach_template"


def get_migration_sql() -> list[str]:
    return [
        """
        INSERT INTO sms_templates (
            id, organization_id, template_key, label, audience, body,
            version, is_active, created_at, updated_at
        )
        VALUES (
            'tpl_sms_buyer_outreach',
            NULL,
            'buyer_outreach',
            'Buyer prospect outreach',
            'prospect',
            '{Hi|Hello} {{homeowner_name}}, {this is|it''s} {{operator_name}} with Driven By Assets. We''re {looking for|seeking} buyers for off-market properties in {{city_state}}. {Are you currently buying|Are you actively buying} there? Reply STOP to opt out.',
            1,
            1,
            NOW()::text,
            NOW()::text
        )
        ON CONFLICT (id) DO NOTHING
        """
    ]
