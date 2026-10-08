"""
backend/core/models.py

Request models and shared constants used across multiple routers.
"""

from __future__ import annotations

import os

from pydantic import BaseModel

# Well-known ID of the default organization created in migration 003
# (003_multi_tenant_claims.py). System/webhook-created rows that carry no
# operator context (e.g. bookmarklet-ingested leads) are attributed here.
DEFAULT_ORG_ID = "org-driven-by-assets"

# leads.address is NOT NULL. A Meta Instant Form in the housing special ad
# category cannot ask for a street address, so the webhook writes this sentinel
# until the seller completes the website cash-offer form. The website signup
# (POST /api/leads/signup) recognizes the sentinel and is allowed to replace it
# with the submitted address. Shared vocabulary: facebook_leads.schemas
# re-exports this name for the A3 consumers/tests.
ADDRESS_FALLBACK = "[Address Pending - Meta Lead]"


def resolve_inbound_organization_id() -> str:
    """
    Organization that owns auto-ingested inbound leads.

    Neither Meta's webhook nor the public website cash-offer form carries a
    CRM identity, so the owner is configured once server-side.
    `FACEBOOK_ORGANIZATION_ID` supports multi-page / multi-tenant deployments
    and defaults to the organization every system/webhook-created row already
    uses. The Meta ingest and the website signup MUST resolve the same
    organization, or the two halves of one seller's submission would land in
    different tenants and never merge.
    """
    return os.getenv("FACEBOOK_ORGANIZATION_ID") or DEFAULT_ORG_ID

# Script the org-level auto-TTS voicemail drop speaks when
# auto_tts_voicemail_enabled is on. This is the exact message that was
# previously hard-coded in twilio_integration/service.py handle_amd; it is
# now the DB default (migration 032) and the fallback for organizations with
# no settings row. Keep the three copies in sync:
#   core/models.py <- migration 032 -> migration DEFAULT.
DEFAULT_VOICEMAIL_TTS_MESSAGE = (
    "Hey there, this is Driven By Assets reaching out regarding your property. "
    "Please give us a call back at this number when you get a chance. Thanks!"
)

# Upper bound for a stored voicemail TTS script. Twilio <Say> accepts up to
# ~4096 characters, but a power-dialer voicemail is short by nature; 1000
# keeps accidental paste-bombs out of both the DB and the TwiML.
MAX_VOICEMAIL_TTS_MESSAGE_LENGTH = 1000

# Upper bound for the per-organization Meta lead SMS alert recipients
# (organizations.facebook_lead_sms_numbers). A sales team needs a handful of
# phones, not an SMS fan-out; the cap keeps a paste-bomb out of the send loop.
MAX_FACEBOOK_LEAD_SMS_NUMBERS = 20


class BulkActionRequest(BaseModel):
    """Payload for bulk trash operations (restore / permanent delete)."""
    ids: list[str]
