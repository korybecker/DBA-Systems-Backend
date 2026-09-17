"""
backend/core/models.py

Request models and shared constants used across multiple routers.
"""

from __future__ import annotations

from pydantic import BaseModel

# Well-known ID of the default organization created in migration 003
# (003_multi_tenant_claims.py). System/webhook-created rows that carry no
# operator context (e.g. bookmarklet-ingested leads) are attributed here.
DEFAULT_ORG_ID = "org-driven-by-assets"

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


class BulkActionRequest(BaseModel):
    """Payload for bulk trash operations (restore / permanent delete)."""
    ids: list[str]
