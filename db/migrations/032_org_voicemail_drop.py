"""
backend/db/migrations/032_org_voicemail_drop.py

Migration 032:
Adds the org-level auto-TTS voicemail-drop settings.

- auto_tts_voicemail_enabled: when 1 (the default), outbound power-dialer
  calls enable Twilio answering-machine detection and the backend plays
  voicemail_tts_message then hangs up once a machine is detected. When 0, AMD
  is not enabled for the dial, so the operator stays on the line and leaves
  the voicemail manually.
- voicemail_tts_message: the script the auto-drop speaks. Its default is the
  literal message that was previously hard-coded in
  twilio_integration/service.py handle_amd, so existing organizations keep
  the exact same script after the migration. This default MUST stay in sync
  with DEFAULT_VOICEMAIL_TTS_MESSAGE in core/models.py.

Both columns are NOT NULL with DEFAULTs, so every existing organization row
is backfilled in place and pre-toggle behavior is preserved until an admin
explicitly turns the auto-drop off.
"""

from __future__ import annotations

MIGRATION_VERSION = 32
MIGRATION_NAME = "org_voicemail_drop"

DEFAULT_VOICEMAIL_TTS_MESSAGE = (
    "Hey there, this is Driven By Assets reaching out regarding your property. "
    "Please give us a call back at this number when you get a chance. Thanks!"
)


def get_migration_sql() -> list[str]:
    return [
        """
        ALTER TABLE organizations
        ADD COLUMN IF NOT EXISTS auto_tts_voicemail_enabled INTEGER NOT NULL DEFAULT 1;
        """,
        f"""
        ALTER TABLE organizations
        ADD COLUMN IF NOT EXISTS voicemail_tts_message TEXT NOT NULL
        DEFAULT '{DEFAULT_VOICEMAIL_TTS_MESSAGE}';
        """,
    ]
