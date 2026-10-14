"""
backend/db/migrations/046_buyer_facebook_source.py

Migration 046: Facebook buyer source + profile URL.

A buyer added manually with a Facebook profile URL becomes a 'facebook'-source
buyer so the Buyers page can render the profile link inline. Adds:

- `facebook_url` — the buyer's Facebook profile URL (NULL for every other
  source).
- Widens the `buyers.source` CHECK to accept 'facebook' alongside the existing
  'manual' / 'public_form' / 'dialer' values.

Every statement is idempotent per the migration contract. Head: 045.
"""

from __future__ import annotations

MIGRATION_VERSION = 46
MIGRATION_NAME = "046_buyer_facebook_source"


def get_migration_sql() -> list[str]:
    return [
        # NULL for non-Facebook buyers; populated when an admin adds/edits a
        # buyer with a profile link (service computes source='facebook').
        "ALTER TABLE buyers ADD COLUMN IF NOT EXISTS facebook_url TEXT",
        # Widen the source enum for the manual-with-Facebook-URL source.
        # DROP IF EXISTS + ADD is re-runnable and the constraint name is stable
        # (inline CHECK on buyers.source from migration 017, re-added in 037).
        "ALTER TABLE buyers DROP CONSTRAINT IF EXISTS buyers_source_check",
        "ALTER TABLE buyers ADD CONSTRAINT buyers_source_check "
        "CHECK (source IN ('manual', 'public_form', 'dialer', 'facebook'))",
    ]
