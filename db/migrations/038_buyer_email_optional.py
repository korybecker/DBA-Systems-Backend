"""
backend/db/migrations/038_buyer_email_optional.py

Migration 038: make buyers.email optional.

A buyer qualified from a buyer-list power-dialer session (or added manually)
may only have a name and phone — email is no longer a hard requirement. This
drops the NOT NULL on buyers.email so such buyers can be created and appear on
the Buyers page.

The UNIQUE constraint stays: Postgres treats NULLs as distinct, so any number
of buyers may have a NULL email while non-null emails remain deduplicated by
the application layer (BuyerService.create_buyer). Buyers without an email are
excluded from email blasts (match_buyers_for_lead).

DROP NOT NULL is idempotent per the migration contract. Head: 037.
"""

from __future__ import annotations

MIGRATION_VERSION = 38
MIGRATION_NAME = "038_buyer_email_optional"


def get_migration_sql() -> list[str]:
    return [
        "ALTER TABLE buyers ALTER COLUMN email DROP NOT NULL",
    ]
