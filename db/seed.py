"""
backend/db/seed.py

Bootstrap seeding for a fresh database (runs only when no operators exist).

P0-5 hardening: no credentials live in source control. Seed passwords come
from the SEED_ADMIN_PASSWORD / SEED_OPERATOR_PASSWORD environment variables;
when unset, a random one-time password is generated and printed to the
startup log so the deployer can capture it and rotate it after first login.
"""

from __future__ import annotations

import os
import secrets
import uuid
from datetime import datetime, timezone
import bcrypt

import asyncpg

# Seed usernames are identifiers, not secrets; passwords are never hardcoded.
SEED_USERNAMES = ("admin", "operator")
SEED_PASSWORD_ENV_VARS = {
    "admin": "SEED_ADMIN_PASSWORD",
    "operator": "SEED_OPERATOR_PASSWORD",
}

# Migration 013 flipped the role column default to 'employee' — seeds must
# assign roles explicitly so the bootstrap 'admin' account keeps full access.
SEED_ROLES = {
    "admin": "admin",
    "operator": "employee",
}

# ─────────────────────────────────────────────────────────────────────────────
# BILLING SEEDS — static infrastructure expenses (migration 009)
# ─────────────────────────────────────────────────────────────────────────────

# The default organization owns these rows: they are the platform owner's real
# bills, and org-scoped billing queries (migration 006 pattern) must see them.
# New organizations signing up later do NOT inherit another org's expenses.
DEFAULT_ORG_ID = "org-driven-by-assets"

# Well-known seed IDs live in a dedicated zero-UUID block (...0101+) so they
# can never collide with the system campaign-list IDs (...0001 / ...0002).
#
# Twilio phone-number rental is deliberately NOT seeded: the Twilio Usage
# Records "phonenumbers" category is the single source of truth for that cost
# (approved billing plan, decision D4) — seeding it here would double-count.
SEED_EXPENSE_ITEMS = (
    # (id, name, vendor, amount_cents, cadence, start_date, tax_category)
    ("00000000-0000-0000-0000-000000000101", "Digital Ocean Droplet", "DigitalOcean", 1200, "monthly", "2026-08-09", "hosting"),
    ("00000000-0000-0000-0000-000000000102", "CloudFlare Domain", "Cloudflare", 1046, "yearly", "2026-08-04", "software"),
    ("00000000-0000-0000-0000-000000000103", "Render Backend Hosting", "Render", 700, "monthly", "2026-08-05", "hosting"),
    ("00000000-0000-0000-0000-000000000104", "Google Workspace", "Google", 840, "monthly", "2026-08-20", "software"),
)


def hash_password(password: str) -> str:
    password_bytes = password.encode('utf-8')
    salt = bcrypt.gensalt()
    return bcrypt.hashpw(password_bytes, salt).decode('utf-8')


def _resolve_seed_password(username: str) -> str:
    """
    Return the env-configured bootstrap password for the seed account, or
    generate a cryptographically random one-time password when unset.
    """
    env_var = SEED_PASSWORD_ENV_VARS[username]
    configured = os.getenv(env_var)
    if configured:
        return configured

    generated = secrets.token_urlsafe(18)
    print(
        f"🔑 SEED BOOTSTRAP: {env_var} not set. Generated one-time password "
        f"for '{username}': {generated} — capture it now and rotate it after first login."
    )
    return generated


async def seed_operators(db: asyncpg.Connection) -> None:
    now = datetime.now(timezone.utc).isoformat()

    for username in SEED_USERNAMES:
        operator_id = str(uuid.uuid4())
        password_hash = hash_password(_resolve_seed_password(username))

        # Changed ? to $1, $2, etc., and removed the tuple wrap for args
        await db.execute(
            """
            INSERT INTO operators (id, username, password_hash, created_at, deleted_at, role)
            VALUES ($1, $2, $3, $4, NULL, $5)
            """,
            operator_id, username, password_hash, now, SEED_ROLES[username]
        )

    # System campaign lists are seeded inline in connection.py; these are
    # redundant but kept for consistency with the "seeds run from both"
    # convention. ON CONFLICT DO NOTHING makes re-runs no-ops.
    for list_id, list_name in (
        ('prospect-no-answer-list', 'System: No Answer'),
        ('prospect-callbacks-list', 'System: Callbacks'),
        ('prospect-callbacks-unknown-list', 'Callbacks Unknown'),
        ('prospect-facebook-list', 'Facebook Inbound Leads'),
        ('prospect-facebook-no-answer-list', 'Facebook: No Answer'),
    ):
        await db.execute(
            """
            INSERT INTO campaign_lists (id, name, list_type, created_at)
            VALUES ($1, $2, 'PROSPECT', $3)
            ON CONFLICT (id) DO NOTHING
            """,
            list_id, list_name, now,
        )

async def seed_operators_if_empty(db: asyncpg.Connection) -> None:
    # Used fetchval to get a single scalar value instead of fetchone
    count = await db.fetchval("SELECT COUNT(*) FROM operators WHERE deleted_at IS NULL")

    if count == 0:
        await seed_operators(db)


async def seed_expense_items(db: asyncpg.Connection) -> None:
    """
    Seed the platform's static infrastructure expenses (Billing module).

    Runs on every startup, unlike seed_operators_if_empty: ON CONFLICT (id)
    DO NOTHING makes re-runs no-ops, and because conflict detection is on the
    primary key, admin edits and soft-deletes of seeded rows are respected —
    the row still physically exists, so it is never overwritten or
    resurrected by a restart.
    """
    now = datetime.now(timezone.utc).isoformat()

    for expense_id, name, vendor, amount_cents, cadence, start_date, tax_category in SEED_EXPENSE_ITEMS:
        await db.execute(
            """
            INSERT INTO expense_items (
                id, organization_id, name, vendor, amount_cents, cadence,
                start_date, end_date, notes, tax_category, created_at, updated_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, NULL, $8, $9, $9, NULL)
            ON CONFLICT (id) DO NOTHING
            """,
            expense_id, DEFAULT_ORG_ID, name, vendor, amount_cents, cadence,
            start_date, tax_category, now,
        )
