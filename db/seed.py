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
            INSERT INTO operators (id, username, password_hash, created_at, deleted_at)
            VALUES ($1, $2, $3, $4, NULL)
            """,
            operator_id, username, password_hash, now
        )

    # Changed INSERT OR IGNORE to ON CONFLICT DO NOTHING
    await db.execute(
        """
        INSERT INTO campaign_lists (id, name, created_at)
        VALUES ('00000000-0000-0000-0000-000000000001', 'System: No Answer', $1)
        ON CONFLICT (id) DO NOTHING
        """,
        now
    )

    await db.execute(
        """
        INSERT INTO campaign_lists (id, name, created_at)
        VALUES ('00000000-0000-0000-0000-000000000002', 'No Answer (Text)', $1)
        ON CONFLICT (id) DO NOTHING
        """,
        now
    )

async def seed_operators_if_empty(db: asyncpg.Connection) -> None:
    # Used fetchval to get a single scalar value instead of fetchone
    count = await db.fetchval("SELECT COUNT(*) FROM operators WHERE deleted_at IS NULL")

    if count == 0:
        await seed_operators(db)
