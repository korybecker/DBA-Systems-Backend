from __future__ import annotations

import uuid
from datetime import datetime, timezone
import bcrypt

import asyncpg

SEED_OPERATORS = [
    {
        "username": "admin",
        "password": "Admin123!",
    },
    {
        "username": "operator",
        "password": "Oper123!",
    },
]

def hash_password(password: str) -> str:
    password_bytes = password.encode('utf-8')
    salt = bcrypt.gensalt()
    return bcrypt.hashpw(password_bytes, salt).decode('utf-8')

async def seed_operators(db: asyncpg.Connection) -> None:
    now = datetime.now(timezone.utc).isoformat()
    
    for op in SEED_OPERATORS:
        operator_id = str(uuid.uuid4())
        password_hash = hash_password(op["password"])
        
        # Changed ? to $1, $2, etc., and removed the tuple wrap for args
        await db.execute(
            """
            INSERT INTO operators (id, username, password_hash, created_at, deleted_at)
            VALUES ($1, $2, $3, $4, NULL)
            """,
            operator_id, op["username"], password_hash, now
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