"""
backend/core/db.py

Shared database transaction helper.

Services are constructed with `self.db` bound to either the app-state asyncpg
pool (main.py lifespan) or a plain asyncpg connection (scripts, background
tasks, tests). A multi-step write must run as one unit of work, so this helper
centralizes the acquire/transaction dance instead of repeating it:

    from core.db import transaction

    async with transaction(self.db) as conn:
        await conn.execute(...)
        await conn.execute(...)

- Pool: `db.acquire()` yields a connection and the block runs inside a real
  transaction, so a mid-block failure rolls every statement back.
- Plain connection / test double: it is used directly as the connection. The
  connection exposes the same execute/fetch/fetchrow surface, so callers are
  written once for both.

Never hold this transaction open across network I/O (httpx / Twilio /
Documenso / Resend): do the external call outside the block and persist its
result inside a fresh one.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator


@asynccontextmanager
async def transaction(db) -> AsyncIterator:
    """Yield a connection whose statements commit (or roll back) together."""
    if hasattr(db, "acquire"):
        async with db.acquire() as conn:
            async with conn.transaction():
                yield conn
    else:
        # Already a connection: asyncpg connections are not acquired, and the
        # test doubles used in the suite are single-connection fakes.
        yield db
