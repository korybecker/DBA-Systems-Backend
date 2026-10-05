"""
backend/markets/service.py

Market service for database operations.
Handles fetching and admin CRUD for tracked markets (soft-delete only).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg


class MarketService:
    """Service class for market database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_markets(self) -> list[dict]:
        """
        Fetch all active (non-deleted) markets from the database.

        Returns:
            List of market dicts with keys: id, city, state, median_price, is_active.
        """
        rows = await self.db.fetch(
            """
            SELECT id, city, state, median_price, is_active
            FROM markets
            WHERE deleted_at IS NULL
            ORDER BY state ASC, city ASC
            """
        )
        return [dict(row) for row in rows]

    async def get_market_by_id(self, market_id: str) -> Optional[dict]:
        """Fetch one non-deleted market by id, or None when missing/deleted."""
        row = await self.db.fetchrow(
            """
            SELECT id, city, state, median_price, is_active
            FROM markets
            WHERE id = $1 AND deleted_at IS NULL
            """,
            market_id,
        )
        return dict(row) if row else None

    async def create_market(
        self,
        city: str,
        state: str,
        median_price: int,
        is_active: bool = False,
    ) -> dict:
        """
        Insert a new market and return it.

        `is_active` is normalized to 0/1 because the column is INTEGER (the
        response schema coerces it back to a bool on the wire).
        """
        market_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO markets
                (id, city, state, median_price, is_active, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            market_id,
            city,
            state,
            median_price,
            1 if is_active else 0,
            now,
            now,
        )
        return {
            "id": market_id,
            "city": city,
            "state": state,
            "median_price": median_price,
            "is_active": is_active,
        }

    async def update_market(self, market_id: str, fields: dict) -> Optional[dict]:
        """
        Update any mutable market fields. Returns the updated market, or None
        when the market does not exist (or was already soft-deleted).
        """
        set_clauses: list[str] = []
        params: list = []
        param_idx = 1

        for key in ("city", "state", "median_price", "is_active"):
            if key in fields:
                value = fields[key]
                if key == "is_active":
                    value = 1 if value else 0
                set_clauses.append(f"{key} = ${param_idx}")
                params.append(value)
                param_idx += 1

        now = datetime.now(timezone.utc).isoformat()
        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(market_id)
        id_idx = param_idx

        status = await self.db.execute(
            f"""
            UPDATE markets
            SET {', '.join(set_clauses)}
            WHERE id = ${id_idx} AND deleted_at IS NULL
            """,
            *params,
        )
        if int(status.split()[-1]) == 0:
            return None

        return await self.get_market_by_id(market_id)

    async def soft_delete_market(self, market_id: str) -> bool:
        """Soft-delete a market by stamping deleted_at (never hard-delete)."""
        now = datetime.now(timezone.utc).isoformat()
        status = await self.db.execute(
            """
            UPDATE markets
            SET deleted_at = $1, updated_at = $1
            WHERE id = $2 AND deleted_at IS NULL
            """,
            now,
            market_id,
        )
        return int(status.split()[-1]) > 0
