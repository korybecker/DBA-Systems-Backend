"""
backend/markets/service.py

Market service for database operations.
Handles fetching tracked markets from the database.
"""

from __future__ import annotations

import asyncpg


class MarketService:
    """Service class for market database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_markets(self) -> list[dict]:
        """
        Fetch all markets from the database.

        Returns:
            List of market dicts with keys: id, city, state, median_price, is_active.
        """
        # Replaced execute + cursor with fetch
        rows = await self.db.fetch(
            "SELECT id, city, state, median_price, is_active FROM markets"
        )
        return [dict(row) for row in rows]