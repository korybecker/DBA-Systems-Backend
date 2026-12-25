"""
backend/markets/service.py

Market service for database operations.
Handles fetching and admin CRUD for tracked markets (soft-delete only).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

import asyncpg

from core.demo import DEMO_ORG_ID


def _decode_platform_config(value: Any) -> Optional[dict]:
    """Stored as JSON text (repo convention); validate to a dict or None."""
    if not value:
        return None
    if isinstance(value, dict):
        return value
    try:
        decoded = json.loads(value)
    except (TypeError, ValueError):
        return None
    return decoded if isinstance(decoded, dict) else None


def _row_to_market(row) -> dict:
    market = dict(row)
    market["platform_config"] = _decode_platform_config(market.get("platform_config"))
    return market



class MarketService:
    """Service class for market database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def get_markets(self, organization_id: Optional[str] = None) -> list[dict]:
        """
        Fetch all active (non-deleted) markets from the database.

        The demo organization only ever sees its own seeded sandbox markets
        (markets.organization_id = demo org). Real organizations keep the
        shared platform market list (global rows + any org-owned rows).

        Returns:
            List of market dicts with keys: id, city, state, median_price, is_active.
        """
        if organization_id == DEMO_ORG_ID:
            rows = await self.db.fetch(
                """
                SELECT id, city, state, median_price, is_active, platform_config
                FROM markets
                WHERE deleted_at IS NULL AND organization_id = $1
                ORDER BY state ASC, city ASC
                """,
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id, city, state, median_price, is_active, platform_config
                FROM markets
                WHERE deleted_at IS NULL
                ORDER BY state ASC, city ASC
                """
            )
        return [_row_to_market(row) for row in rows]

    async def get_market_by_id(self, market_id: str) -> Optional[dict]:
        """Fetch one non-deleted market by id, or None when missing/deleted."""
        row = await self.db.fetchrow(
            """
            SELECT id, city, state, median_price, is_active, platform_config
            FROM markets
            WHERE id = $1 AND deleted_at IS NULL
            """,
            market_id,
        )
        return _row_to_market(row) if row else None

    async def create_market(
        self,
        city: str,
        state: str,
        median_price: int,
        is_active: bool = False,
        platform_config: Optional[dict] = None,
        organization_id: Optional[str] = None,
    ) -> dict:
        """
        Insert a new market and return it.

        `is_active` is normalized to 0/1 because the column is INTEGER (the
        response schema coerces it back to a bool on the wire).
        `platform_config` is JSON text in the DB and a dict on the wire.
        """
        market_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        config_text = json.dumps(platform_config) if platform_config is not None else None
        await self.db.execute(
            """
            INSERT INTO markets
                (id, city, state, median_price, is_active, created_at, updated_at, platform_config, organization_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            """,
            market_id,
            city,
            state,
            median_price,
            1 if is_active else 0,
            now,
            now,
            config_text,
            organization_id,
        )
        return {
            "id": market_id,
            "city": city,
            "state": state,
            "median_price": median_price,
            "is_active": is_active,
            "platform_config": platform_config,
        }

    async def update_market(self, market_id: str, fields: dict) -> Optional[dict]:
        """
        Update any mutable market fields. Returns the updated market, or None
        when the market does not exist (or was already soft-deleted).
        """
        set_clauses: list[str] = []
        params: list = []
        param_idx = 1

        for key in ("city", "state", "median_price", "is_active", "platform_config"):
            if key in fields:
                value = fields[key]
                if key == "is_active":
                    value = 1 if value else 0
                elif key == "platform_config":
                    value = json.dumps(value) if value is not None else None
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
