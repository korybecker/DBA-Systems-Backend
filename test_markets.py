"""
backend/test_markets.py

Tests for the market CRUD slice (migration 036 + markets/*).

  Service (markets/service.py):
  1. get_markets returns active (non-deleted) rows ordered by state/city
  2. create_market inserts and normalizes is_active to 0/1
  3. update_market patches any subset of fields; missing id -> None
  4. soft_delete_market stamps deleted_at; deleted rows disappear from reads
  5. get_market_by_id returns None for deleted/missing rows

  Schemas (markets/schemas.py):
  6. state uppercased, city trimmed, blank city rejected, negative price
     rejected, update payload exclude_unset semantics

  Router (markets/router.py):
  7. create/update/delete handlers return the response / 204; missing id
     raises 404 RFC 7807

Sync wrappers over asyncio.run so the suite runs under plain pytest.

Run: pytest backend/test_markets.py
"""
import asyncio
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("ALGORITHM", "HS256")

import pytest
from pydantic import ValidationError
from fastapi import HTTPException
from types import SimpleNamespace

from markets.schemas import MarketCreateRequest, MarketUpdateRequest
from markets.service import MarketService
from markets.router import (
    create_market as router_create_market,
    delete_market as router_delete_market,
    update_market as router_update_market,
)


# ─────────────────────────────────────────────────────────────────────────────
# In-memory asyncpg stand-in for the markets table
# ─────────────────────────────────────────────────────────────────────────────

class FakeDB:
    def __init__(self):
        self.markets = {}  # id -> row

    def add_market(self, market_id, *, city, state, median_price, is_active=0,
                   deleted_at=None):
        self.markets[market_id] = {
            "id": market_id, "city": city, "state": state,
            "median_price": median_price, "is_active": is_active,
            "created_at": None, "updated_at": None, "deleted_at": deleted_at,
        }

    def _normalize(self, query: str) -> str:
        return " ".join(query.split())

    async def fetch(self, query, *params):
        q = self._normalize(query)
        if "FROM markets" in q and "deleted_at IS NULL" in q and "ORDER BY" in q:
            rows = [dict(r) for r in self.markets.values() if r["deleted_at"] is None]
            rows.sort(key=lambda r: (r["state"], r["city"]))
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        if "FROM markets" in q and "WHERE id = $1 AND deleted_at IS NULL" in q:
            row = self.markets.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            return dict(row)
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def execute(self, query, *params):
        q = self._normalize(query)
        if q.startswith("INSERT INTO markets"):
            self.markets[params[0]] = {
                "id": params[0], "city": params[1], "state": params[2],
                "median_price": params[3], "is_active": params[4],
                "created_at": params[5], "updated_at": params[6],
                "deleted_at": None,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE markets SET"):
            if "SET deleted_at" in q:
                row = self.markets.get(params[1])
                if not row or row.get("deleted_at") is not None:
                    return "UPDATE 0"
                row["deleted_at"] = params[0]
                row["updated_at"] = params[0]
                return "UPDATE 1"
            match = re.search(r"SET (.*?) WHERE id = \$(\d+)", q)
            assignments = [a.strip() for a in match.group(1).split(",")]
            market_id = params[int(match.group(2)) - 1]
            row = self.markets.get(market_id)
            if not row or row.get("deleted_at") is not None:
                return "UPDATE 0"
            for i, assignment in enumerate(assignments):
                row[assignment.split(" = ")[0].strip()] = params[i]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")


def _request(db):
    return SimpleNamespace(
        url=SimpleNamespace(path="/api/markets"),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _admin_user():
    return {"role": "admin", "organization_id": "org-1", "sub": "admin"}


def run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# 1-5. Service
# ─────────────────────────────────────────────────────────────────────────────

def test_get_markets_orders_and_excludes_deleted():
    async def scenario():
        db = FakeDB()
        db.add_market("m-tx", city="Austin", state="TX", median_price=100)
        db.add_market("m-tn", city="Nashville", state="TN", median_price=200)
        db.add_market("m-dead", city="Memphis", state="TN", median_price=300, deleted_at="2026-01-01T00:00:00+00:00")

        markets = await MarketService(db).get_markets()

        assert [m["id"] for m in markets] == ["m-tn", "m-tx"]

    run(scenario())


def test_create_market_normalizes_is_active_and_returns_row():
    async def scenario():
        db = FakeDB()
        created = await MarketService(db).create_market(
            city="Tampa", state="FL", median_price=25000000, is_active=True
        )
        assert created["is_active"] is True
        assert db.markets[created["id"]]["is_active"] == 1
        stored = await MarketService(db).get_market_by_id(created["id"])
        assert stored["city"] == "Tampa"

    run(scenario())


def test_update_market_patches_subset_and_missing_returns_none():
    async def scenario():
        db = FakeDB()
        db.add_market("m1", city="Reno", state="NV", median_price=100)
        service = MarketService(db)

        updated = await service.update_market(
            "m1", {"median_price": 999, "is_active": True}
        )
        assert updated["median_price"] == 999
        assert updated["is_active"] is True or updated["is_active"] == 1
        assert updated["city"] == "Reno"
        assert db.markets["m1"]["is_active"] == 1

        assert await service.update_market("nope", {"city": "X"}) is None

    run(scenario())


def test_soft_delete_market_hides_it_from_reads():
    async def scenario():
        db = FakeDB()
        db.add_market("m1", city="Reno", state="NV", median_price=100)
        service = MarketService(db)

        assert await service.soft_delete_market("m1") is True
        assert await service.get_market_by_id("m1") is None
        assert await service.get_markets() == []
        # Deleting again is a no-op -> False (row already soft-deleted).
        assert await service.soft_delete_market("m1") is False

    run(scenario())


# ─────────────────────────────────────────────────────────────────────────────
# 6. Schemas
# ─────────────────────────────────────────────────────────────────────────────

def test_market_schema_normalization_and_validation():
    req = MarketCreateRequest(city="  Nashville  ", state="tn", median_price=100)
    assert req.city == "Nashville"
    assert req.state == "TN"

    update = MarketUpdateRequest(state="tx", is_active=False)
    assert update.model_dump(exclude_unset=True) == {"state": "TX", "is_active": False}

    with pytest.raises(ValidationError):
        MarketCreateRequest(city="   ", state="TN", median_price=1)
    with pytest.raises(ValidationError):
        MarketCreateRequest(city="Austin", state="TX", median_price=-1)


# ─────────────────────────────────────────────────────────────────────────────
# 7. Router handlers
# ─────────────────────────────────────────────────────────────────────────────

def test_router_create_update_delete_handlers():
    async def scenario():
        db = FakeDB()

        created = await router_create_market(
            _request(db),
            MarketCreateRequest(city="Boise", state="ID", median_price=500, is_active=True),
            current_user=_admin_user(),
        )
        assert created.city == "Boise"
        assert created.state == "ID"
        market_id = created.id

        updated = await router_update_market(
            _request(db),
            market_id,
            MarketUpdateRequest(median_price=750),
            current_user=_admin_user(),
        )
        assert updated.median_price == 750

        deleted = await router_delete_market(
            _request(db), market_id, current_user=_admin_user()
        )
        assert deleted.status_code == 204

    run(scenario())


def test_router_update_and_delete_missing_raise_404_rfc7807():
    async def scenario():
        db = FakeDB()
        with pytest.raises(HTTPException) as update_exc:
            await router_update_market(
                _request(db),
                "missing",
                MarketUpdateRequest(city="Nowhere"),
                current_user=_admin_user(),
            )
        assert update_exc.value.status_code == 404
        assert update_exc.value.detail["type"].endswith("/not-found")

        with pytest.raises(HTTPException) as delete_exc:
            await router_delete_market(
                _request(db), "missing", current_user=_admin_user()
            )
        assert delete_exc.value.status_code == 404

    run(scenario())
