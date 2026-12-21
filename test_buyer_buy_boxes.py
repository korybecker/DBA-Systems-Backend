"""
backend/test_buyer_buy_boxes.py

Task 1.2 — multiple structured investment buy boxes per buyer:
relational model + migration 085, criteria vocabulary, unspecified vs explicit
restrictions, hard requirements vs preferences, independent boxes (no cross-box
criteria merging), lifecycle (create/edit/duplicate/deactivate/archive),
min/max + money validation, audit history (who/when), manual buy-box market
attribution precedence over inferred data, org scoping, router RFC 7807 shapes
and matching-readiness indexes.
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import re
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from buyers.router import (
    archive_buyer_buy_box,
    create_buyer_buy_box,
    deactivate_buyer_buy_box,
    duplicate_buyer_buy_box,
    get_buyer_buy_box,
    get_buyer_buy_box_history,
    get_buyer_buy_box_item_history,
    get_buyer_market_attribution,
    list_buyer_buy_boxes,
    reactivate_buyer_buy_box,
    update_buyer_buy_box,
)
from buyers.schemas import (
    BUY_BOX_COVERAGE_NATIONWIDE,
    BUY_BOX_COVERAGE_STATEWIDE,
    BUY_BOX_CRITERIA,
    BUY_BOX_OCCUPANCY_PREFERENCES,
    BUY_BOX_PROPERTY_TYPES,
    BUY_BOX_RENOVATION_SEVERITIES,
    DEFAULT_BUY_BOX_HARD_REQUIREMENTS,
    VALID_FUNDING_METHODS,
    VALID_INVESTMENT_STRATEGIES,
    BuyerBuyBoxCreateRequest,
    BuyerBuyBoxDuplicateRequest,
    BuyerBuyBoxUpdateRequest,
)
from buyers.service import (
    BuyerBuyBoxService,
    BuyerBuyBoxStateError,
    BuyerBuyBoxValidationError,
)
from test_buyers import FakeDB


# ─────────────────────────────────────────────────────────────────────────────
# Fake DB support for the buy box tables
# ─────────────────────────────────────────────────────────────────────────────

_CHILD_TABLES = (
    "buyer_buy_box_property_types",
    "buyer_buy_box_renovation_severities",
    "buyer_buy_box_occupancy_preferences",
    "buyer_buy_box_funding_preferences",
    "buyer_buy_box_markets",
    "buyer_buy_box_zips",
    "buyer_buy_box_counties",
    "buyer_buy_box_requirements",
)


class BuyBoxFakeDB(FakeDB):
    """FakeDB extended with buyer_buy_boxes + child tables + history."""

    def __init__(self):
        super().__init__()
        self.buyer_buy_boxes: dict[str, dict] = {}
        self.buyer_buy_box_history: dict[str, dict] = {}
        self.buy_box_children: dict[str, dict[str, dict]] = {
            table: {} for table in _CHILD_TABLES
        }

    @staticmethod
    def _insert_row(q: str, params: tuple) -> dict:
        match = re.match(
            r"INSERT INTO (\w+)\s*\((.*?)\)\s*VALUES\s*\((.*?)\)", q, re.S
        )
        assert match, f"Unparseable INSERT: {q}"
        columns = [c.strip() for c in match.group(2).split(",")]
        placeholders = [int(n) for n in re.findall(r"\$(\d+)", match.group(3))]
        assert len(columns) == len(placeholders), q
        return {col: params[idx - 1] for col, idx in zip(columns, placeholders)}

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        if q.startswith(
            "SELECT id, organization_id, is_nationwide FROM buyers "
            "WHERE id = $1 AND deleted_at IS NULL"
        ):
            row = self.buyers.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if (
                "organization_id = $2" in q
                and len(params) > 1
                and params[1]
                and row.get("organization_id") not in (None, params[1])
            ):
                return None
            return {
                "id": row["id"],
                "organization_id": row.get("organization_id"),
                "is_nationwide": row.get("is_nationwide", 0),
            }
        if q.startswith("SELECT * FROM buyer_buy_boxes WHERE id = $1 AND buyer_id = $2"):
            row = self.buyer_buy_boxes.get(params[0])
            if not row or row.get("buyer_id") != params[1]:
                return None
            return dict(row)
        if q.startswith("SELECT id FROM buyer_buy_boxes WHERE id = $1 AND buyer_id = $2"):
            row = self.buyer_buy_boxes.get(params[0])
            if not row or row.get("buyer_id") != params[1]:
                return None
            return {"id": row["id"]}
        return await super().fetchrow(query, *params)

    async def fetch(self, query, *params):
        q = self._normalize(query)
        if "FROM buyer_buy_box_history h" in q:
            rows = [
                dict(r)
                for r in self.buyer_buy_box_history.values()
                if r.get("buyer_id") == params[0]
            ]
            if "AND h.buy_box_id = $2" in q:
                rows = [r for r in rows if r.get("buy_box_id") == params[1]]
            for row in rows:
                op = self.operators.get(row.get("actor_operator_id"))
                if op:
                    display = f"{op.get('first_name', '')} {op.get('last_name', '')}".strip()
                    row["actor_display_name"] = display or op.get("username")
                else:
                    row["actor_display_name"] = None
            rows.sort(
                key=lambda r: (r.get("created_at") or "", r.get("id") or ""),
                reverse=True,
            )
            return rows
        if q.startswith("SELECT * FROM buyer_buy_boxes WHERE buyer_id = $1"):
            rows = [
                dict(r)
                for r in self.buyer_buy_boxes.values()
                if r.get("buyer_id") == params[0]
            ]
            if "AND is_active = 1" in q:
                rows = [
                    r for r in rows
                    if r.get("is_active") == 1 and r.get("archived_at") is None
                ]
            elif "AND archived_at IS NULL" in q:
                rows = [r for r in rows if r.get("archived_at") is None]
            rows.sort(
                key=lambda r: (
                    r.get("archived_at") is not None,
                    0 if r.get("is_active") else 1,
                    r.get("created_at") or "",
                    r.get("id") or "",
                )
            )
            return rows
        table_match = re.search(r"FROM (buyer_buy_box_\w+)", q)
        if table_match and table_match.group(1) in self.buy_box_children:
            wanted = set(params[0])
            rows = [
                dict(r)
                for r in self.buy_box_children[table_match.group(1)].values()
                if r.get("buy_box_id") in wanted and r.get("deleted_at") is None
            ]
            return rows
        return await super().fetch(query, *params)

    async def execute(self, query, *params):
        q = self._normalize(query)
        if q.startswith("UPDATE buyer_buy_boxes SET"):
            match = re.match(
                r"UPDATE buyer_buy_boxes SET (.+?) WHERE id = \$(\d+) AND buyer_id = \$(\d+)",
                q,
                re.S,
            )
            assert match, q
            row = self.buyer_buy_boxes.get(params[int(match.group(2)) - 1])
            if not row or row.get("buyer_id") != params[int(match.group(3)) - 1]:
                return "UPDATE 0"
            for column, idx in re.findall(r"(\w+)\s*=\s*\$(\d+)", match.group(1)):
                row[column] = params[int(idx) - 1]
            return "UPDATE 1"
        if q.startswith("INSERT INTO buyer_buy_boxes "):
            row = self._insert_row(q, params)
            self.buyer_buy_boxes[row["id"]] = row
            return "INSERT 0 1"
        if q.startswith("INSERT INTO buyer_buy_box_history "):
            row = self._insert_row(q, params)
            self.buyer_buy_box_history[row["id"]] = row
            return "INSERT 0 1"
        soft_delete = re.match(
            r"UPDATE (buyer_buy_box_\w+) SET deleted_at = \$1, updated_at = \$1 "
            r"WHERE buy_box_id = \$2 AND deleted_at IS NULL",
            q,
        )
        if soft_delete and soft_delete.group(1) in self.buy_box_children:
            store = self.buy_box_children[soft_delete.group(1)]
            changed = 0
            for row in store.values():
                if row.get("buy_box_id") == params[1] and row.get("deleted_at") is None:
                    row["deleted_at"] = params[0]
                    row["updated_at"] = params[0]
                    changed += 1
            return f"UPDATE {changed}"
        insert_match = re.match(r"INSERT INTO (buyer_buy_box_\w+) ", q)
        if insert_match and insert_match.group(1) in self.buy_box_children:
            row = self._insert_row(q, params)
            self.buy_box_children[insert_match.group(1)][row["id"]] = row
            return "INSERT 0 1"
        return await super().execute(query, *params)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _request(db, path="/api/buyers/b-1/buy-boxes"):
    return SimpleNamespace(
        url=SimpleNamespace(path=path),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _buyer_rep_user(operator_id="op-1", username="rep@example.com", org="org-1"):
    return {
        "role": "employee",
        "organization_id": org,
        "operator_id": operator_id,
        "username": username,
        "sub": username,
        "buyer_dialer_access": 1,
    }


def _db() -> BuyBoxFakeDB:
    db = BuyBoxFakeDB()
    db.add_operator(
        "op-1", username="rep@example.com", first_name="Rel", last_name="Rep",
        organization_id="org-1",
    )
    db.add_operator(
        "op-2", username="lead@example.com", first_name="Lee", last_name="Lead",
        organization_id="org-1",
    )
    db.add_buyer("b-1", email="investor@example.com", org_id="org-1")
    return db


def _create_fields(**payload) -> dict:
    return BuyerBuyBoxCreateRequest(**payload).model_dump(exclude_unset=True)


def _update_fields(**payload) -> dict:
    return BuyerBuyBoxUpdateRequest(**payload).model_dump(exclude_unset=True)


def _service(db) -> BuyerBuyBoxService:
    return BuyerBuyBoxService(db)


async def _create(service, buyer_id="b-1", org="org-1", actor="op-1",
                  username="rep@example.com", **payload):
    return await service.create_buy_box(
        buyer_id,
        _create_fields(**payload),
        organization_id=org,
        actor_operator_id=actor,
        actor_username=username,
    )


async def _update(service, box_id, buyer_id="b-1", org="org-1", actor="op-1",
                  username="rep@example.com", **payload):
    return await service.update_buy_box(
        buyer_id,
        box_id,
        _update_fields(**payload),
        organization_id=org,
        actor_operator_id=actor,
        actor_username=username,
    )


def _acceptance_buy_boxes():
    return (
        _create_fields(
            name="Nashville Fix & Flip",
            investment_strategy="fix_and_flip",
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
            min_acquisition_price=150000,
            max_acquisition_price=300000,
            renovation_severities=["moderate", "heavy"],
            property_types=["single_family"],
        ),
        _create_fields(
            name="Macon Buy & Hold",
            investment_strategy="buy_and_hold",
            preferred_markets=[{"city": "Macon", "state": "GA"}],
            min_acquisition_price=40000,
            max_acquisition_price=100000,
            renovation_severities=["cosmetic"],
            property_types=["single_family", "duplex"],
        ),
    )


def _load_migration():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "085_buyer_buy_boxes.py",
    )
    spec = importlib.util.spec_from_file_location("migration_085_buy_boxes", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


# ─────────────────────────────────────────────────────────────────────────────
# Migration / schema / indexing contract
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_085_contract_schema_vocab_and_indexes():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 85
    assert migration.MIGRATION_NAME == "085_buyer_buy_boxes"
    statements = migration.get_migration_sql()
    assert statements
    sql = "\n".join(statements)
    upper = sql.upper()

    # Additive and re-runnable; never touches existing buyer attribution data.
    assert "DROP TABLE" not in upper
    assert "DELETE FROM" not in upper
    assert "DROP INDEX" not in upper
    assert "CREATE TABLE IF NOT EXISTS buyer_buy_boxes" in sql
    for table in _CHILD_TABLES + ("buyer_buy_box_history",):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    assert "REFERENCES buyers(id)" in sql
    assert "REFERENCES buyer_buy_boxes(id)" in sql

    # Required criteria columns.
    for column in (
        "name", "is_active", "investment_strategy", "coverage_scope",
        "min_acquisition_price_cents", "max_acquisition_price_cents",
        "min_arv_cents", "max_arv_cents", "max_renovation_budget_cents",
        "max_percent_of_arv", "min_projected_profit_cents",
        "min_bedrooms", "max_bedrooms", "min_bathrooms", "max_bathrooms",
        "min_square_feet", "max_square_feet", "min_year_built", "max_year_built",
        "min_lot_size_sqft", "max_lot_size_sqft", "additional_notes",
        "last_confirmed_date", "archived_at", "created_at", "updated_at",
        "created_by_operator_id", "created_by_username",
        "updated_by_operator_id", "updated_by_username",
    ):
        assert column in sql, f"missing buy box column: {column}"

    # Vocabulary parity: property types + renovation severities + criteria.
    for value in BUY_BOX_PROPERTY_TYPES + BUY_BOX_RENOVATION_SEVERITIES:
        assert f"'{value}'" in sql
    for value in BUY_BOX_CRITERIA + BUY_BOX_OCCUPANCY_PREFERENCES:
        assert f"'{value}'" in sql
    for value in VALID_INVESTMENT_STRATEGIES + VALID_FUNDING_METHODS:
        assert f"'{value}'" in sql
    assert "coverage_scope IN ('local', 'statewide', 'nationwide')" in sql
    assert "CHECK (min_acquisition_price_cents" in sql
    assert "min_acquisition_price_cents <= max_acquisition_price_cents" in sql
    assert "GENERATED" not in upper  # keep explicit columns for portability

    # Query readiness indexes for future property matching.
    for index in (
        "idx_buyer_buy_boxes_buyer_id",
        "idx_buyer_buy_boxes_active_matching",
        "idx_buyer_buy_boxes_investment_strategy",
        "idx_buyer_buy_boxes_acquisition_price",
        "idx_buyer_buy_boxes_arv",
        "idx_buyer_buy_boxes_bedrooms",
        "idx_buyer_buy_boxes_bathrooms",
        "idx_buyer_buy_boxes_square_feet",
        "idx_buyer_buy_boxes_year_built",
        "idx_buyer_buy_boxes_lot_size",
        "idx_buyer_buy_boxes_renovation_budget",
        "idx_buyer_buy_boxes_max_percent_of_arv",
        "idx_buyer_buy_boxes_min_projected_profit",
        "idx_buyer_buy_box_property_types_property_type",
        "idx_buyer_buy_box_renovation_severities_severity",
        "idx_buyer_buy_box_markets_state_city",
        "idx_buyer_buy_box_zips_zip_code",
        "idx_buyer_buy_box_counties_state_county",
        "idx_buyer_buy_box_history_buyer_id",
    ):
        assert f"CREATE INDEX IF NOT EXISTS {index}" in sql
    assert "WHERE archived_at IS NULL" in sql


def test_vocabulary_matches_requirements():
    assert BUY_BOX_PROPERTY_TYPES == (
        "single_family", "duplex", "triplex", "fourplex", "multifamily",
        "townhouse", "condominium", "manufactured_home", "vacant_land", "other",
    )
    assert BUY_BOX_RENOVATION_SEVERITIES == (
        "turnkey", "cosmetic", "moderate", "heavy", "full_gut", "teardown",
    )
    assert set(BUY_BOX_CRITERIA) >= {
        "geography", "investment_strategy", "acquisition_price", "arv",
        "property_types", "bedrooms", "bathrooms", "square_feet", "year_built",
        "lot_size", "renovation_budget", "renovation_severity", "occupancy",
        "funding", "max_percent_of_arv", "min_projected_profit",
    }
    assert DEFAULT_BUY_BOX_HARD_REQUIREMENTS == (
        "geography", "investment_strategy", "acquisition_price", "property_types",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Acceptance criteria — two independent buy boxes
# ─────────────────────────────────────────────────────────────────────────────

def test_acceptance_two_independent_buy_boxes_are_never_combined():
    async def run():
        db = _db()
        service = _service(db)
        a_fields, b_fields = _acceptance_buy_boxes()
        box_a = await service.create_buy_box(
            "b-1", a_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        box_b = await service.create_buy_box(
            "b-1", b_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        listed = await service.list_buy_boxes("b-1", organization_id="org-1")
        active = await service.list_active_buy_boxes("b-1")

        assert [b["id"] for b in listed] == [box_a["id"], box_b["id"]]
        assert [b["id"] for b in active] == [box_a["id"], box_b["id"]]

        # Box A — Nashville fix & flip, $150k–$300k, moderate/heavy.
        assert box_a["name"] == "Nashville Fix & Flip"
        assert box_a["investment_strategy"] == "fix_and_flip"
        assert box_a["preferred_markets"] == [
            {"id": box_a["preferred_markets"][0]["id"], "city": "Nashville", "state": "TN"}
        ]
        assert box_a["min_acquisition_price"] == 150000
        assert box_a["max_acquisition_price"] == 300000
        assert box_a["renovation_severities"] == ["moderate", "heavy"]
        assert box_a["specified_criteria"] == [
            "geography", "investment_strategy", "acquisition_price",
            "property_types", "renovation_severity",
        ]

        # Box B — Macon buy & hold, $40k–$100k, cosmetic ONLY.
        assert box_b["investment_strategy"] == "buy_and_hold"
        assert "GA" in [m["state"] for m in box_b["preferred_markets"]]
        assert "TN" not in [m["state"] for m in box_b["preferred_markets"]]
        assert box_b["min_acquisition_price"] == 40000
        assert box_b["max_acquisition_price"] == 100000
        assert box_b["renovation_severities"] == ["cosmetic"]

        # A $250k Macon property cannot qualify via Box A's price ceiling:
        # Box A's ceiling exists only on Box A, which is TN-only; Box B's
        # ceiling on Macon is $100k. No buyer-level criterion was created and
        # changing Box B never leaks into Box A.
        assert box_a["max_acquisition_price"] == 300000
        assert box_b["max_acquisition_price"] == 100000
        assert box_b["max_acquisition_price"] < 250000
        assert {m["state"] for m in box_a["preferred_markets"]} == {"TN"}
        assert "max_acquisition_price" not in db.buyers["b-1"]
        assert not hasattr(service, "match_buyer_property")

        updated_b = await _update(
            service, box_b["id"], max_acquisition_price=125000,
            renovation_severities=["cosmetic", "moderate"],
        )
        refreshed_a = await service.get_buy_box("b-1", box_a["id"], organization_id="org-1")
        assert updated_b["max_acquisition_price"] == 125000
        assert refreshed_a["max_acquisition_price"] == 300000
        assert refreshed_a["renovation_severities"] == ["moderate", "heavy"]
        assert updated_b["preferred_markets"][0]["state"] == "GA"

    asyncio.run(run())


def test_archive_excludes_box_from_active_matching_but_keeps_it_historically_accessible():
    async def run():
        db = _db()
        service = _service(db)
        a_fields, b_fields = _acceptance_buy_boxes()
        box_a = await service.create_buy_box(
            "b-1", a_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        box_b = await service.create_buy_box(
            "b-1", b_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        archived = await service.archive_buy_box(
            "b-1", box_a["id"], organization_id="org-1",
            actor_operator_id="op-2", actor_username="lead@example.com",
        )
        assert archived["archived_at"] is not None
        assert archived["is_archived"] is True
        assert archived["is_active"] is False

        active = await service.list_active_buy_boxes("b-1")
        assert [b["id"] for b in active] == [box_b["id"]]

        default_list = await service.list_buy_boxes("b-1", organization_id="org-1")
        assert [b["id"] for b in default_list] == [box_b["id"]]

        all_list = await service.list_buy_boxes(
            "b-1", organization_id="org-1", include_archived=True
        )
        assert [b["id"] for b in all_list] == [box_b["id"], box_a["id"]]
        archived_again = next(b for b in all_list if b["id"] == box_a["id"])
        assert archived_again["name"] == "Nashville Fix & Flip"
        assert archived_again["max_acquisition_price"] == 300000
        assert archived_again["preferred_markets"][0]["city"] == "Nashville"

        # Still individually addressable for historical inspection.
        fetched = await service.get_buy_box("b-1", box_a["id"], organization_id="org-1")
        assert fetched["is_archived"] is True
        assert fetched["renovation_severities"] == ["moderate", "heavy"]

        # Lifecycle guards: archived boxes are read-only, cannot reactivate.
        with pytest.raises(BuyerBuyBoxStateError):
            await _update(service, box_a["id"], max_acquisition_price=350000)
        with pytest.raises(BuyerBuyBoxStateError):
            await service.set_buy_box_active(
                "b-1", box_a["id"], True, organization_id="org-1"
            )

        # Idempotent archive does not append a second archived history row.
        await service.archive_buy_box(
            "b-1", box_a["id"], organization_id="org-1",
            actor_operator_id="op-2", actor_username="lead@example.com",
        )
        history = await service.get_history(
            "b-1", box_id=box_a["id"], organization_id="org-1"
        )
        assert [h["action"] for h in history].count("archived") == 1

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Unspecified vs explicit + hard requirements vs preferences
# ─────────────────────────────────────────────────────────────────────────────

def test_unspecified_criteria_stay_null_or_empty_and_are_not_restrictions():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(service, name="Minimal Box")
        # Scalars are NULL, lists are empty — never coerced to 0/false/defaults.
        assert box["min_acquisition_price"] is None
        assert box["max_acquisition_price"] is None
        assert box["min_arv"] is None
        assert box["max_arv"] is None
        assert box["max_renovation_budget"] is None
        assert box["max_percent_of_arv"] is None
        assert box["min_projected_profit"] is None
        assert box["min_bedrooms"] is None
        assert box["max_bedrooms"] is None
        assert box["min_bathrooms"] is None
        assert box["max_bathrooms"] is None
        assert box["min_square_feet"] is None
        assert box["max_square_feet"] is None
        assert box["min_year_built"] is None
        assert box["max_year_built"] is None
        assert box["min_lot_size_sqft"] is None
        assert box["max_lot_size_sqft"] is None
        assert box["investment_strategy"] is None
        assert box["coverage_scope"] == "local"
        assert box["preferred_markets"] == []
        assert box["preferred_zip_codes"] == []
        assert box["excluded_zip_codes"] == []
        assert box["counties"] == []
        assert box["property_types"] == []
        assert box["renovation_severities"] == []
        assert box["occupancy_preferences"] == []
        assert box["funding_preferences"] == []
        assert box["specified_criteria"] == []
        assert box["preference_criteria"] == []
        assert box["hard_requirements"] == list(DEFAULT_BUY_BOX_HARD_REQUIREMENTS)

        # Explicit restriction: setting a minimum price without a max leaves
        # the max unspecified (open-ended), and the criterion is now listed.
        updated = await _update(service, box["id"], min_acquisition_price=100000)
        assert updated["min_acquisition_price"] == 100000
        assert updated["max_acquisition_price"] is None
        assert "acquisition_price" in updated["specified_criteria"]

        # Explicit null clears a scalar; it returns to unspecified.
        cleared = await _update(service, box["id"], min_acquisition_price=None)
        assert cleared["min_acquisition_price"] is None
        assert "acquisition_price" not in cleared["specified_criteria"]

        # Explicit empty list clears an explicit list restriction.
        with_types = await _update(
            service, box["id"], property_types=["single_family"]
        )
        assert with_types["property_types"] == ["single_family"]
        assert "property_types" in with_types["specified_criteria"]
        cleared_types = await _update(service, box["id"], property_types=[])
        assert cleared_types["property_types"] == []
        assert "property_types" not in cleared_types["specified_criteria"]
        assert "property_types" not in cleared_types["preference_criteria"]

    asyncio.run(run())


def test_hard_requirements_distinguish_automatic_exclusions_from_preferences():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service,
            name="Hard vs Preference",
            investment_strategy="fix_and_flip",
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
            min_acquisition_price=150000,
            max_acquisition_price=300000,
            property_types=["single_family"],
            max_renovation_budget=60000,
            renovation_severities=["heavy"],
            max_percent_of_arv=75,
            occupancy_preferences=["vacant"],
        )
        # Defaults mark core fit as hard; value-add criteria stay preferences.
        assert box["hard_requirements"] == [
            "geography", "investment_strategy", "acquisition_price", "property_types",
        ]
        assert box["preference_criteria"] == [
            "renovation_budget", "renovation_severity", "occupancy", "max_percent_of_arv",
        ]
        assert set(box["specified_criteria"]) == set(
            box["hard_requirements"] + box["preference_criteria"]
        )

        # Caller can make renovation severity hard and demote geography.
        updated = await _update(
            service,
            box["id"],
            hard_requirements=["investment_strategy", "acquisition_price", "renovation_severity"],
        )
        assert updated["hard_requirements"] == [
            "investment_strategy", "acquisition_price", "renovation_severity",
        ]
        assert "geography" in updated["preference_criteria"]
        assert "renovation_severity" not in updated["preference_criteria"]

        # Explicitly no hard requirements => everything specified is preference.
        none_hard = await _update(service, box["id"], hard_requirements=[])
        assert none_hard["hard_requirements"] == []
        assert none_hard["preference_criteria"] == none_hard["specified_criteria"]

        with pytest.raises(ValidationError):
            BuyerBuyBoxCreateRequest(name="Bad", hard_requirements=["not_a_criterion"])

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Field coverage — all criteria persist and round-trip
# ─────────────────────────────────────────────────────────────────────────────

def test_all_supported_buy_box_criteria_round_trip():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service,
            name="Everything Box",
            is_active=True,
            investment_strategy="brrrr",
            coverage_scope="local",
            preferred_markets=[
                {"city": "Nashville", "state": "TN"},
                {"city": "Macon", "state": "GA"},
            ],
            preferred_zip_codes=["37201", "37203-1234", "37201"],
            excluded_zip_codes=["37299"],
            counties=[{"county": "Davidson County", "state": "tn"}],
            min_acquisition_price=150000,
            max_acquisition_price=300000,
            min_arv=250000,
            max_arv=450000,
            min_bedrooms=2,
            max_bedrooms=5,
            min_bathrooms=1.5,
            max_bathrooms=3.5,
            min_square_feet=900,
            max_square_feet=2800,
            min_year_built=1950,
            max_year_built=2010,
            min_lot_size_sqft=4000,
            max_lot_size_sqft=20000,
            max_renovation_budget=75000,
            max_percent_of_arv=72.5,
            min_projected_profit=35000,
            property_types=list(BUY_BOX_PROPERTY_TYPES),
            renovation_severities=list(BUY_BOX_RENOVATION_SEVERITIES),
            occupancy_preferences=list(BUY_BOX_OCCUPANCY_PREFERENCES),
            funding_preferences=list(VALID_FUNDING_METHODS),
            additional_notes="Prefers off-market sellers.",
            last_confirmed_date="2026-12-20",
        )
        assert box["name"] == "Everything Box"
        assert box["is_active"] is True
        assert box["investment_strategy"] == "brrrr"
        assert box["coverage_scope"] == "local"
        assert [m["city"] for m in box["preferred_markets"]] == ["Macon", "Nashville"]
        assert box["preferred_zip_codes"] == ["37201", "37203"]
        assert box["excluded_zip_codes"] == ["37299"]
        assert box["counties"][0]["county"] == "Davidson County"
        assert box["counties"][0]["state"] == "TN"
        assert box["min_acquisition_price"] == 150000
        assert box["max_acquisition_price"] == 300000
        assert box["min_arv"] == 250000
        assert box["max_arv"] == 450000
        assert box["min_bedrooms"] == 2
        assert box["max_bedrooms"] == 5
        assert box["min_bathrooms"] == 1.5
        assert box["max_bathrooms"] == 3.5
        assert box["min_square_feet"] == 900
        assert box["max_square_feet"] == 2800
        assert box["min_year_built"] == 1950
        assert box["max_year_built"] == 2010
        assert box["min_lot_size_sqft"] == 4000
        assert box["max_lot_size_sqft"] == 20000
        assert box["max_renovation_budget"] == 75000
        assert box["max_percent_of_arv"] == 72.5
        assert box["min_projected_profit"] == 35000
        assert box["property_types"] == list(BUY_BOX_PROPERTY_TYPES)
        assert box["renovation_severities"] == list(BUY_BOX_RENOVATION_SEVERITIES)
        assert box["occupancy_preferences"] == list(BUY_BOX_OCCUPANCY_PREFERENCES)
        assert box["funding_preferences"] == list(VALID_FUNDING_METHODS)
        assert box["additional_notes"] == "Prefers off-market sellers."
        assert box["last_confirmed_date"] == "2026-12-20"
        assert box["created_by_operator_id"] == "op-1"
        assert box["created_by_username"] == "rep@example.com"
        assert box["updated_by_operator_id"] == "op-1"
        assert box["created_at"] and box["updated_at"]

        # Monetary storage is integer cents, not floats.
        raw = db.buyer_buy_boxes[box["id"]]
        assert raw["min_acquisition_price_cents"] == 15000000
        assert raw["max_acquisition_price_cents"] == 30000000
        assert raw["max_renovation_budget_cents"] == 7500000
        assert raw["min_projected_profit_cents"] == 3500000

        # Reload from persisted rows preserves every criterion.
        reloaded = await service.get_buy_box("b-1", box["id"], organization_id="org-1")
        assert reloaded["property_types"] == list(BUY_BOX_PROPERTY_TYPES)
        assert reloaded["preferred_markets"] == box["preferred_markets"]
        assert reloaded["excluded_zip_codes"] == ["37299"]

    asyncio.run(run())


def test_coverage_scopes_statewide_and_nationwide():
    async def run():
        db = _db()
        service = _service(db)
        statewide = await _create(
            service,
            name="TN Statewide",
            coverage_scope="statewide",
            preferred_markets=[{"city": None, "state": "TN"}],
        )
        assert statewide["coverage_scope"] == BUY_BOX_COVERAGE_STATEWIDE
        nationwide = await _create(
            service,
            name="US Wide",
            coverage_scope="nationwide",
            excluded_zip_codes=["90210"],
        )
        assert nationwide["coverage_scope"] == BUY_BOX_COVERAGE_NATIONWIDE
        assert "geography" in nationwide["specified_criteria"]

        # Schema accepts partial criteria; the service enforces the merged
        # statewide-needs-a-state rule (also reachable through the router).
        with pytest.raises(BuyerBuyBoxValidationError):
            await service.create_buy_box(
                "b-1",
                _create_fields(name="Bad statewide", coverage_scope="statewide"),
                organization_id="org-1",
            )
        with pytest.raises(ValidationError):
            BuyerBuyBoxCreateRequest(name="Bad scope", coverage_scope="global")

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Validation — ranges, money, ZIPs, dates
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize(
    "payload",
    [
        {"min_acquisition_price": 300000, "max_acquisition_price": 150000},
        {"min_arv": 400000, "max_arv": 200000},
        {"min_bedrooms": 5, "max_bedrooms": 2},
        {"min_bathrooms": 3.5, "max_bathrooms": 1.5},
        {"min_square_feet": 2500, "max_square_feet": 1000},
        {"min_year_built": 2000, "max_year_built": 1950},
        {"min_lot_size_sqft": 10000, "max_lot_size_sqft": 5000},
    ],
)
def test_schema_rejects_inverted_min_max_pairs(payload):
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Invalid range", **payload)


def test_service_rejects_inverted_range_against_existing_persisted_values():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service,
            name="Range Guard",
            min_acquisition_price=150000,
            max_acquisition_price=300000,
            min_bedrooms=2,
            max_bedrooms=4,
            min_arv=250000,
            max_arv=400000,
            min_bathrooms=1,
            max_bathrooms=2.5,
            min_square_feet=1000,
            max_square_feet=2000,
            min_year_built=1950,
            max_year_built=2000,
            min_lot_size_sqft=4000,
            max_lot_size_sqft=8000,
        )
        # PATCHing only one side must still validate against stored values.
        invalid_updates = (
            {"max_acquisition_price": 100000},
            {"min_acquisition_price": 350000},
            {"max_arv": 200000},
            {"min_arv": 500000},
            {"max_bedrooms": 1},
            {"min_bedrooms": 5},
            {"max_bathrooms": 0.5},
            {"min_bathrooms": 3},
            {"max_square_feet": 800},
            {"min_square_feet": 2500},
            {"max_year_built": 1900},
            {"min_year_built": 2010},
            {"max_lot_size_sqft": 3000},
            {"min_lot_size_sqft": 9000},
        )
        for invalid in invalid_updates:
            with pytest.raises(BuyerBuyBoxValidationError):
                await _update(service, box["id"], **invalid)
        unchanged = await service.get_buy_box("b-1", box["id"], organization_id="org-1")
        assert unchanged["max_acquisition_price"] == 300000
        assert unchanged["min_acquisition_price"] == 150000

    asyncio.run(run())


@pytest.mark.parametrize(
    "field,value",
    [
        ("min_acquisition_price", -1),
        ("max_acquisition_price", -0.01),
        ("min_arv", -100),
        ("max_arv", -100),
        ("max_renovation_budget", -1),
        ("min_projected_profit", -1),
        ("max_percent_of_arv", 0),
        ("max_percent_of_arv", -5),
        ("max_percent_of_arv", 101),
        ("min_bedrooms", -1),
        ("max_bedrooms", 101),
        ("min_bathrooms", -1),
        ("max_bathrooms", 101),
        ("min_square_feet", -1),
        ("min_year_built", 900),
        ("max_year_built", 2300),
        ("min_lot_size_sqft", -1),
    ],
)
def test_schema_rejects_invalid_numeric_and_monetary_values(field, value):
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Invalid value", **{field: value})


def test_schema_rejects_nan_and_infinite_money():
    for value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            BuyerBuyBoxCreateRequest(name="Bad money", min_acquisition_price=value)
        with pytest.raises(ValidationError):
            BuyerBuyBoxCreateRequest(name="Bad pct", max_percent_of_arv=value)


def test_service_rejects_negative_money_direct_calls():
    async def run():
        db = _db()
        service = _service(db)
        for field in (
            "min_acquisition_price", "max_acquisition_price", "min_arv",
            "max_arv", "max_renovation_budget", "min_projected_profit",
        ):
            with pytest.raises(BuyerBuyBoxValidationError):
                await service.create_buy_box(
                    "b-1", {"name": "Negative", field: -100}, organization_id="org-1"
                )
        assert db.buyer_buy_boxes == {}

    asyncio.run(run())


def test_zip_validation_normalization_overlap_and_counties():
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad ZIP", preferred_zip_codes=["1234"])
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad ZIP", excluded_zip_codes=["ABCDE"])
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(
            name="Overlap",
            preferred_zip_codes=["37201"],
            excluded_zip_codes=["37201"],
        )
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(
            name="Bad county", counties=[{"county": "Davidson", "state": "Tennessee"}]
        )

    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service,
            name="Zips & Counties",
            preferred_zip_codes=["37203", "37201", "37203-9999"],
            excluded_zip_codes=["37299"],
            counties=["Davidson County, TN", {"county": "bibb county", "state": "ga"}],
        )
        assert box["preferred_zip_codes"] == ["37201", "37203"]
        assert box["excluded_zip_codes"] == ["37299"]
        assert box["counties"] == [
            {"id": box["counties"][0]["id"], "county": "Bibb County", "state": "GA"},
            {"id": box["counties"][1]["id"], "county": "Davidson County", "state": "TN"},
        ]
        # PATCH one ZIP list so it overlaps the persisted other list -> 422.
        # Both-lists-present is caught by the schema; single-side PATCH is
        # caught by the service after merging persisted criteria.
        with pytest.raises(ValidationError):
            BuyerBuyBoxUpdateRequest(
                preferred_zip_codes=["37299"], excluded_zip_codes=["37299"]
            )
        with pytest.raises(BuyerBuyBoxValidationError):
            await _update(service, box["id"], preferred_zip_codes=["37299"])
        with pytest.raises(BuyerBuyBoxValidationError):
            await _update(service, box["id"], excluded_zip_codes=["37201"])

    asyncio.run(run())


def test_date_name_and_notes_validation():
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="   ")
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad date", last_confirmed_date="2026-13-40")
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Long notes", additional_notes="x" * 8001)
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad type", property_types=["castle"])
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad reno", renovation_severities=["explosive"])
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad strategy", investment_strategy="day_trading")
    with pytest.raises(ValidationError):
        BuyerBuyBoxCreateRequest(name="Bad occupancy", occupancy_preferences=["haunted"])

    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service, name="  Trim   Me  ", additional_notes="  note  ",
            last_confirmed_date="2026-12-20",
        )
        assert box["name"] == "Trim Me"
        assert box["additional_notes"] == "note"
        with pytest.raises(BuyerBuyBoxValidationError):
            await service.update_buy_box(
                "b-1", box["id"], {"name": "   "}, organization_id="org-1"
            )
        with pytest.raises(BuyerBuyBoxValidationError):
            await service.update_buy_box(
                "b-1", box["id"], {"last_confirmed_date": "not-a-date"},
                organization_id="org-1",
            )
        with pytest.raises(ValidationError):
            BuyerBuyBoxUpdateRequest(last_confirmed_date="not-a-date")
        with pytest.raises(ValidationError):
            BuyerBuyBoxUpdateRequest(name="   ")
        with pytest.raises(BuyerBuyBoxValidationError):
            await service.create_buy_box(
                "b-1", {"name": "Cents mismatch", "max_percent_of_arv": 0},
                organization_id="org-1",
            )

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Lifecycle — edit, duplicate, deactivate/reactivate, archive, audit history
# ─────────────────────────────────────────────────────────────────────────────

def test_audit_history_records_when_criteria_changed_and_by_whom():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(
            service, name="Audited Box",
            min_acquisition_price=150000, max_acquisition_price=300000,
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
        )
        created_history = await service.get_history(
            "b-1", box_id=box["id"], organization_id="org-1"
        )
        assert len(created_history) == 1
        assert created_history[0]["action"] == "created"
        assert created_history[0]["actor_operator_id"] == "op-1"
        assert created_history[0]["actor_username"] == "rep@example.com"
        assert created_history[0]["actor_display_name"] == "Rel Rep"
        assert created_history[0]["buy_box_id"] == box["id"]
        assert created_history[0]["created_at"]
        assert created_history[0]["summary"] == "Buy box created: Audited Box"

        # No-op PATCH records nothing and does not bump updated_at.
        before_noop = dict(db.buyer_buy_boxes[box["id"]])
        await _update(service, box["id"], max_acquisition_price=300000)
        after_noop = db.buyer_buy_boxes[box["id"]]
        assert after_noop["updated_at"] == before_noop["updated_at"]
        assert len(
            await service.get_history("b-1", box_id=box["id"], organization_id="org-1")
        ) == 1

        # A meaningful edit by another operator records both the diff and actor.
        updated = await _update(
            service, box["id"], actor="op-2", username="lead@example.com",
            max_acquisition_price=325000,
            renovation_severities=["moderate", "heavy"],
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
        )
        # Identical market list must not appear in the diff.
        assert updated["updated_by_operator_id"] == "op-2"
        assert updated["updated_by_username"] == "lead@example.com"
        assert updated["created_by_operator_id"] == "op-1"
        assert updated["max_acquisition_price"] == 325000
        history = await service.get_history(
            "b-1", box_id=box["id"], organization_id="org-1"
        )
        assert len(history) == 2
        latest = history[0]
        assert latest["action"] == "updated"
        assert latest["actor_operator_id"] == "op-2"
        assert latest["actor_display_name"] == "Lee Lead"
        assert latest["changes"]["max_acquisition_price"] == {"from": 300000, "to": 325000}
        assert latest["changes"]["renovation_severities"] == {
            "from": [], "to": ["moderate", "heavy"],
        }
        assert "preferred_markets" not in latest["changes"]
        assert "Maximum acquisition price: 300000 → 325000" in latest["summary"]

        # last_confirmed_date and notes changes are audited too.
        await _update(
            service, box["id"], last_confirmed_date="2026-12-21",
            additional_notes="Confirmed via call",
        )
        latest = (
            await service.get_history("b-1", box_id=box["id"], organization_id="org-1")
        )[0]
        assert latest["changes"]["last_confirmed_date"] == {
            "from": None, "to": "2026-12-21",
        }
        assert latest["changes"]["additional_notes"] == {
            "from": None, "to": "Confirmed via call",
        }

        # Buyer-level history includes every box change, newest first.
        second = await _create(service, name="Second Box")
        buyer_history = await service.get_history("b-1", organization_id="org-1")
        assert {h["buy_box_id"] for h in buyer_history} == {box["id"], second["id"]}
        times = [h["created_at"] for h in buyer_history]
        assert times == sorted(times, reverse=True)

    asyncio.run(run())


def test_duplicate_creates_independent_inactive_copy_with_audit():
    async def run():
        db = _db()
        service = _service(db)
        source = await _create(
            service,
            name="Nashville Flip",
            investment_strategy="fix_and_flip",
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
            min_acquisition_price=150000,
            max_acquisition_price=300000,
            renovation_severities=["moderate", "heavy"],
            property_types=["single_family"],
            excluded_zip_codes=["37299"],
            counties=[{"county": "Davidson County", "state": "TN"}],
            additional_notes="Source notes",
            last_confirmed_date="2026-12-20",
        )
        copy = await service.duplicate_buy_box(
            "b-1", source["id"], organization_id="org-1",
            actor_operator_id="op-2", actor_username="lead@example.com",
        )
        assert copy["id"] != source["id"]
        assert copy["name"] == "Nashville Flip (copy)"
        assert copy["is_active"] is False
        assert copy["is_archived"] is False
        assert copy["last_confirmed_date"] is None
        assert copy["investment_strategy"] == "fix_and_flip"
        assert copy["min_acquisition_price"] == 150000
        assert copy["max_acquisition_price"] == 300000
        assert copy["renovation_severities"] == ["moderate", "heavy"]
        assert copy["property_types"] == ["single_family"]
        assert copy["excluded_zip_codes"] == ["37299"]
        assert copy["counties"][0]["county"] == "Davidson County"
        assert copy["preferred_markets"][0]["city"] == "Nashville"
        assert copy["additional_notes"] == "Source notes"
        assert copy["created_by_operator_id"] == "op-2"

        copy_history = await service.get_history(
            "b-1", box_id=copy["id"], organization_id="org-1"
        )
        assert copy_history[0]["action"] == "duplicated"
        assert copy_history[0]["actor_operator_id"] == "op-2"
        assert copy_history[0]["changes"]["source_buy_box_id"]["to"] == source["id"]

        # Active matching keeps only the active original.
        assert [b["id"] for b in await service.list_active_buy_boxes("b-1")] == [
            source["id"]
        ]

        # Renaming + editing the copy does not touch the source.
        renamed = await service.duplicate_buy_box(
            "b-1", source["id"], organization_id="org-1", name="Nashville Buy & Hold",
        )
        assert renamed["name"] == "Nashville Buy & Hold"
        updated_copy = await _update(
            service, copy["id"], investment_strategy="buy_and_hold",
            max_acquisition_price=275000, renovation_severities=["cosmetic"],
        )
        assert updated_copy["investment_strategy"] == "buy_and_hold"
        source_after = await service.get_buy_box(
            "b-1", source["id"], organization_id="org-1"
        )
        assert source_after["investment_strategy"] == "fix_and_flip"
        assert source_after["max_acquisition_price"] == 300000
        assert source_after["renovation_severities"] == ["moderate", "heavy"]

        # Activating the copy adds it to active matching independently.
        activated = await service.set_buy_box_active(
            "b-1", copy["id"], True, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        assert activated["is_active"] is True
        active_ids = {b["id"] for b in await service.list_active_buy_boxes("b-1")}
        assert active_ids == {source["id"], copy["id"]}

    asyncio.run(run())


def test_deactivate_reactivate_lifecycle_and_audit():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(service, name="Toggle Box")
        inactive = await service.set_buy_box_active(
            "b-1", box["id"], False, organization_id="org-1",
            actor_operator_id="op-2", actor_username="lead@example.com",
        )
        assert inactive["is_active"] is False
        assert inactive["is_archived"] is False
        assert await service.list_active_buy_boxes("b-1") == []
        listed = await service.list_buy_boxes("b-1", organization_id="org-1")
        assert [b["id"] for b in listed] == [box["id"]]

        history = await service.get_history(
            "b-1", box_id=box["id"], organization_id="org-1"
        )
        assert [h["action"] for h in history] == ["deactivated", "created"]
        assert history[0]["actor_operator_id"] == "op-2"
        assert history[0]["changes"] == {"is_active": {"from": True, "to": False}}

        # Idempotent deactivate adds no duplicate audit entry.
        await service.set_buy_box_active(
            "b-1", box["id"], False, organization_id="org-1",
            actor_operator_id="op-2", actor_username="lead@example.com",
        )
        assert len(
            await service.get_history("b-1", box_id=box["id"], organization_id="org-1")
        ) == 2

        reactivated = await service.set_buy_box_active(
            "b-1", box["id"], True, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        assert reactivated["is_active"] is True
        assert [
            b["id"] for b in await service.list_active_buy_boxes("b-1")
        ] == [box["id"]]
        history = await service.get_history(
            "b-1", box_id=box["id"], organization_id="org-1"
        )
        assert [h["action"] for h in history] == [
            "reactivated", "deactivated", "created",
        ]

        # PATCH is_active alone is audited as deactivation/reactivation.
        patched_off = await _update(service, box["id"], is_active=False)
        assert patched_off["is_active"] is False
        latest = (
            await service.get_history("b-1", box_id=box["id"], organization_id="org-1")
        )[0]
        assert latest["action"] == "deactivated"

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Market attribution precedence
# ─────────────────────────────────────────────────────────────────────────────

def test_manual_buy_box_markets_take_precedence_without_deleting_inferred_data():
    async def run():
        db = _db()
        db.add_market(
            "bm-legacy", buyer_id="b-1", city="Macon", state="GA",
            provenance="legacy_inference",
        )
        db.add_market(
            "bm-manual", buyer_id="b-1", city="Atlanta", state="GA",
            provenance="manual_confirmation",
        )
        db.add_observation(
            "obs-1", buyer_id="b-1", city="Macon", state="GA", county="Bibb",
        )
        service = _service(db)

        # No buy box yet: existing attribution is used unchanged.
        before = await service.get_market_attribution("b-1", organization_id="org-1")
        assert before["source"] == "confirmed_markets"
        assert {(m["city"], m["state"]) for m in before["markets"]} == {
            ("Macon", "GA"), ("Atlanta", "GA"),
        }
        assert before["shadowed_inferred_markets"] == []

        # Manually confirmed buy box for Nashville conflicts with inferred Macon.
        box = await _create(
            service,
            name="Nashville Only",
            investment_strategy="fix_and_flip",
            preferred_markets=[{"city": "Nashville", "state": "TN"}],
        )
        attr = await service.get_market_attribution("b-1", organization_id="org-1")
        assert attr["source"] == "manual_buy_box"
        assert len(attr["markets"]) == 1
        assert attr["markets"][0] == {
            "city": "Nashville",
            "state": "TN",
            "provenance": "manual_confirmation",
            "buy_box_id": box["id"],
            "buy_box_name": "Nashville Only",
        }
        # Existing attribution rows are preserved untouched.
        assert {m["id"] for m in attr["existing_markets"]} == {"bm-legacy", "bm-manual"}
        assert db.buyer_markets["bm-legacy"]["city"] == "Macon"
        assert db.buyer_markets["bm-legacy"]["provenance"] == "legacy_inference"
        assert db.buyer_markets["bm-manual"]["city"] == "Atlanta"
        assert "obs-1" in db.buyer_market_observations
        # Conflicting inferred rows are shadowed (reported, not deleted).
        assert [m["id"] for m in attr["shadowed_inferred_markets"]] == ["bm-legacy"]

        # Deactivating the box restores fallback attribution.
        await service.set_buy_box_active(
            "b-1", box["id"], False, organization_id="org-1"
        )
        fallback = await service.get_market_attribution("b-1", organization_id="org-1")
        assert fallback["source"] == "confirmed_markets"
        assert {(m["city"], m["state"]) for m in fallback["markets"]} == {
            ("Macon", "GA"), ("Atlanta", "GA"),
        }
        assert fallback["shadowed_inferred_markets"] == []

        # Reactivating restores manual precedence; archiving removes it again.
        await service.set_buy_box_active("b-1", box["id"], True, organization_id="org-1")
        await service.archive_buy_box("b-1", box["id"], organization_id="org-1")
        after_archive = await service.get_market_attribution(
            "b-1", organization_id="org-1"
        )
        assert after_archive["source"] == "confirmed_markets"
        assert db.buyer_markets["bm-legacy"]["city"] == "Macon"

    asyncio.run(run())


def test_market_attribution_fallback_states_statewide_nationwide_and_geography_filters():
    async def run():
        db = _db()
        service = _service(db)

        # Unspecified when there are no markets and no manual buy boxes.
        none = await service.get_market_attribution("b-1", organization_id="org-1")
        assert none["source"] == "unspecified"
        assert none["markets"] == []
        assert none["nationwide"] is False

        # Only inferred data -> inferred_only fallback.
        db.add_market(
            "bm-legacy", buyer_id="b-1", city="Macon", state="GA",
            provenance="legacy_inference",
        )
        inferred = await service.get_market_attribution("b-1", organization_id="org-1")
        assert inferred["source"] == "inferred_only"
        assert inferred["markets"][0]["provenance"] == "legacy_inference"

        # Statewide box expands its state to a whole-state market and shadows
        # conflicting inferred rows.
        statewide = await _create(
            service,
            name="All Tennessee",
            coverage_scope="statewide",
            preferred_markets=[{"city": None, "state": "TN"}],
            preferred_zip_codes=["37201"],
            excluded_zip_codes=["37299"],
            counties=[{"county": "Davidson County", "state": "TN"}],
        )
        attr = await service.get_market_attribution("b-1", organization_id="org-1")
        assert attr["source"] == "manual_buy_box"
        assert attr["markets"] == [{
            "city": None,
            "state": "TN",
            "provenance": "manual_confirmation",
            "buy_box_id": statewide["id"],
            "buy_box_name": "All Tennessee",
        }]
        assert attr["preferred_zip_codes"] == ["37201"]
        assert attr["excluded_zip_codes"] == ["37299"]
        assert attr["counties"][0]["county"] == "Davidson County"
        assert [m["id"] for m in attr["shadowed_inferred_markets"]] == ["bm-legacy"]

        # Nationwide box marks nationwide and does not shadow anything.
        await service.set_buy_box_active(
            "b-1", statewide["id"], False, organization_id="org-1"
        )
        await _create(
            service, name="Nationwide",
            coverage_scope="nationwide", excluded_zip_codes=["90210"],
        )
        nation = await service.get_market_attribution("b-1", organization_id="org-1")
        assert nation["source"] == "manual_buy_box"
        assert nation["nationwide"] is True
        assert nation["markets"] == []
        assert nation["excluded_zip_codes"] == ["90210"]
        assert nation["shadowed_inferred_markets"] == []

        # ZIP/county-only manual geography still counts as manual buy box data.
        db2 = _db()
        service2 = _service(db2)
        db2.add_market(
            "bm-legacy", buyer_id="b-1", city="Macon", state="GA",
            provenance="legacy_inference",
        )
        await _create(
            service2, name="ZIP Only", preferred_zip_codes=["37201"],
        )
        zip_attr = await service2.get_market_attribution("b-1", organization_id="org-1")
        assert zip_attr["source"] == "manual_buy_box"
        assert zip_attr["preferred_zip_codes"] == ["37201"]
        assert [m["id"] for m in zip_attr["shadowed_inferred_markets"]] == ["bm-legacy"]

        # Existing nationwide buyer flag is preserved when no manual box exists.
        db3 = _db()
        db3.buyers["b-1"]["is_nationwide"] = 1
        attr3 = await _service(db3).get_market_attribution("b-1", organization_id="org-1")
        assert attr3["nationwide"] is True
        assert attr3["source"] == "unspecified"

    asyncio.run(run())


def test_buy_box_markets_are_independent_across_boxes_in_attribution():
    async def run():
        db = _db()
        service = _service(db)
        a_fields, b_fields = _acceptance_buy_boxes()
        box_a = await service.create_buy_box(
            "b-1", a_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        box_b = await service.create_buy_box(
            "b-1", b_fields, organization_id="org-1",
            actor_operator_id="op-1", actor_username="rep@example.com",
        )
        attr = await service.get_market_attribution("b-1", organization_id="org-1")
        by_city = {m["city"]: m for m in attr["markets"]}
        assert by_city["Nashville"]["buy_box_id"] == box_a["id"]
        assert by_city["Macon"]["buy_box_id"] == box_b["id"]
        assert by_city["Nashville"]["buy_box_name"] == "Nashville Fix & Flip"
        assert by_city["Macon"]["buy_box_name"] == "Macon Buy & Hold"
        assert attr["source"] == "manual_buy_box"
        assert len({m["buy_box_id"] for m in attr["markets"]}) == 2

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Organization scoping and router RFC 7807 contract
# ─────────────────────────────────────────────────────────────────────────────

def test_cross_org_and_missing_buyer_access_is_denied():
    async def run():
        db = _db()
        service = _service(db)
        box = await _create(service, name="Org Scoped")

        assert await service.list_buy_boxes("b-1", organization_id="org-2") is None
        assert await service.get_buy_box(
            "b-1", box["id"], organization_id="org-2"
        ) is None
        assert await service.update_buy_box(
            "b-1", box["id"], _update_fields(name="Hijacked"),
            organization_id="org-2",
        ) is None
        assert await service.duplicate_buy_box(
            "b-1", box["id"], organization_id="org-2"
        ) is None
        assert await service.set_buy_box_active(
            "b-1", box["id"], False, organization_id="org-2"
        ) is None
        assert await service.archive_buy_box(
            "b-1", box["id"], organization_id="org-2"
        ) is None
        assert await service.get_history("b-1", organization_id="org-2") is None
        assert await service.get_history(
            "b-1", box_id=box["id"], organization_id="org-2"
        ) is None
        assert await service.get_market_attribution(
            "b-1", organization_id="org-2"
        ) is None
        persisted = await service.get_buy_box("b-1", box["id"], organization_id="org-1")
        assert persisted["name"] == "Org Scoped"
        assert persisted["is_active"] is True
        assert persisted["archived_at"] is None

        # Unknown buyer -> None.
        assert await service.list_buy_boxes("missing", organization_id="org-1") is None
        assert await service.create_buy_box(
            "missing", _create_fields(name="Nope"), organization_id="org-1"
        ) is None

        # Shared-pool buyer (NULL org) remains visible to org operators and
        # its buy box inherits the buyer's NULL org.
        db.add_buyer("b-shared", email="shared@example.com", org_id=None)
        shared_box = await service.create_buy_box(
            "b-shared", _create_fields(name="Shared"),
            organization_id="org-1", actor_operator_id="op-1",
            actor_username="rep@example.com",
        )
        assert shared_box is not None
        assert shared_box["organization_id"] is None
        assert await service.get_buy_box(
            "b-shared", shared_box["id"], organization_id="org-2"
        ) is not None

        # A box id belonging to another buyer is not reachable via buyer path.
        db.add_buyer("b-2", email="other@example.com", org_id="org-1")
        assert await service.get_buy_box(
            "b-2", box["id"], organization_id="org-1"
        ) is None
        assert await service.get_history(
            "b-2", box_id=box["id"], organization_id="org-1"
        ) is None

    asyncio.run(run())


def _router_a_buy_box_payload() -> dict:
    return {
        "name": "Nashville Fix & Flip",
        "investment_strategy": "fix_and_flip",
        "preferred_markets": [{"city": "Nashville", "state": "TN"}],
        "min_acquisition_price": 150000,
        "max_acquisition_price": 300000,
        "renovation_severities": ["moderate", "heavy"],
        "property_types": ["single_family"],
    }


def _router_b_buy_box_payload() -> dict:
    return {
        "name": "Macon Buy & Hold",
        "investment_strategy": "buy_and_hold",
        "preferred_markets": [{"city": "Macon", "state": "GA"}],
        "min_acquisition_price": 40000,
        "max_acquisition_price": 100000,
        "renovation_severities": ["cosmetic"],
        "property_types": ["single_family", "duplex"],
    }


def test_router_buy_box_endpoints_and_rfc7807_error_shapes():
    async def run():
        db = _db()
        request = _request(db)
        user = _buyer_rep_user()

        created = await create_buyer_buy_box(
            request, "b-1", BuyerBuyBoxCreateRequest(**_router_a_buy_box_payload()),
            current_user=user,
        )
        assert created.name == "Nashville Fix & Flip"
        assert created.min_acquisition_price == 150000
        assert created.max_acquisition_price == 300000
        assert created.created_by_operator_id == "op-1"

        second = await create_buyer_buy_box(
            request, "b-1", BuyerBuyBoxCreateRequest(**_router_b_buy_box_payload()),
            current_user=user,
        )
        listed = await list_buyer_buy_boxes(
            request, "b-1", include_archived=False, current_user=user
        )
        assert listed.total == 2
        assert [b.id for b in listed.items] == [created.id, second.id]

        fetched = await get_buyer_buy_box(request, "b-1", created.id, current_user=user)
        assert fetched.id == created.id

        patched = await update_buyer_buy_box(
            request, "b-1", created.id,
            BuyerBuyBoxUpdateRequest(max_acquisition_price=325000),
            current_user=user,
        )
        assert patched.max_acquisition_price == 325000

        duplicated = await duplicate_buyer_buy_box(
            request, "b-1", created.id, BuyerBuyBoxDuplicateRequest(name="Copy"),
            current_user=user,
        )
        assert duplicated.name == "Copy"
        assert duplicated.is_active is False

        deactivated = await deactivate_buyer_buy_box(
            request, "b-1", duplicated.id, current_user=user
        )
        assert deactivated.is_active is False
        reactivated = await reactivate_buyer_buy_box(
            request, "b-1", duplicated.id, current_user=user
        )
        assert reactivated.is_active is True

        archived = await archive_buyer_buy_box(
            request, "b-1", duplicated.id, current_user=user
        )
        assert archived.is_archived is True
        default_list = await list_buyer_buy_boxes(
            request, "b-1", include_archived=False, current_user=user
        )
        assert {b.id for b in default_list.items} == {created.id, second.id}
        archived_list = await list_buyer_buy_boxes(
            request, "b-1", include_archived=True, current_user=user
        )
        assert {b.id for b in archived_list.items} == {
            created.id, second.id, duplicated.id,
        }

        box_history = await get_buyer_buy_box_item_history(
            request, "b-1", duplicated.id, current_user=user
        )
        assert [h.action for h in box_history][0] == "archived"
        buyer_history = await get_buyer_buy_box_history(request, "b-1", current_user=user)
        assert any(h.action == "created" for h in buyer_history)
        assert any(h.action == "duplicated" for h in buyer_history)

        attribution = await get_buyer_market_attribution(request, "b-1", current_user=user)
        assert attribution.source == "manual_buy_box"
        assert {(m.city, m.state) for m in attribution.markets} == {
            ("Nashville", "TN"), ("Macon", "GA"),
        }

        # RFC 7807 422 for domain validation failures.
        with pytest.raises(HTTPException) as exc_info:
            await update_buyer_buy_box(
                request, "b-1", created.id,
                BuyerBuyBoxUpdateRequest(max_acquisition_price=100000),
                current_user=user,
            )
        assert exc_info.value.status_code == 422
        problem = exc_info.value.detail
        assert problem["type"] == "https://dba-system.example.com/errors/validation"
        assert problem["title"] == "Input Validation Failed"
        assert "Minimum acquisition price cannot exceed maximum acquisition price" in problem["detail"]
        assert problem["instance"] == request.url.path

        # RFC 7807 409 for lifecycle conflicts on archived boxes.
        with pytest.raises(HTTPException) as exc_info:
            await update_buyer_buy_box(
                request, "b-1", duplicated.id,
                BuyerBuyBoxUpdateRequest(name="Cannot edit archived"),
                current_user=user,
            )
        assert exc_info.value.status_code == 409
        problem = exc_info.value.detail
        assert problem["type"] == "https://dba-system.example.com/errors/conflict"
        assert problem["title"] == "Conflict"

        with pytest.raises(HTTPException) as exc_info:
            await reactivate_buyer_buy_box(
                request, "b-1", duplicated.id, current_user=user
            )
        assert exc_info.value.status_code == 409

        # RFC 7807 404 for missing buyer / missing box.
        other_request = _request(db, path="/api/buyers/missing/buy-boxes")
        with pytest.raises(HTTPException) as exc_info:
            await list_buyer_buy_boxes(
                other_request, "missing", include_archived=False, current_user=user
            )
        assert exc_info.value.status_code == 404
        assert exc_info.value.detail["type"] == (
            "https://dba-system.example.com/errors/not-found"
        )
        assert exc_info.value.detail["title"] == "Resource Not Found"

        with pytest.raises(HTTPException) as exc_info:
            await get_buyer_buy_box(request, "b-1", "no-such-box", current_user=user)
        assert exc_info.value.status_code == 404
        assert "Buy box with id 'no-such-box' does not exist." in exc_info.value.detail["detail"]

        with pytest.raises(HTTPException) as exc_info:
            await get_buyer_buy_box(
                _request(db, path="/api/buyers/b-1/buy-boxes/x"),
                "b-1", "no-such-box",
                current_user=_buyer_rep_user(org="org-2"),
            )
        assert exc_info.value.status_code == 404

    asyncio.run(run())


def test_router_buy_box_create_minimal_payload_supports_progressive_disclosure():
    async def run():
        db = _db()
        request = _request(db)
        user = _buyer_rep_user()
        created = await create_buyer_buy_box(
            request, "b-1", BuyerBuyBoxCreateRequest(name="Quick Capture"),
            current_user=user,
        )
        assert created.name == "Quick Capture"
        assert created.specified_criteria == []
        assert created.property_types == []
        assert created.is_active is True

    asyncio.run(run())
