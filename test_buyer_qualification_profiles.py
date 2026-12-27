"""
test_buyer_qualification_profiles.py

Task 1.1 — structured investor profiles, independent qualification and
purchasing-availability dimensions, explicit verification, auditable history,
relationship fields and directory filters.
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from buyers.router import (
    get_buyer as router_get_buyer,
    get_buyer_qualification_history as router_get_history,
    list_buyer_representatives as router_list_representatives,
    list_buyers as router_list_buyers,
    update_buyer as router_update_buyer,
    verify_buyer as router_verify_buyer,
)
from buyers.schemas import (
    BUYER_HISTORY_PROFILE_UPDATED,
    BUYER_HISTORY_QUALIFICATION_UPDATED,
    BUYER_HISTORY_VERIFICATION_RECORDED,
    BUYER_RELATIONSHIP_FIELDS,
    BuyerUpdateRequest,
    BuyerVerificationRequest,
    VALID_CLOSING_TIMEFRAMES,
    VALID_COMMUNICATION_METHODS,
    VALID_FUNDING_METHODS,
    VALID_INVESTMENT_STRATEGIES,
    VALID_PROOF_OF_FUNDS_STATUSES,
    VALID_PURCHASE_FREQUENCIES,
    VALID_PURCHASING_AVAILABILITIES,
    VALID_QUALIFICATION_STATUSES,
)
from buyers.service import (
    BuyerRepresentativeInvalidError,
    BuyerService,
    BuyerVerificationRequiredError,
)
from test_buyers import FakeDB


def _request(db, path="/api/buyers/b-1"):
    return SimpleNamespace(
        url=SimpleNamespace(path=path),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _admin_user(org="org-1"):
    return {"role": "admin", "organization_id": org, "sub": "admin", "username": "admin"}


def _buyer_rep_user(operator_id="op-1", username="rep@example.com", org="org-1"):
    return {
        "role": "employee",
        "organization_id": org,
        "operator_id": operator_id,
        "username": username,
        "sub": username,
        "buyer_dialer_access": 1,
    }


def _load_migration():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "084_buyer_qualification_profiles.py",
    )
    spec = importlib.util.spec_from_file_location("migration_084_profiles", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_migration_084_extends_buyers_in_place_and_is_rerunnable():
    migration = _load_migration()
    assert migration.MIGRATION_VERSION == 84
    statements = migration.get_migration_sql()
    assert statements, "migration must emit SQL"
    sql = "\n".join(statements)

    # Existing buyer rows are extended in place — never recreated/replaced.
    assert "DROP TABLE buyers" not in sql.upper()
    assert "DELETE FROM buyers" not in sql.upper()
    for column in (
        "qualification_status",
        "purchasing_availability",
        "company_name",
        "primary_decision_maker",
        "preferred_communication_method",
        "assigned_representative_id",
        "typical_closing_timeframe",
        "purchase_frequency",
        "last_confirmed_acquisition_date",
        "last_qualification_date",
        "expected_capital_availability_date",
        "proof_of_funds_status",
        "proof_of_funds_verified_at",
        "qualification_notes",
        "status_reason",
    ):
        assert f"ADD COLUMN IF NOT EXISTS {column}" in sql

    for table in (
        "buyer_investment_strategies",
        "buyer_funding_methods",
        "buyer_qualification_history",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
        assert f"CREATE INDEX IF NOT EXISTS idx_{table}" in sql

    # Historical Phase 0 qualification maps to 'qualified', never 'verified'.
    assert "SET qualification_status = 'qualified'" in sql
    assert "SET qualification_status = 'verified'" not in sql

    # Every vocabulary mirrors a CHECK constraint in the migration.
    for value in VALID_INVESTMENT_STRATEGIES:
        assert f"'{value}'" in sql
    for value in VALID_PURCHASING_AVAILABILITIES:
        assert f"'{value}'" in sql
    for value in VALID_FUNDING_METHODS:
        assert f"'{value}'" in sql
    for value in VALID_COMMUNICATION_METHODS:
        assert f"'{value}'" in sql
    for value in VALID_CLOSING_TIMEFRAMES:
        assert f"'{value}'" in sql
    for value in VALID_PURCHASE_FREQUENCIES:
        assert f"'{value}'" in sql
    for value in VALID_PROOF_OF_FUNDS_STATUSES:
        assert f"'{value}'" in sql
    for value in VALID_QUALIFICATION_STATUSES:
        assert f"'{value}'" in sql


def test_existing_buyer_remains_accessible_with_unknown_defaults():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="legacy@example.com", qualified_at=None)
        # Simulate a pre-084 row missing all new columns.
        legacy_row = db.buyers["b-1"]
        for column in (
            "qualification_status", "purchasing_availability",
            "proof_of_funds_status", "proof_of_funds_verified_at",
            "company_name", "primary_decision_maker",
            "preferred_communication_method", "assigned_representative_id",
            "typical_closing_timeframe", "purchase_frequency",
            "last_confirmed_acquisition_date", "last_qualification_date",
            "expected_capital_availability_date", "qualification_notes",
            "status_reason",
        ):
            legacy_row.pop(column, None)

        buyer = await router_get_buyer(
            _request(db), "b-1", current_user=_buyer_rep_user()
        )
        assert buyer.qualification_status == "unqualified"
        assert buyer.purchasing_availability == "unknown"
        assert buyer.proof_of_funds_status == "unknown"
        assert buyer.proof_of_funds_verified_at is None
        assert buyer.investment_strategies == []
        assert buyer.funding_methods == []
        assert buyer.company_name is None
        # Unknown remains distinguishable from a confirmed value.
        assert buyer.proof_of_funds_status != "not_submitted"

        # A single-field update works without mandatory re-entry.
        updated = await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(company_name="Legacy Holdings LLC"),
            current_user=_buyer_rep_user(),
        )
        assert updated.company_name == "Legacy Holdings LLC"
        assert updated.qualification_status == "unqualified"
        assert updated.purchasing_availability == "unknown"

    asyncio.run(run())


def test_existing_qualified_buyer_derives_qualified_without_verified():
    async def run():
        db = FakeDB()
        db.add_buyer(
            "b-1", email="phase0@example.com", qualified_at="2026-01-01T00:00:00+00:00",
            qualification_source="dialer",
        )
        # Remove the new column to model the pre-084 backfill fallback.
        db.buyers["b-1"].pop("qualification_status", None)
        buyer = await BuyerService(db).get_buyer_by_id("b-1", organization_id="org-1")
        assert buyer["qualification_status"] == "qualified"
        assert buyer["proof_of_funds_status"] == "unknown"

    asyncio.run(run())


def test_multiple_strategies_and_structured_relationship_fields():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="flipper@example.com")
        db.add_operator("op-1", username="rep@example.com",
                        first_name="Rel", last_name="Rep")
        service = BuyerService(db)

        buyer = await service.update_buyer(
            "b-1",
            {
                "qualification_status": "qualified",
                "purchasing_availability": "temporarily_paused",
                "investment_strategies": ["fix_and_flip", "buy_and_hold"],
                "funding_methods": ["cash", "private_money"],
                "company_name": "Acme Holdings LLC",
                "primary_decision_maker": "Jane Doe",
                "preferred_communication_method": "sms",
                "assigned_representative_id": "op-1",
                "typical_closing_timeframe": "within_14_days",
                "purchase_frequency": "three_to_five_per_year",
                "last_confirmed_acquisition_date": "2026-10-01",
                "expected_capital_availability_date": "2027-01-15",
                "proof_of_funds_status": "pending",
                "qualification_notes": "Prefers off-market deals.",
                "status_reason": "Traveling until January.",
            },
            organization_id="org-1",
            actor_operator_id="op-1",
            actor_username="rep@example.com",
        )

        # An investor can be a flipper and a landlord (buy-and-hold) at once.
        assert buyer["investment_strategies"] == ["fix_and_flip", "buy_and_hold"]
        assert buyer["funding_methods"] == ["cash", "private_money"]
        assert buyer["company_name"] == "Acme Holdings LLC"
        assert buyer["primary_decision_maker"] == "Jane Doe"
        assert buyer["preferred_communication_method"] == "sms"
        assert buyer["assigned_representative_id"] == "op-1"
        assert buyer["assigned_representative_name"] == "Rel Rep"
        assert buyer["typical_closing_timeframe"] == "within_14_days"
        assert buyer["purchase_frequency"] == "three_to_five_per_year"
        assert buyer["last_confirmed_acquisition_date"] == "2026-10-01"
        assert buyer["expected_capital_availability_date"] == "2027-01-15"
        assert buyer["proof_of_funds_status"] == "pending"
        assert buyer["qualification_notes"] == "Prefers off-market deals."
        assert buyer["status_reason"] == "Traveling until January."

        # Qualified + temporarily paused is a valid independent combination.
        assert buyer["qualification_status"] == "qualified"
        assert buyer["purchasing_availability"] == "temporarily_paused"
        today = datetime.now(timezone.utc).date().isoformat()
        assert buyer["last_qualification_date"] == today
        # Phase 0 durable first-qualification analytics signal is stamped.
        assert buyer["qualified_at"]
        assert buyer["qualification_source"] == "qualification_update"

        # Replacing the strategy set soft-deletes removed rows (no hard delete).
        updated = await service.update_buyer(
            "b-1", {"investment_strategies": ["brrrr"]},
            organization_id="org-1",
        )
        assert updated["investment_strategies"] == ["brrrr"]
        active = [
            r for r in db.buyer_investment_strategies.values()
            if r["buyer_id"] == "b-1" and r.get("deleted_at") is None
        ]
        assert [r["strategy"] for r in active] == ["brrrr"]
        assert any(
            r["strategy"] == "fix_and_flip" and r.get("deleted_at")
            for r in db.buyer_investment_strategies.values()
        )

        # Profile edit forms send null for untouched dates: qualifying still
        # auto-stamps last_qualification_date instead of leaving it unknown.
        db.add_buyer("b-2", email="dated@example.com")
        dated = await service.update_buyer(
            "b-2",
            {"qualification_status": "qualified", "last_qualification_date": None},
            organization_id="org-1",
        )
        assert dated["last_qualification_date"] == today

    asyncio.run(run())


def test_queue_moves_do_not_change_qualification_or_availability():
    async def run():
        db = FakeDB()
        db.add_buyer(
            "b-1", email="paused@example.com",
            qualification_status="qualified",
            purchasing_availability="temporarily_paused",
        )
        db.add_buyer(
            "b-2", email="contacted@example.com",
            qualification_status="contacted",
            purchasing_availability="actively_buying",
        )
        service = BuyerService(db)

        moved = await service.move_buyer(
            "b-1", "buyer-nurture-list", organization_id="org-1",
            notes="Check back later",
        )
        assert moved["list_id"] == "buyer-nurture-list"
        assert moved["qualification_status"] == "qualified"
        assert moved["purchasing_availability"] == "temporarily_paused"

        # Phase 1: even the Active Relationships queue has no relationship or
        # qualification side effects; both structured statuses stay independent
        # and no legacy qualification stamp is fabricated.
        active = await service.move_buyer(
            "b-2", "buyer-active-deals-list", organization_id="org-1"
        )
        assert active["list_id"] == "buyer-active-deals-list"
        assert active["qualification_status"] == "contacted"
        assert active["purchasing_availability"] == "actively_buying"
        assert active["qualified_at"] is None
        assert active["qualification_source"] is None
        assert active["relationship_status"] == "Cold"

    asyncio.run(run())


def test_verification_requires_explicit_authorized_action():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="verify@example.com")
        db.add_operator("op-1", username="rep@example.com",
                        first_name="Rel", last_name="Rep")
        user = _buyer_rep_user()

        # Generic PATCH can never establish verified status.
        for payload in (
            {"qualification_status": "verified"},
            {"proof_of_funds_status": "verified"},
        ):
            with pytest.raises(HTTPException) as exc_info:
                await router_update_buyer(
                    _request(db), "b-1", BuyerUpdateRequest(**payload),
                    current_user=user,
                )
            assert exc_info.value.status_code == 422
            assert exc_info.value.detail["type"] == (
                "https://dba-system.example.com/errors/validation"
            )
        assert db.buyers["b-1"]["qualification_status"] == "unqualified"
        assert db.buyers["b-1"]["proof_of_funds_status"] == "unknown"
        assert not db.buyer_qualification_history

        with pytest.raises(BuyerVerificationRequiredError):
            await BuyerService(db).update_buyer(
                "b-1", {"qualification_status": "verified"}
            )

        # Explicit verification action records actor + timestamp + history.
        buyer = await router_verify_buyer(
            _request(db), "b-1",
            BuyerVerificationRequest(note="Proof-of-funds letter received."),
            current_user=user,
        )
        assert buyer.qualification_status == "verified"
        assert buyer.proof_of_funds_status == "verified"
        assert buyer.proof_of_funds_verified_at
        assert buyer.last_qualification_date == datetime.now(timezone.utc).date().isoformat()
        assert buyer.qualified_at
        assert buyer.qualification_source == "verification"

        history = await router_get_history(
            _request(db), "b-1", current_user=user
        )
        assert len(history) == 1
        entry = history[0]
        assert entry.action == BUYER_HISTORY_VERIFICATION_RECORDED
        assert entry.actor_operator_id == "op-1"
        assert entry.actor_username == "rep@example.com"
        assert entry.actor_display_name == "Rel Rep"
        assert entry.note == "Proof-of-funds letter received."
        assert "verified" in entry.summary.lower()
        assert entry.changes["qualification_status"] == {
            "from": "unqualified", "to": "verified",
        }

        # Downgrading proof-of-funds via PATCH clears the verification date.
        downgraded = await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(proof_of_funds_status="rejected",
                               qualification_status="disqualified",
                               status_reason="POF invalid"),
            current_user=user,
        )
        assert downgraded.proof_of_funds_status == "rejected"
        assert downgraded.proof_of_funds_verified_at is None
        assert downgraded.qualification_status == "disqualified"
        assert downgraded.qualified_at  # durable Phase 0 analytics retained
        assert len(db.buyer_qualification_history) == 2

    asyncio.run(run())


def test_vendor_intelligence_stays_separate_and_never_verifies():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="vendor@example.com")
        db.add_intelligence(
            "intel-1", buyer_id="b-1", provider="propwire",
            source_buyer_type="Flipper", total_transactions=42,
            properties_owned=7, avg_sale_price_cents=25000000,
        )
        db.add_operator("op-1")

        buyer = await BuyerService(db).get_buyer_by_id("b-1", organization_id="org-1")
        assert len(buyer["intelligence"]) == 1
        assert buyer["intelligence"][0]["source_buyer_type"] == "Flipper"
        # Vendor intelligence is separate from confirmed relationship data.
        assert buyer["qualification_status"] == "unqualified"
        assert buyer["purchasing_availability"] == "unknown"
        assert buyer["proof_of_funds_status"] == "unknown"
        assert buyer["proof_of_funds_verified_at"] is None
        assert buyer["investment_strategies"] == []
        assert buyer["funding_methods"] == []

        # Imported creator path also starts unqualified with unknown POF.
        service = BuyerService(db)
        created = await service.create_buyer(
            full_name="Imported Contact", phone="555-0999",
            email="imported@example.com", markets=[], source="import",
            organization_id="org-1",
        )
        assert created["qualification_status"] == "unqualified"
        assert created["proof_of_funds_status"] == "unknown"
        assert created["qualified_at"] is None

        # Explicit direct-creation paths start qualified but never verified.
        manual = await service.create_buyer(
            full_name="Manual Buyer", phone="555-0888",
            email="manual@example.com", markets=[], source="manual",
            organization_id="org-1",
        )
        assert manual["qualification_status"] == "qualified"
        assert manual["proof_of_funds_status"] == "unknown"

    asyncio.run(run())


def test_qualification_history_records_changes_and_responsible_operator():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="history@example.com")
        db.add_operator("op-1", username="rep@example.com",
                        first_name="Rel", last_name="Rep")
        user = _buyer_rep_user()
        service = BuyerService(db)

        # Profile-only change logs profile_updated.
        await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(company_name="History LLC"),
            current_user=user,
        )
        history = await router_get_history(_request(db), "b-1", current_user=user)
        assert len(history) == 1
        assert history[0].action == BUYER_HISTORY_PROFILE_UPDATED
        assert history[0].changes == {
            "company_name": {"from": None, "to": "History LLC"}
        }
        assert history[0].actor_operator_id == "op-1"
        assert history[0].actor_username == "rep@example.com"

        # Qualification change logs one audit row with all changed fields.
        await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(
                qualification_status="qualified",
                purchasing_availability="actively_buying",
                investment_strategies=["fix_and_flip"],
                funding_methods=["hard_money"],
            ),
            current_user=user,
        )
        history = await router_get_history(_request(db), "b-1", current_user=user)
        assert len(history) == 2
        latest = history[0]
        assert latest.action == BUYER_HISTORY_QUALIFICATION_UPDATED
        assert latest.changes["qualification_status"]["to"] == "qualified"
        assert latest.changes["purchasing_availability"]["to"] == "actively_buying"
        assert latest.changes["investment_strategies"]["to"] == ["fix_and_flip"]
        assert latest.changes["funding_methods"]["to"] == ["hard_money"]
        assert "Qualification status" in latest.summary

        # Re-submitting identical values is a no-op (no duplicate audit row).
        await service.update_buyer(
            "b-1",
            {"qualification_status": "qualified",
             "purchasing_availability": "actively_buying"},
            organization_id="org-1",
            actor_operator_id="op-1",
            actor_username="rep@example.com",
        )
        assert len(db.buyer_qualification_history) == 2

        # History endpoint is scoped: other org gets 404.
        with pytest.raises(HTTPException) as exc_info:
            await router_get_history(
                _request(db), "b-1",
                current_user={"role": "admin", "organization_id": "org-2"},
            )
        assert exc_info.value.status_code == 404

    asyncio.run(run())


def test_buyer_scoped_operator_can_update_relationship_fields_but_not_markets():
    async def run():
        db = FakeDB()
        db.add_buyer("b-1", email="scoped@example.com")
        db.add_operator("op-1")
        user = _buyer_rep_user()

        result = await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(
                preferred_communication_method="phone",
                qualification_status="contacted",
                purchasing_availability="selectively_buying",
                investment_strategies=["developer", "homebuilder"],
                funding_methods=["private_equity"],
                qualification_notes="Called during dialer session.",
            ),
            current_user=user,
        )
        assert result.qualification_status == "contacted"
        assert result.purchasing_availability == "selectively_buying"
        assert result.investment_strategies == ["developer", "homebuilder"]
        assert result.funding_methods == ["private_equity"]

        with pytest.raises(HTTPException) as exc_info:
            await router_update_buyer(
                _request(db), "b-1",
                BuyerUpdateRequest(markets=[{"city": "Nashville", "state": "TN"}]),
                current_user=user,
            )
        assert exc_info.value.status_code == 403
        assert "markets" in exc_info.value.detail["detail"]

        # Every structured field is part of the approved relationship surface.
        assert {
            "company_name", "primary_decision_maker",
            "preferred_communication_method", "assigned_representative_id",
            "typical_closing_timeframe", "purchase_frequency",
            "last_confirmed_acquisition_date", "last_qualification_date",
            "expected_capital_availability_date", "proof_of_funds_status",
            "qualification_notes", "status_reason", "qualification_status",
            "purchasing_availability", "investment_strategies", "funding_methods",
        } <= BUYER_RELATIONSHIP_FIELDS

    asyncio.run(run())


def test_directory_filters_for_qualification_availability_strategy_rep_funding():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", username="one@example.com", first_name="One", last_name="Rep")
        db.add_operator("op-2", username="two@example.com", first_name="Two", last_name="Rep")
        db.add_buyer(
            "b-1", email="one@example.com", qualification_status="qualified",
            purchasing_availability="temporarily_paused",
        )
        db.add_buyer(
            "b-2", email="two@example.com", qualification_status="contacted",
            purchasing_availability="actively_buying",
        )
        db.add_buyer(
            "b-3", email="three@example.com", qualification_status="verified",
            purchasing_availability="selectively_buying",
        )
        db.add_strategy("b-1", "fix_and_flip")
        db.add_strategy("b-1", "buy_and_hold")
        db.add_strategy("b-2", "brrrr")
        db.add_strategy("b-3", "institutional_investor")
        db.add_funding_method("b-1", "cash")
        db.add_funding_method("b-2", "hard_money")
        db.add_funding_method("b-3", "syndication")
        db.buyers["b-1"]["assigned_representative_id"] = "op-1"
        db.buyers["b-2"]["assigned_representative_id"] = "op-2"
        db.buyers["b-3"]["assigned_representative_id"] = "op-1"
        service = BuyerService(db)

        async def ids(**filters):
            rows, total = await service.list_buyers(
                organization_id="org-1", **filters
            )
            assert total == len(rows)
            return sorted(r["id"] for r in rows)

        assert await ids(qualification_status="qualified") == ["b-1"]
        assert await ids(qualification_status="verified") == ["b-3"]
        assert await ids(purchasing_availability="temporarily_paused") == ["b-1"]
        assert await ids(purchasing_availability="actively_buying") == ["b-2"]
        assert await ids(investment_strategy="fix_and_flip") == ["b-1"]
        assert await ids(investment_strategy="buy_and_hold") == ["b-1"]
        assert await ids(investment_strategy="brrrr") == ["b-2"]
        assert await ids(funding_method="cash") == ["b-1"]
        assert await ids(funding_method="syndication") == ["b-3"]
        assert await ids(assigned_representative_id="op-2") == ["b-2"]
        assert await ids(assigned_representative_id="op-1") == ["b-1", "b-3"]
        assert await ids(
            qualification_status="qualified",
            purchasing_availability="temporarily_paused",
            investment_strategy="fix_and_flip",
            funding_method="cash",
            assigned_representative_id="op-1",
        ) == ["b-1"]

        envelope = await router_list_buyers(
            _request(db), page=1, per_page=10,
            qualification_status="qualified",
            purchasing_availability="temporarily_paused",
            investment_strategy="fix_and_flip",
            funding_method="cash",
            assigned_representative_id="op-1",
            current_user=_admin_user(),
        )
        assert envelope.total == 1
        assert envelope.items[0].id == "b-1"
        assert envelope.items[0].investment_strategies == ["fix_and_flip", "buy_and_hold"]
        assert envelope.items[0].funding_methods == ["cash"]
        assert envelope.items[0].assigned_representative_name == "One Rep"

    asyncio.run(run())


def test_representatives_listing_and_assignment_validation():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", username="active@example.com",
                        first_name="Active", last_name="Rep")
        db.add_operator("op-2", username="inactive@example.com", is_active=0)
        db.add_operator("op-3", username="deleted@example.com", deleted_at="2026-01-01")
        db.add_operator("op-4", username="otherorg@example.com",
                        organization_id="org-2")
        db.add_buyer("b-1", email="assign@example.com")

        reps = await router_list_representatives(
            _request(db), current_user=_buyer_rep_user()
        )
        assert [r.id for r in reps] == ["op-1"]
        assert reps[0].display_name == "Active Rep"

        with pytest.raises(HTTPException) as exc_info:
            await router_update_buyer(
                _request(db), "b-1",
                BuyerUpdateRequest(assigned_representative_id="op-2"),
                current_user=_buyer_rep_user(),
            )
        assert exc_info.value.status_code == 422
        assert exc_info.value.detail["type"] == (
            "https://dba-system.example.com/errors/validation"
        )

        with pytest.raises(BuyerRepresentativeInvalidError):
            await BuyerService(db).update_buyer(
                "b-1", {"assigned_representative_id": "op-4"},
                organization_id="org-1",
            )

        ok = await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(assigned_representative_id="op-1"),
            current_user=_buyer_rep_user(),
        )
        assert ok.assigned_representative_id == "op-1"
        assert ok.assigned_representative_name == "Active Rep"

        # Phase 1: removing an existing owner requires a free-text reason.
        with pytest.raises(HTTPException) as clear_error:
            await router_update_buyer(
                _request(db), "b-1",
                BuyerUpdateRequest(assigned_representative_id=None),
                current_user=_buyer_rep_user(),
            )
        assert clear_error.value.status_code == 422
        cleared = await router_update_buyer(
            _request(db), "b-1",
            BuyerUpdateRequest(
                assigned_representative_id=None,
                ownership_reason="Returning relationship to unassigned pool",
            ),
            current_user=_buyer_rep_user(),
        )
        assert cleared.assigned_representative_id is None
        assert cleared.assigned_representative_name is None

    asyncio.run(run())


def test_profile_schema_validation_for_dates_enums_and_multi_selects():
    req = BuyerUpdateRequest(
        last_confirmed_acquisition_date="2026-02-01",
        expected_capital_availability_date="2026-12-31",
        preferred_communication_method="EMAIL",
        typical_closing_timeframe="within_30_days",
        purchase_frequency="six_to_ten_per_year",
        investment_strategies=["Fix and Flip".lower().replace(" ", "_"), "brrrr", "brrrr"],
        funding_methods=["CASH", "other"],
        purchasing_availability="Actively_Buying",
    )
    assert req.preferred_communication_method == "email"
    assert req.purchasing_availability == "actively_buying"
    assert req.investment_strategies == ["fix_and_flip", "brrrr"]
    assert req.funding_methods == ["cash", "other"]

    with pytest.raises(ValidationError):
        BuyerUpdateRequest(expected_capital_availability_date="12/31/2026")
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(qualification_status="not-a-status")
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(investment_strategies=["landlord"])
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(funding_methods=["crypto"])
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(typical_closing_timeframe="whenever")
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(purchase_frequency="daily")
    with pytest.raises(ValidationError):
        BuyerUpdateRequest(preferred_communication_method="carrier_pigeon")
