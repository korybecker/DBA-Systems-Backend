"""
backend/test_phase1_foundations.py

Phase 1 acceptance coverage for relationship lifecycle, ownership rules,
campaign membership, seller-prospect assignment, acquisition attribution,
maintenance, dialing eligibility, and departmental affiliation.

Database-backed tests use the shared PostgreSQL Fixture from
test_ownership_concurrency_db.py and skip cleanly when the database is
unavailable. Pure computation tests run everywhere.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_ownership_concurrency_db import Fixture, _connect, _now, _run

from admin.service import AdminService, PresetChangeConfirmationRequiredError
from core.acquisition import (
    append_acquisition_event,
    record_original_acquisition,
    record_supplementary_acquisition,
)
from core.departments import PRESET_ACQUISITIONS_APPOINTMENT_SETTER, PRESETS
from core.meaningful_interactions import (
    SOURCE_CALL,
    SOURCE_MANUAL,
    SOURCE_SMS,
    record_meaningful_interaction,
)
from core.ownership import OwnershipReasonRequiredError
from core.relationships import (
    RELATIONSHIP_STATUS_ACTIVE,
    RELATIONSHIP_STATUS_COLD,
    RELATIONSHIP_STATUS_DISQUALIFIED,
    RELATIONSHIP_STATUS_DORMANT,
    RELATIONSHIP_STATUS_NURTURE,
    RelationshipReasonRequiredError,
    build_relationship_config,
    compute_maintenance_state,
    normalize_relationship_status,
)
from agents.service import AgentService
from buyers.service import BuyerService
from dialer.service import DialerQueueService
from events.schemas import CreateEventRequest, UpdateEventRequest
from events.service import EventService
from leads.service import LeadService
from lists.memberships import (
    add_membership,
    get_memberships_for_entity,
    prune_empty_auto_list,
    remove_membership,
)


# ── Pure computation (no database) ─────────────────────────────────────────

def test_relationship_status_vocabulary_and_alias_normalization():
    assert normalize_relationship_status("Active Deals") == "Active"
    assert normalize_relationship_status("nurture") == "Nurture"
    assert normalize_relationship_status("Dormant") == "Dormant"
    assert normalize_relationship_status("Disqualified") == "Disqualified"
    with pytest.raises(ValueError):
        normalize_relationship_status("Bogus")
    config = build_relationship_config()
    ids = [entry["id"] for entry in config["statuses"]]
    assert ids == ["Cold", "Nurture", "Active", "Dormant", "Disqualified"]
    intervals = {
        entry["id"]: entry["default_maintenance_interval_days"]
        for entry in config["statuses"]
    }
    assert intervals == {
        "Cold": None, "Nurture": 45, "Active": 21, "Dormant": 90, "Disqualified": None,
    }


def test_maintenance_computation_baseline_override_and_commitment():
    now = datetime(2026, 6, 1, tzinfo=timezone.utc)
    state = compute_maintenance_state(
        status="Active",
        last_meaningful_interaction_at="2026-05-25T00:00:00+00:00",
        relationship_established_at="2026-01-01T00:00:00+00:00",
        next_check_in_at=None,
        now=now,
    )
    assert state["maintenance_interval_days"] == 21
    assert state["maintenance_due_at"].startswith("2026-06-15")
    assert state["maintenance_overdue"] is False

    # Newly established with no meaningful interaction falls back to the
    # establishment date.
    established_only = compute_maintenance_state(
        status="Nurture",
        last_meaningful_interaction_at=None,
        relationship_established_at="2026-05-01T00:00:00+00:00",
        next_check_in_at=None,
        now=now,
    )
    assert established_only["maintenance_due_at"].startswith("2026-06-15")

    # Explicit override wins and overdue is derived.
    override = compute_maintenance_state(
        status="Dormant",
        last_meaningful_interaction_at=None,
        relationship_established_at="2026-01-01T00:00:00+00:00",
        next_check_in_at="2026-05-01T00:00:00+00:00",
        now=now,
    )
    assert override["maintenance_due_at"].startswith("2026-05-01")
    assert override["maintenance_overdue"] is True

    # A pending future commitment suppresses duplicate maintenance reminders.
    suppressed = compute_maintenance_state(
        status="Active",
        last_meaningful_interaction_at="2026-04-01T00:00:00+00:00",
        relationship_established_at=None,
        next_check_in_at=None,
        next_commitment_at="2026-06-10T15:00:00+00:00",
        now=now,
    )
    assert suppressed["commitment_pending"] is True
    assert suppressed["maintenance_overdue"] is False

    # Overdue commitments are never reported as upcoming.
    mixed = compute_maintenance_state(
        status="Active",
        last_meaningful_interaction_at="2026-05-25T00:00:00+00:00",
        relationship_established_at=None,
        next_check_in_at=None,
        pending_commitment_times=[
            "2026-05-01T00:00:00+00:00",
            "2026-06-05T00:00:00+00:00",
        ],
        now=now,
    )
    assert mixed["commitment_pending"] is True
    assert mixed["commitment_overdue"] is True
    assert mixed["overdue_commitment_count"] == 1
    assert mixed["upcoming_commitment_count"] == 1
    assert mixed["next_commitment_at"].startswith("2026-06-05")
    assert mixed["next_overdue_commitment_at"].startswith("2026-05-01")
    assert mixed["maintenance_overdue"] is False

    # Overdue-only commitments leave next_commitment_at empty.
    overdue_only = compute_maintenance_state(
        status="Cold",
        last_meaningful_interaction_at=None,
        relationship_established_at=None,
        next_check_in_at=None,
        pending_commitment_times=["2026-05-01T00:00:00+00:00"],
        now=now,
    )
    assert overdue_only["commitment_overdue"] is True
    assert overdue_only["next_commitment_at"] is None
    assert overdue_only["next_overdue_commitment_at"].startswith("2026-05-01")

    # Cold/Disqualified have no recurring maintenance.
    assert compute_maintenance_state(
        status="Cold", last_meaningful_interaction_at="2026-01-01",
        relationship_established_at=None, next_check_in_at=None, now=now,
    )["maintenance_due_at"] is None


# ── DB integration ─────────────────────────────────────────────────────────

def test_relationship_lifecycle_history_and_independence():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            admin = fx.user("admin")
            agents = AgentService(conn)
            buyers = BuyerService(conn)

            agent_id = await fx.add_agent("life")
            # Explicit Nurture establishes an unowned relationship atomically.
            nurtured = await agents.update_agent_relationship(
                agent_id, "Nurture", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"],
                actor_username=rep_a["username"], actor_role="employee",
                reason="interested_in_working_with_dba",
            )
            assert nurtured["connection_status"] == "Nurture"
            assert nurtured["owner_operator_id"] == rep_a["operator_id"]
            assert nurtured["list_id"] == "agent-nurture-list"  # legacy mirror
            assert nurtured["relationship_established_at"]

            # Another rep changing status (legacy alias 'Active Deals') never
            # overwrites the existing owner and canonicalizes to Active.
            active = await agents.update_agent(
                agent_id, {"connection_status": "Active Deals"},
                operator_id=rep_b["username"], organization_id=fx.org_id,
                actor_operator_id=rep_b["operator_id"],
            )
            assert active["connection_status"] == "Active"
            assert active["relationship_status"] == "Active"
            assert active["owner_operator_id"] == rep_a["operator_id"]
            assert active["list_id"] == "agent-active-deals-list"

            # Unified history (canonical values) + legacy funnel mirror.
            hist = await agents.get_agent_relationship_history(agent_id, organization_id=fx.org_id)
            assert [h["new_status"] for h in hist[:2]] == ["Active", "Nurture"]
            assert hist[0]["changed_by_operator_id"] == rep_b["operator_id"]
            legacy_hist = await conn.fetch(
                "SELECT from_status, to_status FROM agent_status_history "
                "WHERE agent_id = $1 ORDER BY changed_at ASC", agent_id,
            )
            assert [r["to_status"] for r in legacy_hist] == ["Nurture", "Active"]

            # Disqualification requires a reason and clears the check-in override.
            with pytest.raises(RelationshipReasonRequiredError):
                await agents.update_agent_relationship(
                    agent_id, "Disqualified", organization_id=fx.org_id,
                    actor_operator_id=rep_a["operator_id"],
                    actor_role="employee",
                )
            disq = await agents.update_agent_relationship(
                agent_id, "Disqualified", reason="invalid_commercial_fit",
                organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"],
                actor_role="employee",
            )
            assert disq["connection_status"] == "Disqualified"
            assert disq["list_id"] is None
            assert disq["owner_operator_id"] == rep_a["operator_id"]

            # Buyer relationship status is independent of qualification and
            # purchasing availability, and establishing Active auto-owns.
            buyer_id = await fx.add_buyer("rel")
            await conn.execute(
                "UPDATE buyers SET qualification_status = 'unqualified', "
                "purchasing_availability = 'temporarily_paused' WHERE id = $1",
                buyer_id,
            )
            buyer = await buyers.update_buyer_relationship(
                buyer_id, "Active", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            assert buyer["relationship_status"] == "Active"
            assert buyer["assigned_representative_id"] == rep_a["operator_id"]
            assert buyer["qualification_status"] == "unqualified"
            assert buyer["purchasing_availability"] == "temporarily_paused"
            assert buyer["list_id"] == "buyer-active-deals-list"

            # Explicit maintenance override persists across Nurture/Active/
            # Dormant and is cleared on Cold (audited in history).
            future = (datetime.now(timezone.utc) + timedelta(days=10)).isoformat()
            overridden = await buyers.update_buyer_relationship(
                buyer_id, "Nurture", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
                next_check_in_at=future,
            )
            assert overridden["next_check_in_at"] == future
            dormant = await buyers.update_buyer_relationship(
                buyer_id, "Dormant", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            assert dormant["next_check_in_at"] == future
            cold = await buyers.update_buyer_relationship(
                buyer_id, "Cold", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            assert cold["next_check_in_at"] is None
            hist_b = await buyers.get_buyer_relationship_history(
                buyer_id, organization_id=fx.org_id
            )
            cold_row = [h for h in hist_b if h["new_status"] == "Cold"][0]
            assert cold_row["previous_next_check_in_at"] == future

            # A No Answer call never downgrades an Active relationship or
            # resets its last meaningful interaction.
            await buyers.update_buyer_relationship(
                buyer_id, "Active", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            await conn.execute(
                "UPDATE buyers SET last_meaningful_interaction_at = $1 WHERE id = $2",
                "2026-01-15T00:00:00+00:00", buyer_id,
            )
            await buyers.record_no_answer(buyer_id, organization_id=fx.org_id)
            row = await conn.fetchrow(
                "SELECT relationship_status, last_meaningful_interaction_at FROM buyers WHERE id=$1",
                buyer_id,
            )
            assert row["relationship_status"] == "Active"
            assert row["last_meaningful_interaction_at"] == "2026-01-15T00:00:00+00:00"

            # Explicit meaningful interaction resets the maintenance clock and
            # is recorded with a durable manual-conversation reference.
            refreshed = await buyers.record_buyer_meaningful_interaction(
                buyer_id, notes="Discussed criteria", organization_id=fx.org_id,
                actor_operator_id=admin["operator_id"],
            )
            assert refreshed["last_meaningful_interaction_at"]
            assert refreshed["last_meaningful_interaction_at"] != "2026-01-15T00:00:00+00:00"
            interactions = refreshed["meaningful_interactions"]
            assert len(interactions) == 1
            assert interactions[0]["source_type"] == SOURCE_MANUAL
            assert interactions[0]["source_id"] is None
            assert interactions[0]["notes"] == "Discussed criteria"
            latest_ts = refreshed["last_meaningful_interaction_at"]

            # Call/SMS references: same underlying event can be recorded once;
            # duplicates do not create rows or move the maintenance timestamp.
            call_ref = await buyers.record_buyer_meaningful_interaction(
                buyer_id, call_sid="CA-TEST-123", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"],
                occurred_at="2026-02-01T10:00:00+00:00",
            )
            assert call_ref["last_meaningful_interaction_at"] == latest_ts
            call_again = await buyers.record_buyer_meaningful_interaction(
                buyer_id, call_sid="CA-TEST-123", organization_id=fx.org_id,
                actor_operator_id=rep_b["operator_id"], notes="Duplicate attempt",
            )
            assert call_again["last_meaningful_interaction_at"] == latest_ts
            sms_first = await record_meaningful_interaction(
                conn, entity_type="buyer", entity_id=buyer_id,
                organization_id=fx.org_id, source_type=SOURCE_SMS,
                source_id="SM-TEST-456", notes="Interested, call tomorrow",
                logged_by_operator_id=rep_a["operator_id"],
                occurred_at="2026-02-02T10:00:00+00:00",
            )
            sms_second = await record_meaningful_interaction(
                conn, entity_type="buyer", entity_id=buyer_id,
                organization_id=fx.org_id, source_type=SOURCE_SMS,
                source_id="SM-TEST-456", notes="duplicate",
            )
            assert sms_first["inserted"] is True
            assert sms_second["inserted"] is False
            final_detail = await buyers.get_buyer_by_id(buyer_id, organization_id=fx.org_id)
            sources = [
                (item["source_type"], item["source_id"])
                for item in final_detail["meaningful_interactions"]
            ]
            assert sources.count((SOURCE_CALL, "CA-TEST-123")) == 1
            assert sources.count((SOURCE_SMS, "SM-TEST-456")) == 1
            # An older reference must not move the clock backwards.
            assert final_detail["last_meaningful_interaction_at"] == latest_ts
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_unassigned_established_relationships_excluded_from_shared_dialing():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            agents = AgentService(conn)
            buyers = BuyerService(conn)
            dialer = DialerQueueService(conn)

            # Unassigned Active agent (legacy relationship list) + Nurture
            # buyer — neither may enter ordinary shared cold dialing.
            active_agent = await fx.add_agent(
                "unowned-active", list_id="agent-active-deals-list"
            )
            await conn.execute(
                "UPDATE agents SET connection_status='Active', owner_operator_id=NULL "
                "WHERE id=$1",
                active_agent,
            )
            nurture_buyer = await fx.add_buyer(
                "unowned-nurture", list_id="buyer-nurture-list"
            )
            await conn.execute(
                "UPDATE buyers SET relationship_status='Nurture', "
                "assigned_representative_id=NULL WHERE id=$1",
                nurture_buyer,
            )
            # Cold unassigned control contact is still shared-eligible.
            cold_agent = await fx.add_agent("shared-cold", list_id=fx.list_id)

            shared_agent = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert shared_agent is not None
            assert shared_agent["contact"]["id"] == cold_agent

            # Active unassigned agent is not shared-dialable even from the
            # legacy Active Relationships system list.
            assert await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id="agent-active-deals-list", mode="shared",
            ) is None
            # Nurture unowned buyer is not shared-dialable.
            assert await dialer.acquire_next(
                current_user=rep_b, entity_type="buyer",
                list_id="buyer-nurture-list", mode="shared",
            ) is None
            await dialer.release_reservation(
                shared_agent["reservation"]["id"],
                operator_id=rep_b["operator_id"], reason="test",
            )

            # Still discoverable as unassigned established relationships for
            # deliberate reassignment/reactivation.
            unassigned_agents, total = await agents.get_agents(
                status="Active", owner_filter="__unassigned__", organization_id=fx.org_id
            )
            assert total == 1 and unassigned_agents[0]["id"] == active_agent
            unassigned_buyers, buyer_total = await buyers.list_buyers(
                relationship_status="Nurture", owner_filter="__unassigned__",
                organization_id=fx.org_id,
            )
            assert buyer_total == 1 and unassigned_buyers[0]["id"] == nurture_buyer

            # Assignment makes the owned relationship available via Mine, and
            # removing ownership never changes relationship status.
            await agents.update_agent_ownership(
                active_agent, rep_b["operator_id"],
                actor_operator_id=rep_b["operator_id"], actor_role="employee",
                organization_id=fx.org_id, scoped_operator_ids=[rep_b["operator_id"]],
                reason=None,
            )
            mine = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id="agent-active-deals-list", mode="mine",
            )
            assert mine is not None and mine["contact"]["id"] == active_agent
            await dialer.release_reservation(
                mine["reservation"]["id"], operator_id=rep_b["operator_id"], reason="test",
            )
            await agents.update_agent_ownership(
                active_agent, None,
                actor_operator_id=rep_b["operator_id"], actor_role="employee",
                organization_id=fx.org_id, scoped_operator_ids=[rep_b["operator_id"]],
                reason="Returning to unassigned pool",
            )
            status_row = await conn.fetchrow(
                "SELECT connection_status, owner_operator_id FROM agents WHERE id=$1",
                active_agent,
            )
            assert status_row["connection_status"] == "Active"
            assert status_row["owner_operator_id"] is None
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_multiple_commitments_overdue_vs_upcoming_with_attribution():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            agents = AgentService(conn)
            agent_id = await fx.add_agent("commitments")
            await agents.update_agent_relationship(
                agent_id, "Active", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            now = datetime.now(timezone.utc)
            overdue_time = (now - timedelta(days=2)).isoformat()
            upcoming_time = (now + timedelta(days=3)).isoformat()
            for idx, event_time in enumerate((overdue_time, upcoming_time)):
                await conn.execute(
                    """
                    INSERT INTO events (id, event_time, outcome_notes, status,
                        operator_id, created_at, updated_at, organization_id,
                        agent_id, assigned_operator_id, assigned_by_operator_id,
                        assigned_at)
                    VALUES ($1, $2, $3, 'Pending', $4, $5, $5, $6, $7, $8, $9, $5)
                    """,
                    f"{fx.tag}-commit-{idx}",
                    event_time,
                    f"Commitment {idx}",
                    rep_a["username"],
                    now.isoformat(),
                    fx.org_id,
                    agent_id,
                    rep_b["operator_id"],
                    rep_a["operator_id"],
                )
            detail = await agents.get_agent_detail(agent_id, organization_id=fx.org_id)
            commitments = detail["pending_commitments"]
            assert len(commitments) == 2
            overdue = [c for c in commitments if c["is_overdue"]]
            upcoming = [c for c in commitments if not c["is_overdue"]]
            assert len(overdue) == 1 and len(upcoming) == 1
            # Overdue commitment is NOT reported as the next upcoming one.
            assert detail["next_commitment_at"] == upcoming[0]["event_time"]
            assert detail["next_overdue_commitment_at"] == overdue[0]["event_time"]
            assert detail["overdue_commitment_count"] == 1
            assert detail["upcoming_commitment_count"] == 1
            assert detail["commitment_overdue"] is True
            assert detail["commitment_pending"] is True
            # Overdue meeting never suppresses its own overdue classification.
            for commitment in commitments:
                assert commitment["assigned_operator_name"]
                assert commitment["scheduled_by_name"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_follow_up_never_owns_and_commitment_suppresses_maintenance_and_shared_dialing():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            admin = fx.user("admin")
            agents = AgentService(conn)
            events = EventService(conn)
            dialer = DialerQueueService(conn)

            agent_id = await fx.add_agent("follow")
            created = await events.create_event(
                CreateEventRequest(
                    agent_id=agent_id,
                    event_time=(datetime.now(timezone.utc) + timedelta(days=2)).isoformat(),
                    notes="Follow up",
                    assigned_operator_id=rep_b["operator_id"],
                ),
                operator_id=rep_a["username"],
                organization_id=fx.org_id,
                assigned_operator_id=rep_b["operator_id"],
                actor_operator_id=rep_a["operator_id"],
            )
            row = await conn.fetchrow(
                "SELECT owner_operator_id, connection_status FROM agents WHERE id=$1",
                agent_id,
            )
            assert row["owner_operator_id"] is None
            assert row["connection_status"] == "Cold"

            # Pending commitment (assigned to another employee) suppresses
            # ordinary shared dialing.
            blocked = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert blocked is None

            # Completing/cancelling the commitment restores shared eligibility.
            await events.update_event(
                created["id"], UpdateEventRequest(status="Canceled"),
                organization_id=fx.org_id, actor_operator_id=rep_a["operator_id"],
            )
            available = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id=fx.list_id, mode="shared",
            )
            assert available is not None and available["contact"]["id"] == agent_id
            await dialer.release_reservation(
                available["reservation"]["id"], operator_id=rep_b["operator_id"],
                reason="disposition",
            )

            # Maintenance: a pending commitment by ANY employee suppresses the
            # overdue indicator for an Active relationship.
            active_agent = await fx.add_agent("maint")
            await agents.update_agent_relationship(
                active_agent, "Active", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
                next_check_in_at="2026-01-01T00:00:00+00:00",
            )
            before = await agents.get_agent_detail(active_agent, organization_id=fx.org_id)
            assert before["maintenance_overdue"] is True
            await events.create_event(
                CreateEventRequest(
                    agent_id=active_agent,
                    event_time=(datetime.now(timezone.utc) + timedelta(days=3)).isoformat(),
                    notes="Check in",
                    assigned_operator_id=rep_b["operator_id"],
                ),
                operator_id=admin["username"],
                organization_id=fx.org_id,
                assigned_operator_id=rep_b["operator_id"],
                actor_operator_id=admin["operator_id"],
            )
            after = await agents.get_agent_detail(active_agent, organization_id=fx.org_id)
            assert after["commitment_pending"] is True
            assert after["maintenance_overdue"] is False
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_campaign_memberships_dialer_and_campaign_deletion():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            agents = AgentService(conn)
            dialer = DialerQueueService(conn)
            now = _now()

            list_a = f"camp-a-{fx.tag}"
            list_b = f"camp-b-{fx.tag}"
            prune_list = f"auto-prune-{fx.tag}"
            for lid, name, auto in (
                (list_a, "Nashville Priority", 0),
                (list_b, "Nashville", 0),
                (prune_list, "Auto Market", 1),
            ):
                await conn.execute(
                    """
                    INSERT INTO campaign_lists (id, name, list_type, created_at,
                        organization_id, auto_prune)
                    VALUES ($1, $2, 'AGENT', $3, $4, $5)
                    """,
                    lid, name, now, fx.org_id, auto,
                )

            agent_id = await fx.add_agent("camp")
            assert await add_membership(
                conn, entity_type="agent", entity_id=agent_id,
                campaign_list_id=list_a, organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], origin="test",
            )
            assert await add_membership(
                conn, entity_type="agent", entity_id=agent_id,
                campaign_list_id=list_b, organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], origin="test",
            )
            # Idempotent add: one active row per (entity, campaign).
            assert await add_membership(
                conn, entity_type="agent", entity_id=agent_id,
                campaign_list_id=list_a, organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], origin="test",
            )
            memberships = await get_memberships_for_entity(
                conn, entity_type="agent", entity_id=agent_id
            )
            assert {m["campaign_list_id"] for m in memberships} == {list_a, list_b}

            # Operational queue moves preserve durable memberships.
            await agents.record_no_answer(agent_id, organization_id=fx.org_id)
            row = await conn.fetchrow(
                "SELECT list_id FROM agents WHERE id=$1", agent_id
            )
            assert row["list_id"] == "agent-no-answer-list"
            memberships = await get_memberships_for_entity(
                conn, entity_type="agent", entity_id=agent_id
            )
            assert {m["campaign_list_id"] for m in memberships} == {list_a, list_b}

            # A contact with list_id elsewhere is still discoverable/dialable
            # through the durable campaign membership, without duplication.
            await conn.execute(
                "UPDATE agents SET list_id = $1 WHERE id = $2", list_b, agent_id
            )
            acquired = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id=list_a, mode="shared",
            )
            assert acquired is not None and acquired["contact"]["id"] == agent_id
            assert acquired["contact"]["id"] != list_b
            # Same contact cannot be reserved again through another campaign.
            second = await dialer.acquire_next(
                current_user=rep_a, entity_type="agent",
                list_id=list_b, mode="shared",
            )
            assert second is None
            await dialer.release_reservation(
                acquired["reservation"]["id"], operator_id=rep_b["operator_id"],
                reason="disposition",
            )

            # Removing one membership leaves the other intact.
            assert await remove_membership(
                conn, entity_type="agent", entity_id=agent_id,
                campaign_list_id=list_a, actor_operator_id=rep_a["operator_id"],
                reason="left campaign",
            )
            memberships = await get_memberships_for_entity(
                conn, entity_type="agent", entity_id=agent_id
            )
            assert {m["campaign_list_id"] for m in memberships} == {list_b}
            matched, total = await agents.get_agents(
                list_id=list_a, organization_id=fx.org_id
            )
            assert total == 0
            matched_b, total_b = await agents.get_agents(
                list_id=list_b, organization_id=fx.org_id
            )
            assert total_b == 1 and matched_b[0]["id"] == agent_id

            # Auto-prune consults memberships: a campaign with an active
            # membership is not empty even when no list_id points at it.
            await add_membership(
                conn, entity_type="agent", entity_id=agent_id,
                campaign_list_id=prune_list, organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], origin="test",
            )
            await prune_empty_auto_list(conn, prune_list)
            still_live = await conn.fetchval(
                "SELECT deleted_at FROM campaign_lists WHERE id = $1", prune_list
            )
            assert still_live is None

            # Deleting a campaign preserves the contact, other memberships,
            # ownership and history; only the association is retired.
            await agents.update_agent_relationship(
                agent_id, "Nurture", organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            await conn.execute(
                "UPDATE campaign_lists SET deleted_at = $1 WHERE id = $2",
                now, prune_list,
            )
            await conn.execute(
                "UPDATE campaign_memberships SET removed_at = $1, "
                "removal_reason = 'campaign_deleted' "
                "WHERE campaign_list_id = $2 AND removed_at IS NULL",
                now, prune_list,
            )
            preserved = await conn.fetchrow(
                "SELECT deleted_at, owner_operator_id, connection_status "
                "FROM agents WHERE id = $1",
                agent_id,
            )
            assert preserved["deleted_at"] is None
            assert preserved["owner_operator_id"] == rep_a["operator_id"]
            assert preserved["connection_status"] == "Nurture"
            memberships = await get_memberships_for_entity(
                conn, entity_type="agent", entity_id=agent_id
            )
            assert {m["campaign_list_id"] for m in memberships} == {list_b}

            # Relationship-disqualified contacts are excluded from proactive
            # dialing across every campaign/mode, including direct ownership.
            await agents.update_agent_relationship(
                agent_id, "Disqualified", reason="irrelevant_business_activity",
                organization_id=fx.org_id,
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
            )
            await conn.execute(
                "DELETE FROM contact_reservations WHERE entity_id = $1", agent_id
            )
            disq_shared = await dialer.acquire_next(
                current_user=rep_b, entity_type="agent",
                list_id=list_b, mode="shared",
            )
            assert disq_shared is None
            disq_mine = await dialer.acquire_next(
                current_user=rep_a, entity_type="agent",
                list_id=list_b, mode="mine",
            )
            assert disq_mine is None

            # Cleanup extra list rows for this test.
            for lid in (list_a, list_b, prune_list):
                await conn.execute(
                    "DELETE FROM campaign_lists WHERE id = $1", lid
                )
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_seller_prospect_assignment_dialing_modes_and_history():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            leads = LeadService(conn)
            dialer = DialerQueueService(conn)

            lead_id = await fx.add_lead("assign")
            unassigned = await leads.update_lead_assignment(
                lead_id, None, actor_operator_id=rep_a["operator_id"],
                actor_role="employee", organization_id=fx.org_id,
                scoped_operator_ids=[rep_a["operator_id"]],
            )
            assert unassigned["assigned_representative_id"] is None

            assigned = await leads.update_lead_assignment(
                lead_id, rep_a["operator_id"],
                actor_operator_id=rep_a["operator_id"], actor_role="employee",
                organization_id=fx.org_id,
                scoped_operator_ids=[rep_a["operator_id"]],
            )
            assert assigned["assigned_representative_id"] == rep_a["operator_id"]

            # Shared mode only exposes unassigned prospects.
            shared = await dialer.acquire_next(
                current_user=rep_b, entity_type="lead",
                list_id=fx.list_id, mode="shared",
            )
            assert shared is None
            mine = await dialer.acquire_next(
                current_user=rep_a, entity_type="lead",
                list_id=fx.list_id, mode="mine",
            )
            assert mine is not None and mine["contact"]["id"] == lead_id
            await dialer.release_reservation(
                mine["reservation"]["id"], operator_id=rep_a["operator_id"],
                reason="disposition",
            )
            # Coverage mode filters to another representative's prospects.
            coverage = await dialer.acquire_next(
                current_user=rep_b, entity_type="lead",
                list_id=fx.list_id, mode="coverage",
                owner_operator_id=rep_a["operator_id"],
            )
            assert coverage is not None and coverage["contact"]["id"] == lead_id
            await dialer.release_reservation(
                coverage["reservation"]["id"], operator_id=rep_b["operator_id"],
                reason="disposition",
            )

            # Employees can never reassign another representative's ownership;
            # managers/admins transferring or removing existing ownership must
            # supply a reason.
            normalized_history_before = await leads.get_lead_ownership_history(
                lead_id, organization_id=fx.org_id
            )
            assert normalized_history_before[0]["new_owner_operator_id"] == rep_a["operator_id"]

            from core.ownership import OwnershipForbiddenError
            with pytest.raises(OwnershipForbiddenError):
                await leads.update_lead_assignment(
                    lead_id, rep_b["operator_id"],
                    actor_operator_id=rep_b["operator_id"], actor_role="employee",
                    organization_id=fx.org_id,
                    scoped_operator_ids=[rep_b["operator_id"]],
                    reason="attempted takeover",
                )
            admin = fx.user("admin")
            with pytest.raises(OwnershipReasonRequiredError):
                await leads.update_lead_assignment(
                    lead_id, rep_b["operator_id"],
                    actor_operator_id=admin["operator_id"], actor_role="admin",
                    organization_id=fx.org_id, reason=None,
                )
            with pytest.raises(OwnershipReasonRequiredError):
                await leads.update_lead_assignment(
                    lead_id, None,
                    actor_operator_id=admin["operator_id"], actor_role="admin",
                    organization_id=fx.org_id, reason=None,
                )
            reassigned = await leads.update_lead_assignment(
                lead_id, rep_b["operator_id"],
                actor_operator_id=admin["operator_id"], actor_role="admin",
                organization_id=fx.org_id, reason="Territory change",
            )
            assert reassigned["assigned_representative_id"] == rep_b["operator_id"]
            history = await leads.get_lead_ownership_history(
                lead_id, organization_id=fx.org_id
            )
            assert history[0]["previous_owner_operator_id"] == rep_a["operator_id"]
            assert history[0]["reason"] == "Territory change"
            assert history[1]["new_owner_operator_id"] == rep_a["operator_id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_acquisition_original_attribution_is_immutable_and_idempotent():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        try:
            rep_a = fx.user("rep-a")
            agents = AgentService(conn)
            agent_id = await agents.create_agent(
                {
                    "full_name": "Directory Agent",
                    "phone": "615-555-0199",
                    "phone_type": "directory",
                    "source": "Homes.com",
                    "connection_status": "Cold",
                },
                organization_id=fx.org_id,
                acquisition_method="directory_scrape",
                acquisition_source="Homes.com",
                acquired_by_operator_id=rep_a["operator_id"],
                acquisition_evidence_key="directory:profile-1",
            )
            # Subsequent listing rediscovery preserves the original method and
            # appends supplementary evidence idempotently.
            await record_supplementary_acquisition(
                conn, entity_type="agent", entity_id=agent_id,
                organization_id=fx.org_id, method="listing_scrape", source="Zillow",
                evidence_key="listing:zillow-1",
            )
            await record_supplementary_acquisition(
                conn, entity_type="agent", entity_id=agent_id,
                organization_id=fx.org_id, method="listing_scrape", source="Zillow",
                evidence_key="listing:zillow-1",
            )
            # A late original-attribution attempt must not overwrite origin.
            await record_original_acquisition(
                conn, entity_type="agent", entity_id=agent_id,
                organization_id=fx.org_id, method="listing_scrape", source="Zillow",
                evidence_key="listing:zillow-1",
            )
            row = await conn.fetchrow(
                "SELECT acquisition_method, acquisition_source, "
                "acquired_by_operator_id, acquired_at FROM agents WHERE id=$1",
                agent_id,
            )
            assert row["acquisition_method"] == "directory_scrape"
            assert row["acquisition_source"] == "Homes.com"
            assert row["acquired_by_operator_id"] == rep_a["operator_id"]
            assert row["acquired_at"] is not None
            event_rows = await conn.fetch(
                "SELECT acquisition_method, acquisition_source, evidence_key "
                "FROM contact_acquisition_events WHERE entity_type='agent' "
                "AND entity_id=$1 ORDER BY created_at ASC, id ASC",
                agent_id,
            )
            methods = [(r["acquisition_method"], r["acquisition_source"]) for r in event_rows]
            assert ("directory_scrape", "Homes.com") in methods
            assert methods.count(("listing_scrape", "Zillow")) == 1

            detail = await agents.get_agent_detail(agent_id, organization_id=fx.org_id)
            assert detail["acquisition_method"] == "directory_scrape"
            assert detail["is_directory_origin"] is True
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_admin_departments_presets_confirmation_and_deactivation_impact():
    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())

        class _ConnPool:
            """Minimal pool adapter so AdminService can use a single connection."""

            def __init__(self, connection):
                self._conn = connection

            def acquire(self):
                class _Ctx:
                    def __init__(self, c):
                        self._c = c

                    async def __aenter__(self):
                        return self._c

                    async def __aexit__(self, *exc):
                        return False

                return _Ctx(self._conn)

            def __getattr__(self, item):
                return getattr(self._conn, item)

        try:
            admin = fx.user("admin")
            rep_a = fx.user("rep-a")
            admin_svc = AdminService(_ConnPool(conn))

            created = await admin_svc.create_employee(
                fx.org_id,
                "Setter", "One",
                f"setter-{fx.tag}@example.com",
                "SetterPass123!", "employee",
                True, True,
                responsibility_preset=PRESET_ACQUISITIONS_APPOINTMENT_SETTER,
            )
            assert created["primary_department"] == "acquisitions"
            assert created["departments"] == ["acquisitions"]
            assert set(created["responsibilities"]) == set(
                PRESETS[PRESET_ACQUISITIONS_APPOINTMENT_SETTER]["responsibilities"]
            )

            # New operators require a primary department (or preset).
            with pytest.raises(ValueError):
                await admin_svc.create_employee(
                    fx.org_id,
                    "No", "Dept",
                    f"nodept-{fx.tag}@example.com",
                    "NoDeptPass123!", "employee",
                    True, True,
                )

            # Additional departments + cross-department responsibilities keep
            # the primary department in memberships and add implied depts.
            updated = await admin_svc.update_employee(
                fx.org_id,
                created["id"],
                requesting_admin_id=admin["operator_id"],
                requesting_admin_username=admin["username"],
                additional_departments=["dispositions"],
                responsibilities=["agent_outreach", "buyer_qualification"],
            )
            assert updated["primary_department"] == "acquisitions"
            assert set(updated["departments"]) == {"acquisitions", "dispositions"}
            assert set(updated["responsibilities"]) == {
                "agent_outreach", "buyer_qualification",
            }

            # Replacing customized responsibilities via a preset requires
            # explicit confirmation; confirmed change applies the preset.
            with pytest.raises(PresetChangeConfirmationRequiredError):
                await admin_svc.update_employee(
                    fx.org_id,
                    created["id"],
                    requesting_admin_id=admin["operator_id"],
                    requesting_admin_username=admin["username"],
                    responsibility_preset="dispositions_representative",
                )
            replaced = await admin_svc.update_employee(
                fx.org_id,
                created["id"],
                requesting_admin_id=admin["operator_id"],
                requesting_admin_username=admin["username"],
                responsibility_preset="dispositions_representative",
                confirm_preset_change=True,
            )
            assert replaced["primary_department"] == "dispositions"
            assert set(replaced["responsibilities"]) == set(
                PRESETS["dispositions_representative"]["responsibilities"]
            )

            # Existing legacy operators continue to have empty configuration and
            # edit without being forced into a preset.
            legacy_row = await conn.fetchrow(
                "SELECT primary_department FROM operators WHERE id = $1",
                rep_a["operator_id"],
            )
            assert legacy_row["primary_department"] is None
            listed = await admin_svc.list_employees(fx.org_id)
            legacy = [e for e in listed if e["id"] == rep_a["operator_id"]][0]
            assert legacy["primary_department"] is None
            assert legacy["responsibilities"] == []

            # Deactivation impact counts + inactive-owner filtering.
            agent_id = await fx.add_agent("deact", owner=created["id"])
            buyer_id = await fx.add_buyer("deact", owner=created["id"])
            lead_id = await fx.add_lead("deact")
            await conn.execute(
                "UPDATE leads SET assigned_representative_id = $1 WHERE id = $2",
                created["id"], lead_id,
            )
            await EventService(conn).create_event(
                CreateEventRequest(
                    agent_id=agent_id,
                    event_time=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
                    notes="Call back",
                    assigned_operator_id=created["id"],
                ),
                operator_id=admin["username"],
                organization_id=fx.org_id,
                assigned_operator_id=created["id"],
                actor_operator_id=admin["operator_id"],
            )
            impact = await admin_svc.get_deactivation_impact(
                created["id"], fx.org_id
            )
            assert impact["owned_agents"] == 1
            assert impact["owned_buyers"] == 1
            assert impact["assigned_leads"] == 1
            assert impact["assigned_prospects"] == 1
            assert impact["outstanding_follow_ups"] == 1

            await admin_svc.update_employee(
                fx.org_id,
                created["id"],
                requesting_admin_id=admin["operator_id"],
                requesting_admin_username=admin["username"],
                is_active=False,
            )
            agents_svc = AgentService(conn)
            inactive_rows, inactive_total = await agents_svc.get_agents(
                owner_filter="__inactive__", organization_id=fx.org_id
            )
            assert inactive_total == 1
            assert inactive_rows[0]["id"] == agent_id
            # Relationship ownership survives deactivation.
            owner = await conn.fetchval(
                "SELECT owner_operator_id FROM agents WHERE id = $1", agent_id
            )
            assert owner == created["id"]
        finally:
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_two_rep_multi_campaign_dialing_with_restrictions():
    """DB-backed: two reps concurrently work the same claimed campaign list
    without duplicate contacts across overlapping campaign memberships, while
    owned/pending/retry/DNC/disqualified contacts stay excluded."""

    async def run():
        conn = await _connect()
        fx = await (Fixture(conn).setup())
        conn_a = await _connect()
        conn_b = await _connect()
        list_a = f"camp-a-{fx.tag}"
        list_b = f"camp-b-{fx.tag}"
        try:
            rep_a = fx.user("rep-a")
            rep_b = fx.user("rep-b")
            now_dt = datetime.now(timezone.utc)
            now_iso = now_dt.isoformat()

            for lid, name in ((list_a, "Campaign A"), (list_b, "Campaign B")):
                await conn.execute(
                    """
                    INSERT INTO campaign_lists (id, name, list_type, created_at,
                        organization_id, auto_prune)
                    VALUES ($1,$2,'AGENT',$3,$4,0)
                    """,
                    lid, name, now_iso, fx.org_id,
                )
            # Simulate an exclusive list claim held by rep-a: rep-b must still
            # be able to work the same campaign concurrently.
            await conn.execute(
                "UPDATE campaign_lists SET claimed_by_user_id=$1, claimed_at=$2 "
                "WHERE id=$3",
                rep_a["operator_id"], now_iso, list_a,
            )

            eligible_ids: list[str] = []
            excluded_ids: set[str] = set()

            async def create_agent(suffix, *, status="Cold", owner=None, dnc=0):
                aid = f"{fx.tag}-{suffix}"
                await conn.execute(
                    """
                    INSERT INTO agents (id, full_name, phone, created_at, updated_at,
                        source, organization_id, list_id, connection_status,
                        do_not_contact, owner_operator_id)
                    VALUES ($1,$2,$3,$4,$4,'manual',$5,$6,$7,$8,$9)
                    """,
                    aid, f"Agent {suffix}", f"555{abs(hash(suffix)) % 1000000:06d}",
                    now_iso, fx.org_id, list_a, status, dnc, owner,
                )
                return aid

            async def add_memberships(aid):
                for lid in (list_a, list_b):
                    await conn.execute(
                        """
                        INSERT INTO campaign_memberships (id, organization_id,
                            entity_type, entity_id, campaign_list_id, added_at,
                            membership_origin)
                        VALUES ($1,$2,'agent',$3,$4,$5,'test')
                        ON CONFLICT DO NOTHING
                        """,
                        f"mem-{fx.tag}-{aid}-{lid}", fx.org_id, aid, lid, now_iso,
                    )

            # 24 eligible cold unassigned contacts present in BOTH campaigns.
            for i in range(24):
                aid = await create_agent(f"eligible-{i}")
                eligible_ids.append(aid)
                await add_memberships(aid)

            # 4 owned contacts.
            for i in range(4):
                aid = await create_agent(
                    f"owned-{i}", owner=rep_a["operator_id"]
                )
                excluded_ids.add(aid)
                await add_memberships(aid)

            # 3 unassigned contacts with pending commitments.
            for i in range(3):
                aid = await create_agent(f"pending-{i}")
                excluded_ids.add(aid)
                await add_memberships(aid)
                await conn.execute(
                    """
                    INSERT INTO events (id, event_time, outcome_notes, status,
                        operator_id, created_at, updated_at, organization_id,
                        agent_id, assigned_operator_id, assigned_by_operator_id,
                        assigned_at)
                    VALUES ($1,$2,'Call back','Pending',$3,$4,$4,$5,$6,$7,$8,$4)
                    """,
                    f"{fx.tag}-pending-{i}",
                    (now_dt + timedelta(days=2)).isoformat(),
                    rep_a["username"], now_iso, fx.org_id, aid,
                    rep_b["operator_id"], rep_a["operator_id"],
                )

            # 3 recent retry-restricted contacts (recent No Answer).
            for i in range(3):
                aid = await create_agent(f"retry-{i}")
                excluded_ids.add(aid)
                await add_memberships(aid)
                await conn.execute(
                    """
                    INSERT INTO call_logs (id, agent_id, direction, disposition,
                        created_at, operator_id)
                    VALUES ($1,$2,'outbound','No Answer',$3,$4)
                    """,
                    f"{fx.tag}-call-{i}", aid, now_iso, rep_a["username"],
                )

            # 2 DNC contacts.
            for i in range(2):
                aid = await create_agent(f"dnc-{i}", dnc=1)
                excluded_ids.add(aid)
                await add_memberships(aid)

            # 2 relationship-disqualified contacts.
            for i in range(2):
                aid = await create_agent(f"disq-{i}", status="Disqualified")
                excluded_ids.add(aid)
                await add_memberships(aid)

            async def worker(conn_x, user, start_offset):
                service = DialerQueueService(conn_x)
                acquired: list[str] = []
                turn = start_offset
                while True:
                    target_list = list_a if turn % 2 == 0 else list_b
                    turn += 1
                    result = await service.acquire_next(
                        current_user=user,
                        entity_type="agent",
                        list_id=target_list,
                        mode="shared",
                    )
                    if result is None:
                        break
                    acquired.append(result["contact"]["id"])
                    await asyncio.sleep(0.005)
                return acquired

            acquired_a, acquired_b = await asyncio.gather(
                worker(conn_a, rep_a, 0),
                worker(conn_b, rep_b, 1),
            )
            all_acquired = acquired_a + acquired_b
            # Both representatives worked the same campaign(s) concurrently.
            assert acquired_a and acquired_b
            # Every eligible contact acquired exactly once; none duplicated.
            assert len(all_acquired) == len(eligible_ids) == 24
            assert set(all_acquired) == set(eligible_ids)
            assert len(set(all_acquired)) == 24
            # No excluded category was exposed through shared dialing.
            assert not (set(all_acquired) & excluded_ids)

            # Contact-level reservations are unique and prevent duplicate
            # dialing across the overlapping campaigns.
            reservation_rows = await conn.fetch(
                """
                SELECT entity_id, COUNT(*) AS n
                FROM contact_reservations
                WHERE entity_type='agent' AND status='active'
                  AND organization_id=$1
                GROUP BY entity_id
                """,
                fx.org_id,
            )
            assert all(row["n"] == 1 for row in reservation_rows)
            assert len(reservation_rows) == 24
            # Re-querying either campaign yields nothing while reservations are
            # active.
            for target in (list_a, list_b):
                assert await DialerQueueService(conn_a).acquire_next(
                    current_user=rep_b, entity_type="agent",
                    list_id=target, mode="shared",
                ) is None
        finally:
            for c in (conn_a, conn_b):
                await c.close()
            try:
                await conn.execute(
                    "UPDATE campaign_lists SET claimed_by_user_id=NULL, claimed_at=NULL "
                    "WHERE id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
                await conn.execute(
                    "UPDATE agents SET list_id=NULL WHERE list_id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
                await conn.execute(
                    "UPDATE leads SET list_id=NULL WHERE list_id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
                await conn.execute(
                    "UPDATE buyers SET list_id=NULL WHERE list_id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
                await conn.execute(
                    "DELETE FROM campaign_memberships WHERE campaign_list_id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
                await conn.execute(
                    "DELETE FROM campaign_lists WHERE id = ANY($1::TEXT[])",
                    [list_a, list_b],
                )
            except Exception:
                pass
            await fx.cleanup()
            await conn.close()

    _run(run())
