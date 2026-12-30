"""
backend/test_phase5c_corrections_db.py

Focused PostgreSQL regression coverage for the Phase 5C correction pass:
- Return restores recorded previous ownership context, not the initiator
- Different original opportunity and relationship owners
- Inactive former owner -> durable management reassignment state
- Unrelated pending appointments preserved on return/reassignment
- Seller allocation ownership alignment, self-assign protections, reservations
- Explicit offer dispatch permissions, scope/training/org checks, revocation
- Exact agent/property offer resolution (no name/email fallback, ambiguity 409)
- Handoff analytics administrative-transfer non-inflation and deduplication
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from documenso.service import OfferError, OfferService
from handoffs.schemas import HandoffCreateRequest, OpportunityManagerAssignRequest
from handoffs.service import HandoffConflict, HandoffForbidden, HandoffValidation, HandoffService
from test_phase2_communication_db import Fixture, _connect
from test_phase5c_handoffs_db import (
    _cleanup,
    _insert_event,
    _insert_handoff,
    _iso,
    _make_lead,
    _set_lead,
)

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


async def _add_operator(conn, fx: Fixture, suffix: str, role: str = "employee"):
    op_id = f"op-{suffix}-{fx.tag}"
    username = f"{suffix}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, email, password_hash, first_name, last_name, role,
            organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, training_required,
            can_send_draft_offers, can_send_official_offers, created_at
        )
        SELECT $1, $2, $3, password_hash, $4, 'Correction', $5,
               organization_id, 1, 1, 0, 0, 0, 0, 0, $7
        FROM operators WHERE id = $6
        """,
        op_id, username, f"{username}@example.test", suffix.title(), role,
        fx.operator_ids["admin"], _iso(datetime.now(UTC)),
    )
    fx.operator_ids[suffix] = op_id
    return op_id


def test_return_restores_original_owners_not_manager_and_inactive_state():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            rel_owner = await _add_operator(conn, fx, "relowner", role="employee")
            svc = HandoffService(conn)

            # Manager initiates a seller handoff from A (opportunity owner)
            # to B; original relationship owner is deliberately a different
            # employee (manager-assigned divergence), verifying both contexts
            # are restored independently.
            lead_id = await _make_lead(conn, fx, "mgrret", assigned=rel_owner,
                                       opportunity_owner=rep_a, stage="Ingested")
            created = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b,
                                     transfer_relationship=True,
                                     request_note="Manager-initiated handoff"),
                fx.user("mgr"),
            )
            hid = created["handoff"]["id"]
            assert created["handoff"]["initiated_by"]["operator_id"] == mgr
            assert created["handoff"]["from_operator_id"] == rep_a

            # Acceptance transfers seller relationship to B (approved default).
            await svc.accept_handoff(hid, fx.user("rep-b"))
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_b
            assert lead["assigned_representative_id"] == rep_b

            # Unrelated pending appointment assigned to B must NOT move on return.
            other_appt = await _insert_event(
                conn, fx, lead_id=lead_id,
                event_time=_iso(datetime.now(UTC) + timedelta(days=2)),
                assigned=rep_b, booked_by=rep_b,
            )
            await svc.return_handoff(hid, "Returning per manager request", fx.user("rep-b"))
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_a  # not manager
            assert lead["assigned_representative_id"] == rel_owner
            assert lead["opportunity_reassignment_required"] == 0
            appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", other_appt)
            assert appt["assigned_operator_id"] == rep_b  # independently assigned commitment preserved

            # Inactive former owner -> durable management reassignment state.
            lead2 = await _make_lead(conn, fx, "inact", assigned=rep_a,
                                     opportunity_owner=rep_a, stage="Offer Submitted")
            res2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead2, to_operator_id=rep_b,
                                     transfer_relationship=True),
                fx.user("rep-a"),
            )
            hid2 = res2["handoff"]["id"]
            await svc.accept_handoff(hid2, fx.user("rep-b"))
            # Deactivate original owner (and clear relationship anchor check).
            await conn.execute("UPDATE operators SET is_active=0 WHERE id=$1", rep_a)
            await svc.return_handoff(hid2, "Former owner unavailable", fx.user("rep-b"))
            lead2_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2)
            h2 = await conn.fetchrow("SELECT * FROM opportunity_handoffs WHERE id=$1", hid2)
            assert lead2_row["opportunity_owner_operator_id"] is None
            assert lead2_row["opportunity_reassignment_required"] == 1
            assert lead2_row["assigned_representative_id"] == rep_b  # not released to shared inventory
            assert h2["management_reassignment_needed"] == 1
            assert h2["status"] == "returned"
            # Manager sees actionable item and can assign, clearing durable state.
            inbox = await svc.list_handoffs(fx.user("mgr"), box="managed", status="returned")
            assert any(i["id"] == hid2 and i["needs_management_reassignment"] for i in inbox["items"])
            assigned = await svc.manager_assign_opportunity(
                lead2,
                OpportunityManagerAssignRequest(
                    to_operator_id=rep_b, reason="Original owner inactive; permanent reassignment",
                    transfer_relationship=False,
                ),
                fx.user("mgr"),
            )
            assert assigned["opportunity_owner_operator_id"] == rep_b
            lead2_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2)
            h2 = await conn.fetchrow("SELECT * FROM opportunity_handoffs WHERE id=$1", hid2)
            assert lead2_row["opportunity_reassignment_required"] == 0
            assert h2["management_reassignment_needed"] == 0
            await conn.execute("UPDATE operators SET is_active=1 WHERE id=$1", rep_a)

            # Concurrent/stale return: after acceptance, ownership changes to
            # someone else; the old receiver's return must be rejected.
            lead3 = await _make_lead(conn, fx, "staleret", assigned=rep_a,
                                     opportunity_owner=rep_a, stage="Ingested")
            res3 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead3, to_operator_id=rep_b), fx.user("rep-a")
            )
            hid3 = res3["handoff"]["id"]
            await svc.accept_handoff(hid3, fx.user("rep-b"))
            # Another legitimate assignment occurs.
            lead3_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead3)
            await svc._update_opportunity_owner(
                conn, lead=dict(lead3_row), new_operator_id=rel_owner,
                actor_operator_id=mgr, change_source="manager_reassignment",
                reason="New assignment", handoff_id=None, now=_iso(datetime.now(UTC)),
            )
            with pytest.raises(HandoffConflict):
                await svc.return_handoff(hid3, "Stale return", fx.user("rep-b"))
            lead3_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead3)
            assert lead3_row["opportunity_owner_operator_id"] == rel_owner
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_seller_allocation_alignment_self_assign_and_reservation_protections():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            svc = HandoffService(conn)

            # Seller allocated after migration 113 (legacy row with only
            # assigned_representative_id) resolves to Rep A and cannot be
            # taken by Rep B through self-assignment.
            allocated = await _make_lead(conn, fx, "alloc", assigned=rep_a,
                                         opportunity_owner=None, stage="Ingested")
            with pytest.raises(HandoffForbidden):
                await svc.self_assign_opportunity(allocated, "Trying to take seller", fx.user("rep-b"))

            # Cold unowned shared inventory cannot be pulled through self-assignment.
            cold = await _make_lead(conn, fx, "cold", stage="Prospect")
            with pytest.raises(HandoffForbidden):
                await svc.self_assign_opportunity(cold, "Pulling cold inventory", fx.user("rep-b"))
            # The cold lead remains available/shared (null owners).
            cold_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", cold)
            assert cold_row["assigned_representative_id"] is None
            assert cold_row["opportunity_owner_operator_id"] is None

            # Active reservation blocks self-assignment of a non-cold worked lead.
            worked = await _make_lead(conn, fx, "resv", stage="Ingested")
            await conn.execute(
                """
                INSERT INTO contact_reservations (
                    id, organization_id, entity_type, entity_id, phone_key,
                    operator_id, status, acquired_at, expires_at
                ) VALUES ($1,$2,'lead',$3,$4,$5,'active',$6,$7)
                """,
                str(uuid.uuid4()), fx.org_id, worked, worked, rep_a,
                _iso(datetime.now(UTC)), _iso(datetime.now(UTC) + timedelta(minutes=10)),
            )
            with pytest.raises(HandoffConflict):
                await svc.self_assign_opportunity(worked, "Reserved lead", fx.user("rep-b"))

            # Relationship ownership sync for direct-to-seller (manually created
            # or reassigned through existing ownership) aligns opportunity owner.
            lead_rel = await _make_lead(conn, fx, "relsync", assigned=rep_a,
                                        opportunity_owner=None, stage="Ingested")
            from leads.service import LeadService
            await LeadService(conn).update_lead_assignment(
                lead_rel, rep_b, actor_operator_id=fx.operator_ids["admin"],
                actor_role="admin", organization_id=fx.org_id,
                reason="Relationship reassignment", trigger_source="manual_reassignment",
            )
            row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_rel)
            assert row["assigned_representative_id"] == rep_b
            assert row["opportunity_owner_operator_id"] == rep_b
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_offer_permissions_scope_training_revocation_and_resolution():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            admin = fx.operator_ids["admin"]
            other = fx.operator_ids["other"]
            mgr2 = await _add_operator(conn, fx, "mgr2", role="manager")
            svc = OfferService(conn)

            lead_a = await _make_lead(conn, fx, "offa", assigned=rep_a,
                                      opportunity_owner=rep_a, stage="Ingested")
            lead_row_a = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_a))

            # Employee lacks explicit capabilities by default.
            with pytest.raises(OfferError) as e:
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_a, organization_id=fx.org_id, action="draft", lead=lead_row_a
                )
            assert e.value.status_code == 403

            # Grant draft only: draft allowed, official denied; unrelated opp denied.
            await conn.execute(
                "UPDATE operators SET can_send_draft_offers=1, can_send_official_offers=0 WHERE id=$1",
                rep_a,
            )
            await svc._authorize_offer_dispatch(
                operator_ref=rep_a, organization_id=fx.org_id, action="draft", lead=lead_row_a
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_a, organization_id=fx.org_id, action="official", lead=lead_row_a
                )

            # Grant official too: employee can independently dispatch both.
            await conn.execute("UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_a)
            await svc._authorize_offer_dispatch(
                operator_ref=rep_a, organization_id=fx.org_id, action="official", lead=lead_row_a
            )

            # Another employee with both flags still cannot dispatch another's opportunity.
            await conn.execute(
                "UPDATE operators SET can_send_draft_offers=1, can_send_official_offers=1 WHERE id=$1",
                rep_b,
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_b, organization_id=fx.org_id, action="official", lead=lead_row_a
                )

            # Revocation takes effect live; stale/ownership change denies former owner.
            await conn.execute(
                "UPDATE operators SET can_send_official_offers=0 WHERE id=$1", rep_a
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_a, organization_id=fx.org_id, action="official", lead=lead_row_a
                )
            await conn.execute("UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_a)
            # Ownership changes to rep_b -> rep_a denied, rep_b allowed at dispatch point.
            await _set_lead(conn, lead_a, opportunity_owner_operator_id=rep_b,
                            assigned_representative_id=rep_b)
            lead_row_a = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_a))
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_a, organization_id=fx.org_id, action="official", lead=lead_row_a
                )
            await svc._authorize_offer_dispatch(
                operator_ref=rep_b, organization_id=fx.org_id, action="official", lead=lead_row_a
            )

            # Manager role capability is team/opportunity scoped; unrelated manager denied.
            await svc._authorize_offer_dispatch(
                operator_ref=mgr, organization_id=fx.org_id, action="official", lead=lead_row_a
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=mgr2, organization_id=fx.org_id, action="official", lead=lead_row_a
                )
            # Admin retains org-wide capability.
            await svc._authorize_offer_dispatch(
                operator_ref=admin, organization_id=fx.org_id, action="official", lead=lead_row_a
            )

            # Training restriction and cross-organization isolation.
            await conn.execute(
                "UPDATE operators SET training_required=1, training_qualified_at=NULL WHERE id=$1",
                rep_b,
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_b, organization_id=fx.org_id, action="official", lead=lead_row_a
                )
            await conn.execute(
                "UPDATE operators SET training_required=0 WHERE id=$1", rep_b
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=admin, organization_id=fx.org2_id, action="official", lead=lead_row_a
                )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=other, organization_id=fx.org_id, action="official", lead=lead_row_a
                )

            # Manual entry: permission required for employees, allowed for admin/manager.
            plain = await _add_operator(conn, fx, "plain", role="employee")
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=plain, organization_id=fx.org_id, action="draft", lead=None
                )
            await svc._authorize_offer_dispatch(
                operator_ref=admin, organization_id=fx.org_id, action="draft", lead=None
            )

            # Administrator grant/revocation through the existing employee
            # management service persists and takes effect live.
            from admin.service import AdminService
            class _ConnPool:
                def __init__(self, c):
                    self.c = c
                def acquire(self):
                    conn_ref = self.c
                    class _Ctx:
                        async def __aenter__(self_inner):
                            return conn_ref
                        async def __aexit__(self_inner, *exc):
                            return False
                    return _Ctx()
            admin_svc = AdminService(_ConnPool(conn))
            granted = await admin_svc.update_employee(
                fx.org_id, plain, admin,
                can_send_draft_offers=True, can_send_official_offers=False,
            )
            assert granted["can_send_draft_offers"] is True
            assert granted["can_send_official_offers"] is False
            await svc._authorize_offer_dispatch(
                operator_ref=plain, organization_id=fx.org_id, action="draft", lead=None
            )
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=plain, organization_id=fx.org_id, action="official", lead=None
                )
            revoked = await admin_svc.update_employee(
                fx.org_id, plain, admin, can_send_draft_offers=False,
            )
            assert revoked["can_send_draft_offers"] is False
            with pytest.raises(OfferError):
                await svc._authorize_offer_dispatch(
                    operator_ref=plain, organization_id=fx.org_id, action="draft", lead=None
                )

            # Exact agent/property resolution — never pick arbitrary match.
            agent1 = await fx.add_agent("oa1", owner=rep_a)
            agent2 = await fx.add_agent("oa2", owner=rep_b)
            p1 = await _make_lead(conn, fx, "p1", agent_id=agent1, stage="Agent Listing")
            p2 = await _make_lead(conn, fx, "p2", agent_id=agent1, stage="Agent Listing")
            other_lead = await _make_lead(conn, fx, "p3", agent_id=agent2, stage="Agent Listing")
            a1 = "111 Alpha St, Nashville, TN"
            a2 = "222 Beta St, Nashville, TN"
            await conn.execute("UPDATE leads SET address=$1, owner_name='Same Name', owner_email='shared@example.com' WHERE id=$2", a1, p1)
            await conn.execute("UPDATE leads SET address=$1, owner_name='Same Name', owner_email='shared@example.com' WHERE id=$2", a2, p2)
            await conn.execute("UPDATE leads SET address='999 Other St', owner_name='Same Name', owner_email='shared@example.com' WHERE id=$1", other_lead)

            with pytest.raises(OfferError) as amb:
                await svc.resolve_lead_and_parties(
                    agent1, "agents", "shared@example.com",
                    organization_id=fx.org_id, operator_ref=admin, offer_action="official",
                )
            assert amb.value.status_code == 409

            resolved_id, resolved_data, _ = await svc.resolve_lead_and_parties(
                agent1, "agents", "shared@example.com",
                organization_id=fx.org_id, property_address=a2,
                operator_ref=admin, offer_action="official",
            )
            assert resolved_id == p2
            assert resolved_data["address"] == a2

            resolved_id, _, _ = await svc.resolve_lead_and_parties(
                p1, "agents", "shared@example.com",
                organization_id=fx.org_id, operator_ref=admin, offer_action="official",
            )
            assert resolved_id == p1

            # Duplicate address on same agent is ambiguous too.
            dup = await _make_lead(conn, fx, "p4", agent_id=agent1, stage="Agent Listing")
            await conn.execute("UPDATE leads SET address=$1 WHERE id=$2", a1, dup)
            with pytest.raises(OfferError) as amb2:
                await svc.resolve_lead_and_parties(
                    agent1, "agents", "shared@example.com",
                    organization_id=fx.org_id, property_address=a1,
                    operator_ref=admin, offer_action="official",
                )
            assert amb2.value.status_code == 409

            # Unauthorized employee cannot mutate lead email before auth fails:
            plain_lead = await _make_lead(conn, fx, "plainlead", assigned=rep_a,
                                          opportunity_owner=rep_a, stage="Ingested")
            before_email = await conn.fetchval("SELECT owner_email FROM leads WHERE id=$1", plain_lead)
            with pytest.raises(OfferError):
                await svc.resolve_lead_and_parties(
                    plain_lead, "prospects", "mutation-attempt@example.com",
                    organization_id=fx.org_id, operator_ref=plain, offer_action="official",
                )
            assert await conn.fetchval("SELECT owner_email FROM leads WHERE id=$1", plain_lead) == before_email

            # Unauthorized agent fallback must not create a replacement lead.
            count_before = await conn.fetchval("SELECT COUNT(*) FROM leads WHERE agent_id=$1", agent2)
            with pytest.raises(OfferError):
                await svc.resolve_lead_and_parties(
                    agent2, "agents", "x@example.com",
                    organization_id=fx.org_id, property_address="New Address",
                    operator_ref=plain, offer_action="official",
                )
            assert await conn.fetchval("SELECT COUNT(*) FROM leads WHERE agent_id=$1", agent2) == count_before
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_analytics_manager_handoff_and_reassignment_dedup():
    from analytics.performance import PerformanceAnalyticsService
    from test_phase4_analytics_deals_db import _period_args, _setup_roles

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(datetime.now(UTC) - timedelta(days=3))
            setter_id, full_id, *_ = await _setup_roles(conn, fx, started)
            mgr = fx.operator_ids["mgr"]
            now = datetime.now(UTC)
            lead_id = await _make_lead(conn, fx, "an", assigned=setter_id,
                                       opportunity_owner=setter_id, stage="Ingested")
            # Manager-initiated handoff from setter -> full-cycle, accepted.
            h = await _insert_handoff(
                conn, fx, lead_id=lead_id, from_id=mgr, to_id=full_id, status="pending",
                transfer_relationship=True, expected_opp_owner=setter_id,
                expected_rel_owner=setter_id, created_at=_iso(now - timedelta(hours=2)),
                request_note="Manager initiated",
            )
            await conn.execute(
                """
                UPDATE opportunity_handoffs
                SET initiated_by_operator_id=$1, previous_opportunity_owner_operator_id=$2,
                    previous_relationship_owner_operator_id=$2, previous_responsible_operator_id=$2,
                    from_operator_id=$2, expected_opportunity_owner_operator_id=$2
                WHERE id=$3
                """,
                mgr, setter_id, h,
            )
            await HandoffService(conn).accept_handoff(h, fx.user("rep-b"))

            # Pending handoff reassigned once; must not duplicate origination credit
            # or refresh expected ownership.
            lead2 = await _make_lead(conn, fx, "an2", assigned=setter_id,
                                     opportunity_owner=setter_id, stage="Ingested")
            h2 = await _insert_handoff(
                conn, fx, lead_id=lead2, from_id=setter_id, to_id=full_id, status="pending",
                expected_opp_owner=setter_id, created_at=_iso(now - timedelta(hours=1)),
            )
            # setter initiates as employee actor -> previous_responsible=setter.
            await conn.execute(
                "UPDATE opportunity_handoffs SET initiated_by_operator_id=$1, previous_responsible_operator_id=$1 WHERE id=$2",
                setter_id, h2,
            )
            # Reassign pending to manager (manager actor), then manager declines? use withdraw by manager.
            await HandoffService(conn).reassign_handoff(
                h2, mgr, "Reassigned to manager", fx.user("mgr")
            )
            # Declined outcome should credit original responsible (setter), not reassigner.
            latest = await conn.fetchrow(
                "SELECT id FROM opportunity_handoffs WHERE lead_id=$1 AND status='pending'", lead2
            )
            await HandoffService(conn).decline_handoff(latest["id"], "Manager declined", fx.user("mgr"))

            perf = PerformanceAnalyticsService(conn)
            args = _period_args()
            setter_perf = await perf.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            counts = setter_perf["my_scorecard"]["raw_counts"]
            assert counts["handoffs_originated"] == 2  # original handoffs only, no reassignment duplicate
            assert counts["handoffs_accepted_outcome"] == 1
            assert counts["handoffs_declined"] == 1

            manager_perf = await perf.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr],
                is_admin=False, is_manager=True, **args,
            )
            mgr_counts = manager_perf["my_scorecard"]["raw_counts"]
            assert mgr_counts.get("handoffs_originated", 0) == 0
            assert mgr_counts.get("handoffs_accepted_outcome", 0) == 0
            assert mgr_counts.get("handoffs_declined", 0) == 0

            # Drilldown reconciles with summary and identifies the underlying handoff evidence.
            drill = await perf.drilldown(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, metric="handoffs_originated", **args,
            )
            assert drill["total"] == 2
            assert any(item.get("source_id") == h and item.get("entity_id") == lead_id for item in drill["items"])
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
