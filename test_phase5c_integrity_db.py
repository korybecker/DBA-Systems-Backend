"""backend/test_phase5c_integrity_db.py — final Phase 5C integrity regressions."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from analytics.performance import PerformanceAnalyticsService
from documenso.service import OfferError, OfferService
from handoffs.schemas import HandoffCreateRequest, OpportunityManagerAssignRequest
from handoffs.service import HandoffConflict, HandoffForbidden, HandoffService
from test_phase2_communication_db import Fixture, _connect
from test_phase5c_corrections_db import _add_operator
from test_phase5c_handoffs_db import (
    _cleanup,
    _insert_event,
    _iso,
    _make_lead,
    _set_lead,
)

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


async def _reserve(conn, fx, lead_id, operator_id):
    await conn.execute(
        """
        INSERT INTO contact_reservations (
            id, organization_id, entity_type, entity_id, phone_key,
            operator_id, status, acquired_at, expires_at
        ) VALUES ($1,$2,'lead',$3,$4,$5,'active',$6,$7)
        """,
        str(uuid.uuid4()), fx.org_id, lead_id,
        await conn.fetchval("SELECT owner_phone_key FROM leads WHERE id=$1", lead_id),
        operator_id, _iso(datetime.now(UTC)),
        _iso(datetime.now(UTC) + timedelta(minutes=15)),
    )


def test_reservation_and_allocation_protections_on_all_transitions():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            svc = HandoffService(conn)

            # Cold unowned shared inventory cannot be handed off (admin included).
            cold = await _make_lead(conn, fx, "cold", stage="Prospect")
            with pytest.raises((HandoffForbidden, HandoffConflict)):
                await svc.create_handoff(
                    HandoffCreateRequest(lead_id=cold, to_operator_id=rep_b),
                    fx.user("admin"),
                )

            # Reservation acquired AFTER handoff creation blocks acceptance.
            lead = await _make_lead(conn, fx, "res", assigned=rep_a,
                                    opportunity_owner=rep_a, stage="Ingested")
            created = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead, to_operator_id=rep_b), fx.user("rep-a")
            )
            hid = created["handoff"]["id"]
            # Cross-contact normalized reservation on owner_phone_key.
            await _reserve(conn, fx, lead, rep_a)
            with pytest.raises(HandoffConflict):
                await svc.accept_handoff(hid, fx.user("rep-b"))
            await conn.execute("UPDATE contact_reservations SET status='released', released_at=$1", _iso(datetime.now(UTC)))

            # Acceptance succeeds; reservation then blocks return, accepted
            # reassignment and direct managerial assignment.
            await svc.accept_handoff(hid, fx.user("rep-b"))
            await _reserve(conn, fx, lead, rep_b)
            with pytest.raises(HandoffConflict):
                await svc.return_handoff(hid, "Returning while reserved", fx.user("rep-b"))
            with pytest.raises(HandoffConflict):
                await svc.reassign_handoff(hid, mgr, "Manager reassign while reserved", fx.user("mgr"))
            with pytest.raises(HandoffConflict):
                await svc.manager_assign_opportunity(
                    lead, OpportunityManagerAssignRequest(to_operator_id=rep_a, reason="While reserved"),
                    fx.user("mgr"),
                )
            await conn.execute("UPDATE contact_reservations SET status='released', released_at=$1", _iso(datetime.now(UTC)))

            # Unworked seller allocation cap blocks transfer; worked lead bypasses cap.
            await conn.execute("UPDATE organizations SET default_allocation_cap=1 WHERE id=$1", fx.org_id)
            # Consume rep_a's unworked capacity with an active allocation.
            alloc_lead = await _make_lead(conn, fx, "cap", assigned=None, stage="Prospect")
            await conn.execute(
                "UPDATE leads SET assigned_representative_id=$1, opportunity_owner_operator_id=$1 WHERE id=$2",
                rep_a, alloc_lead,
            )
            await conn.execute(
                """
                INSERT INTO work_allocations (
                    id, organization_id, entity_type, entity_id, campaign_list_id,
                    allocated_to_operator_id, allocated_by_operator_id, method, state,
                    allocated_at
                ) VALUES ($1,$2,'lead',$3,NULL,$4,$5,'manager','active',$6)
                """,
                str(uuid.uuid4()), fx.org_id, alloc_lead, rep_a, mgr,
                _iso(datetime.now(UTC)),
            )
            unworked = await _make_lead(conn, fx, "unw", assigned=rep_b,
                                        opportunity_owner=rep_b, stage="Ingested")
            res_cap = await svc.create_handoff(
                HandoffCreateRequest(lead_id=unworked, to_operator_id=rep_a),
                fx.user("rep-b"),
            )
            with pytest.raises(HandoffConflict):
                await svc.accept_handoff(res_cap["handoff"]["id"], fx.user("rep-a"))
            # Mark lead worked -> transfer allowed despite cap.
            now_s = _iso(datetime.now(UTC))
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, first_outreach_completed_at,
                    last_completed_attempt_at, last_completed_outcome, created_at, updated_at
                ) VALUES ('lead',$1,$2,$3,$3,'contacted',$3,$3)
                """,
                unworked, fx.org_id, now_s,
            )
            await svc.accept_handoff(res_cap["handoff"]["id"], fx.user("rep-a"))
            await conn.execute("UPDATE organizations SET default_allocation_cap=100 WHERE id=$1", fx.org_id)

            # Direct-to-Agent opportunity is not subject to cold seller allocation cap.
            await conn.execute("UPDATE organizations SET default_allocation_cap=1 WHERE id=$1", fx.org_id)
            agent = await fx.add_agent("agcap", owner=rep_a)
            dta = await _make_lead(conn, fx, "dta", agent_id=agent, assigned=rep_a,
                                   opportunity_owner=rep_a, stage="Agent Listing")
            # rep_a already at cap, but DTA accepted by rep_b (also cap? use rep_b at cap 0? rep_a cap1 full)
            dta_res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=dta, to_operator_id=rep_b), fx.user("rep-a")
            )
            await svc.accept_handoff(dta_res["handoff"]["id"], fx.user("rep-b"))
            row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", dta)
            assert row["opportunity_owner_operator_id"] == rep_b
            assert row["assigned_representative_id"] == rep_a  # agent relationship untouched
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_management_reassignment_state_and_preexisting_appointment_provenance():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            svc = HandoffService(conn)

            # Independently assigned appointment before acceptance must not move on return.
            lead = await _make_lead(conn, fx, "provenance", assigned=rep_a,
                                    opportunity_owner=rep_a, stage="Ingested")
            appt = await _insert_event(
                conn, fx, lead_id=lead,
                event_time=_iso(datetime.now(UTC) + timedelta(days=1)),
                assigned=rep_b, booked_by=rep_b,
            )
            res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead, to_operator_id=rep_b,
                                     appointment_id=appt, transfer_relationship=True),
                fx.user("rep-a"),
            )
            hid = res["handoff"]["id"]
            await svc.accept_handoff(hid, fx.user("rep-b"))
            hrow = await conn.fetchrow("SELECT appointment_transferred_on_accept FROM opportunity_handoffs WHERE id=$1", hid)
            assert hrow["appointment_transferred_on_accept"] == 0
            await svc.return_handoff(hid, "Returning; appointment was already independently B's", fx.user("rep-b"))
            assert await conn.fetchval("SELECT assigned_operator_id FROM events WHERE id=$1", appt) == rep_b

            # Durable management state: inactive original owner return.
            lead2 = await _make_lead(conn, fx, "mgmt", assigned=rep_a,
                                     opportunity_owner=rep_a, stage="Ingested")
            r2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead2, to_operator_id=rep_b, transfer_relationship=True),
                fx.user("rep-a"),
            )
            h2 = r2["handoff"]["id"]
            await svc.accept_handoff(h2, fx.user("rep-b"))
            await conn.execute("UPDATE operators SET is_active=0 WHERE id=$1", rep_a)
            await svc.return_handoff(h2, "Original owner inactive", fx.user("rep-b"))
            await conn.execute("UPDATE operators SET is_active=1 WHERE id=$1", rep_a)
            row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2)
            assert row["opportunity_reassignment_required"] == 1

            # Self-assignment, handoff creation, acceptance, employee offer dispatch
            # all reject management state; ownership mutation does not clear it.
            with pytest.raises(HandoffConflict):
                await svc.self_assign_opportunity(lead2, "Claiming", fx.user("rep-b"))
            with pytest.raises((HandoffConflict, HandoffForbidden)):
                await svc.create_handoff(
                    HandoffCreateRequest(lead_id=lead2, to_operator_id=rep_a), fx.user("rep-b")
                )
            # Existing relationship reassignment does not clear/sync opportunity owner.
            await conn.execute("UPDATE leads SET opportunity_owner_operator_id=NULL WHERE id=$1", lead2)
            from leads.service import LeadService
            await LeadService(conn).update_lead_assignment(
                lead2, rep_b, actor_operator_id=fx.operator_ids["admin"],
                actor_role="admin", organization_id=fx.org_id,
                reason="Relationship update during management state", trigger_source="manual_reassignment",
            )
            row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2)
            assert row["opportunity_reassignment_required"] == 1
            assert row["opportunity_owner_operator_id"] is None
            # Offer dispatch blocked for employee even with flags; manager scoped anchor allowed?
            await conn.execute(
                "UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_b
            )
            offer_svc = OfferService(conn)
            lead_row = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2))
            with pytest.raises(OfferError) as oe:
                await offer_svc._authorize_offer_dispatch(
                    operator_ref=rep_b, organization_id=fx.org_id,
                    action="official", lead=lead_row, dialer_source="prospects",
                )
            assert oe.value.status_code == 403
            # Manager filter discovers it; manager assign clears state.
            leads, total = await LeadService(conn).get_leads(
                organization_id=fx.org_id,
                opportunity_owner_operator_id="__needs_reassignment__",
                needs_reassignment_scope_ids=[mgr, rep_a, rep_b],
            )
            assert any(l["id"] == lead2 for l in leads)
            await svc.manager_assign_opportunity(
                lead2,
                OpportunityManagerAssignRequest(to_operator_id=rep_b, reason="Resolve management state"),
                fx.user("mgr"),
            )
            row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead2)
            assert row["opportunity_reassignment_required"] == 0
            assert row["opportunity_owner_operator_id"] == rep_b
        finally:
            await conn.execute("UPDATE organizations SET default_allocation_cap=100 WHERE id=$1", fx.org_id)
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_offer_authorization_domain_agent_owner_missing_lead_and_management():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            admin = fx.operator_ids["admin"]
            svc = OfferService(conn)
            await conn.execute(
                "UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_b
            )
            # Domain flag enforcement.
            await conn.execute(
                "UPDATE operators SET prospect_dialer_access=0, agent_dialer_access=0 WHERE id=$1", rep_b
            )
            lead = await _make_lead(conn, fx, "dom", assigned=rep_b,
                                    opportunity_owner=rep_b, stage="Ingested")
            lead_row = dict(await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead))
            with pytest.raises(OfferError) as e:
                await svc._authorize_offer_dispatch(
                    operator_ref=rep_b, organization_id=fx.org_id, action="official",
                    lead=lead_row, dialer_source="prospects",
                )
            assert e.value.status_code == 403
            await conn.execute(
                "UPDATE operators SET prospect_dialer_access=1 WHERE id=$1", rep_b
            )

            # Agent-only property creation requires agent owner context.
            agent = await fx.add_agent("agentown", owner=rep_a)
            with pytest.raises(OfferError) as oe:
                await svc.resolve_lead_and_parties(
                    agent, "agents", "buyer@example.com", organization_id=fx.org_id,
                    property_address="1 New Property Rd",
                    operator_ref=rep_b, offer_action="official",
                )
            assert oe.value.status_code == 403
            assert await conn.fetchval("SELECT COUNT(*) FROM leads WHERE agent_id=$1", agent) == 0
            # Owner with permission can create the property (authorized before mutation).
            await conn.execute(
                "UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_a
            )
            lead_id, lead_data, _ = await svc.resolve_lead_and_parties(
                agent, "agents", "buyer@example.com", organization_id=fx.org_id,
                property_address="1 New Property Rd",
                operator_ref=rep_a, offer_action="official",
            )
            assert lead_id and lead_data["address"] == "1 New Property Rd"

            # Missing/deleted linked lead at final revalidation fails closed (not unowned).
            with pytest.raises(OfferError) as missing:
                await svc._authorize_dispatch_now(
                    operator_ref=rep_b, organization_id=fx.org_id,
                    action="official", lead_id="no-such-lead",
                    dialer_source="prospects",
                )
            assert missing.value.status_code == 403

            # Exact property identity: explicit lead + contradicting address rejected
            # in both dispatch and preview resolution before mutation.
            lead2 = await _make_lead(conn, fx, "addr", assigned=rep_b,
                                     opportunity_owner=rep_b, stage="Ingested")
            await conn.execute("UPDATE leads SET address='100 Correct St' WHERE id=$1", lead2)
            before_email = await conn.fetchval("SELECT owner_email FROM leads WHERE id=$1", lead2)
            with pytest.raises(OfferError) as mismatch:
                await svc.resolve_lead_and_parties(
                    lead2, "prospects", "mut@example.com", organization_id=fx.org_id,
                    property_address="999 Wrong St",
                    operator_ref=rep_b, offer_action="official",
                )
            assert mismatch.value.status_code == 409
            assert await conn.fetchval("SELECT owner_email FROM leads WHERE id=$1", lead2) == before_email
            with pytest.raises(OfferError) as pmismatch:
                await svc.resolve_preview_context(
                    lead2, "prospects", "mut@example.com", organization_id=fx.org_id,
                    property_address="999 Wrong St",
                )
            assert pmismatch.value.status_code == 409
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_repeat_handoff_analytics_retarget_vs_new_attempt_and_events():
    from test_phase4_analytics_deals_db import _period_args, _setup_roles

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(datetime.now(UTC) - timedelta(days=3))
            setter_id, full_id, *_ = await _setup_roles(conn, fx, started)
            mgr = fx.operator_ids["mgr"]
            svc = HandoffService(conn)
            lead = await _make_lead(conn, fx, "repeat", assigned=setter_id,
                                    opportunity_owner=setter_id, stage="Ingested")
            # Attempt 1: setter -> full-cycle, accepted then returned.
            c1 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead, to_operator_id=full_id, transfer_relationship=True),
                fx.user("rep-a"),
            )
            h1 = c1["handoff"]["id"]
            await svc.accept_handoff(h1, fx.user("rep-b"))
            await svc.return_handoff(h1, "Returned for follow-up", fx.user("rep-b"))
            # Attempt 2 (new ordinary attempt after returned):
            c2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead, to_operator_id=full_id, transfer_relationship=True),
                fx.user("rep-a"),
            )
            h2 = c2["handoff"]["id"]
            assert c2["handoff"]["previous_handoff_id"] == h1
            assert c2["handoff"].get("retargeted_from_handoff_id") is None
            # Administrative retarget of attempt 2 (manager) must not create a new origination.
            await svc.reassign_handoff(h2, mgr, "Manager retarget", fx.user("mgr"))
            child = await conn.fetchrow(
                "SELECT * FROM opportunity_handoffs WHERE retargeted_from_handoff_id=$1", h2
            )
            assert child is not None

            perf = PerformanceAnalyticsService(conn)
            args = _period_args()
            setter = await perf.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            counts = setter["my_scorecard"]["raw_counts"]
            assert counts["handoffs_originated"] == 2  # both ordinary attempts, retarget excluded
            assert counts["handoffs_accepted_outcome"] == 1
            assert counts["handoffs_returned"] == 1
            drill = await perf.drilldown(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, metric="handoffs_originated", **args,
            )
            assert drill["total"] == 2
            # Drilldown references actual created handoff event IDs.
            ev_ids = {
                r["id"]
                for r in await conn.fetch(
                    "SELECT id FROM opportunity_handoff_events WHERE handoff_id = ANY($1::TEXT[]) AND event_type='created'",
                    [h1, h2],
                )
            }
            assert {item["source_id"] for item in drill["items"]} <= ev_ids
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
