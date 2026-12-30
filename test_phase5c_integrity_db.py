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

def test_concurrent_inventory_allocation_and_handoff_share_canonical_lock_cap():
    from core.allocation_lock import acquire_allocation_rep_lock
    from inventory.eligibility import worked_sql

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            svc = HandoffService(conn)
            await conn.execute("UPDATE organizations SET default_allocation_cap=1 WHERE id=$1", fx.org_id)
            # Receiving rep has exactly one remaining unworked allocation slot.
            handoff_lead = await _make_lead(conn, fx, "raceh", assigned=rep_a,
                                            opportunity_owner=rep_a, stage="Ingested")
            create_res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=handoff_lead, to_operator_id=rep_b),
                fx.user("rep-a"),
            )
            hid = create_res["handoff"]["id"]
            cold = await _make_lead(conn, fx, "racec", stage="Prospect")

            conn_inv = await _connect()
            conn_h = await _connect()
            try:
                async def inventory_allocate():
                    async with conn_inv.transaction():
                        await acquire_allocation_rep_lock(conn_inv, fx.org_id, rep_b)
                        count = await conn_inv.fetchval(
                            """
                            SELECT COUNT(*) FROM work_allocations wa
                            JOIN leads c ON c.id = wa.entity_id
                            WHERE wa.entity_type='lead' AND wa.allocated_to_operator_id=$2
                              AND wa.state='active' AND c.deleted_at IS NULL
                              AND c.organization_id=$1
                              AND NOT """ + worked_sql("lead", "c"),
                            fx.org_id, rep_b,
                        )
                        assert count == 0
                        await asyncio.sleep(0.35)  # hold lock so handoff contends
                        await conn_inv.execute(
                            "UPDATE leads SET assigned_representative_id=$1, opportunity_owner_operator_id=$1 WHERE id=$2",
                            rep_b, cold,
                        )
                        await conn_inv.execute(
                            """
                            INSERT INTO work_allocations (
                                id, organization_id, entity_type, entity_id, campaign_list_id,
                                allocated_to_operator_id, allocated_by_operator_id, method, state, allocated_at
                            ) VALUES ($1,$2,'lead',$3,NULL,$4,$5,'manager','active',$6)
                            """,
                            str(uuid.uuid4()), fx.org_id, cold, rep_b,
                            fx.operator_ids["mgr"], _iso(datetime.now(UTC)),
                        )
                    return "allocated"

                async def handoff_accept():
                    await asyncio.sleep(0.08)
                    try:
                        await HandoffService(conn_h).accept_handoff(hid, fx.user("rep-b"))
                        return "accepted"
                    except HandoffConflict:
                        return "cap_blocked"

                inv_result, handoff_result = await asyncio.gather(inventory_allocate(), handoff_accept())
                assert inv_result == "allocated"
                assert handoff_result == "cap_blocked"
                # Cap never exceeded across independent connections.
                active_unworked = await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM work_allocations wa
                    JOIN leads c ON c.id = wa.entity_id
                    WHERE wa.entity_type='lead' AND wa.allocated_to_operator_id=$2
                      AND wa.state='active' AND c.deleted_at IS NULL
                      AND c.organization_id=$1
                      AND NOT """ + worked_sql("lead", "c"),
                    fx.org_id, rep_b,
                )
                assert active_unworked == 1
                hrow = await conn.fetchrow("SELECT status FROM opportunity_handoffs WHERE id=$1", hid)
                assert hrow["status"] == "pending"
                lead_row = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", handoff_lead)
                assert lead_row["opportunity_owner_operator_id"] == rep_a
            finally:
                await conn_inv.close()
                await conn_h.close()
        finally:
            await conn.execute("UPDATE organizations SET default_allocation_cap=100 WHERE id=$1", fx.org_id)
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_postgres_dispatch_reconciliation_under_authorization_changes_and_concurrency():
    from documenso.schemas import DraftOfferRequest, SendOfferRequest
    from documenso.service import OfferError, OfferService

    class FakeGen:
        def generate_cash_loi(self, **kwargs):
            return "<html><body>contract</body></html>"

        def generate_pdf_bytes(self, html):
            return b"%PDF-1.4 mocked"

        def validate_template_source(self, source):
            return None

        def extract_placeholder_positions(self, pdf):
            return []

    class FakeDocumenso:
        def __init__(self, on_send=None, delay=0.0):
            self.calls = []
            self.on_send = on_send
            self.delay = delay

        async def send_contract_for_signature(self, **kwargs):
            self.calls.append(kwargs)
            if self.delay:
                await asyncio.sleep(self.delay)
            if self.on_send:
                await self.on_send()
            return {"document_id": f"env-{len(self.calls)}", "status": "pending", "mock": True}

    class FakeResend:
        def __init__(self, on_send=None, delay=0.0):
            self.calls = []
            self.on_send = on_send
            self.delay = delay

        async def send_draft_pdf(self, **kwargs):
            self.calls.append(kwargs)
            if self.delay:
                await asyncio.sleep(self.delay)
            if self.on_send:
                await self.on_send()
            return {"id": f"msg-{len(self.calls)}", "status": "SENT", "mock": True}

    async def cleanup_docs(conn, org):
        await conn.execute(
            "DELETE FROM document_events WHERE document_id IN (SELECT id FROM documents WHERE organization_id=$1)",
            org,
        )
        await conn.execute("DELETE FROM documents WHERE organization_id=$1", org)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        mut_conn = await _connect()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            admin = fx.operator_ids["admin"]
            await conn.execute(
                "UPDATE operators SET can_send_draft_offers=1, can_send_official_offers=1, prospect_dialer_access=1 WHERE id=$1",
                rep_a,
            )

            # 1. Authorization change BEFORE provider dispatch: zero sends, no lead mutation.
            lead_pre = await _make_lead(conn, fx, "pre", assigned=rep_a,
                                        opportunity_owner=rep_a, stage="Ingested")
            await conn.execute("UPDATE leads SET address='100 Correct St', owner_name='John Smith', owner_email='seller@example.com' WHERE id=$1", lead_pre)

            class PreChangeService(OfferService):
                async def _render_offer_pdf(self, **kwargs):
                    await mut_conn.execute("UPDATE operators SET can_send_official_offers=0 WHERE id=$1", rep_a)
                    return b"%PDF-1.4"

            dm_pre = FakeDocumenso()
            svc_pre = PreChangeService(conn, documenso_svc=dm_pre, generator=FakeGen())
            req_pre = SendOfferRequest(
                prospect_or_lead_id=lead_pre, dialer_source="prospects",
                purchase_price=150000.0, seller_name="John Smith", seller_email="seller@example.com",
            )
            with pytest.raises(OfferError) as pre_exc:
                await svc_pre.send_offer(req_pre, organization_id=fx.org_id, operator_id=rep_a)
            assert pre_exc.value.status_code == 403
            assert len(dm_pre.calls) == 0
            assert await conn.fetchval("SELECT kanban_stage FROM leads WHERE id=$1", lead_pre) == "Ingested"
            doc_pre = await conn.fetchrow("SELECT status FROM documents WHERE lead_id=$1 ORDER BY created_at DESC LIMIT 1", lead_pre)
            assert doc_pre["status"] == "dispatch_failed"
            await conn.execute("UPDATE operators SET can_send_official_offers=1 WHERE id=$1", rep_a)

            # 2. Official dispatch succeeds while permission/ownership change during provider.
            lead_off = await _make_lead(conn, fx, "off", assigned=rep_a,
                                        opportunity_owner=rep_a, stage="Ingested")
            await conn.execute("UPDATE leads SET address='200 Official St', owner_name='John Smith', owner_email='seller@example.com' WHERE id=$1", lead_off)
            async def mutate_during_official():
                await mut_conn.execute("UPDATE operators SET can_send_official_offers=0 WHERE id=$1", rep_a)
                await mut_conn.execute("UPDATE leads SET opportunity_owner_operator_id=$1, assigned_representative_id=$1 WHERE id=$2", rep_b, lead_off)
            dm = FakeDocumenso(on_send=mutate_during_official)
            svc = OfferService(conn, documenso_svc=dm, generator=FakeGen())
            req_off = SendOfferRequest(
                prospect_or_lead_id=lead_off, dialer_source="prospects",
                purchase_price=150000.0, seller_name="John Smith", seller_email="seller@example.com",
            )
            res = await svc.send_offer(req_off, organization_id=fx.org_id, operator_id=rep_a)
            assert res["status"] == "success" and len(dm.calls) == 1
            assert res.get("lead_progressed") is False
            doc_off = await conn.fetchrow("SELECT * FROM documents WHERE lead_id=$1 ORDER BY created_at DESC LIMIT 1", lead_off)
            assert doc_off["status"] == "sent"
            assert doc_off["documenso_document_id"] == "env-1"
            ev_off = await conn.fetchrow(
                "SELECT * FROM document_events WHERE document_id=$1 AND event_type='sent'", doc_off["id"]
            )
            assert ev_off["actor"] == rep_a and "env-1" in (ev_off.get("meta_json") or "")
            assert await conn.fetchval("SELECT kanban_stage FROM leads WHERE id=$1", lead_off) == "Ingested"
            assert await conn.fetchval("SELECT opportunity_owner_operator_id FROM leads WHERE id=$1", lead_off) == rep_b
            # Retry after successful dispatch: no additional provider sends (authorization now blocks).
            with pytest.raises(OfferError):
                await OfferService(conn, documenso_svc=dm, generator=FakeGen()).send_offer(
                    req_off, organization_id=fx.org_id, operator_id=rep_a
                )
            assert len(dm.calls) == 1

            # 3. Draft dispatch succeeds while permission changes during provider.
            await conn.execute("UPDATE operators SET can_send_draft_offers=1 WHERE id=$1", rep_a)
            lead_dr = await _make_lead(conn, fx, "dr", assigned=rep_a,
                                       opportunity_owner=rep_a, stage="Ingested")
            await conn.execute("UPDATE leads SET address='300 Draft St', owner_name='John Smith', owner_email='seller@example.com' WHERE id=$1", lead_dr)
            async def mutate_during_draft():
                await mut_conn.execute("UPDATE operators SET can_send_draft_offers=0 WHERE id=$1", rep_a)
            rs = FakeResend(on_send=mutate_during_draft)
            svc_dr = OfferService(conn, generator=FakeGen())
            svc_dr.resend_svc = rs
            req_dr = DraftOfferRequest(
                prospect_or_lead_id=lead_dr, dialer_source="prospects",
                purchase_price=150000.0, seller_name="John Smith", seller_email="seller@example.com",
            )
            res_dr = await svc_dr.send_draft_offer(
                req_dr, organization_id=fx.org_id, operator_id=rep_a,
                operator_username=f"rep-a-{fx.tag}",
            )
            assert res_dr["status"] == "success" and len(rs.calls) == 1
            assert res_dr.get("lead_progressed") is False
            doc_dr = await conn.fetchrow("SELECT * FROM documents WHERE lead_id=$1 ORDER BY created_at DESC LIMIT 1", lead_dr)
            assert doc_dr["status"] == "draft_sent"
            ev_dr = await conn.fetchrow(
                "SELECT * FROM document_events WHERE document_id=$1 AND event_type='draft_sent'", doc_dr["id"]
            )
            assert ev_dr["actor"] == rep_a and "msg-1" in (ev_dr.get("meta_json") or "")
            assert await conn.fetchval("SELECT kanban_stage FROM leads WHERE id=$1", lead_dr) == "Ingested"
            with pytest.raises(OfferError):
                await OfferService(conn, generator=FakeGen()).send_draft_offer(
                    req_dr, organization_id=fx.org_id, operator_id=rep_a,
                    operator_username=f"rep-a-{fx.tag}",
                )
            assert len(rs.calls) == 1

            # 4. Normal successful dispatch + retry: zero additional sends.
            lead_retry = await _make_lead(conn, fx, "retry", assigned=admin,
                                          opportunity_owner=admin, stage="Ingested")
            await conn.execute("UPDATE leads SET address='400 Retry St', owner_name='John Smith', owner_email='seller@example.com' WHERE id=$1", lead_retry)
            dm_retry = FakeDocumenso()
            svc_retry = OfferService(conn, documenso_svc=dm_retry, generator=FakeGen())
            req_retry = SendOfferRequest(
                prospect_or_lead_id=lead_retry, dialer_source="prospects",
                purchase_price=150000.0, seller_name="John Smith", seller_email="seller@example.com",
            )
            first = await svc_retry.send_offer(req_retry, organization_id=fx.org_id, operator_id=admin)
            second = await svc_retry.send_offer(req_retry, organization_id=fx.org_id, operator_id=admin)
            assert first["status"] == "success" and second["status"] == "success"
            assert len(dm_retry.calls) == 1

            # 5. Concurrent identical dispatch requests: exactly one external send.
            lead_conc = await _make_lead(conn, fx, "conc", assigned=admin,
                                         opportunity_owner=admin, stage="Ingested")
            await conn.execute("UPDATE leads SET address='500 Concurrent St', owner_name='John Smith', owner_email='seller@example.com' WHERE id=$1", lead_conc)
            conn2 = await _connect()
            try:
                shared_dm = FakeDocumenso(delay=0.35)
                svc_a = OfferService(conn, documenso_svc=shared_dm, generator=FakeGen())
                svc_b = OfferService(conn2, documenso_svc=shared_dm, generator=FakeGen())
                req_c = SendOfferRequest(
                    prospect_or_lead_id=lead_conc, dialer_source="prospects",
                    purchase_price=150000.0, seller_name="John Smith", seller_email="seller@example.com",
                )
                results = await asyncio.gather(
                    svc_a.send_offer(req_c, organization_id=fx.org_id, operator_id=admin),
                    svc_b.send_offer(req_c, organization_id=fx.org_id, operator_id=admin),
                    return_exceptions=True,
                )
                successes = [r for r in results if isinstance(r, dict)]
                conflicts = [r for r in results if isinstance(r, OfferError) and r.status_code == 409]
                assert len(successes) == 1 and len(conflicts) == 1
                assert len(shared_dm.calls) == 1
                doc_c = await conn.fetchrow("SELECT * FROM documents WHERE lead_id=$1 ORDER BY created_at DESC LIMIT 1", lead_conc)
                assert doc_c["status"] == "sent"
            finally:
                await conn2.close()
        finally:
            await cleanup_docs(conn, fx.org_id)
            await mut_conn.close()
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
