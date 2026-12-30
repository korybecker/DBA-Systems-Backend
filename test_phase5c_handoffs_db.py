"""
backend/test_phase5c_handoffs_db.py

Focused PostgreSQL regression coverage for Phase 5C acquisition handoffs:
- Direct-to-Agent opportunity responsibility while preserving agent ownership
- Multiple opportunities for one agent assigned to different representatives
- Direct-to-Seller handoff transferring opportunity + relationship ownership
- Self-originated opportunities and bulk import remaining unassigned
- Appointment linkage, pending accountability, commitments and acceptance
- Decline/withdraw leave real appointments intact
- Return preserves business history; stale/concurrent/unauthorized transitions
- Manager/team scope and direct managerial assignment
- Timeline, deal authorization, performance attribution/deduplication
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app_calendar.service import CalendarService
from commitments.service import collect_operator_commitments
from core.ownership import apply_ownership_change
from deals.service import DealForbiddenError, DealService
from handoffs.router import router as handoffs_router
from handoffs.schemas import HandoffCreateRequest, OpportunityManagerAssignRequest
from handoffs.service import (
    HandoffConflict,
    HandoffForbidden,
    HandoffService,
    HandoffValidation,
)
from test_phase2_communication_db import Fixture, _connect
from timeline.service import ContactTimelineService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


async def _cleanup(conn, fx: Fixture):
    orgs = [fx.org_id, fx.org2_id]
    for stmt in (
        "DELETE FROM opportunity_handoff_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM opportunity_handoffs WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM lead_opportunity_responsibility_history WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM work_allocations WHERE organization_id = ANY($1::TEXT[])",
    ):
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass


async def _insert_event(conn, fx: Fixture, *, lead_id: str, event_time: str,
                        status: str = "Pending", assigned: str | None = None,
                        booked_by: str | None = None, booked_at: str | None = None,
                        completed_at: str | None = None, creator_username: str | None = None) -> str:
    eid = f"ev-{fx.tag}-{uuid.uuid4().hex[:8]}"
    now = booked_at or _iso(datetime.now(UTC))
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose,
            booked_by_operator_id, booked_at, completed_at
        ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,'appointment',$9,$10,$11)
        """,
        eid, lead_id, event_time, status, now,
        creator_username or f"rep-a-{fx.tag}", fx.org_id, assigned,
        booked_by, now, completed_at,
    )
    return eid


async def _set_lead(conn, lead_id: str, **fields):
    if not fields:
        return
    cols = list(fields.keys())
    vals = list(fields.values())
    sets = ", ".join(f"{c} = ${i + 2}" for i, c in enumerate(cols))
    await conn.execute(f"UPDATE leads SET {sets} WHERE id = $1", lead_id, *vals)


async def _make_lead(conn, fx: Fixture, suffix: str, *, assigned=None, agent_id=None,
                     opportunity_owner=None, stage="Prospect") -> str:
    lead_id = await fx.add_lead(suffix, owner=None, agent_id=agent_id)
    await conn.execute(
        "UPDATE leads SET assigned_representative_id=$1, opportunity_owner_operator_id=$2, kanban_stage=$3 WHERE id=$4",
        assigned, opportunity_owner, stage, lead_id,
    )
    return lead_id


async def _insert_handoff(
    conn, fx: Fixture, *, lead_id: str, from_id: str, to_id: str,
    appointment_id: str | None = None, status: str = "pending",
    transfer_relationship: bool = False, expected_opp_owner: str | None = None,
    expected_rel_owner: str | None = None, expected_appt_assignee: str | None = None,
    request_note: str | None = None, created_at: str | None = None,
    accepted_at: str | None = None,
) -> str:
    hid = f"ho-{fx.tag}-{uuid.uuid4().hex[:8]}"
    now = created_at or _iso(datetime.now(UTC))
    await conn.execute(
        """
        INSERT INTO opportunity_handoffs (
            id, organization_id, lead_id, status, from_operator_id, to_operator_id,
            appointment_id, transfer_relationship,
            expected_opportunity_owner_operator_id,
            expected_relationship_owner_operator_id,
            expected_appointment_assignee_operator_id,
            request_note, created_by_operator_id, created_at, updated_at,
            accepted_at, closed_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$5,$13,$13,$14,$15)
        """,
        hid, fx.org_id, lead_id, status, from_id, to_id,
        appointment_id, 1 if transfer_relationship else 0,
        expected_opp_owner, expected_rel_owner, expected_appt_assignee,
        request_note, now, accepted_at, accepted_at if status != "pending" else None,
    )
    return hid


def test_agent_handoffs_preserve_agent_ownership_and_self_origination():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            svc = HandoffService(conn)
            agent_id = await fx.add_agent("agent1", owner=rep_a)
            l1 = await _make_lead(conn, fx, "l1", agent_id=agent_id, stage="Agent Listing")
            l2 = await _make_lead(conn, fx, "l2", agent_id=agent_id, stage="Agent Listing")

            # Direct-to-Agent: rep-a owns the agent relationship, handoff
            # transfers only property opportunity responsibility.
            res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=l1, to_operator_id=rep_b, request_note="Qualified listing"),
                fx.user("rep-a"),
            )
            hid = res["handoff"]["id"]
            assert res["handoff"]["transfer_relationship"] is False
            await svc.accept_handoff(hid, fx.user("rep-b"))
            lead1 = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", l1)
            agent = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent_id)
            assert lead1["opportunity_owner_operator_id"] == rep_b
            assert lead1["assigned_representative_id"] is None
            assert agent["owner_operator_id"] == rep_a

            # A second property opportunity for the SAME agent can be assigned to a different rep.
            res2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=l2, to_operator_id=mgr, request_note="Manager taking listing"),
                fx.user("rep-a"),
            )
            await svc.accept_handoff(res2["handoff"]["id"], fx.user("mgr"))
            lead2 = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", l2)
            assert lead2["opportunity_owner_operator_id"] == mgr
            assert lead1["opportunity_owner_operator_id"] == rep_b
            agent = await conn.fetchrow("SELECT * FROM agents WHERE id=$1", agent_id)
            assert agent["owner_operator_id"] == rep_a

            # Relocation/relationship reassignment does not move associated opportunities.
            await apply_ownership_change(
                conn, entity_type="agent", entity_id=agent_id, organization_id=fx.org_id,
                current_owner_operator_id=rep_a, new_owner_operator_id=rep_b,
                actor_operator_id=fx.operator_ids["admin"], actor_role="admin",
                scoped_operator_ids=None, trigger_source="manual",
                reason="Agent relationship moved",
            )
            assert (await conn.fetchval("SELECT opportunity_owner_operator_id FROM leads WHERE id=$1", l1)) == rep_b
            assert (await conn.fetchval("SELECT opportunity_owner_operator_id FROM leads WHERE id=$1", l2)) == mgr

            # Self-originated full-cycle opportunity requires no artificial handoff/appointment.
            l3 = await _make_lead(conn, fx, "l3", stage="Ingested")
            self_res = await svc.self_assign_opportunity(l3, "My own acquisition lead", fx.user("rep-b"))
            assert self_res["opportunity_owner_operator_id"] == rep_b
            lead3 = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", l3)
            assert lead3["opportunity_owner_operator_id"] == rep_b
            # Direct-to-seller self-assignment functionally aligns outreach owner.
            assert lead3["assigned_representative_id"] == rep_b
            assert await conn.fetchval("SELECT COUNT(*) FROM opportunity_handoffs WHERE lead_id=$1", l3) == 0

            # Bulk-imported/shared inventory remains unowned until deliberately allocated/self-assigned.
            l4 = await _make_lead(conn, fx, "l4", stage="Prospect")
            lead4 = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", l4)
            assert lead4["opportunity_owner_operator_id"] is None
            assert lead4["assigned_representative_id"] is None
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_seller_handoff_appointments_pending_accountability_and_decline_withdraw():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            svc = HandoffService(conn)
            lead_id = await _make_lead(conn, fx, "seller", assigned=rep_a, opportunity_owner=rep_a, stage="Ingested")
            t = datetime.now(UTC) + timedelta(days=1)
            ev = await _insert_event(conn, fx, lead_id=lead_id, event_time=_iso(t),
                                     assigned=rep_a, booked_by=rep_a)

            created = await svc.create_handoff(
                HandoffCreateRequest(
                    lead_id=lead_id, to_operator_id=rep_b, appointment_id=ev,
                    request_note="Ready for underwriting appointment",
                ),
                fx.user("rep-a"),
            )
            hid = created["handoff"]["id"]
            assert created["handoff"]["transfer_relationship"] is True
            assert created["handoff"]["status"] == "pending"
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_a
            appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", ev)
            assert appt["assigned_operator_id"] == rep_a
            assert appt["booked_by_operator_id"] == rep_a

            # Pending handoff is an actionable item for the recipient, but the
            # appointment commitment remains with the current responsible sender
            # and is not double-counted.
            raw_b = await collect_operator_commitments(conn, entity="lead", organization_id=fx.org_id, operator_id=rep_b)
            raw_a = await collect_operator_commitments(conn, entity="lead", organization_id=fx.org_id, operator_id=rep_a)
            assert any(c["commitment_id"] == f"handoff:{hid}" for c in raw_b)
            assert not any(c["commitment_id"] == f"event:{ev}" for c in raw_b)
            assert any(c["commitment_id"] == f"event:{ev}" for c in raw_a)
            assert not any(c["commitment_id"] == f"handoff:{hid}" for c in raw_a)

            # Recipient calendar sees proposed incoming appointment without overwriting assignment.
            cal = await CalendarService(conn).get_month(
                t.year, t.month, organization_id=fx.org_id,
                viewer_operator_id=rep_b, viewer_username=f"rep-b-{fx.tag}",
            )
            day_items = cal["days"].get(t.date().isoformat(), [])
            ev_item = next(i for i in day_items if i["id"] == ev)
            assert ev_item["incoming_pending_handoff"] is True
            assert ev_item["assigned_operator_id"] == rep_a

            # Decline: no transfer, appointment remains actionable and uncancelled.
            await svc.decline_handoff(hid, "I am at capacity this week", fx.user("rep-b"))
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_a
            appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", ev)
            assert appt["status"] == "Pending" and appt["assigned_operator_id"] == rep_a

            # Second handoff withdrawn by sender — again real appointment stays intact.
            created2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b, appointment_id=ev),
                fx.user("rep-a"),
            )
            hid2 = created2["handoff"]["id"]
            await svc.withdraw_handoff(hid2, "Seller asked to reschedule first", fx.user("rep-a"))
            appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", ev)
            assert appt["status"] == "Pending" and appt["assigned_operator_id"] == rep_a

            # Third handoff includes a newly booked appointment (atomic creation).
            created3 = await svc.create_handoff(
                HandoffCreateRequest(
                    lead_id=lead_id, to_operator_id=rep_b,
                    appointment_event_time=_iso(t + timedelta(hours=2)),
                    appointment_notes="Underwriting walkthrough with seller",
                    request_note="Handing off qualified direct seller",
                ),
                fx.user("rep-a"),
            )
            hid3 = created3["handoff"]["id"]
            new_appt_id = created3["handoff"]["appointment_id"]
            assert new_appt_id
            new_appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", new_appt_id)
            assert new_appt["assigned_operator_id"] == rep_a
            assert new_appt["booked_by_operator_id"] == rep_a
            assert new_appt["lead_id"] == lead_id

            # Acceptance transfers both opportunity and seller relationship ownership,
            # transfers the unresolved appointment, preserves booking attribution,
            # and keeps prior appointment assignment/history intact.
            await svc.accept_handoff(hid3, fx.user("rep-b"))
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_b
            assert lead["assigned_representative_id"] == rep_b
            new_appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", new_appt_id)
            assert new_appt["assigned_operator_id"] == rep_b
            assert new_appt["booked_by_operator_id"] == rep_a
            hist = await conn.fetch(
                "SELECT * FROM event_assignment_history WHERE event_id=$1 ORDER BY assigned_at ASC", new_appt_id
            )
            assert any(h["previous_assignee_operator_id"] == rep_a and h["new_assignee_operator_id"] == rep_b for h in hist)
            # Old declined/withdrawn appointment remains with sender.
            old_appt = await conn.fetchrow("SELECT * FROM events WHERE id=$1", ev)
            assert old_appt["assigned_operator_id"] == rep_a
            raw_b = await collect_operator_commitments(conn, entity="lead", organization_id=fx.org_id, operator_id=rep_b)
            assert any(c["commitment_id"] == f"event:{new_appt_id}" for c in raw_b)
            assert not any(c["commitment_id"] == f"handoff:{hid3}" for c in raw_b)
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_return_preserves_progress_stale_concurrent_and_authorization():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            admin = fx.operator_ids["admin"]
            svc = HandoffService(conn)
            lead_id = await _make_lead(conn, fx, "return", assigned=rep_a, opportunity_owner=rep_a, stage="Offer Submitted")
            await _set_lead(conn, lead_id, offer_price=15000000, offer_submitted_at=_iso(datetime.now(UTC) - timedelta(hours=1)))

            res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b, request_note="Handoff"),
                fx.user("rep-a"),
            )
            hid = res["handoff"]["id"]
            # Unauthorized actions fail server-side.
            with pytest.raises(HandoffForbidden):
                await svc.withdraw_handoff(hid, "Not mine", fx.user("rep-b"))
            with pytest.raises(HandoffForbidden):
                await svc.accept_handoff(hid, fx.user("rep-a"))
            with pytest.raises(HandoffValidation):
                await svc.create_handoff(
                    HandoffCreateRequest(lead_id=lead_id, to_operator_id=fx.operator_ids["other"]),
                    fx.user("rep-a"),
                )

            await svc.accept_handoff(hid, fx.user("rep-b"))
            # Return changes responsibility only; business progress preserved.
            await svc.return_handoff(hid, "Need the original rep to finish negotiation", fx.user("rep-b"))
            lead = await conn.fetchrow("SELECT * FROM leads WHERE id=$1", lead_id)
            assert lead["opportunity_owner_operator_id"] == rep_a
            assert lead["assigned_representative_id"] == rep_a
            assert lead["kanban_stage"] == "Offer Submitted"
            assert lead["offer_submitted_at"] is not None
            assert lead["offer_price"] == 15000000

            # Stale responsibility after handoff creation blocks acceptance.
            res2 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b), fx.user("rep-a")
            )
            hid2 = res2["handoff"]["id"]
            await _set_lead(conn, lead_id, opportunity_owner_operator_id=mgr)
            with pytest.raises(HandoffConflict):
                await svc.accept_handoff(hid2, fx.user("rep-b"))
            # Withdraw pending stale handoff by sender to clean up.
            await svc.withdraw_handoff(hid2, "Ownership changed", fx.user("rep-a"))

            # Contract/deal progression requires managerial intervention, not return.
            await _set_lead(conn, lead_id, opportunity_owner_operator_id=rep_a,
                            assigned_representative_id=rep_a, kanban_stage="Under Contract",
                            contract_signed_at=_iso(datetime.now(UTC)))
            res3 = None
            # Existing accepted handoff that later reached contract stage cannot be returned by employee.
            await _set_lead(conn, lead_id, opportunity_owner_operator_id=mgr, kanban_stage="Ingested", contract_signed_at=None)
            res4 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b), fx.user("mgr")
            )
            hid4 = res4["handoff"]["id"]
            await svc.accept_handoff(hid4, fx.user("rep-b"))
            await _set_lead(conn, lead_id, kanban_stage="Under Contract",
                            contract_signed_at=_iso(datetime.now(UTC)))
            with pytest.raises(HandoffConflict):
                await svc.return_handoff(hid4, "Trying to roll back", fx.user("rep-b"))

            # Manager direct assignment is recorded as managerial, not fabricated acceptance.
            with pytest.raises(HandoffForbidden):
                await svc.manager_assign_opportunity(
                    lead_id,
                    OpportunityManagerAssignRequest(to_operator_id=rep_a, reason="Reassign"),
                    fx.user("rep-b"),
                )
            with pytest.raises(HandoffForbidden):
                await svc.manager_assign_opportunity(
                    lead_id,
                    OpportunityManagerAssignRequest(to_operator_id=admin, reason="Outside team"),
                    fx.user("mgr"),
                )
            assigned = await svc.manager_assign_opportunity(
                lead_id,
                OpportunityManagerAssignRequest(to_operator_id=rep_a, reason="Manager reassignment for closing"),
                fx.user("mgr"),
            )
            assert assigned["opportunity_owner_operator_id"] == rep_a
            assert assigned["manager_assignment"] is True
            hist_row = await conn.fetchrow(
                "SELECT * FROM lead_opportunity_responsibility_history WHERE lead_id=$1 ORDER BY created_at DESC LIMIT 1",
                lead_id,
            )
            assert hist_row["change_source"] == "manager_reassignment"
            assert hist_row["changed_by_operator_id"] == mgr
            # The accepted handoff is marked reassigned by management, with no fabricated acceptance event.
            hrow = await conn.fetchrow("SELECT * FROM opportunity_handoffs WHERE id=$1", hid4)
            assert hrow["status"] == "reassigned" and hrow["manager_assignment"] == 1
            ev_rows = await conn.fetch(
                "SELECT event_type FROM opportunity_handoff_events WHERE handoff_id=$1 ORDER BY created_at ASC", hid4
            )
            assert sum(1 for r in ev_rows if r["event_type"] == "accepted") == 1

            # Inactive recipient and concurrent acceptance.
            l2 = await _make_lead(conn, fx, "conc", assigned=rep_a, opportunity_owner=rep_a)
            res5 = await svc.create_handoff(
                HandoffCreateRequest(lead_id=l2, to_operator_id=rep_b), fx.user("rep-a")
            )
            hid5 = res5["handoff"]["id"]
            await conn.execute("UPDATE operators SET is_active=0 WHERE id=$1", rep_b)
            with pytest.raises(HandoffForbidden):
                await svc.accept_handoff(hid5, fx.user("rep-b"))
            await conn.execute("UPDATE operators SET is_active=1 WHERE id=$1", rep_b)

            conn2 = await _connect()
            conn3 = await _connect()
            try:
                results = await asyncio.gather(
                    HandoffService(conn2).accept_handoff(hid5, fx.user("rep-b")),
                    HandoffService(conn3).accept_handoff(hid5, fx.user("rep-b")),
                    return_exceptions=True,
                )
            finally:
                await conn2.close()
                await conn3.close()
            successes = [r for r in results if isinstance(r, dict)]
            conflicts = [r for r in results if isinstance(r, HandoffConflict)]
            assert len(successes) == 1 and len(conflicts) == 1
            status = await conn.fetchval("SELECT status FROM opportunity_handoffs WHERE id=$1", hid5)
            assert status == "accepted"
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_deal_authorization_timeline_and_api_surface():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            svc = HandoffService(conn)
            lead_id = await _make_lead(conn, fx, "deal", assigned=rep_a, opportunity_owner=rep_a, stage="Ingested")
            # Before acceptance, recipient is not in the deal permission context.
            with pytest.raises(DealForbiddenError):
                await DealService(conn).get_deal_by_lead(
                    fx.org_id, lead_id, current_user=fx.user("rep-b")
                )
            res = await svc.create_handoff(
                HandoffCreateRequest(lead_id=lead_id, to_operator_id=rep_b), fx.user("rep-a")
            )
            hid = res["handoff"]["id"]
            await svc.accept_handoff(hid, fx.user("rep-b"))
            # After acceptance, opportunity responsibility grants deal context access.
            deal_view = await DealService(conn).get_deal_by_lead(
                fx.org_id, lead_id, current_user=fx.user("rep-b")
            )
            assert deal_view["deal"]["lead_id"] == lead_id

            # Timeline exposes handoff lifecycle history for authorized contact viewers.
            timeline = await ContactTimelineService(conn).get_timeline(
                "lead", lead_id, fx.user("rep-b"), limit=50
            )
            items = timeline.get("items") or timeline.get("events") or []
            assert any(i.get("event_type") == "handoff_created" for i in items)
            assert any(i.get("event_type") == "handoff_accepted" for i in items)
            assert any((i.get("metadata") or {}).get("handoff_id") == hid for i in items)

            # API surface: listing/detail with RFC 7807 errors.
            import httpx
            from fastapi import FastAPI
            from core.deps import get_current_user

            holder = {"user": fx.user("rep-b")}
            app = FastAPI()
            app.state.db = conn
            app.include_router(handoffs_router)
            app.dependency_overrides[get_current_user] = lambda: holder["user"]
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                r = await client.get("/api/handoffs?box=incoming&lead_id=" + lead_id)
                assert r.status_code == 200
                assert r.json()["total"] == 1
                r = await client.get("/api/handoffs/does-not-exist")
                assert r.status_code == 404
                assert r.json()["detail"]["type"].endswith("/not-found")
                # Unauthorized accept on terminal handoff yields problem detail conflict.
                r = await client.post(f"/api/handoffs/{hid}/accept")
                assert r.status_code == 409
                assert r.json()["detail"]["status"] == 409
        finally:
            await _cleanup(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_performance_handoff_metrics_assisted_dedup_and_role_time():
    from analytics.performance import PerformanceAnalyticsService
    from test_phase4_analytics_deals_db import _period_args, _setup_roles

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(datetime.now(UTC) - timedelta(days=3))
            setter_id, full_id, *_ = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            now = datetime.now(UTC)
            setter_un = f"rep-a-{fx.tag}"
            full_un = f"rep-b-{fx.tag}"

            # Lead 1: BOTH completed appointment booked by setter AND accepted
            # handoff before contract — assisted contract credit must be 1.
            l1 = await _make_lead(conn, fx, "p1", assigned=setter_id, opportunity_owner=setter_id, stage="Ingested")
            await _insert_event(conn, fx, lead_id=l1, event_time=_iso(now - timedelta(days=1)),
                                status="Completed", assigned=setter_id, booked_by=setter_id,
                                booked_at=_iso(now - timedelta(days=2)),
                                completed_at=_iso(now - timedelta(days=1)),
                                creator_username=setter_un)
            h1 = await _insert_handoff(
                conn, fx, lead_id=l1, from_id=setter_id, to_id=full_id, status="accepted",
                transfer_relationship=True, expected_opp_owner=setter_id,
                expected_rel_owner=setter_id, created_at=_iso(now - timedelta(hours=5)),
                accepted_at=_iso(now - timedelta(hours=4)),
            )
            await _set_lead(conn, l1, opportunity_owner_operator_id=full_id,
                            assigned_representative_id=full_id,
                            contract_signed_at=_iso(now - timedelta(hours=1)),
                            offer_price=15000000, kanban_stage="Under Contract")

            # Lead 2: accepted handoff only (no appointment) before contract — assisted 1.
            l2 = await _make_lead(conn, fx, "p2", assigned=setter_id, opportunity_owner=setter_id, stage="Ingested")
            await _insert_handoff(
                conn, fx, lead_id=l2, from_id=setter_id, to_id=full_id, status="accepted",
                transfer_relationship=True, expected_opp_owner=setter_id,
                expected_rel_owner=setter_id, created_at=_iso(now - timedelta(hours=3)),
                accepted_at=_iso(now - timedelta(hours=2)),
            )
            await _set_lead(conn, l2, opportunity_owner_operator_id=full_id,
                            assigned_representative_id=full_id,
                            contract_signed_at=_iso(now - timedelta(minutes=30)),
                            offer_price=10000000, kanban_stage="Under Contract")
            for lid, occ in ((l1, _iso(now - timedelta(hours=1))), (l2, _iso(now - timedelta(minutes=30)))):
                await conn.execute(
                    """
                    INSERT INTO relationship_contributions (
                        id, organization_id, entity_type, entity_id, lead_id, operator_id,
                        contribution_type, source_type, source_id, occurred_at, created_at,
                        attribution_basis
                    ) VALUES ($1,$2,'lead',$3,$3,$4,'acquisition_contract_secured','lead',$3,$5,$5,'recorded')
                    """,
                    str(uuid.uuid4()), fx.org_id, lid, full_id, occ,
                )

            # Lead 3: declined handoff only must NOT earn assisted credit.
            l3 = await _make_lead(conn, fx, "p3", assigned=setter_id, opportunity_owner=setter_id, stage="Ingested")
            h3 = await _insert_handoff(
                conn, fx, lead_id=l3, from_id=setter_id, to_id=full_id, status="pending",
                transfer_relationship=True, expected_opp_owner=setter_id,
                expected_rel_owner=setter_id, created_at=_iso(now - timedelta(hours=2)),
            )
            await HandoffService(conn).decline_handoff(h3, "Not a fit", fx.user("rep-b"))
            await _set_lead(conn, l3, contract_signed_at=_iso(now - timedelta(minutes=10)),
                            offer_price=9000000, kanban_stage="Under Contract")

            # Role history was established by _setup_roles; verify assisted count and dedup.
            service = PerformanceAnalyticsService(conn)
            args = _period_args()
            setter_perf = await service.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            counts = setter_perf["my_scorecard"]["raw_counts"]
            assert counts["assisted_contracts_signed"] == 2, "appointment + handoff on same lead counts once"
            assert counts["handoffs_originated"] == 3
            assert counts["handoffs_accepted_outcome"] == 2
            assert counts["handoffs_declined"] == 1
            setter_role = setter_perf["my_scorecard"]["role_scorecards"]["acquisitions_appointment_setter"]
            assert setter_role["all_metrics"]["activity"]["handoffs_originated"]["value"] == 3
            assert setter_role["all_metrics"]["results"]["handoffs_originated"]["value"] == 3
            assert setter_role["all_metrics"]["results"]["handoffs_declined"]["value"] == 1
            assert setter_role["all_metrics"]["results"]["handoffs_accepted_outcome"]["value"] == 2

            full_perf = await service.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[full_id],
                is_admin=False, is_manager=False, **args,
            )
            full_counts = full_perf["my_scorecard"]["raw_counts"]
            assert full_counts["handoffs_accepted"] == 2
            # Primary contract credit stays with the performing full-cycle employee.
            assert full_counts["contracts_signed"] == 2
            assert full_perf["my_scorecard"]["role_scorecards"]["full_cycle_acquisitions_representative"]["all_metrics"]["activity"]["handoffs_accepted"]["value"] == 2

            # Company totals count unique business milestones (3 leads), not per-employee sum.
            admin_perf = await service.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            agg_contracts = admin_perf["company"]["metrics"]["results"]["contracts_signed"]["value"]
            assert agg_contracts == 3
        finally:
            # Remove leads before fixture cleanup (handoffs cascade from leads).
            await _cleanup(conn, fx)
            try:
                await conn.execute(
                    "DELETE FROM relationship_contributions WHERE organization_id = ANY($1::TEXT[])",
                    [fx.org_id, fx.org2_id],
                )
            except Exception:
                pass
            await fx.cleanup()
            await conn.close()

    _run(run())
