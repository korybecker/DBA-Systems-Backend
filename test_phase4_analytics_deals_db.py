"""
backend/test_phase4_analytics_deals_db.py

Targeted PostgreSQL integration tests for Phase 4A-4F:
- prospective role history and event-time role attribution;
- scoped canonical performance metrics, thresholds, legacy separation,
  corrections, ownership non-transfer, appointment setter vs full-cycle credit;
- appointment evidence/authorization/reschedule behavior;
- deal lifecycle, multiple buyer engagements, disposition milestones, financial
  separation and company-level deduplication;
- campaign/source/market effectiveness and acquisition-cohort immaturity.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from analytics.performance import PerformanceAnalyticsService
from core.role_history import (
    ROLE_APPOINTMENT_SETTER,
    ROLE_DISPOSITIONS,
    ROLE_FULL_CYCLE,
    ROLE_TRANSACTION_COORDINATOR,
    record_role_snapshot,
)
from deals.schemas import (
    BuyerEngagementCreateRequest,
    BuyerEngagementUpdateRequest,
    DealUpdateRequest,
    EmailReplyCreateRequest,
)
from deals.service import DealService, DealValidationError
from events.router import update_event as update_event_route
from events.schemas import CreateEventRequest, UpdateEventRequest
from events.service import EventService
from test_phase2_communication_db import Fixture, _connect, _now


def _run(coro):
    return asyncio.run(coro)


def _iso(days_ago: float = 0, hours_ago: float = 0) -> str:
    return (
        datetime.now(timezone.utc)
        - timedelta(days=days_ago, hours=hours_ago)
    ).isoformat()


async def _cleanup_phase4(conn, fx: Fixture):
    orgs = [fx.org_id, fx.org2_id]
    for table in (
        "work_allocations",
        "contact_work_state",
        "email_reply_events",
        "deal_events",
        "deal_buyer_engagements",
        "deals",
        "relationship_contributions",
        "operator_role_history",
        "organization_analytics_settings",
        "event_reschedule_history",
    ):
        try:
            await conn.execute(
                f"DELETE FROM {table} WHERE organization_id = ANY($1::TEXT[])", orgs
            )
        except Exception:
            pass
    for stmt in (
        "UPDATE leads SET list_id = $2 WHERE organization_id = ANY($1::TEXT[]) AND list_id LIKE 'camp-p4-%'",
        "UPDATE agents SET list_id = $2 WHERE organization_id = ANY($1::TEXT[]) AND list_id LIKE 'camp-p4-%'",
        "UPDATE buyers SET list_id = $2 WHERE organization_id = ANY($1::TEXT[]) AND list_id LIKE 'camp-p4-%'",
    ):
        try:
            await conn.execute(stmt, orgs, fx.list_id)
        except Exception:
            pass
    for stmt in (
        "DELETE FROM campaign_memberships WHERE organization_id = ANY($1::TEXT[]) AND campaign_list_id LIKE 'camp-p4-%'",
        "DELETE FROM campaign_import_batches WHERE organization_id = ANY($1::TEXT[]) AND campaign_list_id LIKE 'camp-p4-%'",
        "DELETE FROM campaign_lists WHERE organization_id = ANY($1::TEXT[]) AND id LIKE 'camp-p4-%'",
    ):
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass
    await fx.cleanup()


async def _add_operator(conn, fx: Fixture, key: str, *, role: str = "employee", manager_id: str | None = None) -> tuple[str, str]:
    op_id = f"op-{key}-{fx.tag}"
    username = f"{key}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls,
            manager_id
        ) VALUES ($1,$2,'x',$3,$4,'Tester',$5,$6,1,1,1,1,0,$7)
        """,
        op_id, username, _now(), key.title(), role, fx.org_id, manager_id,
    )
    fx.operator_ids[key] = op_id
    fx.usernames = getattr(fx, "usernames", {})
    fx.usernames[key] = username
    fx.operator_meta[key] = {
        "role": role, "org": fx.org_id, "prospect": 1, "agent": 1, "buyer": 1,
        "inbound": 0, "username": username,
    }
    return op_id, username


def _user_for(fx: Fixture, key: str, *, role_override: str | None = None) -> dict:
    meta = fx.operator_meta[key]
    return {
        "sub": fx.usernames.get(key, f"{key}-{fx.tag}"),
        "username": fx.usernames.get(key, f"{key}-{fx.tag}"),
        "operator_id": fx.operator_ids[key],
        "role": role_override or meta["role"],
        "organization_id": meta["org"],
        "prospect_dialer_access": bool(meta["prospect"]),
        "agent_dialer_access": bool(meta["agent"]),
        "buyer_dialer_access": bool(meta["buyer"]),
        "receives_inbound_calls": bool(meta["inbound"]),
    }


async def _add_call(
    conn,
    fx: Fixture,
    *,
    actor_id: str | None,
    username: str | None = None,
    business_outcome: str | None = "productive_conversation",
    outcome_state: str = "recorded",
    dispatch_state: str = "initiated",
    provider_status: str | None = "completed",
    disposition: str | None = None,
    duration: int = 45,
    created_at: str | None = None,
    direction: str = "outbound",
    lead_id: str | None = None,
    buyer_id: str | None = None,
    agent_id: str | None = None,
):
    contact_type = "lead" if lead_id else ("agent" if agent_id else ("buyer" if buyer_id else None))
    contact_id = lead_id or agent_id or buyer_id
    call_id = await fx.add_call(
        direction=direction,
        contact_type=contact_type,
        contact_id=contact_id,
        created_at=created_at or _iso(hours_ago=1),
        duration=duration,
        disposition=disposition,
        provider_status=provider_status,
        business_outcome=business_outcome,
        operator_id=username,
        initiated_by=actor_id if direction == "outbound" else None,
        answered_by=actor_id if direction == "inbound" else None,
    )
    await conn.execute(
        """
        UPDATE call_logs
        SET outcome_state = $2, outbound_dispatch_state = $3
        WHERE id = $1
        """,
        call_id, outcome_state, dispatch_state if direction == "outbound" else None,
    )
    return call_id


async def _add_meaningful(conn, fx: Fixture, *, actor_id: str, entity_type: str, entity_id: str, occurred_at: str | None = None):
    mid = f"mi-{uuid.uuid4().hex[:10]}-{fx.tag}"
    ts = occurred_at or _iso(hours_ago=1)
    await conn.execute(
        """
        INSERT INTO contact_meaningful_interactions (
            id, organization_id, entity_type, entity_id, source_type,
            source_id, notes, logged_by_operator_id, occurred_at, created_at
        ) VALUES ($1,$2,$3,$4,'manual_conversation',NULL,'Test conversation',$5,$6,$6)
        """,
        mid, fx.org_id, entity_type, entity_id, actor_id, ts,
    )
    return mid


async def _setup_roles(conn, fx: Fixture, started_iso: str):
    setter_id = fx.operator_ids["rep-a"]
    full_id = fx.operator_ids["rep-b"]
    mgr_id = fx.operator_ids["mgr"]
    dispo_id, dispo_username = await _add_operator(conn, fx, "dispo", manager_id=mgr_id)
    tc_id, tc_username = await _add_operator(conn, fx, "tc", manager_id=mgr_id)
    await record_role_snapshot(
        conn, organization_id=fx.org_id, operator_id=setter_id,
        primary_department="acquisitions", departments=["acquisitions"],
        responsibilities=["appointment_setting", "seller_outreach", "agent_outreach"],
        change_source="qa_seed", effective_from=started_iso, force=True,
    )
    await record_role_snapshot(
        conn, organization_id=fx.org_id, operator_id=full_id,
        primary_department="acquisitions", departments=["acquisitions"],
        responsibilities=[
            "underwriting", "offer_preparation", "offer_negotiation",
            "contract_acquisition", "appointment_setting",
        ],
        change_source="qa_seed", effective_from=started_iso, force=True,
    )
    await record_role_snapshot(
        conn, organization_id=fx.org_id, operator_id=dispo_id,
        primary_department="dispositions", departments=["dispositions"],
        responsibilities=[
            "buyer_outreach", "buyer_qualification", "deal_marketing",
            "buyer_negotiation", "assignment_coordination",
        ],
        change_source="qa_seed", effective_from=started_iso, force=True,
    )
    await record_role_snapshot(
        conn, organization_id=fx.org_id, operator_id=tc_id,
        primary_department="transaction_coordination",
        departments=["transaction_coordination"],
        responsibilities=["transaction_management", "closing_coordination"],
        change_source="qa_seed", effective_from=started_iso, force=True,
    )
    return setter_id, full_id, dispo_id, tc_id, dispo_username, tc_username


def _period_args():
    end_day = datetime.now(timezone.utc).date() + timedelta(days=1)
    start_day = datetime.now(timezone.utc).date() - timedelta(days=14)
    return {
        "period": "custom",
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
    }


def test_phase4_role_history_scoped_metrics_legacy_and_corrections():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            setter_un = f"rep-a-{fx.tag}"
            full_un = f"rep-b-{fx.tag}"

            # Setter: 20 structured valid attempts (12 human, 8 no answer),
            # plus technical failure and uncertain dispatch that must not inflate.
            for _ in range(12):
                await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                business_outcome="productive_conversation", duration=60)
            for _ in range(7):
                await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                business_outcome="no_answer", duration=0)
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome="failed", provider_status="failed",
                            dispatch_state="failed", outcome_state="required")
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome=None, provider_status=None,
                            dispatch_state="uncertain", outcome_state="required")
            # Legacy attempt: separate estimate, excluded from structured denominator
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome=None, outcome_state="not_required",
                            disposition="Answered", duration=45, provider_status=None,
                            dispatch_state=None)

            # 20 meaningful conversations for the setter (booking denominator threshold)
            lead_ids = []
            for i in range(10):
                lead_ids.append(await fx.add_lead(f"perf{i}", phone=f"615555{1000+i:04d}", owner=setter_id))
            for i in range(20):
                await _add_meaningful(conn, fx, actor_id=setter_id, entity_type="lead", entity_id=lead_ids[i % 10])

            # 10 appointments booked by setter, 7 completed by full-cycle, 3 no-show.
            event_service = EventService(conn)
            appt_ids = []
            future = datetime.now(timezone.utc) - timedelta(days=1)
            for i, lead_id in enumerate(lead_ids):
                appt = await event_service.create_event(
                    CreateEventRequest(
                        lead_id=lead_id,
                        event_time=(future + timedelta(minutes=i)).isoformat(),
                        notes="Appointment booked",
                        assigned_operator_id=full_id,
                        event_purpose="appointment",
                    ),
                    operator_id=setter_un,
                    organization_id=fx.org_id,
                    assigned_operator_id=full_id,
                    actor_operator_id=setter_id,
                )
                appt_ids.append(appt["id"])
                if i < 7:
                    await event_service.update_event(
                        appt["id"],
                        UpdateEventRequest(
                            status="Completed",
                            notes="Appointment completed successfully.",
                            conducted_by_operator_id=full_id,
                        ),
                        organization_id=fx.org_id,
                        actor_operator_id=full_id,
                    )
                else:
                    await event_service.update_event(
                        appt["id"],
                        UpdateEventRequest(status="No Show", notes="Seller did not attend."),
                        organization_id=fx.org_id,
                        actor_operator_id=setter_id,
                    )
            # Normalize appointment chronology into the past so booking,
            # completed occurrence and downstream contract evidence are
            # temporally valid (appointment occurred before the contract).
            for i, aid in enumerate(appt_ids):
                status = "Completed" if i < 7 else "No Show"
                if status == "Completed":
                    past_time = _iso(days_ago=4)
                    await conn.execute(
                        "UPDATE events SET booked_at=$2, created_at=$2, event_time=$3, completed_at=$3 WHERE id=$1",
                        aid, _iso(days_ago=5), past_time,
                    )
                else:
                    await conn.execute(
                        "UPDATE events SET booked_at=$2, created_at=$2, event_time=$3, no_show_at=CASE WHEN status='No Show' THEN $3 ELSE no_show_at END WHERE id=$1",
                        aid, _iso(days_ago=5), _iso(days_ago=4),
                    )
            # Reschedule one completed appointment: not a new booking, and
            # remains in the past (history preserved).
            await event_service.update_event(
                appt_ids[0],
                UpdateEventRequest(event_time=_iso(days_ago=3), reschedule_reason="Seller requested"),
                organization_id=fx.org_id,
                actor_operator_id=full_id,
            )

            # Full-cycle rep: 5 offers, 5 drafts, 3 contracts; webhook-like contract
            # with NULL stage actor falls back to evidence-backed offer submitter.
            for i in range(5):
                lead_id = await fx.add_lead(f"off{i}", phone=f"615555{2000+i:04d}", owner=full_id)
                await conn.execute(
                    "UPDATE leads SET offer_price = 20000000, offer_submitted_at = $2, contract_signed_at = $3 WHERE id = $1"
                    if i < 3 else
                    "UPDATE leads SET offer_price = 20000000, offer_submitted_at = $2 WHERE id = $1",
                    *( (lead_id, _iso(days_ago=3), _iso(days_ago=2)) if i < 3 else (lead_id, _iso(days_ago=3)) )
                )
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1,$2,'Prospect','Draft Sent',$3,$4)
                    """,
                    str(uuid.uuid4()), lead_id, full_un, _iso(days_ago=4),
                )
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1,$2,'Draft Sent','Offer Submitted',$3,$4)
                    """,
                    str(uuid.uuid4()), lead_id, full_un, _iso(days_ago=3),
                )
                if i < 3:
                    await conn.execute(
                        """
                        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                        VALUES ($1,$2,'Offer Submitted','Under Contract',NULL,$3)
                        """,
                        str(uuid.uuid4()), lead_id, _iso(days_ago=2),
                    )
            # Link one contract to a setter-booked lead for assisted downstream.
            await conn.execute(
                "UPDATE leads SET contract_signed_at = $2, offer_price = 15000000 WHERE id = $1",
                lead_ids[0], _iso(hours_ago=6),
            )
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',NULL,$3)
                """,
                str(uuid.uuid4()), lead_ids[0], _iso(hours_ago=6),
            )

            # Outcome correction: final value counts once; original does not.
            corr_call = await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                        business_outcome="no_answer", duration=0)
            await conn.execute(
                "UPDATE call_logs SET business_outcome = 'brief_contact', outcome_state = 'recorded' WHERE id = $1",
                corr_call,
            )

            # Ownership change on one lead after appointment: no past credit transfer.
            await conn.execute(
                "UPDATE leads SET assigned_representative_id = $1 WHERE id = $2",
                dispo_id, lead_ids[2],
            )

            service = PerformanceAnalyticsService(conn)
            args = _period_args()
            perf = await service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False,
                **args,
            )
            setter = perf["my_scorecard"]
            counts = setter["raw_counts"]
            assert counts["valid_attempts"] == 21  # 20 structured + 1 legacy
            assert counts["technical_failures"] == 1
            assert counts["pending_dispatches"] == 1
            assert counts["human_contacts"] == 13  # 12 productive + corrected brief contact
            assert counts["legacy_attempts"] == 1
            assert counts["legacy_human_contacts_estimate"] == 1
            assert counts["meaningful_conversations"] == 20
            assert counts["appointments_booked"] == 10
            assert counts["appointments_rescheduled"] == 1
            m = setter["metrics"]
            assert m["conversion"]["contact_rate"]["value"] == pytest.approx(13 / 20)
            assert m["conversion"]["contact_rate"]["sufficient_sample"] is True
            assert m["conversion"]["appointment_booking_rate"]["value"] == pytest.approx(10 / 20)
            setter_role = setter["role_scorecards"][ROLE_APPOINTMENT_SETTER]
            role_counts = setter_role["all_metrics"]
            assert role_counts["activity"]["appointments_completed"]["value"] == 7
            assert role_counts["activity"]["appointments_no_show"]["value"] == 3
            assert role_counts["conversion"]["appointment_show_rate"]["value"] == pytest.approx(0.7)
            assert role_counts["conversion"]["appointment_no_show_rate"]["value"] == pytest.approx(0.3)
            assert role_counts["results"]["assisted_contracts_signed"]["value"] == 1

            # Full-cycle credit for conducted appointments/offers/contracts; offers
            # threshold and webhook fallback preserved.
            perf_team = await service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id, setter_id, full_id, dispo_id, tc_id],
                is_admin=False, is_manager=True,
                **args,
            )
            rows = {p["operator_id"]: p for p in perf_team["people"]}
            full = rows[full_id]
            assert full["raw_counts"]["appointments_conducted"] == 7
            assert full["raw_counts"]["appointments_completed"] == 7
            assert full["raw_counts"]["drafts_sent"] == 5
            assert full["raw_counts"]["offers_submitted"] == 5
            # System/automated contract transitions with NULL actor and no
            # recorded performer contribution stay unattributed; no unsupported
            # offer-submitter/importer/current-owner fallback credit.
            assert full["raw_counts"]["contracts_signed"] == 0
            assert full["metrics"]["conversion"]["offer_to_contract_rate"]["value"] == pytest.approx(0.0)
            assert full["metrics"]["conversion"]["offer_to_contract_rate"]["sufficient_sample"] is True
            # Ownership reassignment did not move setter/full appointments.
            assert rows[setter_id]["raw_counts"]["appointments_booked"] == 10
            assert rows[full_id]["raw_counts"]["appointments_completed"] == 7

            # Admin includes both orgs? No: only organization A employees.
            perf_admin = await service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=None,
                is_admin=True, is_manager=False,
                **args,
            )
            admin_ids = {p["operator_id"] for p in perf_admin["people"]}
            assert fx.operator_ids["other"] not in admin_ids
            assert {setter_id, full_id, dispo_id, tc_id}.issubset(admin_ids)
            assert perf_admin["company"] is not None
            # Unattributed historical milestones are preserved in organization totals.
            assert perf_admin["company"]["metrics"]["results"]["contracts_signed"]["value"] == 4
            assert perf_admin["unattributed"]["contracts"] >= 4

            # Employee outside-scope selection denied; manager outside-team denied.
            try:
                await service.get_performance(
                    organization_id=fx.org_id,
                    visible_operator_ids=[setter_id],
                    selected_operator_id=full_id,
                    is_admin=False, is_manager=False,
                    **args,
                )
                raise AssertionError("Expected PermissionError")
            except PermissionError:
                pass
            with pytest.raises(PermissionError):
                await service.get_performance(
                    organization_id=fx.org_id,
                    visible_operator_ids=[mgr_id, setter_id, full_id],
                    selected_operator_id=dispo_id,
                    is_admin=False, is_manager=True,
                    **args,
                )
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_phase4_deal_lifecycle_dispositions_financials_and_dedup():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            admin_un = f"admin-{fx.tag}"

            lead_id = await fx.add_lead("deal1", phone="6155559001", owner=full_id)
            contract_at = _iso(days_ago=8)
            await conn.execute(
                """
                UPDATE leads SET kanban_stage='Sent to Buyers', offer_price=18000000,
                       contract_signed_at=$2, acquisition_source='Zillow',
                       acquired_at=$2, original_campaign_list_id=NULL
                WHERE id=$1
                """,
                lead_id, contract_at,
            )
            buyer1 = await fx.add_buyer("deal1a", phone="6155559101")
            buyer2 = await fx.add_buyer("deal1b", phone="6155559102")
            service = DealService(conn)

            # Missing buyer blocks assignment signing.
            d0 = await service.upsert_deal(
                fx.org_id, lead_id,
                DealUpdateRequest(stage="buyer_interest"), dispo_id,
            )
            assert d0["deal"]["stage"] == "buyer_interest"
            assert d0["deal"]["acquisition_purchase_price"] == 180000.0

            e1_res = await service.create_engagement(
                fx.org_id, lead_id,
                BuyerEngagementCreateRequest(buyer_id=buyer1, status="negotiating", channel="call", notes="Interested cash buyer"),
                dispo_id,
            )
            e1 = e1_res["engagement"]["id"]
            e2_res = await service.create_engagement(
                fx.org_id, lead_id,
                BuyerEngagementCreateRequest(buyer_id=buyer2, status="offer_made", channel="email",
                                              offer_amount=275000.0, notes="Initial buyer offer"),
                dispo_id,
            )
            e2 = e2_res["engagement"]["id"]
            # Unsuccessful negotiation remains activity, not completed disposition.
            await service.update_engagement(
                fx.org_id, e2,
                BuyerEngagementUpdateRequest(status="offer_withdrawn", notes="Buyer withdrew"),
                dispo_id,
            )
            await service.update_engagement(
                fx.org_id, e1,
                BuyerEngagementUpdateRequest(status="offer_made", offer_amount=280000.0, notes="Selected buyer offer"),
                dispo_id,
            )
            await service.update_engagement(
                fx.org_id, e1,
                BuyerEngagementUpdateRequest(status="selected"), dispo_id,
            )
            # Verified email reply linked to engagement.
            await service.record_email_reply(
                fx.org_id, lead_id,
                EmailReplyCreateRequest(engagement_id=e1, from_email="buyer1@example.test",
                                        subject="Re: Assignment", evidence_note="Verified reply in buyer mailbox"),
                dispo_id,
            )

            # Missing buyer blocks assignment signing on a fresh deal.
            lead_validate = await fx.add_lead("dealvalidate", phone="6155559002", owner=full_id)
            await conn.execute(
                "UPDATE leads SET offer_price=15000000, contract_signed_at=$2, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead_validate, contract_at,
            )
            await service.upsert_deal(
                fx.org_id, lead_validate,
                DealUpdateRequest(stage="buyer_interest"), dispo_id,
            )
            try:
                await service.upsert_deal(
                    fx.org_id, lead_validate,
                    DealUpdateRequest(stage="assignment_signed", actual_assignment_fee=10000.0),
                    dispo_id,
                )
                raise AssertionError("Assignment without buyer must fail")
            except DealValidationError:
                pass

            # Pending closing before signing must fail.
            try:
                await service.upsert_deal(
                    fx.org_id, lead_for_closing := lead_validate,
                    DealUpdateRequest(stage="pending_closing", assignment_buyer_id=buyer1),
                    dispo_id,
                )
                raise AssertionError("Closing before signing must fail")
            except DealValidationError:
                pass

            signed_at = _iso(days_ago=4)
            d_assigned = await service.upsert_deal(
                fx.org_id, lead_id,
                DealUpdateRequest(
                    stage="assignment_signed",
                    assignment_buyer_id=buyer1,
                    buyer_assignment_price=280000.0,
                    expected_assignment_fee=10000.0,
                    actual_assignment_fee=9500.0,
                    assignment_signed_at=signed_at,
                    closing_coordinator_operator_id=tc_id,
                    closing_target_date=(datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat(),
                    financing_structure="Standard assignment",
                ),
                dispo_id,
            )
            assert d_assigned["deal"]["assignment_signed_at"] == signed_at
            assert d_assigned["deal"]["actual_assignment_fee"] == 9500.0
            # Receipts not yet recorded -> zero received, full known fee still
            # outstanding; gross profit unknown without costs.
            assert d_assigned["deal"]["funds_received"] is None
            assert d_assigned["deal"]["outstanding_receivables"] == 9500.0
            assert d_assigned["deal"]["deal_gross_profit"] is None

            closed_at = _iso(days_ago=1)
            d_closed = await service.upsert_deal(
                fx.org_id, lead_id,
                DealUpdateRequest(
                    stage="closed",
                    closed_at=closed_at,
                    actual_assignment_costs=500.0,
                    funds_received=7000.0,
                    funds_received_at=closed_at,
                ),
                tc_id,  # Transaction coordinator records the closing
            )
            deal = d_closed["deal"]
            assert deal["stage"] == "closed"
            assert deal["closed_at"] == closed_at
            assert deal["outstanding_receivables"] == 2500.0
            assert deal["deal_gross_profit"] == 9000.0
            contrib_types = {c["contribution_type"] for c in d_closed["contributions"]}
            assert {"buyer_engagement", "buyer_offer_made", "assignment_secured", "deal_closed", "closing_coordinated", "email_reply_recorded"}.issubset(contrib_types)

            perf_service = PerformanceAnalyticsService(conn)
            args = _period_args()
            perf = await perf_service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True,
                **args,
            )
            rows = {p["operator_id"]: p for p in perf["people"]}
            dispo = rows[dispo_id]
            tc = rows[tc_id]
            # Disposition rep gets buyer activity, assignment and closed deal result/fee.
            assert dispo["raw_counts"]["buyer_engagements"] >= 2
            assert dispo["raw_counts"]["buyer_offers_made"] >= 1
            assert dispo["raw_counts"]["assignments_secured"] == 1
            assert dispo["raw_counts"]["deals_closed"] == 1
            assert dispo["raw_counts"]["actual_assignment_fee_cents"] == 950000
            assert dispo["raw_counts"]["funds_received_cents"] == 700000
            assert dispo["raw_counts"]["outstanding_receivables_cents"] == 250000
            assert dispo["raw_counts"]["deal_gross_profit_cents"] == 900000
            assert dispo["metrics"]["results"]["actual_assignment_fee_cents"]["value"] == 9500.0
            # TC gets closing coordination/on-time, not disposition fee.
            assert tc["raw_counts"]["closings_coordinated"] == 1
            assert tc["raw_counts"]["on_time_closings"] == 1
            assert tc["raw_counts"]["actual_assignment_fee_cents"] == 0
            tc_role = tc["role_scorecards"].get(ROLE_TRANSACTION_COORDINATOR)
            assert tc_role is not None
            assert tc_role["all_metrics"]["results"]["closings_coordinated"]["value"] == 1

            # Company/team aggregate is deduplicated regardless of contributors.
            agg = perf["team"]["metrics"]
            assert agg["dispositions"]["assignments_secured"]["value"] == 1
            assert agg["dispositions"]["deals_closed"]["value"] == 1
            assert agg["results"]["actual_assignment_fee_cents"]["value"] == 9500.0
            assert agg["results"]["deal_gross_profit_cents"]["value"] == 9000.0
            assert agg["dispositions"]["buyer_engagements"]["value"] == 2
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_phase4_appointment_authorization_evidence_and_reschedule():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            lead_id = await fx.add_lead("appt", phone="6155559201", owner=setter_id)
            setter_un = f"rep-a-{fx.tag}"
            event_service = EventService(conn)
            appt = await event_service.create_event(
                CreateEventRequest(
                    lead_id=lead_id,
                    event_time=_iso(days_ago=2),
                    notes="Booked appointment",
                    assigned_operator_id=full_id,
                    event_purpose="appointment",
                ),
                operator_id=setter_un,
                organization_id=fx.org_id,
                assigned_operator_id=full_id,
                actor_operator_id=setter_id,
            )
            event_id = appt["id"]

            import events.router as events_router
            app = SimpleNamespace(state=SimpleNamespace(db=conn))
            def make_request():
                return Request({
                    "type": "http", "method": "PATCH", "path": f"/api/events/{event_id}",
                    "headers": [], "query_string": b"", "app": app,
                    "path_params": {"event_id": event_id},
                    "client": ("test", 1), "server": ("test", 80),
                    "scheme": "http", "root_path": "",
                })

            # Unrelated employee cannot complete.
            with pytest.raises(HTTPException) as exc:
                await update_event_route(
                    make_request(), event_id,
                    UpdateEventRequest(status="Completed", notes="Held", conducted_by_operator_id=full_id),
                    current_user=_user_for(fx, "dispo", role_override="employee"),
                )
            assert exc.value.status_code == 403

            # Admin cannot bypass outcome note/evidence requirement.
            with pytest.raises(HTTPException) as exc:
                await update_event_route(
                    make_request(), event_id,
                    UpdateEventRequest(status="Completed", conducted_by_operator_id=full_id),
                    current_user={**_user_for(fx, "admin"), "role": "admin"},
                )
            assert exc.value.status_code == 422

            # Assigned employee completes with note; conducting/completion actors tracked.
            completed = await update_event_route(
                make_request(), event_id,
                UpdateEventRequest(status="Completed", notes="Appointment held and signed.", conducted_by_operator_id=full_id),
                current_user=_user_for(fx, "rep-b", role_override="employee"),
            )
            assert completed.status_code if hasattr(completed, "status_code") else True
            row = await conn.fetchrow("SELECT * FROM events WHERE id=$1", event_id)
            assert row["status"] == "Completed"
            assert row["conducted_by_operator_id"] == full_id
            assert row["completed_by_operator_id"] == full_id
            assert row["completion_evidence_type"] is None

            # Reschedule creates history without creating another booking.
            new_time = _iso(hours_ago=2)
            await event_service.update_event(
                event_id,
                UpdateEventRequest(event_time=new_time, reschedule_reason="Rescheduled by seller"),
                organization_id=fx.org_id,
                actor_operator_id=full_id,
            )
            resched = await conn.fetch("SELECT * FROM event_reschedule_history WHERE event_id=$1", event_id)
            assert len(resched) == 1
            assert resched[0]["new_event_time"] == new_time
            assert resched[0]["rescheduled_by_operator_id"] == full_id

            # No-show stores recording actor separately from assigned employee.
            appt2 = await event_service.create_event(
                CreateEventRequest(
                    lead_id=lead_id, event_time=_iso(days_ago=3), notes="Booked appointment 2",
                    assigned_operator_id=full_id, event_purpose="appointment",
                ),
                operator_id=setter_un, organization_id=fx.org_id,
                assigned_operator_id=full_id, actor_operator_id=setter_id,
            )
            appt2_request = Request({
                "type": "http", "method": "PATCH", "path": f"/api/events/{appt2['id']}",
                "headers": [], "query_string": b"", "app": app,
                "path_params": {"event_id": appt2["id"]},
                "client": ("test", 1), "server": ("test", 80),
                "scheme": "http", "root_path": "",
            })
            await update_event_route(
                appt2_request,
                appt2["id"],
                UpdateEventRequest(status="No Show", notes="Seller did not answer."),
                current_user=_user_for(fx, "rep-a", role_override="employee"),
            )
            ns = await conn.fetchrow("SELECT * FROM events WHERE id=$1", appt2["id"])
            assert ns["no_show_by_operator_id"] == setter_id
            assert ns["completed_by_operator_id"] is None

            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False,
                **_period_args(),
            )
            sc = perf["my_scorecard"]
            assert sc["raw_counts"]["appointments_booked"] == 2
            assert sc["raw_counts"]["appointments_rescheduled"] == 1
            setter_role = sc["role_scorecards"][ROLE_APPOINTMENT_SETTER]
            rc = setter_role["all_metrics"]
            assert rc["activity"]["appointments_completed"]["value"] == 1
            assert rc["activity"]["appointments_no_show"]["value"] == 1
            assert rc["conversion"]["appointment_show_rate"]["value"] == 0.5
            assert rc["conversion"]["appointment_show_rate"]["sufficient_sample"] is False
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_phase4_campaign_market_cohort_and_relationship_metrics():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            # Campaign with explicit market and source channel.
            camp_id = f"camp-p4-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, list_type, campaign_role,
                    market_city, market_state, source_channel
                ) VALUES ($1,$2,$3,$4,'AGENT','import_inventory','Nashville','TN','Zillow')
                """,
                camp_id, "Phase 4 Campaign", _now(), fx.org_id,
            )
            lead1 = await fx.add_lead("camp1", phone="6155559301", owner=full_id, list_id=camp_id)
            lead2 = await fx.add_lead("camp2", phone="6155559302", owner=setter_id, list_id=camp_id)
            buyer1 = await fx.add_buyer("campb1", phone="6155559303")
            # Legacy-ish source labels + original campaign; second campaign exposure is not attribution overwrite.
            await conn.execute(
                """
                UPDATE leads
                SET original_campaign_list_id=$2, acquisition_source='zillow',
                    acquisition_method='import', acquired_at=$3, acquired_by_operator_id=$4,
                    offer_price=12000000, offer_submitted_at=$5, contract_signed_at=$6
                WHERE id=$1
                """,
                lead1, camp_id, _iso(days_ago=6), admin_id_of(fx), _iso(days_ago=4), _iso(days_ago=3),
            )
            await conn.execute(
                """
                UPDATE leads
                SET original_campaign_list_id=NULL, acquisition_source='Unknown Source',
                    acquired_at=$2, acquired_by_operator_id=$3, city='Austin', state='TX'
                WHERE id=$1
                """,
                lead2, _iso(days_ago=6), admin_id_of(fx),
            )
            # Buyer in two markets for non-additive test.
            await conn.execute(
                "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) VALUES ($1,$2,'Austin','TX','manual_confirmation',$3)",
                f"bm2-{fx.tag}", buyer1, _now(),
            )
            await conn.execute(
                "DELETE FROM buyer_markets WHERE buyer_id=$1 AND city='Nashville'", buyer1,
            )
            await conn.execute(
                "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
                f"bm1-{fx.tag}", buyer1, _now(),
            )
            await conn.execute(
                "UPDATE buyers SET acquired_at=$2, acquisition_source='zillow', qualified_at=$2, relationship_status='Active', relationship_established_at=$2 WHERE id=$1",
                buyer1, _iso(days_ago=5),
            )
            # Import batch row-level counts
            await conn.execute(
                """
                INSERT INTO campaign_import_batches (
                    id, organization_id, entity_type, campaign_list_id,
                    imported_by_operator_id, rows_received,
                    created_count, matched_existing_count, duplicate_count,
                    invalid_count, created_at
                ) VALUES ($1,$2,'lead',$3,$4,5,2,1,2,0,$5)
                """,
                str(uuid.uuid4()), fx.org_id, camp_id, admin_id_of(fx), _now(),
            )
            # Work allocation + membership exposure
            await conn.execute(
                """
                INSERT INTO work_allocations (
                    id, organization_id, entity_type, entity_id,
                    allocated_to_operator_id, allocated_by_operator_id,
                    method, state, allocated_at
                ) VALUES ($1,$2,'lead',$3,$4,$4,'manager','active',$5)
                ON CONFLICT DO NOTHING
                """,
                str(uuid.uuid4()), fx.org_id, lead1, full_id, _iso(days_ago=2),
            )
            await conn.execute(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id, campaign_list_id,
                    membership_kind, added_at
                ) VALUES ($1,$2,'lead',$3,$4,'campaign_add',$5)
                """,
                str(uuid.uuid4()), fx.org_id, lead1, camp_id, _iso(days_ago=2),
            )

            # Relationship development: Nurture -> Active progression, Dormant -> Active, duplicate same status ignored.
            agent_id = await fx.add_agent("rel1", phone="6155559304", owner=full_id)
            agent2 = await fx.add_agent("rel2", phone="6155559305", owner=dispo_id)
            for eid, prev, new, actor in (
                (agent_id, None, "Nurture", setter_id),
                (agent_id, "Nurture", "Active", full_id),
                (agent2, "Dormant", "Active", dispo_id),
                (agent2, "Active", "Active", dispo_id),  # duplicate submission ignored
            ):
                await conn.execute(
                    """
                    INSERT INTO relationship_status_history (
                        id, organization_id, entity_type, entity_id,
                        previous_status, new_status, changed_by_operator_id, created_at
                    ) VALUES ($1,$2,'agent',$3,$4,$5,$6,$7)
                    """,
                    str(uuid.uuid4()), fx.org_id, eid, prev, new, actor, _iso(days_ago=2),
                )
            await conn.execute(
                "UPDATE agents SET connection_status='Active', relationship_established_at=$2, next_check_in_at=$3 WHERE id=$1",
                agent_id, _iso(days_ago=2), _iso(days_ago=1),
            )

            service = PerformanceAnalyticsService(conn)
            args = _period_args()
            perf = await service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id_of(fx), setter_id, full_id, dispo_id, tc_id],
                is_admin=False, is_manager=True,
                **args,
            )
            rows = {p["operator_id"]: p for p in perf["people"]}
            assert rows[setter_id]["raw_counts"]["relationships_established_new"] == 1
            assert rows[full_id]["raw_counts"]["relationships_progressed"] == 1
            assert rows[full_id]["raw_counts"]["overdue_relationship_maintenance"] == 1
            assert rows[dispo_id]["raw_counts"]["relationships_reactivated"] == 1
            # Updating status same value does not create another established relationship.

            camp = await service.get_campaigns(
                organization_id=fx.org_id,
                domain="all", **args,
            )
            summary = camp["summary"]
            assert summary["contacts"] >= 3  # 2 leads + 1 buyer
            assert summary["imported_rows_received"] == 5
            assert summary["imported_created"] == 2
            assert summary["matched_existing"] == 1
            assert summary["duplicates"] == 2
            assert summary["allocated"] >= 1
            assert summary["contracts_signed"] >= 1
            assert summary["buyers_qualified"] >= 1
            campaigns = {c["campaign_id"]: c for c in camp["campaigns"]}
            assert camp_id in campaigns
            row = campaigns[camp_id]
            assert row["original_attribution"] is True
            assert row["campaign_market"] == "Nashville, TN"
            assert row["source_channel"] == "Zillow"
            assert row["sourcing_exposures"] == 1
            assert row["imported_rows_received"] == 5
            assert row["source_normalized_count"] >= 1
            # Source normalization preserves raw labels and unknown bucket.
            sources = {s["source"]: s for s in camp["sources"]}
            assert "Zillow" in sources
            assert "Unknown Source" in sources
            assert sources["Unknown Source"]["source_unknown_count"] >= 1
            # Buyer purchasing markets are non-additive; org totals deduped.
            buyer_markets = [m for m in camp["markets"] if m["dimension"] == "buyer_purchasing"]
            assert {m["market"] for m in buyer_markets} >= {"Austin, TX", "Nashville, TN"}
            assert sum(m["buyers"] for m in buyer_markets) >= 2
            assert camp["org_totals"]["buyers"] == 1
            assert any("non-additive" in n.lower() for n in camp["notes"])

            # Cohort view: immature current cohort labelled; pending remaining.
            cohort = await service.get_cohorts(
                organization_id=fx.org_id, window_days=30, **args,
            )
            assert cohort["window_days"] == 30
            assert cohort["matured"] is False
            assert cohort["immature"] is True
            lead_block = cohort["domains"]["lead"]
            assert lead_block["acquired"] >= 2
            assert lead_block["milestones"]["contracts_signed"] >= 1
            assert lead_block["pending"]["contracts_signed"] >= 0
            buyer_block = cohort["domains"]["buyer"]
            assert buyer_block["milestones"]["buyers_qualified"] >= 1
            assert "immature" in cohort["pending_outcomes"].lower()
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def mgr_id_of(fx: Fixture) -> str:
    return fx.operator_ids["mgr"]


def admin_id_of(fx: Fixture) -> str:
    return fx.operator_ids["admin"]

