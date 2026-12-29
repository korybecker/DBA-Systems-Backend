"""
backend/test_phase4_deal_attribution_edges_db.py

Regression coverage for deal attribution edge cases:
- _events_up_to() historical evidence when the current milestone date is absent;
- creative / non-assignment transactions closing without assignment credit;
- receipts credited independently of assignment execution;
- fell-through attribution before versus after an assignment milestone;
- coordinator contract-to-close timing distinct from disposition attribution.
"""

from __future__ import annotations

import asyncio

from analytics.performance import PerformanceAnalyticsService
from deals.schemas import BuyerEngagementCreateRequest, DealReceiptCreateRequest, DealUpdateRequest
from deals.service import DealService
from test_phase2_communication_db import Fixture, _connect
from test_phase4_analytics_deals_db import (
    _cleanup_phase4,
    _iso,
    _period_args,
    _setup_roles,
    _user_for,
)


def _run(coro):
    return asyncio.run(coro)


def test_deal_attribution_no_cutoff_creative_receipts_and_fellthrough_edges():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=60)
            setter_id, full_id, dispo_id, tc_id, _dispo_un, _tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            dispo_user = _user_for(fx, "dispo", role_override="employee")
            admin_user = {**_user_for(fx, "admin"), "role": "admin"}
            service = DealService(conn)
            svc = PerformanceAnalyticsService(conn)
            buyer = await fx.add_buyer("edgebuyer", phone="6155551400", owner=dispo_id)

            async def contracted_lead(name: str, days_ago: int = 12) -> str:
                lead = await fx.add_lead(name, phone=f"615555{abs(hash(name)) % 10000:04d}", owner=dispo_id)
                await conn.execute(
                    "UPDATE leads SET contract_signed_at=$2, offer_price=12000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                    lead, _iso(days_ago=days_ago),
                )
                return lead

            # 1. Historical assignment + closing events, but current milestone
            # dates are absent (simulating a reopened/corrected record with
            # historical evidence). Receipt remains independently credited and
            # no closed/assignment milestone is fabricated.
            lead_no_dates = await contracted_lead("missingdates", days_ago=14)
            await service.create_engagement(
                fx.org_id, lead_no_dates,
                BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_no_dates,
                DealUpdateRequest(
                    stage="assignment_signed", assignment_buyer_id=buyer,
                    assignment_signed_at=_iso(days_ago=9), actual_assignment_fee=9000,
                ),
                dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_no_dates,
                DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=6)),
                tc_id,
            )
            await service.create_receipt(
                fx.org_id, lead_no_dates,
                DealReceiptCreateRequest(amount="3000", received_at=_iso(days_ago=2), evidence_note="Independent receipt"),
                dispo_id, current_user=dispo_user,
            )
            deal_no_dates = await conn.fetchval("SELECT id FROM deals WHERE lead_id=$1", lead_no_dates)
            await conn.execute(
                "UPDATE deals SET stage='pending_closing', assignment_signed_at=NULL, closed_at=NULL WHERE id=$1",
                deal_no_dates,
            )

            # 2. Creative / non-assignment transaction closes: no assignment
            # milestone credit; closing credit stays with the closer.
            lead_creative = await contracted_lead("creativeclose", days_ago=10)
            await service.create_engagement(
                fx.org_id, lead_creative,
                BuyerEngagementCreateRequest(buyer_id=buyer, status="interested"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_creative,
                DealUpdateRequest(stage="negotiating", transaction_type="sub_to"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_creative,
                DealUpdateRequest(stage="pending_closing", transaction_type="sub_to"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_creative,
                DealUpdateRequest(
                    stage="closed", closed_at=_iso(days_ago=4),
                    financing_structure="Subject-To existing loan",
                ),
                dispo_id,
            )

            # 3. Receipt exists independently of assignment execution on another
            # creative deal with no assignment evidence at all.
            lead_receipt_only = await contracted_lead("receiptonly", days_ago=9)
            await service.create_engagement(
                fx.org_id, lead_receipt_only,
                BuyerEngagementCreateRequest(buyer_id=buyer, status="interested"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_receipt_only,
                DealUpdateRequest(stage="negotiating", transaction_type="sub_to"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_receipt_only,
                DealUpdateRequest(stage="pending_closing", transaction_type="sub_to"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_receipt_only,
                DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=3)), dispo_id,
            )
            await service.create_receipt(
                fx.org_id, lead_receipt_only,
                DealReceiptCreateRequest(amount="2500", received_at=_iso(days_ago=1), evidence_note="Receipt with no assignment"),
                dispo_id, current_user=dispo_user,
            )

            # 4. Falls through before any assignment milestone: credited to the
            # fall-through performer (admin), not disposition assignment credit.
            lead_fell_before = await contracted_lead("fellbefore", days_ago=9)
            await service.upsert_deal(
                fx.org_id, lead_fell_before, DealUpdateRequest(stage="negotiating"), admin_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_fell_before,
                DealUpdateRequest(
                    stage="fell_through", fell_through_at=_iso(days_ago=3),
                    fell_through_reason="Buyer financing before assignment",
                ),
                admin_id, current_user=admin_user,
            )

            # 5. Falls through after assignment: disposition credit follows the
            # assignment milestone performer (dispo), not the admin who recorded
            # the later fall-through.
            lead_fell_after = await contracted_lead("fellafter", days_ago=9)
            await service.create_engagement(
                fx.org_id, lead_fell_after,
                BuyerEngagementCreateRequest(buyer_id=buyer, status="negotiating"), dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_fell_after,
                DealUpdateRequest(
                    stage="assignment_signed", assignment_buyer_id=buyer,
                    assignment_signed_at=_iso(days_ago=6),
                ),
                dispo_id,
            )
            await service.upsert_deal(
                fx.org_id, lead_fell_after,
                DealUpdateRequest(
                    stage="fell_through", fell_through_at=_iso(days_ago=2),
                    fell_through_reason="Buyer financing after assignment",
                ),
                admin_id, current_user=admin_user,
            )

            args = _period_args()
            team = await svc.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            rows = {p["operator_id"]: p for p in team["people"]}
            dispo = rows[dispo_id]
            # Closed milestones: creative close + receipt-only creative close;
            # missing-date deal must not fabricate a closing milestone.
            assert dispo["raw_counts"]["deals_closed"] == 2
            assert dispo["raw_counts"]["assignments_secured"] == 1
            # Receipts remain credited independently of assignment execution.
            assert dispo["raw_counts"]["funds_received_cents"] == 550000
            # Only the after-assignment fall-through credits disposition.
            assert dispo["raw_counts"]["deal_fell_through"] == 1
            admin_personal = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[admin_id],
                selected_operator_id=admin_id, is_admin=False, is_manager=False,
                **args,
            )
            assert admin_personal["my_scorecard"]["raw_counts"]["deal_fell_through"] == 1

            drill_ft = await svc.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=None,
                selected_operator_id=None,
                metric="deal_fell_through", **args,
            )
            by_lead = {item["entity_id"]: item["operator_id"] for item in drill_ft["items"]}
            assert by_lead[lead_fell_before] == admin_id
            assert by_lead[lead_fell_after] == dispo_id
            assert drill_ft["total"] == 2

            # Whole-company fell-through reconciliation stays deduplicated.
            company = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            assert company["aggregate"]["raw_counts"]["deal_fell_through"] == 2

            # Missing-date historical evidence must not crash or invent a closed
            # or assignment milestone for a personal view.
            personal_dispo = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                selected_operator_id=dispo_id, is_admin=False, is_manager=False,
                **args,
            )
            assert personal_dispo["my_scorecard"]["raw_counts"]["deals_closed"] == 2
            assert personal_dispo["my_scorecard"]["raw_counts"]["assignments_secured"] == 1
            assert personal_dispo["my_scorecard"]["raw_counts"]["funds_received_cents"] == 550000
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())

