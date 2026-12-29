"""
backend/test_phase4_integrity_regressions_db.py

Focused regression tests for the second Phase 4 correction pass:
- engagement endpoints cannot bypass executed deal lifecycle locks
- concurrent engagement selection consistency
- durable receipt idempotency (retry/conflict/concurrency/partial/isolation)
- analytics discrepancies (fell-through, averages, scoped dedup leakage,
  closing target categories, missing financials, campaign receipt ledger)
- lazy sections, targeted drilldowns, exact evidence reconciliation, and
  real meaningful-interaction workflow dedupe/denominator alignment.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
import time
import uuid

import asyncpg
import pytest

from analytics.performance import PerformanceAnalyticsService
from core.meaningful_interactions import record_meaningful_interaction
from core.role_history import ROLE_DISPOSITIONS
from deals.schemas import (
    BuyerEngagementCreateRequest,
    BuyerEngagementUpdateRequest,
    DealReceiptCreateRequest,
    DealReceiptUpdateRequest,
    DealReceiptVoidRequest,
    DealUpdateRequest,
)
from deals.service import DealService, DealValidationError
from deals.permissions import DealForbiddenError
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase4_analytics_deals_db import (
    _add_call,
    _cleanup_phase4,
    _iso,
    _period_args,
    _setup_roles,
    _user_for,
)
from test_phase4_corrections_db import _api, _build_app


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _enable_phase4(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")


def _dsn() -> str:
    assert os.getenv("APP_ENV") == "test"
    assert os.getenv("DOTENV_FILE") == ".env.test"
    dsn = os.getenv("DATABASE_URL", "")
    if not dsn:
        from dotenv import dotenv_values
        dsn = dotenv_values(r"C:\Users\kb\Desktop\vscode\DBA-System\backend\.env.test").get("DATABASE_URL", "")
    dsn = dsn.replace("postgresql+asyncpg://", "postgresql://")
    assert "testdb" in dsn.lower() and ("localhost" in dsn.lower() or "127.0.0.1" in dsn.lower())
    assert os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() not in ("1", "true", "yes")
    return dsn


def test_engagement_endpoints_cannot_bypass_executed_deal_lifecycle():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_conns = []
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            admin_id = fx.operator_ids["admin"]
            lead = await fx.add_lead("bypass", phone="6155550600", owner=dispo_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=10000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead, _iso(days_ago=5),
            )
            b1 = await fx.add_buyer("bypassb1", phone="6155550601", owner=dispo_id)
            b2 = await fx.add_buyer("bypassb2", phone="6155550602", owner=dispo_id)
            b3 = await fx.add_buyer("bypassb3", phone="6155550603", owner=dispo_id)
            service = DealService(conn)
            await service.upsert_deal(fx.org_id, lead, DealUpdateRequest(stage="buyer_interest"), admin_id)
            e1 = await service.create_engagement(fx.org_id, lead, BuyerEngagementCreateRequest(buyer_id=b1, status="selected"), admin_id)
            e2 = await service.create_engagement(fx.org_id, lead, BuyerEngagementCreateRequest(buyer_id=b2, status="interested"), admin_id)
            await service.upsert_deal(
                fx.org_id, lead,
                DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=b1,
                                  assignment_signed_at=_iso(days_ago=2), actual_assignment_fee=9000),
                admin_id,
            )
            # Admin (highest privilege) and dispositions employee cannot bypass via
            # create engagement selecting another buyer or deselecting signed buyer.
            holder = {"user": _user_for(fx, "dispo", role_override="employee")}
            app = _build_app(conn, holder)
            st, _ = await _api(app, "POST", f"/api/deals/by-lead/{lead}/engagements", {"buyer_id": b3, "status": "selected"})
            assert st == 422
            st, _ = await _api(app, "PATCH", f"/api/deals/engagements/{e2['engagement']['id']}", {"status": "selected"})
            assert st == 422
            st, _ = await _api(app, "PATCH", f"/api/deals/engagements/{e1['engagement']['id']}", {"status": "offer_withdrawn"})
            assert st == 422
            holder["user"] = _user_for(fx, "admin", role_override="admin")
            st, _ = await _api(app, "POST", f"/api/deals/by-lead/{lead}/engagements", {"buyer_id": b3, "status": "selected"})
            assert st == 422
            st, _ = await _api(app, "PATCH", f"/api/deals/engagements/{e1['engagement']['id']}", {"status": "not_selected"})
            assert st == 422
            # Non-selected other pursuits remain editable/preserved (withdraw other buyer).
            holder["user"] = _user_for(fx, "dispo", role_override="employee")
            st, body = await _api(app, "PATCH", f"/api/deals/engagements/{e2['engagement']['id']}", {"status": "offer_withdrawn"})
            assert st == 200, body
            detail = await service.get_deal_by_lead(fx.org_id, lead)
            assert detail["deal"]["assignment_buyer_id"] == b1
            e1_row = await conn.fetchrow("SELECT status FROM deal_buyer_engagements WHERE id=$1", e1["engagement"]["id"])
            assert e1_row["status"] == "selected"
            # Withdrawing non-assigned buyer leaves signed assignment buyer unchanged.
            # Direct service current_user admin also cannot bypass without correction;
            # changing buyer on executed deal requires correction permission/reason.
            try:
                await service.upsert_deal(
                    fx.org_id, lead,
                    DealUpdateRequest(assignment_buyer_id=b2),
                    admin_id, current_user=_user_for(fx, "admin", role_override="admin"),
                )
                raise AssertionError("Buyer change without correction reason must fail")
            except DealValidationError:
                pass

            # Concurrent selection on a non-executed deal must stay consistent.
            lead2 = await fx.add_lead("concurrent", phone="6155550610", owner=dispo_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=9000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead2, _iso(days_ago=4),
            )
            c1 = await fx.add_buyer("conc1", phone="6155550611", owner=dispo_id)
            c2 = await fx.add_buyer("conc2", phone="6155550612", owner=dispo_id)
            await service.upsert_deal(fx.org_id, lead2, DealUpdateRequest(stage="buyer_interest"), admin_id)
            ce1 = await service.create_engagement(fx.org_id, lead2, BuyerEngagementCreateRequest(buyer_id=c1, status="interested"), admin_id)
            ce2 = await service.create_engagement(fx.org_id, lead2, BuyerEngagementCreateRequest(buyer_id=c2, status="interested"), admin_id)
            dsn = _dsn()
            p1 = await asyncpg.connect(dsn, statement_cache_size=0)
            p2 = await asyncpg.connect(dsn, statement_cache_size=0)
            extra_conns.extend([p1, p2])
            admin_user = _user_for(fx, "admin", role_override="admin")
            async def select_on(conn_i, engagement_id):
                s = DealService(conn_i)
                return await s.update_engagement(
                    fx.org_id, engagement_id,
                    BuyerEngagementUpdateRequest(status="selected"),
                    admin_id, current_user=admin_user,
                )
            results = await asyncio.gather(
                select_on(p1, ce1["engagement"]["id"]),
                select_on(p2, ce2["engagement"]["id"]),
                return_exceptions=True,
            )
            errors = [r for r in results if isinstance(r, Exception)]
            assert not errors, errors
            deal2 = await conn.fetchrow("SELECT assignment_buyer_id FROM deals WHERE lead_id=$1", lead2)
            selected_rows = await conn.fetch(
                "SELECT buyer_id FROM deal_buyer_engagements WHERE lead_id=$1 AND status='selected'", lead2
            )
            assert len(selected_rows) == 1
            assert selected_rows[0]["buyer_id"] == deal2["assignment_buyer_id"]
        finally:
            for c in extra_conns:
                try:
                    await c.close()
                except Exception:
                    pass
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_receipt_idempotency_retries_conflicts_concurrency_and_isolation():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_conns = []
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            admin_id = fx.operator_ids["admin"]
            mgr_id = fx.operator_ids["mgr"]
            dispo_user = _user_for(fx, "dispo", role_override="employee")
            mgr_user = _user_for(fx, "mgr", role_override="manager")
            service = DealService(conn)
            buyer = await fx.add_buyer("receiptbuyer", phone="6155550700", owner=dispo_id)
            closed_leads = []
            for idx in range(3):
                lead = await fx.add_lead(f"receipt{idx}", phone=f"615555070{idx+1}", owner=dispo_id)
                await conn.execute(
                    "UPDATE leads SET contract_signed_at=$2, offer_price=10000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                    lead, _iso(days_ago=10),
                )
                await service.create_engagement(fx.org_id, lead, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
                await service.upsert_deal(
                    fx.org_id, lead,
                    DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer,
                                      assignment_signed_at=_iso(days_ago=6), actual_assignment_fee=10000),
                    dispo_id,
                )
                await service.upsert_deal(fx.org_id, lead, DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=5)), tc_id)
                closed_leads.append(lead)
            lead_a, lead_b, lead_c = closed_leads
            rec_at = _iso(days_ago=4)
            first = await service.create_receipt(
                fx.org_id, lead_a,
                DealReceiptCreateRequest(amount="1000", received_at=rec_at, evidence_note="wire 1", idempotency_key="K1"),
                dispo_id, current_user=dispo_user,
            )
            rid1 = first["receipts"][0]["id"]
            events_first = len(first["events"])
            assert first["deal"]["funds_received"] == 1000.0
            # Identical retry returns original result, no duplicate receipt/event.
            retry = await service.create_receipt(
                fx.org_id, lead_a,
                DealReceiptCreateRequest(amount="1000", received_at=rec_at, evidence_note="wire 1", idempotency_key="K1"),
                dispo_id, current_user=dispo_user,
            )
            assert retry["deal"]["funds_received"] == 1000.0
            assert len(retry["receipts"]) == 1
            assert retry["receipts"][0]["id"] == rid1
            assert len(retry["events"]) == events_first
            # Conflict payload with same key fails safely, no mutation.
            try:
                await service.create_receipt(
                    fx.org_id, lead_a,
                    DealReceiptCreateRequest(amount="1100", received_at=rec_at, evidence_note="wire 1", idempotency_key="K1"),
                    dispo_id, current_user=dispo_user,
                )
                raise AssertionError("Conflicting idempotency payload must fail")
            except DealValidationError:
                pass
            unchanged = await service.get_deal_by_lead(fx.org_id, lead_a)
            assert unchanged["deal"]["funds_received"] == 1000.0
            assert len(unchanged["receipts"]) == 1
            # Independent identical partial receipt (same amount, different key/date).
            second = await service.create_receipt(
                fx.org_id, lead_a,
                DealReceiptCreateRequest(amount="1000", received_at=_iso(days_ago=3), evidence_note="wire 2", idempotency_key="K2"),
                dispo_id, current_user=dispo_user,
            )
            assert second["deal"]["funds_received"] == 2000.0
            assert len(second["receipts"]) == 2
            rid2 = next(r["id"] for r in second["receipts"] if r["id"] != rid1)
            # Correction retry with same key does not duplicate audit events; conflict fails.
            events_before = len(second["events"])
            corrected = await service.update_receipt(
                fx.org_id, rid1,
                DealReceiptUpdateRequest(amount="1200", correction_reason="Bank fee adjustment", idempotency_key="C1"),
                dispo_id, current_user=dispo_user,
            )
            assert corrected["deal"]["funds_received"] == 2200.0
            events_after = len(corrected["events"])
            assert events_after == events_before + 1
            corrected_retry = await service.update_receipt(
                fx.org_id, rid1,
                DealReceiptUpdateRequest(amount="1200", correction_reason="Bank fee adjustment", idempotency_key="C1"),
                dispo_id, current_user=dispo_user,
            )
            assert corrected_retry["deal"]["funds_received"] == 2200.0
            assert len(corrected_retry["events"]) == events_after
            try:
                await service.update_receipt(
                    fx.org_id, rid1,
                    DealReceiptUpdateRequest(amount="1300", correction_reason="Bank fee adjustment", idempotency_key="C1"),
                    dispo_id, current_user=dispo_user,
                )
                raise AssertionError("Conflicting correction key must fail")
            except DealValidationError:
                pass
            # No-op correction payload without key produces no duplicate audit event.
            noop = await service.update_receipt(
                fx.org_id, rid1,
                DealReceiptUpdateRequest(amount="1200", correction_reason="Same values replay"),
                dispo_id, current_user=dispo_user,
            )
            assert len(noop["events"]) == events_after
            # Void retry is idempotent, preserves totals and audit count.
            voided = await service.void_receipt(
                fx.org_id, rid2, DealReceiptVoidRequest(correction_reason="Duplicate wire", idempotency_key="V1"),
                mgr_id, current_user=mgr_user,
            )
            assert voided["deal"]["funds_received"] == 1200.0
            void_events = len(voided["events"])
            void_retry = await service.void_receipt(
                fx.org_id, rid2, DealReceiptVoidRequest(correction_reason="Duplicate wire", idempotency_key="V1"),
                mgr_id, current_user=mgr_user,
            )
            assert void_retry["deal"]["funds_received"] == 1200.0
            assert len(void_retry["events"]) == void_events
            try:
                await service.void_receipt(
                    fx.org_id, rid2, DealReceiptVoidRequest(correction_reason="Different reason conflict", idempotency_key="V1"),
                    mgr_id, current_user=mgr_user,
                )
                raise AssertionError("Conflicting void key must fail")
            except DealValidationError:
                pass
            # Concurrent retries with same key on separate connections -> single receipt/event.
            dsn = _dsn()
            p1 = await asyncpg.connect(dsn, statement_cache_size=0)
            p2 = await asyncpg.connect(dsn, statement_cache_size=0)
            extra_conns.extend([p1, p2])
            async def create_on(conn_i):
                s = DealService(conn_i)
                return await s.create_receipt(
                    fx.org_id, lead_b,
                    DealReceiptCreateRequest(amount="500", received_at=rec_at, evidence_note="concurrent wire", idempotency_key="K3"),
                    dispo_id, current_user=dispo_user,
                )
            results = await asyncio.gather(create_on(p1), create_on(p2))
            assert not [r for r in results if isinstance(r, Exception)]
            detail_b = await service.get_deal_by_lead(fx.org_id, lead_b)
            assert detail_b["deal"]["funds_received"] == 500.0
            active = [r for r in detail_b["receipts"] if r["status"] == "active"]
            assert len(active) == 1
            # Same key on a different deal/lead is isolated and creates its own receipt.
            other_deal = await service.create_receipt(
                fx.org_id, lead_c,
                DealReceiptCreateRequest(amount="500", received_at=rec_at, evidence_note="concurrent wire", idempotency_key="K3"),
                dispo_id, current_user=dispo_user,
            )
            assert other_deal["deal"]["funds_received"] == 500.0
            assert len(other_deal["receipts"]) == 1
        finally:
            for c in extra_conns:
                try:
                    await c.close()
                except Exception:
                    pass
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_analytics_discrepancies_fellthrough_averages_leak_closings_and_campaign_ledger():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=60)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            admin_user = _user_for(fx, "admin", role_override="admin")
            dispo_user = _user_for(fx, "dispo", role_override="employee")
            service = DealService(conn)
            buyer = await fx.add_buyer("analyticsbuyer", phone="6155550800", owner=dispo_id)
            camp_id = f"phase4-reg-camp-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, list_type, campaign_role,
                    market_city, market_state, source_channel
                ) VALUES ($1,'Regression Campaign',$2,$3,'AGENT','import_inventory','Nashville','TN','Zillow')
                """,
                camp_id, _iso(days_ago=20), fx.org_id,
            )

            async def new_lead(name: str, *, campaign_id=camp_id, acquired_days=10) -> str:
                lead = await fx.add_lead(name, phone=f"615555{abs(hash(name)) % 10000:04d}", owner=dispo_id, list_id=campaign_id)
                await conn.execute(
                    """
                    UPDATE leads SET contract_signed_at=$2, offer_price=10000000,
                           kanban_stage='Sent to Buyers', original_campaign_list_id=$3,
                           acquisition_source='Zillow', acquired_at=$4
                    WHERE id=$1
                    """,
                    lead, _iso(days_ago=20), campaign_id, _iso(days_ago=acquired_days),
                )
                return lead

            # Fell-through deal (current canonical deal), plus rejected buyer pursuit
            # on another deal that must NOT count as a deal falling through.
            lead_ft = await new_lead("fellthrough")
            await service.upsert_deal(fx.org_id, lead_ft, DealUpdateRequest(stage="negotiating"), dispo_id)
            await service.create_engagement(fx.org_id, lead_ft, BuyerEngagementCreateRequest(buyer_id=buyer, status="negotiating"), dispo_id)
            await service.upsert_deal(
                fx.org_id, lead_ft,
                DealUpdateRequest(stage="fell_through", fell_through_at=_iso(days_ago=3), fell_through_reason="Buyer financing"),
                dispo_id,
            )
            lead_reject = await new_lead("rejectedpursuit")
            await service.upsert_deal(fx.org_id, lead_reject, DealUpdateRequest(stage="buyer_interest"), dispo_id)
            e_rej = await service.create_engagement(
                fx.org_id, lead_reject,
                BuyerEngagementCreateRequest(buyer_id=buyer, status="offer_made", offer_amount=100000), dispo_id,
            )
            await service.update_engagement(
                fx.org_id, e_rej["engagement"]["id"],
                BuyerEngagementUpdateRequest(status="offer_rejected"), dispo_id,
            )

            # Closing target categories + campaign ledger + missing financials:
            async def closed_deal(name: str, *, target_days_ago, closed_days_ago, fee, receipts=()):
                lead = await new_lead(name)
                await service.create_engagement(fx.org_id, lead, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
                await service.upsert_deal(
                    fx.org_id, lead,
                    DealUpdateRequest(
                        stage="assignment_signed", assignment_buyer_id=buyer,
                        assignment_signed_at=_iso(days_ago=closed_days_ago + 3),
                        expected_assignment_fee=9000,
                        actual_assignment_fee=fee,
                        closing_coordinator_operator_id=tc_id,
                        closing_target_date=(datetime.now(timezone.utc) - timedelta(days=target_days_ago)).date().isoformat() if target_days_ago is not None else None,
                    ), dispo_id,
                )
                await service.upsert_deal(fx.org_id, lead, DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=closed_days_ago)), tc_id)
                for amount, rec_days in receipts:
                    await service.create_receipt(
                        fx.org_id, lead,
                        DealReceiptCreateRequest(amount=amount, received_at=_iso(days_ago=rec_days)),
                        dispo_id, current_user=dispo_user,
                    )
                return lead

            await closed_deal("close_early", target_days_ago=3, closed_days_ago=5, fee=9000)
            await closed_deal("close_ontime", target_days_ago=4, closed_days_ago=4, fee=9000, receipts=[("4000", 2)])
            await closed_deal("close_late", target_days_ago=6, closed_days_ago=4, fee=9000)
            await closed_deal("close_unknown", target_days_ago=None, closed_days_ago=3, fee=None)

            args = _period_args()
            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            rows = {p["operator_id"]: p for p in perf["people"]}
            dispo = rows[dispo_id]
            tc = rows[tc_id]
            # Fell-through period metric and evidence, deduped per deal; buyer
            # pursuit rejection is not a fell-through deal.
            assert dispo["raw_counts"]["deal_fell_through"] == 1
            assert dispo["metrics"]["dispositions"]["deal_fell_through"]["value"] == 1
            # Averages: results canonical only; unavailable when no eligible
            # assignment/close chronology, never zero, and absent from dispositions.
            assert "avg_days_contract_to_assignment" not in dispo["metrics"]["dispositions"]
            assert "actual_assignment_fee_cents" not in dispo["metrics"]["dispositions"]
            dispo = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            setter_results = dispo["my_scorecard"]["metrics"]["results"]
            avg = setter_results["avg_days_contract_to_assignment"]
            assert avg["available"] is False and avg["value"] is None
            assert dispo["my_scorecard"]["metrics"]["dispositions"].get("avg_days_contract_to_assignment") is None
            # Closing categories: early + on-time timely; late separate; unknown target excluded.
            assert tc["raw_counts"]["closings_coordinated"] == 4
            assert tc["raw_counts"]["on_time_closings"] == 2
            assert tc["raw_counts"]["late_closings"] == 1
            assert tc["raw_counts"]["unknown_target_closings"] == 1
            # Data quality missing deal financials populated from evidence.
            perf_team = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            dq = perf_team["aggregate"]["metrics"]["data_quality"]
            assert dq["deals_missing_financials"]["value"] >= 1
            drill_missing = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                selected_operator_id=dispo_id, metric="deals_missing_financials", **args,
            )
            assert drill_missing["total"] >= 1
            drill_ft = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                selected_operator_id=dispo_id, metric="deal_fell_through", **args,
            )
            assert drill_ft["total"] == 1
            assert drill_ft["items"][0]["entity_id"] == lead_ft

            # Scoped dedup leakage: an admin-only engagement contribution must not
            # appear in a team aggregate whose visible employees performed none.
            lead_admin = await new_lead("adminengagement")
            await service.create_engagement(
                fx.org_id, lead_admin, BuyerEngagementCreateRequest(buyer_id=buyer, status="interested"), admin_id,
            )
            scoped = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, full_id],
                is_admin=False, is_manager=True, **args,
            )
            assert scoped["aggregate"]["raw_counts"]["buyer_engagements"] == 0
            admin_perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            assert admin_perf["aggregate"]["raw_counts"]["buyer_engagements"] >= 1

            # Campaign aggregation uses authoritative active receipts, does not
            # double count deals across lead+buyer domains, and preserves unknown.
            camp = await PerformanceAnalyticsService(conn).get_campaigns(
                organization_id=fx.org_id, period="custom",
                start_date=args["start_date"], end_date=args["end_date"], domain="all",
            )
            assert camp["financial_basis"] == "cohort_lifetime_to_date"
            all_campaigns = {c["campaign_id"]: c for c in camp["campaigns"]}
            assert camp_id in all_campaigns
            summary = camp["summary"]
            # Four closed lead deals + fell-through/rejected leads; deals closed
            # counted once (lead preferred) not duplicated by buyer cohort rows.
            closed_leads = {"close_early", "close_ontime", "close_late", "close_unknown"}
            assert summary["deals_closed"] == 4
            assert summary["actual_assignment_fee"] == 3 * 9000
            assert summary["financial_completeness"]["actual_assignment_fee"]["known_count"] == 3
            assert summary["financial_completeness"]["actual_assignment_fee"]["unknown_count"] == 1
            assert summary["financial_completeness"]["actual_assignment_fee"]["completeness"] == "partial"
            # Only one $4,000 receipt exists (close_ontime) -> lifetime funds known,
            # other closed deals lack receipts so funds completeness is partial.
            assert summary["funds_received"] == 4000
            assert summary["financial_completeness"]["funds_received"]["known_count"] == 1
            assert summary["financial_completeness"]["funds_received"]["unknown_count"] == 3
            assert summary["financial_completeness"]["funds_received"]["completeness"] == "partial"
            # Cross-check no buyer-domain financial duplicate.
            camp_buyer = await PerformanceAnalyticsService(conn).get_campaigns(
                organization_id=fx.org_id, period="custom",
                start_date=args["start_date"], end_date=args["end_date"], domain="buyer",
            )
            # Buyer domain still reports its own single view without adding lead
            # totals into the multi-domain summary test above.
            assert camp_buyer["financial_basis"] == "cohort_lifetime_to_date"
        finally:
            try:
                # Detach test campaign from contacts before fixture cleanup/org deletion.
                await conn.execute(
                    "UPDATE leads SET list_id = $2, original_campaign_list_id = NULL WHERE original_campaign_list_id LIKE $1",
                    f"phase4-reg-camp-{fx.tag}%", fx.list_id,
                )
                await conn.execute(
                    "DELETE FROM campaign_memberships WHERE campaign_list_id LIKE $1",
                    f"phase4-reg-camp-{fx.tag}%",
                )
                await conn.execute(
                    "DELETE FROM campaign_import_batches WHERE campaign_list_id LIKE $1",
                    f"phase4-reg-camp-{fx.tag}%",
                )
                await conn.execute(
                    "DELETE FROM campaign_lists WHERE id LIKE $1",
                    f"phase4-reg-camp-{fx.tag}%",
                )
            except Exception:
                pass
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_lazy_sections_targeted_drilldown_and_meaningful_workflow_dedupe():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=20)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            setter_un = _user_for(fx, "rep-a")["username"]
            mgr_id = fx.operator_ids["mgr"]

            # Real meaningful-interaction workflow helper: two calls to same call
            # source dedupe idempotently; manual interaction does not inflate the
            # aligned call-human meaningful numerator.
            lead = await fx.add_lead("miflow", phone="6155550900", owner=setter_id)
            human_call = await _add_call(
                conn, fx, actor_id=setter_id, username=setter_un,
                business_outcome="productive_conversation", outcome_state="recorded",
                dispatch_state="initiated", provider_status="completed", lead_id=lead,
            )
            r1 = await record_meaningful_interaction(
                conn, entity_type="lead", entity_id=lead, organization_id=fx.org_id,
                source_type="call", source_id=human_call, notes="Workflow linked",
                logged_by_operator_id=setter_id, occurred_at=_iso(hours_ago=1),
            )
            r2 = await record_meaningful_interaction(
                conn, entity_type="lead", entity_id=lead, organization_id=fx.org_id,
                source_type="call", source_id=human_call, notes="Duplicate retry",
                logged_by_operator_id=setter_id, occurred_at=_iso(hours_ago=1),
            )
            assert r1["inserted"] is True
            assert r2["inserted"] is False
            await record_meaningful_interaction(
                conn, entity_type="lead", entity_id=lead, organization_id=fx.org_id,
                source_type="manual_conversation", source_id=None, notes="Manual note",
                logged_by_operator_id=setter_id, occurred_at=_iso(hours_ago=1),
            )
            args = _period_args()
            svc = PerformanceAnalyticsService(conn)
            perf = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            sc = perf["my_scorecard"]
            assert sc["metrics"]["activity"]["human_contacts"]["value"] == 1
            assert sc["metrics"]["activity"]["meaningful_human_contacts"]["value"] == 1
            assert sc["metrics"]["activity"]["meaningful_conversations"]["value"] == 2
            assert sc["metrics"]["conversion"]["meaningful_conversation_rate"]["value"] == 1.0
            # Correction from human outcome to no_answer updates canonical metric once; numerator aligns/excludes.
            await conn.execute("UPDATE call_logs SET business_outcome='no_answer' WHERE id=$1", human_call)
            perf2 = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            sc2 = perf2["my_scorecard"]
            assert sc2["metrics"]["activity"]["human_contacts"]["value"] == 0
            assert sc2["metrics"]["activity"]["meaningful_human_contacts"]["value"] == 0
            assert sc2["metrics"]["conversion"]["meaningful_conversation_rate"]["available"] is False
            # Restore human for drilldown reconciliation.
            await conn.execute("UPDATE call_logs SET business_outcome='productive_conversation' WHERE id=$1", human_call)

            # Targeted drilldown SQL count and exact reconciliation.
            class CountConn:
                def __init__(self, inner):
                    self.inner = inner
                    self.count = 0
                async def fetch(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetch(q, *a, **k)
                async def fetchrow(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetchrow(q, *a, **k)
                async def fetchval(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetchval(q, *a, **k)
                async def execute(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.execute(q, *a, **k)
            counting = CountConn(conn)
            drill = await PerformanceAnalyticsService(counting).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=None, metric="human_contacts", **args,
            )
            assert drill["total"] == 1
            assert drill["items"][0]["source_id"] == human_call
            assert counting.count <= 4  # targeted queries only, not full collector

            # Lazy sections: workload-only avoids full calls/milestone/deal scans.
            class SectionCount:
                def __init__(self, inner):
                    self.inner = inner
                    self.count = 0
                async def fetch(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetch(q, *a, **k)
                async def fetchrow(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetchrow(q, *a, **k)
                async def fetchval(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.fetchval(q, *a, **k)
                async def execute(self, q, *a, **k):
                    self.count += 1
                    return await self.inner.execute(q, *a, **k)
            full_counter = SectionCount(conn)
            t0 = time.perf_counter()
            full = await PerformanceAnalyticsService(full_counter).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, setter_id],
                is_admin=False, is_manager=True, **args,
            )
            full_ms = (time.perf_counter() - t0) * 1000
            workload_counter = SectionCount(conn)
            t0 = time.perf_counter()
            workload = await PerformanceAnalyticsService(workload_counter).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, setter_id],
                is_admin=False, is_manager=True, sections={"workload"}, view="team", **args,
            )
            workload_ms = (time.perf_counter() - t0) * 1000
            assert workload["sections"] == ["workload"]
            assert workload_counter.count < full_counter.count
            assert workload_ms < max(full_ms, 1.0) * 1.5
            # Sections gate category computation: workload-only omits unrelated
            # metric groups instead of reporting them as misleading zeros.
            assert "activity" not in workload["aggregate"]["metrics"]
            assert "activity" not in workload["people"][0]["metrics"]
            assert full["aggregate"]["metrics"]["activity"]["valid_attempts"]["value"] >= 1
            # Company view omits per-person metrics/raw counts and role cards (lazy payload).
            company = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, view="company", sections={"scorecards"}, **args,
            )
            assert company["people"]
            assert all(p.get("metrics") is None and p.get("role_scorecards") is None for p in company["people"])
            assert company["aggregate"]["metrics"]["activity"]["valid_attempts"]["value"] >= 1
            # Team view: slim role scorecards (no duplicated all_metrics) + compact metrics.
            team = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, setter_id, full_id],
                is_admin=False, is_manager=True, view="team", sections={"scorecards"}, **args,
            )
            for person in team["people"]:
                for card in (person.get("role_scorecards") or {}).values():
                    assert "all_metrics" not in card
                if person.get("metrics") is not None:
                    assert set(person["metrics"].keys()) <= {"activity", "results", "workload"}
            # Company view is forbidden for non-admins.
            try:
                await PerformanceAnalyticsService(conn).get_performance(
                    organization_id=fx.org_id, visible_operator_ids=[setter_id],
                    is_admin=False, is_manager=False, view="company", sections={"scorecards"}, **args,
                )
                raise AssertionError("Company view must require admin")
            except PermissionError:
                pass
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_selective_performance_matches_full_and_data_quality_nonzero():
    """Data-quality aggregates must match the canonical full request and stay
    nonzero when the lightweight data_quality-only section is requested."""

    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, _dispo_un, _tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            setter_un = f"rep-a-{fx.tag}"
            full_un = f"rep-b-{fx.tag}"
            args = _period_args()

            # Two pending required outcomes, one legacy-era call, an unattributed
            # call with no actor, a legacy-username-only unattributed call, and an
            # out-of-scope employee's call.
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome=None, outcome_state="required")
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome=None, outcome_state="required")
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome=None, outcome_state="not_required",
                            disposition="no answer", duration=10)
            await _add_call(conn, fx, actor_id=None, username=None,
                            business_outcome="no_answer", outcome_state="recorded", duration=5)
            await _add_call(conn, fx, actor_id=None, username=f"unknown-{fx.tag}",
                            business_outcome="no_answer", outcome_state="recorded", duration=5)
            await _add_call(conn, fx, actor_id=full_id, username=full_un,
                            business_outcome="productive_conversation", duration=60)

            # Closed deal missing fee, costs and receipts, credited to dispo.
            lead = await fx.add_lead("dqfin", phone="6155550999", owner=dispo_id)
            closed_at = _iso(days_ago=2)
            deal_id = f"deal-dq-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deals (
                    id, organization_id, lead_id, stage, closed_at,
                    actual_assignment_fee_cents, actual_assignment_costs_cents,
                    created_at, updated_at
                ) VALUES ($1,$2,$3,'closed',$4,NULL,NULL,$5,$5)
                """,
                deal_id, fx.org_id, lead, closed_at, _now(),
            )
            await conn.execute(
                """
                INSERT INTO relationship_contributions (
                    id, organization_id, entity_type, entity_id, lead_id,
                    operator_id, contribution_type, source_type, source_id,
                    occurred_at, attribution_basis, metadata_json, created_at
                ) VALUES ($1,$2,'deal',$3,$4,$5,'deal_closed','deal',$3,$6,'recorded','{}',$7)
                """,
                f"rc-dq-{fx.tag}", fx.org_id, deal_id, lead, dispo_id, closed_at, _now(),
            )

            svc = PerformanceAnalyticsService(conn)
            full_admin = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            dq_admin = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, view="company",
                sections={"data_quality"}, **args,
            )
            dq_keys = (
                "calls_missing_outcome", "unattributed_calls", "legacy_calls",
                "contacts_missing_source", "deals_missing_financials",
                "operators_without_role_history",
            )
            for key in dq_keys:
                full_value = full_admin["aggregate"]["metrics"]["data_quality"][key]["value"]
                selective_value = dq_admin["aggregate"]["metrics"]["data_quality"][key]["value"]
                assert selective_value == full_value, (key, selective_value, full_value)
            admin_metrics = dq_admin["aggregate"]["metrics"]["data_quality"]
            assert admin_metrics["calls_missing_outcome"]["value"] == 2
            assert admin_metrics["unattributed_calls"]["value"] >= 2
            assert admin_metrics["legacy_calls"]["value"] >= 1
            assert admin_metrics["deals_missing_financials"]["value"] >= 1
            assert admin_metrics["contacts_missing_source"]["value"] >= 1

            # Team scope equivalence (includes dispo so missing financials are in scope).
            team_scope = [mgr_id, setter_id, full_id, dispo_id]
            team_full = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=team_scope,
                is_admin=False, is_manager=True, **args,
            )
            team_dq = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=team_scope,
                is_admin=False, is_manager=True, view="team",
                sections={"data_quality"}, **args,
            )
            for key in dq_keys:
                full_value = team_full["aggregate"]["metrics"]["data_quality"][key]["value"]
                selective_value = team_dq["aggregate"]["metrics"]["data_quality"][key]["value"]
                assert selective_value == full_value, (key, selective_value, full_value)
            assert team_dq["aggregate"]["metrics"]["data_quality"]["calls_missing_outcome"]["value"] == 2
            assert team_dq["aggregate"]["metrics"]["data_quality"]["deals_missing_financials"]["value"] == 1
            assert team_dq["aggregate"]["metrics"]["data_quality"]["unattributed_calls"]["value"] == 0

            # Personal detail equivalence and selector query scoping.
            person_full = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, is_admin=False, is_manager=False,
                view="detail", **args,
            )
            person_dq = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, is_admin=False, is_manager=False,
                view="detail", sections={"data_quality"}, **args,
            )
            for key in dq_keys:
                full_value = person_full["my_scorecard"]["metrics"]["data_quality"][key]["value"]
                selective_value = person_dq["my_scorecard"]["metrics"]["data_quality"][key]["value"]
                assert selective_value == full_value, (key, selective_value, full_value)
            assert person_dq["my_scorecard"]["metrics"]["data_quality"]["calls_missing_outcome"]["value"] == 2
            assert person_dq["my_scorecard"]["metrics"]["data_quality"]["unattributed_calls"]["value"] == 0

            class TrackingConn:
                def __init__(self, inner):
                    self.inner = inner
                    self.queries = []

                async def fetch(self, q, *a, **k):
                    rows = await self.inner.fetch(q, *a, **k)
                    self.queries.append((q, rows))
                    return rows

                async def fetchrow(self, q, *a, **k):
                    self.queries.append((q, []))
                    return await self.inner.fetchrow(q, *a, **k)

                async def fetchval(self, q, *a, **k):
                    self.queries.append((q, []))
                    return await self.inner.fetchval(q, *a, **k)

                async def execute(self, q, *a, **k):
                    self.queries.append((q, []))
                    return await self.inner.execute(q, *a, **k)

            scoped = TrackingConn(conn)
            await PerformanceAnalyticsService(scoped).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, is_admin=False, is_manager=False,
                view="detail", sections={"scorecards"}, **args,
            )
            call_queries = [
                rows for sql, rows in scoped.queries
                if "FROM call_logs" in sql and "contact_meaningful_interactions" not in sql
            ]
            assert call_queries
            for rows in call_queries:
                for row in rows:
                    record = dict(row)
                    assert record.get("initiated_by_operator_id") in (None, setter_id)
                    assert record.get("answered_by_operator_id") in (None, setter_id)

            full_tracked = TrackingConn(conn)
            await PerformanceAnalyticsService(full_tracked).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=setter_id, is_admin=False, is_manager=False,
                view="detail", **args,
            )
            assert len(scoped.queries) < len(full_tracked.queries)
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_selective_sections_omit_uncomputed_metric_groups():
    """Skipped collector sections must be absent, not reported as zeros."""

    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, _d, _t = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            del dispo_id, tc_id
            args = _period_args()
            svc = PerformanceAnalyticsService(conn)

            rel = await svc.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id, setter_id, full_id],
                is_admin=False, is_manager=True, view="team",
                sections={"relationships"}, **args,
            )
            assert set(rel["aggregate"]["metrics"].keys()) == {"relationships", "workload"}
            assert set(rel["aggregate"]["metrics"]["workload"].keys()) == {
                "overdue_relationship_maintenance"
            }
            for person in rel["people"]:
                assert set(person["metrics"].keys()) <= {"relationships", "workload"}
                assert "activity" not in person["metrics"]

            dq = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, view="company",
                sections={"data_quality"}, **args,
            )
            assert set(dq["aggregate"]["metrics"].keys()) == {"data_quality"}
            assert dq["data_quality"]["metrics"] is not None
            assert "results" not in dq["aggregate"]["metrics"]

            scorecards = await svc.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, view="company",
                sections={"scorecards"}, **args,
            )
            assert set(scorecards["aggregate"]["metrics"].keys()) == {
                "activity", "productivity", "conversion", "results", "dispositions"
            }
            assert scorecards["data_quality"]["metrics"] is None
            assert "data_quality" not in scorecards["aggregate"]["metrics"]
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())

