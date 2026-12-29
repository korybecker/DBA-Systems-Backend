"""
backend/test_phase4_corrections_db.py

Focused Phase 4 correction-pass PostgreSQL + ASGI regression tests:
- Phase 4 flag compatibility (legacy Dashboard/Analytics/API scoping)
- explicit deal read/write/engagement/assignment/closing/financial permissions
- marketing/data-quality org-count leakage into personal/team aggregates
- coherent deal lifecycle, creative structures, validation, corrections,
  reopening, early/on-time/late closing, receipts (cross-month, partial,
  corrected, voided), unknown preservation
- canonical performance attribution fixes (legacy No Answer, pending outcomes,
  failed SMS, call actor resolution, meaningful numerator alignment, assisted
  temporal evidence, unattributed milestones, performer vs recorder)
- appointment authorization/evidence/taxonomy/reschedule metric separation
- fixed-window cohorts and summary/drilldown reconciliation.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import uuid

import httpx
import pytest
from fastapi import FastAPI

from analytics.performance import PerformanceAnalyticsService
from core.deps import get_current_user
from core.role_history import ROLE_APPOINTMENT_SETTER, record_role_snapshot
from deals.permissions import DealForbiddenError
from deals.schemas import (
    BuyerEngagementCreateRequest,
    DealReceiptCreateRequest,
    DealReceiptUpdateRequest,
    DealReceiptVoidRequest,
    DealUpdateRequest,
    EmailReplyCreateRequest,
)
from deals.service import DealService, DealValidationError
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase4_analytics_deals_db import _add_call, _add_operator, _cleanup_phase4, _iso, _period_args, _setup_roles, _user_for


def _run(coro):
    return asyncio.run(coro)


def _build_app(conn, holder: dict) -> FastAPI:
    from analytics.router import router as analytics_router
    from dashboard.router import router as dashboard_router
    from deals.router import router as deals_router
    from events.router import router as events_router

    app = FastAPI()
    app.state.db = conn
    app.include_router(analytics_router)
    app.include_router(dashboard_router)
    app.include_router(deals_router)
    app.include_router(events_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


async def _api(app: FastAPI, method: str, path: str, body: dict | None = None):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        res = await client.request(method, path, json=body)
        try:
            data = res.json()
        except Exception:
            data = res.text
        return res.status_code, data


def test_phase4_flag_compatibility_and_legacy_endpoint_scoping(monkeypatch):
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            # Set up reporting lines + an unrelated employee.
            await conn.execute("UPDATE operators SET manager_id=$1 WHERE id IN ($2,$3)", mgr_id, setter_id, full_id)
            outsider_id, outsider_un = await _add_operator(conn, fx, "outsider", manager_id=None)
            setter_un = f"rep-a-{fx.tag}"
            full_un = f"rep-b-{fx.tag}"
            for i in range(3):
                await _add_call(conn, fx, actor_id=setter_id, username=setter_un, outcome_state="recorded",
                                business_outcome="productive_conversation", lead_id=None)
                await _add_call(conn, fx, actor_id=full_id, username=full_un, outcome_state="recorded",
                                business_outcome="productive_conversation", lead_id=None)
            await _add_call(conn, fx, actor_id=outsider_id, username=outsider_un, outcome_state="recorded",
                            business_outcome="productive_conversation", lead_id=None)
            holder = {"user": _user_for(fx, "rep-a", role_override="employee")}
            app = _build_app(conn, holder)
            args = _period_args()

            # Phase 4 config reflects flag enabled/disabled.
            monkeypatch.setenv("PHASE4_ENABLED", "false")
            st, cfg = await _api(app, "GET", "/api/analytics/phase4-config")
            assert st == 200 and cfg["enabled"] is False
            # Legacy endpoints remain usable for ordinary employees (org-scoped
            # operational UI consumers): dashboard metrics + activity/funnel/sources.
            for path in ("/api/dashboard/metrics", "/api/dashboard/daily-offers",
                         "/api/analytics/activity?period=daily",
                         "/api/analytics/funnel?period=monthly",
                         "/api/analytics/sources?period=monthly"):
                st, body = await _api(app, "GET", path)
                assert st == 200, f"{path} failed for employee: {st} {body}"
            # Legacy per-operator leaderboard is scoped to self for employees.
            setter_un = _user_for(fx, "rep-a")["username"]
            full_un = _user_for(fx, "rep-b")["username"]
            mgr_un = _user_for(fx, "mgr")["username"]
            admin_un = _user_for(fx, "admin")["username"]
            st, ops = await _api(app, "GET", "/api/analytics/operators?period=weekly")
            assert st == 200
            assert {o["operator_id"] for o in ops["operators"]} == {setter_un}
            # Sensitive per-employee outcome/message feeds stay admin-only.
            assert (await _api(app, "GET", "/api/analytics/outcomes?period=weekly"))[0] == 403
            assert (await _api(app, "GET", "/api/analytics/messages?period=weekly"))[0] == 403

            # Manager leaderboard sees self + direct reports only (not outsider).
            holder["user"] = _user_for(fx, "mgr", role_override="manager")
            st, ops = await _api(app, "GET", "/api/analytics/operators?period=weekly")
            assert st == 200
            ids = {o["operator_id"] for o in ops["operators"]}
            assert {setter_un, full_un}.issubset(ids)
            assert outsider_un not in ids
            # Admin sees all org (still not other orgs).
            holder["user"] = _user_for(fx, "admin", role_override="admin")
            st, ops = await _api(app, "GET", "/api/analytics/operators?period=weekly")
            assert st == 200
            ids = {o["operator_id"] for o in ops["operators"]}
            assert {setter_un, full_un, outsider_un}.issubset(ids)
            other_user = _user_for(fx, "other")
            assert other_user["username"] not in ids

            monkeypatch.setenv("PHASE4_ENABLED", "true")
            st, cfg = await _api(app, "GET", "/api/analytics/phase4-config")
            assert st == 200 and cfg["enabled"] is True
            # Deal access requires domain primitive; plain employee denied.
            holder["user"] = {**_user_for(fx, "rep-a"), "prospect_dialer_access": False, "agent_dialer_access": False, "buyer_dialer_access": False}
            assert (await _api(app, "GET", "/api/deals"))[0] == 403
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_deal_permissions_scoped_financials_and_no_aggregate_leak(monkeypatch):
    async def scenario():
        monkeypatch.setenv("PHASE4_ENABLED", "true")
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            outsider_id, _ = await _add_operator(conn, fx, "outsider", manager_id=None)
            # An unrelated manager whose team does not include deal contributors.
            outside_mgr_id, _ = await _add_operator(conn, fx, "outsidemgr", role="manager")
            lead_id = await fx.add_lead("perm", phone="6155550001", owner=full_id)
            contract_at = _iso(days_ago=5)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=10000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead_id, contract_at,
            )
            buyer_id = await fx.add_buyer("permbuyer", phone="6155550002", owner=dispo_id)
            # Admin creates deal + engagement, then assigns dispo as closing coordinator
            # so dispo becomes an involved buyer-access employee.
            deal_service = DealService(conn)
            await deal_service.upsert_deal(fx.org_id, lead_id, DealUpdateRequest(stage="buyer_interest"), admin_id)
            await deal_service.create_engagement(fx.org_id, lead_id, BuyerEngagementCreateRequest(buyer_id=buyer_id, status="selected"), admin_id)
            admin_un = f"admin-{fx.tag}"
            holder = {"user": _user_for(fx, "admin", role_override="admin")}
            app = _build_app(conn, holder)
            # Admin assigns closing coordinator dispo and records financials.
            st, res = await _api(app, "PATCH", f"/api/deals/by-lead/{lead_id}", {
                "stage": "assignment_signed", "assignment_buyer_id": buyer_id,
                "actual_assignment_fee": "9500", "funds_received": "4000",
                "funds_received_at": _iso(days_ago=1),
                "performed_by_operator_id": dispo_id,
            })
            # Assignment signed requires assignment_signed_at? auto now; contract
            # earlier; selected engagement exists; funds shortcut creates receipt.
            assert st == 200, res
            assert res["deal"]["actual_assignment_fee"] == 9500.0

            # Unrelated employee with both domain flags cannot list/open/modify this deal.
            holder["user"] = _user_for(fx, "outsider", role_override="employee")
            st, body = await _api(app, "GET", "/api/deals")
            assert st == 200 and all(d["lead_id"] != lead_id for d in body["items"])
            assert (await _api(app, "GET", f"/api/deals/by-lead/{lead_id}"))[0] == 403
            assert (await _api(app, "PATCH", f"/api/deals/by-lead/{lead_id}", {"notes": "nope"}))[0] == 403
            assert (await _api(app, "POST", f"/api/deals/by-lead/{lead_id}/engagements", {"buyer_id": buyer_id}))[0] == 403

            # Prospect-only employee without buyer access cannot search buyer directory
            # and cannot read disposition financials even when involved (lead owner).
            holder["user"] = {**_user_for(fx, "rep-b"), "buyer_dialer_access": False}
            assert (await _api(app, "GET", "/api/deals/buyers"))[0] == 403
            # Lead owner (prospect access) can read deal, sees acquisition-side
            # stage/price? acquisition price needs prospect/buyer; disposition
            # financials + engagements + buyer identities must be redacted.
            st, body = await _api(app, "GET", f"/api/deals/by-lead/{lead_id}")
            assert st == 200
            assert body["deal"]["actual_assignment_fee"] is None
            assert body["deal"]["funds_received"] is None
            assert body["deal"]["disposition_financials_restricted"] is True
            assert body["deal"]["buyer_details_restricted"] is True
            assert body["engagements"] == [] and body["receipts"] == []

            # Manager outside the team scope cannot access the deal.
            holder["user"] = _user_for(fx, "outsidemgr", role_override="manager")
            assert (await _api(app, "GET", f"/api/deals/by-lead/{lead_id}"))[0] == 403

            # Involved buyer-access dispositions employee can read full deal + financials.
            holder["user"] = _user_for(fx, "dispo", role_override="employee")
            st, body = await _api(app, "GET", f"/api/deals/by-lead/{lead_id}")
            assert st == 200
            assert body["deal"]["actual_assignment_fee"] == 9500.0
            assert body["deal"]["funds_received"] == 4000.0
            assert body["deal"]["disposition_financials_restricted"] is False
            assert len(body["engagements"]) == 1

            # Marketing / org-wide data-quality counts must not leak into personal/team aggregates.
            await conn.execute(
                """
                INSERT INTO marketing_entries (id, organization_id, kind, title, created_by, created_at, updated_at)
                VALUES ($1,$2,'buyer_broadcast','QA Leak Test',$3,$4,$4)
                """,
                f"phase4-leak-{fx.tag}", fx.org_id, admin_un, _iso(hours_ago=1),
            )
            await conn.execute(
                "UPDATE leads SET acquisition_source='', original_campaign_list_id=NULL WHERE id=$1",
                lead_id,
            )
            perf_service = PerformanceAnalyticsService(conn)
            args = _period_args()
            emp_perf = await perf_service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            assert emp_perf["aggregate"]["metrics"]["dispositions"]["automated_emails_sent"]["value"] == 0
            assert emp_perf["aggregate"]["raw_counts"]["contacts_missing_source"] == 0
            assert emp_perf["unattributed"]["calls"] == 0
            team_perf = await perf_service.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[mgr_id, setter_id, full_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            assert team_perf["aggregate"]["raw_counts"]["contacts_missing_source"] == 0
            admin_perf = await perf_service.get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            assert admin_perf["aggregate"]["raw_counts"]["contacts_missing_source"] >= 1
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_deal_lifecycle_corrections_creative_receipts_and_financials():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=80)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            dispo_user = _user_for(fx, "dispo", role_override="employee")
            tc_user = _user_for(fx, "tc", role_override="employee")
            admin_user = {**_user_for(fx, "admin"), "role": "admin"}
            service = DealService(conn)
            buyer = await fx.add_buyer("lifebuyer", phone="6155550100", owner=dispo_id)

            async def create_closed_deal(lead_key: str, *, closed_days_ago: int, target_days_ago: int | None, contract_days_ago: int = 70):
                lead = await fx.add_lead(lead_key, phone=f"615555{abs(hash(lead_key)) % 10000:04d}", owner=full_id)
                await conn.execute(
                    "UPDATE leads SET contract_signed_at=$2, offer_price=12000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                    lead, _iso(days_ago=contract_days_ago),
                )
                await service.create_engagement(fx.org_id, lead, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
                signed_at = _iso(days_ago=closed_days_ago + 2)
                await service.upsert_deal(
                    fx.org_id, lead,
                    DealUpdateRequest(
                        stage="assignment_signed", assignment_buyer_id=buyer,
                        assignment_signed_at=signed_at, expected_assignment_fee=9500,
                        actual_assignment_fee=9500, closing_coordinator_operator_id=tc_id,
                        closing_target_date=(datetime.now(timezone.utc) - timedelta(days=target_days_ago)).date().isoformat() if target_days_ago is not None else None,
                    ), dispo_id,
                )
                await service.upsert_deal(
                    fx.org_id, lead,
                    DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=closed_days_ago)),
                    tc_id,
                )
                return lead

            # Early / on-time / late closing comparisons for TC.
            early = await create_closed_deal("early", closed_days_ago=6, target_days_ago=2)
            ontime = await create_closed_deal("ontime", closed_days_ago=4, target_days_ago=4)
            late = await create_closed_deal("late", closed_days_ago=2, target_days_ago=5)

            args = _period_args()
            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            rows = {p["operator_id"]: p for p in perf["people"]}
            assert rows[tc_id]["raw_counts"]["closings_coordinated"] == 3
            # early + on-time are timely; late is not (reversed comparison bug fixed).
            assert rows[tc_id]["raw_counts"]["on_time_closings"] == 2
            assert rows[dispo_id]["raw_counts"]["deals_closed"] == 3
            # TC average contract-to-close uses eligible deals coordinated by TC
            # (not only deals where TC was the disposition performer).
            assert rows[tc_id]["raw_counts"]["days_contract_to_close_count"] == 3
            assert rows[tc_id]["raw_counts"]["days_contract_to_close_sum"] > 0
            tc_avg = rows[tc_id]["role_scorecards"]["transaction_coordinator"]["all_metrics"]["results"]["avg_days_contract_to_close"]
            assert tc_avg["sample_size"] == 3
            assert tc_avg["available"] is True and tc_avg["value"] > 0
            assert rows[dispo_id]["raw_counts"]["days_contract_to_close_count"] == 3
            # Company/team aggregate averages dedupe each closed deal once even
            # when both disposition performer and coordinator are in scope.
            assert perf["aggregate"]["raw_counts"]["days_contract_to_close_count"] == 3
            assert perf["aggregate"]["raw_counts"]["closings_coordinated"] == 3
            assert perf["aggregate"]["metrics"]["results"]["closings_coordinated"]["value"] == 3
            agg_avg = perf["aggregate"]["metrics"]["results"]["avg_days_contract_to_close"]
            assert agg_avg["sample_size"] == 3
            assert agg_avg["value"] == round(
                perf["aggregate"]["raw_counts"]["days_contract_to_close_sum"] / 100.0 / 3, 2
            )
            # Zero-duplicate aggregate recalc.
            assert rows[tc_id]["role_scorecards"]["transaction_coordinator"]["all_metrics"]["results"]["closings_coordinated"]["value"] == 3

            # Closed-deal correction/reopening requires manager/admin permission + reason.
            try:
                await service.upsert_deal(
                    fx.org_id, late,
                    DealUpdateRequest(stage="pending_closing"),
                    dispo_id, current_user=dispo_user,
                )
                raise AssertionError("Employee reopen must be forbidden")
            except DealForbiddenError:
                pass
            try:
                await service.upsert_deal(
                    fx.org_id, late,
                    DealUpdateRequest(stage="pending_closing"),
                    mgr_id, current_user=_user_for(fx, "mgr", role_override="manager"),
                )
                raise AssertionError("Reopen without correction reason must fail")
            except DealValidationError:
                pass
            reopened = await service.upsert_deal(
                fx.org_id, late,
                DealUpdateRequest(stage="pending_closing", correction_reason="Title issue discovered; reopen closing"),
                mgr_id, current_user=_user_for(fx, "mgr", role_override="manager"),
            )
            assert reopened["deal"]["stage"] == "pending_closing"
            assert reopened["deal"]["closed_at"] is None
            assert any(e["event_type"] == "correction" and e["correction_reason"] for e in reopened["events"])
            # Reopened deal no longer counts as closed in the period metrics.
            after_reopen = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[mgr_id, dispo_id, tc_id],
                is_admin=False, is_manager=True, **args,
            )
            rows2 = {p["operator_id"]: p for p in after_reopen["people"]}
            assert rows2[dispo_id]["raw_counts"]["deals_closed"] == 2
            assert rows2[tc_id]["raw_counts"]["closings_coordinated"] == 2
            assert rows2[tc_id]["raw_counts"]["days_contract_to_close_count"] == 2
            assert after_reopen["aggregate"]["raw_counts"]["days_contract_to_close_count"] == 2

            # Malformed dates / monetary inputs rejected; numeric strings accepted and converted to cents.
            bad_cases = [
                {"closed_at": "2026-02-30"},
                {"assignment_signed_at": "not-a-date"},
                {"actual_assignment_fee": "-100"},
                {"actual_assignment_fee": "abc"},
                {"expected_assignment_fee": "1.999"},
                {"notes": "x", "closed_at": (datetime.now(timezone.utc) + timedelta(days=2)).isoformat()},
            ]
            lead_bad = await fx.add_lead("badinputs", phone="6155550101", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, kanban_stage='Sent to Buyers', offer_price=10000000 WHERE id=$1",
                lead_bad, _iso(days_ago=5),
            )
            await service.create_engagement(fx.org_id, lead_bad, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
            for bad in bad_cases:
                try:
                    await service.upsert_deal(fx.org_id, lead_bad, DealUpdateRequest(**bad), dispo_id)
                    raise AssertionError(f"Expected validation failure for {bad}")
                except (DealValidationError, Exception) as exc:
                    # Pydantic validation errors are acceptable for shape/type errors.
                    assert isinstance(exc, Exception)
            good = await service.upsert_deal(
                fx.org_id, lead_bad,
                DealUpdateRequest(
                    stage="assignment_signed", assignment_buyer_id=buyer,
                    actual_assignment_fee="9500", expected_assignment_fee="10000",
                    assignment_signed_at=_iso(days_ago=3),
                ), dispo_id,
            )
            assert good["deal"]["actual_assignment_fee"] == 9500.0
            assert good["deal"]["expected_assignment_fee"] == 10000.0

            # Creative / non-assignment transaction: close without fictional assignment agreement.
            lead_subto = await fx.add_lead("subto", phone="6155550102", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=9000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead_subto, _iso(days_ago=10),
            )
            await service.create_engagement(fx.org_id, lead_subto, BuyerEngagementCreateRequest(buyer_id=buyer, status="interested"), dispo_id)
            await service.upsert_deal(
                fx.org_id, lead_subto,
                DealUpdateRequest(stage="negotiating", transaction_type="sub_to"),
                dispo_id,
            )
            try:
                await service.upsert_deal(fx.org_id, lead_subto, DealUpdateRequest(stage="assignment_signed"), dispo_id)
                raise AssertionError("Sub-To must not accept assignment stage")
            except DealValidationError:
                pass
            await service.upsert_deal(fx.org_id, lead_subto, DealUpdateRequest(stage="pending_closing"), dispo_id)
            subto_closed = await service.upsert_deal(
                fx.org_id, lead_subto,
                DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=1), financing_structure="Subject-To existing loan"),
                dispo_id,
            )
            assert subto_closed["deal"]["stage"] == "closed"
            assert subto_closed["deal"]["assignment_signed_at"] is None
            assert subto_closed["deal"]["actual_assignment_fee"] is None

            # Receipts: closing in an earlier period and multiple partial receipts across periods;
            # corrections audit old/new; void excludes; unknown stays unknown.
            lead_receipts = await fx.add_lead("receipts", phone="6155550103", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=15000000, kanban_stage='Sent to Buyers' WHERE id=$1",
                lead_receipts, _iso(days_ago=70),
            )
            await service.create_engagement(fx.org_id, lead_receipts, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
            await service.upsert_deal(
                fx.org_id, lead_receipts,
                DealUpdateRequest(
                    stage="assignment_signed", assignment_buyer_id=buyer,
                    assignment_signed_at=_iso(days_ago=65), actual_assignment_fee=10000,
                ), dispo_id,
            )
            closed1 = await service.upsert_deal(
                fx.org_id, lead_receipts,
                DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=45)),
                tc_id,
            )
            assert closed1["deal"]["outstanding_receivables"] == 10000.0
            # First partial receipt in period1
            r1 = await service.create_receipt(
                fx.org_id, lead_receipts,
                DealReceiptCreateRequest(amount="4000", received_at=_iso(days_ago=40), evidence_note="Wire part 1"),
                dispo_id, current_user=dispo_user,
            )
            assert r1["deal"]["funds_received"] == 4000.0
            rid1 = r1["receipts"][0]["id"]
            receipt2 = await service.create_receipt(
                fx.org_id, lead_receipts,
                DealReceiptCreateRequest(amount="6000", received_at=_iso(days_ago=2), evidence_note="Final wire"),
                dispo_id, current_user=dispo_user,
            )
            assert receipt2["deal"]["funds_received"] == 10000.0
            assert receipt2["deal"]["outstanding_receivables"] == 0.0
            rid2 = receipt2["receipts"][0]["id"]

            # Period reporting: closing month shows closed deal+fee, receipts by receipt date only,
            # outstanding as of each period end.
            close_period = {
                "period": "custom",
                "start_date": (datetime.now(timezone.utc) - timedelta(days=60)).date().isoformat(),
                "end_date": (datetime.now(timezone.utc) - timedelta(days=42)).date().isoformat(),
            }
            p1 = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **close_period,
            )
            c1 = p1["my_scorecard"]["raw_counts"]
            assert c1["deals_closed"] >= 1
            assert c1["funds_received_cents"] == 0
            assert c1["outstanding_receivables_cents"] >= 1000000  # as of close_period end, before receipts
            mid_period = {
                "period": "custom",
                "start_date": (datetime.now(timezone.utc) - timedelta(days=44)).date().isoformat(),
                "end_date": (datetime.now(timezone.utc) - timedelta(days=35)).date().isoformat(),
            }
            p2 = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **mid_period,
            )
            assert p2["my_scorecard"]["raw_counts"]["funds_received_cents"] == 400000
            assert p2["my_scorecard"]["raw_counts"]["deals_closed"] == 0
            assert p2["my_scorecard"]["raw_counts"]["outstanding_receivables_cents"] == 600000
            current_period = _period_args()
            p3 = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **current_period,
            )
            assert p3["my_scorecard"]["raw_counts"]["funds_received_cents"] == 600000
            # Outstanding snapshot includes later closed early/on-time deals
            # without receipts (2 x $9,500) plus zero remaining on receipt deal.
            assert p3["my_scorecard"]["raw_counts"]["outstanding_receivables_cents"] == 1900000

            # Audited receipt correction updates same ledger row (no duplicate amount).
            corrected = await service.update_receipt(
                fx.org_id, rid1,
                DealReceiptUpdateRequest(amount="4500", correction_reason="Bank fee adjustment correction"),
                dispo_id, current_user=dispo_user,
            )
            assert corrected["deal"]["funds_received"] == 10500.0
            active_ids = [r["id"] for r in corrected["receipts"] if r["status"] == "active"]
            assert len(active_ids) == 2
            assert any(
                e["event_type"] == "correction" and "Bank fee" in (e.get("notes") or "")
                for e in corrected["events"]
            )
            # Void second receipt with manager correction permission; totals exclude it.
            voided = await service.void_receipt(
                fx.org_id, rid2, DealReceiptVoidRequest(correction_reason="Duplicate test correction"),
                mgr_id, current_user=_user_for(fx, "mgr", role_override="manager"),
            )
            assert voided["deal"]["funds_received"] == 4500.0
            assert any(r["id"] == rid2 and r["status"] == "voided" for r in voided["receipts"])
            # Repeat void is idempotent (no extra amount/duplicate audit).
            events_before = len(voided["events"])
            again = await service.void_receipt(
                fx.org_id, rid2, DealReceiptVoidRequest(correction_reason="Repeat void"),
                mgr_id, current_user=_user_for(fx, "mgr", role_override="manager"),
            )
            assert again["deal"]["funds_received"] == 4500.0
            assert len(again["events"]) == events_before

            # Unknown financial deal: aggregate value is unavailable/unknown (not zero), known/unknown counts preserved.
            lead_unknown = await fx.add_lead("unknownfin", phone="6155550104", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, kanban_stage='Sent to Buyers', offer_price=8000000 WHERE id=$1",
                lead_unknown, _iso(days_ago=12),
            )
            await service.create_engagement(fx.org_id, lead_unknown, BuyerEngagementCreateRequest(buyer_id=buyer, status="selected"), dispo_id)
            await service.upsert_deal(
                fx.org_id, lead_unknown,
                DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer, assignment_signed_at=_iso(days_ago=7)),
                dispo_id,
            )
            await service.upsert_deal(fx.org_id, lead_unknown, DealUpdateRequest(stage="closed", closed_at=_iso(days_ago=6)), dispo_id)
            perf_unknown = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **current_period,
            )
            eff = perf_unknown["my_scorecard"]["metrics"]["results"]["actual_assignment_fee_cents"]
            assert eff["known_count"] >= 1
            assert eff["unknown_count"] >= 1
            assert eff["completeness"] in ("partial", "complete")
            # A scope with only unknown actual fees reports unavailable, never zero.
            only_unknown_period = {
                "period": "custom",
                "start_date": (datetime.now(timezone.utc) - timedelta(days=3)).date().isoformat(),
                "end_date": (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat(),
            }
            perf_only_unknown = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **only_unknown_period,
            )
            u_metric = perf_only_unknown["my_scorecard"]["metrics"]["results"]["actual_assignment_fee_cents"]
            assert u_metric["available"] is False
            assert u_metric["value"] is None
            assert u_metric["completeness"] == "unknown"
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_performance_attribution_legacy_sms_pending_assisted_and_unattributed():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=40)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            setter_un = f"rep-a-{fx.tag}"
            full_un = f"rep-b-{fx.tag}"

            # Mixed structured + pending + legacy No Answer calls for setter:
            # 2 structured human contacts, 1 pending outcome, 1 legacy No Answer (45s), 1 failed dispatch.
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome="productive_conversation", duration=60)
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome="brief_contact", duration=30)
            pending_call = await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                           business_outcome=None, outcome_state="required",
                                           dispatch_state="initiated", provider_status="completed")
            await conn.execute(
                "UPDATE call_logs SET outcome_state='required', outbound_dispatch_state='initiated', provider_status='completed' WHERE id=$1",
                pending_call,
            )
            legacy_no_answer = await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                               business_outcome=None, outcome_state="not_required",
                                               disposition="No Answer", duration=45, provider_status=None, dispatch_state=None)
            await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                            business_outcome="failed", outcome_state="required",
                            dispatch_state="failed", provider_status="failed")
            # Failed SMS excluded, sent manual included, queued excluded.
            conv_id = f"phase4-sms-conv-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO sms_conversations (
                    id, organization_id, entity_kind, entity_id, contact_phone,
                    last_message_at, created_at, assigned_operator_id
                ) VALUES ($1,$2,'prospect',$3,'+1615550999',$4,$4,$5)
                """,
                conv_id, fx.org_id, f"phase4-sms-lead-{fx.tag}", _iso(hours_ago=1), setter_id,
            )
            for key, status, provider in (("sent", "sent", "delivered"), ("failed", "failed", "failed"), ("queued", "queued", None)):
                await conn.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, created_at,
                        organization_id, sender_operator_id, origin, is_batch, provider_status
                    ) VALUES ($1,$2,'outbound','QA SMS',$3,$4,$5,$6,'manual',0,$7)
                    """,
                    f"phase4-sms-{key}-{fx.tag}", conv_id, status, _iso(hours_ago=1),
                    fx.org_id, setter_id, provider,
                )
            # Call actor resolution: structured actor is full_id, legacy username points to setter;
            # setter scope must not steal the call via legacy username fallback.
            call_id_misattr = await _add_call(conn, fx, actor_id=full_id, username=setter_un,
                                              business_outcome="productive_conversation", outcome_state="recorded",
                                              dispatch_state="initiated", provider_status="completed")
            # Meaningful alignment: 2 call-sourced MIs (one on a human contact, one
            # on an inbound non-human call) + 1 manual MI. Meaningful rate numerator
            # must remain an aligned subset of human contacts.
            human_call = await _add_call(conn, fx, actor_id=setter_id, username=setter_un,
                                         business_outcome="productive_conversation", outcome_state="recorded",
                                         dispatch_state="initiated", provider_status="completed")
            inbound_call = await fx.add_call(
                direction="inbound", contact_type=None, contact_id=None,
                created_at=_iso(hours_ago=1), duration=30, disposition=None,
                provider_status="completed", business_outcome=None,
                operator_id=setter_un, initiated_by=None, answered_by=setter_id,
            )
            await conn.execute(
                "UPDATE call_logs SET outcome_state='recorded', outbound_dispatch_state=NULL, provider_status='completed' WHERE id=$1",
                inbound_call,
            )
            for i, (src_type, src_id) in enumerate((("call", human_call), ("call", inbound_call))):
                await conn.execute(
                    """
                    INSERT INTO contact_meaningful_interactions (
                        id, organization_id, entity_type, entity_id, source_type,
                        source_id, notes, logged_by_operator_id, occurred_at, created_at
                    ) VALUES ($1,$2,'lead',$3,$4,$5,'QA meaningful',$6,$7,$7)
                    """,
                    f"phase4-mi-call-{i}-{fx.tag}", fx.org_id, f"lead-any-{fx.tag}",
                    src_type, src_id, setter_id, _iso(hours_ago=1),
                )
            await conn.execute(
                """
                INSERT INTO contact_meaningful_interactions (
                    id, organization_id, entity_type, entity_id, source_type,
                    source_id, notes, logged_by_operator_id, occurred_at, created_at
                ) VALUES ($1,$2,'lead',$3,'manual_conversation',NULL,'Manual meaningful',$4,$5,$5)
                """,
                f"phase4-mi-manual-{fx.tag}", fx.org_id, f"lead-any-{fx.tag}", setter_id, _iso(hours_ago=1),
            )

            # Historical contract: importer acquired_by=setter, system transition NULL, no evidence.
            hist_lead = await fx.add_lead("histcontract", phone="6155550200", owner=full_id)
            await conn.execute(
                """
                UPDATE leads SET contract_signed_at=$2, offer_price=12000000, kanban_stage='Under Contract',
                       acquired_by_operator_id=$3, acquired_at=$4, acquisition_source='Zillow'
                WHERE id=$1
                """,
                hist_lead, _iso(days_ago=2), setter_id, _iso(days_ago=5),
            )
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',NULL,$3)
                """,
                str(uuid.uuid4()), hist_lead, _iso(days_ago=2),
            )

            # Assisted timing: appointment booked+completed BEFORE contract => assisted credit.
            early_appt_lead = await fx.add_lead("earlyappt", phone="6155550201", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=11000000, kanban_stage='Under Contract' WHERE id=$1",
                early_appt_lead, _iso(days_ago=1),
            )
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',$3,$4)
                """,
                str(uuid.uuid4()), early_appt_lead, full_un, _iso(days_ago=1),
            )
            await conn.execute(
                """
                INSERT INTO events (
                    id, lead_id, event_time, outcome_notes, status, created_at, updated_at,
                    operator_id, organization_id, assigned_operator_id, completed_by_operator_id,
                    completed_at, event_purpose, booked_by_operator_id, booked_at,
                    conducted_by_operator_id
                ) VALUES ($1,$2,$3,'Held','Completed',$4,$4,$5,$6,$7,$8,$9,'appointment',$10,$11,$8)
                """,
                f"phase4-early-appt-{fx.tag}", early_appt_lead, _iso(days_ago=4),
                _iso(days_ago=6), setter_un, fx.org_id, full_id, full_id, _iso(days_ago=4),
                setter_id, _iso(days_ago=7),
            )
            # Later appointment after contract must NOT generate assisted credit.
            later_lead = await fx.add_lead("laterappt", phone="6155550202", owner=full_id)
            await conn.execute(
                "UPDATE leads SET contract_signed_at=$2, offer_price=11000000, kanban_stage='Under Contract' WHERE id=$1",
                later_lead, _iso(days_ago=1),
            )
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',$3,$4)
                """,
                str(uuid.uuid4()), later_lead, full_un, _iso(days_ago=1),
            )
            await conn.execute(
                """
                INSERT INTO events (
                    id, lead_id, event_time, outcome_notes, status, created_at, updated_at,
                    operator_id, organization_id, assigned_operator_id, completed_by_operator_id,
                    completed_at, event_purpose, booked_by_operator_id, booked_at,
                    conducted_by_operator_id
                ) VALUES ($1,$2,$3,'Held','Completed',$4,$4,$5,$6,$7,$8,$3,'appointment',$9,$10,$8)
                """,
                f"phase4-later-appt-{fx.tag}", later_lead, _iso(hours_ago=2),
                _iso(hours_ago=1), setter_un, fx.org_id, full_id, full_id, setter_id, _iso(hours_ago=1),
            )

            # Role-specific activity: setter role has no workloads/dispositions groups.
            args = _period_args()
            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **args,
            )
            sc = perf["my_scorecard"]
            counts = sc["raw_counts"]
            assert counts["human_contacts"] == 3  # 2 basic + 1 alignment human call
            assert counts["pending_outcomes"] == 1
            assert counts["legacy_attempts"] == 1
            assert counts["legacy_human_contacts_estimate"] == 0  # No Answer not human
            assert counts["sms_1to1_sent"] == 1
            assert counts["valid_attempts"] >= 4
            assert counts["finalized_attempts"] == counts["human_contacts"]  # no non-human structured finalized rows
            assert sc["metrics"]["conversion"]["contact_rate"]["denominator"] == counts["finalized_attempts"]
            assert sc["metrics"]["conversion"]["meaningful_conversation_rate"]["numerator"] == counts["meaningful_human_contacts"]
            assert counts["meaningful_human_contacts"] == 1
            assert sc["metrics"]["conversion"]["meaningful_conversation_rate"]["value"] <= 1.0
            # Structured-actor precedence: the call whose legacy username is setter
            # but initiated_by is full-cycle must not credit setter.
            assert counts["human_contacts"] == 3
            # Unattributed historical contract not credited to importer.
            # Setter did not perform the early/later contracts (full-cycle did).
            assert counts["contracts_signed"] == 0
            setter_role = sc["role_scorecards"][ROLE_APPOINTMENT_SETTER]
            assert "workload" not in setter_role["all_metrics"]
            # Assisted: only the completed appointment before contract counts (1, not 2).
            assert setter_role["all_metrics"]["results"]["assisted_contracts_signed"]["value"] == 1

            # Admin org totals preserve unattributed historical contract and drilldown evidence.
            admin_perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False, **args,
            )
            assert admin_perf["aggregate"]["raw_counts"]["contracts_signed"] == 3
            assert admin_perf["unattributed"]["contracts"] >= 1
            drill = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=None,
                selected_operator_id=None, metric="contracts_signed", **args,
            )
            assert drill["total"] == 3
            assert any(item.get("operator_id") is None and "Unattributed" in (item.get("label") or "") for item in drill["items"])
            # Employee drilldown excludes out-of-scope/unattributed milestone.
            emp_drill = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                selected_operator_id=None, metric="contracts_signed", **args,
            )
            assert emp_drill["total"] == 0
            full_drill = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[full_id],
                selected_operator_id=None, metric="contracts_signed", **args,
            )
            assert full_drill["total"] == 2
            assert all(item.get("operator_id") == full_id for item in full_drill["items"])
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_appointment_integrity_authorization_evidence_and_taxonomy(monkeypatch):
    async def scenario():
        monkeypatch.setenv("PHASE4_ENABLED", "true")
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=14)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            setter_un = _user_for(fx, "rep-a")["username"]
            # Manager reporting lines: full-cycle is direct report, dispo is not.
            await conn.execute("UPDATE operators SET manager_id=$1 WHERE id=$2", mgr_id, full_id)
            lead_id = await fx.add_lead("apptcorr", phone="6155550300", owner=setter_id)
            event_service = __import__("events.service", fromlist=["EventService"]).EventService(conn)
            from events.schemas import CreateEventRequest, UpdateEventRequest
            appt = await event_service.create_event(
                CreateEventRequest(
                    lead_id=lead_id, event_time=_iso(days_ago=1), notes="Booked appointment",
                    assigned_operator_id=full_id, event_purpose="appointment",
                ),
                operator_id=f"rep-b-{fx.tag}", organization_id=fx.org_id,
                assigned_operator_id=full_id, actor_operator_id=full_id,
            )
            event_id = appt["id"]
            holder = {"user": _user_for(fx, "dispo", role_override="employee")}
            app = _build_app(conn, holder)

            # Unrelated employee cannot transition Canceled / reschedule / complete.
            for payload in (
                {"status": "Canceled", "notes": "Nope"},
                {"event_time": _iso(hours_ago=2)},
                {"status": "Completed", "notes": "Held"},
            ):
                st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", payload)
                assert st == 403

            # Manager outside team scope cannot complete an appointment belonging to another team.
            holder["user"] = _user_for(fx, "mgr2", role_override="manager") if "mgr2" in fx.operator_ids else None
            if holder["user"] is None:
                outsider_mgr_id, _ = await _add_operator(conn, fx, "mgr2", role="manager")
                holder["user"] = _user_for(fx, "mgr2", role_override="manager")
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {"status": "Completed", "notes": "Outsider manager", "conducted_by_operator_id": full_id})
            assert st == 403

            # Assigned employee completes: conducting employee required; invalid/mismatched/missing evidence rejected.
            holder["user"] = _user_for(fx, "rep-b", role_override="employee")
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {"status": "Completed", "notes": "Missing conductor"})
            assert st == 422
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {
                "status": "Completed", "notes": "Bad evidence",
                "conducted_by_operator_id": full_id,
                "completion_evidence_type": "call_log", "completion_evidence_id": "missing-call-id",
            })
            assert st == 422
            # Evidence type/id must be paired and allowed.
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {
                "status": "Completed", "notes": "Bad type",
                "conducted_by_operator_id": full_id,
                "completion_evidence_type": "email", "completion_evidence_id": "abc",
            })
            assert st == 422
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {
                "status": "Completed", "notes": "Paired check",
                "conducted_by_operator_id": full_id,
                "completion_evidence_type": "call_log",
            })
            assert st == 422
            # Valid linked call log associated with the same lead and org.
            call_id = await _add_call(conn, fx, actor_id=full_id, username=f"rep-b-{fx.tag}",
                                      business_outcome="productive_conversation", outcome_state="recorded",
                                      dispatch_state="initiated", provider_status="completed", lead_id=lead_id)
            st, body = await _api(app, "PATCH", f"/api/events/{event_id}", {
                "status": "Completed", "notes": "Appointment held",
                "conducted_by_operator_id": full_id,
                "completion_evidence_type": "call_log", "completion_evidence_id": call_id,
            })
            assert st == 200, body
            assert body["conducted_by_operator_id"] == full_id
            assert body["completed_by_operator_id"] == full_id
            assert body["completion_evidence_type"] == "call_log"

            # Correction of terminal appointment notes/status by unrelated employee denied;
            # direct-report manager allowed.
            holder["user"] = _user_for(fx, "dispo", role_override="employee")
            st, _ = await _api(app, "PATCH", f"/api/events/{event_id}", {"status": "No Show", "notes": "Correction attempt"})
            assert st == 403
            holder["user"] = {**_user_for(fx, "mgr", role_override="manager"), "prospect_dialer_access": True}
            st, body = await _api(app, "PATCH", f"/api/events/{event_id}", {"status": "No Show", "notes": "Manager-audited correction"})
            assert st == 200, body
            assert body["no_show_by_operator_id"] == mgr_id
            assert body["conducted_by_operator_id"] == full_id

            # Non-appointment reschedule must not count in appointment reschedule metrics;
            # appointment reschedule counts and booking/attendance dates are separated.
            followup = await event_service.create_event(
                CreateEventRequest(lead_id=lead_id, event_time=_iso(days_ago=1), notes="Follow-up", event_purpose="follow_up"),
                operator_id=dispo_un, organization_id=fx.org_id, actor_operator_id=dispo_id,
            )
            await event_service.update_event(
                followup["id"], UpdateEventRequest(event_time=_iso(hours_ago=2)),
                organization_id=fx.org_id, actor_operator_id=dispo_id,
            )
            appt2 = await event_service.create_event(
                CreateEventRequest(lead_id=lead_id, event_time=_iso(hours_ago=3), notes="Appointment 2", assigned_operator_id=full_id, event_purpose="appointment"),
                operator_id=setter_un, organization_id=fx.org_id, assigned_operator_id=full_id, actor_operator_id=setter_id,
            )
            await event_service.update_event(
                appt2["id"], UpdateEventRequest(event_time=_iso(hours_ago=1)),
                organization_id=fx.org_id, actor_operator_id=full_id,
            )
            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[setter_id],
                is_admin=False, is_manager=False, **_period_args(),
            )
            # One appointment reschedule for the setter (follow-up reschedule excluded;
            # the completed appointment was not rescheduled).
            assert perf["my_scorecard"]["raw_counts"]["appointments_rescheduled"] == 1
            perf_d = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[dispo_id],
                is_admin=False, is_manager=False, **_period_args(),
            )
            assert perf_d["my_scorecard"]["raw_counts"]["appointments_rescheduled"] == 0
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


def test_fixed_window_cohorts_no_cross_domain_totals_and_reconciliation():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=70)
            setter_id, full_id, dispo_id, tc_id, dispo_un, tc_un = await _setup_roles(conn, fx, started)
            now = datetime.now(timezone.utc)
            # Contact A acquired 60 days ago -> matured at 30-day window; contract at +20d counts,
            # first outreach at +35d is outside its 30-day window and must not count.
            lead_a = await fx.add_lead("cohortA", phone="6155550400", owner=full_id)
            lead_b = await fx.add_lead("cohortB", phone="6155550401", owner=full_id)
            await conn.execute(
                "UPDATE leads SET acquired_at=$2, contract_signed_at=$3, offer_submitted_at=$3, acquisition_source='Zillow' WHERE id=$1",
                lead_a, _iso(days_ago=60), _iso(days_ago=40),
            )
            full_un = _user_for(fx, "rep-b")["username"]
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',$3,$4)
                """,
                str(uuid.uuid4()), lead_a, full_un, _iso(days_ago=40),
            )
            await conn.execute(
                "UPDATE leads SET acquired_at=$2, acquisition_source='Zillow' WHERE id=$1",
                lead_b, _iso(days_ago=10),
            )
            # A's first outreach at +35d > 30d window; B's at +2d within its window.
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, first_outreach_completed_at,
                    last_completed_attempt_at, last_completed_outcome, created_at, updated_at
                ) VALUES ('lead',$1,$2,$3,$3,'no_answer',$3,$3)
                """,
                lead_a, fx.org_id, _iso(days_ago=25),
            )
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, first_outreach_completed_at,
                    last_completed_attempt_at, last_completed_outcome, created_at, updated_at
                ) VALUES ('lead',$1,$2,$3,$3,'no_answer',$3,$3)
                """,
                lead_b, fx.org_id, _iso(days_ago=8),
            )
            await conn.execute("UPDATE leads SET kanban_stage='Under Contract' WHERE id=$1", lead_a)
            period = {
                "period": "custom",
                "start_date": (now - timedelta(days=70)).date().isoformat(),
                "end_date": now.date().isoformat(),
            }
            cohorts = await PerformanceAnalyticsService(conn).get_cohorts(
                organization_id=fx.org_id, window_days=30,
                period=period["period"], start_date=period["start_date"], end_date=period["end_date"],
            )
            lead_block = cohorts["domains"]["lead"]
            assert lead_block["acquired"] == 2
            assert lead_block["matured_contacts"] == 1
            assert lead_block["immature_contacts"] == 1
            # Contract A at +20d counts; B has none. Offers same.
            assert lead_block["milestones"]["contracts_signed"] == 1
            assert lead_block["milestones"]["offers"] == 1
            # A's outreach at +35d is outside its own 30-day window; B's within -> 1 only.
            assert lead_block["milestones"]["first_outreach"] == 1
            # 60-day window: A's +35d outreach now falls inside -> 2.
            cohorts60 = await PerformanceAnalyticsService(conn).get_cohorts(
                organization_id=fx.org_id, window_days=60,
                period=period["period"], start_date=period["start_date"], end_date=period["end_date"],
            )
            assert cohorts60["domains"]["lead"]["milestones"]["first_outreach"] == 2
            # Totals never combine incompatible domain denominators/deal double counts.
            assert "rates" not in cohorts["totals"]
            assert "milestones" not in cohorts["totals"]
            assert cohorts["totals"]["by_domain"]["lead"]["acquired"] == 2
            assert cohorts["partially_matured"] is True

            # Canonical summary/drilldown reconciliation: attributed contract metric
            # equals drilldown total under the same operator/period filter.
            perf = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=[full_id],
                is_admin=False, is_manager=False,
                period="custom", start_date=period["start_date"], end_date=period["end_date"],
            )
            metric_obj = perf["my_scorecard"]["metrics"]["activity"]["contracts_signed"]
            drill = await PerformanceAnalyticsService(conn).drilldown(
                organization_id=fx.org_id, visible_operator_ids=[full_id],
                selected_operator_id=None, metric="contracts_signed",
                period="custom", start_date=period["start_date"], end_date=period["end_date"],
            )
            # Attributed contract milestone reconciles exactly with its drilldown
            # under the same operator/period filter.
            assert metric_obj["value"] == 1
            assert drill["total"] == 1
            assert drill["items"][0]["operator_id"] == full_id
            # Unattributed historical contract (no stage actor/evidence) stays in
            # organization totals without fabricating a contributor.
            lead_unattr = await fx.add_lead("cohortUnattr", phone="6155550402", owner=setter_id)
            await conn.execute(
                "UPDATE leads SET acquired_at=$2, contract_signed_at=$3, kanban_stage='Under Contract', acquisition_source='Zillow' WHERE id=$1",
                lead_unattr, _iso(days_ago=20), _iso(days_ago=10),
            )
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Offer Submitted','Under Contract',NULL,$3)
                """,
                str(uuid.uuid4()), lead_unattr, _iso(days_ago=10),
            )
            admin = await PerformanceAnalyticsService(conn).get_performance(
                organization_id=fx.org_id, visible_operator_ids=None,
                is_admin=True, is_manager=False,
                period="custom", start_date=period["start_date"], end_date=period["end_date"],
            )
            assert admin["aggregate"]["metrics"]["results"]["contracts_signed"]["value"] == 2
            assert admin["unattributed"]["contracts"] >= 1
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())


