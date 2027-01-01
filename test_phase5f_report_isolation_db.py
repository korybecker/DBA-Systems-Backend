"""
backend/test_phase5f_report_isolation_db.py

Real-PostgreSQL / ASGI regressions for Phase 5F.1B.4 — Scheduled Report
Organization Isolation.

Covers:
- Approved real org / unrelated org / demo / training sandbox / unapproved
  eligibility and NULL-org global subscription retirement (no deliveries).
- Missing organization scope failing closed.
- Live eligibility and subscription changes preventing delivery.
- Report settings API: explicit org scope, fixed schedules, disabled-empty
  recipients, demo/training/unapproved restrictions, no global fallback.
- Daily briefing cross-organization entity isolation and live notification
  recipient eligibility.
- Monthly expense isolation and primary-organization-only platform costs.
- Weekly performance historical attribution for inactive employees.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Optional

import asyncpg
import bcrypt
import httpx
import pytest
from fastapi import FastAPI

from auth.router import router as auth_router
from auth.service import AuthService
from billing.router import router as billing_router
from billing.service import BillingService
from core.authorization import OrganizationScopeError
from core.models import DEFAULT_ORG_ID
from reports.router import router as reports_router
from reports.service import ReportsService
from reports.tasks import _build_weekly_team_performance, dispatch_report
import reports.tasks as reports_tasks
from test_phase2_communication_db import Fixture, _connect

PASSWORD = "Password123!"
PASSWORD_HASH = bcrypt.hashpw(PASSWORD.encode(), bcrypt.gensalt()).decode()


def _run(coro):
    return asyncio.run(coro)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _op_id(username: str) -> str:
    return f"p5fr-{username}"


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _ConnPool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)

    async def fetchrow(self, query, *params):
        return await self.conn.fetchrow(query, *params)

    async def fetch(self, query, *params):
        return await self.conn.fetch(query, *params)

    async def fetchval(self, query, *params):
        return await self.conn.fetchval(query, *params)

    async def execute(self, query, *params):
        return await self.conn.execute(query, *params)

    async def executemany(self, query, args):
        for params in args:
            await self.conn.execute(query, *params)


def _make_app(db_pool) -> FastAPI:
    app = FastAPI()
    app.state.db = db_pool
    app.include_router(auth_router)
    app.include_router(reports_router)
    app.include_router(billing_router)
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


def _headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _token(username: str, *, org: Optional[str], role: str = "employee") -> str:
    return AuthService.create_access_token(
        subject=username,
        extra_claims={"role": role, "org": org},
    )


async def _add_operator(
    conn,
    username: str,
    org_id: Optional[str],
    *,
    role: str = "employee",
    is_active: int = 1,
    deleted_at: Optional[str] = None,
    training_required: int = 0,
    training_qualified_at: Optional[str] = None,
) -> str:
    op_id = _op_id(username)
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, deleted_at,
            training_required, training_qualified_at,
            training_requalification_required
        ) VALUES ($1,$2,$3,$4,'Test','User',$5,$6,$7,$8,$9,$10,0)
        """,
        op_id, username, PASSWORD_HASH, _now(), role, org_id,
        is_active, deleted_at, training_required, training_qualified_at,
    )
    return op_id


async def _add_org(conn, org_id: str, name: str, *, approved: int = 1, is_demo: int = 0) -> None:
    await conn.execute(
        "INSERT INTO organizations (id, name, created_at, is_approved, is_demo) "
        "VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING",
        org_id, name, _now(), approved, is_demo,
    )


async def _add_subscription(
    conn,
    sub_id: str,
    org_id: Optional[str],
    report_type: str,
    recipients: list[str],
    *,
    schedule: str = "daily",
    enabled: int = 1,
) -> None:
    await conn.execute(
        """
        INSERT INTO report_subscriptions (
            id, organization_id, report_type, recipients_json, schedule,
            enabled, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$7)
        """,
        sub_id, org_id, report_type, json.dumps(recipients), schedule, enabled, _now(),
    )


async def _add_event(
    conn,
    event_id: str,
    org_id: str,
    event_time: str,
    *,
    lead_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    buyer_id: Optional[str] = None,
    operator_id: Optional[str] = None,
    assigned_operator_id: Optional[str] = None,
    notes: str = "Follow up note",
) -> None:
    await conn.execute(
        """
        INSERT INTO events (
            id, lead_id, agent_id, buyer_id, event_time, outcome_notes, status,
            created_at, updated_at, operator_id, organization_id,
            assigned_operator_id
        ) VALUES ($1,$2,$3,$4,$5,$6,'Pending',$7,$7,$8,$9,$10)
        """,
        event_id, lead_id, agent_id, buyer_id, event_time, notes,
        _now(), operator_id, org_id, assigned_operator_id,
    )


async def _cleanup_subscriptions(conn, ids: list[str], org_ids: list[str]) -> None:
    if ids:
        await conn.execute(
            "DELETE FROM report_subscriptions WHERE id = ANY($1::TEXT[])", ids
        )
    if org_ids:
        await conn.execute(
            "DELETE FROM report_subscriptions WHERE organization_id = ANY($1::TEXT[])",
            org_ids,
        )


class FakeResend:
    def __init__(self):
        self.sent: list[dict] = []

    async def send_html(self, *, to_email: str, subject: str, html_body: str,
                        from_email: str, reply_to: Optional[str] = None):
        self.sent.append({
            "to": to_email, "subject": subject, "html_body": html_body,
            "from_email": from_email, "reply_to": reply_to,
        })
        return True


class _UnconfiguredIntegration:
    def is_configured(self) -> bool:
        return False


def test_report_settings_api_and_eligibility_delivery_isolation_db():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        tag = fx.tag
        extra_orgs = [fx.org_id, fx.org2_id]
        sub_ids: list[str] = []
        op_ids: list[str] = []
        fake = FakeResend()
        original_resend = reports_tasks.ResendService
        reports_tasks.ResendService = lambda: fake
        try:
            demo_org = f"org-demo-{tag}"
            training_org = f"training-sandbox-{tag}"
            unapproved_org = f"org-unapproved-{tag}"
            approved_org = f"org-approved3-{tag}"
            await _add_org(conn, demo_org, "Demo Org", approved=1, is_demo=1)
            await _add_org(conn, training_org, "Training Sandbox", approved=1)
            await _add_org(conn, unapproved_org, "Unapproved Org", approved=0)
            await _add_org(conn, approved_org, "Approved Org 3", approved=1)
            extra_orgs.extend([demo_org, training_org, unapproved_org, approved_org])

            org1_admin_user = f"admin-org1-{tag}"
            org1_admin_id = await _add_operator(conn, org1_admin_user, fx.org_id, role="admin")
            org2_admin_user = f"admin-org2-{tag}"
            org2_admin_id = await _add_operator(conn, org2_admin_user, fx.org2_id, role="admin")
            demo_admin_user = f"admin-demo-{tag}"
            demo_admin_id = await _add_operator(conn, demo_admin_user, demo_org, role="admin")
            training_admin_user = f"admin-training-{tag}"
            training_admin_id = await _add_operator(conn, training_admin_user, training_org, role="admin")
            op_ids.extend([org1_admin_id, org2_admin_id, demo_admin_id, training_admin_id])

            # NULL-org global row is preserved but never an effective default.
            global_sub_id = f"p5fr-global-{tag}"
            sub_ids.append(global_sub_id)
            await _add_subscription(
                conn, global_sub_id, None, "daily_briefing", ["global@example.com"]
            )

            app = _make_app(_ConnPool(conn))
            async with _client(app) as client:
                org1_headers = _headers(_token(org1_admin_user, org=fx.org_id, role="admin"))
                org2_headers = _headers(_token(org2_admin_user, org=fx.org2_id, role="admin"))
                demo_headers = _headers(_token(demo_admin_user, org=demo_org, role="admin"))
                training_headers = _headers(_token(training_admin_user, org=training_org, role="admin"))

                # Catalog defaults: no global fallback, disabled until configured.
                r = await client.get("/api/admin/report-settings", headers=org1_headers)
                assert r.status_code == 200, r.text
                items = {i["report_type"]: i for i in r.json()["items"]}
                assert items["daily_briefing"]["recipients"] == []
                assert items["daily_briefing"]["is_org_override"] is False
                assert items["daily_briefing"]["enabled"] is False
                assert items["daily_briefing"]["allowed_schedules"] == ["daily"]

                # Fixed schedule validation, disabled-empty allowed, enabled-empty denied.
                bad_schedule = await client.patch(
                    "/api/admin/report-settings/daily_briefing",
                    json={"recipients": ["a@example.com"], "schedule": "weekly", "enabled": True},
                    headers=org1_headers,
                )
                assert bad_schedule.status_code == 422
                disabled_empty = await client.patch(
                    "/api/admin/report-settings/daily_briefing",
                    json={"recipients": [], "enabled": False},
                    headers=org1_headers,
                )
                assert disabled_empty.status_code == 200, disabled_empty.text
                assert disabled_empty.json()["enabled"] is False
                enabled_empty = await client.patch(
                    "/api/admin/report-settings/daily_briefing",
                    json={"recipients": [], "enabled": True},
                    headers=org1_headers,
                )
                assert enabled_empty.status_code == 422

                # Org1 configures its own subscribed report.
                ok = await client.patch(
                    "/api/admin/report-settings/daily_briefing",
                    json={"recipients": ["org1@example.com"], "enabled": True},
                    headers=org1_headers,
                )
                assert ok.status_code == 200, ok.text
                assert ok.json()["recipients"] == ["org1@example.com"]
                assert ok.json()["schedule"] == "daily"

                # Org2 sees no org1 override and no global default.
                other_view = await client.get("/api/admin/report-settings", headers=org2_headers)
                assert other_view.status_code == 200
                other_briefing = next(
                    i for i in other_view.json()["items"] if i["report_type"] == "daily_briefing"
                )
                assert other_briefing["recipients"] == []
                assert other_briefing["is_org_override"] is False

                # Demo and training organizations are denied canonical settings access.
                for headers in (demo_headers, training_headers):
                    denied = await client.get("/api/admin/report-settings", headers=headers)
                    assert denied.status_code == 403, denied.text

                # Unapproved organization cannot obtain a session on this endpoint.
                unapproved = await client.get(
                    "/api/admin/report-settings",
                    headers=_headers(_token(f"ghost-{tag}", org=unapproved_org, role="admin")),
                )
                assert unapproved.status_code in (401, 403)

            # Delivery eligibility across all organization classes.
            for org_id, recipients in (
                (fx.org2_id, ["org2@example.com"]),
                (approved_org, ["org3@example.com"]),
                (demo_org, ["demo@example.com"]),
                (training_org, ["training@example.com"]),
                (unapproved_org, ["unapproved@example.com"]),
            ):
                sid = f"p5fr-sub-{org_id}"
                sub_ids.append(sid)
                await _add_subscription(conn, sid, org_id, "daily_briefing", recipients)
            # Owner org1 subscription already exists via API; track it for
            # cleanup and ensure its configured recipients.
            existing = await conn.fetchrow(
                "SELECT id FROM report_subscriptions WHERE organization_id=$1 "
                "AND report_type='daily_briefing' AND deleted_at IS NULL",
                fx.org_id,
            )
            assert existing is not None
            sub_ids.append(existing["id"])
            await conn.execute(
                "UPDATE report_subscriptions SET recipients_json=$2 WHERE id=$1",
                existing["id"], json.dumps(["org1@example.com"]),
            )

            fixed_now = datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)
            summary = await dispatch_report("daily_briefing", conn, now=fixed_now)
            recipients_sent = sorted(s["to"] for s in fake.sent)
            assert recipients_sent == [
                "org1@example.com", "org2@example.com", "org3@example.com",
            ], recipients_sent
            assert "global@example.com" not in recipients_sent
            assert "demo@example.com" not in recipients_sent
            assert "training@example.com" not in recipients_sent
            assert "unapproved@example.com" not in recipients_sent
            assert summary["emails_sent"] == 3

            # Global and ineligible rows never get last_sent_at stamps.
            rows = await conn.fetch(
                "SELECT id, organization_id, last_sent_at FROM report_subscriptions "
                "WHERE id = ANY($1::TEXT[])",
                sub_ids,
            )
            by_id = {r["id"]: r for r in rows}
            assert by_id[global_sub_id]["last_sent_at"] is None
            for org_id in (demo_org, training_org, unapproved_org):
                matching = [
                    r for r in rows
                    if r["organization_id"] == org_id and r["id"] in sub_ids
                ]
                assert all(r["last_sent_at"] is None for r in matching)
            for org_id in (fx.org_id, fx.org2_id, approved_org):
                matching = [r for r in rows if r["organization_id"] == org_id]
                assert any(r["last_sent_at"] for r in matching), org_id

            # Ordinary rerun of the same period sends nothing new.
            rerun = await dispatch_report("daily_briefing", conn, now=fixed_now)
            assert rerun["emails_sent"] == 0
            assert len(fake.sent) == 3

            # Live eligibility changes and subscription disable prevent delivery.
            await conn.execute(
                "UPDATE organizations SET is_approved = 0 WHERE id = $1", fx.org2_id
            )
            try:
                assert await ReportsService(conn).resolve_delivery(
                    fx.org2_id, "daily_briefing"
                ) is None
            finally:
                await conn.execute(
                    "UPDATE organizations SET is_approved = 1 WHERE id = $1", fx.org2_id
                )
            await conn.execute(
                "UPDATE report_subscriptions SET enabled = 0 WHERE organization_id = $1 "
                "AND report_type = 'daily_briefing' AND deleted_at IS NULL",
                approved_org,
            )
            assert await ReportsService(conn).resolve_delivery(
                approved_org, "daily_briefing"
            ) is None

            # Missing organization scope fails closed.
            with pytest.raises(OrganizationScopeError):
                await ReportsService(conn).get_subscriptions(None)
            with pytest.raises(OrganizationScopeError):
                await ReportsService(conn).get_subscriptions("  ")
            with pytest.raises(OrganizationScopeError):
                await ReportsService(conn).record_sent(None, "daily_briefing")
            with pytest.raises(OrganizationScopeError):
                await ReportsService(conn).resolve_delivery(None, "daily_briefing")
        finally:
            reports_tasks.ResendService = original_resend
            await _cleanup_subscriptions(conn, sub_ids, extra_orgs)
            await conn.execute(
                "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
                extra_orgs,
            )
            if op_ids:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids)
            await conn.execute(
                "DELETE FROM organizations WHERE id = ANY($1::TEXT[])",
                [o for o in extra_orgs if o not in (fx.org_id, fx.org2_id)],
            )
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_daily_briefing_related_entity_and_notification_recipient_isolation_db():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        tag = fx.tag
        fake = FakeResend()
        original_resend = reports_tasks.ResendService
        reports_tasks.ResendService = lambda: fake
        sub_id = f"p5fr-daily-{tag}"
        extra_ops: list[str] = []
        event_ids: list[str] = []
        try:
            await _add_subscription(
                conn, sub_id, fx.org_id, "daily_briefing", ["daily@example.com"]
            )

            creator_user = f"daily-creator-{tag}"
            assignee_user = f"daily-assignee-{tag}"
            inactive_user = f"daily-inactive-{tag}"
            deleted_user = f"daily-deleted-{tag}"
            restricted_user = f"daily-restricted-{tag}"
            creator_id = await _add_operator(conn, creator_user, fx.org_id)
            assignee_id = await _add_operator(conn, assignee_user, fx.org_id)
            inactive_id = await _add_operator(conn, inactive_user, fx.org_id, is_active=0)
            deleted_id = await _add_operator(conn, deleted_user, fx.org_id, deleted_at=_now())
            restricted_id = await _add_operator(
                conn, restricted_user, fx.org_id, training_required=1,
                training_qualified_at=None,
            )
            extra_ops.extend([creator_id, assignee_id, inactive_id, deleted_id, restricted_id])

            lead1 = await fx.add_lead("daily1", owner=fx.operator_ids["rep-a"])
            lead2 = await fx.add_lead("daily2", org=fx.org2_id, owner=fx.operator_ids["other"])
            agent1 = await fx.add_agent("daily1")
            agent2 = await fx.add_agent("daily2", org=fx.org2_id)
            buyer1 = await fx.add_buyer("daily1")
            buyer2 = await fx.add_buyer("daily2", org=fx.org2_id)

            event_time = "2026-08-13T14:00:00+00:00"
            fixed_now = datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)

            async def add(eid, org_id, **kwargs):
                event_ids.append(eid)
                await _add_event(conn, eid, org_id, event_time, **kwargs)
                return eid

            legit = await add(
                f"p5fr-ev-legit-{tag}", fx.org_id, lead_id=lead1,
                operator_id=creator_user, assigned_operator_id=assignee_id,
            )
            fallback = await add(
                f"p5fr-ev-fallback-{tag}", fx.org_id, lead_id=lead1,
                operator_id=creator_user, assigned_operator_id=inactive_id,
            )
            inactive_creator = await add(
                f"p5fr-ev-inactive-{tag}", fx.org_id, lead_id=lead1,
                operator_id=inactive_user,
            )
            deleted_creator = await add(
                f"p5fr-ev-deleted-{tag}", fx.org_id, lead_id=lead1,
                operator_id=deleted_user,
            )
            restricted_creator = await add(
                f"p5fr-ev-restricted-{tag}", fx.org_id, lead_id=lead1,
                operator_id=restricted_user,
            )
            buyer_event = await add(
                f"p5fr-ev-buyer-{tag}", fx.org_id, buyer_id=buyer1,
                operator_id=creator_user, assigned_operator_id=assignee_id,
            )
            agent_event = await add(
                f"p5fr-ev-agent-{tag}", fx.org_id, agent_id=agent1,
                operator_id=creator_user,
            )
            cross_lead = await add(
                f"p5fr-ev-xlead-{tag}", fx.org_id, lead_id=lead2,
                operator_id=creator_user,
            )
            cross_agent = await add(
                f"p5fr-ev-xagent-{tag}", fx.org_id, agent_id=agent2,
                operator_id=creator_user,
            )
            cross_buyer = await add(
                f"p5fr-ev-xbuyer-{tag}", fx.org_id, buyer_id=buyer2,
                operator_id=creator_user,
            )
            await add(
                f"p5fr-ev-org2-{tag}", fx.org2_id, lead_id=lead2,
                operator_id="other", assigned_operator_id=fx.operator_ids["other"],
            )

            summary = await dispatch_report("daily_briefing", conn, now=fixed_now)
            assert summary["failures"] == []
            assert len(fake.sent) == 1
            body = fake.sent[0]["html_body"]

            # Legitimate same-organization data is present.
            assert "daily1 Main St, Nashville, TN" in body
            assert "Buyer daily1" in body
            assert "Agent daily1" in body
            # Cross-organization / corrupted references never leak.
            assert "daily2 Main St" not in body
            assert "Owner daily2" not in body
            assert "Buyer daily2" not in body
            assert "Agent daily2" not in body

            notif_rows = await conn.fetch(
                "SELECT entity_id, recipient_operator_id FROM notifications "
                "WHERE organization_id = $1 AND event_type = 'followup.due' "
                "AND entity_id = ANY($2::TEXT[])",
                fx.org_id, event_ids,
            )
            pairs = {(r["entity_id"], r["recipient_operator_id"]) for r in notif_rows}
            assert pairs == {
                (legit, assignee_id),
                (fallback, creator_id),
                (buyer_event, assignee_id),
                (agent_event, creator_id),
            }, pairs
            notified_ids = {r["recipient_operator_id"] for r in notif_rows}
            assert inactive_id not in notified_ids
            assert deleted_id not in notified_ids
            assert restricted_id not in notified_ids
            assert fx.operator_ids["other"] not in notified_ids
            # Cross-org events produce no notifications even though creator is eligible.
            assert all(r["entity_id"] not in {cross_lead, cross_agent, cross_buyer, inactive_creator, deleted_creator, restricted_creator} for r in notif_rows)
        finally:
            reports_tasks.ResendService = original_resend
            await conn.execute(
                "DELETE FROM report_subscriptions WHERE id = $1", sub_id
            )
            if event_ids:
                await conn.execute("DELETE FROM events WHERE id = ANY($1::TEXT[])", event_ids)
            await conn.execute(
                "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
                [fx.org_id, fx.org2_id],
            )
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1::TEXT[])", extra_ops)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_monthly_expense_isolation_and_primary_platform_costs_db():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        tag = fx.tag
        expense_ids: list[str] = []
        snap_ids: list[str] = []
        meta_ids: list[str] = []
        primary_created = False
        try:
            primary_row = await conn.fetchrow(
                "SELECT id FROM organizations WHERE id = $1", DEFAULT_ORG_ID
            )
            if primary_row is None:
                await _add_org(conn, DEFAULT_ORG_ID, "Driven By Assets")
                primary_created = True

            async def add_expense(exp_id, org_id, name, amount, start_date):
                expense_ids.append(exp_id)
                await conn.execute(
                    """
                    INSERT INTO expense_items (
                        id, organization_id, name, vendor, amount_cents, cadence,
                        start_date, created_at, updated_at
                    ) VALUES ($1,$2,$3,'Vendor',$4,'monthly',$5,$6,$6)
                    """,
                    exp_id, org_id, name, amount, start_date, _now(),
                )

            service = BillingService(
                conn, twilio=_UnconfiguredIntegration(), meta_ads=_UnconfiguredIntegration()
            )
            primary_baseline = await service.get_summary(
                DEFAULT_ORG_ID, period_start="2031-02-01", period_end="2031-02-28"
            )

            # Previous-month window (February 2031) isolation.
            await add_expense(f"p5fr-exp-primary-{tag}", DEFAULT_ORG_ID, "Primary Cost", 3100, "2031-02-01")
            await add_expense(f"p5fr-exp-org1-{tag}", fx.org_id, "Org1 Cost", 5000, "2031-02-01")
            await add_expense(f"p5fr-exp-org2-{tag}", fx.org2_id, "Org2 Cost", 7000, "2031-02-01")

            twilio_snap = f"p5fr-tw-{tag}"
            snap_ids.append(twilio_snap)
            await conn.execute(
                """
                INSERT INTO twilio_usage_snapshots (
                    id, category, usage_date, price_cents, synced_at
                ) VALUES ($1,$2,'2031-02-10',777,$3)
                """,
                twilio_snap, f"p5fr-cat-{tag}", _now(),
            )
            meta_snap = f"p5fr-meta-{tag}"
            meta_ids.append(meta_snap)
            await conn.execute(
                """
                INSERT INTO meta_ad_spend_snapshots (
                    id, ad_account_id, usage_date, spend_cents, currency, synced_at
                ) VALUES ($1,$2,'2031-02-10',555,'USD',$3)
                """,
                meta_snap, f"p5fr-acct-{tag}", _now(),
            )

            primary_summary = await service.get_summary(
                DEFAULT_ORG_ID, period_start="2031-02-01", period_end="2031-02-28"
            )
            assert primary_summary["mtd_static"] == primary_baseline["mtd_static"] + 3100
            assert primary_summary["mtd_twilio"] >= primary_baseline["mtd_twilio"] + 777
            assert primary_summary["mtd_meta"] >= primary_baseline["mtd_meta"] + 555
            assert primary_summary["mtd_total"] == (
                primary_summary["mtd_static"]
                + primary_summary["mtd_twilio"]
                + primary_summary["mtd_meta"]
            )

            org1_summary = await service.get_summary(
                fx.org_id, period_start="2031-02-01", period_end="2031-02-28"
            )
            assert org1_summary["mtd_static"] == 5000
            assert org1_summary["mtd_twilio"] == 0
            assert org1_summary["mtd_meta"] == 0
            assert org1_summary["twilio_configured"] is False
            assert org1_summary["meta_configured"] is False

            org2_summary = await service.get_summary(
                fx.org2_id, period_start="2031-02-01", period_end="2031-02-28"
            )
            assert org2_summary["mtd_static"] == 7000
            assert org2_summary["mtd_twilio"] == 0
            assert org2_summary["mtd_meta"] == 0

            # Manual expense report path is also org-scoped and primary-only
            # for platform costs.
            today = datetime.now(timezone.utc).date()
            month_start = today.replace(day=1).isoformat()
            primary_current_baseline = await service.get_expense_report(DEFAULT_ORG_ID)
            await add_expense(f"p5fr-exp-org1-cur-{tag}", fx.org_id, "Org1 Current", 4200, month_start)
            await add_expense(f"p5fr-exp-primary-cur-{tag}", DEFAULT_ORG_ID, "Primary Current", 1100, month_start)
            cur_tw = f"p5fr-tw-cur-{tag}"
            snap_ids.append(cur_tw)
            await conn.execute(
                """
                INSERT INTO twilio_usage_snapshots (
                    id, category, usage_date, price_cents, synced_at
                ) VALUES ($1,$2,$3,333,$4)
                """,
                cur_tw, f"p5fr-cat-cur-{tag}", today.isoformat(), _now(),
            )
            cur_meta = f"p5fr-meta-cur-{tag}"
            meta_ids.append(cur_meta)
            await conn.execute(
                """
                INSERT INTO meta_ad_spend_snapshots (
                    id, ad_account_id, usage_date, spend_cents, currency, synced_at
                ) VALUES ($1,$2,$3,222,'USD',$4)
                """,
                cur_meta, f"p5fr-acct-cur-{tag}", today.isoformat(), _now(),
            )

            org1_report = await service.get_expense_report(fx.org_id)
            org1_report_ids = {e["id"] for e in org1_report["expenses"]}
            assert f"p5fr-exp-org1-cur-{tag}" in org1_report_ids
            assert f"p5fr-exp-primary-cur-{tag}" not in org1_report_ids
            assert all(e.get("organization_id") in (None, fx.org_id) for e in org1_report["expenses"])
            assert org1_report["summary"]["mtd_twilio"] == 0
            assert org1_report["summary"]["mtd_meta"] == 0

            primary_report = await service.get_expense_report(DEFAULT_ORG_ID)
            primary_report_ids = {e["id"] for e in primary_report["expenses"]}
            assert f"p5fr-exp-primary-cur-{tag}" in primary_report_ids
            assert f"p5fr-exp-org1-cur-{tag}" not in primary_report_ids
            assert (
                primary_report["summary"]["mtd_twilio"]
                >= primary_current_baseline["summary"]["mtd_twilio"] + 333
            )
            assert (
                primary_report["summary"]["mtd_meta"]
                >= primary_current_baseline["summary"]["mtd_meta"] + 222
            )

            with pytest.raises(OrganizationScopeError):
                await service.get_summary(None)
            with pytest.raises(OrganizationScopeError):
                await service.get_expense_report(None)
        finally:
            if expense_ids:
                await conn.execute("DELETE FROM expense_items WHERE id = ANY($1::TEXT[])", expense_ids)
            if snap_ids:
                await conn.execute("DELETE FROM twilio_usage_snapshots WHERE id = ANY($1::TEXT[])", snap_ids)
            if meta_ids:
                await conn.execute("DELETE FROM meta_ad_spend_snapshots WHERE id = ANY($1::TEXT[])", meta_ids)
            if primary_created:
                await conn.execute("DELETE FROM organizations WHERE id = $1", DEFAULT_ORG_ID)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_weekly_performance_historical_attribution_db():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        extra_ops: list[str] = []
        call_ids: list[str] = []
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_a_username = f"rep-a-{fx.tag}"
            lead1 = await fx.add_lead("weekly1", owner=rep_a)
            lead2 = await fx.add_lead("weekly2", org=fx.org2_id, owner=fx.operator_ids["other"])

            async def add_call(org_id, operator_id, username, lead_id, hours_ago):
                call_id = await fx.add_call(
                    direction="outbound",
                    contact_type="lead",
                    contact_id=lead_id,
                    created_at=(datetime.now(timezone.utc) - timedelta(hours=hours_ago)).isoformat(),
                    duration=60,
                    provider_status="completed",
                    business_outcome="productive_conversation",
                    operator_id=username,
                    initiated_by=operator_id,
                    org=org_id,
                )
                call_ids.append(call_id)
                await conn.execute(
                    "UPDATE call_logs SET outcome_state='recorded', "
                    "outbound_dispatch_state='initiated' WHERE id=$1",
                    call_id,
                )

            await add_call(fx.org_id, rep_a, rep_a_username, lead1, hours_ago=12)
            await add_call(
                fx.org2_id, fx.operator_ids["other"], f"other-{fx.tag}", lead2, hours_ago=12
            )

            # Historical attribution: employee is now inactive but has
            # legitimate same-organization activity inside the weekly window.
            await conn.execute("UPDATE operators SET is_active = 0 WHERE id = $1", rep_a)

            subject, body = await _build_weekly_team_performance(
                conn, fx.org_id, "Driven By Assets"
            )
            assert "Team Performance" in subject
            assert "Rep-A" in body
            assert "(inactive)" in body
            assert "Other" not in body
            assert "1" in body
        finally:
            if call_ids:
                await conn.execute("DELETE FROM call_logs WHERE id = ANY($1::TEXT[])", call_ids)
            if extra_ops:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1::TEXT[])", extra_ops)
            await conn.execute(
                "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
                [fx.org_id, fx.org2_id],
            )
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_delivery_time_authorization_revalidation_db():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        tag = fx.tag
        created_orgs: list[str] = []
        sub_ids: list[str] = []
        op_ids: list[str] = []
        event_ids: list[str] = []
        original_resolve = ReportsService.resolve_delivery
        original_resend = reports_tasks.ResendService
        try:
            fixed_now = datetime(2026, 8, 13, 12, 0, tzinfo=timezone.utc)

            # Provider-send time: recipient removed / subscription disabled /
            # organization made ineligible during execution stops subsequent sends.
            for idx, scenario in enumerate(("remove_recipient", "disable_sub", "ineligible_org")):
                org_id = f"p5fr-delivery-{tag}-{idx}"
                created_orgs.append(org_id)
                await _add_org(conn, org_id, f"Delivery Org {idx}", approved=1)
                sub_id = f"p5fr-delivery-sub-{tag}-{idx}"
                sub_ids.append(sub_id)
                await _add_subscription(
                    conn, sub_id, org_id, "daily_briefing",
                    ["first@example.com", "second@example.com"],
                )

                class MutatingResend:
                    def __init__(self, target_org, target_sub, mode):
                        self.sent: list[str] = []
                        self.target_org = target_org
                        self.target_sub = target_sub
                        self.mode = mode

                    async def send_html(self, *, to_email, subject, html_body,
                                        from_email, reply_to=None):
                        self.sent.append(to_email)
                        if to_email == "first@example.com":
                            if self.mode == "remove_recipient":
                                await conn.execute(
                                    "UPDATE report_subscriptions SET recipients_json=$2 WHERE id=$1",
                                    self.target_sub, json.dumps(["first@example.com"]),
                                )
                            elif self.mode == "disable_sub":
                                await conn.execute(
                                    "UPDATE report_subscriptions SET enabled=0 WHERE id=$1",
                                    self.target_sub,
                                )
                            else:
                                await conn.execute(
                                    "UPDATE organizations SET is_approved=0 WHERE id=$1",
                                    self.target_org,
                                )
                        return True

                fake = MutatingResend(org_id, sub_id, scenario)
                reports_tasks.ResendService = lambda: fake
                summary = await dispatch_report(
                    "daily_briefing", conn,
                    organization_id=org_id, now=fixed_now,
                )
                assert fake.sent == ["first@example.com"], (scenario, fake.sent)
                assert summary["emails_sent"] == 1, scenario
                assert summary["emails_skipped_unauthorized"] >= 1, scenario

            # Notification emission time: operator becomes training-restricted
            # or moved cross-organization after content generation.
            for idx, mutation in enumerate(("training_restricted", "cross_org")):
                event_id = f"p5fr-notif-event-{tag}-{idx}"
                event_ids.append(event_id)
                op_username = f"p5fr-notif-op-{tag}-{idx}"
                op_id = await _add_operator(conn, op_username, fx.org_id)
                op_ids.append(op_id)
                await _add_event(
                    conn, event_id, fx.org_id,
                    "2026-08-13T14:00:00+00:00",
                    operator_id=op_username,
                    assigned_operator_id=op_id,
                )

                calls = {"count": 0}

                async def mutate_after_generation(self, organization_id, report_type, *,
                                                  mutation=mutation, op_id=op_id):
                    calls["count"] += 1
                    result = await original_resolve(self, organization_id, report_type)
                    if calls["count"] == 2:
                        if mutation == "training_restricted":
                            await conn.execute(
                                "UPDATE operators SET training_required=1, "
                                "training_qualified_at=NULL WHERE id=$1",
                                op_id,
                            )
                        else:
                            await conn.execute(
                                "UPDATE operators SET organization_id=$2 WHERE id=$1",
                                op_id, fx.org2_id,
                            )
                    return result

                ReportsService.resolve_delivery = mutate_after_generation
                fake = FakeResend()
                reports_tasks.ResendService = lambda: fake
                sub_id = f"p5fr-notif-sub-{tag}-{idx}"
                sub_ids.append(sub_id)
                await _add_subscription(
                    conn, sub_id, fx.org_id, "daily_briefing",
                    ["notify@example.com"],
                )
                summary = await dispatch_report(
                    "daily_briefing", conn,
                    organization_id=fx.org_id, now=fixed_now,
                )
                assert [x["to"] for x in fake.sent] == ["notify@example.com"], mutation
                rows = await conn.fetch(
                    "SELECT id FROM notifications WHERE organization_id=$1 "
                    "AND event_type='followup.due' AND entity_id=$2",
                    fx.org_id, event_id,
                )
                assert rows == [], (mutation, [dict(r) for r in rows])
                assert summary["notifications_skipped_unauthorized"] >= 1, mutation
                ReportsService.resolve_delivery = original_resolve
                await conn.execute(
                    "UPDATE report_subscriptions SET last_sent_at=NULL WHERE id=$1",
                    sub_id,
                )
                await conn.execute(
                    "DELETE FROM report_subscriptions WHERE id=$1", sub_id
                )
        finally:
            ReportsService.resolve_delivery = original_resolve
            reports_tasks.ResendService = original_resend
            await _cleanup_subscriptions(conn, sub_ids, created_orgs + [fx.org_id])
            if event_ids:
                await conn.execute("DELETE FROM events WHERE id = ANY($1::TEXT[])", event_ids)
            await conn.execute(
                "DELETE FROM notifications WHERE organization_id = ANY($1::TEXT[])",
                [fx.org_id, fx.org2_id] + created_orgs,
            )
            if op_ids:
                await conn.execute("DELETE FROM operators WHERE id = ANY($1::TEXT[])", op_ids)
            if created_orgs:
                await conn.execute(
                    "DELETE FROM organizations WHERE id = ANY($1::TEXT[])", created_orgs
                )
            await fx.cleanup()
            await conn.close()

    _run(run())

def test_snapshot_sync_transaction_rollback_db():
    async def run():
        conn = await _connect()
        tag = uuid.uuid4().hex[:8]
        twilio_period = ("2035-03-01", "2035-03-31")
        meta_period = ("2035-04-01", "2035-04-30")
        meta_account = f"act_rollback_{tag}"
        categories = ["calls", "recordings", "recordingstorage", "phonenumbers"]

        class _RollbackTwilio:
            account_sid = "ACrollback"

            def is_configured(self):
                return True

            async def fetch_usage_records(self, category, start_date, end_date):
                if category == "calls":
                    return [
                        {"category": "calls", "usage_date": "2035-03-11",
                         "price_cents": 999, "usage_quantity": "1",
                         "usage_unit": "minutes", "usage_count": 1,
                         "description": "Updated"},
                        {"category": "calls", "usage_date": "2035-03-12",
                         "price_cents": 333, "usage_quantity": "1",
                         "usage_unit": "minutes", "usage_count": 1,
                         "description": "New"},
                    ]
                return []

        class _RollbackMeta:
            def is_configured(self):
                return True

            def account_path(self):
                return meta_account

            async def fetch_daily_spend(self, start_date, end_date):
                return [
                    {"usage_date": "2035-04-11", "spend_cents": 777, "currency": "USD"},
                ]

        class _FailingCoveragePool:
            def __init__(self, inner):
                self.inner = inner

            def transaction(self):
                return self.inner.transaction()

            async def execute(self, query, *params):
                if "billing_snapshot_coverage" in query:
                    raise RuntimeError("simulated coverage evidence write failure")
                return await self.inner.execute(query, *params)

            async def fetch(self, query, *params):
                return await self.inner.fetch(query, *params)

            async def fetchrow(self, query, *params):
                return await self.inner.fetchrow(query, *params)

            async def fetchval(self, query, *params):
                return await self.inner.fetchval(query, *params)

            async def executemany(self, query, args):
                if "billing_snapshot_coverage" in query:
                    raise RuntimeError("simulated coverage evidence write failure")
                return await self.inner.executemany(query, args)

        try:
            # --- Twilio rollback ---
            await conn.execute(
                "DELETE FROM twilio_usage_snapshots WHERE usage_date >= $1 AND usage_date <= $2",
                *twilio_period,
            )
            await conn.execute(
                "DELETE FROM billing_snapshot_coverage WHERE provider='twilio' "
                "AND period_start=$1 AND period_end=$2",
                *twilio_period,
            )
            await conn.execute(
                "INSERT INTO twilio_usage_snapshots "
                "(id, category, usage_date, usage_quantity, usage_unit, usage_count, price_cents, description, synced_at) "
                "VALUES ($1,'calls','2035-03-10','1','minutes',1,111,'Stale','2026-01-01T00:00:00+00:00'),"
                "($2,'calls','2035-03-11','1','minutes',1,222,'Old','2026-01-01T00:00:00+00:00')",
                f"p5fr-rb-a-{tag}", f"p5fr-rb-b-{tag}",
            )
            await conn.executemany(
                "INSERT INTO billing_snapshot_coverage "
                "(provider, scope_key, period_start, period_end, verified_at, record_count) "
                "VALUES ('twilio',$1,$2,$3,'2026-01-01T00:00:00+00:00',2)",
                [(cat, twilio_period[0], twilio_period[1]) for cat in categories],
            )
            service = BillingService(
                _FailingCoveragePool(conn), twilio=_RollbackTwilio()
            )
            with pytest.raises(RuntimeError):
                await service.sync_twilio_usage(
                    start_date=date(2035, 3, 1), end_date=date(2035, 3, 31)
                )
            rows = await conn.fetch(
                "SELECT category, usage_date, price_cents FROM twilio_usage_snapshots "
                "WHERE usage_date >= $1 AND usage_date <= $2 ORDER BY usage_date",
                *twilio_period,
            )
            assert [(r["usage_date"], r["price_cents"]) for r in rows] == [
                ("2035-03-10", 111), ("2035-03-11", 222),
            ]
            cov = await conn.fetch(
                "SELECT verified_at FROM billing_snapshot_coverage "
                "WHERE provider='twilio' AND scope_key='calls' "
                "AND period_start=$1 AND period_end=$2",
                *twilio_period,
            )
            assert cov[0]["verified_at"] == "2026-01-01T00:00:00+00:00"

            # --- Meta rollback ---
            await conn.execute(
                "DELETE FROM meta_ad_spend_snapshots WHERE ad_account_id=$1 AND usage_date >= $2 AND usage_date <= $3",
                meta_account, *meta_period,
            )
            await conn.execute(
                "DELETE FROM billing_snapshot_coverage WHERE provider='meta' "
                "AND scope_key=$1 AND period_start=$2 AND period_end=$3",
                meta_account, *meta_period,
            )
            await conn.execute(
                "INSERT INTO meta_ad_spend_snapshots "
                "(id, ad_account_id, usage_date, spend_cents, currency, synced_at) "
                "VALUES ($1,$2,'2035-04-11',500,'USD','2026-01-01T00:00:00+00:00')",
                f"p5fr-rb-m-{tag}", meta_account,
            )
            await conn.execute(
                "INSERT INTO billing_snapshot_coverage "
                "(provider, scope_key, period_start, period_end, verified_at, record_count) "
                "VALUES ('meta',$1,$2,$3,'2026-01-01T00:00:00+00:00',1)",
                meta_account, *meta_period,
            )
            meta_service = BillingService(
                _FailingCoveragePool(conn), meta_ads=_RollbackMeta()
            )
            with pytest.raises(RuntimeError):
                await meta_service.sync_meta_spend(
                    start_date=date(2035, 4, 1), end_date=date(2035, 4, 30)
                )
            meta_row = await conn.fetchrow(
                "SELECT spend_cents FROM meta_ad_spend_snapshots "
                "WHERE ad_account_id=$1 AND usage_date='2035-04-11'",
                meta_account,
            )
            assert meta_row["spend_cents"] == 500
            meta_cov = await conn.fetchrow(
                "SELECT verified_at FROM billing_snapshot_coverage "
                "WHERE provider='meta' AND scope_key=$1 "
                "AND period_start=$2 AND period_end=$3",
                meta_account, *meta_period,
            )
            assert meta_cov["verified_at"] == "2026-01-01T00:00:00+00:00"
        finally:
            await conn.execute(
                "DELETE FROM twilio_usage_snapshots WHERE usage_date >= $1 AND usage_date <= $2",
                *twilio_period,
            )
            await conn.execute(
                "DELETE FROM billing_snapshot_coverage WHERE provider='twilio' "
                "AND period_start=$1 AND period_end=$2",
                *twilio_period,
            )
            await conn.execute(
                "DELETE FROM meta_ad_spend_snapshots WHERE ad_account_id=$1",
                meta_account,
            )
            await conn.execute(
                "DELETE FROM billing_snapshot_coverage WHERE provider='meta' AND scope_key=$1",
                meta_account,
            )
            await conn.close()

    _run(run())
