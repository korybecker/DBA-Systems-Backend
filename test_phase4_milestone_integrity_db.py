"""
backend/test_phase4_milestone_integrity_db.py

Cross-period canonical acquisition milestone evidence regression tests:
- an existing Draft Sent/Offer Submitted milestone outside the reporting
  period must not be recreated by later repeated contributions or timestamps;
- stage history, timestamp fallback and contribution-only lifetime precedence;
- multiple representatives, historical roles, reassignment and unattributed
  evidence;
- exact summary/drilldown count and actor consistency per scope.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import uuid

from analytics.performance import PerformanceAnalyticsService
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase4_analytics_deals_db import (
    _add_operator,
    _cleanup_phase4,
    _iso,
    _setup_roles,
)


def _run(coro):
    return asyncio.run(coro)


def _iso_days_ago(days: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()


def _period(start_days: int, end_days: int) -> dict[str, str]:
    today = datetime.now(timezone.utc).date()
    return {
        "period": "custom",
        "start_date": (today - timedelta(days=start_days)).isoformat(),
        "end_date": (today - timedelta(days=end_days)).isoformat(),
    }


async def _add_stage(conn, lead_id: str, stage: str, operator_id: str | None, changed_at: str) -> None:
    await conn.execute(
        """
        INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
        VALUES ($1,$2,'New',$3,$4,$5)
        """,
        str(uuid.uuid4()), lead_id, stage, operator_id, changed_at,
    )


async def _add_contribution(
    conn, org_id: str, lead_id: str, operator_id: str | None,
    contribution_type: str, occurred_at: str, source_type: str = "lead",
) -> None:
    await conn.execute(
        """
        INSERT INTO relationship_contributions (
            id, organization_id, entity_type, entity_id, lead_id, operator_id,
            contribution_type, source_type, source_id, occurred_at, created_at,
            attribution_basis
        ) VALUES ($1,$2,'lead',$3,$3,$4,$5,$6,$3,$7,$8,'recorded')
        """,
        str(uuid.uuid4()), org_id, lead_id, operator_id, contribution_type,
        source_type, occurred_at, _now(),
    )


def _activity_metric(response: dict, key: str) -> int:
    return int(response["aggregate"]["metrics"]["activity"][key]["value"])


def test_cross_period_milestones_resolve_lifetime_evidence_and_match_drilldowns():
    async def scenario():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            started = _iso(days_ago=125)
            setter_id, full_id, dispo_id, tc_id, _dispo_un, _tc_un = await _setup_roles(conn, fx, started)
            mgr_id = fx.operator_ids["mgr"]
            del dispo_id, tc_id
            period_a = _period(90, 80)
            period_b = _period(70, 60)
            at_a = _iso_days_ago(85)
            at_b = _iso_days_ago(65)

            # Lead 1: stage Draft Sent in A, repeated draft contribution and
            # Offer Submitted in B. Canonical: draft A (setter), offer B (full).
            lead1 = await fx.add_lead("mil1", phone="6155551101", owner=setter_id)
            await _add_stage(conn, lead1, "Draft Sent", setter_id, at_a)
            await _add_contribution(conn, fx.org_id, lead1, setter_id, "draft_sent", at_b)
            await _add_stage(conn, lead1, "Offer Submitted", full_id, at_b)

            # Lead 2: stage Draft Sent in A (full), Offer Submitted timestamp
            # in B attributed by its offer contribution (setter). Reassign
            # ownership to setter in B; historical draft attribution unchanged.
            lead2 = await fx.add_lead("mil2", phone="6155551102", owner=setter_id)
            await _add_stage(conn, lead2, "Draft Sent", full_id, at_a)
            await conn.execute(
                "UPDATE leads SET offer_submitted_at=$2, assigned_representative_id=$3 WHERE id=$1",
                lead2, at_b, setter_id,
            )
            await _add_contribution(conn, fx.org_id, lead2, setter_id, "offer_submitted", at_b)

            # Lead 3: no stage history; timestamp Draft Sent in A with a later
            # repeated draft contribution in B. Canonical: draft A (setter).
            lead3 = await fx.add_lead("mil3", phone="6155551103", owner=full_id)
            await conn.execute(
                "UPDATE leads SET draft_sent_at=$2 WHERE id=$1",
                lead3, at_a,
            )
            await _add_contribution(conn, fx.org_id, lead3, setter_id, "draft_sent", at_a)
            await _add_contribution(conn, fx.org_id, lead3, full_id, "draft_sent", at_b)

            # Lead 4: contribution-only history. Draft contribution in A (full)
            # and Offer contribution in B (setter). Both canonical by type.
            lead4 = await fx.add_lead("mil4", phone="6155551104", owner=full_id)
            await _add_contribution(conn, fx.org_id, lead4, full_id, "draft_sent", at_a)
            await _add_contribution(conn, fx.org_id, lead4, setter_id, "offer_submitted", at_b)

            # Lead 5: multiple representatives and historical roles only
            # (stage history A setter -> stage history B full).
            lead5 = await fx.add_lead("mil5", phone="6155551105", owner=full_id)
            await _add_stage(conn, lead5, "Draft Sent", setter_id, at_a)
            await _add_stage(conn, lead5, "Offer Submitted", full_id, at_b)

            # Lead 6: unattributable stage evidence (operator_id NULL, no
            # contribution fallback). Counted only in whole-org admin totals.
            lead6 = await fx.add_lead("mil6", phone="6155551106", owner=full_id)
            await _add_stage(conn, lead6, "Draft Sent", None, at_a)

            svc = PerformanceAnalyticsService(conn)

            def perf_args(view: str, *, visible=None, selected=None, admin=False, manager=False):
                return dict(
                    organization_id=fx.org_id,
                    visible_operator_ids=visible,
                    selected_operator_id=selected,
                    is_admin=admin,
                    is_manager=manager,
                    view=view,
                    sections={"scorecards"},
                )

            async def drill(metric: str, period: dict, *, visible=None, selected=None):
                return await svc.drilldown(
                    organization_id=fx.org_id,
                    visible_operator_ids=visible,
                    selected_operator_id=selected,
                    metric=metric,
                    period="custom",
                    start_date=period["start_date"],
                    end_date=period["end_date"],
                )

            # Admin whole-org: A has 6 drafts (setter 3, full 2, unattributed 1),
            # 0 offers; B has 0 drafts, 4 offers (setter 2, full 2).
            admin_a = await svc.get_performance(**perf_args("company", admin=True), **period_a)
            admin_b = await svc.get_performance(**perf_args("company", admin=True), **period_b)
            assert _activity_metric(admin_a, "drafts_sent") == 6
            assert _activity_metric(admin_a, "offers_submitted") == 0
            assert _activity_metric(admin_b, "drafts_sent") == 0
            assert _activity_metric(admin_b, "offers_submitted") == 4

            drill_a_drafts = await drill("drafts_sent", period_a)
            drill_b_drafts = await drill("drafts_sent", period_b)
            drill_a_offers = await drill("offers_submitted", period_a)
            drill_b_offers = await drill("offers_submitted", period_b)
            assert drill_a_drafts["total"] == 6
            assert drill_b_drafts["total"] == 0
            assert drill_a_offers["total"] == 0
            assert drill_b_offers["total"] == 4
            operator_ids = {(item.get("operator_id") or None) for item in drill_b_offers["items"]}
            assert operator_ids == {setter_id, full_id}

            # Team scope (manager + setter + full): excludes unattributed lead 6.
            team_scope = [mgr_id, setter_id, full_id]
            team_a = await svc.get_performance(**perf_args("team", visible=team_scope, manager=True), **period_a)
            team_b = await svc.get_performance(**perf_args("team", visible=team_scope, manager=True), **period_b)
            assert _activity_metric(team_a, "drafts_sent") == 5
            assert _activity_metric(team_a, "offers_submitted") == 0
            assert _activity_metric(team_b, "drafts_sent") == 0
            assert _activity_metric(team_b, "offers_submitted") == 4
            team_drill_a = await drill("drafts_sent", period_a, visible=team_scope)
            team_drill_b = await drill("offers_submitted", period_b, visible=team_scope)
            assert team_drill_a["total"] == 5
            assert team_drill_b["total"] == 4
            assert all(item.get("operator_id") in {setter_id, full_id} for item in team_drill_a["items"])

            # Personal scope (setter): A drafts 3, B offers 2.
            setter_a = await svc.get_performance(
                **perf_args("detail", visible=[setter_id], selected=setter_id),
                **period_a,
            )
            setter_b = await svc.get_performance(
                **perf_args("detail", visible=[setter_id], selected=setter_id),
                **period_b,
            )
            assert _activity_metric(setter_a, "drafts_sent") == 3
            assert _activity_metric(setter_b, "offers_submitted") == 2
            setter_drill_a = await drill("drafts_sent", period_a, visible=[setter_id], selected=setter_id)
            setter_drill_b = await drill("offers_submitted", period_b, visible=[setter_id], selected=setter_id)
            assert setter_drill_a["total"] == 3
            assert setter_drill_b["total"] == 2
            assert all(item.get("operator_id") == setter_id for item in setter_drill_b["items"])

            # Personal scope (full): B offers 2 from lead1 and lead5.
            full_b = await svc.get_performance(
                **perf_args("detail", visible=[full_id], selected=full_id),
                **period_b,
            )
            assert _activity_metric(full_b, "offers_submitted") == 2
            full_drill_b = await drill("offers_submitted", period_b, visible=[full_id], selected=full_id)
            assert full_drill_b["total"] == 2
        finally:
            await _cleanup_phase4(conn, fx)
            await conn.close()

    _run(scenario())
