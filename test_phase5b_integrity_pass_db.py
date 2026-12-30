"""
backend/test_phase5b_integrity_pass_db.py

Final Phase 5B integrity-pass regressions:
- individual vs bulk canonical commitment parity (parked, check-ins,
  suppression, responsibility transfers, callbacks, SMS obligations), constant
  query count, failure propagation, and Analytics workload/maintenance parity
- separation of scheduled occurrence vs response deadline with accurate
  business-hours SMS SLA metadata
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

from analytics.performance import PerformanceAnalyticsService
from commitments.service import (
    classify_operator_commitments,
    collect_commitments_bulk,
    collect_contact_commitments,
    collect_operator_commitments,
    group_operator_commitments,
)
from sms.response import SmsResponseService
from sms.workflow import response_deadline_for
from test_phase2_communication_db import Fixture, _connect
from test_phase5b_commitments_db import _cleanup as _cleanup5b, _insert_event, _iso
from work.commitments import (
    collect_commitments as work_collect_commitments,
    collect_commitments_bulk as work_bulk,
)

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


def _period_args():
    end_day = datetime.now(UTC).date() + timedelta(days=1)
    start_day = datetime.now(UTC).date() - timedelta(days=14)
    return {
        "period": "custom",
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
    }


class _CountingConn:
    def __init__(self, conn):
        self._conn = conn
        self.queries: list[str] = []

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetchrow(sql, *args, **kwargs)

    async def execute(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.execute(sql, *args, **kwargs)


class _FailingConn:
    def __init__(self, conn, needle):
        self._conn = conn
        self._needle = needle

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, sql, *args, **kwargs):
        if self._needle in str(sql):
            raise RuntimeError("simulated bulk query failure")
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql, *args, **kwargs):
        if self._needle in str(sql):
            raise RuntimeError("simulated bulk query failure")
        return await self._conn.fetchrow(sql, *args, **kwargs)


def _normalize_grouped(grouped: dict) -> dict:
    def norm(rows):
        result = []
        for r in rows:
            item = dict(r)
            if isinstance(item.get("due_at"), datetime):
                item["due_at"] = item["due_at"].astimezone(UTC).isoformat()
            result.append(item)
        return sorted(result, key=lambda x: (x["entity_id"], x.get("canonical_id") or ""))

    return {"due": norm(grouped.get("due", [])), "overdue": norm(grouped.get("overdue", []))}


def test_bulk_matches_individual_canonical_commitments_and_query_counts(monkeypatch):
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            admin_id = fx.operator_ids["admin"]
            now = datetime.now(UTC).replace(microsecond=0)
            established = _iso(now - timedelta(days=30))

            # Buyer: overdue check-in for rep-a.
            buyer_active = await fx.add_buyer("bulkActive", phone="6155557401", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, buyer_active,
            )
            # Buyer: parked with review date -> parked review for rep-b, no check-in.
            buyer_parked = await fx.add_buyer("bulkParked", phone="6155557402", owner=rep_b, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, buyer_parked,
            )
            review_due = _iso(now + timedelta(days=2))
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, parked_at, parked_note,
                    parked_follow_up_at, created_at, updated_at
                ) VALUES ('buyer',$1,$2,$3,'parked review',$4,$3,$3)
                """,
                buyer_parked, fx.org_id, _iso(now - timedelta(hours=2)), review_due,
            )
            # Buyer: parked without review date -> no check-in and no review row.
            buyer_parked_nodate = await fx.add_buyer("bulkParked2", phone="6155557403", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, buyer_parked_nodate,
            )
            await conn.execute(
                "INSERT INTO contact_work_state (entity_type, entity_id, organization_id, parked_at, parked_note, created_at, updated_at) VALUES ('buyer',$1,$2,$3,'parked no date',$3,$3)",
                buyer_parked_nodate, fx.org_id, _iso(now - timedelta(hours=1)),
            )
            # Buyer: callback + SMS response obligation + overdue event on same contact.
            buyer_cb = await fx.add_buyer("bulkCb", phone="6155557404", owner=rep_a, status="Cold")
            cb_id = f"bulk-cb-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, origin, first_required_attention_at,
                    last_activity_at, source_count, attempt_count, created_at, updated_at,
                    assigned_operator_id, relationship_owner_id
                ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','buyer',$4,'missed_inbound_call',$5,$5,1,0,$5,$5,$6,$7)
                """,
                cb_id, fx.org_id, f"phone-{cb_id}", buyer_cb, _iso(now), rep_b, rep_a,
            )
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_cb,
                event_time=_iso(now - timedelta(hours=2)), purpose="follow_up", assigned=rep_b,
                creator_username=f"rep-b-{fx.tag}",
            )
            buyer_sms = await fx.add_buyer("bulkSms", phone="6155557409", owner=rep_a, status="Cold")
            conv_cb = await fx.add_conversation("bulkSms", contact_type="buyer", contact_id=buyer_sms, phone="6155557409", assigned_operator_id=rep_b)
            await conn.execute(
                "UPDATE sms_conversations SET created_at=$1 WHERE id=$2",
                _iso(now - timedelta(days=2)), conv_cb,
            )
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin, cycle_started_at,
                    first_required_attention_at, last_activity_at, source_count, attempt_count,
                    created_at, updated_at
                ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','buyer',$4,$5,'inbound_message',$6,$6,$6,1,0,$7,$7)
                """,
                f"bulk-msg-{fx.tag}", fx.org_id, f"phone-{fx.tag}-msg", buyer_sms, conv_cb,
                _iso(now - timedelta(hours=1)), _iso(now - timedelta(hours=1)),
            )

            # Agents: suppressed check-in by owner commitment; overdue check-in
            # protected from another rep's event.
            agent_supp = await fx.add_agent("bulkSupp", phone="6155557405", owner=rep_a, status="Active")
            agent_over = await fx.add_agent("bulkOver", phone="6155557406", owner=rep_a, status="Active")
            for aid in (agent_supp, agent_over):
                await conn.execute(
                    "UPDATE agents SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                    established, aid,
                )
            await _insert_event(
                conn, fx, contact_type="agent", contact_id=agent_supp,
                event_time=_iso(now + timedelta(days=2)), purpose="follow_up", assigned=rep_a,
                creator_username=f"rep-a-{fx.tag}",
            )
            await _insert_event(
                conn, fx, contact_type="agent", contact_id=agent_over,
                event_time=_iso(now + timedelta(days=2)), purpose="follow_up", assigned=rep_b,
                creator_username=f"rep-b-{fx.tag}",
            )

            # Leads: parked review for rep-a; unlinked SMS commitment for rep-a.
            lead_parked = await fx.add_lead("bulkLeadPark", phone="6155557407", owner=rep_a)
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, parked_at, parked_note,
                    parked_follow_up_at, created_at, updated_at
                ) VALUES ('lead',$1,$2,$3,'lead parked',$4,$3,$3)
                """,
                lead_parked, fx.org_id, _iso(now - timedelta(hours=1)), _iso(now + timedelta(days=3)),
            )
            lead_sms = await fx.add_lead("bulkLeadSms", phone="6155557408", owner=rep_b)
            conv_lead = await fx.add_conversation("bulkLeadSms", contact_type="prospect", contact_id=lead_sms, phone="6155557408", assigned_operator_id=rep_a)
            await conn.execute(
                "UPDATE sms_conversations SET created_at=$1 WHERE id=$2",
                _iso(now - timedelta(days=2)), conv_lead,
            )
            await conn.execute(
                """
                INSERT INTO sms_conversation_commitments (
                    id, organization_id, conversation_id, commitment_type, scheduled_for,
                    status, created_at, updated_at, assigned_operator_id, created_by_operator_id
                ) VALUES ($1,$2,$3,'follow_up',$4,'pending',$5,$5,$6,$6)
                """,
                f"bulk-smscm-{fx.tag}", fx.org_id, conv_lead, _iso(now + timedelta(days=1)),
                _iso(now - timedelta(hours=1)), rep_a,
            )

            ops = [rep_a, rep_b, mgr, admin_id]
            now_check = now
            # Compare bulk exactly against individual canonical grouping for all
            # domains/operators.
            bulk_results = {}
            for domain in ("lead", "agent", "buyer"):
                bulk = await collect_commitments_bulk(
                    conn, entity=domain, organization_id=fx.org_id,
                    operator_ids=ops, now=now_check,
                )
                bulk_results[domain] = bulk
                work_out = await work_bulk(
                    conn, entity=domain, organization_id=fx.org_id,
                    operator_ids=ops, now=now_check,
                )
                assert _normalize_grouped({op: work_out[op] for op in ops}) == _normalize_grouped(
                    {op: bulk[op] for op in ops}
                )
                for op in ops:
                    single_entries = await collect_operator_commitments(
                        conn, entity=domain, organization_id=fx.org_id,
                        operator_id=op, now=now_check,
                    )
                    classified = classify_operator_commitments(single_entries, now=now_check)
                    assert _normalize_grouped(bulk[op]) == _normalize_grouped(classified), (
                        f"bulk/single commitment parity mismatch for {domain}/{op}"
                    )
                    assert _normalize_grouped(work_out[op]) == _normalize_grouped(classified)
                    single_group = group_operator_commitments(single_entries, now=now_check)
                    mywork_group = await work_collect_commitments(
                        conn, entity=domain, organization_id=fx.org_id,
                        operator_id=op, now=now_check,
                    )
                    assert _normalize_grouped(mywork_group) == _normalize_grouped(single_group), (
                        f"My Work contact grouping mismatch for {domain}/{op}"
                    )
                    for bucket in ("due", "overdue"):
                        grouped_ids = [r["entity_id"] for r in mywork_group[bucket]]
                        assert len(grouped_ids) == len(set(grouped_ids)), (
                            "My Work grouped rows must be unique per contact"
                        )
                        canonical_ids = [r["canonical_id"] for r in bulk[op][bucket]]
                        assert len(canonical_ids) == len(set(canonical_ids)), (
                            "bulk commitment rows must be deduplicated by canonical commitment"
                        )

            # Canonical eligibility expectations:
            rep_a_buyer_over = {r["entity_id"]: r for r in bulk_results["buyer"][rep_a]["overdue"]}
            rep_a_buyer_due = {r["entity_id"]: r for r in bulk_results["buyer"][rep_a]["due"]}
            rep_b_buyer_due = {r["entity_id"]: r for r in bulk_results["buyer"][rep_b]["due"]}
            rep_b_buyer_over = {r["entity_id"]: r for r in bulk_results["buyer"][rep_b]["overdue"]}
            assert rep_a_buyer_over[buyer_active]["commitment_type"] == "relationship_check_in"
            assert buyer_parked_nodate not in rep_a_buyer_over and buyer_parked_nodate not in rep_a_buyer_due
            assert rep_b_buyer_due[buyer_parked]["commitment_type"] == "parked_follow_up"
            assert buyer_parked not in rep_b_buyer_over
            assert rep_b_buyer_due[buyer_cb]["commitment_type"] == "callback_now"
            assert rep_b_buyer_due[buyer_cb]["commitment_type"] != "text_response"
            assert rep_b_buyer_over[buyer_cb]["commitment_type"] == "follow_up"
            assert any(
                r["entity_id"] == buyer_sms and r["commitment_type"] == "text_response"
                for r in bulk_results["buyer"][rep_b]["due"]
            ), "canonical SMS response obligation must be in bulk output"
            # Rep-a is relationship owner but callback/SMS response/event are
            # assigned to rep-b; rep-a must not receive them.
            assert buyer_cb not in rep_a_buyer_due and buyer_cb not in rep_a_buyer_over
            assert buyer_sms not in rep_a_buyer_due and buyer_sms not in rep_a_buyer_over
            rep_a_agent_over = {r["entity_id"]: r for r in bulk_results["agent"][rep_a]["overdue"]}
            rep_a_agent_due = {r["entity_id"]: r for r in bulk_results["agent"][rep_a]["due"]}
            assert rep_a_agent_over[agent_over]["commitment_type"] == "relationship_check_in"
            assert agent_supp not in rep_a_agent_over
            assert any(r["entity_id"] == agent_supp for r in bulk_results["agent"][rep_a]["due"])
            assert any(r["entity_id"] == agent_over for r in bulk_results["agent"][rep_b]["due"])
            assert any(
                r["entity_id"] == lead_parked and r["commitment_type"] == "parked_follow_up"
                for r in bulk_results["lead"][rep_a]["due"]
            )
            assert any(
                r["entity_id"] == lead_sms and r["commitment_type"] == "sms_follow_up"
                for r in bulk_results["lead"][rep_a]["due"]
            )

            # Constant query count for one vs many operators.
            counted = _CountingConn(conn)
            await collect_commitments_bulk(
                counted, entity="buyer", organization_id=fx.org_id,
                operator_ids=[rep_b], now=now_check,
            )
            one_count = len(counted.queries)
            counted.queries = []
            await collect_commitments_bulk(
                counted, entity="buyer", organization_id=fx.org_id,
                operator_ids=[rep_b, rep_a, mgr, admin_id], now=now_check,
            )
            many_count = len(counted.queries)
            assert one_count == many_count, (
                f"bulk commitment query count grew with operators: {one_count} -> {many_count}"
            )
            # Query failure must propagate, not silently become empty.
            try:
                await collect_commitments_bulk(
                    _FailingConn(conn, "o.kind = 'message_response'"),
                    entity="buyer", organization_id=fx.org_id,
                    operator_ids=[rep_a, rep_b], now=now_check,
                )
                raise AssertionError("bulk query failure silently returned empty")
            except RuntimeError as exc:
                assert "simulated bulk query failure" in str(exc)
        finally:
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_analytics_workload_and_relationship_metrics_use_canonical_commitments():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now = datetime.now(UTC).replace(microsecond=0)
            established = _iso(now - timedelta(days=30))

            # Overdue canonical check-in (counts as overdue maintenance, not
            # overdue_commitments_total/overdue_events).
            b_overdue = await fx.add_buyer("anOver", phone="6155557501", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, b_overdue,
            )
            # On-track canonical check-in with explicit future deferral.
            b_track = await fx.add_buyer("anTrack", phone="6155557502", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL, next_check_in_at=$2 WHERE id=$3",
                established, _iso(now + timedelta(days=5)), b_track,
            )
            # Suppressed by genuine upcoming owner commitment (counts on-track).
            b_supp = await fx.add_buyer("anSupp", phone="6155557503", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, b_supp,
            )
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=b_supp,
                event_time=_iso(now + timedelta(days=2)), purpose="follow_up", assigned=rep_a,
                creator_username=f"rep-a-{fx.tag}",
            )
            # Parked with past review: parked due, excluded from maintenance.
            b_parked = await fx.add_buyer("anPark", phone="6155557504", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                established, b_parked,
            )
            await conn.execute(
                """
                INSERT INTO contact_work_state (
                    entity_type, entity_id, organization_id, parked_at, parked_note,
                    parked_follow_up_at, created_at, updated_at
                ) VALUES ('buyer',$1,$2,$3,'parked review overdue',$4,$3,$3)
                """,
                b_parked, fx.org_id, _iso(now - timedelta(days=1)), _iso(now - timedelta(hours=1)),
            )
            # Ordinary overdue event remains in commitment totals.
            b_event = await fx.add_buyer("anEvent", phone="6155557505", owner=rep_a, status="Cold")
            await _insert_event(
                conn, fx, contact_type="buyer", contact_id=b_event,
                event_time=_iso(now - timedelta(hours=3)), purpose="follow_up", assigned=rep_a,
                creator_username=f"rep-a-{fx.tag}",
            )

            svc = PerformanceAnalyticsService(conn)
            perf = await svc.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a],
                is_admin=False, is_manager=True, view="full",
                sections={"relationships", "workload"},
                **_period_args(),
            )
            rows = {p["operator_id"]: p for p in perf["people"]}
            counts = rows[rep_a]["raw_counts"]
            assert counts["overdue_relationship_maintenance"] == 1
            assert counts["relationships_on_track"] == 2
            assert counts["relationships_on_track_or_overdue"] == 3
            assert counts["overdue_commitments_total"] == 1
            assert counts["overdue_events"] == 1
            assert counts["parked_due_count"] == 1
            # Drilldown evidence derives from canonical check-in.
            drill = await svc.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a],
                selected_operator_id=None,
                metric="overdue_relationship_maintenance",
                **_period_args(),
            )
            ev_items = drill.get("items", drill.get("evidence", []))
            assert any(
                item.get("entity_id") == b_overdue
                and item.get("source_type") == "relationship_checkin"
                for item in ev_items
            )
        finally:
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_analytics_counts_individual_overdue_commitments_on_same_contact():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now = datetime.now(UTC).replace(microsecond=0)
            buyer_id = await fx.add_buyer("multiOverdue", phone="6155557551", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                _iso(now - timedelta(days=60)), buyer_id,
            )
            event_id = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time=_iso(now - timedelta(hours=2)), purpose="follow_up", assigned=rep_a,
                creator_username=f"rep-a-{fx.tag}",
            )
            conv_id = await fx.add_conversation(
                "multiOverdue", contact_type="buyer", contact_id=buyer_id,
                phone="6155557551", assigned_operator_id=rep_a,
            )
            await conn.execute(
                "UPDATE sms_conversations SET created_at=$1 WHERE id=$2",
                _iso(now - timedelta(days=10)), conv_id,
            )
            obligation_id = f"multi-msg-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin, cycle_started_at,
                    first_required_attention_at, last_activity_at, source_count, attempt_count,
                    created_at, updated_at
                ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','buyer',$4,$5,'inbound_message',$6,$6,$6,1,0,$6,$6)
                """,
                obligation_id, fx.org_id, f"phone-{obligation_id}", buyer_id, conv_id,
                _iso(now - timedelta(days=3)),
            )
            # Canonical bulk: 3 individual overdue commitments on the same contact.
            bulk = await collect_commitments_bulk(
                conn, entity="buyer", organization_id=fx.org_id,
                operator_ids=[rep_a], now=now,
            )
            overdue_rows = bulk[rep_a]["overdue"]
            assert len(overdue_rows) == 3
            assert {r["entity_id"] for r in overdue_rows} == {buyer_id}
            types = sorted(r["commitment_type"] for r in overdue_rows)
            assert types == ["follow_up", "relationship_check_in", "text_response"]
            # My Work retains one unique-contact row for the same bucket.
            work_group = await work_collect_commitments(
                conn, entity="buyer", organization_id=fx.org_id,
                operator_id=rep_a, now=now,
            )
            assert len(work_group["overdue"]) == 1
            assert work_group["overdue"][0]["entity_id"] == buyer_id
            assert work_group["overdue"][0]["commitment_type"] == "relationship_check_in"  # earliest

            svc = PerformanceAnalyticsService(conn)
            perf = await svc.get_performance(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a],
                is_admin=False, is_manager=True, view="full",
                sections={"relationships", "workload"},
                **_period_args(),
            )
            counts = {p["operator_id"]: p for p in perf["people"]}[rep_a]["raw_counts"]
            # Earliest-based contact grouping previously hid follow_up/text_response.
            assert counts["overdue_relationship_maintenance"] == 1
            assert counts["overdue_commitments_total"] == 2
            assert counts["overdue_events"] == 1
            assert counts["overdue_sms_responses"] == 1
            assert counts["overdue_sms_commitments"] == 0

            drill = await svc.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a],
                selected_operator_id=None,
                metric="overdue_commitments_total",
                **_period_args(),
            )
            evidence = drill.get("items", drill.get("evidence", []))
            buyer_evidence = [e for e in evidence if e.get("entity_id") == buyer_id]
            assert len(buyer_evidence) == 2, "both ordinary overdue commitments must have evidence"
            assert {e.get("source_id") for e in buyer_evidence} == {
                event_id, obligation_id,
            }
            assert all(e.get("source_type") == "commitment" for e in buyer_evidence)
            rel_drill = await svc.drilldown(
                organization_id=fx.org_id,
                visible_operator_ids=[rep_a],
                selected_operator_id=None,
                metric="overdue_relationship_maintenance",
                **_period_args(),
            )
            rel_evidence = rel_drill.get("items", rel_drill.get("evidence", []))
            assert any(
                e.get("entity_id") == buyer_id and e.get("source_type") == "relationship_checkin"
                for e in rel_evidence
            )
        finally:
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_scheduled_occurrence_deadline_separation_and_sms_sla_metadata():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            admin_id = fx.operator_ids["admin"]
            now = datetime(2026, 12, 25, 21, 5, 0, tzinfo=UTC)  # Fri 16:05 EST
            settings = await SmsResponseService(conn).update_settings(
                fx.org_id,
                {
                    "overdue_monitoring_enabled": 1,
                    "timezone": "America/New_York",
                    "business_days": "1,2,3,4,5",
                    "business_start_minutes": 540,
                    "business_end_minutes": 1020,
                    "response_threshold_minutes": 120,
                },
                actor_operator_id=admin_id,
            )
            buyer_id = await fx.add_buyer("slaBuyer", phone="6155557601", owner=rep_a, status="Cold")
            conv = await fx.add_conversation("slaBuyer", contact_type="buyer", contact_id=buyer_id, phone="6155557601", assigned_operator_id=rep_a)
            await conn.execute("UPDATE sms_conversations SET created_at=$1 WHERE id=$2", _iso(now - timedelta(days=2)), conv)
            cycle_start = "2026-12-25T21:00:00+00:00"  # Friday 16:00 EST
            obligation_id = f"sla-msg-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin, cycle_started_at,
                    first_required_attention_at, last_activity_at, source_count, attempt_count,
                    created_at, updated_at
                ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','buyer',$4,$5,'inbound_message',$6,$6,$6,1,0,$6,$6)
                """,
                obligation_id, fx.org_id, f"phone-{obligation_id}", buyer_id, conv, cycle_start,
            )
            # Callback needs_callback: no scheduled occurrence, only immediate deadline.
            cb_id = f"sla-cb-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, origin, first_required_attention_at,
                    last_activity_at, source_count, attempt_count, created_at, updated_at,
                    assigned_operator_id, relationship_owner_id
                ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','buyer',$4,'missed_inbound_call',$5,$5,1,0,$5,$5,$6,$7)
                """,
                cb_id, fx.org_id, f"phone-{cb_id}", buyer_id, _iso(now), rep_a, rep_a,
            )
            # Check-in: due deadline only; no scheduled occurrence.
            agent_id = await fx.add_agent("slaAgent", phone="6155557602", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE agents SET relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                _iso(now - timedelta(days=30)), agent_id,
            )
            # Pending event: occurrence and deadline both scheduled event time.
            event_id = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time=_iso(now + timedelta(days=1)), purpose="appointment", assigned=rep_a,
                creator_username=f"rep-a-{fx.tag}",
            )

            entries = await collect_operator_commitments(
                conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, now=now,
            )
            sms_resp = next(e for e in entries if e["commitment_id"] == f"sms_response:{obligation_id}")
            expected_deadline = response_deadline_for(cycle_start, settings)
            assert sms_resp["scheduled_for"] is None
            assert sms_resp["deadline"] == expected_deadline
            assert sms_resp["timezone"] == "America/New_York"
            assert sms_resp["business_hours"] is True
            settings_meta = sms_resp["evidence"]["response_settings"]
            assert settings_meta["timezone"] == "America/New_York"
            assert settings_meta["business_days"] == "1,2,3,4,5"
            assert settings_meta["business_start_minutes"] == 540
            assert settings_meta["business_end_minutes"] == 1020
            assert settings_meta["response_threshold_minutes"] == 120
            assert sms_resp["metadata"]["response_deadline"] == expected_deadline
            # Deadline must fall inside business hours on a weekday (Wed 2026-12-30 10:00 EST).
            dl = datetime.fromisoformat(expected_deadline.replace("Z", "+00:00")).astimezone(
                timezone(timedelta(hours=-5))
            )
            assert dl.weekday() < 5 and 9 <= dl.hour < 17

            cb_item = next(e for e in entries if e["commitment_id"] == f"callback:{cb_id}")
            assert cb_item["scheduled_for"] is None
            assert cb_item["deadline"] is not None
            event_item = next(e for e in entries if e["commitment_id"] == f"event:{event_id}")
            assert event_item["scheduled_for"] == event_item["deadline"]

            agent_entries = await collect_operator_commitments(
                conn, entity="agent", organization_id=fx.org_id, operator_id=rep_a, now=now,
            )
            checkin = next(e for e in agent_entries if e["commitment_id"] == f"relationship_check_in:agent:{agent_id}")
            assert checkin["scheduled_for"] is None
            assert checkin["deadline"] is not None

            # Contact-level projection keeps the same separation/SLA metadata.
            context = {
                "organization_id": fx.org_id, "is_admin": True, "team_ids": [rep_a],
                "allowed_sms_kinds": ["agent", "buyer", "prospect", "unknown"],
                "sms_enabled": True, "username": "admin", "operator_id": admin_id,
            }
            contact_items = await collect_contact_commitments(
                conn, contact_type="buyer", contact_id=buyer_id, context=context, now=now,
            )
            contact_resp = next(c for c in contact_items if c["commitment_id"] == f"sms_response:{obligation_id}")
            assert contact_resp["scheduled_for"] is None
            assert contact_resp["due_at"] == expected_deadline
            assert contact_resp["evidence"]["response_settings"]["timezone"] == "America/New_York"
            contact_cb = next(c for c in contact_items if c["commitment_id"] == f"callback:{cb_id}")
            assert contact_cb["scheduled_for"] is None
        finally:
            try:
                await conn.execute("DELETE FROM sms_response_settings WHERE organization_id = $1", fx.org_id)
            except Exception:
                pass
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
