"""
backend/test_phase5b_corrections_db.py

Regression tests for the Phase 5B correction pass: parked-contact maintenance
consistency and unpark preservation, relationship-maintenance suppression
rules, canonical projection failure visibility, responsibility attribution and
organization-timezone Due Today/DST boundaries.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from commitments.service import (
    CommitmentService,
    collect_contact_commitments,
    collect_operator_commitments,
)
from test_phase2_communication_db import Fixture, _connect, _now
from test_phase5b_commitments_db import (
    _cleanup as _cleanup5b,
    _insert_event,
    _iso,
)
from work.service import WorkService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


async def _cleanup_settings(conn, fx: Fixture):
    try:
        await conn.execute(
            "DELETE FROM organization_analytics_settings WHERE organization_id = ANY($1::TEXT[])",
            [fx.org_id, fx.org2_id],
        )
    except Exception:
        pass


class _FailingFetch:
    """Proxy connection that raises for matching SQL to test error visibility."""

    def __init__(self, conn, sql_substring: str):
        self._conn = conn
        self._needle = sql_substring

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, sql, *args, **kwargs):
        if self._needle in sql:
            raise RuntimeError(f"simulated database failure for {self._needle}")
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql, *args, **kwargs):
        if self._needle in sql:
            raise RuntimeError(f"simulated database failure for {self._needle}")
        return await self._conn.fetchrow(sql, *args, **kwargs)


def test_parked_contacts_without_review_dates_and_unpark_preservation(monkeypatch):
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now = datetime.now(UTC)
            established = _iso(now - timedelta(days=30))
            buyer_id = await fx.add_buyer("parkNoDate", phone="6155557601", owner=rep_a, status="Active")
            agent_id = await fx.add_agent("parkNoDateAgent", phone="6155557602", owner=rep_a, status="Active")
            lead_id = await fx.add_lead("parkLead", phone="6155557603", owner=rep_a)
            for entity, entity_id in (("buyer", buyer_id), ("agent", agent_id), ("lead", lead_id)):
                if entity != "lead":
                    table = "buyers" if entity == "buyer" else "agents"
                    status_col = "relationship_status" if entity == "buyer" else "connection_status"
                    await conn.execute(
                        f"UPDATE {table} SET {status_col}='Active', relationship_established_at=$1, last_meaningful_interaction_at=NULL WHERE id=$2",
                        established, entity_id,
                    )
                await conn.execute(
                    """
                    INSERT INTO contact_work_state (
                        entity_type, entity_id, organization_id, parked_at, parked_note,
                        parked_follow_up_at, no_contact_attempt_count, last_completed_outcome,
                        created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,'Parked without review date',NULL,2,'no_answer',$4,$4)
                    """,
                    entity, entity_id, fx.org_id, _iso(now - timedelta(days=1)),
                )
            svc = CommitmentService(conn)
            # Parked buyer/agent without a review date must not generate an
            # ordinary relationship check-in on any contact/operator projection.
            for entity, entity_id in (("buyer", buyer_id), ("agent", agent_id)):
                contact_items = await collect_contact_commitments(
                    conn, contact_type=entity, contact_id=entity_id,
                    context={
                        "organization_id": fx.org_id, "is_admin": True, "team_ids": [rep_a],
                        "allowed_sms_kinds": ["agent", "buyer", "prospect", "unknown"],
                        "sms_enabled": True, "username": "admin", "operator_id": fx.operator_ids["admin"],
                    },
                )
                assert not any(c["commitment_type"] == "relationship_check_in" for c in contact_items), (
                    f"parked {entity} without review date generated a maintenance check-in"
                )
                assert not any(c["commitment_type"] == "parked_review" for c in contact_items)
                operator_items = await collect_operator_commitments(
                    conn, entity=entity, organization_id=fx.org_id, operator_id=rep_a,
                    include_beyond_horizon=True,
                )
                assert not any(c["type"] == "relationship_check_in" for c in operator_items)
                assert not any(c["type"] == "parked_review" for c in operator_items)

            # Seller-prospect parking: no check-in (not applicable) and no
            # review commitment without a date; with a date it surfaces read-only.
            lead_items = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert not any(c["type"] == "parked_review" for c in lead_items)
            review_due = _iso(now + timedelta(days=1))
            await conn.execute(
                "UPDATE contact_work_state SET parked_follow_up_at=$1 WHERE entity_type='lead' AND entity_id=$2",
                review_due, lead_id,
            )
            lead_items_dated = await collect_operator_commitments(
                conn, entity="lead", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            parked_lead = [c for c in lead_items_dated if c["type"] == "parked_review"]
            assert len(parked_lead) == 1 and parked_lead[0]["deadline"] == review_due

            # My Work parked queue still lists parked contacts; Follow-ups Due
            # must not surface a maintenance check-in for parked buyer.
            work = WorkService(conn)
            parked_q = await work.list_items(current_user=fx.user("rep-a"), domain="buyer", queue="parked")
            assert buyer_id in {i["id"] for i in parked_q["items"]}
            due_q = await work.list_items(current_user=fx.user("rep-a"), domain="buyer", queue="followups_due")
            assert buyer_id not in {i["id"] for i in due_q["items"]}
            # Dashboard summary must not count a check-in for parked contact.
            summary = await svc.summary(fx.user("rep-a"))
            assert summary["by_domain"]["buyer"]["due_today"] == 0
            assert summary["by_domain"]["buyer"]["overdue"] == 0
            # Ensure parked buyer is not counted by the canonical operator list.
            raw_a = await collect_operator_commitments(
                conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a,
                include_beyond_horizon=True,
            )
            assert not any(c["contact_id"] == buyer_id for c in raw_a)

            # Unpark preserves ownership, relationship state, meaningful contact
            # baseline, attempt count and historical outcome.
            owner_before = await conn.fetchrow(
                "SELECT assigned_representative_id, relationship_status, last_meaningful_interaction_at FROM buyers WHERE id=$1",
                buyer_id,
            )
            await work.unpark_contact(current_user=fx.user("rep-a"), domain="buyer", entity_id=buyer_id)
            owner_after = await conn.fetchrow(
                "SELECT assigned_representative_id, relationship_status, last_meaningful_interaction_at FROM buyers WHERE id=$1",
                buyer_id,
            )
            assert dict(owner_before) == dict(owner_after)
            ws = await conn.fetchrow(
                "SELECT parked_at, parked_follow_up_at, parked_note, no_contact_attempt_count, last_completed_outcome FROM contact_work_state WHERE entity_type='buyer' AND entity_id=$1",
                buyer_id,
            )
            assert ws["parked_at"] is None and ws["parked_follow_up_at"] is None and ws["parked_note"] is None
            assert ws["no_contact_attempt_count"] == 2
            assert ws["last_completed_outcome"] == "no_answer"
            parked_after = await work.list_items(current_user=fx.user("rep-a"), domain="buyer", queue="parked")
            assert buyer_id not in {i["id"] for i in parked_after["items"]}
        finally:
            await _cleanup_settings(conn, fx)
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_relationship_checkin_suppression_respects_responsibility_purpose_and_timing(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            now = datetime.now(UTC)
            established = _iso(now - timedelta(days=30))
            buyer_id = await fx.add_buyer("suppression", phone="6155557701", owner=rep_a, status="Active")
            await conn.execute(
                "UPDATE buyers SET relationship_established_at=$1, last_meaningful_interaction_at=NULL, next_check_in_at=NULL WHERE id=$2",
                established, buyer_id,
            )
            context = {
                "organization_id": fx.org_id, "is_admin": True, "team_ids": [rep_a],
                "allowed_sms_kinds": ["agent", "buyer", "prospect", "unknown"],
                "sms_enabled": True, "username": "admin", "operator_id": fx.operator_ids["admin"],
            }
            # 1. Future event assigned to ANOTHER representative is unrelated
            #    and must not suppress the owner's overdue check-in.
            other_ev = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time=_iso(now + timedelta(days=1)), purpose="follow_up", assigned=rep_b,
                creator_username=f"rep-b-{fx.tag}",
            )
            raw_a = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a), (
                "unrelated event assigned to another rep suppressed the owner's check-in"
            )
            contact_items = await collect_contact_commitments(conn, contact_type="buyer", contact_id=buyer_id, context=context)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in contact_items)
            # 2. A future event owned/responsible by the relationship owner within
            #    the maintenance interval legitimately suppresses the duplicate reminder.
            await conn.execute("UPDATE events SET assigned_operator_id=$1 WHERE id=$2", rep_a, other_ev)
            raw_a2 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert not any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a2)
            contact_items2 = await collect_contact_commitments(conn, contact_type="buyer", contact_id=buyer_id, context=context)
            assert not any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in contact_items2)
            # 3. A far-future event (beyond the Active 21-day window) must not
            #    hide overdue maintenance indefinitely.
            far_time = _iso(now + timedelta(days=45))
            await conn.execute("UPDATE events SET event_time=$1 WHERE id=$2", far_time, other_ev)
            raw_a3 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a3), (
                "far-future commitment suppressed overdue maintenance indefinitely"
            )
            contact_items3 = await collect_contact_commitments(conn, contact_type="buyer", contact_id=buyer_id, context=context)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in contact_items3)
            # 4. Completed/canceled/deleted/overdue do not suppress.
            await conn.execute("UPDATE events SET event_time=$1, status='Completed' WHERE id=$2", _iso(now + timedelta(days=1)), other_ev)
            raw_a4 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a4)
            await conn.execute("UPDATE events SET status='Pending', deleted_at=$1 WHERE id=$2", _iso(now), other_ev)
            raw_a5 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a5)
            await conn.execute("UPDATE events SET deleted_at=NULL, status='Pending', event_time=$1 WHERE id=$2", _iso(now - timedelta(hours=1)), other_ev)
            raw_a6 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            assert any(c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}" for c in raw_a6)
            # 5. Explicit deferral moves the deadline (even with unrelated future event).
            await conn.execute("UPDATE events SET event_time=$1, assigned_operator_id=$2 WHERE id=$3", _iso(now + timedelta(days=1)), rep_b, other_ev)
            deferred = _iso(now + timedelta(days=2))
            await conn.execute("UPDATE buyers SET next_check_in_at=$1 WHERE id=$2", deferred, buyer_id)
            raw_a7 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            deferred_item = next(c for c in raw_a7 if c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}")
            assert deferred_item["deadline"] == deferred
            assert deferred_item["evidence"]["explicit_override"] is True
            assert (await conn.fetchval("SELECT last_meaningful_interaction_at FROM buyers WHERE id=$1", buyer_id)) is None
            # 6. Meaningful interaction legitimately satisfies maintenance.
            await conn.execute(
                "UPDATE buyers SET next_check_in_at=NULL, last_meaningful_interaction_at=$1 WHERE id=$2",
                _iso(now), buyer_id,
            )
            raw_a8 = await collect_operator_commitments(conn, entity="buyer", organization_id=fx.org_id, operator_id=rep_a, include_beyond_horizon=True)
            satisfied = next(c for c in raw_a8 if c["commitment_id"] == f"relationship_check_in:buyer:{buyer_id}")
            assert datetime.fromisoformat(satisfied["deadline"]) > now + timedelta(days=19)
        finally:
            await _cleanup_settings(conn, fx)
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_commitment_projection_errors_are_not_silently_empty():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now = datetime.now(UTC)
            buyer_id = await fx.add_buyer("errvis", phone="6155557801", owner=rep_a, status="Cold")
            conv = await fx.add_conversation("errvis", contact_type="buyer", contact_id=buyer_id, phone="6155557801", assigned_operator_id=rep_a)
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin, cycle_started_at,
                    first_required_attention_at, last_activity_at, source_count,
                    attempt_count, created_at, updated_at
                ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','buyer',$4,$5,'inbound_message',$6,$6,$6,1,0,$6,$6)
                """,
                f"errvis-msg-{fx.tag}", fx.org_id, f"phone-{fx.tag}", buyer_id, conv, _iso(now),
            )
            failing_response = _FailingFetch(conn, "o.kind = 'message_response'")
            try:
                await collect_operator_commitments(
                    failing_response, entity="buyer", organization_id=fx.org_id, operator_id=rep_a,
                )
                raise AssertionError("SMS response query failure was silently converted to empty")
            except RuntimeError as exc:
                assert "simulated database failure" in str(exc)
            failing_sms_commit = _FailingFetch(conn, "FROM sms_conversation_commitments cm")
            try:
                await collect_operator_commitments(
                    failing_sms_commit, entity="buyer", organization_id=fx.org_id, operator_id=rep_a,
                )
                raise AssertionError("SMS commitment query failure was silently converted to empty")
            except RuntimeError as exc:
                assert "simulated database failure" in str(exc)
        finally:
            await _cleanup_settings(conn, fx)
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_organization_timezone_due_today_and_dst_boundaries(monkeypatch):
    import commitments.service as commitments_service

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now_fixed = datetime(2026, 3, 8, 4, 0, 0, tzinfo=UTC)  # Mar 7 23:00 EST
            monkeypatch.setattr(commitments_service, "_now", lambda: now_fixed)
            await conn.execute(
                "INSERT INTO organization_analytics_settings (organization_id, timezone, updated_at) VALUES ($1,'America/New_York',$2) ON CONFLICT (organization_id) DO UPDATE SET timezone='America/New_York', updated_at=$2",
                fx.org_id, _iso(now_fixed),
            )
            buyer_id = await fx.add_buyer("tzcommit", phone="6155557901", owner=rep_a, status="Cold")
            # Local due later today (23:45 EST) vs tomorrow local (00:30 EST next day).
            today_ev = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-03-08T04:45:00+00:00", purpose="follow_up", assigned=rep_a,
            )
            tomorrow_ev = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-03-08T05:30:00+00:00", purpose="follow_up", assigned=rep_a,
            )
            svc = CommitmentService(conn)
            summary = await svc.summary(fx.user("rep-a"))
            assert summary["timezone"] == "America/New_York"
            assert summary["due_today"] == 1, (
                f"expected only the local-day event; got due_today={summary['due_today']}"
            )
            listed = await svc.list_commitments(fx.user("rep-a"), domain="buyer", status_filter="due_today")
            listed_ids = {it["commitment_id"] for it in listed["items"]}
            assert f"event:{today_ev}" in listed_ids
            assert f"event:{tomorrow_ev}" not in listed_ids
            # Due-today item should be exactly the local-day event; due_today count
            # matches the list API for the same scope.
            assert len(listed_ids) == summary["due_today"]

            # DST fall-back day: local day is 25h long. Nov 1 23:45 EST belongs
            # to Nov 1 (UTC Nov 2 04:45Z), while Nov 2 00:30 EST is tomorrow.
            for eid in (today_ev, tomorrow_ev):
                await conn.execute("DELETE FROM events WHERE id=$1", eid)
            now_fall = datetime(2026, 11, 1, 4, 30, 0, tzinfo=UTC)  # Nov 1 00:30 EDT
            monkeypatch.setattr(commitments_service, "_now", lambda: now_fall)
            fall_today = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-11-02T04:45:00+00:00", purpose="follow_up", assigned=rep_a,
            )
            fall_tomorrow = await _insert_event(
                conn, fx, contact_type="buyer", contact_id=buyer_id,
                event_time="2026-11-02T05:30:00+00:00", purpose="follow_up", assigned=rep_a,
            )
            summary_fall = await svc.summary(fx.user("rep-a"))
            assert summary_fall["due_today"] == 1
            listed_fall = await svc.list_commitments(fx.user("rep-a"), domain="buyer", status_filter="due_today")
            fall_ids = {it["commitment_id"] for it in listed_fall["items"]}
            assert f"event:{fall_today}" in fall_ids
            assert f"event:{fall_tomorrow}" not in fall_ids
        finally:
            await _cleanup_settings(conn, fx)
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_contact_and_operator_responsibility_attribution_consistent():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            now = datetime.now(UTC)
            buyer_id = await fx.add_buyer("respname", phone="6155557951", owner=rep_a, status="Cold")
            # Unassigned callback falls back to relationship owner as responsible.
            cb_id = f"respname-cb-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, origin, first_required_attention_at,
                    last_activity_at, source_count, attempt_count, created_at, updated_at,
                    assigned_operator_id, relationship_owner_id
                ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','buyer',$4,'missed_inbound_call',$5,$5,1,0,$5,$5,NULL,$6)
                """,
                cb_id, fx.org_id, f"phone-{cb_id}", buyer_id, _iso(now), rep_a,
            )
            context = {
                "organization_id": fx.org_id, "is_admin": True, "team_ids": [rep_a],
                "allowed_sms_kinds": ["agent", "buyer", "prospect", "unknown"],
                "sms_enabled": True, "username": "admin", "operator_id": fx.operator_ids["admin"],
            }
            contact_items = await collect_contact_commitments(
                conn, contact_type="buyer", contact_id=buyer_id, context=context,
            )
            cb_item = next(c for c in contact_items if c["commitment_id"] == f"callback:{cb_id}")
            assert cb_item["assigned_operator"]["operator_id"] == rep_a
            assert cb_item["assigned_operator"]["name"] != "Unassigned"
            # API list exposes assigned/assigning operator names alongside ids.
            svc = CommitmentService(conn)
            listed = await svc.list_commitments(fx.user("rep-a"), domain="buyer")
            api_item = next(i for i in listed["items"] if i["commitment_id"] == f"callback:{cb_id}")
            assert api_item["assigned_operator_id"] == rep_a
            assert api_item.get("assigned_operator_name") not in (None, "Unassigned")
        finally:
            await _cleanup_settings(conn, fx)
            await _cleanup5b(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
