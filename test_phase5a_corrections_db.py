"""
backend/test_phase5a_corrections_db.py

Regression tests for the Phase 5A correction pass. Each test covers a
confirmed timeline defect: deal filtering/bounded pagination/N+1-scale
coverage, cross-source pagination completeness, SMS identity/merge safety,
bulk authorization/redaction, note/obligation visibility, and organization
timezone date-boundary interpretation.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_phase2_communication_db import Fixture, _connect
from test_phase5a_timeline_db import _cleanup_phase5, _insert_call, _iso
from timeline.service import ContactTimelineService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


def _iso_dt(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()


async def _cleanup_corrections(conn, fx: Fixture, prefixes: list[str]):
    try:
        await conn.execute(
            "DELETE FROM organization_analytics_settings WHERE organization_id = ANY($1::TEXT[])",
            [fx.org_id, fx.org2_id],
        )
    except Exception:
        pass
    for table, cols in (
        ("relationship_status_history", "id LIKE $1 OR entity_id LIKE $1"),
        ("buyer_qualification_history", "id LIKE $1 OR buyer_id LIKE $1"),
        ("relationship_ownership_history", "id LIKE $1 OR entity_id LIKE $1"),
        ("contact_acquisition_events", "id LIKE $1 OR entity_id LIKE $1"),
        ("lead_stage_history", "id LIKE $1 OR lead_id LIKE $1"),
    ):
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {cols}", f"{fx.tag}%")
        except Exception:
            pass
    for prefix in prefixes:
        for table, col in (
            ("deal_events", "id"),
            ("deal_buyer_engagements", "id"),
            ("deals", "id"),
            ("documents", "id"),
            ("document_events", "id"),
            ("leads", "id"),
            ("operators", "id"),
        ):
            try:
                await conn.execute(f"DELETE FROM {table} WHERE {col} LIKE $1", f"{prefix}%")
            except Exception:
                pass


async def _make_operator(conn, fx: Fixture, suffix: str, *, prospect: int, agent: int, buyer: int):
    op_id = f"{fx.tag}-op-{suffix}"
    username = f"{suffix}-{fx.tag}"
    await conn.execute(
        """
        INSERT INTO operators (
            id, username, password_hash, created_at, first_name, last_name,
            role, organization_id, is_active, prospect_dialer_access,
            agent_dialer_access, buyer_dialer_access, receives_inbound_calls
        ) VALUES ($1,$2,'x',$3,$4,'Tester','employee',$5,1,$6,$7,$8,0)
        """,
        op_id, username, _iso_dt(datetime.now(UTC)), suffix.title(), fx.org_id,
        prospect, agent, buyer,
    )
    return {
        "sub": username,
        "username": username,
        "operator_id": op_id,
        "role": "employee",
        "organization_id": fx.org_id,
        "prospect_dialer_access": bool(prospect),
        "agent_dialer_access": bool(agent),
        "buyer_dialer_access": bool(buyer),
        "receives_inbound_calls": False,
    }


async def _make_lead(conn, fx: Fixture, lead_id: str, *, owner: str, address: str, agent_id: str | None = None):
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, buyer_intent, do_not_contact,
            assigned_representative_id, city, state, agent_id
        ) VALUES ($1,'https://phase5-correction.example/lead',$2,'Correction Seller','6155557000',
                  'Prospect',$3,$3,$4,0,0,$5,'Nashville','TN',$6)
        """,
        lead_id, address, _iso_dt(datetime.now(UTC) - timedelta(days=90)),
        fx.org_id, owner, agent_id,
    )


async def _paginate_all(svc, ctype, cid, user, *, category=None, date_from=None, date_to=None, limit=5):
    seen: list[dict] = []
    cursor = None
    pages = 0
    while True:
        res = await svc.get_timeline(
            ctype, cid, user, category=category, date_from=date_from, date_to=date_to,
            limit=limit, cursor=cursor,
        )
        seen.extend(res["items"])
        pages += 1
        if not res["has_more"]:
            break
        assert res["next_cursor"]
        cursor = res["next_cursor"]
        assert pages < 200
    return seen, pages


def test_deal_timeline_category_date_cursor_and_over_100_deals(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-dealscale"
        try:
            admin = fx.user("admin")
            buyer_id = await fx.add_buyer("dealScale", owner=fx.operator_ids["rep-a"])
            lead_ids: list[str] = []
            deal_ids: list[str] = []
            event_ids: list[str] = []
            now = datetime.now(UTC)
            for i in range(105):
                lead_id = f"{prefix}-lead-{i:03d}"
                deal_id = f"{prefix}-deal-{i:03d}"
                event_id = f"{prefix}-dev-{i:03d}"
                lead_ids.append(lead_id)
                deal_ids.append(deal_id)
                event_ids.append(event_id)
                await _make_lead(conn, fx, lead_id, owner=fx.operator_ids["rep-a"], address=f"{i} Deal Scale Way")
                await conn.execute(
                    """
                    INSERT INTO deals (
                        id, organization_id, lead_id, stage, created_by_operator_id,
                        updated_by_operator_id, acquisition_purchase_price_cents,
                        buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at
                    ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,10000000,12500000,$5,$6,$6)
                    """,
                    deal_id, fx.org_id, lead_id, fx.operator_ids["rep-a"], buyer_id,
                    _iso_dt(now - timedelta(days=80 - (i % 50))),
                )
                # First 10 share an identical timestamp to exercise tie-breaking.
                if i < 10:
                    occurred = "2026-12-15T15:00:00+00:00"
                else:
                    day = 1 + (i % 20)
                    occurred = f"2026-12-{day:02d}T15:00:00+00:00"
                await conn.execute(
                    """
                    INSERT INTO deal_events (
                        id, organization_id, deal_id, lead_id, event_type,
                        from_stage, to_stage, actor_operator_id, performed_by_operator_id,
                        occurred_at, notes, correction_reason, metadata_json, created_at
                    ) VALUES ($1,$2,$3,$4,'stage_changed','buyer_interest','assignment_pending',$5,$5,$6,NULL,NULL,'{}',$6)
                    """,
                    event_id, fx.org_id, deal_id, lead_id, fx.operator_ids["rep-a"], occurred,
                )
            svc = ContactTimelineService(conn)
            # 1. Category not selected -> no deal retrieval/events at all.
            notes = await svc.get_timeline("buyer", buyer_id, admin, category="notes", limit=50)
            assert not any(it["category"] == "deal" for it in notes["items"])
            # 2. Exhaustive pagination must include all 105 deal events once,
            #    despite >100 associated deals and identical timestamps.
            all_items, pages = await _paginate_all(
                svc, "buyer", buyer_id, admin, category="deal", limit=7
            )
            assert pages >= 15
            ids = [it["event_id"] for it in all_items]
            assert len(ids) == 105, f"expected 105 deal events, got {len(ids)}"
            assert len(set(ids)) == 105
            assert set(ids) == {f"deal_event:{eid}" for eid in event_ids}
            timestamps = [it["occurred_at"] for it in all_items]
            assert timestamps == sorted(timestamps, reverse=True)
            # Cursor pages must not repeat previously returned events.
            page1 = await svc.get_timeline("buyer", buyer_id, admin, category="deal", limit=5)
            page2 = await svc.get_timeline(
                "buyer", buyer_id, admin, category="deal", limit=5, cursor=page1["next_cursor"]
            )
            assert {it["event_id"] for it in page1["items"]}.isdisjoint(
                {it["event_id"] for it in page2["items"]}
            )
            # 3. Date range filtering is applied to deal events consistently.
            ranged = await svc.get_timeline(
                "buyer", buyer_id, admin, category="deal",
                date_from="2026-12-15", date_to="2026-12-15", limit=100,
            )
            range_ids = [it["event_id"] for it in ranged["items"]]
            expected_range = {
                f"deal_event:{prefix}-dev-{i:03d}"
                for i in list(range(10)) + [14, 34, 54, 74, 94]
            }
            assert set(range_ids) == expected_range
            assert ranged["has_more"] is False
        finally:
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_sms_identity_without_messages_and_merge_safety(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-smscorr"
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            # Identity audit with NO ordinary messages in range.
            agent_a = await fx.add_agent("idHistory", phone="6155557101", owner=rep_a)
            agent_b = await fx.add_agent("idHistoryB", phone="6155557101", owner=rep_a)
            conv_hist = await fx.add_conversation("histOnly", contact_type="agent", contact_id=agent_b, phone="6155557101")
            await conn.execute(
                "UPDATE sms_conversations SET created_at=$1 WHERE id=$2",
                _iso_dt(datetime.now(UTC) - timedelta(days=10)), conv_hist,
            )
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, created_at
                ) VALUES ($1,$2,$3,'associated','agent',$4,'agent',$5,$6,'prospective_reassociation',$7)
                """,
                f"{prefix}-hist", fx.org_id, conv_hist, agent_a, agent_b, rep_a,
                _iso_dt(datetime.now(UTC) - timedelta(days=5)),
            )
            svc = ContactTimelineService(conn)
            res = await svc.get_timeline("agent", agent_b, fx.user("rep-a"), category="sms", limit=5)
            assert any(it["event_type"] == "sms_conversation_associated" for it in res["items"]), (
                "identity audit must appear even when no ordinary SMS messages match"
            )

            # Unsafe merge: previous known contact A's historical message moved
            # into B's target conversation by a confirmed merge. Conservative
            # fallback must not expose A's history to B.
            buyer_b = await fx.add_buyer("mergeB", phone="6155557102", owner=rep_a)
            buyer_a = await fx.add_buyer("mergeA", phone="6155557103", owner=rep_a)
            target = await fx.add_conversation("mergeTarget", contact_type="buyer", contact_id=buyer_b, phone="6155557102")
            source = await fx.add_conversation("mergeSource", contact_type="buyer", contact_id=buyer_a, phone="6155557103")
            old = _iso_dt(datetime.now(UTC) - timedelta(days=20))
            recent = _iso_dt(datetime.now(UTC) - timedelta(days=1))
            await conn.execute("UPDATE sms_conversations SET created_at=$1 WHERE id=ANY($2::TEXT[])", old, [target, source])
            m_a = f"{prefix}-msg-a-history"
            m_b = f"{prefix}-msg-b-own"
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch) VALUES ($1,$2,'inbound','A historical message','delivered',$3,$4,0)",
                m_a, target, old, fx.org_id,
            )
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch) VALUES ($1,$2,'inbound','B recent message','delivered',$3,$4,0)",
                m_b, target, recent, fx.org_id,
            )
            await conn.execute(
                "UPDATE sms_conversations SET deleted_at=$1 WHERE id=$2", recent, source,
            )
            merge_time = _iso_dt(datetime.now(UTC) - timedelta(days=2))
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, metadata, created_at
                ) VALUES ($1,$2,$3,'merged_conversation','buyer',$4,'buyer',$4,$5,'confirmed_merge',$6,$7)
                """,
                f"{prefix}-merge-target", fx.org_id, target, buyer_b, rep_a,
                f'{{"merged_conversation_id":"{source}"}}', merge_time,
            )
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, metadata, created_at
                ) VALUES ($1,$2,$3,'merged_into_conversation','buyer',$4,'buyer',$5,$6,'confirmed_merge',$7,$8)
                """,
                f"{prefix}-merge-source", fx.org_id, source, buyer_a, buyer_b, rep_a,
                f'{{"target_conversation_id":"{target}"}}', merge_time,
            )
            res_b = await svc.get_timeline("buyer", buyer_b, fx.user("rep-a"), category="sms", limit=50)
            ids_b = {it["event_id"] for it in res_b["items"]}
            assert f"sms_message:{m_a}" not in ids_b, (
                "previous known contact's historical message leaked through confirmed merge"
            )
            assert sum(1 for it in res_b["items"] if it["event_type"] == "sms_conversation_merged") == 1
            # Safe correction from an unknown source remains visible.
            buyer_c = await fx.add_buyer("mergeC", phone="6155557104", owner=rep_a)
            target2 = await fx.add_conversation("mergeTarget2", contact_type="buyer", contact_id=buyer_c, phone="6155557104")
            source2 = await fx.add_conversation("mergeSource2", contact_type="unknown", contact_id=None, phone="6155557104")
            await conn.execute("UPDATE sms_conversations SET created_at=$1 WHERE id=ANY($2::TEXT[])", old, [target2, source2])
            unknown_msg = f"{prefix}-msg-unknown"
            await conn.execute(
                "INSERT INTO sms_messages (id, conversation_id, direction, body, status, created_at, organization_id, is_batch) VALUES ($1,$2,'inbound','Unknown historical message','delivered',$3,$4,0)",
                unknown_msg, target2, old, fx.org_id,
            )
            await conn.execute("UPDATE sms_conversations SET deleted_at=$1 WHERE id=$2", recent, source2)
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, metadata, created_at
                ) VALUES ($1,$2,$3,'merged_conversation','buyer',$4,'buyer',$4,$5,'confirmed_merge',$6,$7)
                """,
                f"{prefix}-merge-target2", fx.org_id, target2, buyer_c, rep_a,
                f'{{"merged_conversation_id":"{source2}"}}', merge_time,
            )
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, metadata, created_at
                ) VALUES ($1,$2,$3,'merged_into_conversation','unknown',NULL,'buyer',$4,$5,'confirmed_merge',$6,$7)
                """,
                f"{prefix}-merge-source2", fx.org_id, source2, buyer_c, rep_a,
                f'{{"target_conversation_id":"{target2}"}}', merge_time,
            )
            res_c = await svc.get_timeline("buyer", buyer_c, fx.user("rep-a"), category="sms", limit=50)
            assert f"sms_message:{unknown_msg}" in {it["event_id"] for it in res_c["items"]}
        finally:
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_cross_source_pagination_completeness_and_bulk_authorization(monkeypatch):
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-srccorr"
        try:
            admin = fx.user("admin")
            rep_a_user = fx.user("rep-a")
            buyer_id = await fx.add_buyer("bulkbuyer", phone="6155557201", owner=fx.operator_ids["rep-a"])
            # Bulk SMS recipients (3), buyer blasts (3), campaign emails (3), mixed times.
            for i in range(3):
                batch_id = f"{prefix}-batch-{i}"
                await conn.execute(
                    "INSERT INTO sms_batches (id, organization_id, created_by_operator_id, template_key, body_preview, status, created_at, updated_at) VALUES ($1,$2,$3,'template','Bulk preview','completed',$4,$4)",
                    batch_id, fx.org_id, fx.operator_ids["rep-a"], f"2026-12-{10+i:02d}T10:00:00+00:00",
                )
                await conn.execute(
                    "INSERT INTO sms_batch_recipients (id, batch_id, organization_id, entity_kind, entity_id, phone, status, created_at, updated_at) VALUES ($1,$2,$3,'buyer',$4,'6155557201','sent',$5,$5)",
                    f"{prefix}-brec-{i}", batch_id, fx.org_id, buyer_id,
                    f"2026-12-{10+i:02d}T10:00:00+00:00",
                )
            lead_id = f"{prefix}-blastlead"
            await _make_lead(conn, fx, lead_id, owner=fx.operator_ids["rep-a"], address="101 Bulk Blast Ave")
            for i in range(3):
                blast_id = f"{prefix}-blast-{i}"
                await conn.execute(
                    "INSERT INTO blast_queue (id, organization_id, lead_id, subject, html_body, status, created_at, completed_at, approved_by, approved_at, recipient_count, sent_count, failed_count, suppressed_count) VALUES ($1,$2,$3,'Blast subject','<p>Body</p>','completed',$4,$4,$5,$4,1,1,0,0)",
                    blast_id, fx.org_id, lead_id, f"2026-12-{11+i:02d}T10:00:00+00:00",
                    fx.operator_ids["rep-a"],
                )
                await conn.execute(
                    "INSERT INTO blast_recipients (id, blast_id, buyer_id, email, status, sent_at) VALUES ($1,$2,$3,'bulk@example.test','sent',$4)",
                    f"{prefix}-blastrec-{i}", blast_id, buyer_id,
                    f"2026-12-{11+i:02d}T10:00:00+00:00",
                )
            for i in range(3):
                entry_id = f"{prefix}-entry-{i}"
                await conn.execute(
                    "INSERT INTO marketing_entries (id, organization_id, kind, title, lead_id, created_by, status, created_at, updated_at) VALUES ($1,$2,'buyer_broadcast','Campaign title',$3,$4,'active',$5,$5)",
                    entry_id, fx.org_id, lead_id, f"rep-{fx.tag}",
                    f"2026-12-{12+i:02d}T10:00:00+00:00",
                )
                await conn.execute(
                    "INSERT INTO marketing_sends (id, entry_id, organization_id, audience, buyer_id, status, created_at, sent_at, is_test, recipient_email) VALUES ($1,$2,$3,'buyer',$4,'sent',$5,$5,0,'bulk@example.test')",
                    f"{prefix}-send-{i}", entry_id, fx.org_id, buyer_id,
                    f"2026-12-{12+i:02d}T10:00:00+00:00",
                )
            svc = ContactTimelineService(conn)
            # Admin sees all 9 bulk events across pages, ordered, once each.
            all_bulk, _ = await _paginate_all(svc, "buyer", buyer_id, admin, category="bulk", limit=2)
            bulk_ids = [it["event_id"] for it in all_bulk]
            assert len(bulk_ids) == 9
            assert len(set(bulk_ids)) == 9
            timestamps = [it["occurred_at"] for it in all_bulk]
            assert timestamps == sorted(timestamps, reverse=True)
            # Representative (non-admin) must not see admin-only blast/marketing
            # history; bulk SMS visibility requires SMS domain permission.
            rep_bulk, _ = await _paginate_all(svc, "buyer", buyer_id, rep_a_user, category="bulk", limit=10)
            rep_types = {it["event_type"] for it in rep_bulk}
            assert rep_types <= {"bulk_sms"}
            # Training-context accounts have SMS disabled -> no bulk SMS previews.
            training_user = {**fx.user("agentonly"), "is_training_context": True}
            training_user["buyer_dialer_access"] = True
            train_bulk = await svc.get_timeline("buyer", buyer_id, training_user, category="bulk", limit=50)
            assert train_bulk["items"] == []

            # Relationship status + qualification history interleaved (limit 1 -> exhaustive).
            for i in range(3):
                await conn.execute(
                    """
                    INSERT INTO relationship_status_history (
                        id, organization_id, entity_type, entity_id, previous_status,
                        new_status, changed_by_operator_id, reason, created_at
                    ) VALUES ($1,$2,'buyer',$3,'Cold','Nurture',$4,'Reason',$5)
                    """,
                    f"{prefix}-relstatus-{i}", fx.org_id, buyer_id, fx.operator_ids["rep-a"],
                    f"2026-12-{1+i:02d}T12:00:00+00:00",
                )
                await conn.execute(
                    """
                    INSERT INTO buyer_qualification_history (
                        id, organization_id, buyer_id, action, summary, actor_operator_id, created_at
                    ) VALUES ($1,$2,$3,'qualification_updated','Updated',$4,$5)
                    """,
                    f"{prefix}-qual-{i}", fx.org_id, buyer_id, fx.operator_ids["rep-a"],
                    f"2026-12-{1+i:02d}T12:30:00+00:00",
                )
            rel_items, _ = await _paginate_all(svc, "buyer", buyer_id, admin, category="relationship", limit=1)
            rel_ids = {it["event_id"] for it in rel_items}
            for i in range(3):
                assert f"relationship_status:{prefix}-relstatus-{i}" in rel_ids
                assert f"buyer_qualification:{prefix}-qual-{i}" in rel_ids

            # Ownership + acquisition history completeness with limit 1.
            for i in range(3):
                await conn.execute(
                    """
                    INSERT INTO relationship_ownership_history (
                        id, organization_id, entity_type, entity_id, action,
                        previous_owner_operator_id, new_owner_operator_id, changed_by_operator_id,
                        trigger_source, reason, created_at
                    ) VALUES ($1,$2,'buyer',$3,'reassigned',$4,$4,$4,'manual','Reason',$5)
                    """,
                    f"{prefix}-own-{i}", fx.org_id, buyer_id, fx.operator_ids["rep-a"],
                    f"2026-12-{2+i:02d}T09:00:00+00:00",
                )
                await conn.execute(
                    """
                    INSERT INTO contact_acquisition_events (
                        id, organization_id, entity_type, entity_id, acquisition_method,
                        acquisition_source, acquired_by_operator_id, acquired_at, created_at
                    ) VALUES ($1,$2,'buyer',$3,'import','source',$4,$5,$5)
                    """,
                    f"{prefix}-acq-{i}", fx.org_id, buyer_id, fx.operator_ids["rep-a"],
                    f"2026-12-{2+i:02d}T09:30:00+00:00",
                )
            own_items, _ = await _paginate_all(svc, "buyer", buyer_id, admin, category="relationship", limit=1)
            own_ids = {it["event_id"] for it in own_items}
            for i in range(3):
                assert f"ownership:{prefix}-own-{i}" in own_ids
                assert f"acquisition:{prefix}-acq-{i}" in own_ids
        finally:
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_notes_obligations_deal_redaction_and_timezone(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-seccorr"
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            admin = fx.user("admin")
            # Prospect-only operator: deal readable as owner, but no disposition
            # financials / buyer-details permissions.
            prospect_only = await _make_operator(conn, fx, "prospectonly", prospect=1, agent=0, buyer=0)
            lead_id = await fx.add_lead("sec", phone="6155557301", owner=rep_a)
            # Deal with correction reason/notes/buyer id containing sensitive info.
            buyer_id = await fx.add_buyer("secbuyer", phone="6155557302", owner=rep_a)
            deal_id = f"{prefix}-deal"
            event_id = f"{prefix}-dev"
            await conn.execute(
                """
                INSERT INTO deals (
                    id, organization_id, lead_id, stage, created_by_operator_id,
                    updated_by_operator_id, acquisition_purchase_price_cents,
                    buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at
                ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,100000,150000,$5,$6,$6)
                """,
                deal_id, fx.org_id, lead_id, rep_a, buyer_id, _iso_dt(datetime.now(UTC) - timedelta(days=4)),
            )
            await conn.execute(
                """
                INSERT INTO deal_events (
                    id, organization_id, deal_id, lead_id, event_type,
                    actor_operator_id, performed_by_operator_id, occurred_at,
                    notes, correction_reason, metadata_json, created_at, buyer_id
                ) VALUES ($1,$2,$3,$4,'correction',$5,$5,$6,'Secret acquisition note','Secret price correction reason','{}',$6,$7)
                """,
                event_id, fx.org_id, deal_id, lead_id, rep_a,
                _iso_dt(datetime.now(UTC) - timedelta(days=3)), buyer_id,
            )
            # Make prospect-only the lead owner so deal can_read is granted.
            await conn.execute("UPDATE leads SET assigned_representative_id=$1 WHERE id=$2", prospect_only["operator_id"], lead_id)
            await conn.execute(
                "UPDATE leads SET offer_submitted_at=$1, verbal_offer_given_at=$1 WHERE id=$2",
                _iso_dt(datetime.now(UTC) - timedelta(days=5)), lead_id,
            )
            svc = ContactTimelineService(conn)
            res = await svc.get_timeline("lead", lead_id, prospect_only, category="deal", limit=20)
            assert all(it["category"] == "deal" for it in res["items"]), (
                "category=deal must not return property milestone events"
            )
            event_items = [it for it in res["items"] if it["event_id"] == f"deal_event:{event_id}"]
            assert len(event_items) == 1
            payload = __import__("json").dumps(event_items[0])
            assert "Secret acquisition note" not in payload
            assert "Secret price correction reason" not in payload
            assert buyer_id not in payload
            assert "correction_reason" not in event_items[0].get("metadata", {})

            # Callback note must obey callback source visibility.
            cb_id = f"{prefix}-cb"
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, origin, first_required_attention_at,
                    last_activity_at, source_count, attempt_count, created_at, updated_at,
                    assigned_operator_id, relationship_owner_id
                ) VALUES ($1,$2,'callback','call','needs_callback',$3,'','lead',$4,'missed_inbound_call',$5,$5,1,0,$5,$5,$6,$7)
                """,
                cb_id, fx.org_id, f"phone-{cb_id}", lead_id,
                _iso_dt(datetime.now(UTC)), rep_a, rep_a,
            )
            await conn.execute(
                "INSERT INTO communication_notes (id, organization_id, contact_type, contact_id, obligation_id, author_operator_id, body, created_at) VALUES ($1,$2,'lead',$3,$4,$5,'Secret callback note',$6)",
                f"{prefix}-cbnote", fx.org_id, lead_id, cb_id, rep_a, _iso_dt(datetime.now(UTC)),
            )
            res_b = await svc.get_timeline("lead", lead_id, fx.user("rep-b"), category="notes", limit=20)
            assert f"note:{prefix}-cbnote" not in {it["event_id"] for it in res_b["items"]}
            res_a = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), category="notes", limit=20)
            assert f"note:{prefix}-cbnote" in {it["event_id"] for it in res_a["items"]}

            # Organization timezone date boundaries (DST spring forward/fall back).
            await conn.execute(
                "INSERT INTO organization_analytics_settings (organization_id, timezone, updated_at) VALUES ($1,'America/New_York',$2) ON CONFLICT (organization_id) DO UPDATE SET timezone='America/New_York', updated_at=$2",
                fx.org_id, _iso_dt(datetime.now(UTC)),
            )
            lead_tz = await fx.add_lead("tz", phone="6155557303", owner=rep_a)
            early = "2026-03-08T04:30:00+00:00"  # Mar 7 23:30 EST
            after_local_midnight = "2026-03-08T05:30:00+00:00"  # Mar 8 00:30 EST
            fall_event = "2026-11-02T04:30:00+00:00"  # Nov 1 23:30 EST
            await _insert_call(conn, fx, lead_id=lead_tz, created_at=early, operator_id=rep_a, business_outcome="no_answer", outcome_recorded_at=early, outcome_recorded_by=rep_a)
            await _insert_call(conn, fx, lead_id=lead_tz, created_at=after_local_midnight, operator_id=rep_a, business_outcome="no_answer", outcome_recorded_at=after_local_midnight, outcome_recorded_by=rep_a)
            await _insert_call(conn, fx, lead_id=lead_tz, created_at=fall_event, operator_id=rep_a, business_outcome="no_answer", outcome_recorded_at=fall_event, outcome_recorded_by=rep_a)
            march = await svc.get_timeline(
                "lead", lead_tz, fx.user("rep-a"), category="calls",
                date_from="2026-03-08", date_to="2026-03-08", limit=20,
            )
            march_times = [it["occurred_at"] for it in march["items"]]
            assert "2026-03-08T04:30:00+00:00" not in march_times
            assert "2026-03-08T05:30:00+00:00" in march_times
            november = await svc.get_timeline(
                "lead", lead_tz, fx.user("rep-a"), category="calls",
                date_from="2026-11-01", date_to="2026-11-01", limit=20,
            )
            assert "2026-11-02T04:30:00+00:00" in [it["occurred_at"] for it in november["items"]]
        finally:
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
