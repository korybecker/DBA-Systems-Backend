"""
backend/test_phase5a_integrity_pass_db.py

Final Phase 5A integrity-pass regressions:
- restricted deal email-reply events excluded before SQL pagination capacity
- duplicate SMS merge-audit rows excluded before pagination capacity
- service-operation SMS provenance (known->unknown->merge, nested/sequential
  merges, safe previous-contact history, detail-link authorization)
- deterministic keyset ordering with mixed valid timestamp offsets/formats
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import asyncpg

from sms.response import SmsResponseService
from test_phase2_communication_db import Fixture, _connect, _dsn
from test_phase5a_corrections_db import (
    _cleanup_corrections,
    _iso_dt,
    _make_lead,
    _make_operator,
    _paginate_all,
)
from test_phase5a_timeline_db import _cleanup_phase5, _insert_call
from timeline.service import ContactTimelineService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


async def _cleanup_integrity(conn, fx: Fixture, prefix: str):
    for table, cols in (
        ("communication_notes", "id LIKE $1 OR conversation_id LIKE $1"),
        ("contact_meaningful_interactions", "id LIKE $1 OR entity_id LIKE $1"),
        ("sms_conversation_identity_history", "id LIKE $1 OR conversation_id LIKE $1"),
        ("sms_conversation_commitments", "id LIKE $1 OR conversation_id LIKE $1"),
        ("sms_messages", "id LIKE $1 OR conversation_id LIKE $1"),
        ("sms_conversations", "id LIKE $1 OR entity_id LIKE $1"),
    ):
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {cols}", f"{prefix}%")
        except Exception:
            pass


async def _add_conv(conn, fx: Fixture, cid: str, photo_prefix: str, kind: str,
                    entity_id: str | None, phone: str, created_at: str) -> str:
    await conn.execute(
        """
        INSERT INTO sms_conversations (
            id, organization_id, entity_kind, entity_id, contact_phone, contact_name,
            status, last_message_at, created_at, assigned_operator_id
        ) VALUES ($1,$2,$3,$4,$5,$6,'open',$7,$7,$8)
        """,
        cid, fx.org_id, kind, entity_id, phone, f"Correction {cid}", created_at, fx.operator_ids["rep-a"],
    )
    return cid


async def _add_msg(conn, fx: Fixture, mid: str, conv_id: str, body: str, created_at: str, sender: str | None = None):
    await conn.execute(
        """
        INSERT INTO sms_messages (
            id, conversation_id, direction, body, status, created_at,
            organization_id, is_batch, sender_operator_id
        ) VALUES ($1,$2,$3,$4,'delivered',$5,$6,0,$7)
        """,
        mid, conv_id, "outbound" if sender else "inbound", body, created_at, fx.org_id, sender,
    )


async def _add_note(conn, fx: Fixture, nid: str, conv_id: str, contact_type: str, contact_id: str,
                    body: str, created_at: str, author: str):
    await conn.execute(
        """
        INSERT INTO communication_notes (
            id, organization_id, contact_type, contact_id, conversation_id,
            author_operator_id, body, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        """,
        nid, fx.org_id, contact_type, contact_id, conv_id, author, body, created_at,
    )


def test_restricted_deal_email_replies_and_duplicate_identity_rows_do_not_starve_pages(monkeypatch):
    monkeypatch.setenv("PHASE4_ENABLED", "true")

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-capacity"
        try:
            now = datetime.now(UTC)
            # Prospect-only viewer can read the deal as lead owner but cannot
            # see buyer-detail email reply events.
            prospect_only = await _make_operator(conn, fx, "prospectonly2", prospect=1, agent=0, buyer=0)
            lead_id = f"{prefix}-lead"
            await _make_lead(conn, fx, lead_id, owner=prospect_only["operator_id"], address="50 Capacity Ln")
            buyer_id = await fx.add_buyer("capacityBuyer", phone="6155557111", owner=fx.operator_ids["rep-a"])
            deal_id = f"{prefix}-deal"
            await conn.execute(
                """
                INSERT INTO deals (
                    id, organization_id, lead_id, stage, created_by_operator_id,
                    updated_by_operator_id, acquisition_purchase_price_cents,
                    buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at
                ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,10000000,12500000,$5,$6,$6)
                """,
                deal_id, fx.org_id, lead_id, prospect_only["operator_id"], buyer_id,
                _iso_dt(now - timedelta(days=10)),
            )
            for i in range(5):
                await conn.execute(
                    """
                    INSERT INTO deal_events (
                        id, organization_id, deal_id, lead_id, event_type,
                        actor_operator_id, performed_by_operator_id, occurred_at,
                        metadata_json, created_at
                    ) VALUES ($1,$2,$3,$4,'email_reply_recorded',$5,$5,$6,'{"subject":"Restricted reply"}',$6)
                    """,
                    f"{prefix}-reply-{i}", fx.org_id, deal_id, lead_id,
                    fx.operator_ids["rep-a"], _iso_dt(now - timedelta(days=2) + timedelta(minutes=i)),
                )
            authorized_ids = []
            for i in range(3):
                eid = f"{prefix}-stage-{i}"
                authorized_ids.append(eid)
                await conn.execute(
                    """
                    INSERT INTO deal_events (
                        id, organization_id, deal_id, lead_id, event_type,
                        from_stage, to_stage, actor_operator_id, performed_by_operator_id,
                        occurred_at, metadata_json, created_at
                    ) VALUES ($1,$2,$3,$4,'stage_changed','buyer_interest','assignment_pending',$5,$5,$6,'{}',$6)
                    """,
                    eid, fx.org_id, deal_id, lead_id, prospect_only["operator_id"],
                    _iso_dt(now - timedelta(days=5) + timedelta(minutes=i)),
                )
            svc = ContactTimelineService(conn)
            first = await svc.get_timeline("lead", lead_id, prospect_only, category="deal", limit=2)
            assert len(first["items"]) == 2, "restricted replies consumed the retrieval window"
            all_items, pages = await _paginate_all(
                svc, "lead", lead_id, prospect_only, category="deal", limit=2
            )
            ids = [it["event_id"] for it in all_items]
            assert pages == 2
            assert set(ids) == {f"deal_event:{eid}" for eid in authorized_ids}
            assert len(ids) == len(set(ids)) == 3
            assert all("email_reply" not in it["event_type"] for it in all_items)
            assert "Restricted reply" not in json.dumps(all_items)

            # Duplicate merged_into_conversation audit rows newer than a valid
            # identity event must be filtered before LIMIT.
            target_buyer = await fx.add_buyer("capacityHist", phone="6155557112", owner=fx.operator_ids["rep-a"])
            target_conv = f"{prefix}-target-conv"
            await _add_conv(
                conn, fx, target_conv, prefix, "buyer", target_buyer,
                "6155557112", _iso_dt(now - timedelta(days=40)),
            )
            valid_hist = f"{prefix}-valid-associated"
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, created_at
                ) VALUES ($1,$2,$3,'associated','unknown',NULL,'buyer',$4,$5,'initial',$6)
                """,
                valid_hist, fx.org_id, target_conv, target_buyer, fx.operator_ids["rep-a"],
                _iso_dt(now - timedelta(days=35)),
            )
            for i in range(4):
                other_buyer = await fx.add_buyer(f"capacityOther{i}", phone=f"615555711{i + 3}", owner=fx.operator_ids["rep-a"])
                src_conv = f"{prefix}-src-{i}"
                await _add_conv(
                    conn, fx, src_conv, prefix, "buyer", other_buyer,
                    f"615555711{i + 3}", _iso_dt(now - timedelta(days=20)),
                )
                await conn.execute(
                    """
                    INSERT INTO sms_conversation_identity_history (
                        id, organization_id, conversation_id, event_type,
                        previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                        actor_operator_id, reason, metadata, created_at
                    ) VALUES ($1,$2,$3,'merged_into_conversation','buyer',$4,'buyer',$5,$6,'confirmed_merge',$7,$8)
                    """,
                    f"{prefix}-dup-{i}", fx.org_id, src_conv, other_buyer, target_buyer,
                    fx.operator_ids["rep-a"],
                    json.dumps({"target_conversation_id": target_conv}),
                    _iso_dt(now - timedelta(days=1) + timedelta(minutes=i)),
                )
            hist_page = await svc.get_timeline(
                "buyer", target_buyer, fx.user("rep-a"), category="sms", limit=1
            )
            assert f"sms_identity:{valid_hist}" in {it["event_id"] for it in hist_page["items"]}, (
                "duplicate audit rows consumed the entire pagination window"
            )
            hist_all, _ = await _paginate_all(
                svc, "buyer", target_buyer, fx.user("rep-a"), category="sms", limit=1
            )
            hist_ids = [it["event_id"] for it in hist_all]
            assert len(hist_ids) == len(set(hist_ids))
            assert f"sms_identity:{valid_hist}" in hist_ids
            assert not any(prefix + "-dup-" in eid for eid in hist_ids)
        finally:
            await _cleanup_integrity(conn, fx, prefix)
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_actual_sms_merge_provenance_messages_notes_and_detail_links():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        pool = await asyncpg.create_pool(_dsn(), min_size=1, max_size=3, statement_cache_size=0)
        prefix = f"{fx.tag}-prov"
        try:
            rep_a = fx.operator_ids["rep-a"]
            admin = fx.user("admin")
            service = SmsResponseService(pool)
            now = datetime.now(UTC)
            svc = ContactTimelineService(conn)

            # ── A. Sequential safe merges from always-unknown sources. ──────
            buyer_b = await fx.add_buyer("provB", phone="6155557201", owner=rep_a)
            t_b = f"{prefix}-tb"
            await _add_conv(conn, fx, t_b, prefix, "buyer", buyer_b, "6155557201",
                            _iso_dt(now - timedelta(days=80)))
            await _add_msg(conn, fx, f"{prefix}-msg-b-old", t_b, "B own old safe message",
                           _iso_dt(now - timedelta(days=75)))
            await _add_msg(conn, fx, f"{prefix}-msg-b-recent", t_b, "B own recent message",
                           _iso_dt(now - timedelta(days=10)))
            await _add_note(conn, fx, f"{prefix}-note-b", t_b, "buyer", buyer_b,
                            "B own note", _iso_dt(now - timedelta(days=70)), rep_a)
            for idx in (1, 2):
                u_conv = f"{prefix}-u{idx}"
                await _add_conv(conn, fx, u_conv, prefix, "unknown", None, f"61555572{idx:02d}",
                                _iso_dt(now - timedelta(days=70)))
                await _add_msg(conn, fx, f"{prefix}-msg-u{idx}", u_conv,
                               f"Unknown safe message {idx}", _iso_dt(now - timedelta(days=40 - idx)))
                await _add_note(conn, fx, f"{prefix}-note-u{idx}", u_conv, None, None,
                                f"Unknown safe note {idx}", _iso_dt(now - timedelta(days=39 - idx)), rep_a)
                res = await service.associate_contact(
                    u_conv, admin, action="associate", entity_kind="buyer", entity_id=buyer_b,
                    confirm_merge=True,
                )
                assert res.get("merged") is True and res.get("target_conversation_id") == t_b
            b_items = await svc.get_timeline("buyer", buyer_b, fx.user("rep-a"), category="sms", limit=100)
            b_ids = {it["event_id"] for it in b_items["items"]}
            for key in ("msg-b-old", "msg-b-recent", "msg-u1", "msg-u2"):
                assert f"sms_message:{prefix}-{key}" in b_ids, f"safe merge lost {key}"
            b_notes = await svc.get_timeline("buyer", buyer_b, fx.user("rep-a"), category="notes", limit=100)
            b_note_ids = {it["event_id"] for it in b_notes["items"]}
            assert {f"note:{prefix}-note-b", f"note:{prefix}-note-u1", f"note:{prefix}-note-u2"} <= b_note_ids
            for it in b_items["items"]:
                if it["event_type"].startswith("sms_") and it["event_id"].startswith("sms_message:"):
                    assert it.get("detail_href") == f"/messages?conversation={t_b}"
            # Duplicate source-side merge audit is deduped on the target.
            merged_audit = [it for it in b_items["items"] if it["event_type"] == "sms_conversation_merged"]
            assert len(merged_audit) == 2
            assert all(
                it["detail_href"] == f"/messages?conversation={t_b}"
                for it in b_items["items"] if it["event_type"] == "sms_conversation_merged"
            )

            # ── B. Known A -> unknown -> merged into B with overlapping target.
            buyer_b2 = await fx.add_buyer("provB2", phone="6155557202", owner=rep_a)
            buyer_a = await fx.add_buyer("provA", phone="6155557203", owner=rep_a)
            t_b2 = f"{prefix}-tb2"
            s_a = f"{prefix}-sa"
            await _add_conv(conn, fx, t_b2, prefix, "buyer", buyer_b2, "6155557202",
                            _iso_dt(now - timedelta(days=80)))
            await _add_msg(conn, fx, f"{prefix}-msg-b2-pre", t_b2, "B2 pre-merge safe",
                           _iso_dt(now - timedelta(days=75)))
            await _add_note(conn, fx, f"{prefix}-note-b2", t_b2, "buyer", buyer_b2,
                            "B2 own note", _iso_dt(now - timedelta(days=74)), rep_a)
            await _add_conv(conn, fx, s_a, prefix, "buyer", buyer_a, "6155557203",
                            _iso_dt(now - timedelta(days=50)))
            await _add_msg(conn, fx, f"{prefix}-msg-a-hist", s_a, "A historical message",
                           _iso_dt(now - timedelta(days=45)))
            await _add_note(conn, fx, f"{prefix}-note-a", s_a, "buyer", buyer_a,
                            "A historical note", _iso_dt(now - timedelta(days=45)), rep_a)
            await service.detach_contact(s_a, admin, reason="detached_for_test")
            # Backdate the detach event so the unknown interval is historical.
            await conn.execute(
                "UPDATE sms_conversation_identity_history SET created_at=$1 WHERE conversation_id=$2 AND event_type='detached'",
                _iso_dt(now - timedelta(days=30)), s_a,
            )
            await conn.execute("UPDATE sms_conversations SET entity_kind='unknown', entity_id=NULL WHERE id=$1", s_a)
            await _add_msg(conn, fx, f"{prefix}-msg-a-unknown", s_a, "Unknown-after-detach message",
                           _iso_dt(now - timedelta(days=25)))
            await _add_note(conn, fx, f"{prefix}-note-a-unknown", s_a, None, None,
                            "Unknown-after-detach note", _iso_dt(now - timedelta(days=25)), rep_a)
            res_a = await service.associate_contact(
                s_a, admin, action="associate", entity_kind="buyer", entity_id=buyer_b2,
                confirm_merge=True,
            )
            assert res_a.get("merged") is True and res_a.get("target_conversation_id") == t_b2
            b2_sms = await svc.get_timeline("buyer", buyer_b2, fx.user("rep-a"), category="sms", limit=100)
            b2_sms_ids = {it["event_id"] for it in b2_sms["items"]}
            assert f"sms_message:{prefix}-msg-b2-pre" in b2_sms_ids
            assert f"sms_message:{prefix}-msg-a-hist" not in b2_sms_ids, "A history leaked to B2"
            assert f"sms_message:{prefix}-msg-a-unknown" not in b2_sms_ids, "unknown-after-detach leaked to B2"
            b2_notes = await svc.get_timeline("buyer", buyer_b2, fx.user("rep-a"), category="notes", limit=100)
            b2_note_ids = {it["event_id"] for it in b2_notes["items"]}
            assert f"note:{prefix}-note-b2" in b2_note_ids
            assert f"note:{prefix}-note-a" not in b2_note_ids
            assert f"note:{prefix}-note-a-unknown" not in b2_note_ids
            # Previous contact A gets audit but no unrelated current-conversation link.
            a_items = await svc.get_timeline("buyer", buyer_a, fx.user("rep-a"), category="sms,notes", limit=100)
            a_dump = json.dumps(a_items)
            assert f"sms_message:{prefix}-msg-a-hist" not in a_dump
            assert f"note:{prefix}-note-a" not in a_dump
            assert t_b2 not in a_dump, "A timeline linked to B2's current unrelated conversation"
            assert any(it["event_type"] in ("sms_conversation_unlinked", "sms_conversation_merged")
                       for it in a_items["items"])

            # ── C. Preserve safely attributable previous-contact history in
            #        a target created after the historical message timestamp.
            buyer_b3 = await fx.add_buyer("provB3", phone="6155557204", owner=rep_a)
            buyer_a3 = await fx.add_buyer("provA3", phone="6155557205", owner=rep_a)
            t_b3 = f"{prefix}-tb3"
            s_a3 = f"{prefix}-sa3"
            await _add_conv(conn, fx, t_b3, prefix, "buyer", buyer_b3, "6155557204",
                            _iso_dt(now - timedelta(days=20)))
            await _add_conv(conn, fx, s_a3, prefix, "buyer", buyer_a3, "6155557205",
                            _iso_dt(now - timedelta(days=50)))
            await _add_msg(conn, fx, f"{prefix}-msg-a3-safe", s_a3,
                           "A3 safely attributable history", _iso_dt(now - timedelta(days=45)))
            await _add_note(conn, fx, f"{prefix}-note-a3-safe", s_a3, "buyer", buyer_a3,
                            "A3 safely attributable note", _iso_dt(now - timedelta(days=45)), rep_a)
            res_a3 = await service.associate_contact(
                s_a3, admin, action="associate", entity_kind="buyer", entity_id=buyer_b3,
                confirm_merge=True,
            )
            assert res_a3.get("merged") is True and res_a3.get("target_conversation_id") == t_b3
            # Post-merge target message (safe for B3).
            await _add_msg(conn, fx, f"{prefix}-msg-b3-post", t_b3,
                           "B3 post-merge message", _iso_dt(datetime.now(UTC) + timedelta(seconds=5)))
            a3_sms = await svc.get_timeline("buyer", buyer_a3, fx.user("rep-a"), category="sms", limit=100)
            a3_msg = next(
                (it for it in a3_sms["items"] if it["event_id"] == f"sms_message:{prefix}-msg-a3-safe"), None
            )
            assert a3_msg is not None, "safely attributable previous-contact message was lost"
            assert a3_msg.get("detail_href") is None, "link exposed unrelated current conversation"
            a3_notes = await svc.get_timeline("buyer", buyer_a3, fx.user("rep-a"), category="notes", limit=100)
            a3_note = next(
                (it for it in a3_notes["items"] if it["event_id"] == f"note:{prefix}-note-a3-safe"), None
            )
            assert a3_note is not None
            assert a3_note.get("detail_href") != f"/messages?conversation={t_b3}"
            b3_sms = await svc.get_timeline("buyer", buyer_b3, fx.user("rep-a"), category="sms", limit=100)
            b3_ids = {it["event_id"] for it in b3_sms["items"]}
            assert f"sms_message:{prefix}-msg-a3-safe" not in b3_ids
            post_msg = next(
                it for it in b3_sms["items"] if it["event_id"] == f"sms_message:{prefix}-msg-b3-post"
            )
            assert post_msg.get("detail_href") == f"/messages?conversation={t_b3}"
            b3_notes = await svc.get_timeline("buyer", buyer_b3, fx.user("rep-a"), category="notes", limit=100)
            assert f"note:{prefix}-note-a3-safe" not in {it["event_id"] for it in b3_notes["items"]}

            # ── D. Missing/ambiguous merge-source provenance fails closed for
            #        pre-merge history while preserving post-merge history.
            buyer_b4 = await fx.add_buyer("provB4", phone="6155557206", owner=rep_a)
            t_b4 = f"{prefix}-tb4"
            await _add_conv(conn, fx, t_b4, prefix, "buyer", buyer_b4, "6155557206",
                            _iso_dt(now - timedelta(days=50)))
            await _add_msg(conn, fx, f"{prefix}-msg-b4-pre", t_b4, "B4 pre ambiguous",
                           _iso_dt(now - timedelta(days=45)))
            await _add_msg(conn, fx, f"{prefix}-msg-b4-post", t_b4, "B4 post safe",
                           _iso_dt(now - timedelta(days=5)))
            await conn.execute(
                """
                INSERT INTO sms_conversation_identity_history (
                    id, organization_id, conversation_id, event_type,
                    previous_entity_kind, previous_entity_id, new_entity_kind, new_entity_id,
                    actor_operator_id, reason, metadata, created_at
                ) VALUES ($1,$2,$3,'merged_conversation','buyer',$4,'buyer',$4,$5,'confirmed_merge','{}',$6)
                """,
                f"{prefix}-merge-ambiguous", fx.org_id, t_b4, buyer_b4, rep_a,
                _iso_dt(now - timedelta(days=10)),
            )
            b4_items = await svc.get_timeline("buyer", buyer_b4, fx.user("rep-a"), category="sms", limit=100)
            b4_ids = {it["event_id"] for it in b4_items["items"]}
            assert f"sms_message:{prefix}-msg-b4-pre" not in b4_ids
            assert f"sms_message:{prefix}-msg-b4-post" in b4_ids
        finally:
            await pool.close()
            await _cleanup_integrity(conn, fx, prefix)
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_timeline_mixed_timestamp_offsets_order_and_cursor_ties():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        prefix = f"{fx.tag}-tzo"
        try:
            rep_a = fx.operator_ids["rep-a"]
            lead_id = await fx.add_lead("tzo", phone="6155557301", owner=rep_a)
            stamps = [
                ("2026-12-29T16:00:00+02:00", "14:00Z"),   # 14:00Z
                ("2026-12-29T15:30:00+00:00", "15:30Z"),   # 15:30Z
                ("2026-12-29T10:15:00-05:00", "15:15Z"),   # 15:15Z
                ("2026-12-29T16:10:00Z", "16:10Z"),        # 16:10Z
                ("2026-12-29T11:35:00-05:00", "16:35Z-A"), # 16:35Z (same instant as next)
                ("2026-12-29T16:35:00+00:00", "16:35Z-B"), # 16:35Z
            ]
            ids = []
            for idx, (stamp, _label) in enumerate(stamps):
                cid = await _insert_call(
                    conn, fx, lead_id=lead_id, created_at=stamp, operator_id=rep_a,
                    business_outcome="no_answer", outcome_recorded_at=stamp,
                    outcome_recorded_by=rep_a,
                )
                ids.append(cid)
            # Mixed-offset note timestamps as well.
            for idx, (stamp, _label) in enumerate(stamps[:4]):
                await conn.execute(
                    """
                    INSERT INTO communication_notes (
                        id, organization_id, contact_type, contact_id, author_operator_id,
                        body, created_at
                    ) VALUES ($1,$2,'lead',$3,$4,$5,$6)
                    """,
                    f"{prefix}-note-{idx}", fx.org_id, lead_id, rep_a, f"Offset note {idx}", stamp,
                )
            svc = ContactTimelineService(conn)
            items, _pages = await _paginate_all(
                svc, "lead", lead_id, fx.user("rep-a"), category="calls", limit=2
            )
            assert len(items) == len(ids) == 6
            assert {it["source"]["record_id"] for it in items} == set(ids)
            parsed = [datetime.fromisoformat(it["occurred_at"].replace("Z", "+00:00")) for it in items]
            assert parsed == sorted(parsed, reverse=True), "timestamps not ordered by actual instant"
            # Same-instant ties must be deterministic by event id descending.
            tie = [
                (it["occurred_at"], it["event_id"])
                for it in items
                if datetime.fromisoformat(it["occurred_at"].replace("Z", "+00:00"))
                == datetime(2026, 12, 29, 16, 35, tzinfo=UTC)
            ]
            assert len(tie) == 2
            assert tie[0][1] > tie[1][1]
            # Cursor page boundary through tie group must not skip/repeat.
            page1 = await svc.get_timeline("lead", lead_id, fx.user("rep-a"), category="calls", limit=1)
            seen = [it["event_id"] for it in page1["items"]]
            cursor = page1["next_cursor"]
            while cursor:
                page = await svc.get_timeline(
                    "lead", lead_id, fx.user("rep-a"), category="calls", limit=1, cursor=cursor
                )
                seen.extend(it["event_id"] for it in page["items"])
                cursor = page["next_cursor"]
            assert len(seen) == len(set(seen)) == 6
            notes, _ = await _paginate_all(
                svc, "lead", lead_id, fx.user("rep-a"), category="notes", limit=2
            )
            note_parsed = [datetime.fromisoformat(it["occurred_at"].replace("Z", "+00:00")) for it in notes]
            assert note_parsed == sorted(note_parsed, reverse=True)
        finally:
            await _cleanup_integrity(conn, fx, prefix)
            await _cleanup_corrections(conn, fx, [prefix])
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
