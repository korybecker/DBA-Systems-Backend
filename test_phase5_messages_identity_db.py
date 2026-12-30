"""
backend/test_phase5b_messages_identity_db.py

Phase 5B completion-gate regressions for Messages workspace historical identity
authorization using actual SMS association/merge service operations and
department-restricted accounts.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import asyncpg

from sms.access import allowed_kinds_for_user
from sms.response import SmsResponseService
from sms.service import SmsService
from sms.workspace import SmsWorkspaceService
from test_phase2_communication_db import Fixture, _connect, _dsn
from test_phase5a_corrections_db import _make_operator
from test_phase5a_integrity_pass_db import (
    _add_conv,
    _add_msg,
    _add_note,
    _cleanup_integrity,
)
from test_phase5a_timeline_db import _cleanup_phase5
from timeline.service import ContactTimelineService

UTC = timezone.utc


def _run(coro):
    return asyncio.run(coro)


class _FakeStorage:
    async def get_object(self, key):
        return b"media-bytes"


async def _add_media(conn, fx: Fixture, mid: str, mid_id: str, filename: str):
    await conn.execute(
        """
        INSERT INTO sms_message_media (
            id, message_id, ordinal, r2_key, content_type, byte_size, filename, created_at
        ) VALUES ($1,$2,0,$3,'image/png',3,$4,$5)
        """,
        mid, mid_id, f"r2/{mid}", filename, _iso( datetime.now(UTC)),
    )


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


def test_messages_workspace_hides_cross_domain_history_but_keeps_same_contact_and_unknown():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        pool = await asyncpg.create_pool(_dsn(), min_size=1, max_size=3, statement_cache_size=0)
        prefix = f"{fx.tag}-msgauth"
        try:
            admin = fx.user("admin")
            rep_a = fx.operator_ids["rep-a"]
            disp = await _make_operator(conn, fx, "dispositions", prospect=0, agent=0, buyer=1)
            acq = await _make_operator(conn, fx, "acquisitions", prospect=1, agent=0, buyer=0)
            disp_kinds = allowed_kinds_for_user(disp)
            acq_kinds = allowed_kinds_for_user(acq)
            assert "buyer" in disp_kinds and "prospect" not in disp_kinds
            assert "prospect" in acq_kinds and "buyer" not in acq_kinds
            now = datetime.now(UTC).replace(microsecond=0)
            service = SmsResponseService(pool)
            sms = SmsService(pool)
            workspace = SmsWorkspaceService(pool)

            # ── A. Known acquisitions (prospect) conversation merged into a
            #        buyer conversation with overlapping/earlier target history.
            lead = await fx.add_lead("msgLead", phone="6155558101", owner=rep_a)
            buyer = await fx.add_buyer("msgBuyer", phone="6155558102", owner=rep_a)
            t_buyer = f"{prefix}-tbuyer"
            s_lead = f"{prefix}-slead"
            await _add_conv(conn, fx, t_buyer, prefix, "buyer", buyer, "6155558102",
                            _iso(now - timedelta(days=70)))
            await _add_conv(conn, fx, s_lead, prefix, "prospect", lead, "6155558101",
                            _iso(now - timedelta(days=55)))
            m_buyer_old = f"{prefix}-m-buyer-old"
            m_acq_secret = f"{prefix}-m-acq-secret"
            await _add_msg(conn, fx, m_buyer_old, t_buyer, "BUYER-OWN-OLD", _iso(now - timedelta(days=65)))
            await _add_msg(conn, fx, m_acq_secret, s_lead, "ACQ-SECRET-HISTORY", _iso(now - timedelta(days=3)))
            await _add_media(conn, fx, f"{prefix}-media-buyer", m_buyer_old, "buyer.png")
            await _add_media(conn, fx, f"{prefix}-media-acq", m_acq_secret, "acq.png")
            await _add_note(conn, fx, f"{prefix}-note-buyer", t_buyer, "buyer", buyer,
                            "BUYER-NOTE", _iso(now - timedelta(days=64)), rep_a)
            await _add_note(conn, fx, f"{prefix}-note-acq", s_lead, "lead", lead,
                            "ACQ-SECRET-NOTE", _iso(now - timedelta(days=3)), rep_a)
            res_merge = await service.associate_contact(
                s_lead, admin, action="associate", entity_kind="buyer", entity_id=buyer,
                confirm_merge=True,
            )
            assert res_merge.get("merged") is True and res_merge.get("target_conversation_id") == t_buyer

            # Dispositions-only employee: Messages thread only sees authorized
            # buyer-domain content; pagination totals exclude hidden history.
            result = await sms.get_sms_messages(
                t_buyer, disp["operator_id"], fx.org_id, page=1, per_page=1,
                allowed_kinds=disp_kinds,
            )
            assert result is not None
            items, total = result
            assert total == 1, f"expected only buyer message, got total={total}"
            assert len(items) == 1 and items[0]["id"] == m_buyer_old
            assert "ACQ-SECRET-HISTORY" not in json.dumps(items)
            assert items[0]["media"] and items[0]["media"][0]["id"] == f"{prefix}-media-buyer"

            # Previews / unread counts / workspace context / notes / media.
            listed, list_total = await sms.list_sms_conversations(
                disp["operator_id"], fx.org_id, page=1, per_page=50,
                allowed_kinds=disp_kinds,
            )
            item = next(i for i in listed if i["id"] == t_buyer)
            assert list_total >= 1
            assert item["last_message_body"] == "BUYER-OWN-OLD"
            assert item["last_message_direction"] == "inbound"
            assert item["unread_count"] == 1
            unread = await sms.unread_counts(disp["operator_id"], fx.org_id, allowed_kinds=disp_kinds)
            assert unread["by_kind"]["buyer"] == 1
            assert unread["total"] == 1
            ctx = await workspace.get_context(t_buyer, disp)
            assert ctx is not None
            note_bodies = {n.get("body") for n in ctx["notes"]}
            assert "BUYER-NOTE" in note_bodies
            assert "ACQ-SECRET-NOTE" not in note_bodies
            assert ctx["conversation"].get("last_message_body") == "BUYER-OWN-OLD"
            with patch("sms.service.get_storage", return_value=_FakeStorage()):
                hidden_media = await sms.get_sms_media(
                    f"{prefix}-media-acq", fx.org_id, allowed_kinds=disp_kinds,
                )
                allowed_media = await sms.get_sms_media(
                    f"{prefix}-media-buyer", fx.org_id, allowed_kinds=disp_kinds,
                )
            assert hidden_media is None, "hidden acquisitions media leaked to dispositions employee"
            assert allowed_media is not None and allowed_media[2] == b"media-bytes"
            # Current conversation kind gate still blocks acquisitions-only
            # employees from opening the buyer conversation at all.
            assert await sms.get_sms_messages(
                t_buyer, acq["operator_id"], fx.org_id, allowed_kinds=acq_kinds,
            ) is None
            # Admin (unrestricted allowed_kinds=None) keeps org-wide visibility.
            admin_result = await sms.get_sms_messages(
                t_buyer, admin["operator_id"], fx.org_id, allowed_kinds=None,
            )
            assert admin_result is not None and admin_result[1] == 2

            # ── B. Reverse: buyer history merged into a prospect conversation.
            lead2 = await fx.add_lead("msgLead2", phone="6155558103", owner=rep_a)
            buyer2 = await fx.add_buyer("msgBuyer2", phone="6155558104", owner=rep_a)
            t_lead2 = f"{prefix}-tlead2"
            s_buyer2 = f"{prefix}-sbuyer2"
            await _add_conv(conn, fx, t_lead2, prefix, "prospect", lead2, "6155558103",
                            _iso(now - timedelta(days=70)))
            await _add_conv(conn, fx, s_buyer2, prefix, "buyer", buyer2, "6155558104",
                            _iso(now - timedelta(days=55)))
            m_lead2 = f"{prefix}-m-lead2"
            m_buyer2_secret = f"{prefix}-m-buyer2-secret"
            await _add_msg(conn, fx, m_lead2, t_lead2, "PROSPECT-OWN", _iso(now - timedelta(days=65)))
            await _add_msg(conn, fx, m_buyer2_secret, s_buyer2, "BUYER-SECRET-HISTORY",
                           _iso(now - timedelta(days=2)))
            await _add_note(conn, fx, f"{prefix}-note-lead2", t_lead2, "lead", lead2,
                            "LEAD-OWN-NOTE", _iso(now - timedelta(days=64)), rep_a)
            await _add_note(conn, fx, f"{prefix}-note-buyer2", s_buyer2, "buyer", buyer2,
                            "BUYER-SECRET-NOTE", _iso(now - timedelta(days=2)), rep_a)
            res_merge2 = await service.associate_contact(
                s_buyer2, admin, action="associate", entity_kind="prospect", entity_id=lead2,
                confirm_merge=True,
            )
            assert res_merge2.get("merged") is True and res_merge2.get("target_conversation_id") == t_lead2
            acq_result = await sms.get_sms_messages(
                t_lead2, acq["operator_id"], fx.org_id, allowed_kinds=acq_kinds,
            )
            assert acq_result is not None
            acq_items, acq_total = acq_result
            assert acq_total == 1 and acq_items[0]["id"] == m_lead2
            assert "BUYER-SECRET-HISTORY" not in json.dumps(acq_items)
            acq_ctx = await workspace.get_context(t_lead2, acq)
            assert "LEAD-OWN-NOTE" in {n.get("body") for n in acq_ctx["notes"]}
            assert "BUYER-SECRET-NOTE" not in {n.get("body") for n in acq_ctx["notes"]}
            assert await sms.get_sms_messages(
                t_lead2, disp["operator_id"], fx.org_id, allowed_kinds=disp_kinds,
            ) is None

            # ── C. Legitimate unknown-contact association and same-contact
            #        duplicate consolidation remain readable to buyer domain.
            buyer3 = await fx.add_buyer("msgBuyer3", phone="6155558105", owner=rep_a)
            t_buyer3 = f"{prefix}-tbuyer3"
            u3 = f"{prefix}-u3"
            await _add_conv(conn, fx, t_buyer3, prefix, "buyer", buyer3, "6155558105",
                            _iso(now - timedelta(days=20)))
            await _add_conv(conn, fx, u3, prefix, "unknown", None, "6155558106",
                            _iso(now - timedelta(days=25)))
            m_b3 = f"{prefix}-m-b3"
            m_u3 = f"{prefix}-m-u3"
            await _add_msg(conn, fx, m_b3, t_buyer3, "B3-OWN", _iso(now - timedelta(days=15)))
            await _add_msg(conn, fx, m_u3, u3, "UNKNOWN-SAFE-ASSOCIATION", _iso(now - timedelta(days=22)))
            await _add_note(conn, fx, f"{prefix}-note-u3", u3, None, None,
                            "UNKNOWN-SAFE-NOTE", _iso(now - timedelta(days=22)), rep_a)
            res_merge3 = await service.associate_contact(
                u3, admin, action="associate", entity_kind="buyer", entity_id=buyer3,
                confirm_merge=True,
            )
            assert res_merge3.get("merged") is True and res_merge3.get("target_conversation_id") == t_buyer3
            safe_result = await sms.get_sms_messages(
                t_buyer3, disp["operator_id"], fx.org_id, allowed_kinds=disp_kinds,
            )
            assert safe_result is not None
            safe_items, safe_total = safe_result
            assert safe_total == 2
            assert {i["id"] for i in safe_items} == {m_b3, m_u3}
            safe_ctx = await workspace.get_context(t_buyer3, disp)
            assert "UNKNOWN-SAFE-NOTE" in {n.get("body") for n in safe_ctx["notes"]}

            # Timeline deep link from buyer contact opens filtered workspace:
            # buyer timeline shows only buyer-provenance message with its link;
            # Messages GET for that link/thread never returns prospect history.
            timeline = ContactTimelineService(conn)
            tl = await timeline.get_timeline("buyer", buyer, disp, category="sms", limit=50)
            tl_ids = {it["event_id"] for it in tl["items"]}
            assert f"sms_message:{m_buyer_old}" in tl_ids
            assert f"sms_message:{m_acq_secret}" not in tl_ids
            safe_tl = await timeline.get_timeline("buyer", buyer3, disp, category="sms", limit=50)
            safe_ids = {it["event_id"] for it in safe_tl["items"]}
            assert {f"sms_message:{m_b3}", f"sms_message:{m_u3}"} <= safe_ids
        finally:
            await pool.close()
            try:
                await conn.execute("DELETE FROM sms_message_media WHERE id LIKE $1", f"{prefix}%")
            except Exception:
                pass
            await _cleanup_integrity(conn, fx, prefix)
            await conn.execute("DELETE FROM operators WHERE id LIKE $1", f"{fx.tag}-op-%")
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())
