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
import httpx
from fastapi import FastAPI

from core.deps import get_current_user
from sms.access import allowed_kinds_for_user
from sms.contact_search import list_contact_messages
from sms.response import MessageResponseNotFound, SmsResponseService
from sms.router import router as sms_router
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


def _build_sms_app(pool, holder: dict) -> FastAPI:
    app = FastAPI()
    app.state.db = pool
    app.include_router(sms_router)
    app.dependency_overrides[get_current_user] = lambda: holder["user"]
    return app


async def _sms_request(app: FastAPI, method: str, path: str, **kwargs):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        res = await client.request(method, path, **kwargs)
        try:
            data = res.json()
        except Exception:
            data = res.text
        return res.status_code, data, res.text


async def _insert_failed_outbound(
    conn, fx: Fixture, *, mid: str, conversation_id: str, body: str,
    created_at: str, to_phone: str, operator_id: str,
) -> None:
    await conn.execute(
        """
        INSERT INTO sms_messages (
            id, conversation_id, direction, body, status, message_sid,
            operator_id, created_at, num_media, is_batch, organization_id,
            to_phone, sender_operator_id, origin, provider_status, status_updated_at
        ) VALUES ($1,$2,'outbound',$3,'failed',$4,$5,$6,0,0,$7,$8,$9,'manual','failed',$6)
        """,
        mid, conversation_id, body, f"SM-{mid}", operator_id, created_at,
        fx.org_id, to_phone, operator_id,
    )


class _RecordingTwilio:
    def __init__(self, sid: str = "SM-RETRY-FAKE"):
        self.sid = sid
        self.calls: list[dict] = []

    async def send_sms_async(self, **kwargs):
        self.calls.append(kwargs)
        return self.sid


def test_callback_sms_evidence_enforces_domain_contact_and_merge_provenance_before_limit():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        pool = await asyncpg.create_pool(_dsn(), min_size=1, max_size=3, statement_cache_size=0)
        prefix = f"{fx.tag}-evidauth"
        try:
            admin = fx.user("admin")
            rep_a = fx.operator_ids["rep-a"]
            disp = await _make_operator(conn, fx, "evidence-disp", prospect=0, agent=0, buyer=1)
            acq = await _make_operator(conn, fx, "evidence-acq", prospect=1, agent=0, buyer=0)
            now = datetime.now(UTC).replace(microsecond=0)
            service = SmsResponseService(pool)

            # Merge actual acquisitions history into a buyer conversation with
            # 25 newer hidden messages and one older authorized buyer message.
            lead = await fx.add_lead("evidenceLead", phone="6155558301", owner=rep_a)
            buyer = await fx.add_buyer("evidenceBuyer", phone="6155558302", owner=rep_a)
            t_buyer = f"{prefix}-tbuyer"
            s_lead = f"{prefix}-slead"
            await _add_conv(conn, fx, t_buyer, prefix, "buyer", buyer, "6155558302",
                            _iso(now - timedelta(days=70)))
            await _add_conv(conn, fx, s_lead, prefix, "prospect", lead, "6155558301",
                            _iso(now - timedelta(days=55)))
            m_buyer_old = f"{prefix}-m-buyer-old"
            await _add_msg(conn, fx, m_buyer_old, t_buyer, "BUYER-EVIDENCE-OWN",
                           _iso(now - timedelta(days=65)), sender=rep_a)
            for i in range(25):
                await _add_msg(
                    conn, fx, f"{prefix}-m-acq-hidden-{i}", s_lead,
                    f"ACQ-HIDDEN-{i:02d}",
                    _iso(now - timedelta(days=3) + timedelta(minutes=i)),
                    sender=rep_a,
                )
            res_merge = await service.associate_contact(
                s_lead, admin, action="associate", entity_kind="buyer", entity_id=buyer,
                confirm_merge=True,
            )
            assert res_merge.get("merged") is True and res_merge.get("target_conversation_id") == t_buyer

            # Separate authorized prospect evidence for phone-only/contact paths.
            lead_own = await fx.add_lead("evidenceLeadOwn", phone="6155558303", owner=rep_a)
            p_own = f"{prefix}-pown"
            await _add_conv(conn, fx, p_own, prefix, "prospect", lead_own, "6155558303",
                            _iso(now - timedelta(days=10)))
            m_lead_own = f"{prefix}-m-lead-own"
            await _add_msg(conn, fx, m_lead_own, p_own, "PROSPECT-EVIDENCE-OWN",
                           _iso(now - timedelta(days=4)), sender=rep_a)

            # Same-domain contact reassociation: exact-contact authorization must
            # not return the previous buyer's history to the current buyer.
            buyer_a = await fx.add_buyer("evidenceBuyerA", phone="6155558304", owner=rep_a)
            buyer_b = await fx.add_buyer("evidenceBuyerB", phone="6155558305", owner=rep_a)
            c_reassoc = f"{prefix}-reassoc"
            await _add_conv(conn, fx, c_reassoc, prefix, "buyer", buyer_a, "6155558304",
                            _iso(now - timedelta(days=30)))
            res_assoc = await service.associate_contact(
                c_reassoc, admin, action="associate", entity_kind="buyer", entity_id=buyer_b,
            )
            assert res_assoc.get("merged") is not True
            await conn.execute(
                """
                UPDATE sms_conversation_identity_history
                SET created_at = $1
                WHERE conversation_id = $2 AND event_type = 'associated'
                """,
                _iso(now - timedelta(days=10)), c_reassoc,
            )
            m_a_old = f"{prefix}-m-buyer-a-old"
            m_b_new = f"{prefix}-m-buyer-b-new"
            await _add_msg(conn, fx, m_a_old, c_reassoc, "BUYER-A-HISTORY",
                           _iso(now - timedelta(days=20)), sender=rep_a)
            await _add_msg(conn, fx, m_b_new, c_reassoc, "BUYER-B-CURRENT",
                           _iso(now - timedelta(days=5)), sender=rep_a)

            holder = {"user": disp}
            app = _build_sms_app(pool, holder)

            # Contact-scoped merged evidence: hidden newer acquisitions messages
            # are excluded before LIMIT so they cannot consume the window.
            status, data, text = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={
                    "contact_type": "buyer", "contact_id": buyer,
                    "phone_key": "6155558302", "limit": 1,
                },
            )
            assert status == 200
            assert [item["id"] for item in data["items"]] == [m_buyer_old]
            assert "ACQ-HIDDEN" not in text

            # Domain gate on contact-scoped request.
            holder["user"] = acq
            status, data, text = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"contact_type": "buyer", "contact_id": buyer},
            )
            assert status == 403
            assert data["detail"]["type"].endswith("/forbidden")
            assert "ACQ-HIDDEN" not in text and "BUYER-EVIDENCE-OWN" not in text
            assert await list_contact_messages(
                pool, acq, contact_type="buyer", contact_id=buyer,
                phone_key_value="6155558302",
            ) == []

            # Phone-only merged evidence applies the same historical domain
            # filter before ORDER BY/LIMIT.
            status, data, text = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"phone_key": "6155558302", "limit": 1},
            )
            assert status == 200 and data["items"] == []
            assert "BUYER-EVIDENCE-OWN" not in text
            holder["user"] = disp
            status, data, text = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"phone_key": "6155558302", "limit": 1},
            )
            assert status == 200
            assert [item["id"] for item in data["items"]] == [m_buyer_old]
            assert "ACQ-HIDDEN" not in text

            # Authorized prospect evidence remains selectable for acquisitions,
            # and remains hidden from dispositions on the same phone.
            holder["user"] = acq
            status, data, _ = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"phone_key": "6155558303", "limit": 1},
            )
            assert status == 200
            assert [item["id"] for item in data["items"]] == [m_lead_own]
            status, data, _ = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"contact_type": "lead", "contact_id": lead_own, "limit": 1},
            )
            assert status == 200
            assert [item["id"] for item in data["items"]] == [m_lead_own]
            holder["user"] = disp
            status, data, _ = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"phone_key": "6155558303", "limit": 1},
            )
            assert status == 200 and data["items"] == []

            # Exact-contact authorization after same-domain reassociation:
            # current buyer sees only messages from its own interval; phone-only
            # domain filtering sees the authorized buyer-domain history.
            status, data, _ = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"contact_type": "buyer", "contact_id": buyer_b, "limit": 10},
            )
            assert status == 200
            assert {item["id"] for item in data["items"]} == {m_b_new}
            status, data, _ = await _sms_request(
                app, "GET", "/api/sms/contact-messages",
                params={"phone_key": "6155558304", "limit": 10},
            )
            assert status == 200
            assert {item["id"] for item in data["items"]} == {m_a_old, m_b_new}
        finally:
            await pool.close()
            await _cleanup_integrity(conn, fx, prefix)
            await conn.execute("DELETE FROM operators WHERE id LIKE $1", f"{fx.tag}-op-%")
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_failed_message_retry_requires_historical_authorization_before_provider_dispatch():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        pool = await asyncpg.create_pool(_dsn(), min_size=1, max_size=3, statement_cache_size=0)
        prefix = f"{fx.tag}-retryauth"
        try:
            admin = fx.user("admin")
            rep_a = fx.operator_ids["rep-a"]
            disp = await _make_operator(conn, fx, "retry-disp", prospect=0, agent=0, buyer=1)
            acq = await _make_operator(conn, fx, "retry-acq", prospect=1, agent=0, buyer=0)
            now = datetime.now(UTC).replace(microsecond=0)
            service = SmsResponseService(pool)

            lead = await fx.add_lead("retryLead", phone="6155558401", owner=rep_a)
            buyer = await fx.add_buyer("retryBuyer", phone="6155558402", owner=rep_a)
            t_buyer = f"{prefix}-tbuyer"
            s_lead = f"{prefix}-slead"
            await _add_conv(conn, fx, t_buyer, prefix, "buyer", buyer, "6155558402",
                            _iso(now - timedelta(days=70)))
            await _add_conv(conn, fx, s_lead, prefix, "prospect", lead, "6155558401",
                            _iso(now - timedelta(days=55)))
            # Assign the target thread to the dispositions employee so reply
            # permission alone would not block the retry.
            await conn.execute(
                "UPDATE sms_conversations SET assigned_operator_id = $1 WHERE id = $2",
                disp["operator_id"], t_buyer,
            )
            m_hidden_failed = f"{prefix}-m-acq-failed"
            await _insert_failed_outbound(
                conn, fx, mid=m_hidden_failed, conversation_id=s_lead,
                body="ACQ-SECRET-RETRY-BODY", created_at=_iso(now - timedelta(days=3)),
                to_phone="6155558401", operator_id=disp["username"],
            )
            m_buyer_failed = f"{prefix}-m-buyer-failed"
            await _insert_failed_outbound(
                conn, fx, mid=m_buyer_failed, conversation_id=t_buyer,
                body="BUYER-RETRY-OK", created_at=_iso(now - timedelta(days=65)),
                to_phone="6155558402", operator_id=rep_a,
            )
            res_merge = await service.associate_contact(
                s_lead, admin, action="associate", entity_kind="buyer", entity_id=buyer,
                confirm_merge=True,
            )
            assert res_merge.get("merged") is True and res_merge.get("target_conversation_id") == t_buyer

            holder = {"user": disp}
            app = _build_sms_app(pool, holder)
            fake = _RecordingTwilio()
            with patch("sms.service.get_twilio_service", return_value=fake):
                denied_key = f"{prefix}-retry-denied"
                status, data, text = await _sms_request(
                    app, "POST",
                    f"/api/sms/conversations/{t_buyer}/messages/{m_hidden_failed}/retry",
                    json={"client_request_id": denied_key, "contact_phone": "6155558402"},
                )
                assert status == 404
                assert data["detail"]["type"].endswith("/not-found")
                assert "ACQ-SECRET" not in text
                assert fake.calls == []
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM sms_messages WHERE retry_of_message_id = $1",
                    m_hidden_failed,
                ) == 0
                assert await conn.fetchval(
                    "SELECT COUNT(*) FROM sms_messages WHERE client_request_id = $1",
                    denied_key,
                ) == 0

                # Direct service call fails closed as well.
                from sms.schemas import SmsRetryRequest

                try:
                    await SmsService(pool).retry_conversation_message(
                        t_buyer, m_hidden_failed, disp,
                        SmsRetryRequest(client_request_id=f"{prefix}-retry-direct",
                                        contact_phone="6155558402"),
                    )
                    raise AssertionError("unauthorized retry should have been rejected")
                except MessageResponseNotFound:
                    pass
                assert fake.calls == []

                # Acquisitions employee is also blocked on the buyer thread.
                holder["user"] = acq
                status, data, text = await _sms_request(
                    app, "POST",
                    f"/api/sms/conversations/{t_buyer}/messages/{m_hidden_failed}/retry",
                    json={"client_request_id": f"{prefix}-retry-acq-denied"},
                )
                assert status == 404
                assert data["detail"]["type"].endswith("/not-found")
                assert "ACQ-SECRET" not in text
                assert fake.calls == []

                # Authorized failed message still retries through the provider,
                # and idempotent replay does not re-dispatch.
                holder["user"] = disp
                ok_key = f"{prefix}-retry-ok"
                status, created, text = await _sms_request(
                    app, "POST",
                    f"/api/sms/conversations/{t_buyer}/messages/{m_buyer_failed}/retry",
                    json={"client_request_id": ok_key, "contact_phone": "6155558402"},
                )
                assert status == 200, text
                assert created["body"] == "BUYER-RETRY-OK"
                assert created["id"] != m_buyer_failed
                stored_retry = await conn.fetchrow(
                    "SELECT id, retry_of_message_id FROM sms_messages WHERE client_request_id = $1",
                    ok_key,
                )
                assert stored_retry["id"] == created["id"]
                assert stored_retry["retry_of_message_id"] == m_buyer_failed
                assert len(fake.calls) == 1
                status, replay, text = await _sms_request(
                    app, "POST",
                    f"/api/sms/conversations/{t_buyer}/messages/{m_buyer_failed}/retry",
                    json={"client_request_id": ok_key, "contact_phone": "6155558402"},
                )
                assert status == 200, text
                assert replay["id"] == created["id"]
                assert len(fake.calls) == 1
        finally:
            await pool.close()
            await _cleanup_integrity(conn, fx, prefix)
            await conn.execute("DELETE FROM operators WHERE id LIKE $1", f"{fx.tag}-op-%")
            await _cleanup_phase5(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())

