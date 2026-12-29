"""
backend/test_phase2e_response_workflow_db.py

PostgreSQL-backed Phase 2E-2 verification: workspace read model, business-hour
SLA/overdue processing, reply permissions/coverage, schedule/cross-channel
commitments, DNC/identity association/merge/classification, Texted Back
conservative backfill and reversible workflow activation.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from test_phase2e_sms_foundations_db import (
    FakeTwilio,
    Seed,
    _now,
    _pool,
    _run,
)
from sms.service import SmsService


def _actor(seed, key, *, role=None):
    username = seed.usernames[key]
    op_id = seed.ops[key]
    return {
        "operator_id": op_id,
        "username": username,
        "role": role or ("admin" if key.startswith("admin") else "employee"),
        "organization_id": seed.org_a,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


async def _obligation_for(pool, conv_id):
    async with pool.acquire() as c:
        return await c.fetchrow(
            "SELECT * FROM communication_obligations WHERE conversation_id=$1 AND kind='message_response' ORDER BY created_at DESC LIMIT 1",
            conv_id,
        )


def test_workspace_business_hours_overdue_and_reply_claims(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        lead_id = await seed.lead("flow", "+13145551111", owner=seed.ops["rep_a"])
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        rep_a = _actor(seed, "rep_a")
        rep_a2 = _actor(seed, "rep_a2")
        admin = _actor(seed, "admin_a")
        manager_id = f"op-mgr-{seed.tag}"
        manager_username = f"mgr-{seed.tag}"
        async with pool.acquire() as c:
            await c.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, prospect_dialer_access,
                    agent_dialer_access, buyer_dialer_access, manager_id
                ) VALUES ($1,$2,'x',$3,'Coverage','Manager','manager',$4,1,1,1,1,$5)
                """,
                manager_id, manager_username, _now(), seed.org_a, seed.ops["admin_a"],
            )
            # rep_a reports to the coverage manager.
            await c.execute(
                "UPDATE operators SET manager_id=$1 WHERE id=$2",
                manager_id, seed.ops["rep_a"],
            )
        manager = {
            "operator_id": manager_id, "username": manager_username,
            "role": "manager", "organization_id": seed.org_a,
            "prospect_dialer_access": 1, "agent_dialer_access": 1, "buyer_dialer_access": 1,
        }

        emit_calls: list[dict] = []

        async def capture_emit(self, **kwargs):
            emit_calls.append(kwargs)
            return 1

        with patch("notifications.service.NotificationService.emit", new=capture_emit):
            from sms.response import SmsResponseService

            # Configurable business hours: 9-5 America/New_York, 120 minutes.
            rsvc = SmsResponseService(pool)
            settings = await rsvc.update_settings(
                seed.org_a,
                {
                    "overdue_monitoring_enabled": True,
                    "timezone": "America/New_York",
                    "business_days": [1, 2, 3, 4, 5],
                    "business_start_minutes": 540,
                    "business_end_minutes": 1020,
                    "response_threshold_minutes": 120,
                },
                actor_operator_id=seed.ops["admin_a"],
            )
            assert settings["response_threshold_minutes"] == 120

            # Friday 16:00 EST + 2 business hours => Monday 10:00 EST.
            from sms.workflow import response_deadline_for
            deadline = response_deadline_for("2026-01-02T21:00:00+00:00", settings)
            assert deadline == "2026-01-05T15:00:00+00:00"

            # Inbound -> obligation + assigned-owner notification (not generic sms.received).
            await svc.handle_inbound_sms(
                from_number="+13145551111", body="Can you call me today?",
                message_sid=f"SM-f1-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                )
            ob = await _obligation_for(pool, conv["id"])
            assert ob["state"] == "needs_response"
            assert ob["assigned_operator_id"] is None
            assert any(e["event_type"] == "sms.needs_response" for e in emit_calls)
            needs = next(e for e in emit_calls if e["event_type"] == "sms.needs_response")
            assert needs["recipient_operator_ids"] == [seed.ops["rep_a"]]
            assert needs["link"] == f"/messages?conversation={conv['id']}"

            # Force the cycle old enough to be overdue under business-hour SLA.
            old_friday = "2020-01-03T21:00:00+00:00"
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE communication_obligations SET cycle_started_at=$2, first_required_attention_at=$2 WHERE id=$1",
                    ob["id"], old_friday,
                )
            from sms.response import SmsResponseOverdueWorker

            worker = SmsResponseOverdueWorker(pool)
            r1 = await worker.process_overdue()
            r2 = await worker.process_overdue()
            assert r1["responses_notified"] == 1
            assert r2["responses_notified"] == 0
            overdue_emits = [e for e in emit_calls if e["event_type"] == "sms.overdue"]
            assert len(overdue_emits) == 1
            assert overdue_emits[0]["recipient_operator_ids"] == [seed.ops["rep_a"]]
            ob = await _obligation_for(pool, conv["id"])
            assert ob["overdue_notified_at"] is not None

            # Workspace views + domain/owner scoping.
            from sms.workspace import SmsWorkspaceService
            ws = SmsWorkspaceService(pool)
            overdue_view = await ws.list_workspace(rep_a, view="overdue")
            assert [i["id"] for i in overdue_view["items"]] == [conv["id"]]
            assert overdue_view["items"][0]["is_overdue"] is True
            assert overdue_view["counts"]["badge"] == 1
            mine_view = await ws.list_workspace(rep_a2, view="mine")
            assert all(i["id"] != conv["id"] for i in mine_view["items"])
            assert mine_view["counts"]["badge"] == 0

            # Employee reply claims nothing extra (owner already rep_a) and
            # satisfies the obligation only after provider acceptance.
            from sms.schemas import SmsConversationSendRequest

            sent = await svc.send_conversation_message(
                conv["id"], rep_a, SmsConversationSendRequest(body="Calling you now.", client_request_id=f"r-{seed.tag}")
            )
            assert sent["sender_operator_id"] == seed.ops["rep_a"]
            assert (await _obligation_for(pool, conv["id"]))["state"] == "awaiting_reply"
            # Awaiting is not overdue.
            await worker.process_overdue()
            assert (await _obligation_for(pool, conv["id"]))["state"] == "awaiting_reply"

            # Another employee cannot reply; coverage manager/admin can, with
            # their own sender attribution and assignment unchanged.
            from sms.access import SmsReplyForbidden
            with pytest.raises(SmsReplyForbidden):
                await svc.send_conversation_message(
                    conv["id"], rep_a2, SmsConversationSendRequest(body="I will take this.")
                )
            covered = await svc.send_conversation_message(
                conv["id"], manager, SmsConversationSendRequest(body="Manager covering follow-up.")
            )
            assert covered["sender_operator_id"] == manager_id
            async with pool.acquire() as c:
                assignee = await c.fetchval("SELECT assigned_operator_id FROM sms_conversations WHERE id=$1", conv["id"])
            assert assignee in (None, seed.ops["rep_a"])  # relationship owner unchanged, never manager-stealed

            # Explicit resolution + audit + internal notes + reopen.
            resolved = await rsvc.resolve_obligation(
                conv["id"], rep_a, reason="phone_call", channel="call",
                source_type="manual", notes="Reached by phone.",
            )
            assert resolved["state"] == "resolved"
            note = await rsvc.add_note(conv["id"], rep_a, "Internal: prefers morning calls.")
            assert note["conversation_id"] == conv["id"]
            ob = await _obligation_for(pool, conv["id"])
            assert ob["state"] == "resolved"
            assert ob["resolution_channel"] == "call"
            reopened = await rsvc.reopen_obligation(conv["id"], rep_a, reason="customer asked again")
            assert reopened["state"] == "needs_response"
            # Reopened cycle resets overdue notification stamp.
            assert reopened["overdue_notified_at"] is None
            await svc.handle_inbound_sms(
                from_number="+13145551111", body="Are you still there?",
                message_sid=f"SM-f2-{seed.tag}", to_number=seed.num_a,
            )  # duplicate cycle adds source, does not reject
            # Assignment notification + history via existing assignment path.
            assigned = await svc.assign_conversation(
                conv["id"], seed.ops["rep_a2"],
                actor_operator_id=seed.ops["admin_a"], actor_role="admin",
                organization_id=seed.org_a, scoped_operator_ids=None,
                allowed_kinds=None,
            )
            assert assigned["assigned_operator_id"] == seed.ops["rep_a2"]
            assert any(e["event_type"] == "sms.assigned" for e in emit_calls)
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_scheduling_commitments_callback_and_overdue_worker(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        lead_id = await seed.lead("sched", "+13145552222", owner=seed.ops["rep_a"])
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        rep = _actor(seed, "rep_a")
        emits: list[dict] = []

        async def capture_emit(self, **kwargs):
            emits.append(kwargs)
            return 1

        with patch("notifications.service.NotificationService.emit", new=capture_emit):
            await svc.handle_inbound_sms(
                from_number="+13145552222", body="Can we talk tomorrow?",
                message_sid=f"SM-s1-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                conv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, lead_id,
                )
            from sms.response import SmsResponseService
            rsvc = SmsResponseService(pool)
            future = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()

            # Follow-up with combined mark_addressed=True resolves the message
            # obligation with event evidence.
            sched = await rsvc.schedule_commitment(
                conv["id"], rep, commitment_type="follow_up",
                scheduled_for=future, notes="Call back tomorrow",
                mark_addressed=True, resolution_reason="mark_addressed",
            )
            assert sched["event_id"] and sched["status"] == "pending"
            assert sched["addressed_obligation"]["state"] == "resolved"
            async with pool.acquire() as c:
                ev = await c.fetchrow("SELECT * FROM events WHERE id=$1", sched["event_id"])
                ob = await c.fetchrow(
                    "SELECT * FROM communication_obligations WHERE conversation_id=$1",
                    conv["id"],
                )
                src = await c.fetchrow(
                    "SELECT * FROM communication_obligation_sources WHERE obligation_id=$1 AND source_type='event' AND source_id=$2",
                    ob["id"], sched["event_id"],
                )
            assert ev["event_purpose"] == "follow_up"
            assert ev["booked_by_operator_id"] == seed.ops["rep_a"]
            assert src is not None

            # Callback creates/reuses a Phase 2C callback obligation in scheduled state.
            cb = await rsvc.schedule_commitment(
                conv["id"], rep, commitment_type="callback",
                scheduled_for=future, notes="Phone callback", mark_addressed=False,
            )
            assert cb["callback_obligation_id"] is not None
            async with pool.acquire() as c:
                cb_ob = await c.fetchrow("SELECT * FROM communication_obligations WHERE id=$1", cb["callback_obligation_id"])
                cm = await c.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", cb["id"])
            assert cb_ob["kind"] == "callback" and cb_ob["state"] == "scheduled"
            assert cb_ob["scheduled_event_id"] == cb["event_id"]
            assert cm["callback_obligation_id"] == cb["callback_obligation_id"]

            # Appointment with schedule only does not auto-satisfy a fresh obligation.
            await svc.handle_inbound_sms(
                from_number="+13145552222", body="Yes tomorrow works.",
                message_sid=f"SM-s2-{seed.tag}", to_number=seed.num_a,
            )
            appt = await rsvc.schedule_commitment(
                conv["id"], rep, commitment_type="appointment",
                scheduled_for=future, mark_addressed=False,
            )
            cur = await _obligation_for(pool, conv["id"])
            assert cur["state"] == "needs_response"
            # Make the follow-up commitment overdue (past 15-minute grace)
            # and verify worker marks/notifies without resolving the response.
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE sms_conversation_commitments SET scheduled_for=$2 WHERE id=$1",
                    sched["id"], (datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat(),
                )
            from sms.response import SmsResponseOverdueWorker
            result = await SmsResponseOverdueWorker(pool).process_overdue()
            assert result["commitments_overdue"] >= 1
            async with pool.acquire() as c:
                sched_row = await c.fetchrow("SELECT * FROM sms_conversation_commitments WHERE id=$1", sched["id"])
            assert sched_row["status"] == "overdue"
            assert any(e["event_type"] == "sms.commitment_overdue" and e["entity_id"] == sched["id"] for e in emits)
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_unknown_association_merge_classification_and_dnc(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        rep = _actor(seed, "rep_a")
        admin = _actor(seed, "admin_a")
        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            # Unknown sender triage.
            await svc.handle_inbound_sms(
                from_number="+13145553331", body="Who are you and what do you want?",
                message_sid=f"SM-u1-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                unknown_conv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_kind='unknown' AND contact_phone_key=$2",
                    seed.org_a, __import__("core.phone", fromlist=["phone_key"]).phone_key("+13145553331"),
                )
            assert unknown_conv and unknown_conv["entity_id"] is None
            from sms.response import SmsResponseService
            rsvc = SmsResponseService(pool)
            created = await rsvc.associate_contact(
                unknown_conv["id"], rep, action="create", entity_kind="prospect",
                name="Synthetic Unknown Seller", address="1 Triage Way",
            )
            assert created["merged"] is False and created["entity_kind"] == "prospect"
            async with pool.acquire() as c:
                lead = await c.fetchrow("SELECT * FROM leads WHERE id=$1", created["entity_id"])
                conv_after = await c.fetchrow("SELECT * FROM sms_conversations WHERE id=$1", unknown_conv["id"])
                hist = await c.fetchrow(
                    "SELECT * FROM sms_conversation_identity_history WHERE conversation_id=$1 AND event_type='created_contact'",
                    unknown_conv["id"],
                )
            assert lead["owner_name"] == "Synthetic Unknown Seller"
            assert conv_after["entity_kind"] == "prospect" and conv_after["entity_id"] == created["entity_id"]
            assert hist is not None
            # Explicitly associated conversation can now be answered.
            from sms.schemas import SmsConversationSendRequest
            sent = await svc.send_conversation_message(
                unknown_conv["id"], rep, SmsConversationSendRequest(body="We buy houses in your area.")
            )
            assert sent["status"] == "sent"

            # Merge a second unknown-thread association into an existing thread.
            await svc.handle_inbound_sms(
                from_number="+13145553332", body="Hello, what is this?",
                message_sid=f"SM-u2-{seed.tag}", to_number=seed.num_a,
            )
            async with pool.acquire() as c:
                u2 = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_kind='unknown' AND contact_phone_key=$2",
                    seed.org_a, __import__("core.phone", fromlist=["phone_key"]).phone_key("+13145553332"),
                )
            merge_lead = await seed.lead("merge", "+13145553332")
            target_id = str(uuid.uuid4())
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO sms_conversations (
                        id, organization_id, entity_kind, entity_id, contact_phone,
                        contact_name, status, last_message_at, created_at, deleted_at
                    ) VALUES ($1,$2,'prospect',$3,$4,'Owner merge','open',$5,$5,NULL)
                    """,
                    target_id, seed.org_a, merge_lead, "+13145553332", _now(),
                )
            target_conv = {"id": target_id}
            from sms.response import MessageResponseConflict
            with pytest.raises(MessageResponseConflict):
                await rsvc.associate_contact(
                    u2["id"], rep, action="associate", entity_kind="prospect", entity_id=merge_lead,
                )
            merged = await rsvc.associate_contact(
                u2["id"], admin, action="associate", entity_kind="prospect", entity_id=merge_lead,
                confirm_merge=True,
            )
            assert merged["merged"] is True and merged["target_conversation_id"] == target_conv["id"]
            async with pool.acquire() as c:
                moved = await c.fetchrow("SELECT conversation_id FROM sms_messages WHERE message_sid=$1", f"SM-u2-{seed.tag}")
                source = await c.fetchrow("SELECT deleted_at FROM sms_conversations WHERE id=$1", u2["id"])
                mhist = await c.fetchrow(
                    "SELECT * FROM sms_conversation_identity_history WHERE conversation_id=$1 AND event_type='merged_conversation'",
                    target_conv["id"],
                )
            assert moved["conversation_id"] == target_conv["id"]
            assert source["deleted_at"] is not None
            assert mhist is not None

            # Classification closes/restricts the thread and manager can clear.
            await rsvc.classify_phone(
                unknown_conv["id"], admin, classification="wrong_number", notes="Not the owner",
            )
            async with pool.acquire() as c:
                c_closed = await c.fetchrow("SELECT status FROM sms_conversations WHERE id=$1", unknown_conv["id"])
            assert c_closed["status"] == "closed"
            from sms.workspace import SmsWorkspaceService
            restricted = await SmsWorkspaceService(pool).list_workspace(rep, view="restricted")
            assert any(i["id"] == unknown_conv["id"] for i in restricted["items"])
            await rsvc.classify_phone(unknown_conv["id"], admin, classification="wrong_number", clear=True)

            # Apply DNC from a legitimate thread: suppression + dismissal + outbound block.
            dnc_lead = await seed.lead("dnc", "+13145553333", owner=seed.ops["rep_a"])
            await svc.handle_inbound_sms(
                from_number="+13145553333", body="Please stop contacting me.",
                message_sid=f"SM-dnc-in-{seed.tag}", to_number=seed.num_a,
            )
            # This body is not an exact STOP keyword, so it creates a human
            # obligation; an employee manually applies DNC.
            async with pool.acquire() as c:
                dconv = await c.fetchrow(
                    "SELECT * FROM sms_conversations WHERE organization_id=$1 AND entity_id=$2",
                    seed.org_a, dnc_lead,
                )
            dnc_result = await rsvc.apply_dnc(dconv["id"], rep, notes="Requested no contact by text")
            assert dnc_result["do_not_contact"] is True
            async with pool.acquire() as c:
                dlead = await c.fetchrow("SELECT do_not_contact FROM leads WHERE id=$1", dnc_lead)
                dob = await c.fetchrow(
                    "SELECT state, dismissal_reason FROM communication_obligations WHERE conversation_id=$1",
                    dconv["id"],
                )
                supp = await c.fetchrow(
                    "SELECT * FROM communication_suppressions WHERE address_key=$1 AND channel='all' AND revoked_at IS NULL",
                    __import__("core.phone", fromlist=["phone_key"]).phone_key("+13145553333"),
                )
            assert dlead["do_not_contact"] == 1
            assert dob["state"] == "dismissed" and dob["dismissal_reason"] == "do_not_contact"
            assert supp is not None
            from sms.service import SmsOptedOut
            with pytest.raises(SmsOptedOut):
                await svc.send_conversation_message(
                    dconv["id"], rep, SmsConversationSendRequest(body="One more thing...")
                )
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_texted_back_conservative_backfill_activation_and_rollback(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        svc = SmsService(pool)
        svc.twilio = FakeTwilio()
        from sms.legacy_backfill import migrate_texted_back
        from sms.service import TEXTED_BACK_LIST_IDS

        tbid = TEXTED_BACK_LIST_IDS["prospect"]

        async def make_thread(lead_id, phone, suffix, *, reply=False, answered_call=False):
            conv = await svc.create_or_get_conversation(
                organization_id=seed.org_a, entity_kind="prospect", entity_id=lead_id,
                contact_phone=phone, contact_name=f"Owner {suffix}", last_message_at=_now(),
            )
            inbound_ts = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
            msg_id = str(uuid.uuid4())
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, num_media, organization_id,
                        from_phone, from_phone_key, to_phone, to_phone_key,
                        company_number, origin, classification, provider_status,
                        status_updated_at
                    ) VALUES ($1,$2,'inbound','I am interested in selling',$3,$4,NULL,$5,0,$6,$7,$8,$9,$10,$9,'inbound','human','received',$5)
                    """,
                    msg_id, conv["id"], "sent", f"SM-tb-in-{suffix}-{seed.tag}",
                    inbound_ts, seed.org_a, phone,
                    __import__("core.phone", fromlist=["phone_key"]).phone_key(phone),
                    seed.num_a, __import__("core.phone", fromlist=["phone_key"]).phone_key(seed.num_a),
                )
                if reply:
                    reply_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
                    await c.execute(
                        """
                        INSERT INTO sms_messages (
                            id, conversation_id, direction, body, status, message_sid,
                            operator_id, created_at, num_media, is_batch,
                            organization_id, from_phone, to_phone, origin,
                            provider_status, status_updated_at
                        ) VALUES ($1,$2,'outbound','Thanks, I will call you.',$3,$4,$5,$6,0,0,$7,$8,$9,'manual','sent',$6)
                        """,
                        str(uuid.uuid4()), conv["id"], "sent",
                        f"SM-tb-out-{suffix}-{seed.tag}", seed.usernames["rep_a"],
                        reply_ts, seed.org_a, seed.num_a, phone,
                    )
                if answered_call:
                    call_ts = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
                    await c.execute(
                        """
                        INSERT INTO call_logs (
                            id, call_sid, lead_id, direction, duration, disposition,
                            created_at, operator_id, organization_id, answered_at
                        ) VALUES ($1,$2,$3,'outbound',120,'Interested',$4,$5,$6,$4)
                        """,
                        str(uuid.uuid4()), f"CA-tb-{suffix}-{seed.tag}", lead_id,
                        call_ts, seed.usernames["rep_a"], seed.org_a,
                    )
                await c.execute("UPDATE leads SET list_id=$1 WHERE id=$2", tbid, lead_id)
            return conv["id"], inbound_ts

        unanswered = await seed.lead("tb1", "+13145554441")
        answered = await seed.lead("tb2", "+13145554442")
        missing = await seed.lead("tb3", "+13145554443")
        called = await seed.lead("tb4", "+13145554444")
        conv1, first_ts = await make_thread(unanswered, "+13145554441", "1")
        await make_thread(answered, "+13145554442", "2", reply=True)
        async with pool.acquire() as c:
            await c.execute("UPDATE leads SET list_id=$1 WHERE id=$2", tbid, missing)
        await make_thread(called, "+13145554444", "4", answered_call=True)

        dry = await migrate_texted_back(pool, apply=False)
        assert dry["mode"] == "dry_run"
        assert dry["counts"]["created"] == 1
        assert dry["counts"]["already_addressed"] == 2
        assert dry["counts"]["review"] == 1
        async with pool.acquire() as c:
            assert await c.fetchval("SELECT COUNT(*) FROM communication_obligations WHERE organization_id=$1 AND conversation_id=$2", seed.org_a, conv1) == 0
            assert await c.fetchval("SELECT COUNT(*) FROM sms_texted_back_migration_items WHERE organization_id=$1", seed.org_a) == 0

        applied = await migrate_texted_back(pool, apply=True)
        assert applied["counts"]["created"] == 1
        ob = await _obligation_for(pool, conv1)
        assert ob["state"] == "needs_response"
        assert ob["first_required_attention_at"] == first_ts
        assert ob["relationship_owner_id"] is None
        async with pool.acquire() as c:
            legacy_src = await c.fetchrow(
                "SELECT * FROM communication_obligation_sources WHERE obligation_id=$1 AND source_type='legacy_list_entry'",
                ob["id"],
            )
        assert legacy_src["source_id"] == f"{tbid}:{unanswered}"
        again = await migrate_texted_back(pool, apply=True)
        assert again["counts"]["created"] == 0
        assert again["counts"]["skipped_applied"] == 1
        async with pool.acquire() as c:
            assert await c.fetchval("SELECT COUNT(*) FROM communication_obligations WHERE organization_id=$1 AND conversation_id=$2", seed.org_a, conv1) == 1

        # Activation: inbound SMS does not overwrite campaign membership.
        keep = await seed.lead("keep", "+13145554445", list_id="prospect-facebook-list")
        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            await svc.handle_inbound_sms(
                from_number="+13145554445", body="Still interested",
                message_sid=f"SM-act-1-{seed.tag}", to_number=seed.num_a,
            )
        async with pool.acquire() as c:
            assert await c.fetchval("SELECT list_id FROM leads WHERE id=$1", keep) == "prospect-facebook-list"
            assert await c.fetchval("SELECT COUNT(*) FROM communication_obligations WHERE organization_id=$1 AND conversation_id IN (SELECT id FROM sms_conversations WHERE entity_id=$2)", seed.org_a, keep) == 1

        # Rollback: flag off preserves existing obligations and restores legacy list movement.
        monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")
        with patch("notifications.service.NotificationService.emit", new=AsyncMock(return_value=1)):
            await svc.handle_inbound_sms(
                from_number="+13145554445", body="One more question",
                message_sid=f"SM-act-2-{seed.tag}", to_number=seed.num_a,
            )
        async with pool.acquire() as c:
            assert await c.fetchval("SELECT list_id FROM leads WHERE id=$1", keep) == tbid
            # Previously created obligation remains preserved.
            assert await c.fetchval("SELECT COUNT(*) FROM communication_obligations WHERE organization_id=$1 AND conversation_id IN (SELECT id FROM sms_conversations WHERE entity_id=$2)", seed.org_a, keep) == 1
        await seed.cleanup()
        await pool.close()

    _run(scenario())
