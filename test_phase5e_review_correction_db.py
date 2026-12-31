"""Phase 5E.2 review correction regressions (redaction, release auth, deleted deals)."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import (
    _assign_disposition,
    _cleanup_deal_rows,
    _selected_buyer_deal,
)
from test_phase5d_responsibilities_db import _add_operator
from test_phase5e_deal_access_db import (
    _api,
    _assign_opportunity_owner,
    _insert_receipt,
    _insert_task,
    _iso,
    _live_user,
    _make_deal,
    _set_access,
    _set_flags,
)


async def _insert_contribution(
    conn, fx: Fixture, deal_id: str, lead_id: str, operator_id: str,
    contribution_type: str = "deal_financial_review",
) -> None:
    now = _iso()
    await conn.execute(
        """
        INSERT INTO relationship_contributions (
            id, organization_id, entity_type, entity_id, lead_id,
            operator_id, contribution_type, source_type, source_id,
            occurred_at, attribution_basis, metadata_json, created_at
        ) VALUES ($1,$2,'deal',$3,$4,$5,$6,'test',$3,$7,'recorded','{}',$7)
        """,
        f"rc-{uuid.uuid4().hex[:8]}",
        fx.org_id,
        deal_id,
        lead_id,
        operator_id,
        contribution_type,
        now,
    )


def test_buyer_communication_and_financial_deal_event_redaction(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            buyer_only_id = await _add_operator(conn, fx, "evt-buyer")
            fin_only_id = await _add_operator(conn, fx, "evt-fin")
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(
                conn, rep_b, prospect=1, buyer=1, can_manage_dispositions=1
            )
            await _set_access(conn, buyer_only_id, buyer=1)
            await _set_access(conn, fin_only_id, can_view_deal_financials=1)
            buyer_id = await fx.add_buyer(
                "evtbuyer", owner=buyer_only_id, status="Active"
            )
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "events",
                opp_owner=rep_a,
                lead_owner=rep_a,
                created_by=admin,
                buyer_id=buyer_id,
                disposal_owner=rep_b,
                released=True,
            )
            await _insert_contribution(conn, fx, deal_id, lead_id, fin_only_id)

            rep_b_user = await _live_user(conn, rep_b)
            reply = await _api(
                conn,
                rep_b_user,
                "POST",
                f"/api/deals/by-lead/{lead_id}/email-replies",
                json={
                    "buyer_id": buyer_id,
                    "from_email": "buyer-secret@example.test",
                    "subject": "EMAIL-SUBJECT-SECRET",
                    "evidence_note": "EMAIL-EVIDENCE-NOTE-SECRET",
                },
            )
            assert reply.status_code == 201, reply.text

            admin_user = await _live_user(conn, admin)
            receipt = await _api(
                conn,
                admin_user,
                "POST",
                f"/api/deals/by-lead/{lead_id}/receipts",
                json={
                    "amount": 512347,
                    "received_at": _iso(),
                    "evidence_note": "RECEIPT-EVIDENCE-NOTE-SECRET",
                    "evidence_reference": "RECEIPT-REF-SECRET",
                },
            )
            assert receipt.status_code == 201, receipt.text
            receipt_id = next(
                r["id"] for r in receipt.json()["receipts"] if r["status"] == "active"
            )
            correction = await _api(
                conn,
                admin_user,
                "PATCH",
                f"/api/deals/receipts/{receipt_id}",
                json={
                    "amount": 612349,
                    "evidence_note": "CORRECTION-EVIDENCE-NOTE-SECRET",
                    "evidence_reference": "CORRECTION-REF-SECRET",
                    "correction_reason": "CORRECTION-REASON-SECRET",
                },
            )
            assert correction.status_code == 200, correction.text
            void = await _api(
                conn,
                admin_user,
                "POST",
                f"/api/deals/receipts/{receipt_id}/void",
                json={"correction_reason": "VOID-REASON-SECRET"},
            )
            assert void.status_code == 200, void.text
            financial = await _api(
                conn,
                admin_user,
                "PATCH",
                f"/api/deals/by-lead/{lead_id}",
                json={
                    "buyer_assignment_price": 17500000,
                    "fall_through_reason": None,
                    "notes": "Operational financial update note",
                    "correction_reason": "FIN-UPDATE-CORRECTION-SECRET",
                    "evidence_reference": "FIN-EVIDENCE-REF-SECRET",
                },
            )
            assert financial.status_code == 200, financial.text

            forbidden_non_buyer = (
                "buyer-secret@example.test",
                "EMAIL-SUBJECT-SECRET",
                "EMAIL-EVIDENCE-NOTE-SECRET",
            )
            forbidden_non_financial = (
                "RECEIPT-EVIDENCE-NOTE-SECRET",
                "RECEIPT-REF-SECRET",
                "CORRECTION-EVIDENCE-NOTE-SECRET",
                "CORRECTION-REF-SECRET",
                "CORRECTION-REASON-SECRET",
                "VOID-REASON-SECRET",
                "FIN-UPDATE-CORRECTION-SECRET",
                "FIN-EVIDENCE-REF-SECRET",
                "512347",
                "612349",
                "17500000",
            )

            rep_a_user = await _live_user(conn, rep_a)
            restricted = await _api(
                conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert restricted.status_code == 200, restricted.text
            restricted_text = restricted.text
            for secret in forbidden_non_buyer + forbidden_non_financial:
                assert secret not in restricted_text, secret
            restricted_body = restricted.json()
            assert all(
                event["event_type"] != "email_reply_recorded"
                for event in restricted_body["events"]
            )
            for event in restricted_body["events"]:
                assert event["buyer_id"] is None
                if event["event_type"] in (
                    "funds_received", "financial_updated", "correction"
                ):
                    assert event["notes"] is None
                    assert event["correction_reason"] is None
                    assert event["evidence_reference"] is None
                    metadata = json.loads(event["metadata_json"])
                    assert "previous" not in metadata
                    assert "new" not in metadata
                    assert "evidence_note" not in metadata
                    assert "evidence_reference" not in metadata

            buyer_user = await _live_user(conn, buyer_only_id)
            buyer_detail = await _api(
                conn, buyer_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert buyer_detail.status_code == 200, buyer_detail.text
            for secret in forbidden_non_financial:
                assert secret not in buyer_detail.text, secret
            buyer_body = buyer_detail.json()
            buyer_reply_event = next(
                ev for ev in buyer_body["events"]
                if ev["event_type"] == "email_reply_recorded"
            )
            assert buyer_reply_event["notes"] is None
            assert buyer_reply_event["evidence_reference"] is None
            for event in buyer_body["events"]:
                if event["event_type"] in (
                    "funds_received", "financial_updated", "correction"
                ):
                    assert event["notes"] is None
                    assert event["correction_reason"] is None
                    assert event["evidence_reference"] is None

            fin_user = await _live_user(conn, fin_only_id)
            fin_detail = await _api(
                conn, fin_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert fin_detail.status_code == 200, fin_detail.text
            for secret in forbidden_non_buyer:
                assert secret not in fin_detail.text, secret
            fin_events = fin_detail.json()["events"]
            assert all(
                ev["event_type"] != "email_reply_recorded" for ev in fin_events
            )
            assert any(
                ev["event_type"] == "correction"
                and ev["notes"] == "VOID-REASON-SECRET"
                for ev in fin_events
            )
            assert any(
                ev["event_type"] == "financial_updated"
                and ev["evidence_reference"] == "FIN-EVIDENCE-REF-SECRET"
                for ev in fin_events
            )
        finally:
            await conn.execute(
                "DELETE FROM email_reply_events WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_receipts WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_events WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM relationship_contributions WHERE organization_id = $1",
                fx.org_id,
            )
            await fx.cleanup()

    asyncio.run(run())


def test_assignment_evidence_redaction_for_read_and_mutation_responses(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            mgr = fx.operator_ids["mgr"]
            exec_id = mgr
            buyer_view_id = await _add_operator(conn, fx, "ext-buyer")
            fin_view_id = await _add_operator(conn, fx, "ext-fin")
            task_id = await _add_operator(conn, fx, "ext-task")
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(conn, exec_id, can_execute_assignment=1)
            await _set_access(conn, buyer_view_id, buyer=1)
            await _set_access(conn, fin_view_id, can_view_deal_financials=1)
            await _set_access(conn, task_id)

            deal_id, lead_id, buyer_id, _engagement_id = await _selected_buyer_deal(
                conn, fx, "extred", lead_owner=rep_a, opp_owner=rep_a, template=False
            )
            await conn.execute(
                "UPDATE buyers SET assigned_representative_id = $1 WHERE id = $2",
                buyer_view_id,
                buyer_id,
            )
            await _insert_contribution(conn, fx, deal_id, lead_id, fin_view_id)
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Assignment evidence task",
                responsible_operator_id=task_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            exec_user = await _live_user(conn, exec_id)
            payload = {
                "executed_at": _iso(),
                "reference": "EXTERNAL-REFERENCE-SECRET.pdf",
                "notes": "EXECUTION-NOTES-SECRET",
                "buyer_id": buyer_id,
            }
            recorded = await _api(
                conn,
                exec_user,
                "POST",
                f"/api/deal-workflow/deals/{deal_id}/assignment-agreements/external",
                json=payload,
            )
            assert recorded.status_code == 200, recorded.text
            rec_body = recorded.json()
            agreement = rec_body["agreement"]
            assert agreement["source_type"] == "external"
            assert agreement["status"] == "executed"
            # Restricted executor still completes the operation but cannot read
            # buyer/financial evidence back from the mutation response.
            for field in (
                "external_reference",
                "execution_evidence",
                "execution_notes",
                "document_id",
                "provider_document_id",
                "provider_status",
                "provider_error",
                "provider_response",
                "buyer_id",
                "buyer_name",
                "buyer_email",
            ):
                assert agreement.get(field) is None, field
            assert "EXTERNAL-REFERENCE-SECRET" not in recorded.text
            assert "EXECUTION-NOTES-SECRET" not in recorded.text

            replay = await _api(
                conn,
                exec_user,
                "POST",
                f"/api/deal-workflow/deals/{deal_id}/assignment-agreements/external",
                json=payload,
            )
            assert replay.status_code == 200, replay.text
            assert replay.json()["already_recorded"] is True
            assert "EXTERNAL-REFERENCE-SECRET" not in replay.text
            assert replay.json()["agreement"]["external_reference"] is None
            assert replay.json()["agreement"]["execution_evidence"] is None

            for viewer_id in (rep_a, buyer_view_id, fin_view_id, task_id):
                viewer = await _live_user(conn, viewer_id)
                overview = await _api(
                    conn,
                    viewer,
                    "GET",
                    f"/api/deal-workflow/deals/{deal_id}/assignment-disposition",
                )
                assert overview.status_code == 200, overview.text
                body = overview.json()
                agreement_row = next(
                    a for a in body["agreements"] if a["id"] == agreement["id"]
                )
                if viewer_id == fin_view_id:
                    assert agreement_row["external_reference"] == (
                        "EXTERNAL-REFERENCE-SECRET.pdf"
                    )
                    assert agreement_row["execution_evidence"] == (
                        "EXTERNAL-REFERENCE-SECRET.pdf"
                    )
                    assert agreement_row["execution_notes"] is None
                    assert agreement_row["buyer_id"] is None
                    assert agreement_row["provider_response"] is None
                    assert agreement_row["provider_status"] is None
                else:
                    assert agreement_row["external_reference"] is None
                    assert agreement_row["execution_evidence"] is None
                    assert agreement_row["execution_notes"] is None
                    assert agreement_row["document_id"] is None
                    assert agreement_row["provider_document_id"] is None
                    assert agreement_row["provider_status"] is None
                    assert agreement_row["provider_error"] is None
                    assert agreement_row["provider_response"] is None
                    assert "EXTERNAL-REFERENCE-SECRET" not in overview.text
                    assert "EXECUTION-NOTES-SECRET" not in overview.text

            # Authorized actor with full visibility still receives evidence.
            full_id = await _add_operator(conn, fx, "ext-full", manager_id=mgr)
            await _set_access(
                conn,
                full_id,
                prospect=1,
                buyer=1,
                can_manage_dispositions=1,
                can_execute_assignment=1,
            )
            await _assign_disposition(conn, fx, deal_id, full_id)
            deal2, lead2, buyer2, _eng2 = await _selected_buyer_deal(
                conn, fx, "extfull", lead_owner=rep_a, opp_owner=rep_a, template=False
            )
            await _assign_disposition(conn, fx, deal2, full_id)
            full_user = await _live_user(conn, full_id)
            full_resp = await _api(
                conn,
                full_user,
                "POST",
                f"/api/deal-workflow/deals/{deal2}/assignment-agreements/external",
                json={
                    "executed_at": _iso(),
                    "reference": "FULL-VISIBLE-REFERENCE.pdf",
                    "notes": "FULL-EVIDENCE-NOTES",
                    "buyer_id": buyer2,
                },
            )
            assert full_resp.status_code == 200, full_resp.text
            full_agreement = full_resp.json()["agreement"]
            assert full_agreement["external_reference"] == (
                "FULL-VISIBLE-REFERENCE.pdf"
            )
            assert full_agreement["execution_evidence"] == (
                "FULL-VISIBLE-REFERENCE.pdf"
            )
            assert full_agreement["execution_notes"] == "FULL-EVIDENCE-NOTES"
        finally:
            await _cleanup_deal_rows(conn, fx)
            await conn.execute(
                "DELETE FROM deal_tasks WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM relationship_contributions WHERE organization_id = $1",
                fx.org_id,
            )
            await fx.cleanup()

    asyncio.run(run())


def test_acquisition_release_authority_after_partial_permission_revocation(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            mgr = fx.operator_ids["mgr"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]

            grant_owner = await _add_operator(conn, fx, "rel-agent")
            seller_owner = await _add_operator(conn, fx, "rel-seller")
            former_buyer = await _add_operator(conn, fx, "rel-buyer")
            former_fin = await _add_operator(conn, fx, "rel-fin")
            former_tc = await _add_operator(conn, fx, "rel-tc")
            multi = await _add_operator(conn, fx, "rel-multi")
            await _add_operator(
                conn, fx, "rel-mgr", role="manager", manager_id=admin
            )

            async def _make_release_deal(suffix: str, owner_id: str, **kwargs):
                deal_id, lead_id = await _make_deal(
                    conn,
                    fx,
                    suffix,
                    lead_owner=kwargs.get("lead_owner", owner_id),
                    opp_owner=kwargs.get("opp_owner", owner_id),
                    created_by=admin,
                    agent_id=kwargs.get("agent_id"),
                    contract_done=False,
                    released=False,
                )
                if kwargs.get("set_owner"):
                    await _assign_opportunity_owner(conn, fx, lead_id, kwargs["set_owner"])
                return deal_id, lead_id

            async def _assert_release_denied(user_id: str, deal_id: str):
                user = await _live_user(conn, user_id)
                detail = await _api(conn, user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness")
                assert detail.status_code in (200, 403, 404)
                if detail.status_code == 200:
                    assert detail.json()["permissions"]["can_record_evidence"] is False
                    assert detail.json()["permissions"]["can_release"] is False
                evidence = await _api(
                    conn,
                    user,
                    "POST",
                    f"/api/deal-workflow/deals/{deal_id}/contract-evidence",
                    json={
                        "evidence_type": "external",
                        "reference": "denied-evidence",
                        "executed_at": _iso(),
                    },
                )
                assert evidence.status_code == 403, evidence.text
                release = await _api(
                    conn,
                    user,
                    "POST",
                    f"/api/deal-workflow/deals/{deal_id}/release",
                    json={"note": "denied", "release_to_queue": True},
                )
                assert release.status_code == 403, release.text

            async def _assert_release_allowed(user_id: str, deal_id: str):
                user = await _live_user(conn, user_id)
                ready = await _api(
                    conn, user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
                )
                assert ready.status_code == 200, ready.text
                assert ready.json()["permissions"]["can_record_evidence"] is True
                evidence = await _api(
                    conn,
                    user,
                    "POST",
                    f"/api/deal-workflow/deals/{deal_id}/contract-evidence",
                    json={
                        "evidence_type": "external",
                        "reference": "allowed-evidence",
                        "executed_at": _iso(),
                    },
                )
                assert evidence.status_code == 200, evidence.text
                ready2 = await _api(
                    conn, user, "GET", f"/api/deal-workflow/deals/{deal_id}/readiness"
                )
                assert ready2.status_code == 200
                assert ready2.json()["permissions"]["can_release"] is True
                release = await _api(
                    conn,
                    user,
                    "POST",
                    f"/api/deal-workflow/deals/{deal_id}/release",
                    json={"note": "allowed", "release_to_queue": True},
                )
                assert release.status_code == 200, release.text

            # Agent-only acquisition owner (canonical opportunity ownership).
            agent_id = await fx.add_agent("relagent", owner=grant_owner, status="Active")
            await _set_access(conn, grant_owner, prospect=1)
            agent_deal, agent_lead = await _make_deal(
                conn,
                fx,
                "relagent",
                lead_owner=grant_owner,
                created_by=admin,
                agent_id=agent_id,
                contract_done=False,
                released=False,
            )
            await _assign_opportunity_owner(conn, fx, agent_lead, grant_owner)
            await _set_access(conn, grant_owner, agent=1)
            await _assert_release_allowed(grant_owner, agent_deal)

            # Seller-only acquisition owner.
            await _set_access(conn, seller_owner, prospect=1)
            seller_deal, _ = await _make_release_deal("relseller", seller_owner)
            await _assert_release_allowed(seller_owner, seller_deal)

            # Former acquisition employee retaining buyer access only.
            await _set_access(conn, former_buyer, prospect=1)
            buyer_deal, _ = await _make_release_deal("relbuyer", former_buyer)
            await _set_access(conn, former_buyer, buyer=1)
            await _assert_release_denied(former_buyer, buyer_deal)

            # Former acquisition employee retaining financial management only.
            await _set_access(conn, former_fin, prospect=1)
            fin_deal, _ = await _make_release_deal("relfin", former_fin)
            await _set_access(conn, former_fin, can_manage_deal_financials=1)
            await _assert_release_denied(former_fin, fin_deal)

            # Former acquisition employee retaining TC capability only.
            await _set_access(conn, former_tc, prospect=1)
            tc_deal, _ = await _make_release_deal("reltc", former_tc)
            await _set_access(conn, former_tc, can_coordinate_transactions=1)
            await _assert_release_denied(former_tc, tc_deal)

            # Legitimate multi-responsibility employee.
            await _set_access(
                conn,
                multi,
                prospect=1,
                can_manage_dispositions=1,
                can_coordinate_transactions=1,
                can_manage_deal_financials=1,
            )
            multi_deal, _ = await _make_release_deal("relmulti", multi)
            await _assert_release_allowed(multi, multi_deal)

            # Scoped manager and administrator exceptions.
            mgr_deal, _ = await _make_deal(
                conn,
                fx,
                "relmgrexception",
                lead_owner=rep_a,
                opp_owner=rep_a,
                created_by=admin,
                contract_done=False,
                released=False,
            )
            await _set_access(conn, mgr, prospect=1)
            await _assert_release_allowed(mgr, mgr_deal)
            admin_deal, _ = await _make_deal(
                conn,
                fx,
                "reladmin",
                lead_owner=rep_a,
                opp_owner=rep_a,
                created_by=rep_a,
                contract_done=False,
                released=False,
            )
            await _assert_release_allowed(admin, admin_deal)

            # Opportunity transfer: former owner loses, new canonical owner wins.
            transfer_deal, transfer_lead = await _make_deal(
                conn,
                fx,
                "reltransfer",
                lead_owner=seller_owner,
                opp_owner=seller_owner,
                created_by=admin,
                contract_done=False,
                released=False,
            )
            await _assign_opportunity_owner(conn, fx, transfer_lead, rep_b)
            await _set_access(conn, rep_b, prospect=1)
            await _assert_release_denied(seller_owner, transfer_deal)
            await _assert_release_allowed(rep_b, transfer_deal)

            # Management-reassignment state suppresses relationship fallback.
            rel_agent_id = await fx.add_agent(
                "relmgmt", owner=seller_owner, status="Active"
            )
            mgmt_deal, mgmt_lead = await _make_deal(
                conn,
                fx,
                "relmgmt",
                lead_owner=seller_owner,
                created_by=admin,
                agent_id=rel_agent_id,
                contract_done=False,
                released=False,
            )
            await conn.execute(
                "UPDATE leads SET opportunity_reassignment_required = 1 WHERE id = $1",
                mgmt_lead,
            )
            await _assert_release_denied(seller_owner, mgmt_deal)

            # Phase 5E disabled compatibility: seller-only owner remains allowed,
            # buyer-only former acquisition employee remains denied.
            monkeypatch.setenv("PHASE5E_ENABLED", "false")
            off_seller = await _add_operator(conn, fx, "reloffseller")
            await _set_access(conn, off_seller, prospect=1)
            off_seller_deal, _ = await _make_deal(
                conn,
                fx,
                "reloffseller",
                lead_owner=off_seller,
                opp_owner=off_seller,
                created_by=admin,
                contract_done=False,
                released=False,
            )
            await _assert_release_allowed(off_seller, off_seller_deal)
            off_buyer = await _add_operator(conn, fx, "reloffbuyer")
            off_buyer_deal, _ = await _make_deal(
                conn,
                fx,
                "reloffbuyer",
                lead_owner=off_buyer,
                opp_owner=off_buyer,
                created_by=admin,
                contract_done=False,
                released=False,
            )
            await _set_access(conn, off_buyer, buyer=1)
            await _assert_release_denied(off_buyer, off_buyer_deal)
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_deleted_opportunity_direct_deal_access_and_mutations(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            admin = fx.operator_ids["admin"]
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            task_id = await _add_operator(conn, fx, "del-task")
            fin_manager = await _add_operator(conn, fx, "del-finmgr")
            await _set_access(conn, rep_a, prospect=1)
            await _set_access(conn, rep_b, prospect=1, buyer=1, can_manage_dispositions=1)
            await _set_access(conn, task_id)
            await _set_access(conn, fin_manager, prospect=1, can_manage_deal_financials=1)
            await _set_access(conn, mgr, prospect=1, can_manage_deal_corrections=1)
            buyer_id = await fx.add_buyer("delbuyer", owner=rep_b, status="Active")
            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "deleted",
                lead_owner=rep_a,
                opp_owner=rep_a,
                created_by=admin,
                buyer_id=buyer_id,
                disposal_owner=rep_b,
                released=True,
            )
            await _insert_contribution(conn, fx, deal_id, lead_id, fin_manager)
            await _insert_receipt(conn, fx, deal_id, lead_id, recorded_by=admin)
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Deleted opportunity task",
                responsible_operator_id=task_id,
                due_at=_iso(datetime.now(timezone.utc) + timedelta(days=1)),
            )
            deleted_task_id = str(
                await conn.fetchval(
                    "SELECT id FROM deal_tasks WHERE deal_id = $1 LIMIT 1", deal_id
                )
            )
            now = _iso()
            await conn.execute(
                "UPDATE leads SET deleted_at = $2 WHERE id = $1", lead_id, now
            )

            rep_a_user = await _live_user(conn, rep_a)
            assert (
                await _api(conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 404
            assert (
                await _api(
                    conn,
                    rep_a_user,
                    "PATCH",
                    f"/api/deals/by-lead/{lead_id}",
                    json={"notes": "must not update deleted opportunity"},
                )
            ).status_code == 404
            rep_b_user = await _live_user(conn, rep_b)
            assert (
                await _api(
                    conn,
                    rep_b_user,
                    "POST",
                    f"/api/deals/by-lead/{lead_id}/engagements",
                    json={"buyer_id": buyer_id, "status": "interested"},
                )
            ).status_code == 404
            assert (
                await _api(
                    conn,
                    rep_b_user,
                    "POST",
                    f"/api/deals/by-lead/{lead_id}/email-replies",
                    json={
                        "buyer_id": buyer_id,
                        "from_email": "x@example.test",
                        "subject": "deleted opportunity",
                        "evidence_note": "must not record",
                    },
                )
            ).status_code == 404
            fin_mgr_user = await _live_user(conn, fin_manager)
            assert (
                await _api(
                    conn,
                    fin_mgr_user,
                    "POST",
                    f"/api/deals/by-lead/{lead_id}/receipts",
                    json={
                        "amount": 1000,
                        "received_at": _iso(),
                        "evidence_note": "must not record",
                    },
                )
            ).status_code == 404
            receipt_id = str(
                await conn.fetchval(
                    "SELECT id FROM deal_receipts WHERE deal_id = $1 LIMIT 1",
                    deal_id,
                )
            )
            assert (
                await _api(
                    conn,
                    fin_mgr_user,
                    "PATCH",
                    f"/api/deals/receipts/{receipt_id}",
                    json={
                        "amount": 2000,
                        "correction_reason": "must not correct deleted",
                    },
                )
            ).status_code == 404
            assert (
                await _api(
                    conn,
                    rep_a_user,
                    "POST",
                    f"/api/deals/receipts/{receipt_id}/void",
                    json={"correction_reason": "must not void deleted"},
                )
            ).status_code == 403

            task_user = await _live_user(conn, task_id)
            assert (
                await _api(conn, task_user, "GET", f"/api/deals/by-lead/{lead_id}")
            ).status_code == 404
            assert (
                await _api(
                    conn,
                    task_user,
                    "GET",
                    f"/api/deal-workflow/deals/{deal_id}/tasks",
                )
            ).status_code == 404
            tasks = await _api(conn, task_user, "GET", "/api/deal-workflow/tasks")
            assert tasks.status_code == 200
            assert tasks.json()["total"] == 0
            assert (
                await _api(
                    conn,
                    task_user,
                    "GET",
                    f"/api/deal-workflow/deals/{deal_id}/tasks/{deleted_task_id}",
                )
            ).status_code == 404
            assert (
                await _api(
                    conn,
                    task_user,
                    "PATCH",
                    f"/api/deal-workflow/deals/{deal_id}/tasks/{deleted_task_id}",
                    json={"status": "completed", "completion_evidence": "blocked"},
                )
            ).status_code == 404

            # Authorized administrative correction/recovery remains available.
            admin_user = await _live_user(conn, admin)
            admin_detail = await _api(
                conn, admin_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert admin_detail.status_code == 200, admin_detail.text
            admin_recovery = await _api(
                conn,
                admin_user,
                "PATCH",
                f"/api/deals/by-lead/{lead_id}",
                json={"notes": "Administrative recovery note while trashed"},
            )
            assert admin_recovery.status_code == 200, admin_recovery.text
            mgr_user = await _live_user(conn, mgr)
            mgr_detail = await _api(
                conn, mgr_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert mgr_detail.status_code == 200, mgr_detail.text
            assert mgr_detail.json()["permissions"]["can_correct"] is True
            mgr_correct = await _api(
                conn,
                mgr_user,
                "POST",
                f"/api/deals/receipts/{receipt_id}/void",
                json={"correction_reason": "Administrative correction while trashed"},
            )
            assert mgr_correct.status_code == 200, mgr_correct.text

            # Historical rows remain intact; restoration restores ordinary access.
            assert await conn.fetchval("SELECT COUNT(*) FROM deals WHERE id = $1", deal_id) == 1
            assert (
                await conn.fetchval(
                    "SELECT COUNT(*) FROM deal_receipts WHERE id = $1", receipt_id
                )
                == 1
            )
            assert (
                await conn.fetchval(
                    "SELECT COUNT(*) FROM deal_tasks WHERE deal_id = $1", deal_id
                )
                == 1
            )
            await conn.execute(
                "UPDATE leads SET deleted_at = NULL WHERE id = $1", lead_id
            )
            restored = await _api(
                conn, rep_a_user, "GET", f"/api/deals/by-lead/{lead_id}"
            )
            assert restored.status_code == 200, restored.text
            restored_tasks = await _api(
                conn, task_user, "GET", "/api/deal-workflow/tasks"
            )
            assert restored_tasks.status_code == 200
            assert restored_tasks.json()["total"] == 1
        finally:
            await conn.execute(
                "DELETE FROM deal_task_events WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_tasks WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_receipts WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_events WHERE organization_id = $1", fx.org_id
            )
            await fx.cleanup()

    asyncio.run(run())
