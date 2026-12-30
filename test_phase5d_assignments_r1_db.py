"""
backend/test_phase5d_assignments_r1_db.py

Phase 5D.4-R1 correction coverage:
- Actual assignment agreement dispatch payload (approved rendered PDF, correct
  assignee/assignor signing parties, signature field positions) through a
  mocked HTTP transport boundary; fail-closed missing template/signature/
  signatory/PDF configuration.
- Idempotency validation across organization/deal/buyer/cycle/template/hash
  without leaking unrelated agreements.
- Renewed marketing with replacement Buyer B execution while Buyer A history
  and company-level totals remain correct.
- Stale provider callbacks preserve factual evidence without resurrecting
  invalidated agreements or progressing deals.
- Real PostgreSQL concurrency between manual execution/provider callback and
  dispatch/renewal.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone

import pytest

from deal_workflow.assignment_service import (
    AssignmentDispatchError,
    AssignmentDispositionService,
)
from deal_workflow.schemas import (
    AssignmentAgreementDispatchRequest,
    AssignmentExternalEvidenceRequest,
    AssignmentFailureRequest,
    AssignmentTemplateUpdateRequest,
    BuyerDispositionOutcomeRequest,
    RenewMarketingRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowValidation,
)
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import (
    SIGNATORY_EMAIL,
    SIGNATORY_NAME,
    TEMPLATE_HTML,
    _assign_disposition,
    _cleanup_deal_rows,
    _ensure_118_constraint,
    _iso,
    _make_actor,
    _patch_mock_provider,
    _rows,
    _selected_buyer_deal,
    _set_caps,
)


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _stub_pdf_generation(monkeypatch):
    import pymupdf
    from loi.generator import LOIGenerator

    def _generate(self, html_content: str) -> bytes:
        tokens = [
            token for token in ("{{signature, r1}}", "{{signature, r2}}")
            if token in html_content
        ]
        visible = html_content
        for token in tokens:
            visible = visible.replace(token, " ")
        text = re.sub(r"<[^>]+>", " ", visible)
        text = re.sub(r"\s+", " ", text).strip()
        doc = pymupdf.open()
        page = doc.new_page()
        page.insert_textbox(pymupdf.Rect(36, 36, 560, 650), text[:2400], fontsize=8)
        y = 690
        for token in tokens:
            page.insert_text((36, y), token, fontsize=8)
            y += 14
        return doc.tobytes()

    monkeypatch.setattr(LOIGenerator, "generate_pdf_bytes", _generate)


def _analytics_period_args():
    end_day = datetime.now(timezone.utc).date() + timedelta(days=1)
    start_day = datetime.now(timezone.utc).date() - timedelta(days=14)
    return {
        "period": "custom",
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
    }


def test_actual_outbound_payload_generated_pdf_and_fail_closed(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")

    async def run():
        import httpx as _httpx
        import pymupdf
        import documenso.service as documenso_service
        from loi.generator import LOIGenerator

        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "outbound", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "outbound", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("outbound")
            buyer = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer_id))
            lead_address = await conn.fetchval("SELECT address FROM leads WHERE id=$1", lead_id)

            # Fail-closed template validation.
            with pytest.raises(DealWorkflowValidation):
                await svc.register_template(
                    AssignmentTemplateUpdateRequest(
                        name="No signatures",
                        html_content="<p>{{buyer_name}} {{assignor_name}}</p>",
                        signatory_name=SIGNATORY_NAME,
                        signatory_email=SIGNATORY_EMAIL,
                    ),
                    fx.user("admin"),
                )
            with pytest.raises(DealWorkflowValidation):
                await svc.register_template(
                    AssignmentTemplateUpdateRequest(
                        name="Synthetic signatory",
                        html_content=TEMPLATE_HTML,
                        signatory_name=SIGNATORY_NAME,
                        signatory_email="signatory@scraped.com",
                    ),
                    fx.user("admin"),
                )

            # Tampered active template missing signatures -> fail closed before
            # reservation and before any provider call.
            await conn.execute(
                "UPDATE deal_assignment_templates SET html_content=$1 WHERE organization_id=$2 AND is_active=1",
                "<p>{{property_address}} {{buyer_name}} {{assignor_name}}</p>", fx.org_id,
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="tampered-key"), user
                )
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_assignment_agreements WHERE deal_id=$1", deal_id
            )) == 0
            await conn.execute(
                "UPDATE deal_assignment_templates SET html_content=$1 WHERE organization_id=$2 AND is_active=1",
                TEMPLATE_HTML, fx.org_id,
            )

            calls = {"create": None, "fields": None, "send": None, "upload": None, "count": 0}
            real_client_cls = _httpx.AsyncClient

            async def handler(request: _httpx.Request) -> _httpx.Response:
                calls["count"] += 1
                if request.method == "POST" and str(request.url).endswith("/documents"):
                    calls["create"] = json.loads(request.content)
                    return _httpx.Response(200, json={
                        "documentId": "doc-outbound-1",
                        "uploadUrl": "https://upload.provider.test/upload-1",
                        "recipients": [
                            {"recipientId": "rec-buyer", "email": buyer["email"]},
                            {"recipientId": "rec-assignor", "email": SIGNATORY_EMAIL},
                        ],
                    })
                if request.method == "PUT" and str(request.url) == "https://upload.provider.test/upload-1":
                    calls["upload"] = request.content
                    return _httpx.Response(200, json={})
                if request.method == "POST" and str(request.url).endswith("/documents/doc-outbound-1/fields"):
                    calls["fields"] = json.loads(request.content)
                    return _httpx.Response(200, json={})
                if request.method == "POST" and str(request.url).endswith("/documents/doc-outbound-1/send"):
                    calls["send"] = json.loads(request.content)
                    return _httpx.Response(200, json={})
                return _httpx.Response(404, json={"message": "unexpected"})

            transport = _httpx.MockTransport(handler)
            def client_factory(*args, **kwargs):
                kwargs.pop("timeout", None)
                return real_client_cls(transport=transport)

            monkeypatch.setenv("DOCUMENSO_API_KEY", "real-test-key")
            monkeypatch.setenv("DOCUMENSO_API_URL", "https://provider.test/api/v1")
            monkeypatch.setattr(documenso_service.httpx, "AsyncClient", client_factory)

            sent = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="outbound-key"), user
            )
            assert sent["agreement"]["status"] == "dispatched"
            assert sent["agreement"]["provider_document_id"] == "doc-outbound-1"
            assert calls["count"] == 4

            create = calls["create"]
            assert create["externalId"] == lead_id
            assert create["meta"] == {"signingOrder": "PARALLEL"}
            assert lead_address in create["title"]
            recipients = create["recipients"]
            assert len(recipients) == 2
            assert {r["email"] for r in recipients} == {buyer["email"], SIGNATORY_EMAIL}
            by_email = {r["email"]: r for r in recipients}
            assert by_email[buyer["email"]]["name"] == buyer["full_name"]
            assert by_email[SIGNATORY_EMAIL]["name"] == SIGNATORY_NAME
            assert buyer["email"] != SIGNATORY_EMAIL

            upload_bytes = calls["upload"]
            assert upload_bytes.startswith(b"%PDF")
            with pymupdf.open(stream=upload_bytes, filetype="pdf") as pdf:
                pdf_text = "\n".join(page.get_text() for page in pdf)
            assert lead_address in pdf_text
            assert buyer["full_name"] in pdf_text
            assert SIGNATORY_NAME in pdf_text
            assert "$100,000.00" in pdf_text
            assert "$150,000.00" in pdf_text
            assert "{{signature, r1}}" in pdf_text
            assert "{{signature, r2}}" in pdf_text

            fields = calls["fields"]
            assert fields and len(fields) == 2
            assert {f["type"] for f in fields} == {"SIGNATURE"}
            assert {f["recipientId"] for f in fields} == {"rec-buyer", "rec-assignor"}
            for field in fields:
                assert field["pageNumber"] >= 1
                assert 0 <= field["pageX"] <= 100
                assert 0 <= field["pageY"] <= 100
                assert field["pageWidth"] > 0 and field["pageHeight"] > 0
            assert calls["send"] == {"sendEmail": True}

            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["stage"] == "assignment_pending"
            assert deal_row["assignment_signed_at"] is None

            # PDF missing required signature positions -> fail closed before
            # provider transport, audited definite failure.
            deal2, lead2, buyer2, eng2 = await _selected_buyer_deal(
                conn, fx, "pdf-fail", lead_owner=rep, opp_owner=rep, template=False,
            )
            await _assign_disposition(conn, fx, deal2, rep)
            blank_doc = pymupdf.open()
            blank_doc.new_page()
            monkeypatch.setattr(LOIGenerator, "generate_pdf_bytes", lambda self, html: blank_doc.tobytes())
            before_calls = calls["count"]
            with pytest.raises(AssignmentDispatchError):
                await svc.dispatch_assignment(
                    deal2, AssignmentAgreementDispatchRequest(idempotency_key="pdf-fail-key"), user
                )
            assert calls["count"] == before_calls
            agr_fail = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE deal_id=$1", deal2
            ))
            assert agr_fail["status"] == "failed"
            doc_fail = dict(await conn.fetchrow("SELECT * FROM documents WHERE id=$1", agr_fail["document_id"]))
            assert doc_fail["status"] == "dispatch_failed"
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='assignment_document_dispatch_failed'",
                deal2,
            )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_dispatch_idempotency_validation_conflicts_without_leaking(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "idemrep", manager_id=fx.operator_ids["mgr"])
            deal1, lead1, buyer1, eng1 = await _selected_buyer_deal(
                conn, fx, "idem1", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal1, rep)
            deal2, lead2, buyer2, eng2 = await _selected_buyer_deal(
                conn, fx, "idem2", lead_owner=rep, opp_owner=rep, template=False,
            )
            await _assign_disposition(conn, fx, deal2, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("idemrep")
            buyer1_row = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer1))

            first = await svc.dispatch_assignment(
                deal1, AssignmentAgreementDispatchRequest(idempotency_key="shared-idem-key"), user
            )
            original_id = first["agreement"]["id"]
            original_provider = first["agreement"]["provider_document_id"]

            replay = await svc.dispatch_assignment(
                deal1, AssignmentAgreementDispatchRequest(idempotency_key="shared-idem-key"), user
            )
            assert replay["already_dispatched"] is True
            assert replay["agreement"]["id"] == original_id
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_assignment_agreements WHERE deal_id=$1", deal1
            )) == 1

            with pytest.raises(DealWorkflowConflict) as conflict:
                await svc.dispatch_assignment(
                    deal2, AssignmentAgreementDispatchRequest(idempotency_key="shared-idem-key"), user
                )
            detail = str(conflict.value.detail)
            assert original_id not in detail
            assert original_provider not in detail
            assert buyer1_row["email"] not in detail
            assert buyer1_row["full_name"] not in detail
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_assignment_agreements WHERE deal_id=$1", deal2
            )) == 0
            assert int(await conn.fetchval("SELECT COUNT(*) FROM documents WHERE lead_id=$1", lead2)) == 0

            await conn.execute(
                "UPDATE deal_assignment_templates SET is_active=0 WHERE organization_id=$1", fx.org_id
            )
            await svc.register_template(
                AssignmentTemplateUpdateRequest(
                    name="Company Assignment Agreement v2",
                    html_content=TEMPLATE_HTML.replace("Assignment of Contract", "Assignment of Contract (v2)"),
                    signatory_name=SIGNATORY_NAME,
                    signatory_email=SIGNATORY_EMAIL,
                ),
                fx.user("admin"),
            )
            with pytest.raises(DealWorkflowConflict) as conflict2:
                await svc.dispatch_assignment(
                    deal1, AssignmentAgreementDispatchRequest(idempotency_key="shared-idem-key"), user
                )
            assert buyer1_row["email"] not in str(conflict2.value.detail)
            assert original_provider not in str(conflict2.value.detail)
            old_agreement = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id=$1", original_id
            ))
            assert old_agreement["status"] == "dispatched"
            assert old_agreement["template_version"] == 1

            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal1, AssignmentAgreementDispatchRequest(idempotency_key="fresh-key"), user
                )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_renewed_marketing_buyer_b_execution_history_and_company_dedup(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        from analytics.performance import PerformanceAnalyticsService

        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "renewrep", manager_id=fx.operator_ids["mgr"])
            await _set_caps(conn, fx.operator_ids["mgr"], can_manage_dispositions=1, can_manage_deal_corrections=1)
            deal_id, lead_id, buyer_a, eng_a = await _selected_buyer_deal(
                conn, fx, "renewb", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("renewrep")
            mgr = fx.user("mgr")

            sent_a = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="renew-a"), user
            )
            agr_a = sent_a["agreement"]
            exec_a = await svc.record_agreement_execution(
                deal_id, agr_a["id"],
                AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="buyer-a-signed.pdf"),
                user,
            )
            assert exec_a["deal_stage"] == "assignment_signed"
            deal_a = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_a["assignment_buyer_id"] == buyer_a
            assert deal_a["assignment_execution_evidence_agreement_id"] == agr_a["id"]
            signed_a_at = deal_a["assignment_signed_at"]
            contrib_a = dict(await conn.fetchrow(
                """
                SELECT * FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                  AND source_id=$2
                """,
                deal_id, agr_a["id"],
            ))

            async def company_assignments():
                perf = await PerformanceAnalyticsService(conn).get_performance(
                    organization_id=fx.org_id,
                    visible_operator_ids=None,
                    is_admin=True,
                    is_manager=False,
                    **_analytics_period_args(),
                )
                return perf["company"]["metrics"]["results"]["assignments_secured"]["value"]

            assert await company_assignments() == 1

            failed = await svc.record_assignment_failed(
                deal_id,
                AssignmentFailureRequest(reason="Buyer A failed to close", agreement_id=agr_a["id"]),
                user,
            )
            assert failed["stage"] == "assignment_signed"
            assert failed["lifecycle"]["assignment_failed_at"] is not None
            assert failed["acquisition_contract_valid"] is True

            with pytest.raises(DealWorkflowConflict):
                await svc.renew_marketing(
                    deal_id,
                    RenewMarketingRequest(reason="Keep buyer but renew", release_buyer_selection=False),
                    mgr,
                )
            with pytest.raises(DealWorkflowConflict):
                await svc.renew_marketing(
                    deal_id,
                    RenewMarketingRequest(reason="Find replacement", release_buyer_selection=True),
                    mgr,
                )

            renewed = await svc.renew_marketing(
                deal_id,
                RenewMarketingRequest(
                    reason="Find replacement buyer B",
                    release_buyer_selection=True,
                    acknowledge_executed_agreement=True,
                ),
                mgr,
            )
            assert renewed["stage"] == "buyer_interest"
            assert renewed["selected_buyer"] is None
            assert renewed["marketing_renewal_count"] == 1
            assert renewed["active_marketing_cycle_number"] == 1
            cycle_id = renewed["active_marketing_cycle"]["id"]
            deal_renewed = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_renewed["assignment_buyer_id"] is None
            assert deal_renewed["assignment_signed_at"] is None
            assert deal_renewed["assignment_execution_evidence_agreement_id"] is None
            assert deal_renewed["assignment_execution_evidence_recorded_at"] is None
            assert deal_renewed["assignment_failure_reason"] is None

            agr_a_after = dict(await conn.fetchrow("SELECT * FROM deal_assignment_agreements WHERE id=$1", agr_a["id"]))
            assert agr_a_after["status"] == "executed"
            assert agr_a_after["execution_applied"] == 1
            assert dict(await conn.fetchrow(
                "SELECT * FROM relationship_contributions WHERE id=$1", contrib_a["id"]
            )) == contrib_a
            old_engagement = dict(await conn.fetchrow("SELECT * FROM deal_buyer_engagements WHERE id=$1", eng_a))
            assert old_engagement["status"] == "not_selected"

            buyer_b = await fx.add_buyer("renewb-two", owner=rep)
            await conn.execute(
                "UPDATE buyers SET email=$1 WHERE id=$2", f"buyer-b-{fx.tag}@example.test", buyer_b
            )
            now = _iso()
            eng_b = f"eng-renew-b-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    created_by_operator_id, updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6,$7,$7)
                """,
                eng_b, fx.org_id, deal_id, lead_id, buyer_b, rep, now,
            )
            await conn.execute(
                "UPDATE deals SET assignment_buyer_id=$1, buyer_assignment_price_cents=16000000 WHERE id=$2",
                buyer_b, deal_id,
            )
            sent_b = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="renew-b"), user
            )
            agr_b = sent_b["agreement"]
            assert agr_b["buyer_id"] == buyer_b
            assert agr_b["marketing_cycle_id"] == cycle_id

            provider_doc_b = agr_b["provider_document_id"]
            await svc.handle_provider_completion(provider_doc_b)
            deal_b = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_b["stage"] == "assignment_signed"
            assert deal_b["assignment_buyer_id"] == buyer_b
            assert deal_b["assignment_signed_at"] is not None
            assert deal_b["assignment_signed_at"] != signed_a_at
            assert deal_b["assignment_execution_evidence_agreement_id"] == agr_b["id"]
            assert deal_b["assignment_execution_evidence_marketing_cycle_id"] == cycle_id
            assert deal_b["assignment_execution_evidence_buyer_id"] == buyer_b

            contrib_rows = await _rows(
                conn,
                """
                SELECT id, source_id, operator_id, occurred_at FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                ORDER BY created_at
                """,
                deal_id,
            )
            assert {c["source_id"] for c in contrib_rows} == {agr_a["id"], agr_b["id"]}
            assert len(contrib_rows) == 2
            assert any(c["id"] == contrib_a["id"] for c in contrib_rows)
            assert await company_assignments() == 1

            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal_id,
            )) == 2
            await svc.handle_provider_completion(provider_doc_b)
            await svc.handle_provider_completion(provider_doc_b)
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal_id,
            )) == 2
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal_id,
            )) == 2
            await svc.handle_provider_completion(agr_a["provider_document_id"])
            deal_final = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_final["stage"] == "assignment_signed"
            assert deal_final["assignment_buyer_id"] == buyer_b
            assert deal_final["assignment_execution_evidence_agreement_id"] == agr_b["id"]
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='assignment_execution_ignored'",
                deal_id,
            )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_stale_callbacks_preserve_factual_evidence_without_progress(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "stalerep", manager_id=fx.operator_ids["mgr"])
            svc = AssignmentDispositionService(conn)
            user = fx.user("stalerep")

            async def dispatched(suffix: str):
                deal_id, lead_id, buyer_id, eng_id = await _selected_buyer_deal(
                    conn, fx, suffix, lead_owner=rep, opp_owner=rep, template=True,
                )
                await _assign_disposition(conn, fx, deal_id, rep)
                sent = await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key=f"stale-{suffix}"), user
                )
                return deal_id, sent["agreement"]

            deal_v, agr_v = await dispatched("stalev")
            await conn.execute("UPDATE deal_assignment_agreements SET status='voided' WHERE id=$1", agr_v["id"])
            await svc.handle_provider_completion(agr_v["provider_document_id"])
            row_v = dict(await conn.fetchrow("SELECT * FROM deal_assignment_agreements WHERE id=$1", agr_v["id"]))
            assert row_v["status"] == "voided"
            assert row_v["execution_applied"] == 0
            assert row_v["provider_completed_at"] is not None
            assert row_v["execution_evidence"] and "documenso:" in row_v["execution_evidence"]
            assert row_v["execution_ignored_reason"] == "agreement_voided"
            deal_row_v = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_v))
            assert deal_row_v["stage"] == "assignment_pending"
            assert deal_row_v["assignment_signed_at"] is None
            with pytest.raises(DealWorkflowConflict):
                await svc.record_agreement_execution(
                    deal_v, agr_v["id"],
                    AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="manual.pdf"), user,
                )

            deal_f, agr_f = await dispatched("stalef")
            await conn.execute("UPDATE deal_assignment_agreements SET status='failed' WHERE id=$1", agr_f["id"])
            await svc.handle_provider_completion(agr_f["provider_document_id"])
            row_f = dict(await conn.fetchrow("SELECT * FROM deal_assignment_agreements WHERE id=$1", agr_f["id"]))
            assert row_f["status"] == "failed"
            assert row_f["execution_applied"] == 0
            assert row_f["provider_completed_at"] is not None
            assert row_f["execution_ignored_reason"] == "agreement_dispatch_failed"
            deal_row_f = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_f))
            assert deal_row_f["stage"] == "assignment_pending"
            assert deal_row_f["assignment_signed_at"] is None

            deal_w, agr_w = await dispatched("stalew")
            engagement = dict(await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE deal_id=$1", deal_w
            ))
            await svc.record_buyer_outcome(
                deal_w, engagement["id"],
                BuyerDispositionOutcomeRequest(status="withdrawn", reason="Buyer walked away"),
                user,
            )
            await svc.handle_provider_completion(agr_w["provider_document_id"])
            row_w = dict(await conn.fetchrow("SELECT * FROM deal_assignment_agreements WHERE id=$1", agr_w["id"]))
            assert row_w["status"] == "dispatched"
            assert row_w["execution_applied"] == 0
            assert row_w["provider_completed_at"] is not None
            assert row_w["execution_ignored_reason"] in (
                "buyer_no_longer_selected", "buyer_engagement_not_selected", "assignment_failed",
            )
            deal_row_w = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_w))
            assert deal_row_w["stage"] == "assignment_pending"
            assert deal_row_w["assignment_signed_at"] is None
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='assignment_execution_ignored'",
                deal_w,
            )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_manual_execution_and_provider_callback(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        conn2 = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "conc-exec", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, eng_id = await _selected_buyer_deal(
                conn, fx, "concexec", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            user = fx.user("conc-exec")
            svc_a = AssignmentDispositionService(conn)
            svc_b = AssignmentDispositionService(conn2)
            sent = await svc_a.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="conc-exec"), user
            )
            agr_id = sent["agreement"]["id"]
            provider_doc = sent["agreement"]["provider_document_id"]

            async def manual():
                return await svc_a.record_agreement_execution(
                    deal_id, agr_id,
                    AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="manual-concurrent.pdf"),
                    user,
                )

            async def callback():
                await svc_b.handle_provider_completion(provider_doc)
                return None

            results = await asyncio.wait_for(
                asyncio.gather(manual(), callback(), return_exceptions=True), timeout=15
            )
            assert all(not isinstance(r, Exception) for r in results), results
            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["stage"] == "assignment_signed"
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal_id,
            )) == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_execution_recorded'",
                deal_id,
            )) == 1
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal_id,
            )) == 1
            agr_row = dict(await conn.fetchrow("SELECT * FROM deal_assignment_agreements WHERE id=$1", agr_id))
            assert agr_row["status"] == "executed"
            assert agr_row["execution_applied"] == 1
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()
            await conn2.close()

    _run(run())


def test_concurrent_dispatch_and_renewal_reconciliation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        conn2 = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "racedisp", manager_id=fx.operator_ids["mgr"])
            await _set_caps(conn, fx.operator_ids["mgr"], can_manage_dispositions=1, can_manage_deal_corrections=1)
            deal_id, lead_id, buyer_id, eng_id = await _selected_buyer_deal(
                conn, fx, "racedisp", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            user = fx.user("racedisp")
            mgr = fx.user("mgr")

            started = asyncio.Event()
            release = asyncio.Event()

            async def blocking_send(self, *, deal, buyer, agreement_id, **kwargs):
                started.set()
                await release.wait()
                return {"document_id": "doc_mock_racedisp", "status": "SENT", "mock": True}

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", blocking_send)
            svc_a = AssignmentDispositionService(conn)
            svc_b = AssignmentDispositionService(conn2)
            dispatch_task = asyncio.create_task(
                svc_a.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="race-key"), user
                )
            )
            await asyncio.wait_for(started.wait(), timeout=5)
            renewed = await asyncio.wait_for(
                svc_b.renew_marketing(
                    deal_id,
                    RenewMarketingRequest(reason="Renew while dispatch in flight", release_buyer_selection=True),
                    mgr,
                ),
                timeout=10,
            )
            assert renewed["stage"] == "buyer_interest"
            assert renewed["selected_buyer"] is None
            release.set()
            sent = await asyncio.wait_for(dispatch_task, timeout=10)
            assert sent["agreement"]["status"] == "dispatched"
            assert sent["agreement"]["provider_document_id"] == "doc_mock_racedisp"
            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["stage"] == "buyer_interest"
            assert deal_row["assignment_buyer_id"] is None
            assert deal_row["assignment_signed_at"] is None
            assert deal_row["active_marketing_cycle_id"] == renewed["active_marketing_cycle"]["id"]
            await svc_a.handle_provider_completion("doc_mock_racedisp")
            deal_final = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_final["stage"] == "buyer_interest"
            assert deal_final["assignment_signed_at"] is None
            agr = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id=$1", sent["agreement"]["id"]
            ))
            assert agr["status"] == "dispatched"
            assert agr["provider_completed_at"] is not None
            assert agr["execution_applied"] == 0
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()
            await conn2.close()

    _run(run())
