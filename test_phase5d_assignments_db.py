"""
backend/test_phase5d_assignments_db.py

Focused PostgreSQL/ASGI coverage for Phase 5D.4 assignment agreements and
disposition lifecycle:
- Template registration/missing-template blockers and exact association.
- Preview, dispatch-vs-execution distinction, and external execution evidence.
- Concurrent duplicate dispatch prevention and idempotent retries.
- Authorization/buyer changes before and during mocked provider requests.
- Durable provider reconciliation, uncertain states, and no blind resend.
- Duplicate and stale provider callbacks.
- Failed assignment vs acquisition termination; rejected/withdrawn buyers;
  stalled negotiations; delayed/failed closings.
- Authorized reopening and renewed marketing with history preservation and
  stale approval/agreement blocking.
- Non-assignment transaction compatibility and permission/org/training/flag
  boundaries.
"""

from __future__ import annotations

import asyncio
import importlib.util
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from core.deps import get_current_user
from core.training import is_training_restricted
from deal_workflow.assignment_service import (
    AssignmentDispatchError,
    AssignmentDispatchUncertain,
    AssignmentDispositionService,
)
from deal_workflow.marketing_access import _live_operator
from deal_workflow.readiness import approval_context_hash, evaluate_marketing_readiness
from deal_workflow.router import router as deal_workflow_router
from deal_workflow.schemas import (
    AssignmentAgreementDispatchRequest,
    AssignmentExternalEvidenceRequest,
    AssignmentFailureRequest,
    AssignmentTemplateUpdateRequest,
    BuyerDispositionOutcomeRequest,
    ClosingOutcomeRequest,
    ManagerResponsibilityAssignRequest,
    RenewMarketingRequest,
    StallRequest,
)
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowForbidden,
    DealWorkflowNotFound,
    DealWorkflowService,
    DealWorkflowValidation,
)
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_release_db import _insert_blast, _make_deal
from test_phase5d_responsibilities_db import _add_operator, _rows, _set_caps


def _run(coro):
    return asyncio.run(coro)


async def _ensure_118_constraint(conn) -> None:
    """Keep the event vocabulary and head schema columns at head even if an
    earlier check re-ran the immutable 117 migration DDL (idempotent migration
    118/119 DDL)."""
    migrations_dir = Path(__file__).resolve().parent / "db" / "migrations"
    for filename in (
        "118_phase5d_assignment_lifecycle.py",
        "119_phase5d_assignment_dispatch_integrity.py",
    ):
        path = migrations_dir / filename
        spec = importlib.util.spec_from_file_location(filename.replace(".", "_"), path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        for sql in mod.get_migration_sql():
            await conn.execute(sql)


async def _cleanup_deal_rows(conn, fx: Fixture) -> None:
    """Remove deal-coordination test rows this suite creates (fixture cleanup
    covers leads/operators/orgs only; Phase 5D tables must not leak rows that
    later migration-idempotency checks would see)."""
    orgs = [fx.org_id, fx.org2_id]
    statements = [
        "DELETE FROM deal_assignment_agreements WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM document_events WHERE document_id IN (SELECT id FROM documents WHERE organization_id = ANY($1::TEXT[]))",
        "DELETE FROM documents WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_assignment_templates WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_receipts WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_buyer_engagements WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_marketing_cycles WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_responsibilities WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_responsibility_history WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_collaborators WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_handoff_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_handoffs WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_readiness_items WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM relationship_contributions WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deal_events WHERE organization_id = ANY($1::TEXT[])",
        "DELETE FROM deals WHERE organization_id = ANY($1::TEXT[])",
    ]
    for stmt in statements:
        try:
            await conn.execute(stmt, orgs)
        except Exception:
            pass


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


TEMPLATE_HTML = (
    "<h1>Assignment of Contract</h1>"
    "<p>Property: {{property_address}}</p>"
    "<p>Assignor: {{assignor_name}}</p>"
    "<p>Assignee: {{buyer_name}}</p>"
    "<p>Acquisition price: {{acquisition_price}}</p>"
    "<p>Buyer assignment price: {{buyer_assignment_price}}</p>"
    "<p>Assignee signature: {{signature, r1}}</p>"
    "<p>Assignor signature: {{signature, r2}}</p>"
)
SIGNATORY_NAME = "Jordan Company Signatory"
SIGNATORY_EMAIL = "assignments-signatory@drivenbyassets.com"


@pytest.fixture(autouse=True)
def _stub_pdf_generation(monkeypatch):
    """Generate a real PDF containing the rendered agreement text and exact
    Documenso placeholder tokens without requiring WeasyPrint native libs."""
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


async def _setup_operator(conn, fx: Fixture, name: str, *, manager_id: str | None = None, **caps) -> str:
    op_id = await _add_operator(conn, fx, name, manager_id=manager_id)
    if caps:
        await _set_caps(conn, op_id, **caps)
    return op_id


async def _assign_disposition(conn, fx: Fixture, deal_id: str, operator_id: str) -> None:
    await _set_caps(conn, fx.operator_ids["mgr"], can_manage_dispositions=1)
    svc = DealWorkflowService(conn)
    await svc.assign_responsibility(
        deal_id,
        "dispositions",
        ManagerResponsibilityAssignRequest(operator_id=operator_id, reason="Disposition owner"),
        fx.user("mgr"),
    )


async def _selected_buyer_deal(
    conn, fx: Fixture, suffix: str, *, lead_owner: str, opp_owner: str,
    buyer_owner: str | None = None, transaction_type: str = "assignment",
    stage: str = "assignment_pending", buyer_price_cents: int = 15000000,
    template: bool = True,
):
    deal_id, lead_id = await _make_deal(
        conn, fx, suffix, lead_owner=lead_owner, opportunity_owner=opp_owner,
        stage=stage, released=True,
    )
    buyer_id = await fx.add_buyer(f"suffix-{suffix}", owner=buyer_owner or lead_owner)
    email = f"buyer-{suffix}-{fx.tag}@example.test"
    await conn.execute("UPDATE buyers SET email = $1 WHERE id = $2", email, buyer_id)
    engagement_id = f"eng-{suffix}-{fx.tag}"
    now = _iso()
    await conn.execute(
        """
        INSERT INTO deal_buyer_engagements (
            id, organization_id, deal_id, lead_id, buyer_id, status,
            created_by_operator_id, updated_by_operator_id, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,'selected',$6,$6,$7,$7)
        """,
        engagement_id, fx.org_id, deal_id, lead_id, buyer_id, opp_owner, now,
    )
    await conn.execute(
        """
        UPDATE deals
           SET transaction_type = $2,
               assignment_buyer_id = $3,
               buyer_assignment_price_cents = $4,
               expected_assignment_fee_cents = $5,
               updated_at = $6
         WHERE id = $1
        """,
        deal_id, transaction_type, buyer_id, buyer_price_cents,
        max(buyer_price_cents - 10000000, 0), now,
    )
    if template:
        await AssignmentDispositionService(conn).register_template(
            AssignmentTemplateUpdateRequest(
                name="Company Assignment Agreement",
                html_content=TEMPLATE_HTML,
                signatory_name=SIGNATORY_NAME,
                signatory_email=SIGNATORY_EMAIL,
            ),
            fx.user("admin"),
        )
    return deal_id, lead_id, buyer_id, engagement_id


async def _make_actor(conn, fx: Fixture, name: str, *, manager_id: str, with_buyer: bool = True) -> str:
    op_id = await _setup_operator(
        conn, fx, name, manager_id=manager_id,
        can_manage_dispositions=1, can_prepare_buyer_marketing=1,
        can_approve_buyer_marketing=1, can_dispatch_assignment_agreements=1,
        can_execute_assignment=1,
    )
    if not with_buyer:
        await _set_caps(conn, op_id, prospect_dialer_access=0, buyer_dialer_access=0)
    return op_id


def _patch_mock_provider(monkeypatch):
    monkeypatch.setenv("DOCUMENSO_API_KEY", "mock_key")


def test_templates_preview_missing_template_and_exact_association(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "asowner", manager_id=fx.operator_ids["mgr"], with_buyer=False)
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "tpl", lead_owner=rep, opp_owner=rep, template=False,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)

            # Missing template: structured blocker, dispatch blocked, external
            # execution recording remains usable without an internal template.
            overview = await svc.get_assignment_overview(deal_id, fx.user("admin"))
            assert overview["missing_template"] is True
            assert any(b["code"] == "missing_template" for b in overview["preview_blockers"])
            assert overview["missing_template_message"]
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(), fx.user("admin")
                )
            # Unauthorized template registration.
            with pytest.raises(DealWorkflowForbidden):
                await svc.register_template(
                    AssignmentTemplateUpdateRequest(
                        name="Sneaky", html_content="<p>{{buyer_name}}</p>",
                        signatory_name="Someone", signatory_email="someone@example.test",
                    ),
                    fx.user("asowner"),
                )
            # Manager with correction cap may register; admin always may.
            await _set_caps(conn, fx.operator_ids["mgr"], can_manage_deal_corrections=1)
            reg = await svc.register_template(
                AssignmentTemplateUpdateRequest(
                    name="Company Assignment Agreement",
                    html_content=TEMPLATE_HTML,
                    signatory_name=SIGNATORY_NAME,
                    signatory_email=SIGNATORY_EMAIL,
                ),
                fx.user("mgr"),
            )
            assert reg["template"]["version"] == 1
            assert reg["missing_template"] is False

            preview = await svc.preview_assignment(deal_id, None, fx.user("asowner"))
            assert preview["ready_to_dispatch"] is True
            assert "lead-tpl" in (preview["rendered_html"] or "") or preview["address"] in (preview["rendered_html"] or "")
            assert f"Buyer suffix-tpl" in preview["rendered_html"]
            assert "$150,000.00" in preview["rendered_html"]
            assert preview["buyer"]["id"] == buyer_id
            assert preview["buyer"]["engagement_id"] == engagement_id
            assert preview["template"]["version"] == 1

            # Exact buyer override cannot target a different buyer.
            other_buyer = await fx.add_buyer("other-tpl")
            await conn.execute(
                "UPDATE buyers SET email = $1 WHERE id = $2",
                f"other-{fx.tag}@example.test", other_buyer,
            )
            blocked = await svc.preview_assignment(deal_id, other_buyer, fx.user("asowner"))
            assert any(b["code"] == "buyer_mismatch" for b in blocked["blockers"])
            assert blocked["ready_to_dispatch"] is False

            # Outsider / unrelated employee cannot preview.
            outsider = await _setup_operator(conn, fx, "asoutsider", manager_id=fx.operator_ids["mgr"])
            with pytest.raises(DealWorkflowForbidden):
                await svc.preview_assignment(deal_id, None, fx.user("asoutsider"))

            # Preview audit event recorded.
            events = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1 AND event_type='assignment_document_previewed'",
                deal_id,
            )
            assert events

            # Missing execution evidence / external without reference rejected.
            with pytest.raises(DealWorkflowValidation):
                await svc.record_external_assignment(
                    deal_id,
                    AssignmentExternalEvidenceRequest(executed_at=_iso()),
                    fx.user("asowner"),
                )
            # Unauthorized execution recording (unrelated operator without caps).
            with pytest.raises(DealWorkflowForbidden):
                await svc.record_external_assignment(
                    deal_id,
                    AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="x"),
                    fx.user("rep-a"),
                )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_dispatch_is_not_execution_duplicate_retry_and_external_recording(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "dispatchrep", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "disp", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("dispatchrep")

            first = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="agr-1"), user
            )
            agreement = first["agreement"]
            assert first["already_dispatched"] is False
            assert first["mock"] is True
            assert agreement["status"] == "dispatched"
            assert agreement["provider_document_id"].startswith("doc_mock_")
            assert agreement["execution_applied"] is False
            # Sending is NOT execution: deal stage and signed milestone untouched.
            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["stage"] == "assignment_pending"
            assert deal_row["assignment_signed_at"] is None
            doc_row = dict(await conn.fetchrow("SELECT * FROM documents WHERE id=$1", agreement["document_id"]))
            assert doc_row["status"] == "sent"
            assert doc_row["kind"] == "envelope"
            assert doc_row["template_key"] == "assignment_agreement"

            # Idempotent retry with same key returns same agreement, no new send/doc.
            retry = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="agr-1"), user
            )
            assert retry["already_dispatched"] is True
            assert retry["agreement"]["id"] == agreement["id"]
            docs_count = await conn.fetchval("SELECT COUNT(*) FROM documents WHERE lead_id=$1", lead_id)
            assert int(docs_count) == 1
            agr_count = await conn.fetchval("SELECT COUNT(*) FROM deal_assignment_agreements WHERE deal_id=$1", deal_id)
            assert int(agr_count) == 1

            # A different key while an active agreement exists is blocked.
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="agr-other"), user
                )

            # Explicit execution evidence progresses the deal exactly once.
            executed = await svc.record_agreement_execution(
                deal_id,
                agreement["id"],
                AssignmentExternalEvidenceRequest(
                    executed_at=_iso(), reference="counter-signed-agreement.pdf"
                ),
                user,
            )
            assert executed["agreement"]["status"] == "executed"
            assert executed["deal_stage"] == "assignment_signed"
            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["assignment_signed_at"] is not None
            assert deal_row["assignment_execution_evidence_reference"] == "counter-signed-agreement.pdf"
            ev_count = await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal_id,
            )
            assert int(ev_count) == 1
            contrib_count = await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal_id,
            )
            assert int(contrib_count) == 1
            # Repeated recording is idempotent and does not duplicate milestones/credit.
            again = await svc.record_agreement_execution(
                deal_id,
                agreement["id"],
                AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="dup.pdf"),
                user,
            )
            assert again["already_recorded"] is True
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal_id,
            )) == 1
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal_id,
            )) == 1

            # External executed agreement recording without an internal template
            # on a separate deal (template deactivated).
            await conn.execute(
                "UPDATE deal_assignment_templates SET is_active=0 WHERE organization_id=$1",
                fx.org_id,
            )
            deal2, lead2, buyer2, eng2 = await _selected_buyer_deal(
                conn, fx, "ext", lead_owner=rep, opp_owner=rep, template=False,
            )
            await _assign_disposition(conn, fx, deal2, rep)
            ext = await svc.record_external_assignment(
                deal2,
                AssignmentExternalEvidenceRequest(
                    executed_at=_iso(), reference="external-executed-1.pdf", buyer_id=buyer2
                ),
                user,
            )
            assert ext["agreement"]["source_type"] == "external"
            assert ext["agreement"]["status"] == "executed"
            assert ext["deal_stage"] == "assignment_signed"
            ext_again = await svc.record_external_assignment(
                deal2,
                AssignmentExternalEvidenceRequest(
                    executed_at=ext["agreement"]["executed_at"],
                    reference="external-executed-1.pdf", buyer_id=buyer2,
                ),
                user,
            )
            assert ext_again["already_recorded"] is True
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deals WHERE id=$1 AND assignment_signed_at IS NOT NULL", deal2
            )) == 1
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_dispatch_and_provider_change_reconciliation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        conn2 = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "concrep", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "conc", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            user = fx.user("concrep")

            calls = {"n": 0}
            orig_send = AssignmentDispositionService._send_via_provider

            async def slow_send(self, *, deal, buyer, agreement_id, **kwargs):
                calls["n"] += 1
                await asyncio.sleep(0.2)
                return await orig_send(self, deal=deal, buyer=buyer, agreement_id=agreement_id, **kwargs)

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", slow_send)
            svc_a = AssignmentDispositionService(conn)
            svc_b = AssignmentDispositionService(conn2)
            payload = AssignmentAgreementDispatchRequest(idempotency_key="conc-key")
            results = await asyncio.gather(
                svc_a.dispatch_assignment(deal_id, payload, user),
                svc_b.dispatch_assignment(deal_id, payload, user),
                return_exceptions=True,
            )
            ok = [r for r in results if isinstance(r, dict)]
            conflicts = [r for r in results if isinstance(r, DealWorkflowConflict)]
            assert len(ok) >= 1
            assert len(ok) + len(conflicts) == 2
            assert calls["n"] == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_assignment_agreements WHERE deal_id=$1", deal_id
            )) == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM documents WHERE lead_id=$1", lead_id
            )) == 1

            # During-provider authorization + buyer change: durable provider
            # success is still recorded, but nothing progresses the deal.
            deal3, lead3, buyer3, eng3 = await _selected_buyer_deal(
                conn, fx, "during", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal3, rep)
            other_buyer = await fx.add_buyer("during-other", owner=rep)
            await conn2.execute(
                "UPDATE buyers SET email=$1 WHERE id=$2",
                f"during-other-{fx.tag}@example.test", other_buyer,
            )
            captured = {}

            async def mutating_send(self, *, deal, buyer, agreement_id, **kwargs):
                captured["agreement_id"] = agreement_id
                # Revoke capability and change selected buyer concurrently.
                await conn2.execute(
                    "UPDATE operators SET can_dispatch_assignment_agreements=0 WHERE id=$1", rep
                )
                await conn2.execute(
                    "UPDATE deals SET assignment_buyer_id=$1 WHERE id=$2", other_buyer, deal3
                )
                return {"document_id": f"doc_mock_during_{fx.tag}", "status": "SENT", "mock": True}

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", mutating_send)
            svc = AssignmentDispositionService(conn)
            sent = await svc.dispatch_assignment(
                deal3, AssignmentAgreementDispatchRequest(idempotency_key="during-key"), user
            )
            assert sent["agreement"]["status"] == "dispatched"
            assert sent["agreement"]["provider_document_id"] == f"doc_mock_during_{fx.tag}"
            doc = dict(await conn.fetchrow(
                "SELECT * FROM documents WHERE id=$1", sent["agreement"]["document_id"]
            ))
            assert doc["status"] == "sent"
            deal3_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal3))
            assert deal3_row["stage"] == "assignment_pending"
            assert deal3_row["assignment_signed_at"] is None
            # Provider completion for the now-changed buyer is stale: factual
            # evidence recorded but deal never progresses.
            await svc.handle_provider_completion(f"doc_mock_during_{fx.tag}")
            deal3_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal3))
            assert deal3_row["stage"] == "assignment_pending"
            agree3 = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id=$1", sent["agreement"]["id"]
            ))
            # Stale completion preserves factual provider evidence without
            # resurrecting the agreement status or progressing the deal.
            assert agree3["status"] == "dispatched"
            assert agree3["provider_completed_at"] is not None
            assert agree3["execution_evidence"] and "doc_mock_during" in agree3["execution_evidence"]
            assert agree3["execution_applied"] == 0
            assert agree3["execution_ignored_reason"] == "buyer_no_longer_selected"
            ignored = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1 AND event_type='assignment_execution_ignored'",
                deal3,
            )
            assert ignored
            # Revoked operator can no longer preview/dispatch.
            with pytest.raises(DealWorkflowForbidden):
                await svc.dispatch_assignment(
                    deal3, AssignmentAgreementDispatchRequest(idempotency_key="during-key-2"), user
                )
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()
            await conn2.close()

    _run(run())


def test_uncertain_failed_dispatch_and_duplicate_callbacks(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        conn2 = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "failrep", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "fail", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            user = fx.user("failrep")
            svc = AssignmentDispositionService(conn)

            async def uncertain_send(self, *, deal, buyer, agreement_id, **kwargs):
                raise RuntimeError("provider timeout")

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", uncertain_send)
            with pytest.raises(AssignmentDispatchUncertain) as exc:
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="unc-1"), user
                )
            assert exc.value.status_code == 409
            agr = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE deal_id=$1", deal_id
            ))
            assert agr["status"] == "dispatch_uncertain"
            doc = dict(await conn.fetchrow(
                "SELECT * FROM documents WHERE id=$1", agr["document_id"]
            ))
            assert doc["status"] == "dispatch_uncertain"
            # No blind resend of uncertain request even with same key.
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="unc-1"), user
                )
            # Different key also blocked while uncertain agreement exists.
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(idempotency_key="unc-2"), user
                )
            audit = await _rows(
                conn,
                "SELECT event_type FROM deal_events WHERE deal_id=$1 AND event_type='assignment_document_dispatch_uncertain'",
                deal_id,
            )
            assert audit
            doc_events = await _rows(
                conn,
                "SELECT event_type FROM document_events WHERE document_id=$1",
                agr["document_id"],
            )
            assert any(e["event_type"] == "dispatch_uncertain" for e in doc_events)

            # Definite provider rejection on a new deal -> failed state.
            deal2, lead2, buyer2, eng2 = await _selected_buyer_deal(
                conn, fx, "fail2", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal2, rep)

            async def reject_send(self, *, deal, buyer, agreement_id, **kwargs):
                raise ValueError("recipient email invalid")

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", reject_send)
            with pytest.raises(AssignmentDispatchError) as exc2:
                await svc.dispatch_assignment(
                    deal2, AssignmentAgreementDispatchRequest(idempotency_key="fail-key"), user
                )
            assert exc2.value.status_code == 502
            agr2 = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE deal_id=$1", deal2
            ))
            assert agr2["status"] == "failed"
            doc2 = dict(await conn.fetchrow("SELECT * FROM documents WHERE id=$1", agr2["document_id"]))
            assert doc2["status"] == "dispatch_failed"

            # Successful dispatch then duplicate/out-of-order provider callbacks:
            # execution milestone and contribution fire exactly once.
            deal3, lead3, buyer3, eng3 = await _selected_buyer_deal(
                conn, fx, "pipe", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal3, rep)
            async def mock_real(self, *, deal, buyer, agreement_id, **kwargs):
                return {
                    "document_id": f"doc_mock_pipe_{fx.tag}",
                    "status": "SENT",
                    "mock": True,
                }

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", mock_real)
            sent = await svc.dispatch_assignment(
                deal3, AssignmentAgreementDispatchRequest(idempotency_key="pipe-key"), user
            )
            provider_doc = sent["agreement"]["provider_document_id"]
            svc2 = AssignmentDispositionService(conn2)
            await asyncio.gather(
                svc.handle_provider_completion(provider_doc),
                svc2.handle_provider_completion(provider_doc),
            )
            await svc.handle_provider_completion(provider_doc)
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_signed'",
                deal3,
            )) == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_events WHERE deal_id=$1 AND event_type='assignment_execution_recorded'",
                deal3,
            )) == 1
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal3,
            )) == 1
            deal3_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal3))
            assert deal3_row["stage"] == "assignment_signed"
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()
            await conn2.close()

    _run(run())


async def _mock_send(self, *, deal, buyer, agreement_id):
    return {"document_id": "doc_mock_default", "status": "SENT", "mock": True}


def test_lifecycle_failed_assignment_stalled_reopen_and_history_preservation(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "lifeowner", manager_id=fx.operator_ids["mgr"])
            await _set_caps(
                conn, fx.operator_ids["mgr"],
                can_manage_dispositions=1, can_manage_deal_corrections=1,
            )
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "life", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("lifeowner")

            # Reject another (non-selected) buyer engagement with audited reason.
            other_buyer = await fx.add_buyer("life-other", owner=rep)
            other_eng = f"eng-life-other-{fx.tag}"
            now = _iso()
            await conn.execute(
                """
                INSERT INTO deal_buyer_engagements (
                    id, organization_id, deal_id, lead_id, buyer_id, status,
                    created_by_operator_id, updated_by_operator_id, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,$5,'negotiating',$6,$6,$7,$7)
                """,
                other_eng, fx.org_id, deal_id, lead_id, other_buyer, rep, now,
            )
            await svc.record_buyer_outcome(
                deal_id, other_eng,
                BuyerDispositionOutcomeRequest(status="rejected", reason="Offer too low"),
                user,
            )
            row = dict(await conn.fetchrow("SELECT * FROM deal_buyer_engagements WHERE id=$1", other_eng))
            assert row["status"] == "offer_rejected"
            assert row["status_reason"] == "Offer too low"
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='buyer_rejected'",
                deal_id,
            )

            # Execute the selected buyer's agreement, create receipt, then verify
            # executed buyer engagement cannot be silently rejected/withdrawn.
            sent = await svc.dispatch_assignment(
                deal_id, AssignmentAgreementDispatchRequest(idempotency_key="life-agr"), user
            )
            agreement_id = sent["agreement"]["id"]
            await svc.record_agreement_execution(
                deal_id, agreement_id,
                AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="life-signed.pdf"),
                user,
            )
            await conn.execute(
                """
                INSERT INTO deal_receipts (
                    id, organization_id, deal_id, lead_id, amount_cents, received_at,
                    evidence_note, recorded_by_operator_id, status, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,500000,$5,'Deposit',$6,'active',$5,$5)
                """,
                f"rcpt-{fx.tag}", fx.org_id, deal_id, lead_id, _iso(), rep,
            )
            with pytest.raises(DealWorkflowConflict):
                await svc.record_buyer_outcome(
                    deal_id, engagement_id,
                    BuyerDispositionOutcomeRequest(status="withdrawn", reason="Try unlock"),
                    user,
                )
            deal_after_lock = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_after_lock["assignment_buyer_id"] == buyer_id

            # Stall / follow-up / clear.
            stalled = await svc.stall_deal(
                deal_id,
                StallRequest(stalled=True, reason="Buyer financing delay", follow_up_at=_iso()),
                user,
            )
            assert stalled["lifecycle"]["stalled_reason"] == "Buyer financing delay"
            assert stalled["lifecycle"]["stalled_follow_up_at"] is not None
            with pytest.raises(DealWorkflowValidation):
                await svc.stall_deal(deal_id, StallRequest(stalled=True, reason=""), user)
            cleared = await svc.stall_deal(deal_id, StallRequest(stalled=False, reason="Resolved"), user)
            assert cleared["lifecycle"]["stalled_at"] is None

            # Failed assignment is NOT acquisition termination.
            failed = await svc.record_assignment_failed(
                deal_id,
                AssignmentFailureRequest(
                    reason="Buyer failed to close assignment", agreement_id=agreement_id
                ),
                user,
            )
            assert failed["stage"] != "fell_through"
            assert failed["lifecycle"]["assignment_failed_at"] is not None
            assert failed["lifecycle"]["fell_through_at"] is None
            assert failed["acquisition_contract_valid"] is True
            assert failed["selected_buyer"]["id"] == buyer_id
            # Delayed and failed closing events audited without auto-terminating.
            await svc.record_closing_outcome(
                deal_id, "delayed",
                ClosingOutcomeRequest(reason="Title delay", buyer_id=buyer_id), user,
            )
            closing = await svc.record_closing_outcome(
                deal_id, "failed",
                ClosingOutcomeRequest(reason="Closing funds missing", buyer_id=buyer_id), user,
            )
            assert closing["lifecycle"]["closing_failed_at"] is not None
            assert closing["stage"] != "fell_through"
            event_types = {r["event_type"] for r in await _rows(
                conn, "SELECT event_type FROM deal_events WHERE deal_id=$1", deal_id
            )}
            assert {"assignment_failed", "closing_failed", "closing_delayed"} <= event_types

            # Seed the initial active marketing cycle (cycle 1) so renewal
            # history shows a prior closed cycle and a new active cycle.
            cycle1_id = f"cycle1-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO deal_marketing_cycles (
                    id, organization_id, deal_id, lead_id, cycle_number, status,
                    opened_by_operator_id, opened_at, created_at, updated_at
                ) VALUES ($1,$2,$3,$4,1,'active',$5,$6,$6,$6)
                """,
                cycle1_id, fx.org_id, deal_id, lead_id, rep, now,
            )
            await conn.execute(
                "UPDATE deals SET active_marketing_cycle_id=$1 WHERE id=$2", cycle1_id, deal_id
            )
            # Capture pre-renewal approval hash (old approval must not authorize
            # the new marketing cycle).
            pre_readiness = await evaluate_marketing_readiness(conn, fx.org_id, lead_id, include_buyer_price=False, include_recipients=False)
            pre_hash = approval_context_hash(pre_readiness, [])

            # Unauthorized reopening denied for the disposition owner.
            with pytest.raises(DealWorkflowForbidden):
                await svc.renew_marketing(
                    deal_id, RenewMarketingRequest(reason="Find replacement"), user
                )
            # Executed selected-buyer agreement requires explicit acknowledgement.
            with pytest.raises(DealWorkflowConflict):
                await svc.renew_marketing(
                    deal_id,
                    RenewMarketingRequest(reason="Find replacement", release_buyer_selection=True),
                    fx.user("mgr"),
                )
            # Fell-through acquisition contract cannot be renewed.
            deal_ft, lead_ft, _, _ = await _selected_buyer_deal(
                conn, fx, "life-ft", lead_owner=rep, opp_owner=rep,
            )
            await conn.execute("UPDATE deals SET stage='fell_through' WHERE id=$1", deal_ft)
            with pytest.raises(DealWorkflowConflict):
                await svc.renew_marketing(
                    deal_ft, RenewMarketingRequest(reason="Renew"), fx.user("mgr")
                )

            renewed = await svc.renew_marketing(
                deal_id,
                RenewMarketingRequest(
                    reason="Find replacement buyer",
                    release_buyer_selection=True,
                    acknowledge_executed_agreement=True,
                ),
                fx.user("mgr"),
            )
            assert renewed["stage"] == "buyer_interest"
            assert renewed["marketing_renewal_count"] == 1
            assert renewed["selected_buyer"] is None
            assert renewed["active_marketing_cycle_number"] == 2
            assert renewed["lifecycle"]["reopened_at"] is not None
            assert renewed["lifecycle"]["ready_for_marketing_at"] is None

            # History preserved: agreement row, execution, receipt, contribution,
            # marketing cycles, and buyer engagement rows remain.
            agr_after = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE id=$1", agreement_id
            ))
            assert agr_after["status"] == "executed"
            assert agr_after["execution_applied"] == 1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM deal_receipts WHERE deal_id=$1 AND status='active'", deal_id
            )) == 1
            assert int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM relationship_contributions
                WHERE entity_type='deal' AND entity_id=$1 AND contribution_type='assignment_secured'
                """,
                deal_id,
            )) == 1
            cycles = await _rows(
                conn,
                "SELECT cycle_number, status FROM deal_marketing_cycles WHERE deal_id=$1 ORDER BY cycle_number",
                deal_id,
            )
            assert [c["cycle_number"] for c in cycles] == [1, 2]
            assert cycles[0]["status"] == "closed"
            assert cycles[1]["status"] == "active"
            eng_after = dict(await conn.fetchrow(
                "SELECT * FROM deal_buyer_engagements WHERE id=$1", engagement_id
            ))
            assert eng_after["status"] == "not_selected"

            # New cycle invalidates prior approval hash.
            post_readiness = await evaluate_marketing_readiness(conn, fx.org_id, lead_id, include_buyer_price=False, include_recipients=False)
            post_hash = approval_context_hash(post_readiness, [])
            assert pre_hash != post_hash

            # Old agreement cannot progress the reopened deal: external execution
            # endpoint rejects stale; old provider callback ignored.
            with pytest.raises(DealWorkflowConflict):
                await svc.record_agreement_execution(
                    deal_id, agreement_id,
                    AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="late.pdf"),
                    user,
                )
            before_stage = dict(await conn.fetchrow("SELECT stage FROM deals WHERE id=$1", deal_id))
            await svc.handle_provider_completion(agr_after["provider_document_id"] or "")
            after_stage = dict(await conn.fetchrow("SELECT stage FROM deals WHERE id=$1", deal_id))
            assert after_stage["stage"] == before_stage["stage"] == "buyer_interest"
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


def test_non_assignment_compatibility_and_boundaries(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "nonassign", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, engagement_id = await _selected_buyer_deal(
                conn, fx, "nonassign", lead_owner=rep, opp_owner=rep,
                transaction_type="double_close", stage="pending_closing",
                buyer_price_cents=0,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("nonassign")

            overview = await svc.get_assignment_overview(deal_id, user)
            assert overview["is_assignment_transaction"] is False
            assert any(b["code"] == "non_assignment_structure" for b in overview["preview_blockers"])
            with pytest.raises(DealWorkflowConflict):
                await svc.dispatch_assignment(
                    deal_id, AssignmentAgreementDispatchRequest(), user
                )
            with pytest.raises(DealWorkflowConflict):
                await svc.record_external_assignment(
                    deal_id,
                    AssignmentExternalEvidenceRequest(executed_at=_iso(), reference="nope.pdf"),
                    user,
                )
            row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert row["stage"] == "pending_closing"
            assert row["assignment_signed_at"] is None
            assert row["buyer_assignment_price_cents"] == 0
            assert row["expected_assignment_fee_cents"] == 0

            # Organization isolation: foreign org operator cannot read/act.
            foreign_org = f"org-foreign-{fx.tag}"
            now = _iso()
            await conn.execute(
                "INSERT INTO organizations (id, name, created_at, is_approved) VALUES ($1,$2,$3,1)",
                foreign_org, f"Foreign {fx.tag}", now,
            )
            foreign_op = f"op-foreign-{fx.tag}"
            await conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, prospect_dialer_access,
                    agent_dialer_access, buyer_dialer_access, receives_inbound_calls
                ) VALUES ($1,$2,'x',$3,'Foreign','User','employee',$4,1,1,1,1,1)
                """,
                foreign_op, f"foreign-{fx.tag}", now, foreign_org,
            )
            foreign_user = {
                "sub": f"foreign-{fx.tag}", "username": f"foreign-{fx.tag}",
                "operator_id": foreign_op, "role": "employee",
                "organization_id": foreign_org,
                "prospect_dialer_access": True, "agent_dialer_access": True,
                "buyer_dialer_access": True, "receives_inbound_calls": True,
            }
            with pytest.raises(DealWorkflowNotFound):
                await svc.get_assignment_overview(deal_id, foreign_user)

            # Team scope: unrelated employee in same org denied.
            outsider = await _setup_operator(conn, fx, "nonassign-out", manager_id=fx.operator_ids["mgr"])
            with pytest.raises(DealWorkflowForbidden):
                await svc.get_assignment_overview(deal_id, fx.user("nonassign-out"))

            # Training-restricted operated actor denied by live actor check.
            await _set_caps(conn, rep, training_required=1, training_qualified_at=None)
            with pytest.raises(DealWorkflowForbidden):
                await svc.get_assignment_overview(deal_id, user)
            await _set_caps(
                conn, rep, training_required=0, training_qualified_at=_iso(),
                training_requalification_required=0,
            )

            # Feature flag boundary: new endpoints 404 when Phase 5D disabled.
            async def asgi_check():
                app = FastAPI()
                app.state.db = conn
                app.include_router(deal_workflow_router)
                app.dependency_overrides[get_current_user] = lambda: user
                previous = __import__("os").environ.get("PHASE5D_ENABLED")
                try:
                    __import__("os").environ["PHASE5D_ENABLED"] = "false"
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://test"
                    ) as client:
                        r = await client.get(
                            f"/api/deal-workflow/deals/{deal_id}/assignment-disposition"
                        )
                        assert r.status_code == 404
                        r2 = await client.post(
                            f"/api/deal-workflow/deals/{deal_id}/assignment-agreements/preview",
                            json={},
                        )
                        assert r2.status_code == 404
                    __import__("os").environ["PHASE5D_ENABLED"] = "true"
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://test"
                    ) as client:
                        r3 = await client.get(
                            f"/api/deal-workflow/deals/{deal_id}/assignment-disposition"
                        )
                        assert r3.status_code == 200
                finally:
                    if previous is None:
                        __import__("os").environ.pop("PHASE5D_ENABLED", None)
                    else:
                        __import__("os").environ["PHASE5D_ENABLED"] = previous

            await asgi_check()
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


