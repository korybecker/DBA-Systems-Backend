"""
backend/test_phase5d_assignments_r2_db.py

Phase 5D.4-R2 correction coverage:
- Authoritative live revalidation repeated AFTER PDF generation and immediately
  before provider dispatch (permissions/buyer/template/terms changes during PDF
  generation produce zero provider dispatches and audited failed state).
- Real PostgreSQL concurrency: concurrent dispatch requests on different deals
  using the same organization-scoped idempotency key produce one controlled
  conflict, transactional rollback, no orphan document, at most one provider
  dispatch, and no unrelated information exposure.
"""

from __future__ import annotations

import asyncio
import re

import pytest

from deal_workflow.assignment_service import (
    AssignmentDispositionService,
)
from deal_workflow.schemas import AssignmentAgreementDispatchRequest
from deal_workflow.service import (
    DealWorkflowConflict,
    DealWorkflowError,
    DealWorkflowForbidden,
)
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import (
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


@pytest.mark.parametrize(
    "change",
    ["permissions", "selected_buyer", "template", "material_terms"],
)
def test_post_pdf_revalidation_blocks_provider_dispatch(monkeypatch, change):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, f"pdf-{change[:4]}", manager_id=fx.operator_ids["mgr"])
            deal_id, lead_id, buyer_id, eng_id = await _selected_buyer_deal(
                conn, fx, f"pdf-{change[:4]}", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            other_buyer = await fx.add_buyer(f"other-{change[:4]}", owner=rep)
            await conn.execute(
                "UPDATE buyers SET email=$1 WHERE id=$2",
                f"other-{change[:4]}-{fx.tag}@example.test", other_buyer,
            )
            provider_calls = {"n": 0}

            async def provider_send(self, **kwargs):
                provider_calls["n"] += 1
                return {"document_id": "doc_mock_should_not_send", "status": "SENT", "mock": True}

            original_build = AssignmentDispositionService._build_assignment_pdf

            async def build_then_mutate(self, rendered_html):
                # Simulate an authorized/material change racing with slow PDF
                # generation, after the earlier pre-PDF revalidation.
                if change == "permissions":
                    await self.db.execute(
                        "UPDATE operators SET can_dispatch_assignment_agreements=0 WHERE id=$1",
                        rep,
                    )
                elif change == "selected_buyer":
                    await self.db.execute(
                        "UPDATE deals SET assignment_buyer_id=$1 WHERE id=$2",
                        other_buyer, deal_id,
                    )
                elif change == "template":
                    await self.db.execute(
                        "UPDATE deal_assignment_templates SET is_active=0 WHERE organization_id=$1",
                        fx.org_id,
                    )
                elif change == "material_terms":
                    await self.db.execute(
                        "UPDATE deals SET buyer_assignment_price_cents=buyer_assignment_price_cents+500000 WHERE id=$1",
                        deal_id,
                    )
                return await original_build(self, rendered_html)

            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", provider_send)
            monkeypatch.setattr(AssignmentDispositionService, "_build_assignment_pdf", build_then_mutate)
            svc = AssignmentDispositionService(conn)
            with pytest.raises(DealWorkflowError) as exc:
                await svc.dispatch_assignment(
                    deal_id,
                    AssignmentAgreementDispatchRequest(idempotency_key=f"post-pdf-{change}"),
                    fx.user(f"pdf-{change[:4]}"),
                )
            if change == "permissions":
                assert isinstance(exc.value, DealWorkflowForbidden)
            else:
                assert isinstance(exc.value, DealWorkflowConflict)
            assert provider_calls["n"] == 0
            agreement = dict(await conn.fetchrow(
                "SELECT * FROM deal_assignment_agreements WHERE deal_id=$1", deal_id
            ))
            assert agreement["status"] == "failed"
            document = dict(await conn.fetchrow("SELECT * FROM documents WHERE id=$1", agreement["document_id"]))
            assert document["status"] == "dispatch_failed"
            assert document["documenso_document_id"] is None
            assert await _rows(
                conn,
                "SELECT 1 FROM deal_events WHERE deal_id=$1 AND event_type='assignment_document_dispatch_failed'",
                deal_id,
            )
            deal_row = dict(await conn.fetchrow("SELECT * FROM deals WHERE id=$1", deal_id))
            assert deal_row["assignment_signed_at"] is None
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    _run(run())


def test_concurrent_cross_deal_same_idempotency_key_race(monkeypatch):
    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        conn2 = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(conn, fx, "racekey", manager_id=fx.operator_ids["mgr"])
            deal1, lead1, buyer1, eng1 = await _selected_buyer_deal(
                conn, fx, "racekey1", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal1, rep)
            deal2, lead2, buyer2, eng2 = await _selected_buyer_deal(
                conn, fx, "racekey2", lead_owner=rep, opp_owner=rep, template=False,
            )
            await _assign_disposition(conn, fx, deal2, rep)
            buyer1_row = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer1))
            buyer2_row = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer2))

            arrived = 0
            both_ready = asyncio.Event()
            original_resolve = AssignmentDispositionService._resolve_dispatch_context

            async def synchronized_resolve(self, *args, **kwargs):
                nonlocal arrived
                resolved = await original_resolve(self, *args, **kwargs)
                arrived += 1
                if arrived == 2:
                    both_ready.set()
                else:
                    await both_ready.wait()
                return resolved

            provider_calls = {"n": 0}

            async def provider_send(self, *, deal, buyer, agreement_id, **kwargs):
                provider_calls["n"] += 1
                await asyncio.sleep(0.05)
                return {
                    "document_id": f"doc_mock_race_{deal['id']}",
                    "status": "SENT",
                    "mock": True,
                }

            monkeypatch.setattr(AssignmentDispositionService, "_resolve_dispatch_context", synchronized_resolve)
            monkeypatch.setattr(AssignmentDispositionService, "_send_via_provider", provider_send)
            svc_a = AssignmentDispositionService(conn)
            svc_b = AssignmentDispositionService(conn2)
            payload = AssignmentAgreementDispatchRequest(idempotency_key="org-wide-race-key")
            results = await asyncio.wait_for(
                asyncio.gather(
                    svc_a.dispatch_assignment(deal1, payload, fx.user("racekey")),
                    svc_b.dispatch_assignment(deal2, payload, fx.user("racekey")),
                    return_exceptions=True,
                ),
                timeout=15,
            )
            successes = [r for r in results if isinstance(r, dict)]
            conflicts = [r for r in results if isinstance(r, DealWorkflowConflict)]
            assert len(successes) == 1, results
            assert len(conflicts) == 1, results
            assert provider_calls["n"] == 1

            conflict_detail = str(conflicts[0].detail)
            assert buyer1_row["email"] not in conflict_detail
            assert buyer2_row["email"] not in conflict_detail
            assert buyer1_row["full_name"] not in conflict_detail
            assert buyer2_row["full_name"] not in conflict_detail
            assert "doc_mock_race_" not in conflict_detail

            agreement_rows = await _rows(
                conn,
                "SELECT * FROM deal_assignment_agreements WHERE organization_id=$1 AND idempotency_key=$2",
                fx.org_id, "org-wide-race-key",
            )
            assert len(agreement_rows) == 1
            documents = await _rows(
                conn,
                "SELECT * FROM documents WHERE organization_id=$1 AND template_key='assignment_agreement' AND lead_id IN ($2,$3)",
                fx.org_id, lead1, lead2,
            )
            assert len(documents) == 1
            # No orphan document row for the losing deal.
            loser_deal = deal2 if success_deal_matches(agreement_rows[0]["deal_id"], deal1) else deal1
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM documents WHERE lead_id=$1", lead2 if loser_deal == deal2 else lead1
            )) == 0
            assert agreement_rows[0]["status"] == "dispatched"
            assert agreement_rows[0]["provider_document_id"] == f"doc_mock_race_{agreement_rows[0]['deal_id']}"
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()
            await conn2.close()

    _run(run())


def success_deal_matches(winner_deal_id: str, deal1: str) -> bool:
    return winner_deal_id == deal1
