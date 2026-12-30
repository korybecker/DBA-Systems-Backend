"""Native WeasyPrint PDF verification for Phase 5D assignment agreements.

Unlike the main Phase 5D suites (which stub PDF generation for CI portability),
this test exercises the real WeasyPrint/Pango stack whenever native libraries
are available, and verifies the rendered PDF through the mocked provider
dispatch boundary. It is skipped only when WeasyPrint cannot load native
libraries on the test host.
"""

from __future__ import annotations

import asyncio
import os
import sys

import pytest

from deal_workflow.assignment_service import AssignmentDispositionService
from deal_workflow.schemas import AssignmentAgreementDispatchRequest
from loi.generator import LOIGenerator
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_assignments_db import (
    SIGNATORY_NAME,
    TEMPLATE_HTML,
    _assign_disposition,
    _cleanup_deal_rows,
    _ensure_118_constraint,
    _make_actor,
    _patch_mock_provider,
    _selected_buyer_deal,
)


def _require_native_weasyprint():
    if os.name == "nt" and not os.getenv("WEASYPRINT_DLL_DIRECTORIES"):
        candidate = r"C:\msys64\ucrt64\bin"
        if os.path.isdir(candidate):
            os.environ["WEASYPRINT_DLL_DIRECTORIES"] = candidate
    # Earlier-collected test modules may install a bare sys.modules stub for
    # WeasyPrint on hosts without native libs. Replace it with the real module
    # for this verification, then restore it afterward for the other tests.
    previous = sys.modules.get("weasyprint")
    if previous is not None and getattr(previous, "__file__", None) is None:
        del sys.modules["weasyprint"]
    try:
        from weasyprint import HTML
        probe = HTML(string="<p>DBA WeasyPrint native probe</p>").write_pdf()
    except Exception as exc:  # native libraries unavailable on this host
        if previous is not None:
            sys.modules["weasyprint"] = previous
        pytest.skip(f"WeasyPrint native rendering unavailable: {exc}")
    assert probe.startswith(b"%PDF-")
    return previous


def _restore_weasyprint(previous) -> None:
    if previous is None:
        sys.modules.pop("weasyprint", None)
    else:
        sys.modules["weasyprint"] = previous


def test_native_assignment_pdf_and_mocked_dispatch(monkeypatch):
    previous_weasyprint = _require_native_weasyprint()
    try:
        _run_native_assignment_pdf_test(monkeypatch)
    finally:
        _restore_weasyprint(previous_weasyprint)


def _run_native_assignment_pdf_test(monkeypatch):
    import pymupdf

    monkeypatch.setenv("PHASE5D_ENABLED", "true")
    _patch_mock_provider(monkeypatch)

    async def run():
        conn = await _connect()
        await _ensure_118_constraint(conn)
        fx = await Fixture(conn).setup()
        try:
            rep = await _make_actor(
                conn, fx, "nativepdf", manager_id=fx.operator_ids["mgr"]
            )
            deal_id, lead_id, buyer_id, _engagement_id = await _selected_buyer_deal(
                conn, fx, "nativepdf", lead_owner=rep, opp_owner=rep,
            )
            await _assign_disposition(conn, fx, deal_id, rep)
            svc = AssignmentDispositionService(conn)
            user = fx.user("nativepdf")
            buyer = dict(await conn.fetchrow("SELECT * FROM buyers WHERE id=$1", buyer_id))
            lead_address = await conn.fetchval(
                "SELECT address FROM leads WHERE id=$1", lead_id
            )

            rendered = (
                TEMPLATE_HTML.replace("{{property_address}}", str(lead_address or ""))
                .replace("{{buyer_name}}", str(buyer.get("full_name") or ""))
                .replace("{{assignor_name}}", SIGNATORY_NAME)
                .replace("{{acquisition_price}}", "$100,000.00")
                .replace("{{buyer_assignment_price}}", "$150,000.00")
            )
            pdf_bytes, positions = await svc._build_assignment_pdf(rendered)
            assert pdf_bytes.startswith(b"%PDF-")
            assert "{{signature, r1}}" in positions and positions["{{signature, r1}}"]
            assert "{{signature, r2}}" in positions and positions["{{signature, r2}}"]
            with pymupdf.open(stream=pdf_bytes, filetype="pdf") as pdf:
                assert pdf.page_count >= 1
                text = "\n".join(page.get_text() for page in pdf)
            assert str(lead_address) in text
            assert str(buyer.get("full_name") or "") in text
            assert SIGNATORY_NAME in text
            assert "$100,000.00" in text
            assert "$150,000.00" in text

            real_generate = LOIGenerator.generate_pdf_bytes
            captured = {}

            def spy_generate(self, html_content: str) -> bytes:
                data = real_generate(self, html_content)
                captured["pdf"] = data
                return data

            monkeypatch.setattr(LOIGenerator, "generate_pdf_bytes", spy_generate)

            sent = await svc.dispatch_assignment(
                deal_id,
                AssignmentAgreementDispatchRequest(idempotency_key="native-pdf-key"),
                user,
            )
            assert sent["mock"] is True
            assert sent["agreement"]["status"] == "dispatched"
            assert captured["pdf"].startswith(b"%PDF-")
            with pymupdf.open(stream=captured["pdf"], filetype="pdf") as pdf:
                assert pdf.page_count >= 1
                assert pdf[0].get_text().strip()
            extracted = LOIGenerator().extract_placeholder_positions(captured["pdf"])
            assert "{{signature, r1}}" in extracted and extracted["{{signature, r1}}"]
            assert "{{signature, r2}}" in extracted and extracted["{{signature, r2}}"]
        finally:
            await _cleanup_deal_rows(conn, fx)
            await fx.cleanup()
            await conn.close()

    asyncio.run(run())
