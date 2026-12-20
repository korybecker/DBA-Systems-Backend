"""
backend/test_buyer_distributions.py

Regression tests for buyer-facing deal terms and controlled Under Contract
blast distribution (migration 076 / Task 0.1).

Covers:
- buyer-facing asking price vs acquisition offer price separation (cents in DB)
- approval preview content: subject, body, price, recipients, attachments, missing info
- missing buyer-facing price blocks approval (never falls back to offer_price)
- original signed acquisition agreements are never auto-attached
- explicit approval of sensitive documents requires the explicit fence flag
- editing approved terms invalidates a pending send / rejects a stale preview hash
- worker dispatches the approved snapshot content + selected attachments only
- legacy queued blasts without approved terms return to review instead of sending
- joint-property distributions share one combined price across covered listings
- admin-only gating on distribution / preview / approval endpoints
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import buyers.tasks as buyer_tasks
from buyers.router import (
    approve_blast as approve_blast_route,
    get_buyer_distribution,
    preview_blast as preview_blast_route,
    update_buyer_distribution,
)
from buyers.schemas import (
    BlastApproveRequest,
    BuyerDistributionUpdateRequest,
    MISSING_BUYER_ASKING_PRICE,
    MISSING_RECIPIENTS,
    SALE_BASIS_OWNED_PROPERTY,
)
from buyers.service import (
    BuyerBlastStateError,
    BuyerDistributionValidationError,
    BuyerService,
)
from buyers.tasks import _process as process_blast_conn
from core.deps import require_admin
from test_buyers import FakeDB, _admin_user, _request, _seed_markets


def _run(coro):
    return asyncio.run(coro)


def _seed_lead(db, lead_id="lead-1", *, address="123 Main St, Nashville, TN 37201",
               org_id="org-1", offer_price_cents=15000000, kanban_stage="Under Contract"):
    db.add_lead(lead_id, org_id=org_id, address=address, kanban_stage=kanban_stage)
    db.leads[lead_id]["offer_price"] = offer_price_cents
    return db.leads[lead_id]


def _fields(data: BuyerDistributionUpdateRequest) -> dict:
    return data.model_dump(exclude_unset=True)


# ─────────────────────────────────────────────────────────────────────────────
# 1. Distribution persistence / cents / no acquisition-price fallback
# ─────────────────────────────────────────────────────────────────────────────

def test_distribution_stores_integer_cents_and_nullable_optional_fields():
    async def run():
        db = FakeDB()
        _seed_lead(db)
        service = BuyerService(db)
        req = BuyerDistributionUpdateRequest(
            buyer_asking_price=160000,
            estimated_arv=260000.50,
            estimated_renovation_cost=45000,
            buyer_earnest_money=10000,
        )
        result = await service.update_distribution(
            "lead-1", _fields(req), organization_id="org-1", actor_id="admin-1",
        )
        row = db.buyer_distributions[result["id"]]
        assert row["buyer_asking_price_cents"] == 16000000
        assert row["estimated_arv_cents"] == 26000050
        assert row["estimated_renovation_cents"] == 4500000
        assert row["buyer_earnest_money_cents"] == 1000000
        assert row["property_description"] is None
        assert row["closing_deadline"] is None
        assert row["property_information"] is None
        assert row["additional_terms"] is None
        assert row["contract_key"] == "lead-1"
        assert row["sale_basis"] == "assignable_contract"
        # Acquisition price untouched and never copied into buyer price.
        assert db.leads["lead-1"]["offer_price"] == 15000000
        assert result["buyer_asking_price"] == 160000.0
        assert result["buyer_asking_price_cents"] == 16000000
        assert result["lead_ids"] == ["lead-1"]

    _run(run())


def test_missing_buyer_price_prevents_approval_and_never_uses_offer_price():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db, offer_price_cents=15000000)
        service = BuyerService(db)
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")

        # enqueue created a blank distribution (no asking price copied).
        dist = next(iter(db.buyer_distributions.values()))
        assert dist["buyer_asking_price_cents"] is None
        assert dist["lead_id"] == "lead-1"

        preview = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert preview["missing_required_fields"] == [MISSING_BUYER_ASKING_PRICE]
        assert preview["can_approve"] is False
        assert preview["buyer_asking_price"] is None
        assert preview["recipient_count"] == 2
        # Never silently substitute the $150,000 acquisition price.
        assert "$150,000" not in preview["subject"]
        assert "$150,000" not in preview["html_body"]
        assert "Asking price not set" in preview["subject"]
        assert "Asking price not set" in preview["html_body"]

        with pytest.raises(BuyerBlastStateError) as exc:
            await service.approve_blast(queued["blast_id"], organization_id="org-1")
        assert "buyer-facing asking price" in str(exc.value)

        # Save the approved $160,000 buyer-facing price -> approvable.
        await service.update_distribution(
            "lead-1", {"buyer_asking_price": 16000000}, organization_id="org-1",
        )
        preview2 = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert preview2["missing_required_fields"] == []
        assert preview2["can_approve"] is True
        assert preview2["buyer_asking_price"] == 160000.0
        assert preview2["buyer_asking_price_display"] == "$160,000"
        assert "$160,000" in preview2["subject"]
        assert "$160,000" in preview2["html_body"]
        assert "$150,000" not in preview2["html_body"]

        approved = await service.approve_blast(queued["blast_id"], organization_id="org-1")
        assert approved["status"] == "pending"
        row = db.blast_queue[queued["blast_id"]]
        assert row["status"] == "pending"
        assert row["buyer_asking_price_cents"] == 16000000
        assert "$160,000" in row["subject"]
        assert "$160,000" in row["html_body"]
        snapshot = json.loads(row["snapshot_json"])
        assert snapshot["buyer_asking_price_cents"] == 16000000
        assert snapshot["addresses"] == ["123 Main St, Nashville, TN 37201"]

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 2. Approval preview completeness + configurable disclosures
# ─────────────────────────────────────────────────────────────────────────────

def test_preview_shows_exact_content_recipients_attachments_and_missing_info():
    async def run():
        db = FakeDB()
        _seed_markets(db)  # 3 buyers in TN/Nashville ranges -> 1 matches Nashville
        _seed_lead(db)
        db.add_document(
            "doc-buyer", lead_id="lead-1", kind="draft",
            title="Buyer Property Packet", pdf_storage_key="buyer-packet.pdf",
            template_key="buyer_flyer", status="completed",
        )
        service = BuyerService(db)
        saved = await service.update_distribution(
            "lead-1",
            {
                "buyer_asking_price": 16000000,
                "property_description": "3BR/2BA brick ranch with detached garage.",
                "estimated_arv": 24000000,
                "estimated_renovation_cost": 3500000,
                "buyer_earnest_money": 500000,
                "closing_deadline": "Close within 21 days of assignment.",
                "property_information": "Tenant occupied; survey available.",
                "additional_terms": "Buyer pays all closing costs and assignment fee.",
                "sale_basis": SALE_BASIS_OWNED_PROPERTY,
                "approved_document_ids": ["doc-buyer"],
            },
            organization_id="org-1",
            actor_id="admin-1",
        )
        assert saved["effective_disclosure"].startswith("Driven By Assets owns this property")
        assert len(saved["approved_documents"]) == 1
        assert saved["approved_documents"][0]["filename"] == "Buyer Property Packet.pdf"
        assert saved["approved_documents"][0]["is_sensitive"] is False
        assert saved["available_documents"][0]["has_pdf"] is True

        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        preview = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert preview["missing_required_fields"] == []
        assert preview["can_approve"] is True
        assert preview["recipient_count"] == 2
        assert preview["subject"].startswith("New Deal Under Contract in Nashville, TN")
        assert "$160,000" in preview["subject"]
        body = preview["html_body"]
        for expected in (
            "3BR/2BA brick ranch with detached garage.",
            "$240,000", "$35,000", "$5,000",
            "Close within 21 days of assignment.",
            "Tenant occupied; survey available.",
            "Buyer pays all closing costs and assignment fee.",
            "Driven By Assets owns this property",
        ):
            assert expected in body
        assert preview["buyer_asking_price_display"] == "$160,000"
        assert preview["selected_attachments"] == [{
            "document_id": "doc-buyer",
            "title": "Buyer Property Packet",
            "filename": "Buyer Property Packet.pdf",
            "is_sensitive": False,
        }]
        assert preview["preview_hash"]
        assert preview["distribution"]["id"] == saved["id"]
        # Money remains integer cents in DB after schema dollar conversion.
        row = db.buyer_distributions[saved["id"]]
        assert row["estimated_arv_cents"] == 24000000
        assert row["estimated_renovation_cents"] == 3500000
        assert row["buyer_earnest_money_cents"] == 500000

        # Assignable-interest default disclosure when no custom text is set.
        await service.update_distribution(
            "lead-1",
            {"sale_basis": "assignable_contract", "disclosure_text": None},
            organization_id="org-1",
        )
        saved2 = await service.get_distribution_for_lead("lead-1", organization_id="org-1")
        assert "assignable contractual interest" in saved2["effective_disclosure"]
        assert "not selling property owned" in saved2["effective_disclosure"]

    _run(run())


def test_recipients_missing_is_reported_in_preview():
    async def run():
        db = FakeDB()
        _seed_lead(db)
        db.add_distribution("dist-1", lead_id="lead-1", buyer_asking_price_cents=16000000)
        service = BuyerService(db)
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        assert queued["recipient_count"] == 0
        preview = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert preview["missing_required_fields"] == [MISSING_RECIPIENTS]
        assert preview["can_approve"] is False
        assert preview["recipient_count"] == 0
        with pytest.raises(BuyerBlastStateError):
            await service.approve_blast(queued["blast_id"], organization_id="org-1")

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. Attachment restrictions
# ─────────────────────────────────────────────────────────────────────────────

def test_original_signed_acquisition_agreement_is_not_automatically_attached():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        db.add_document(
            "doc-signed", lead_id="lead-1", kind="envelope",
            title="Executed Purchase Agreement", template_key="cash_purchase_agreement",
            status="completed", pdf_storage_key="signed-agreement.pdf",
        )
        service = BuyerService(db)
        # enqueue resolves the signed envelope as the contract association only.
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        dist = next(iter(db.buyer_distributions.values()))
        assert dist["contract_document_id"] == "doc-signed"
        assert dist["buyer_asking_price_cents"] is None

        await service.update_distribution(
            "lead-1", {"buyer_asking_price": 16000000}, organization_id="org-1",
        )
        preview = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert preview["selected_attachments"] == []
        assert "signed-agreement.pdf" not in preview["html_body"]
        assert "attached" not in preview["html_body"].lower()

        await service.approve_blast(queued["blast_id"], organization_id="org-1")
        snapshot = json.loads(db.blast_queue[queued["blast_id"]]["snapshot_json"])
        assert snapshot["attachments"] == []
        assert db.blast_queue[queued["blast_id"]]["attachments_json"] == "[]"

    _run(run())


def test_sensitive_document_requires_explicit_authorization():
    async def run():
        db = FakeDB()
        _seed_lead(db)
        db.add_document(
            "doc-signed", lead_id="lead-1", kind="envelope",
            title="Executed Purchase Agreement", status="completed",
            pdf_storage_key="signed-agreement.pdf",
        )
        service = BuyerService(db)
        with pytest.raises(BuyerDistributionValidationError) as exc:
            await service.update_distribution(
                "lead-1",
                {"buyer_asking_price": 16000000, "approved_document_ids": ["doc-signed"]},
                organization_id="org-1",
            )
        assert "restricted" in str(exc.value).lower()

        saved = await service.update_distribution(
            "lead-1",
            {
                "approved_document_ids": ["doc-signed"],
                "allow_sensitive_documents": True,
            },
            organization_id="org-1",
            actor_id="admin-1",
        )
        assert saved["approved_documents"][0]["is_sensitive"] is True
        assert saved["approved_documents"][0]["approved_by"] == "admin-1"

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Snapshot integrity, invalidation, stale preview hash
# ─────────────────────────────────────────────────────────────────────────────

def test_editing_approved_terms_invalidates_pending_blast_and_rejects_stale_hash():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1", {"buyer_asking_price": 16000000}, organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        first_preview = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        old_hash = first_preview["preview_hash"]
        assert "$160,000" in first_preview["html_body"]

        # Edit terms before approving: old preview hash is stale.
        await service.update_distribution(
            "lead-1", {"buyer_asking_price": 17000000}, organization_id="org-1",
        )
        with pytest.raises(BuyerBlastStateError) as exc:
            await service.approve_blast(
                queued["blast_id"], organization_id="org-1", preview_hash=old_hash,
            )
        assert "changed since this preview" in str(exc.value)

        fresh = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert fresh["preview_hash"] != old_hash
        assert "$170,000" in fresh["html_body"]
        approved = await service.approve_blast(
            queued["blast_id"], organization_id="org-1",
            preview_hash=fresh["preview_hash"], actor_id="admin-42",
        )
        assert approved["status"] == "pending"
        row = db.blast_queue[queued["blast_id"]]
        snapshot = json.loads(row["snapshot_json"])
        assert snapshot["buyer_asking_price_cents"] == 17000000
        assert row["approved_by"] == "admin-42"
        assert row["preview_hash"] == fresh["preview_hash"]

        # Editing approved material after approval invalidates the pending send.
        await service.update_distribution(
            "lead-1", {"buyer_asking_price": 18000000}, organization_id="org-1",
        )
        row = db.blast_queue[queued["blast_id"]]
        assert row["status"] == "awaiting_approval"
        assert row["snapshot_json"] is None
        assert row["subject"] is None
        assert row["buyer_asking_price_cents"] is None
        assert "review" in (row["error"] or "").lower()
        assert db.buyer_distributions[next(iter(db.buyer_distributions))]["version"] == 3
        preview_after = await service.preview_blast(queued["blast_id"], organization_id="org-1")
        assert "$180,000" in preview_after["html_body"]
        assert preview_after["can_approve"] is True

    _run(run())


def test_enqueue_blast_enforces_org_scope_and_matches_in_lead_org():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        service = BuyerService(db)

        # A tenant admin from another org cannot queue a blast for this lead.
        assert await service.enqueue_blast("lead-1", organization_id="org-2") is None
        assert db.blast_queue == {}

        # Platform scope (organization_id=None) matches buyers in the lead's org,
        # never buyers belonging to another organization.
        queued = await service.enqueue_blast("lead-1", organization_id=None)
        assert queued is not None
        emails = {r["email"] for r in db.blast_recipients.values()}
        assert emails == {"nash@example.com", "tn@example.com"}
        assert "other@example.com" not in emails

    _run(run())


def test_noop_save_does_not_invalidate_approved_blast():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1",
            {"buyer_asking_price": 16000000, "property_description": "Nice"},
            organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        await service.approve_blast(queued["blast_id"], organization_id="org-1")
        before = db.buyer_distributions[next(iter(db.buyer_distributions))]["version"]
        await service.update_distribution(
            "lead-1",
            {"buyer_asking_price": 16000000, "property_description": "Nice"},
            organization_id="org-1",
        )
        assert db.blast_queue[queued["blast_id"]]["status"] == "pending"
        assert db.buyer_distributions[next(iter(db.buyer_distributions))]["version"] == before

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. Legacy queued blast safety + worker snapshot dispatch
# ─────────────────────────────────────────────────────────────────────────────

class WorkerDB(FakeDB):
    """FakeDB extended with the blast-worker SQL shapes."""

    def __init__(self):
        super().__init__()
        self.worker_sends = []

    async def execute(self, query, *params):
        q = self._normalize(query)
        if "SET status = 'in_progress', started_at = $2" in q:
            row = self.blast_queue.get(params[0])
            if not row or row["status"] != "pending":
                return "UPDATE 0"
            row["status"] = "in_progress"
            row["started_at"] = params[1]
            return "UPDATE 1"
        if "SET status = 'awaiting_approval', started_at = NULL" in q:
            row = self.blast_queue.get(params[0])
            if not row:
                return "UPDATE 0"
            row["status"] = "awaiting_approval"
            row["started_at"] = None
            row["error"] = "Buyer-facing terms must be reviewed and approved before sending"
            return "UPDATE 1"
        if "UPDATE blast_recipients SET status = 'sent'" in q:
            row = self.blast_recipients.get(params[0])
            if row:
                row["status"] = "sent"
                row["sent_at"] = params[1]
            return "UPDATE 1"
        if "UPDATE blast_recipients SET status = 'failed'" in q:
            row = self.blast_recipients.get(params[0])
            if row:
                row["status"] = "failed"
                row["error"] = params[1]
            return "UPDATE 1"
        if "UPDATE blast_recipients SET status = 'suppressed'" in q:
            row = self.blast_recipients.get(params[0])
            if row:
                row["status"] = "suppressed"
                row["suppressed_at"] = params[1]
                row["suppressed_reason"] = params[2]
                row["suppressed_source"] = params[3]
                row["error"] = params[4]
            return "UPDATE 1"
        if "SET status = $2, sent_count = $3, failed_count = $4" in q:
            row = self.blast_queue.get(params[0])
            if row:
                row["status"] = params[1]
                row["sent_count"] = params[2]
                row["failed_count"] = params[3]
                row["suppressed_count"] = params[4]
                row["completed_at"] = params[5]
            return "UPDATE 1"
        if "SET status = $2, sent_count = $3, completed_at = $4" in q:
            row = self.blast_queue.get(params[0])
            if row:
                row["status"] = params[1]
                row["sent_count"] = params[2]
                row["completed_at"] = params[3]
            return "UPDATE 1"
        if "SET status = 'failed', completed_at = $2, error = $3" in q:
            row = self.blast_queue.get(params[0])
            if row:
                row["status"] = "failed"
                row["completed_at"] = params[1]
                row["error"] = params[2]
            return "UPDATE 1"
        return await super().execute(query, *params)

    async def fetch(self, query, *params):
        q = self._normalize(query)
        if "FROM blast_recipients r" in q and "JOIN buyers b" in q:
            # blast_recipients has no `name` column — the recipients query must
            # only select columns that exist on the real Postgres schema.
            assert "r.name" not in q, "blast_recipients has no name column"
            out = []
            for r in self.blast_recipients.values():
                if r["blast_id"] != params[0]:
                    continue
                buyer = self.buyers.get(r["buyer_id"])
                out.append({
                    "id": r["id"], "buyer_id": r["buyer_id"], "email": r["email"],
                    "name": r.get("name"),
                    "buyer_organization_id": (buyer or {}).get("organization_id"),
                    "buyer_do_not_contact": (buyer or {}).get("do_not_contact", 0),
                    "buyer_email_subscribed": (buyer or {}).get("email_subscribed", 1),
                    "buyer_deleted_at": (buyer or {}).get("deleted_at"),
                })
            return out
        return await super().fetch(query, *params)


class _FakeStorage:
    def __init__(self, objects):
        self.objects = objects
        self.keys_requested = []

    async def get_object(self, key):
        self.keys_requested.append(key)
        if key not in self.objects:
            raise AssertionError(f"Unexpected attachment fetch: {key}")
        return self.objects[key]


class _FakeResend:
    def __init__(self):
        self.calls = []

    async def send_html(self, **kwargs):
        self.calls.append(kwargs)
        return {"id": "email-1"}


def _make_worker_db():
    db = WorkerDB()
    _seed_markets(db)
    _seed_lead(db)
    return db


def test_worker_dispatches_approved_snapshot_and_only_selected_attachments(monkeypatch):
    async def run():
        db = _make_worker_db()
        db.add_document(
            "doc-buyer", lead_id="lead-1", kind="draft",
            title="Buyer Packet", status="completed", pdf_storage_key="buyer-packet.pdf",
        )
        db.add_document(
            "doc-signed", lead_id="lead-1", kind="envelope",
            title="Executed Purchase Agreement", status="completed",
            pdf_storage_key="signed-agreement.pdf",
        )
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1",
            {
                "buyer_asking_price": 16000000,
                "property_description": "Approved description",
                "approved_document_ids": ["doc-buyer"],
            },
            organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        await service.approve_blast(queued["blast_id"], organization_id="org-1")

        # Simulate subsequent DB drift: approved snapshot must still dispatch.
        dist_id = next(iter(db.buyer_distributions))
        db.buyer_distributions[dist_id]["buyer_asking_price_cents"] = 19000000
        db.buyer_distributions[dist_id]["property_description"] = "Unapproved changed description"

        storage = _FakeStorage({"buyer-packet.pdf": b"%PDF buyer"})
        resend = _FakeResend()
        monkeypatch.setattr(buyer_tasks, "_storage", lambda: storage)
        monkeypatch.setattr(buyer_tasks, "_resend", lambda: resend)

        await process_blast_conn(queued["blast_id"], conn=db)

        assert storage.keys_requested == ["buyer-packet.pdf"]
        assert len(resend.calls) == 2
        call = resend.calls[0]
        assert {c["to_email"] for c in resend.calls} == {"nash@example.com", "tn@example.com"}
        assert "$160,000" in call["subject"]
        assert "$160,000" in call["html_body"]
        assert "$190,000" not in call["html_body"]
        assert "Unapproved changed description" not in call["html_body"]
        assert "Approved description" in call["html_body"]
        assert "$150,000" not in call["html_body"]
        assert call["attachments"] and len(call["attachments"]) == 1
        assert call["attachments"][0]["filename"] == "Buyer Packet.pdf"
        assert db.blast_queue[queued["blast_id"]]["status"] == "completed"
        assert db.blast_queue[queued["blast_id"]]["sent_count"] == 2
        assert db.leads["lead-1"]["kanban_stage"] == "Sent to Buyers"

    _run(run())


def test_legacy_awaiting_blast_requires_terms_review_and_blocks_approval():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        db.add_blast("blast-legacy", lead_id="lead-1", org_id="org-1",
                     status="awaiting_approval")
        db.blast_queue["blast-legacy"]["recipient_count"] = 1
        service = BuyerService(db)

        preview = await service.preview_blast("blast-legacy", organization_id="org-1")
        assert preview["missing_required_fields"] == [MISSING_BUYER_ASKING_PRICE]
        assert preview["can_approve"] is False
        assert "$150,000" not in preview["html_body"]
        with pytest.raises(BuyerBlastStateError):
            await service.approve_blast("blast-legacy", organization_id="org-1")

    _run(run())


def test_legacy_pending_blast_without_snapshot_returns_to_review_not_send(monkeypatch):
    async def run():
        db = WorkerDB()
        _seed_markets(db)
        _seed_lead(db)
        db.add_blast("blast-legacy", lead_id="lead-1", org_id="org-1", status="pending")
        db.blast_queue["blast-legacy"]["recipient_count"] = 1

        storage = _FakeStorage({})
        resend = _FakeResend()
        monkeypatch.setattr(buyer_tasks, "_storage", lambda: storage)
        monkeypatch.setattr(buyer_tasks, "_resend", lambda: resend)

        await process_blast_conn("blast-legacy", conn=db)

        assert resend.calls == []
        row = db.blast_queue["blast-legacy"]
        assert row["status"] == "awaiting_approval"
        assert row["started_at"] is None
        assert "reviewed and approved" in row["error"]

    _run(run())


def test_worker_aborts_instead_of_sending_without_approved_attachment(monkeypatch):
    async def run():
        db = _make_worker_db()
        db.add_document(
            "doc-buyer", lead_id="lead-1", kind="draft",
            title="Buyer Packet", status="completed", pdf_storage_key="buyer-packet.pdf",
        )
        service = BuyerService(db)
        await service.update_distribution(
            "lead-1",
            {"buyer_asking_price": 16000000, "approved_document_ids": ["doc-buyer"]},
            organization_id="org-1",
        )
        queued = await service.enqueue_blast("lead-1", organization_id="org-1")
        await service.approve_blast(queued["blast_id"], organization_id="org-1")

        storage = _FakeStorage({})  # approved attachment missing
        resend = _FakeResend()
        monkeypatch.setattr(buyer_tasks, "_storage", lambda: storage)
        monkeypatch.setattr(buyer_tasks, "_resend", lambda: resend)

        await process_blast_conn(queued["blast_id"], conn=db)

        assert resend.calls == []
        row = db.blast_queue[queued["blast_id"]]
        assert row["status"] == "failed"
        assert "Buyer Packet.pdf" in row["error"]

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 6. Joint-property agreements share one combined price
# ─────────────────────────────────────────────────────────────────────────────

def test_joint_property_distribution_shared_combined_price_not_duplicated():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db, "lead-1", address="1 A St, Nashville, TN 37201")
        _seed_lead(db, "lead-2", address="2 B St, Nashville, TN 37201")
        service = BuyerService(db)

        saved = await service.update_distribution(
            "lead-1",
            {
                "lead_ids": ["lead-1", "lead-2"],
                "buyer_asking_price": 30000000,  # cents = $300,000 combined
                "property_description": "Two-property package under one agreement.",
            },
            organization_id="org-1",
        )
        assert saved["lead_ids"] == ["lead-1", "lead-2"]
        assert saved["contract_key"] == "lead-1|lead-2"
        assert len(db.buyer_distributions) == 1

        # Lookup via the secondary lead returns the same shared record.
        via_second = await service.get_distribution_for_lead("lead-2", organization_id="org-1")
        assert via_second["id"] == saved["id"]
        assert via_second["buyer_asking_price"] == 300000.0

        # Updating from the secondary lead without lead_ids preserves coverage
        # and updates the same record instead of creating a duplicate.
        updated = await service.update_distribution(
            "lead-2", {"buyer_asking_price": 31000000}, organization_id="org-1",
        )
        assert updated["id"] == saved["id"]
        assert updated["lead_ids"] == ["lead-1", "lead-2"]
        assert len(db.buyer_distributions) == 1

        # Enqueuing blasts for either lead reuses the shared distribution.
        q1 = await service.enqueue_blast("lead-1", organization_id="org-1")
        q2 = await service.enqueue_blast("lead-2", organization_id="org-1")
        dist_id = saved["id"]
        assert db.blast_queue[q1["blast_id"]]["distribution_id"] == dist_id
        assert db.blast_queue[q2["blast_id"]]["distribution_id"] == dist_id
        assert len(db.buyer_distributions) == 1

        preview = await service.preview_blast(q2["blast_id"], organization_id="org-1")
        assert preview["lead_addresses"] == [
            "1 A St, Nashville, TN 37201", "2 B St, Nashville, TN 37201",
        ]
        # Combined asking price appears once (not once per covered address).
        assert preview["html_body"].count("$310,000") == 1
        assert preview["buyer_asking_price_display"] == "$310,000"
        assert "Two-property package under one agreement." in preview["html_body"]

    _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 7. Router / authorization / RFC 7807
# ─────────────────────────────────────────────────────────────────────────────

def test_employee_cannot_access_distribution_preview_or_approval_routes():
    from buyers.router import router
    from core.deps import ROLE_ADMIN

    def _has_admin_dependency(route) -> bool:
        deps = getattr(route, "dependant", None)
        if deps is None:
            return False
        return any(
            getattr(dep.call, "__name__", "") == "require_admin"
            for dep in deps.dependencies
        )

    protected = {
        ("GET", "/api/buyers/distributions/{lead_id}"),
        ("PUT", "/api/buyers/distributions/{lead_id}"),
        ("GET", "/api/buyers/blasts/{blast_id}/preview"),
        ("POST", "/api/buyers/blasts/{blast_id}/approve"),
    }
    seen = set()
    for route in router.routes:
        path = getattr(route, "path", None)
        methods = getattr(route, "methods", set()) or set()
        for method in methods:
            if (method, path) in protected:
                seen.add((method, path))
                assert _has_admin_dependency(route), f"{method} {path} must require admin"
    assert seen == protected

    async def run():
        request = SimpleNamespace(url=SimpleNamespace(path="/api/buyers/blasts/x/approve"))
        employee = {"role": "employee", "organization_id": "org-1", "sub": "emp"}
        with pytest.raises(HTTPException) as exc:
            await require_admin(request, current_user=employee)
        assert exc.value.status_code == 403
        assert exc.value.detail["type"] == "https://dba-system.example.com/errors/forbidden"
        # Admin passes.
        admin = await require_admin(request, current_user={"role": ROLE_ADMIN})
        assert admin["role"] == ROLE_ADMIN

    _run(run())


def test_distribution_and_preview_router_shapes_and_stale_approval_409():
    async def run():
        db = FakeDB()
        _seed_markets(db)
        _seed_lead(db)
        request = _request(db)

        missing = await get_buyer_distribution(request, "lead-1", current_user=_admin_user())
        assert missing is None

        saved = await update_buyer_distribution(
            request, "lead-1",
            BuyerDistributionUpdateRequest(buyer_asking_price=160000),
            current_user=_admin_user(),
        )
        assert saved.buyer_asking_price == 160000.0

        queued = await BuyerService(db).enqueue_blast("lead-1", organization_id="org-1")
        preview = await preview_blast_route(request, queued["blast_id"], current_user=_admin_user())
        assert preview.buyer_asking_price == 160000.0
        assert preview.recipient_count == 2
        assert preview.can_approve is True

        # Stale preview hash -> RFC 7807 409.
        try:
            await approve_blast_route(
                request, queued["blast_id"], background_tasks=None,
                data=BlastApproveRequest(preview_hash="stale-hash"),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as exc:
            assert exc.status_code == 409
            assert exc.detail["type"] == "https://dba-system.example.com/errors/conflict"
            assert "changed since this preview" in exc.detail["detail"]

        # Validation errors from document selection surface as RFC 7807 422.
        db.add_document("doc-signed", lead_id="lead-1", kind="envelope",
                        title="Signed", status="completed", pdf_storage_key="s.pdf")
        try:
            await update_buyer_distribution(
                request, "lead-1",
                BuyerDistributionUpdateRequest(approved_document_ids=["doc-signed"]),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as exc:
            assert exc.status_code == 422
            assert exc.detail["type"] == "https://dba-system.example.com/errors/validation-error"

        # Unknown lead -> 404 RFC 7807.
        try:
            await update_buyer_distribution(
                request, "nope",
                BuyerDistributionUpdateRequest(buyer_asking_price=1),
                current_user=_admin_user(),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as exc:
            assert exc.status_code == 404
            assert exc.detail["type"] == "https://dba-system.example.com/errors/not-found"

    _run(run())


def test_migration_076_defines_distribution_tables_and_blast_snapshot_columns():
    from db.migrations import __path__  # noqa: F401
    import importlib

    migration = importlib.import_module("db.migrations.076_buyer_distributions")
    assert migration.MIGRATION_VERSION == 76
    sql = "\n".join(migration.get_migration_sql())
    for fragment in (
        "CREATE TABLE IF NOT EXISTS buyer_distributions",
        "buyer_asking_price_cents INTEGER",
        "estimated_arv_cents INTEGER",
        "estimated_renovation_cents INTEGER",
        "buyer_earnest_money_cents INTEGER",
        "CREATE TABLE IF NOT EXISTS buyer_distribution_leads",
        "CREATE TABLE IF NOT EXISTS buyer_distribution_documents",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS snapshot_json TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS preview_hash TEXT",
        "ALTER TABLE blast_queue ADD COLUMN IF NOT EXISTS approved_by TEXT",
    ):
        assert fragment in sql
