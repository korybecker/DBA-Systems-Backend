"""
backend/documents/schemas.py

Pydantic v2 models for the document library (Phase 1).

Documents: single registry covering both draft-dispatch PDFs (Resend) and
official Documenso envelopes. Read-only for non-admins in Phase 1; writes
happen through the offer/LOI vertical slices only. Phase 2 opens template
CRUD.

Per SYSTEM_DESIGN.md: money is dollars on the wire, cents in the DB;
timestamps are ISO 8601 TEXT; IDs are UUID TEXT.
"""

from __future__ import annotations

from typing import Optional, Any

from pydantic import BaseModel, Field


# ── Vocabulary mirrors ─────────────────────────────────────────────────
# These mirror the DB CHECK constraints created by migration 015 and the
# template names in loi/generator.py. Keep them in sync when adding a new
# contract type.
VALID_DOCUMENT_KINDS = frozenset({"draft", "envelope"})
VALID_DOCUMENT_STATUSES = frozenset({
    "queued", "dispatching", "dispatch_failed", "dispatch_uncertain",
    "draft_sent", "sent", "viewed", "completed", "declined", "expired", "voided",
})
VALID_TEMPLATE_KEYS = frozenset({
    "dts_purchase_agreement",
    "agent_purchase_agreement",
    "creative_agent_agreement",
    "novation_agreement",
    "subject_to_agreement",
    "cash_purchase_agreement",
})
VALID_DOCUMENT_EVENT_TYPES = frozenset({
    "created", "dispatch_started", "dispatch_failed", "dispatch_uncertain",
    "dispatch_reconciled", "draft_sent", "sent", "viewed",
    "signed", "completed", "declined", "expired", "voided", "webhook",
})

# Contract archive vocabulary: maps a documents.template_key to the deal-type
# slug used in the R2 archival key and signed filename —
#   organizations/{org_id}/leads/{lead_id}/contracts/signed_purchase_agreement_{deal_type}.pdf
# deal_type is DTS (direct-to-seller), DTA (through listing agent), creative
# (seller-financing agent deal), novation (renovate/flip agent deal), or
# subto (subject-to existing financing, either flow). The legacy cash LOI path
# shares the DTS template family, so it falls back to 'dts'.
# Mirror: backend/documenso/service.py (archive step) — update together.
TEMPLATE_KEY_TO_DEAL_TYPE: dict[str, str] = {
    "dts_purchase_agreement": "dts",
    "agent_purchase_agreement": "dta",
    "creative_agent_agreement": "creative",
    "novation_agreement": "novation",
    "subject_to_agreement": "subto",
    "cash_purchase_agreement": "dts",
}


class ContractTemplateUpdateRequest(BaseModel):
    """Patch body for per-org contract defaults (ADMIN only, Phase 2)."""

    label: Optional[str] = Field(None, min_length=1, description="Display label for this template")
    earnest_money: Optional[float] = Field(None, ge=0, description="Default earnest money in dollars")
    closing_days: Optional[int] = Field(None, ge=1, le=365, description="Default closing window in days")
    due_diligence_days: Optional[int] = Field(None, ge=1, le=90, description="Default due-diligence window in days")
    flip_days: Optional[int] = Field(None, ge=1, le=365, description="Default flip window for novation")


# ── Responses ──────────────────────────────────────────────────────────

class DocumentEventResponse(BaseModel):
    """One row from document_events (audit trail)."""

    id: str
    document_id: str
    event_type: str
    actor: Optional[str] = None
    meta_json: Optional[str] = None
    created_at: str


class DocumentResponse(BaseModel):
    """One row from documents, scoped to the caller's organization."""

    id: str
    organization_id: Optional[str] = None
    lead_id: Optional[str] = None
    agent_id: Optional[str] = None
    kind: str
    template_key: str
    title: str
    status: str
    documenso_document_id: Optional[str] = None
    pdf_storage_key: Optional[str] = None
    created_by: Optional[str] = None
    payload_json: Optional[str] = None
    recipient_json: Optional[str] = None
    created_at: str
    updated_at: str
    viewed_at: Optional[str] = None
    completed_at: Optional[str] = None
    deleted_at: Optional[str] = None


class DocumentListResponse(BaseModel):
    """Paginated documents response — same envelope as LeadListResponse."""

    items: list[DocumentResponse]
    total: int
    page: int
    per_page: int
    pages: int


class DocumentTimelineResponse(BaseModel):
    """Document + ordered events for the lead-detail history section."""

    document: DocumentResponse
    events: list[DocumentEventResponse]


class LeadDocumentsResponse(BaseModel):
    """Documents + timeline for a single lead (lead-detail history)."""

    items: list[DocumentResponse]
    timelines: dict[str, list[DocumentEventResponse]]


class RecentDocumentsResponse(BaseModel):
    """Compact recent-documents payload for the dashboard widget."""

    items: list[DocumentResponse]
    total: int


class ContractTemplateResponse(BaseModel):
    """One contract template row (read-only in Phase 1)."""

    id: str
    organization_id: Optional[str] = None
    template_key: str
    label: str
    version: int
    defaults_json: Optional[str] = None
    config_json: Optional[str] = None
    is_active: bool = True
    created_at: str
    updated_at: str


class ContractTemplateListResponse(BaseModel):
    items: list[ContractTemplateResponse]
