"""
backend/documents/router.py

FastAPI router for the document library (Phase 1).

Read-only surfaces for Phase 1: list/search documents, per-lead document
history (the Lead Detail timeline), dashboard recent-documents feed, and
contract-template reads. Writes in Phase 1 happen exclusively through the
offer/LOI slices (see documenso/service.py + loi/service.py); the documents
service is the single SQL owner and is not written to here.

Thin HTTP layer only — domain rules live in documents/service.py.
"""

from __future__ import annotations

import math
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Request, Query
from fastapi.responses import JSONResponse

import json as _json

from core.deps import get_db, get_current_user, require_admin
from core.errors import not_found, problem as create_problem_detail
from core.storage import KeyNotFoundError, get_storage
from documents.schemas import (
    ContractTemplateListResponse,
    ContractTemplateResponse,
    ContractTemplateUpdateRequest,
    DocumentEventResponse,
    DocumentListResponse,
    DocumentResponse,
    DocumentTimelineResponse,
    LeadDocumentsResponse,
    RecentDocumentsResponse,
    VALID_DOCUMENT_KINDS,
    VALID_DOCUMENT_STATUSES,
)
from documents.service import DocumentService


router = APIRouter(prefix="/api", tags=["documents"])


def _row_to_doc(row: dict) -> DocumentResponse:
    row = dict(row)
    # is_active is not on documents; templates use it — keep one helper.
    return DocumentResponse(**row)


@router.get("/documents", response_model=DocumentListResponse, summary="List documents")
async def list_documents(
    request: Request,
    current_user: dict = Depends(get_current_user),
    lead_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    kind: Optional[str] = None,
    status: Optional[str] = None,
    template_key: Optional[str] = None,
    created_by: Optional[str] = None,
    date_from: Optional[str] = Query(None, description="Inclusive ISO lower bound on created_at"),
    date_to: Optional[str] = Query(None, description="Inclusive ISO upper bound on created_at"),
    search: Optional[str] = None,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
):
    """
    GET /api/documents

    Protected endpoint requiring JWT authentication. Org-scoped.
    Supports filtering by lead, agent, kind, status, template_key, and
    a title/template substring search. Paginated with the standard
    {items, total, page, per_page, pages} envelope.
    """
    service = DocumentService(get_db(request))
    items, total = await service.list_documents(
        organization_id=current_user.get("organization_id"),
        lead_id=lead_id,
        agent_id=agent_id,
        kind=kind,
        status=status,
        template_key=template_key,
        created_by=created_by,
        date_from=date_from,
        date_to=date_to,
        search=search,
        page=page,
        per_page=per_page,
    )
    pages = math.ceil(total / per_page) if total else 0
    return DocumentListResponse(
        items=[_row_to_doc(r) for r in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.get("/documents/recent", response_model=RecentDocumentsResponse, summary="Recent documents")
async def recent_documents(
    request: Request,
    current_user: dict = Depends(get_current_user),
    limit: int = Query(5, ge=1, le=20),
):
    """
    GET /api/documents/recent

    Protected endpoint requiring JWT authentication. Org-scoped.
    Compact recent documents for the dashboard widget (default 5 rows).
    """
    service = DocumentService(get_db(request))
    items, total = await service.get_recent_documents(
        organization_id=current_user.get("organization_id"),
        limit=limit,
    )
    return RecentDocumentsResponse(items=[_row_to_doc(r) for r in items], total=total)


@router.get(
    "/documents/lead/{lead_id}",
    response_model=LeadDocumentsResponse,
    summary="Documents for a lead (history timeline)",
)
async def lead_documents(
    request: Request,
    lead_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/documents/lead/{leadId}

    Protected endpoint requiring JWT authentication. Org-scoped.
    Returns all document rows for the lead plus their event timelines.
    """
    service = DocumentService(get_db(request))
    items, timelines = await service.get_lead_documents(
        lead_id, organization_id=current_user.get("organization_id")
    )
    serialized = {
        doc_id: [DocumentEventResponse(**e) for e in events]
        for doc_id, events in timelines.items()
    }
    return LeadDocumentsResponse(
        items=[_row_to_doc(r) for r in items],
        timelines=serialized,
    )


@router.get(
    "/documents/{document_id}",
    response_model=DocumentTimelineResponse,
    summary="Get a single document + its event timeline",
)
async def get_document(
    request: Request,
    document_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/documents/{documentId}

    Protected endpoint requiring JWT authentication. Org-scoped.
    """
    service = DocumentService(get_db(request))
    row = await service.get_document_by_id(document_id, organization_id=current_user.get("organization_id"))
    if row is None:
        raise not_found(
            detail=f"Document '{document_id}' does not exist.",
            instance=f"/api/documents/{document_id}",
        )
    events = await service.get_document_events(document_id, organization_id=current_user.get("organization_id"))
    return DocumentTimelineResponse(
        document=_row_to_doc(row),
        events=[DocumentEventResponse(**e) for e in (events or [])],
    )


@router.get(
    "/documents/{document_id}/pdf",
    summary="View a signed contract PDF (Gatekeeper)",
)
async def download_document_pdf(
    request: Request,
    document_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/documents/{documentId}/pdf

    Protected endpoint requiring JWT authentication. The Gatekeeper read path:
    resolves the document row scoped to the caller's organization, verifies a
    signed archive exists, then streams the PDF bytes from R2 through the
    backend — the browser never holds bucket credentials or object URLs.

    Cross-org and nonexistent document IDs return the identical RFC 7807 404
    so tenant existence cannot be probed; a completed-but-unarchived document
    returns 409 Conflict (a reconciliation pass will backfill it).
    """
    service = DocumentService(get_db(request))
    row = await service.get_document_by_id(
        document_id, organization_id=current_user.get("organization_id")
    )
    if row is None:
        raise not_found(
            detail=f"Document '{document_id}' does not exist.",
            instance=f"/api/documents/{document_id}/pdf",
        )
    if not row.get("pdf_storage_key"):
        raise HTTPException(
            status_code=409,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/conflict",
                title="Conflict",
                detail="Signed contract has not been archived yet.",
                instance=f"/api/documents/{document_id}/pdf",
            ),
        )
    try:
        stored_bytes = await get_storage().get_object(row["pdf_storage_key"])
    except KeyNotFoundError:
        # The row points at a missing object (deleted from the bucket) — same
        # 404 shape as an absent document, no existence signal beyond that.
        raise not_found(
            detail=f"Archived contract for document '{document_id}' does not exist.",
            instance=f"/api/documents/{document_id}/pdf",
        )
    # Documenso stores a JSON pointer (not the PDF) — parse it and surface the
    # presigned downloadUrl for the frontend to open in a new tab.
    try:
        pointer = _json.loads(stored_bytes)
        download_url = pointer.get("downloadUrl")
    except Exception:
        raise not_found(
            detail=f"Archived contract for document '{document_id}' is malformed.",
            instance=f"/api/documents/{document_id}/pdf",
        )
    if not download_url:
        raise not_found(
            detail=f"Archived contract for document '{document_id}' has no download URL.",
            instance=f"/api/documents/{document_id}/pdf",
        )
    return JSONResponse(content={"downloadUrl": download_url})


@router.get(
    "/contract-templates",
    response_model=ContractTemplateListResponse,
    summary="List contract templates (global + org overrides)",
)
async def list_contract_templates(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/contract-templates

    Protected endpoint requiring JWT authentication. Read-only in Phase 1.
    Returns the active global templates merged with per-org overrides.
    """
    service = DocumentService(get_db(request))
    rows = await service.list_contract_templates(organization_id=current_user.get("organization_id"))
    return ContractTemplateListResponse(
        items=[
            ContractTemplateResponse(
                id=str(r["id"]),
                organization_id=r.get("organization_id"),
                template_key=str(r["template_key"]),
                label=str(r["label"]),
                version=int(r.get("version") or 1),
                defaults_json=r.get("defaults_json"),
                config_json=r.get("config_json"),
                is_active=bool(r.get("is_active")),
                created_at=str(r["created_at"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]
    )


@router.patch(
    "/contract-templates/{template_key}",
    response_model=ContractTemplateResponse,
    summary="Patch per-org contract defaults (ADMIN only)",
)
async def patch_contract_template(
    template_key: str,
    body: ContractTemplateUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/contract-templates/{templateKey}

    ADMIN-only per-org defaults overlay: earnest, closing terms, DD days,
    flip window. Reads/writes contract_templates.defaults_json and stores a
    per-org row shadowing the global default. Uses
    model_dump(exclude_unset=True) for clear-vs-ignore semantics.
    """
    from documents.schemas import VALID_TEMPLATE_KEYS

    if template_key not in VALID_TEMPLATE_KEYS:
        from fastapi import HTTPException

        raise HTTPException(
            status_code=422,
            detail={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": f"Unknown template_key '{template_key}'.",
                "instance": f"/api/contract-templates/{template_key}",
            },
        )

    service = DocumentService(get_db(request))
    patch = body.model_dump(exclude_unset=True)
    row = await service.upsert_contract_template_defaults(
        template_key=template_key,
        organization_id=current_user.get("organization_id"),
        actor_id=current_user.get("operator_id"),
        label=patch.get("label"),
        earnest_money=patch.get("earnest_money"),
        closing_days=patch.get("closing_days"),
        due_diligence_days=patch.get("due_diligence_days"),
        flip_days=patch.get("flip_days"),
    )
    return ContractTemplateResponse(
        id=str(row["id"]),
        organization_id=row.get("organization_id"),
        template_key=str(row["template_key"]),
        label=str(row["label"]),
        version=int(row.get("version") or 1),
        defaults_json=row.get("defaults_json"),
        config_json=row.get("config_json"),
        is_active=bool(row.get("is_active", 1)),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
    )
