"""
backend/loi/router.py

FastAPI router for LOI generation endpoints.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md contracts:
- POST /api/loi/generate (Protected)
- GET /api/loi/{filename} (Protected)

Thin HTTP layer: generation orchestration and file resolution live in
loi/service.py; shared auth comes from core/.
"""

from __future__ import annotations

import logging
from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException, status, Request
from fastapi.responses import FileResponse

from core.deps import get_db, get_current_user
from leads.service import LeadService
from loi.schemas import LOIGenerateResponse
from loi.service import LOIService, LOIValidationError

logger = logging.getLogger(__name__)


router = APIRouter(prefix="/api", tags=["loi"])


def get_outputs_dir(request: Request) -> Path:
    """Get outputs directory from app state."""
    outputs_dir = getattr(request.app.state, 'outputs_dir', None)
    if outputs_dir is None:
        # Default to ./outputs in the project root
        outputs_dir = Path(__file__).parent.parent.parent / "outputs"
        outputs_dir.mkdir(parents=True, exist_ok=True)
    return Path(outputs_dir)


# ==============================================================================
# POST /api/loi/generate
# ==============================================================================

@router.post(
    "/loi/generate",
    response_model=LOIGenerateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Generate a Letter of Intent (LOI) PDF",
    description="Protected endpoint that generates an LOI PDF for a lead with the specified offer terms."
)
async def generate_loi(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    POST /api/loi/generate

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.5:
    - Accepts one of 3 variants based on offer_type field
    - Returns 201 Created with pdf_url
    - Returns 404 if lead not found
    - Returns 422 for validation errors
    """
    # Read and parse the request body manually to handle the union type
    import json

    body = await request.body()
    data = json.loads(body)

    offer_type = data.get("offer_type")
    lead_id = data.get("lead_id")

    if not lead_id:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "lead_id is required.",
                "instance": "/api/loi/generate",
            },
        )

    if not offer_type:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "offer_type is required.",
                "instance": "/api/loi/generate",
            },
        )

    # Fetch the lead (P1-5: scoped to the caller's organization)
    lead_service = LeadService(get_db(request))
    lead = await lead_service.get_lead_by_id(
        lead_id, organization_id=current_user.get("organization_id")
    )
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Lead with id '{lead_id}' does not exist.",
                "instance": "/api/loi/generate",
            },
        )

    service = LOIService(get_db(request), get_outputs_dir(request))

    try:
        pdf_url = await service.generate_loi(
            lead_id, lead, offer_type, data,
            operator_id=current_user.get("sub"),
            organization_id=current_user.get("organization_id"),
        )
        return LOIGenerateResponse(pdf_url=pdf_url)

    except LOIValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": str(e),
                "instance": "/api/loi/generate",
            },
        )
    except Exception:
        # P2-1: log the real exception server-side; the client gets a generic
        # message (ASVS V7.4.1 — no internal detail leakage).
        logger.exception("LOI generation failed for lead %s", lead_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail={
                "type": "https://dba-system.example.com/errors/internal",
                "title": "Internal Server Error",
                "status": 500,
                "detail": "Failed to generate LOI PDF.",
                "instance": "/api/loi/generate",
            },
        )


# ==============================================================================
# GET /api/loi/{filename}
# ==============================================================================

@router.get(
    "/loi/{filename}",
    summary="Download a generated LOI PDF",
    description="Protected endpoint that streams a PDF file back to the client."
)
async def download_loi(
    request: Request,
    filename: str,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/loi/{filename}

    Protected endpoint requiring JWT authentication.

    Per SYSTEM_DESIGN.md Section 3.5:
    - Response 200 OK with Content-Type: application/pdf
    - Content-Disposition: inline; filename="{filename}"
    - Response 404 if file not found
    """
    service = LOIService(get_db(request), get_outputs_dir(request))
    file_path = service.resolve_pdf_path(filename)

    if file_path is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"PDF file '{filename}' does not exist.",
                "instance": f"/api/loi/{filename}",
            },
        )

    return FileResponse(
        path=str(file_path),
        media_type="application/pdf",
        filename=filename,
        headers={"Content-Disposition": f"inline; filename=\"{filename}\""}
    )
