"""
backend/underwriting/router.py

Underwriting endpoint for agentic lead analysis.
POST /api/leads/{id}/underwrite

Based on SYSTEM_DESIGN.md Section 3.4 API Contracts.

Thin HTTP layer: all SQL, LLM orchestration, and metric math live in
underwriting/service.py.
"""

from fastapi import APIRouter, Depends, Request, status
from fastapi.responses import JSONResponse

from core.deps import get_current_operator
from underwriting.schemas import UnderwritingResponse, UnderwritingDetailResponse
from underwriting.service import UnderwritingService


router = APIRouter(prefix="/api/leads", tags=["underwriting"])
detail_router = APIRouter(prefix="/api", tags=["underwriting"])


@detail_router.get(
    "/underwriting/{lead_id}",
    response_model=UnderwritingDetailResponse,
    summary="Get underwriting details for a lead",
    description="Fetches lead ARV and repair data, calculates MAO, and returns the deal metrics."
)
async def get_underwriting_details(
    lead_id: str,
    request: Request,
    operator: dict = Depends(get_current_operator)
) -> UnderwritingDetailResponse:
    """
    GET /api/underwriting/{id}

    Fetches lead's arv_override (falls back to listed_price) and estimated_repairs,
    calculates MAO via calculate_mao(), and returns all metrics as dollar floats.
    """
    service = UnderwritingService(request.app.state.db)
    metrics = await service.get_deal_metrics(lead_id)

    if metrics is None:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={
                "type": "https://dba-system.example.com/errors/lead-not-found",
                "title": "Lead Not Found",
                "status": 404,
                "detail": f"Lead {lead_id} not found",
                "instance": f"/api/underwriting/{lead_id}"
            }
        )

    return UnderwritingDetailResponse(**metrics)


@router.post(
    "/{lead_id}/underwrite",
    response_model=UnderwritingResponse,
    summary="Run underwriting analysis on a lead",
    description="Sends the lead's raw_description to the OpenRouter LLM for analysis. "
                "Returns extracted fields or sets underwriting_error=true on failure."
)
async def underwrite_lead(
    lead_id: str,
    request: Request,
    operator: dict = Depends(get_current_operator)
) -> UnderwritingResponse:
    """
    POST /api/leads/{id}/underwrite

    Per SYSTEM_DESIGN.md Section 3.4:
    - Auth: Required
    - Request: Empty body (uses lead.raw_description only)
    - Response 200 OK: underwriting fields or underwriting_error=true on LLM failure
    - Response 400: lead has no raw_description
    - Response 404: lead not found
    """
    service = UnderwritingService(request.app.state.db)
    result = await service.underwrite_lead(lead_id)

    if result["outcome"] == "not_found":
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={
                "type": "https://dba-system.example.com/errors/lead-not-found",
                "title": "Lead Not Found",
                "status": 404,
                "detail": f"Lead {lead_id} not found",
                "instance": f"/api/leads/{lead_id}/underwrite"
            }
        )

    if result["outcome"] == "missing_description":
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={
                "type": "https://dba-system.example.com/errors/missing-raw-description",
                "title": "Missing Raw Description",
                "status": 400,
                "detail": "Lead has no raw_description to analyze",
                "instance": f"/api/leads/{lead_id}/underwrite"
            }
        )

    return UnderwritingResponse(
        id=result["id"],
        estimated_repairs=result["estimated_repairs"],
        hvac_condition=result["hvac_condition"],
        roof_condition=result["roof_condition"],
        motivation_level=result["motivation_level"],
        underwriting_error=result["underwriting_error"],
    )
