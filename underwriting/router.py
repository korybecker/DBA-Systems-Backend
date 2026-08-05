"""
backend/underwriting/router.py

Underwriting endpoint for agentic lead analysis.
POST /api/leads/{id}/underwrite

Based on SYSTEM_DESIGN.md Section 3.4 API Contracts.
"""

from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException, status, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials
from datetime import datetime, timezone
import asyncpg

from auth.router import bearer_scheme
from auth.service import AuthService
from underwriting.schemas import UnderwritingResponse, UnderwritingDetailResponse
from leads.service import calculate_mao
from underwriting.llm_client import OpenRouterClient


router = APIRouter(prefix="/api/leads", tags=["underwriting"])
detail_router = APIRouter(prefix="/api", tags=["underwriting"])

# Load system prompt at module level (cached per SYSTEM_DESIGN.md FR-016)
SYSTEM_PROMPT_PATH = Path(__file__).parent.parent / "prompts" / "underwriting.txt"
_underwriting_prompt: str | None = None


def get_underwriting_prompt() -> str:
    """Load and cache the underwriting system prompt from file."""
    global _underwriting_prompt
    if _underwriting_prompt is None:
        _underwriting_prompt = SYSTEM_PROMPT_PATH.read_text(encoding="utf-8")
    return _underwriting_prompt


async def get_current_operator(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)
) -> dict:
    """Validate JWT token and return the current operator."""
    if credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authentication token",
            headers={"WWW-Authenticate": "Bearer"}
        )
    token = credentials.credentials
    # Updated to handle the tuple return from verify_token based on auth/service.py
    is_valid, error_type, error_detail = AuthService.verify_token(token)
    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
            headers={"WWW-Authenticate": "Bearer"}
        )
    return AuthService.decode_token(token)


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
    db: asyncpg.Connection = request.app.state.db
    
    # Replaced execute + fetchone with fetchrow and ? with $1
    lead = await db.fetchrow(
        "SELECT id, listed_price, arv_override, estimated_repairs FROM leads WHERE id = $1 AND deleted_at IS NULL",
        lead_id
    )
    
    if lead is None:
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
    
    arv_override = lead["arv_override"]
    estimated_repairs_cents = lead["estimated_repairs"] or 0
    
    if arv_override is not None:
        arv_cents = arv_override
        is_manual_override = True
    else:
        arv_cents = lead["listed_price"]
        is_manual_override = False
    
    mao_cents = calculate_mao(arv_cents, estimated_repairs_cents)
    
    return UnderwritingDetailResponse(
        lead_id=lead_id,
        as_is_value=lead["listed_price"] / 100.0,
        arv=arv_cents / 100.0,
        repair_costs=estimated_repairs_cents / 100.0,
        wholesale_fee=10000.0,
        mao=mao_cents / 100.0,
        is_manual_override=is_manual_override,
    )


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
    db: asyncpg.Connection = request.app.state.db
    
    # Replaced execute + fetchone with fetchrow and ? with $1
    lead = await db.fetchrow(
        "SELECT id, raw_description, kanban_stage FROM leads WHERE id = $1 AND deleted_at IS NULL",
        lead_id
    )
    
    if lead is None:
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
    
    raw_description = lead["raw_description"]
    
    if not raw_description or raw_description.strip() == "":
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
    
    llm_client = OpenRouterClient(max_tokens=1000, timeout=15.0)
    system_prompt = get_underwriting_prompt()
    
    try:
        extraction = await llm_client.extract_underwriting_data(
            raw_description=raw_description,
            system_prompt=system_prompt
        )
        
        estimated_repairs = int(extraction.get("estimated_repairs", 0) * 100) 
        hvac_condition = extraction.get("hvac_condition")
        roof_condition = extraction.get("roof_condition")
        motivation_level = extraction.get("motivation_level")
        underwriting_error = False
        
        # Replaced ? with positional arguments and removed tuple
        await db.execute(
            """
            UPDATE leads 
            SET estimated_repairs = $1,
                hvac_condition = $2,
                roof_condition = $3,
                motivation_level = $4,
                underwriting_error = 0,
                updated_at = $5
            WHERE id = $6
            """,
            estimated_repairs, hvac_condition, roof_condition, motivation_level, 
            datetime.now(timezone.utc).isoformat(), lead_id
        )
        
        return UnderwritingResponse(
            id=lead_id,
            estimated_repairs=extraction.get("estimated_repairs"),
            hvac_condition=hvac_condition,
            roof_condition=roof_condition,
            motivation_level=motivation_level,
            underwriting_error=False
        )
        
    except Exception as e:
        # Replaced ? with positional arguments and removed tuple
        await db.execute(
            """
            UPDATE leads 
            SET underwriting_error = 1,
                updated_at = $1
            WHERE id = $2
            """,
            datetime.now(timezone.utc).isoformat(), lead_id
        )
        
        return UnderwritingResponse(
            id=lead_id,
            estimated_repairs=None,
            hvac_condition=None,
            roof_condition=None,
            motivation_level=None,
            underwriting_error=True
        )