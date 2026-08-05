"""
backend/loi/router.py

FastAPI router for LOI generation endpoints.
Implements RFC 7807 Problem Details for error responses.

Based on SYSTEM_DESIGN.md contracts:
- POST /api/loi/generate (Protected)
- GET /api/loi/{filename} (Protected)
"""

from __future__ import annotations

from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException, status, Request
from fastapi.responses import JSONResponse, FileResponse
import asyncpg

from auth.service import AuthService
from leads.service import LeadService
from loi.schemas import (
    LOICashRequest,
    LOISubjectToRequest,
    LOISellerFinanceRequest,
    LOIGenerateResponse,
)
from loi.generator import LOIGenerator


router = APIRouter(prefix="/api", tags=["loi"])


def get_db(request: Request) -> asyncpg.Connection:
    """Get database connection from app state."""
    return request.app.state.db


def get_outputs_dir(request: Request) -> Path:
    """Get outputs directory from app state."""
    outputs_dir = getattr(request.app.state, 'outputs_dir', None)
    if outputs_dir is None:
        # Default to ./outputs in the project root
        outputs_dir = Path(__file__).parent.parent.parent / "outputs"
        outputs_dir.mkdir(parents=True, exist_ok=True)
    return Path(outputs_dir)


def get_current_user(request: Request) -> dict:
    """
    Dependency that validates JWT token and returns the current user.
    Raises 401 if token is missing, invalid, or expired.
    """
    auth_header = request.headers.get("Authorization")
    
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Missing or invalid Authorization header.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    token = auth_header.replace("Bearer ", "")
    
    is_valid, error_type, error_detail = AuthService.verify_token(token)
    
    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": error_type,
                "title": "Authentication Failed",
                "status": 401,
                "detail": error_detail,
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    return {"authenticated": True}


def create_error_response(
    status_code: int,
    error_type: str,
    title: str,
    detail: str,
    instance: str
) -> JSONResponse:
    """Create an RFC 7807 Problem Details error response."""
    return JSONResponse(
        status_code=status_code,
        content={
            "type": error_type,
            "title": title,
            "status": status_code,
            "detail": detail,
            "instance": instance,
        }
    )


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
    from fastapi import Body
    from pydantic import BaseModel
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
    
    # Get database and lead service
    db = get_db(request)
    lead_service = LeadService(db)
    
    # Fetch the lead
    lead = await lead_service.get_lead_by_id(lead_id)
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
    
    # Get outputs directory
    outputs_dir = get_outputs_dir(request)
    
    # Create generator
    generator = LOIGenerator(outputs_dir)
    
    # Generate based on offer type
    address = lead["address"]
    arv = lead.get("arv_override")
    if arv:
        arv = arv / 100.0  # Convert cents to dollars
    estimated_repairs = lead.get("estimated_repairs")
    if estimated_repairs:
        estimated_repairs = estimated_repairs / 100.0  # Convert cents to dollars
    
    try:
        if offer_type == "Cash":
            # Validate cash-specific fields
            purchase_price = data.get("purchase_price")
            earnest_money_deposit = data.get("earnest_money_deposit")
            closing_date = data.get("closing_date")
            due_diligence_days = data.get("due_diligence_days", 30)
            
            if purchase_price is None or earnest_money_deposit is None or closing_date is None:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail={
                        "type": "https://dba-system.example.com/errors/validation",
                        "title": "Input Validation Failed",
                        "status": 422,
                        "detail": "purchase_price, earnest_money_deposit, and closing_date are required for Cash offers.",
                        "instance": "/api/loi/generate",
                    },
                )
            
            pdf_path = generator.generate_cash_loi(
                lead_id=lead_id,
                address=address,
                purchase_price=purchase_price,
                earnest_money_deposit=earnest_money_deposit,
                closing_date=closing_date,
                due_diligence_days=due_diligence_days,
                arv=arv,
                estimated_repairs=estimated_repairs,
                lead_data=dict(lead),
            )
            
        elif offer_type == "Subject-To":
            # Validate subject-to specific fields
            cash_to_seller = data.get("cash_to_seller")
            arrears_to_be_paid = data.get("arrears_to_be_paid")
            existing_monthly_payment = data.get("existing_monthly_payment")
            estimated_principal_balance = data.get("estimated_principal_balance")
            
            if None in [cash_to_seller, arrears_to_be_paid, existing_monthly_payment, estimated_principal_balance]:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail={
                        "type": "https://dba-system.example.com/errors/validation",
                        "title": "Input Validation Failed",
                        "status": 422,
                        "detail": "cash_to_seller, arrears_to_be_paid, existing_monthly_payment, and estimated_principal_balance are required for Subject-To offers.",
                        "instance": "/api/loi/generate",
                    },
                )
            
            pdf_path = generator.generate_subject_to_loi(
                lead_id=lead_id,
                address=address,
                cash_to_seller=cash_to_seller,
                arrears_to_be_paid=arrears_to_be_paid,
                existing_monthly_payment=existing_monthly_payment,
                estimated_principal_balance=estimated_principal_balance,
                arv=arv,
                estimated_repairs=estimated_repairs,
            )
            
        elif offer_type == "Seller Finance":
            # Validate seller finance specific fields
            total_purchase_price = data.get("total_purchase_price")
            down_payment = data.get("down_payment")
            financed_amount = data.get("financed_amount")
            
            if None in [total_purchase_price, down_payment, financed_amount]:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail={
                        "type": "https://dba-system.example.com/errors/validation",
                        "title": "Input Validation Failed",
                        "status": 422,
                        "detail": "total_purchase_price, down_payment, and financed_amount are required for Seller Finance offers.",
                        "instance": "/api/loi/generate",
                    },
                )
            
            interest_rate = data.get("interest_rate", 4.0)
            amortization_months = data.get("amortization_months", 360)
            balloon_months = data.get("balloon_months", 60)
            
            pdf_path = generator.generate_seller_finance_loi(
                lead_id=lead_id,
                address=address,
                total_purchase_price=total_purchase_price,
                down_payment=down_payment,
                financed_amount=financed_amount,
                interest_rate=interest_rate,
                amortization_months=amortization_months,
                balloon_months=balloon_months,
                arv=arv,
                estimated_repairs=estimated_repairs,
            )
            
        else:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={
                    "type": "https://dba-system.example.com/errors/validation",
                    "title": "Input Validation Failed",
                    "status": 422,
                    "detail": f"Invalid offer_type '{offer_type}'. Must be one of: Cash, Subject-To, Seller Finance.",
                    "instance": "/api/loi/generate",
                },
            )
        
        # Update lead with offer_type and loi_pdf_path
        await lead_service.update_lead_loi(lead_id, offer_type, pdf_path)
        
        # Return the pdf_url
        filename = Path(pdf_path).name
        pdf_url = f"/api/loi/{filename}"
        
        return LOIGenerateResponse(pdf_url=pdf_url)
        
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail={
                "type": "https://dba-system.example.com/errors/internal",
                "title": "Internal Server Error",
                "status": 500,
                "detail": f"Failed to generate LOI PDF: {str(e)}",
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
    outputs_dir = get_outputs_dir(request)
    file_path = outputs_dir / filename
    
    # Security check: ensure the file is within outputs_dir
    # This prevents path traversal attacks
    try:
        file_path = file_path.resolve()
        outputs_dir_resolved = outputs_dir.resolve()
        if not str(file_path).startswith(str(outputs_dir_resolved)):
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
    except Exception:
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
    
    if not file_path.exists():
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