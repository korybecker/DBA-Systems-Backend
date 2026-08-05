"""
backend/underwriting/schemas.py

Pydantic models for underwriting endpoint responses.
Based on SYSTEM_DESIGN.md Section 3.4 API Contracts.
"""

from typing import Literal
from pydantic import BaseModel, Field


class UnderwritingResponse(BaseModel):
    """
    Response schema for POST /api/leads/{id}/underwrite.
    
    Per SYSTEM_DESIGN.md Section 3.4:
    - 200 OK: All 4 extracted fields present, underwriting_error: false
    - 200 OK (LLM failure): All fields null, underwriting_error: true
    - 400: lead has no raw_description
    - 404: lead not found
    """
    id: str
    estimated_repairs: float | None = Field(
        default=None,
        description="Dollar float representing estimated repair costs"
    )
    hvac_condition: Literal["Good", "Fair", "Poor"] | None = Field(
        default=None,
        description="Condition assessment of HVAC system"
    )
    roof_condition: Literal["Good", "Fair", "Poor"] | None = Field(
        default=None,
        description="Condition assessment of roof"
    )
    motivation_level: Literal["High", "Medium", "Low"] | None = Field(
        default=None,
        description="Seller motivation level assessment"
    )
    underwriting_error: bool = Field(
        default=False,
        description="True if LLM extraction failed, False if successful"
    )
    
    model_config = {
        "json_schema_extra": {
            "example_success": {
                "id": "lead-uuid-123",
                "estimated_repairs": 15000.0,
                "hvac_condition": "Good",
                "roof_condition": "Fair",
                "motivation_level": "High",
                "underwriting_error": False
            },
            "example_failure": {
                "id": "lead-uuid-123",
                "estimated_repairs": None,
                "hvac_condition": None,
                "roof_condition": None,
                "motivation_level": None,
                "underwriting_error": True
            }
        }
    }


class UnderwritingDetailResponse(BaseModel):
    """
    Response schema for GET /api/underwriting/{id}.
    
    Frontend expects: lead_id, as_is_value, arv, repair_costs,
    wholesale_fee, mao, is_manual_override.
    All monetary values are dollar floats.
    """
    lead_id: str = Field(description="UUID of the lead")
    as_is_value: float = Field(description="As-is value in dollars (listed_price)")
    arv: float = Field(description="After Repair Value in dollars (arv_override or listed_price)")
    repair_costs: float = Field(description="Estimated repair costs in dollars")
    wholesale_fee: float = Field(description="Target wholesale fee in dollars")
    mao: float = Field(description="Maximum Allowable Offer in dollars")
    is_manual_override: bool = Field(description="True if ARV was manually overridden")