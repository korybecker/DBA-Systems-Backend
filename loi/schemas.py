"""
backend/loi/schemas.py

Pydantic V2 models for LOI generation endpoints.
Handles the 3 offer type variants: Cash, Subject-To, Seller Finance.

Based on SYSTEM_DESIGN.md Section 3.5 contracts.
"""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator
from datetime import date


class LOICashRequest(BaseModel):
    """
    Request model for Cash offer LOI generation.
    
    Per SYSTEM_DESIGN.md Section 3.5:
    - lead_id: UUID of the lead
    - offer_type: "Cash"
    - purchase_price: dollar float (converted to cents)
    - earnest_money_deposit: dollar float
    - closing_date: ISO 8601 date string
    - due_diligence_days: integer (default: 30)
    """
    lead_id: str = Field(..., description="UUID of the lead")
    offer_type: str = Field(default="Cash", description="Offer type")
    purchase_price: float = Field(..., gt=0, description="Purchase price in dollars")
    earnest_money_deposit: float = Field(..., gt=0, description="Earnest money deposit in dollars")
    closing_date: date = Field(..., description="Closing date in YYYY-MM-DD format")
    due_diligence_days: int = Field(default=30, ge=1, le=90, description="Due diligence period in days")
    
    @field_validator('purchase_price', 'earnest_money_deposit', mode='before')
    @classmethod
    def convert_dollars_to_cents(cls, v: float) -> float:
        """Store as dollar float for API, will be converted to cents in generator."""
        return v


class LOISubjectToRequest(BaseModel):
    """
    Request model for Subject-To offer LOI generation.
    
    Per SYSTEM_DESIGN.md Section 3.5:
    - lead_id: UUID of the lead
    - offer_type: "Subject-To"
    - cash_to_seller: dollar float
    - arrears_to_be_paid: dollar float
    - existing_monthly_payment: dollar float
    - estimated_principal_balance: dollar float
    """
    lead_id: str = Field(..., description="UUID of the lead")
    offer_type: str = Field(default="Subject-To", description="Offer type")
    cash_to_seller: float = Field(..., ge=0, description="Cash to seller at closing in dollars")
    arrears_to_be_paid: float = Field(..., ge=0, description="Arrears to be paid in dollars")
    existing_monthly_payment: float = Field(..., gt=0, description="Existing monthly payment in dollars")
    estimated_principal_balance: float = Field(..., gt=0, description="Estimated principal balance in dollars")


class LOISellerFinanceRequest(BaseModel):
    """
    Request model for Seller Finance offer LOI generation.
    
    Per SYSTEM_DESIGN.md Section 3.5:
    - lead_id: UUID of the lead
    - offer_type: "Seller Finance"
    - total_purchase_price: dollar float
    - down_payment: dollar float
    - financed_amount: dollar float
    - interest_rate: percentage (default: 4.0)
    - amortization_months: integer (default: 360)
    - balloon_months: integer (default: 60)
    """
    lead_id: str = Field(..., description="UUID of the lead")
    offer_type: str = Field(default="Seller Finance", description="Offer type")
    total_purchase_price: float = Field(..., gt=0, description="Total purchase price in dollars")
    down_payment: float = Field(..., gt=0, description="Down payment in dollars")
    financed_amount: float = Field(..., gt=0, description="Financed amount in dollars")
    interest_rate: float = Field(default=4.0, ge=0, le=30, description="Interest rate as percentage")
    amortization_months: int = Field(default=360, ge=1, le=480, description="Amortization period in months")
    balloon_months: int = Field(default=60, ge=1, le=180, description="Balloon period in months")


class LOIGenerateResponse(BaseModel):
    """
    Response model for LOI generation.
    
    Per SYSTEM_DESIGN.md Section 3.5:
    - pdf_url: relative path to the generated PDF
    """
    pdf_url: str = Field(..., description="Relative URL path to the generated PDF")