"""
backend/organizations/schemas.py

Pydantic V2 models for organization onboarding endpoints.
"""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator

from core.validation import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    validate_password_strength,
)


class OrganizationSignupRequest(BaseModel):
    """Request body for POST /api/organizations/signup (public)."""
    organization_name: str = Field(
        ...,
        min_length=1,
        max_length=200,
        description="Organization display name",
        examples=["Driven By Assets LLC"],
    )
    first_name: str = Field(..., min_length=1, max_length=100)
    last_name: str = Field(..., min_length=1, max_length=100)
    email: str = Field(
        ...,
        min_length=3,
        max_length=320,
        description="Primary admin email (doubles as the login username)",
        examples=["admin@drivenbyassets.com"],
    )
    password: str = Field(
        ...,
        min_length=MIN_PASSWORD_LENGTH,
        max_length=MAX_PASSWORD_LENGTH,
        description="8–64 chars, at least one letter and one number",
    )

    @field_validator("password")
    @classmethod
    def _password_strength(cls, v: str) -> str:
        return validate_password_strength(v)


class OrganizationSignupResponse(BaseModel):
    """Response body for a successful organization registration."""
    organization_id: str
    organization_name: str
    is_approved: bool = False
    message: str
