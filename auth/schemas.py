"""
backend/auth/schemas.py

Pydantic V2 models for authentication endpoints.
All error responses strictly follow RFC 7807 Problem Details format.
"""

from __future__ import annotations

from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    """Request body for POST /api/auth/login"""
    username: str = Field(
        ...,
        min_length=1,
        description="Operator username",
        examples=["admin"]
    )
    password: str = Field(
        ...,
        min_length=1,
        description="Operator password",
        examples=["correct-horse-battery-staple"]
    )


class TokenResponse(BaseModel):
    """Response body for successful login"""
    access_token: str = Field(
        ...,
        description="JWT access token"
    )
    token_type: str = Field(
        default="Bearer",
        description="Token type, always 'Bearer'"
    )


class TokenPayload(BaseModel):
    """JWT token payload"""
    sub: str = Field(..., description="Subject (username)")
    exp: int = Field(..., description="Expiration timestamp (Unix epoch)")
    iat: int = Field(..., description="Issued-at timestamp (Unix epoch)")


class OrgOperator(BaseModel):
    """One active operator in the caller's organization (assignee picker)."""

    id: str = Field(..., description="Operator UUID")
    username: str = Field(..., description="Operator username")
    display_name: str = Field(..., description="Full name, username fallback")
    role: str = Field(..., description="admin | manager | employee")
    manager_id: str | None = Field(None, description="Assigned manager operator UUID")


class ProblemDetail(BaseModel):
    """
    RFC 7807 Problem Details response model.
    Used for all error responses in the API.
    """
    type: str = Field(
        ...,
        description="URI reference describing the error type"
    )
    title: str = Field(
        ...,
        description="Human-readable error title"
    )
    status: int = Field(
        ...,
        description="HTTP status code"
    )
    detail: str = Field(
        ...,
        description="Human-readable explanation of the error"
    )
    instance: str = Field(
        ...,
        description="Request path that generated the error"
    )
    errors: list[dict[str, str]] | None = Field(
        default=None,
        description="Field-level validation errors (for 422 responses)"
    )