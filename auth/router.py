"""
backend/auth/router.py

FastAPI router for authentication endpoints.
Includes JWT middleware for protected routes.
All error responses follow RFC 7807 Problem Details format per SYSTEM_DESIGN.md.

Thin HTTP layer: authentication logic lives in auth/service.py; the shared
bearer scheme and problem-details helpers live in core/.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status, Request
from fastapi.security import HTTPAuthorizationCredentials

from core.deps import bearer_scheme
from core.errors import problem as create_problem_detail
from auth.schemas import LoginRequest, TokenResponse
from auth.service import AuthService

# Re-exported for backwards compatibility (main.py imports it from here).
__all__ = ["router", "bearer_scheme"]

# Router for auth endpoints
router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post(
    "/login",
    response_model=TokenResponse,
    responses={
        401: {"description": "Authentication Failed"},
        422: {"description": "Input Validation Failed"},
    }
)
async def login(
    request: Request,
    login_request: LoginRequest
):
    """
    POST /api/auth/login

    Authenticate operator and return JWT access token.

    Per SYSTEM_DESIGN.md Section 3.1:
    - Response 200 OK with access_token and token_type: "Bearer"
    - Response 401 Unauthorized with RFC 7807 format for invalid credentials
    - Response 422 Unprocessable Entity with RFC 7807 format for validation errors
    """
    auth_service = AuthService(request.app.state.db)

    # Authenticate user
    operator = await auth_service.authenticate_user(
        login_request.username,
        login_request.password
    )

    if not operator:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Invalid username or password.",
                instance="/api/auth/login"
            )
        )

    # Create access token
    access_token = AuthService.create_access_token(subject=operator["username"])

    return TokenResponse(access_token=access_token, token_type="Bearer")


@router.post(
    "/logout",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        401: {"description": "Authentication Failed"},
    }
)
async def logout(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)
):
    """
    POST /api/auth/logout

    Logout endpoint - client discards JWT token.
    No server-side blocklist required per SYSTEM_DESIGN.md.

    Per SYSTEM_DESIGN.md Section 3.1:
    - Response 204 No Content (empty body)
    - Auth required (Authorization: Bearer <token>)
    """
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Missing or invalid Authorization header.",
                instance="/api/auth/logout"
            ),
            headers={"WWW-Authenticate": "Bearer"}
        )

    # JWT is stateless, no server-side logout needed
    # Client should discard the token
    pass


@router.get(
    "/me",
    responses={
        401: {"description": "Authentication Failed"},
    }
)
async def get_me(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme)
):
    """
    GET /api/auth/me

    Get current authenticated operator info.
    Used to verify token validity.
    """
    token = credentials.credentials

    # Verify token
    is_valid, error_type, error_detail = AuthService.verify_token(token)

    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type=error_type,
                title="Authentication Failed",
                detail=error_detail,
                instance="/api/auth/me"
            ),
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Decode token
    payload = AuthService.decode_token(token)

    return {"username": payload["sub"]}
