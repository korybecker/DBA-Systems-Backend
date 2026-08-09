"""
backend/core/deps.py

Canonical FastAPI dependencies shared by every router.

Routers must NOT redefine these locally — import from here instead:

    from core.deps import get_db, get_current_user

- get_db: returns the app-state asyncpg pool created in main.lifespan.
  The pool exposes the same query API as a connection
  (execute/fetch/fetchrow/fetchval) plus acquire() for transactions.
- get_current_user: validates the Bearer JWT and returns the operator
  identity dict: {"authenticated": True, "sub": <username>, "username": <username>}.
- get_current_operator: HTTPBearer-based variant that returns the full
  decoded JWT payload (used by the underwriting module).
- bearer_scheme: the shared HTTPBearer security scheme.
"""

from __future__ import annotations

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import asyncpg

from auth.service import AuthService

# HTTP Bearer security scheme - auto_error=False allows manual 401 handling
bearer_scheme = HTTPBearer(auto_error=False)


def get_db(request: Request) -> asyncpg.Pool:
    """Get the database pool from app state."""
    return request.app.state.db


def get_current_user(request: Request) -> dict:
    """
    Dependency that validates the JWT token and returns the current user.
    Raises 401 (RFC 7807) if the token is missing, invalid, or expired.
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

    # Return the decoded identity so downstream handlers can attribute
    # activity to the operator (JWT `sub` = username) for analytics.
    payload = AuthService.decode_token(token)
    return {
        "authenticated": True,
        "sub": payload.get("sub"),
        "username": payload.get("sub", "unknown"),
    }


async def get_current_operator(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict:
    """
    HTTPBearer-based JWT dependency that returns the full decoded payload.
    Used by the underwriting endpoints.
    """
    if credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = credentials.credentials
    # Handles the tuple return from verify_token based on auth/service.py
    is_valid, error_type, error_detail = AuthService.verify_token(token)
    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return AuthService.decode_token(token)
