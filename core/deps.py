"""
backend/core/deps.py

Canonical FastAPI dependencies shared by every router.

Routers must NOT redefine these locally — import from here instead:

    from core.deps import get_db, get_current_user

- get_db: returns the app-state asyncpg pool created in main.lifespan.
  The pool exposes the same query API as a connection
  (execute/fetch/fetchrow/fetchval) plus acquire() for transactions.
- get_current_user: validates the Bearer JWT, then loads the live operator
  row so deactivation/role/scope changes take effect immediately. Returns the
  identity dict: {"authenticated": True, "sub": <username>, "username": <username>,
  "operator_id", "role", "organization_id", "prospect_dialer_access",
  "agent_dialer_access", "first_name", "last_name"}.
- require_admin: builds on get_current_user and rejects non-ADMIN users (403).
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

ROLE_ADMIN = "ADMIN"
ROLE_COLD_CALLER = "COLD_CALLER"


def get_db(request: Request) -> asyncpg.Pool:
    """Get the database pool from app state."""
    return request.app.state.db


async def get_current_user(request: Request) -> dict:
    """
    Dependency that validates the JWT token and returns the current user.
    Raises 401 (RFC 7807) if the token is missing, invalid, expired, or the
    operator no longer exists / has been deactivated (instant revocation).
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

    payload = AuthService.decode_token(token)
    username = payload.get("sub")

    # Load the live operator row so deactivation and scope changes apply
    # immediately, even while an otherwise-valid JWT is still unexpired.
    db = get_db(request)
    operator = await db.fetchrow(
        """
        SELECT id, username, role, organization_id, is_active,
               first_name, last_name, email,
               prospect_dialer_access, agent_dialer_access
        FROM operators
        WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL
        """,
        username,
    )

    if not operator or not operator["is_active"]:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Account is no longer active.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Return the decoded identity so downstream handlers can attribute
    # activity to the operator (JWT `sub` = username) for analytics, plus the
    # live role/scope fields for permission-aware endpoints.
    return {
        "authenticated": True,
        "sub": operator["username"],
        "username": operator["username"],
        "operator_id": operator["id"],
        "role": operator["role"],
        "organization_id": operator["organization_id"],
        "first_name": operator["first_name"],
        "last_name": operator["last_name"],
        "email": operator["email"],
        "prospect_dialer_access": bool(operator["prospect_dialer_access"]),
        "agent_dialer_access": bool(operator["agent_dialer_access"]),
    }


async def require_admin(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to ADMIN-role operators.
    Raises 403 (RFC 7807) for authenticated non-admin users.
    """
    if current_user.get("role") != ROLE_ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/forbidden",
                "title": "Forbidden",
                "status": 403,
                "detail": "Administrator role required.",
                "instance": request.url.path,
            },
        )
    return current_user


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
