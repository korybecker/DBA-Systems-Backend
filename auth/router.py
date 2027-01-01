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

from core.authorization import ORG_PENDING_ERROR_TYPE, ORG_REQUIRED_ERROR_TYPE, OrganizationScopeError
from core.deps import bearer_scheme, get_current_user
from core.errors import problem as create_problem_detail
from core.ratelimit import rate_limit
from auth.schemas import LoginRequest, OrgOperator, TokenResponse
from auth.service import (
    AuthService,
    AccountDeactivatedError,
    OrganizationPendingError,
    OrganizationRequiredError,
    revoke_token,
)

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
    login_request: LoginRequest,
    # P1-7: brute-force throttle — 10 attempts/minute per client IP.
    _limited: None = Depends(rate_limit("auth-login", 10, 60)),
):
    """
    POST /api/auth/login

    Authenticate operator and return JWT access token.

    Per SYSTEM_DESIGN.md Section 3.1:
    - Response 200 OK with access_token and token_type: "Bearer"
    - Response 401 Unauthorized with RFC 7807 format for invalid credentials
    - Response 422 Unprocessable Entity with RFC 7807 format for validation errors
    - Response 429 when the per-IP rate limit is exceeded
    """
    auth_service = AuthService(request.app.state.db)

    # Authenticate user
    try:
        operator = await auth_service.authenticate_user(
            login_request.username,
            login_request.password
        )
    except AccountDeactivatedError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/account-deactivated",
                title="Account Deactivated",
                detail="This account has been deactivated. Contact your organization administrator.",
                instance="/api/auth/login"
            ) | {"code": "ACCOUNT_DEACTIVATED"}
        )
    except OrganizationRequiredError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_REQUIRED_ERROR_TYPE,
                title="Organization Assignment Required",
                detail="This account is not assigned to an active organization. Contact your administrator.",
                instance="/api/auth/login"
            ) | {"code": "ORG_REQUIRED"}
        )
    except OrganizationPendingError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_PENDING_ERROR_TYPE,
                title="Organization Pending Activation",
                detail="Organization pending activation",
                instance="/api/auth/login"
            ) | {"code": "ORG_PENDING", "organization_name": exc.organization_name}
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

    # Create access token (identity claims ride along for downstream routing;
    # core.deps still re-validates role/status against the DB per request).
    access_token = AuthService.create_access_token(
        subject=operator["username"],
        extra_claims={
            "oid": operator.get("id"),
            "role": operator.get("role"),
            "org": operator.get("organization_id"),
        },
    )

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

    Logout endpoint - client discards JWT token. Server-side, the token's
    jti is added to the in-memory denylist so it cannot be replayed until
    its natural expiry (P3-6). Legacy tokens minted without a jti simply
    expire as before.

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

    # Best-effort revocation — logout never fails on bookkeeping, and an
    # expired/forged token needs no revocation (it is already rejected).
    try:
        payload = AuthService.decode_token(credentials.credentials)
        revoke_token(payload.get("jti"), payload.get("exp"))
    except Exception:
        pass


@router.get(
    "/me",
    responses={
        401: {"description": "Authentication Failed"},
    }
)
async def get_me(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)
):
    """
    GET /api/auth/me

    Get current authenticated operator info.
    Used to verify token validity and hydrate the client profile
    (role, scopes, organization) for UI gating.
    """
    # bearer_scheme runs with auto_error=False, so a missing Authorization
    # header arrives as None — return the contract 401 instead of a 500 (P2-8).
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Missing or invalid Authorization header.",
                instance="/api/auth/me"
            ),
            headers={"WWW-Authenticate": "Bearer"},
        )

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

    auth_service = AuthService(request.app.state.db)
    profile = await auth_service.get_operator_profile(payload["sub"])

    if not profile or not profile.get("is_active", 1):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Account is no longer active.",
                instance="/api/auth/me"
            ),
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Immutable identity binding: tokens carrying an operator id claim must
    # resolve to that exact operator, never a reused/reassigned username.
    if not AuthService.token_operator_id_matches(payload, profile.get("id")):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=create_problem_detail(
                status_code=401,
                error_type="https://dba-system.example.com/errors/auth-failed",
                title="Authentication Failed",
                detail="Token identity does not match the active account.",
                instance="/api/auth/me"
            ),
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Phase 5F.1A: /auth/me is an alternate authenticated entry point and
    # must enforce the same fail-closed organization boundary as protected
    # route dependencies (no profile/session for malformed identities).
    try:
        AuthService.require_profile_organization(profile)
    except OrganizationRequiredError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_REQUIRED_ERROR_TYPE,
                title="Organization Assignment Required",
                detail="This account is not assigned to an active organization.",
                instance="/api/auth/me"
            )
        )
    except OrganizationPendingError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_PENDING_ERROR_TYPE,
                title="Organization Pending Activation",
                detail="Organization pending activation",
                instance="/api/auth/me"
            ) | {"organization_name": exc.organization_name}
        )

    from core.training import is_training_restricted

    role = profile.get("role", "admin")
    training_required = bool(profile.get("training_required", 0))
    training_qualified_at = profile.get("training_qualified_at")
    training_requalification_required = bool(
        profile.get("training_requalification_required", 0)
    )
    training_restricted = is_training_restricted(
        role,
        training_required,
        training_qualified_at,
        training_requalification_required,
    )

    qualification_status = "not_required"
    qualification_status_label = "Not Required"
    qualification_progress_percent = 0
    qualification_lessons_total = 0
    qualification_lessons_completed = 0
    training_awaiting_configuration = False
    compliance_status = "not_applicable"
    compliance_status_label = "Not Applicable"
    ce_outstanding_lessons = 0
    ce_overdue_lessons = 0
    if training_required:
        # Full status comes from the Academy service for qualification-gated
        # employees. Best-effort: session/profile loading must still work if
        # the Academy tables are not yet reachable (e.g. lightweight fakes).
        qualification_status = (
            "requalification_required"
            if training_requalification_required
            else ("qualified" if training_qualified_at else "in_progress")
        )
        try:
            from academy.service import AcademyService

            academy = AcademyService(request.app.state.db)
            summary = await academy.get_operator_training_status(
                profile["id"],
                profile.get("organization_id"),
            )
            qualification_status = summary["qualification_status"]
            qualification_status_label = summary["qualification_status_label"]
            qualification_progress_percent = summary["qualification_progress_percent"]
            qualification_lessons_total = summary["qualification_lessons_total"]
            qualification_lessons_completed = summary["qualification_lessons_completed"]
            training_awaiting_configuration = summary["awaiting_configuration"]
            training_restricted = summary["restricted"]
            training_qualified_at = summary["qualified_at"]
            training_requalification_required = summary["requalification_required"]
            compliance_status = summary["compliance_status"]
            compliance_status_label = summary["compliance_status_label"]
            ce_outstanding_lessons = summary["ce_outstanding_lessons"]
            ce_overdue_lessons = summary["ce_overdue_lessons"]
        except Exception:
            pass

    governance_caps = {
        "is_system_owner": False,
        "can_manage_global_suppressions": False,
    }
    try:
        from governance.authority import governance_capabilities

        governance_caps = await governance_capabilities(
            request.app.state.db,
            {**profile, "training_restricted": training_restricted},
        )
    except Exception:
        pass

    return {
        "username": profile["username"],
        "id": profile["id"],
        "email": profile.get("email"),
        "first_name": profile.get("first_name"),
        "last_name": profile.get("last_name"),
        "role": role,
        "manager_id": profile.get("manager_id"),
        "manager_name": profile.get("manager_name") or None,
        "prospect_dialer_access": bool(profile.get("prospect_dialer_access", 1)),
        "agent_dialer_access": bool(profile.get("agent_dialer_access", 1)),
        # Buyer access is a separately assigned scope; legacy/unknown profiles
        # default to False (migration 083 backfills existing operators).
        "buyer_dialer_access": bool(profile.get("buyer_dialer_access", 0)),
        "receives_inbound_calls": bool(profile.get("receives_inbound_calls", 0)),
        "can_send_draft_offers": bool(profile.get("can_send_draft_offers", 0)),
        "can_send_official_offers": bool(profile.get("can_send_official_offers", 0)),
        "can_manage_dispositions": bool(profile.get("can_manage_dispositions", 0)),
        "can_prepare_buyer_marketing": bool(profile.get("can_prepare_buyer_marketing", 0)),
        "can_approve_buyer_marketing": bool(profile.get("can_approve_buyer_marketing", 0)),
        "can_dispatch_assignment_agreements": bool(profile.get("can_dispatch_assignment_agreements", 0)),
        "can_execute_assignment": bool(profile.get("can_execute_assignment", 0)),
        "can_coordinate_transactions": bool(profile.get("can_coordinate_transactions", 0)),
        "can_close_transactions": bool(profile.get("can_close_transactions", 0)),
        "can_view_deal_financials": bool(profile.get("can_view_deal_financials", 0)),
        "can_manage_deal_financials": bool(profile.get("can_manage_deal_financials", 0)),
        "can_manage_deal_corrections": bool(profile.get("can_manage_deal_corrections", 0)),
        # Read-only demo organization flag (drives frontend demo-mode UI and
        # mirrors core.deps.require_not_demo on the backend).
        "is_demo": bool(profile.get("organization_is_demo", 0)),
        # DBA Academy onboarding state (drives /training redirect and guard).
        "training_required": training_required,
        "training_qualified_at": training_qualified_at,
        "training_requalification_required": training_requalification_required,
        "training_restricted": training_restricted,
        "training_awaiting_configuration": training_awaiting_configuration,
        "qualification_status": qualification_status,
        "qualification_status_label": qualification_status_label,
        "qualification_progress_percent": qualification_progress_percent,
        "qualification_lessons_total": qualification_lessons_total,
        "qualification_lessons_completed": qualification_lessons_completed,
        "compliance_status": compliance_status,
        "compliance_status_label": compliance_status_label,
        "ce_outstanding_lessons": ce_outstanding_lessons,
        "ce_overdue_lessons": ce_overdue_lessons,
        "is_system_owner": bool(governance_caps.get("is_system_owner", False)),
        "can_manage_global_suppressions": bool(
            governance_caps.get("can_manage_global_suppressions", False)
        ),
        "organization": {
            "id": profile.get("organization_id"),
            "name": profile.get("organization_name"),
            "is_approved": bool(profile.get("organization_is_approved", 0)),
            "is_demo": bool(profile.get("organization_is_demo", 0)),
        },
    }


@router.get(
    "/operators",
    response_model=list[OrgOperator],
    summary="List active operators in the caller's organization",
    responses={401: {"description": "Authentication Failed"}},
)
async def list_org_operators(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """
    GET /api/auth/operators

    Active operators in the caller's organization for the appointment
    assignee picker and the admin/manager calendar team filter.
    """
    auth_service = AuthService(request.app.state.db)
    try:
        rows = await auth_service.list_org_operators(current_user.get("organization_id"))
    except OrganizationScopeError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type=ORG_REQUIRED_ERROR_TYPE,
                title="Organization Assignment Required",
                detail="This account is not assigned to an active organization.",
                instance="/api/auth/operators"
            )
        )
    return [OrgOperator(**row) for row in rows]
