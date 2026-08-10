"""
backend/organizations/router.py

FastAPI router for public organization onboarding.
Thin HTTP layer: all database operations live in organizations/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.deps import get_db
from core.errors import problem as create_problem_detail
from core.ratelimit import rate_limit
from organizations.schemas import OrganizationSignupRequest, OrganizationSignupResponse
from organizations.service import (
    OrganizationService,
    OrganizationExistsError,
    EmailTakenError,
)


router = APIRouter(prefix="/api/organizations", tags=["organizations"])


@router.post(
    "/signup",
    response_model=OrganizationSignupResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register a new organization (public, PoC-locked)",
    description=(
        "Creates the organization and its primary ADMIN user. The organization "
        "is created with is_approved = false; login is blocked (403) until an "
        "administrator activates the account."
    ),
    responses={
        409: {"description": "Organization or email already registered"},
        422: {"description": "Input Validation Failed"},
    },
)
async def signup_organization(
    request: Request,
    data: OrganizationSignupRequest,
    # P1-7: enrollment spam/enumeration throttle — 5 signups/minute per IP.
    _limited: None = Depends(rate_limit("org-signup", 5, 60)),
):
    """
    POST /api/organizations/signup

    Public endpoint (no auth). Applies the PoC global lock: the new
    organization starts unapproved and cannot log in until activated.
    """
    service = OrganizationService(get_db(request))

    try:
        result = await service.create_organization_with_admin(
            organization_name=data.organization_name,
            first_name=data.first_name,
            last_name=data.last_name,
            email=data.email,
            password=data.password,
        )
    except OrganizationExistsError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-organization",
                title="Duplicate Resource",
                detail="An organization with this name is already registered.",
                instance="/api/organizations/signup",
            ),
        )
    except EmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-email",
                title="Duplicate Resource",
                detail="An account with this email already exists.",
                instance="/api/organizations/signup",
            ),
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Input Validation Failed",
                detail=str(e),
                instance="/api/organizations/signup",
            ),
        )

    return OrganizationSignupResponse(
        **result,
        message=(
            "Organization registration submitted. Because we are currently in "
            "private preview, an administrator must activate your account "
            "before you can log in."
        ),
    )
