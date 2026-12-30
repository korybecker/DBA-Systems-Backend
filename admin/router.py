"""
backend/admin/router.py

FastAPI router for ADMIN-only team management (/api/admin/team).
Thin HTTP layer: all database operations live in admin/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from typing import Optional

from core.deps import get_db, require_admin
from core.errors import problem as create_problem_detail
from admin.schemas import (
    AuditLogEntry,
    DeactivationImpactResponse,
    DepartmentCatalogResponse,
    EmployeeCreateRequest,
    EmployeeUpdateRequest,
    EmployeeResponse,
    OrgSettingsResponse,
    OrgSettingsUpdateRequest,
)
from admin.service import (
    AdminService,
    EmailTakenError,
    EmployeeNotFoundError,
    LastAdminError,
    PresetChangeConfirmationRequiredError,
    SelfModificationError,
)
from core.departments import catalog_payload


router = APIRouter(prefix="/api/admin", tags=["admin"])


@router.get(
    "/team",
    response_model=list[EmployeeResponse],
    summary="List team members (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def list_team(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/admin/team

    Returns every operator in the admin's organization with role, scopes,
    activation state, and currently claimed lists.
    """
    service = AdminService(get_db(request))
    employees = await service.list_employees(current_user.get("organization_id"))
    return [EmployeeResponse(**emp) for emp in employees]


@router.get(
    "/team/catalog",
    response_model=DepartmentCatalogResponse,
    summary="Department, responsibility, and preset catalog (ADMIN only)",
)
async def get_team_catalog(current_user: dict = Depends(require_admin)):
    """Fixed application-defined catalog for the Team page controls."""
    return DepartmentCatalogResponse(**catalog_payload())


@router.get(
    "/team/{employee_id}/deactivation-impact",
    response_model=DeactivationImpactResponse,
    summary="Relationships and responsibilities affected by deactivation (ADMIN only)",
)
async def get_deactivation_impact(
    employee_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = AdminService(get_db(request))
    try:
        return DeactivationImpactResponse(
            **(
                await service.get_deactivation_impact(
                    employee_id, current_user.get("organization_id")
                )
            )
        )
    except EmployeeNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Employee not found in your organization.",
                instance=f"/api/admin/team/{employee_id}/deactivation-impact",
            ),
        )


@router.post(
    "/team",
    response_model=EmployeeResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create an employee account (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        409: {"description": "Email already registered"},
        422: {"description": "Input Validation Failed"},
    },
)
async def create_employee(
    request: Request,
    data: EmployeeCreateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    POST /api/admin/team

    Creates an admin, manager, or employee account in the admin's
    organization, with independent prospect/agent/buyer dialer access scopes
    for non-admins.
    """
    service = AdminService(get_db(request))

    try:
        employee = await service.create_employee(
            organization_id=current_user.get("organization_id"),
            first_name=data.first_name,
            last_name=data.last_name,
            email=data.email,
            password=data.password,
            role=data.role,
            prospect_dialer_access=data.prospect_dialer_access,
            agent_dialer_access=data.agent_dialer_access,
            buyer_dialer_access=data.buyer_dialer_access,
            can_send_draft_offers=data.can_send_draft_offers,
            can_send_official_offers=data.can_send_official_offers,
            can_manage_dispositions=data.can_manage_dispositions,
            can_prepare_buyer_marketing=data.can_prepare_buyer_marketing,
            can_approve_buyer_marketing=data.can_approve_buyer_marketing,
            can_coordinate_transactions=data.can_coordinate_transactions,
            manager_id=data.manager_id,
            created_by_operator_id=current_user.get("operator_id"),
            created_by_username=current_user.get("username") or current_user.get("sub"),
            program_ids=data.program_ids,
            primary_department=data.primary_department,
            additional_departments=data.additional_departments,
            responsibility_preset=data.responsibility_preset,
            responsibilities=data.responsibilities,
        )
    except EmailTakenError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-email",
                title="Duplicate Resource",
                detail="An account with this email already exists.",
                instance="/api/admin/team",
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
                instance="/api/admin/team",
            ),
        )

    return EmployeeResponse(**employee)


@router.patch(
    "/team/{employee_id}",
    response_model=EmployeeResponse,
    summary="Update an employee (activation, role, scopes) (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        404: {"description": "Employee not found"},
        409: {"description": "Self-deactivation not allowed"},
        422: {"description": "Input Validation Failed"},
    },
)
async def update_employee(
    employee_id: str,
    request: Request,
    data: EmployeeUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/admin/team/{employee_id}

    Toggles account activation (instantly revoking access and releasing the
    employee's claimed lists), or updates role/scopes.
    """
    service = AdminService(get_db(request))

    # clear-vs-ignore PATCH semantics for manager_id (backend/AGENTS.md):
    # omitted -> unchanged; explicit null -> clear the assignment.
    patch_fields = data.model_dump(exclude_unset=True)

    try:
        employee = await service.update_employee(
            organization_id=current_user.get("organization_id"),
            employee_id=employee_id,
            requesting_admin_id=current_user["operator_id"],
            is_active=data.is_active,
            role=data.role,
            prospect_dialer_access=data.prospect_dialer_access,
            agent_dialer_access=data.agent_dialer_access,
            buyer_dialer_access=data.buyer_dialer_access,
            can_send_draft_offers=patch_fields.get("can_send_draft_offers"),
            can_send_official_offers=patch_fields.get("can_send_official_offers"),
            can_manage_dispositions=patch_fields.get("can_manage_dispositions"),
            can_prepare_buyer_marketing=patch_fields.get("can_prepare_buyer_marketing"),
            can_approve_buyer_marketing=patch_fields.get("can_approve_buyer_marketing"),
            can_coordinate_transactions=patch_fields.get("can_coordinate_transactions"),
            receives_inbound_calls=data.receives_inbound_calls,
            manager_id=patch_fields.get("manager_id"),
            manager_id_set="manager_id" in patch_fields,
            requesting_admin_username=current_user.get("username") or current_user.get("sub"),
            program_ids=patch_fields.get("program_ids"),
            training_required=patch_fields.get("training_required"),
            require_requalification=patch_fields.get("require_requalification"),
            primary_department=patch_fields.get("primary_department"),
            primary_department_set="primary_department" in patch_fields,
            additional_departments=patch_fields.get("additional_departments"),
            responsibility_preset=data.responsibility_preset,
            responsibilities=patch_fields.get("responsibilities"),
            confirm_preset_change=data.confirm_preset_change,
            return_untouched_allocations=data.return_untouched_allocations,
        )
    except PresetChangeConfirmationRequiredError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/confirmation-required",
                title="Confirmation Required",
                detail=str(e),
                instance=f"/api/admin/team/{employee_id}",
            ),
        )
    except EmployeeNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail="Employee not found in your organization.",
                instance=f"/api/admin/team/{employee_id}",
            ),
        )
    except SelfModificationError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/self-deactivation",
                title="Action Not Allowed",
                detail="You cannot deactivate your own administrator account.",
                instance=f"/api/admin/team/{employee_id}",
            ),
        )
    except LastAdminError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/conflict",
                title="Conflict",
                detail=(
                    "At least one active administrator must remain in the "
                    "organization. Promote another user before demoting or "
                    "deactivating this administrator."
                ),
                instance=f"/api/admin/team/{employee_id}",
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
                instance=f"/api/admin/team/{employee_id}",
            ),
        )

    return EmployeeResponse(**employee)


@router.get(
    "/audit-log",
    response_model=list[AuditLogEntry],
    summary="List administrative access-change audit entries (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def list_audit_log(
    request: Request,
    target_operator_id: Optional[str] = Query(
        None, description="Filter to one target operator id"
    ),
    limit: int = Query(100, ge=1, le=200, description="Maximum rows to return"),
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/admin/audit-log

    Returns recent changes to operator roles, dialer scopes (prospect/agent/
    buyer), account activation and manager assignments. Organization-scoped.
    """
    service = AdminService(get_db(request))
    entries = await service.list_audit_log(
        current_user.get("organization_id"),
        target_operator_id=target_operator_id,
        limit=limit,
    )
    return [AuditLogEntry(**entry) for entry in entries]


@router.get(
    "/settings",
    response_model=OrgSettingsResponse,
    summary="Read organization telephony settings (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def get_settings(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/admin/settings

    Returns the admin's organization settings that gate telephony behavior
    (the Twilio call-recording toggle and the auto-TTS voicemail drop).
    """
    service = AdminService(get_db(request))
    settings = await service.get_org_settings(current_user.get("organization_id"))
    return OrgSettingsResponse(**settings)


@router.patch(
    "/settings",
    response_model=OrgSettingsResponse,
    summary="Update organization telephony settings (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        422: {"description": "Input Validation Failed"},
    },
)
async def update_settings(
    request: Request,
    data: OrgSettingsUpdateRequest,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/admin/settings

    Updates the admin's organization telephony settings. Every field is
    optional (omitted = unchanged): recording stays a recording-only switch,
    and the auto-TTS voicemail toggle decides whether AMD-detected machines
    get an automatic scripted drop or the operator leaves the voicemail.
    """
    service = AdminService(get_db(request))
    settings = await service.update_org_settings(
        current_user.get("organization_id"),
        call_recordings_enabled=data.call_recordings_enabled,
        auto_tts_voicemail_enabled=data.auto_tts_voicemail_enabled,
        voicemail_tts_message=data.voicemail_tts_message,
        facebook_lead_sms_numbers=data.facebook_lead_sms_numbers,
        offline_forward_number=data.offline_forward_number,
    )
    return OrgSettingsResponse(**settings)
