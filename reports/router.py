"""
backend/reports/router.py

FastAPI router for the email-report subscription settings (/api/admin/report-settings).
ADMIN-only: report recipients are organization configuration, the same
authorization tier as the telephony settings (/api/admin/settings).

- GET   /api/admin/report-settings
- PATCH /api/admin/report-settings/{report_type}

Thin HTTP layer: all SQL and merge logic live in reports/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.deps import get_db, require_admin
from core.errors import problem as create_problem_detail
from reports.schemas import (
    REPORT_CATALOG,
    ReportSettingsResponse,
    ReportSubscriptionResponse,
    ReportSubscriptionUpdateRequest,
)
from reports.service import ReportsService

router = APIRouter(prefix="/api/admin/report-settings", tags=["reports"])

ERROR_BASE = "https://dba-system.example.com/errors"


@router.get(
    "",
    response_model=ReportSettingsResponse,
    summary="List report subscriptions (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def list_report_settings(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    GET /api/admin/report-settings

    Returns one resolved subscription per registered report type: the
    admin's organization row when present, else the global default row,
    else catalog defaults. Read-only surface for the Settings -> Reports
    panel.
    """
    service = ReportsService(get_db(request))
    items = await service.get_subscriptions(current_user.get("organization_id"))
    return ReportSettingsResponse(
        items=[ReportSubscriptionResponse(**item) for item in items]
    )


@router.patch(
    "/{report_type}",
    response_model=ReportSubscriptionResponse,
    summary="Set report recipients and schedule (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        422: {"description": "Input Validation Failed"},
    },
)
async def update_report_settings(
    report_type: str,
    body: ReportSubscriptionUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """
    PATCH /api/admin/report-settings/{reportType}

    Upserts the admin's organization subscription row for report_type:
    recipient emails, delivery schedule, and enable flag. The org row
    shadows the global default for this organization.
    """
    if report_type not in REPORT_CATALOG:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type=f"{ERROR_BASE}/validation",
                title="Input Validation Failed",
                detail=f"Unknown report type '{report_type}'.",
                instance=f"/api/admin/report-settings/{report_type}",
            ),
        )

    service = ReportsService(get_db(request))
    row = await service.upsert_subscription(
        organization_id=current_user.get("organization_id"),
        report_type=report_type,
        recipients=body.recipients,
        schedule=body.schedule,
        enabled=body.enabled,
    )

    meta = REPORT_CATALOG[report_type]
    return ReportSubscriptionResponse(
        report_type=report_type,
        label=meta["label"],
        description=meta["description"],
        default_schedule=meta["default_schedule"],
        allowed_schedules=list(meta["allowed_schedules"]),
        recipients=body.recipients,
        schedule=body.schedule,
        enabled=body.enabled,
        is_org_override=True,
        last_sent_at=row.get("last_sent_at"),
    )
