"""
backend/reports/router.py

FastAPI router for the email-report subscription settings (/api/admin/report-settings).
ADMIN-only: report recipients are organization configuration, the same
authorization tier as the telephony settings (/api/admin/settings).

- GET   /api/admin/report-settings
- PATCH /api/admin/report-settings/{report_type}

Canonical live authorization, demo and training restrictions apply through
require_admin + require_not_demo. Report schedules are fixed per report type;
clients may confirm the fixed schedule but cannot choose an incompatible one.
Thin HTTP layer: all SQL and merge logic live in reports/service.py.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.deps import get_db, require_admin, require_not_demo
from core.errors import problem as create_problem_detail
from reports.schemas import (
    REPORT_CATALOG,
    ReportSettingsResponse,
    ReportSubscriptionResponse,
    ReportSubscriptionUpdateRequest,
)
from reports.service import ReportsService

router = APIRouter(
    prefix="/api/admin/report-settings",
    tags=["reports"],
    dependencies=[Depends(require_not_demo)],
)

ERROR_BASE = "https://dba-system.example.com/errors"


def _validation_error(instance: str, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=create_problem_detail(
            status_code=422,
            error_type=f"{ERROR_BASE}/validation",
            title="Input Validation Failed",
            detail=detail,
            instance=instance,
        ),
    )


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

    Returns one resolved subscription per registered report type from the
    admin's organization explicit rows only (no global default fallback),
    else catalog defaults. Read-only surface for Settings -> Reports.
    """
    service = ReportsService(get_db(request))
    items = await service.get_subscriptions(current_user.get("organization_id"))
    return ReportSettingsResponse(
        items=[ReportSubscriptionResponse(**item) for item in items]
    )


@router.patch(
    "/{report_type}",
    response_model=ReportSubscriptionResponse,
    summary="Set report recipients and enabled state (ADMIN only)",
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
    recipient emails and enable flag. The schedule is fixed by the catalog.
    """
    if report_type not in REPORT_CATALOG:
        raise _validation_error(
            f"/api/admin/report-settings/{report_type}",
            f"Unknown report type '{report_type}'.",
        )

    meta = REPORT_CATALOG[report_type]
    fixed_schedule = str(meta["default_schedule"])
    if body.schedule is not None and body.schedule != fixed_schedule:
        raise _validation_error(
            f"/api/admin/report-settings/{report_type}",
            f"Report '{report_type}' has fixed schedule '{fixed_schedule}'.",
        )

    if body.enabled and not body.recipients:
        raise _validation_error(
            f"/api/admin/report-settings/{report_type}",
            "At least one recipient is required when the report is enabled.",
        )

    service = ReportsService(get_db(request))
    row = await service.upsert_subscription(
        organization_id=current_user.get("organization_id"),
        report_type=report_type,
        recipients=body.recipients,
        schedule=fixed_schedule,
        enabled=body.enabled,
    )

    stored_schedule = row.get("schedule")
    return ReportSubscriptionResponse(
        report_type=report_type,
        label=meta["label"],
        description=meta["description"],
        default_schedule=fixed_schedule,
        allowed_schedules=list(meta["allowed_schedules"]),
        schedule_description=str(meta.get("schedule_description", "")),
        recipients=body.recipients,
        schedule=fixed_schedule,
        stored_schedule=stored_schedule,
        schedule_incompatible=bool(
            stored_schedule and stored_schedule != fixed_schedule
        ),
        enabled=body.enabled,
        is_org_override=True,
        last_sent_at=row.get("last_sent_at"),
    )
