"""
backend/billing/router.py

FastAPI router for the Billing & Infrastructure Expenses module
(/api/billing). ADMIN-only: infrastructure costs are platform-owner
bookkeeping, not operator data.

- GET    /api/billing/summary
- GET    /api/billing/expenses?page=&per_page=
- POST   /api/billing/expenses
- PATCH  /api/billing/expenses/{expense_id}
- DELETE /api/billing/expenses/{expense_id}
- GET    /api/billing/twilio-usage?days=30
- POST   /api/billing/twilio-usage/sync
- GET    /api/billing/meta-usage?days=30
- POST   /api/billing/meta-usage/sync
- GET    /api/billing/report?format=csv

Thin HTTP layer: all SQL, cost math, and upstream interaction live in
billing/service.py (which calls TwilioService / MetaAdsService — never raw
httpx here). The CSV body is produced by the pure billing/report.py renderer.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status

from core.deps import get_db, require_admin, require_not_demo
from core.errors import problem as create_problem_detail, not_found
from core.ratelimit import rate_limit
from billing.report import render_expense_report_csv
from billing.schemas import (
    BillingSummaryResponse,
    ExpenseCreateRequest,
    ExpenseListResponse,
    ExpenseResponse,
    ExpenseUpdateRequest,
    MetaSyncResponse,
    MetaUsageResponse,
    TwilioSyncResponse,
    TwilioUsageResponse,
)
from billing.service import (
    BillingService,
    MetaAdsNotConfiguredError,
    MetaSyncError,
    TwilioNotConfiguredError,
    TwilioSyncError,
)

# Platform-owner bookkeeping (real Twilio/Meta spend + expenses) is never
# exposed to the read-only demo tenant, even if its operator role changes.
router = APIRouter(
    prefix="/api/billing",
    tags=["billing"],
    dependencies=[Depends(require_not_demo)],
)

ERROR_BASE = "https://dba-system.example.com/errors"


@router.get(
    "/summary",
    response_model=BillingSummaryResponse,
    summary="Billing summary (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def get_summary(
    request: Request,
    current_user: dict = Depends(require_admin),
):
    """Run rate, month-to-date actuals (static + Twilio + Meta), and sync freshness."""
    service = BillingService(get_db(request))
    data = await service.get_summary(current_user.get("organization_id"))
    return BillingSummaryResponse(**data)


@router.get(
    "/expenses",
    response_model=ExpenseListResponse,
    summary="List static infrastructure expenses (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def list_expenses(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_admin),
):
    """Paginated static expenses for the admin's organization."""
    # Clamp again at the boundary even though the service clamps too.
    page = max(1, page)
    per_page = min(max(1, per_page), 100)

    service = BillingService(get_db(request))
    items, total = await service.list_expenses(
        current_user.get("organization_id"), page=page, per_page=per_page
    )
    pages = (total + per_page - 1) // per_page if total else 0
    return ExpenseListResponse(
        items=[ExpenseResponse(**item) for item in items],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )


@router.post(
    "/expenses",
    response_model=ExpenseResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a static expense (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        422: {"description": "Input Validation Failed"},
    },
)
async def create_expense(
    body: ExpenseCreateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = BillingService(get_db(request))
    created = await service.create_expense(
        current_user.get("organization_id"),
        body.model_dump(),
        actor_operator_id=current_user.get("operator_id"),
    )
    return ExpenseResponse(**created)


@router.patch(
    "/expenses/{expense_id}",
    response_model=ExpenseResponse,
    summary="Update a static expense (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        404: {"description": "Resource Not Found"},
        422: {"description": "Input Validation Failed"},
    },
)
async def update_expense(
    expense_id: str,
    body: ExpenseUpdateRequest,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = BillingService(get_db(request))
    updated = await service.update_expense(
        expense_id,
        current_user.get("organization_id"),
        body.model_dump(exclude_unset=True),
        actor_operator_id=current_user.get("operator_id"),
    )
    if updated is None:
        raise not_found("Expense not found.", f"/api/billing/expenses/{expense_id}")
    return ExpenseResponse(**updated)


@router.delete(
    "/expenses/{expense_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Soft-delete a static expense (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        404: {"description": "Resource Not Found"},
    },
)
async def delete_expense(
    expense_id: str,
    request: Request,
    current_user: dict = Depends(require_admin),
):
    service = BillingService(get_db(request))
    deleted = await service.delete_expense(
        expense_id,
        current_user.get("organization_id"),
        actor_operator_id=current_user.get("operator_id"),
    )
    if not deleted:
        raise not_found("Expense not found.", f"/api/billing/expenses/{expense_id}")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/report",
    summary="Download the month-to-date expense report (ADMIN only)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        422: {"description": "Input Validation Failed"},
    },
)
async def download_expense_report(
    request: Request,
    format: str = Query("csv", description="Report format (csv)"),
    current_user: dict = Depends(require_admin),
):
    """
    On-demand expense report — the same month-to-date figures as the
    Financial Summary email, serialized as a downloadable CSV (tax/accounting
    friendly) so an admin never has to wait for the scheduled report.
    """
    if format != "csv":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type=f"{ERROR_BASE}/validation",
                title="Input Validation Failed",
                detail="Unsupported report format; only 'csv' is available.",
                instance="/api/billing/report",
            ),
        )

    service = BillingService(get_db(request))
    report = await service.get_expense_report(current_user.get("organization_id"))
    csv_body = render_expense_report_csv(report)

    # Month bucket for a stable, sortable filename.
    period = str(report.get("period_start") or "")[:7] or "report"
    filename = f"billing-expense-report-{period}.csv"
    return Response(
        content=csv_body,
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get(
    "/twilio-usage",
    response_model=TwilioUsageResponse,
    summary="Twilio usage costs by category and day (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def get_twilio_usage(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(require_admin),
):
    """
    Usage from the local snapshot cache. Triggers an on-demand Twilio sync
    when snapshots are stale; a failed refresh serves stale data with
    stale=true instead of failing the page.
    """
    service = BillingService(get_db(request))
    data = await service.get_twilio_usage(days)
    return TwilioUsageResponse(**data)


@router.post(
    "/twilio-usage/sync",
    response_model=TwilioSyncResponse,
    summary="Force a Twilio usage sync (ADMIN only, rate-limited)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        429: {"description": "Too Many Requests"},
        502: {"description": "Twilio Sync Failed"},
        503: {"description": "Twilio Not Configured"},
    },
)
async def sync_twilio_usage(
    request: Request,
    current_user: dict = Depends(require_admin),
    _limited: None = Depends(rate_limit("billing-twilio-sync", 10, 3600)),
):
    """Explicit refresh for the UI sync button or an external cron caller."""
    service = BillingService(get_db(request))
    try:
        result = await service.sync_twilio_usage()
    except TwilioNotConfiguredError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=create_problem_detail(
                status_code=503,
                error_type=f"{ERROR_BASE}/billing-twilio-not-configured",
                title="Twilio Not Configured",
                detail="Twilio credentials are not configured on this server.",
                instance="/api/billing/twilio-usage/sync",
            ),
        )
    except TwilioSyncError:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=create_problem_detail(
                status_code=502,
                error_type=f"{ERROR_BASE}/billing-sync-failed",
                title="Twilio Sync Failed",
                detail="Could not retrieve usage records from Twilio. Try again later.",
                instance="/api/billing/twilio-usage/sync",
            ),
        )
    return TwilioSyncResponse(synced=True, **result)


@router.get(
    "/meta-usage",
    response_model=MetaUsageResponse,
    summary="Meta ad spend by day (ADMIN only)",
    responses={401: {"description": "Authentication Failed"}, 403: {"description": "Forbidden"}},
)
async def get_meta_usage(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(require_admin),
):
    """
    Ad spend from the local snapshot cache. Triggers an on-demand Meta sync
    when snapshots are stale; a failed refresh serves stale data with
    stale=true instead of failing the page.
    """
    service = BillingService(get_db(request))
    data = await service.get_meta_usage(days)
    return MetaUsageResponse(**data)


@router.post(
    "/meta-usage/sync",
    response_model=MetaSyncResponse,
    summary="Force a Meta ad spend sync (ADMIN only, rate-limited)",
    responses={
        401: {"description": "Authentication Failed"},
        403: {"description": "Forbidden"},
        429: {"description": "Too Many Requests"},
        502: {"description": "Meta Sync Failed"},
        503: {"description": "Meta Not Configured"},
    },
)
async def sync_meta_usage(
    request: Request,
    current_user: dict = Depends(require_admin),
    _limited: None = Depends(rate_limit("billing-meta-sync", 10, 3600)),
):
    """Explicit refresh for the UI sync button or an external cron caller."""
    service = BillingService(get_db(request))
    try:
        result = await service.sync_meta_spend()
    except MetaAdsNotConfiguredError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=create_problem_detail(
                status_code=503,
                error_type=f"{ERROR_BASE}/billing-meta-not-configured",
                title="Meta Ads Not Configured",
                detail="Meta ad account credentials are not configured on this server.",
                instance="/api/billing/meta-usage/sync",
            ),
        )
    except MetaSyncError:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=create_problem_detail(
                status_code=502,
                error_type=f"{ERROR_BASE}/billing-sync-failed",
                title="Meta Sync Failed",
                detail=(
                    "Could not retrieve ad spend from Meta. Verify "
                    "META_AD_ACCOUNT_ID and that FACEBOOK_ACCESS_TOKEN has the "
                    "ads_read permission; the server logs record Meta's error code."
                ),
                instance="/api/billing/meta-usage/sync",
            ),
        )
    return MetaSyncResponse(synced=True, **result)
