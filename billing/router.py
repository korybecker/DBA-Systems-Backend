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

Thin HTTP layer: all SQL, cost math, and Twilio interaction live in
billing/service.py (which calls TwilioService — never raw httpx here).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status

from core.deps import get_db, require_admin
from core.errors import problem as create_problem_detail, not_found
from core.ratelimit import rate_limit
from billing.schemas import (
    BillingSummaryResponse,
    ExpenseCreateRequest,
    ExpenseListResponse,
    ExpenseResponse,
    ExpenseUpdateRequest,
    TwilioSyncResponse,
    TwilioUsageResponse,
)
from billing.service import (
    BillingService,
    TwilioNotConfiguredError,
    TwilioSyncError,
)

router = APIRouter(prefix="/api/billing", tags=["billing"])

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
    """Run rate, month-to-date actuals (static + Twilio), and sync freshness."""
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
        current_user.get("organization_id"), body.model_dump()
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
    deleted = await service.delete_expense(expense_id, current_user.get("organization_id"))
    if not deleted:
        raise not_found("Expense not found.", f"/api/billing/expenses/{expense_id}")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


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
