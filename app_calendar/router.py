"""
backend/app_calendar/router.py

FastAPI router for the Calendar Full-Month Grid View (Section 3.10).
Polymorphic events system — queries the events table with LEFT JOINs
to leads (for lead-linked events), agents (for agent-linked events), and
buyers (for buyer follow-ups). Buyer events are hidden from callers without
buyer scope.

Endpoints:
- GET /api/calendar — Returns events grouped by date for a given month/year

Auth: Required (Bearer JWT)

Thin HTTP layer: the query and grouping logic live in
app_calendar/service.py.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_db,
    get_current_user,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.errors import not_found, problem as create_problem_detail
from app_calendar.schemas import CalendarResponse
from app_calendar.service import CalendarAssigneeUnavailableError, CalendarService

router = APIRouter(prefix="/api", tags=["calendar"])


@router.get(
    "/calendar",
    response_model=CalendarResponse,
    summary="Get calendar events grouped by date",
    description=(
        "Returns all non-deleted events whose event_time falls within the "
        "requested calendar month — including Completed and Canceled events "
        "of any age, so historical dates remain inspectable — excluding only "
        "trashed events and events linked to soft-deleted leads or buyers. "
        "Buyer follow-ups require buyer scope to appear. Events are "
        "grouped by date (YYYY-MM-DD) and sorted by event_time ASC within "
        "each date group. Defaults to the caller's own appointments (assigned "
        "to them or created by them, plus legacy unassigned rows); admins and "
        "managers may filter by a scoped team member via assignee_id or pass "
        "scope=all (admins: whole organization; managers: self + direct reports)."
    ),
)
async def get_calendar(
    request: Request,
    current_user: dict = Depends(get_current_user),
    year: int = Query(default=None, ge=1),
    month: int = Query(default=None, ge=1, le=12),
    assignee_id: Optional[str] = Query(
        None, description="Filter to appointments assigned to this operator id."
    ),
    scope: Optional[str] = Query(
        None,
        pattern="^(all|mine)$",
        description="'all' returns every appointment the caller may view "
                    "(admin: whole org; manager: self + direct reports). Omit for own.",
    ),
) -> CalendarResponse:
    now = datetime.now(timezone.utc)
    resolved_year = year if year is not None else now.year
    resolved_month = month if month is not None else now.month

    db = get_db(request)
    role = current_user.get("role")
    scoped_ids = await get_scoped_operator_ids(current_user, db)

    # Individual-member filter: non-admins may only pick operators in their
    # scoped set (employee: self; manager: self + direct reports).
    if assignee_id and scoped_ids is not None and assignee_id not in scoped_ids:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You can only view appointments for operators in your team.",
                instance=request.url.path,
            ),
        )

    # "All" toggle is a team-leadership surface: admins see the org, managers
    # see themselves + direct reports. Employees have no all-appointments view.
    if scope == "all" and role not in (ROLE_ADMIN, ROLE_MANAGER):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="Manager or administrator role required to view all appointments.",
                instance=request.url.path,
            ),
        )

    service = CalendarService(db)
    try:
        data = await service.get_month(
            resolved_year, resolved_month,
            organization_id=current_user.get("organization_id"),
            include_lead_events=has_prospect_access(current_user),
            include_agent_events=has_agent_access(current_user),
            include_buyer_events=has_buyer_access(current_user),
            assignee_id=assignee_id,
            scope=scope,
            viewer_operator_id=current_user.get("operator_id"),
            viewer_username=current_user.get("sub"),
            scoped_operator_ids=scoped_ids,
            viewer_is_admin=role == ROLE_ADMIN,
        )
    except CalendarAssigneeUnavailableError as exc:
        raise not_found(str(exc), request.url.path)

    # Phase 5D.6: canonical open commitments (deal handoffs, transaction tasks,
    # assignment execution) due in the requested month for authorized scope.
    data["commitments"] = []
    data["commitments_count"] = 0
    data["commitments_error"] = None
    try:
        from core.feature_flags import phase5d_enabled
        if phase5d_enabled():
            from zoneinfo import ZoneInfo
            from analytics.settings import get_analytics_settings
            from commitments.service import collect_operator_commitments_set

            settings = await get_analytics_settings(db, current_user.get("organization_id"))
            tz_name = (settings or {}).get("timezone") or "America/New_York"
            local_tz = ZoneInfo(tz_name)
            month_start = datetime(resolved_year, resolved_month, 1, tzinfo=local_tz)
            if resolved_month == 12:
                next_month = datetime(resolved_year + 1, 1, 1, tzinfo=local_tz)
            else:
                next_month = datetime(resolved_year, resolved_month + 1, 1, tzinfo=local_tz)
            start_utc = month_start.astimezone(timezone.utc)
            end_utc = next_month.astimezone(timezone.utc)
            if assignee_id:
                commitment_ops = [assignee_id]
            elif scope == "all":
                if scoped_ids is None:
                    rows = await db.fetch(
                        """
                        SELECT id FROM operators
                        WHERE organization_id = $1 AND deleted_at IS NULL AND is_active = 1
                        """,
                        current_user.get("organization_id"),
                    )
                    commitment_ops = [r["id"] for r in rows]
                else:
                    commitment_ops = list(scoped_ids)
            else:
                commitment_ops = [current_user.get("operator_id")]
            entries = await collect_operator_commitments_set(
                db,
                entity="lead",
                organization_id=current_user.get("organization_id"),
                operator_ids=[oid for oid in commitment_ops if oid],
                include_beyond_horizon=True,
            )
            viewer_has_prospect_access = has_prospect_access(current_user)
            deal_specific_types = {
                "deal_handoff", "transaction_task", "assignment_execution",
            }
            by_canonical: dict[str, dict] = {}
            for c in entries:
                # Match ordinary Calendar event domain restrictions: callers
                # without prospect access must not see ordinary prospect
                # commitments, while authorized deal-specific Phase 5D
                # obligations (handoffs/tasks/assignment execution) remain
                # visible to the responsible Dispositions/TC participants.
                if (
                    not viewer_has_prospect_access
                    and c.get("type") not in deal_specific_types
                ):
                    continue
                deadline_raw = c.get("deadline")
                if not deadline_raw:
                    continue
                try:
                    deadline_dt = datetime.fromisoformat(str(deadline_raw).replace("Z", "+00:00"))
                    if deadline_dt.tzinfo is None:
                        deadline_dt = deadline_dt.replace(tzinfo=timezone.utc)
                    deadline_dt = deadline_dt.astimezone(timezone.utc)
                except ValueError:
                    continue
                if not (start_utc <= deadline_dt < end_utc):
                    continue
                canonical_id = c.get("commitment_id")
                if not canonical_id:
                    continue
                meta = c.get("metadata") or {}
                shared_opportunity = bool(meta.get("queue_offer"))
                existing = by_canonical.get(canonical_id)
                if existing:
                    # Shared queue offers appear for every eligible recipient;
                    # manager/admin aggregated views must present one shared
                    # opportunity, not duplicated assigned obligations.
                    if shared_opportunity or existing.get("is_shared_opportunity"):
                        existing["is_shared_opportunity"] = True
                        existing["assigned_operator_id"] = None
                    continue
                by_canonical[canonical_id] = {
                    "canonical_id": canonical_id,
                    "canonical_type": c.get("type"),
                    "label": c.get("label"),
                    "due_at": deadline_dt.isoformat(),
                    "overdue": bool(deadline_dt < now and not c.get("immediate")),
                    "contact_id": c.get("contact_id"),
                    "assigned_operator_id": (
                        None if shared_opportunity else c.get("assigned_operator_id")
                    ),
                    "action_url": c.get("action_url"),
                    "detail_href": c.get("detail_href"),
                    "source_id": c.get("source_record_id"),
                    "is_shared_opportunity": shared_opportunity,
                    "metadata": meta,
                }
            commitment_items = sorted(
                by_canonical.values(),
                key=lambda item: (item["due_at"], item["canonical_id"] or ""),
            )
            data["commitments"] = commitment_items
            data["commitments_count"] = len(commitment_items)
    except Exception:
        # Never silently present a retrieval failure as zero commitments, and
        # never return raw internal exception details to employees.
        import logging
        logging.getLogger("app_calendar").exception("Calendar commitment projection failed")
        data["commitments"] = []
        data["commitments_count"] = 0
        data["commitments_error"] = (
            "Transaction commitments are temporarily unavailable. Please try again."
        )

    return CalendarResponse(**data)
