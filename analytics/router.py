"""
backend/analytics/router.py

FastAPI router for analytics & KPI endpoints.

- GET /api/analytics/activity?period=daily|weekly|monthly|yearly|all
- GET /api/analytics/funnel?period=monthly
- GET /api/analytics/sources?period=monthly
- GET /api/analytics/operators?period=daily|weekly|monthly|yearly|all
- GET /api/analytics/team?days=30   (admin/manager team-performance leaderboard)

All endpoints require JWT authentication. Thin HTTP layer: all queries and
period math live in analytics/service.py.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Request, Query

from core.deps import (
    get_db,
    get_current_user,
    get_scoped_operator_ids,
    require_admin,
    require_manager_or_admin,
)
from core.phase4 import require_phase4
from analytics.registry import registry_payload
from analytics.settings import AnalyticsSettingsService
from analytics.schemas import (
    ActivityResponse,
    FunnelResponse,
    SourcesResponse,
    OperatorsResponse,
    OutcomeMetricsResponse,
    TeamMetricsResponse,
    MessagesMetricsResponse,
)
from analytics.messages import MessageMetricsService
from analytics.outcomes import OutcomeMetricsService
from analytics.service import AnalyticsService, Period, period_bounds


router = APIRouter(prefix="/api/analytics", tags=["analytics"])


@router.get("/phase4-config")
async def get_phase4_config(current_user: dict = Depends(get_current_user)):
    """Feature availability signal for legacy/Phase 4 frontend compatibility."""
    from core.feature_flags import phase4_enabled

    enabled = phase4_enabled()
    return {"enabled": enabled, "features": {"performance": enabled, "deals": enabled}}


@router.get("/activity", response_model=ActivityResponse)
async def get_activity(
    request: Request,
    period: Period = Query("daily"),
    current_user: dict = Depends(get_current_user),
):
    """Legacy org-wide activity metrics (org-scoped aggregate, legacy UI)."""
    service = AnalyticsService(get_db(request))
    data = await service.get_activity_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return ActivityResponse(period=period, **data)


@router.get("/funnel", response_model=FunnelResponse)
async def get_funnel(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Legacy org-wide pipeline funnel (org-scoped aggregate, legacy UI)."""
    service = AnalyticsService(get_db(request))
    data = await service.get_funnel_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return FunnelResponse(**data)


@router.get("/sources", response_model=SourcesResponse)
async def get_sources(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(get_current_user),
):
    """Legacy org-wide source performance (org-scoped aggregate, legacy UI)."""
    service = AnalyticsService(get_db(request))
    data = await service.get_sources_by_period(
        period, organization_id=current_user.get("organization_id")
    )
    return SourcesResponse(**data)


@router.get("/operators", response_model=OperatorsResponse)
async def get_operators(
    request: Request,
    period: Period = Query("weekly"),
    current_user: dict = Depends(get_current_user),
):
    """Legacy per-operator leaderboard scoped to self/team/admin."""
    db = get_db(request)
    service = AnalyticsService(db)
    role = current_user.get("role")
    from core.deps import ROLE_ADMIN

    scoped_usernames = None
    if role != ROLE_ADMIN:
        scoped_ids = await get_scoped_operator_ids(current_user, db)
        ids = scoped_ids or []
        if current_user.get("operator_id") and current_user.get("operator_id") not in ids:
            ids = [current_user.get("operator_id")] + list(ids)
        org = current_user.get("organization_id")
        rows = await db.fetch(
            "SELECT username FROM operators WHERE id = ANY($1::TEXT[]) AND ($2::TEXT IS NULL OR organization_id = $2)",
            ids, org,
        )
        scoped_usernames = [r["username"] for r in rows if r.get("username")]
    data = await service.get_operators_by_period(
        period,
        organization_id=current_user.get("organization_id"),
        operator_usernames=scoped_usernames,
    )
    return OperatorsResponse(period=period, **data)


@router.get("/outcomes", response_model=OutcomeMetricsResponse)
async def get_outcome_metrics(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(require_admin),
):
    """Legacy org-wide outcome metrics (admin only)."""
    start, end = period_bounds(period)
    service = OutcomeMetricsService(get_db(request))
    data = await service.get_outcome_metrics(
        start, end, organization_id=current_user.get("organization_id")
    )
    return OutcomeMetricsResponse(**data)


@router.get("/team", response_model=TeamMetricsResponse)
async def get_team(
    request: Request,
    days: int = Query(30, ge=1, le=365),
    current_user: dict = Depends(require_manager_or_admin),
):
    """
    GET /api/analytics/team

    Manager/admin team-performance leaderboard over the last `days` days.
    Respects get_scoped_operator_ids: managers see themselves + direct
    reports, admins see every operator in the organization. Returns
    per-operator dials, talk time, leads claimed, and leads converted.
    """
    db = get_db(request)
    service = AnalyticsService(db)
    operator_ids = await get_scoped_operator_ids(current_user, db)
    data = await service.get_team_last_days(
        days,
        organization_id=current_user.get("organization_id"),
        operator_ids=operator_ids,
    )
    return TeamMetricsResponse(days=days, **data)


@router.get("/messages", response_model=MessagesMetricsResponse)
async def get_messages_metrics(
    request: Request,
    period: Period = Query("monthly"),
    current_user: dict = Depends(require_admin),
):
    """Legacy org-wide SMS metrics (admin only)."""
    service = MessageMetricsService(get_db(request))
    data = await service.get_messages_metrics(
        period, organization_id=current_user.get("organization_id")
    )
    return MessagesMetricsResponse(**data)


@router.get("/registry", dependencies=[Depends(require_phase4)])
async def get_metric_registry(current_user: dict = Depends(get_current_user)):
    """Canonical Phase 4 metric/dimension catalog shared by all surfaces."""
    return registry_payload()


@router.get("/settings", dependencies=[Depends(require_phase4)])
async def get_analytics_settings_endpoint(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    """Organization analytics timezone, thresholds and cohort windows."""
    service = AnalyticsSettingsService(get_db(request))
    return await service.get(current_user.get("organization_id"))


@router.put("/settings", dependencies=[Depends(require_phase4)])
async def update_analytics_settings_endpoint(
    request: Request,
    payload: dict,
    current_user: dict = Depends(require_admin),
):
    """Admin update for analytics timezone/thresholds/cohort windows."""
    service = AnalyticsSettingsService(get_db(request))
    org_id = current_user.get("organization_id")
    if not org_id:
        from fastapi import HTTPException, status
        from core.errors import ERROR_BASE, problem

        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=problem(
                403,
                f"{ERROR_BASE}/forbidden",
                "Forbidden",
                "An organization is required to update analytics settings.",
                request.url.path,
            ),
        )
    try:
        return await service.update(
            org_id,
            payload or {},
            current_user.get("operator_id"),
        )
    except ValueError as exc:
        from fastapi import HTTPException, status
        from core.errors import ERROR_BASE, problem

        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=problem(
                422,
                f"{ERROR_BASE}/validation-error",
                "Validation Error",
                str(exc),
                request.url.path,
            ),
        )


async def _phase4_scope(db, current_user: dict) -> tuple[Optional[list[str]], bool, bool]:
    """Resolve Phase 4 visible operator scope, retaining inactive reports."""
    from core.deps import ROLE_ADMIN, ROLE_MANAGER
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    role = current_user.get("role")
    org = current_user.get("organization_id")
    actor_id = current_user.get("operator_id")
    if role == ROLE_ADMIN:
        return None, True, False
    if role == ROLE_MANAGER:
        rows = await db.fetch(
            """
            SELECT id FROM operators
            WHERE manager_id = $1 AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            actor_id, org,
        )
        return [actor_id] + [r["id"] for r in rows], False, True
    if not actor_id:
        raise HTTPException(
            status_code=403,
            detail=problem(
                403, f"{ERROR_BASE}/forbidden", "Forbidden",
                "Operator identity is required for performance analytics.",
                "/api/analytics/performance",
            ),
        )
    return [actor_id], False, False


@router.get("/performance", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_performance(
    request: Request,
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operator_id: Optional[str] = Query(None),
    view: str = Query("full"),
    sections: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Canonical role-aware performance scorecards (scoped to caller)."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    db = get_db(request)
    try:
        visible, is_admin, is_manager = await _phase4_scope(db, current_user)
    except HTTPException:
        raise
    service = PerformanceAnalyticsService(db)
    parsed_sections = None
    if sections is not None:
        parsed_sections = {s.strip() for s in sections.split(",") if s.strip()}
        allowed_sections = {"scorecards", "workload", "relationships", "data_quality"}
        if not parsed_sections or not parsed_sections.issubset(allowed_sections):
            raise HTTPException(
                status_code=422,
                detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error",
                               "sections must be a comma-separated subset of scorecards, workload, relationships, data_quality.",
                               request.url.path),
            )
    if not 1 <= len(view or "") <= 20:
        pass
    try:
        return await service.get_performance(
            organization_id=current_user.get("organization_id"),
            visible_operator_ids=visible,
            selected_operator_id=operator_id,
            is_admin=is_admin,
            is_manager=is_manager,
            period=period,
            start_date=start_date,
            end_date=end_date,
            sections=parsed_sections,
            view=view,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )


@router.get("/performance/drilldown", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_performance_drilldown(
    request: Request,
    metric: str = Query(...),
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operator_id: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    current_user: dict = Depends(get_current_user),
):
    """Evidence-backed drilldown for a canonical metric (same scope rules)."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    db = get_db(request)
    visible, _, _ = await _phase4_scope(db, current_user)
    service = PerformanceAnalyticsService(db)
    try:
        return await service.drilldown(
            organization_id=current_user.get("organization_id"),
            visible_operator_ids=visible,
            selected_operator_id=operator_id,
            metric=metric,
            period=period,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            offset=offset,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )


@router.get("/relationships", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_relationships(
    request: Request,
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operator_id: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Relationship development metrics (new/progressed/reactivated/overdue)."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    db = get_db(request)
    visible, is_admin, is_manager = await _phase4_scope(db, current_user)
    service = PerformanceAnalyticsService(db)
    try:
        return await service.get_relationships(
            organization_id=current_user.get("organization_id"),
            visible_operator_ids=visible,
            selected_operator_id=operator_id,
            is_admin=is_admin,
            is_manager=is_manager,
            period=period,
            start_date=start_date,
            end_date=end_date,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )


@router.get("/workload/health", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_workload_health(
    request: Request,
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operator_id: Optional[str] = Query(None),
    current_user: dict = Depends(get_current_user),
):
    """Scoped workload/neglect/overdue commitment health from canonical registry."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    db = get_db(request)
    visible, is_admin, is_manager = await _phase4_scope(db, current_user)
    service = PerformanceAnalyticsService(db)
    try:
        return await service.get_workload_health(
            organization_id=current_user.get("organization_id"),
            visible_operator_ids=visible,
            selected_operator_id=operator_id,
            is_admin=is_admin,
            is_manager=is_manager,
            period=period,
            start_date=start_date,
            end_date=end_date,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )


@router.get("/campaigns", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_campaigns(
    request: Request,
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    domain: Optional[str] = Query(None),
    current_user: dict = Depends(require_admin),
):
    """Organization-wide campaign/source/market acquisition effectiveness."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    service = PerformanceAnalyticsService(get_db(request))
    try:
        return await service.get_campaigns(
            organization_id=current_user.get("organization_id"),
            period=period, start_date=start_date, end_date=end_date, domain=domain,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )


@router.get("/cohorts", dependencies=[Depends(require_phase4)], response_model=dict)
async def get_phase4_cohorts(
    request: Request,
    period: str = Query("this_month"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    window_days: Optional[int] = Query(None),
    domain: Optional[str] = Query(None),
    current_user: dict = Depends(require_admin),
):
    """Separate acquisition-cohort effectiveness with observation windows."""
    from analytics.performance import PerformanceAnalyticsService
    from core.errors import ERROR_BASE, problem
    from fastapi import HTTPException

    service = PerformanceAnalyticsService(get_db(request))
    try:
        return await service.get_cohorts(
            organization_id=current_user.get("organization_id"),
            period=period, start_date=start_date, end_date=end_date,
            window_days=window_days, domain=domain,
        )
    except PermissionError as exc:
        raise HTTPException(
            status_code=403,
            detail=problem(403, f"{ERROR_BASE}/forbidden", "Forbidden", str(exc), request.url.path),
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=problem(422, f"{ERROR_BASE}/validation-error", "Validation Error", str(exc), request.url.path),
        )
