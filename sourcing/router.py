"""
backend/sourcing/router.py

FastAPI router for the sourcing vertical slice (S1 §7).

Thin HTTP layer: validates input via schemas, delegates to SourcingService,
maps domain exceptions to RFC 7807 Problem Details. All SQL and business rules
live in service.py; the BackgroundTasks entry point lives in tasks.py.

Endpoints:
- GET    /api/sourcing/adapters                 eligible-adapter preview
- POST   /api/sourcing/jobs                     202 Accepted (background runner)
- GET    /api/sourcing/jobs/{job_id}            polled by the sourcing modal
- GET    /api/sourcing/jobs/{job_id}/candidates paged candidate preview
- POST   /api/sourcing/jobs/{job_id}/commit     idempotent campaign-list commit
- DELETE /api/sourcing/jobs/{job_id}            discard (candidates deleted)

Auth: prospect-scope (`require_prospect_access`) — sourcing feeds the prospect
power dialer, so it is not an admin-only surface. Cross-org job ids behave as
404 everywhere (existence is never leaked).
"""

from __future__ import annotations

from typing import Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Query,
    Request,
    status,
)

from core.deps import get_db, require_not_demo, require_prospect_access
from core.errors import problem as create_problem_detail
from core.ratelimit import rate_limit
from sourcing.schemas import (
    Destination,
    SourcingAdapterInfo,
    SourcingCandidateListResponse,
    SourcingCommitRequest,
    SourcingCommitResponse,
    SourcingDiscardResponse,
    SourcingJobCreateRequest,
    SourcingJobCreatedResponse,
    SourcingJobResponse,
)
from sourcing.service import (
    JobNotCommittableError,
    NoEligibleAdaptersError,
    SourcingService,
    eligible_adapter_infos,
)

router = APIRouter(prefix="/api/sourcing", tags=["sourcing"])

_ERROR_BASE = "https://dba-system.example.com/errors"


def _problem(
    request: Request,
    *,
    status_code: int,
    error_type: str,
    title: str,
    detail: str,
) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail=create_problem_detail(
            status_code=status_code,
            error_type=f"{_ERROR_BASE}/{error_type}",
            title=title,
            detail=detail,
            instance=request.url.path,
        ),
    )


def _not_found(request: Request) -> HTTPException:
    return _problem(
        request,
        status_code=status.HTTP_404_NOT_FOUND,
        error_type="not-found",
        title="Resource Not Found",
        detail="Sourcing job not found.",
    )


@router.get(
    "/adapters",
    response_model=list[SourcingAdapterInfo],
    summary="Eligible sourcing adapters for a market (prospect scope)",
    description=(
        "Registry-filtered preview: only adapters that match the state/city, "
        "target the chosen destination, and satisfy the phone/spend rule. An "
        "empty list is a valid answer (the modal disables Start Sourcing)."
    ),
)
async def list_sourcing_adapters(
    market_state: str = Query(..., min_length=2, max_length=2),
    market_city: Optional[str] = Query(None),
    destination: Destination = Query("buyer"),
    include_paid: bool = Query(False),
    current_user: dict = Depends(require_prospect_access),
):
    """GET /api/sourcing/adapters — pure registry projection (no SQL)."""
    return [
        SourcingAdapterInfo(**info)
        for info in eligible_adapter_infos(
            market_state, market_city, destination, include_paid
        )
    ]


@router.post(
    "/jobs",
    response_model=SourcingJobCreatedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Start a sourcing job (prospect scope)",
    description=(
        "Creates a pending job and returns 202 — the BackgroundTask runner "
        "claims it and fills sourcing_candidates. 422 when no adapter matches "
        "the market/destination/spend mode."
    ),
    dependencies=[Depends(rate_limit("sourcing-jobs", 10, 60))],
)
async def create_sourcing_job(
    request: Request,
    data: SourcingJobCreateRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_prospect_access),
    _live: dict = Depends(require_not_demo),
):
    """POST /api/sourcing/jobs — queue a job (task-queue pattern)."""
    service = SourcingService(get_db(request))
    try:
        job_id = await service.create_job(data, current_user, background_tasks)
    except NoEligibleAdaptersError:
        raise _problem(
            request,
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            error_type="no-eligible-adapters",
            title="No Sources Available",
            detail=(
                "No sourcing source matches this market, destination, and spend "
                "mode. Pick another market or enable paid enrichment."
            ),
        )
    return SourcingJobCreatedResponse(job_id=job_id)


@router.get(
    "/jobs/{job_id}",
    response_model=SourcingJobResponse,
    summary="Sourcing job status (prospect scope)",
    description=(
        "Powers the modal's live progress: status, derived found/phone counts, "
        "per-source progress, and the committed list id. Polled while running."
    ),
)
async def get_sourcing_job(
    request: Request,
    job_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """GET /api/sourcing/jobs/{job_id} — polled by the sourcing modal."""
    job = await SourcingService(get_db(request)).get_job(job_id, current_user)
    if job is None:
        raise _not_found(request)
    return SourcingJobResponse(**job)


@router.get(
    "/jobs/{job_id}/candidates",
    response_model=SourcingCandidateListResponse,
    summary="Sourcing candidates preview (prospect scope)",
    description=(
        "Paginated normalized candidates for a job, filtered by source, phone "
        "presence, and ZIP. `per_page` is clamped to 1–100."
    ),
)
async def list_sourcing_candidates(
    request: Request,
    job_id: str,
    source_slug: Optional[str] = Query(None),
    has_phone: Optional[bool] = Query(None),
    zip_code: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_prospect_access),
):
    """GET /api/sourcing/jobs/{job_id}/candidates."""
    service = SourcingService(get_db(request))
    job = await service.get_owned_job(job_id, current_user)
    if job is None:
        raise _not_found(request)

    page = max(1, page)
    per_page = min(max(1, per_page), 100)
    result = await service.list_candidates(
        job,
        source_slug=source_slug,
        has_phone=has_phone,
        zip_code=zip_code,
        page=page,
        per_page=per_page,
    )
    return SourcingCandidateListResponse(**result)


@router.post(
    "/jobs/{job_id}/commit",
    response_model=SourcingCommitResponse,
    summary="Commit sourcing candidates into a campaign list (prospect scope)",
    description=(
        "Idempotent: committing an already-committed job returns the same list "
        "and its current lead count. Only a completed job can be committed "
        "(409 otherwise). Buyer destinations create an is_buyer_list prospect "
        "list; agent destinations create an AGENT list."
    ),
    dependencies=[Depends(rate_limit("sourcing-commit", 10, 60))],
)
async def commit_sourcing_job(
    request: Request,
    job_id: str,
    current_user: dict = Depends(require_prospect_access),
    data: Optional[SourcingCommitRequest] = None,
):
    """POST /api/sourcing/jobs/{job_id}/commit."""
    service = SourcingService(get_db(request))
    try:
        result = await service.commit_job(
            job_id,
            current_user,
            list_name_override=data.list_name if data else None,
        )
    except JobNotCommittableError as exc:
        raise _problem(
            request,
            status_code=status.HTTP_409_CONFLICT,
            error_type="job-not-committable",
            title="Job Not Committable",
            detail=str(exc),
        )
    if result is None:
        raise _not_found(request)
    return SourcingCommitResponse(**result)


@router.delete(
    "/jobs/{job_id}",
    response_model=SourcingDiscardResponse,
    summary="Discard a sourcing job (prospect scope)",
    description=(
        "Deletes the job's candidates and marks it discarded. A committed job "
        "cannot be discarded (409) — it is the audit record behind a list."
    ),
    dependencies=[Depends(rate_limit("sourcing-discard", 20, 60))],
)
async def discard_sourcing_job(
    request: Request,
    job_id: str,
    current_user: dict = Depends(require_prospect_access),
):
    """DELETE /api/sourcing/jobs/{job_id}."""
    service = SourcingService(get_db(request))
    try:
        discarded = await service.discard_job(job_id, current_user)
    except JobNotCommittableError as exc:
        raise _problem(
            request,
            status_code=status.HTTP_409_CONFLICT,
            error_type="job-not-committable",
            title="Job Not Committable",
            detail=str(exc),
        )
    if not discarded:
        raise _not_found(request)
    return SourcingDiscardResponse()
