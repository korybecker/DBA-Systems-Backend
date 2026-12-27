"""
backend/agents/router.py

FastAPI router for Agent / Birddog Ledger endpoints.
Based on SYSTEM_DESIGN.md Section 3.6.

Thin HTTP layer: all database operations live in agents/service.py.

Domain scope: every route requires agent-domain access
(core.deps.require_agent_access — admins bypass, other roles need
agent_dialer_access). This also gates the agent trash endpoints, so
operators only see/restore soft-deleted agents inside their allowed domain.
"""

from __future__ import annotations

from typing import Optional
from math import ceil

from fastapi import APIRouter, BackgroundTasks, Depends, Request, HTTPException, status, Query
from fastapi.responses import Response

from core.deps import require_agent_access, get_scoped_operator_ids
from core.errors import problem as create_problem_detail
from core.models import BulkActionRequest
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipReasonRequiredError,
    OwnershipTargetInvalidError,
)
from core.ratelimit import rate_limit
from agents.schemas import (
    AgentCreateRequest,
    AgentSignupRequest,
    AgentUpdateRequest,
    AgentNoAnswerRequest,
    AgentPersonalPhoneRequest,
    AgentResponse,
    AgentListResponse,
    OwnershipUpdateRequest,
    BulkOwnershipUpdateRequest,
    BulkOwnershipUpdateResponse,
    OwnershipHistoryEntry,
    AgentRelationshipUpdateRequest,
    RelationshipHistoryEntry,
    MeaningfulInteractionRequest,
)
from agents.service import AgentService, AgentValidationError


router = APIRouter(prefix="/api/agents", tags=["agents"])


async def _resolve_owner_filter(
    owner: Optional[str], current_user: dict, db
) -> Optional[str]:
    """
    Translate the shared ownership filter vocabulary into a service filter.

    all/omitted -> None; mine -> current operator id; unassigned -> sentinel;
    any other value is an operator id, validated against the caller's scope.
    """
    value = owner.strip() if isinstance(owner, str) else ""
    if not value or value == "all":
        return None
    if value == "mine":
        return current_user.get("operator_id")
    if value == "unassigned":
        return "__unassigned__"
    if value == "inactive":
        return "__inactive__"
    scoped = await get_scoped_operator_ids(current_user, db)
    if scoped is not None and value not in scoped:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=create_problem_detail(
                status_code=403,
                error_type="https://dba-system.example.com/errors/forbidden",
                title="Forbidden",
                detail="You cannot filter by a representative outside your scope.",
                instance="/api/agents",
            ),
        )
    return value


def _ownership_forbidden(request: Request, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=create_problem_detail(
            status_code=403,
            error_type="https://dba-system.example.com/errors/forbidden",
            title="Forbidden",
            detail=detail,
            instance=request.url.path,
        ),
    )


@router.post(
    "/signup",
    response_model=AgentResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Public agent self-registration (main website form)",
    responses={
        409: {
            "description": "Duplicate email conflict",
            "content": {
                "application/problem+json": {
                    "example": {
                        "type": "https://dba-system.example.com/errors/duplicate-resource",
                        "title": "Duplicate Resource",
                        "status": 409,
                        "detail": "An agent with this email already exists.",
                        "instance": "/api/agents/signup",
                    }
                }
            }
        }
    },
)
async def signup_agent(
    request: Request,
    data: AgentSignupRequest,
    # Enrollment spam throttle — same policy as buyer/org signup.
    _limited: None = Depends(rate_limit("agent-signup", 5, 60)),
):
    """
    POST /api/agents/signup

    Public endpoint (no auth) used by the drivenbyassets.com agent form.
    Responds 201 with the created agent (assigned to the seeded
    'agent-website-list' pipeline), or 409 (RFC 7807) when the email is
    already registered (single generic message — no enumeration).
    """
    service = AgentService(request.app.state.db)
    try:
        agent_id = await service.signup_agent(data.model_dump())
    except AgentValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation-error",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=create_problem_detail(
                status_code=409,
                error_type="https://dba-system.example.com/errors/duplicate-resource",
                title="Duplicate Resource",
                detail="An agent with this email already exists.",
                instance=request.url.path,
            ),
        )

    agent = await service.get_agent_by_id(agent_id)
    return AgentResponse(**agent)


@router.post(
    "",
    response_model=AgentResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        401: {"description": "Unauthorized"},
        409: {
            "description": "Duplicate email conflict",
            "content": {
                "application/problem+json": {
                    "example": {
                        "type": "https://dba-system.example.com/errors/duplicate-email",
                        "title": "Duplicate Resource",
                        "status": 409,
                        "detail": "An agent with email 'test@example.com' already exists.",
                        "instance": "/api/agents"
                    }
                }
            }
        }
    }
)
async def create_agent(
    request: Request,
    data: AgentCreateRequest,
    current_user: dict = Depends(require_agent_access)
):
    """
    Create a new agent.

    Per SYSTEM_DESIGN.md Section 3.6 POST /api/agents.
    """
    service = AgentService(request.app.state.db)

    try:
        agent_id = await service.create_agent(
            data.model_dump(),
            organization_id=current_user.get("organization_id"),
            acquired_by_operator_id=current_user.get("operator_id"),
        )
        agent = await service.get_agent_detail(agent_id, organization_id=current_user.get("organization_id"))
        return AgentResponse(**agent)
    except AgentValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation-error",
                "title": "Validation Error",
                "status": 422,
                "detail": str(e),
                "instance": "/api/agents",
            },
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "type": "https://dba-system.example.com/errors/duplicate-email",
                "title": "Duplicate Resource",
                "status": 409,
                "detail": str(e),
                "instance": "/api/agents",
            },
        )


@router.get(
    "",
    response_model=AgentListResponse,
    responses={
        401: {"description": "Unauthorized"},
    }
)
async def list_agents(
    request: Request,
    status: Optional[str] = None,
    list_id: Optional[str] = None,
    search: Optional[str] = None,
    market: Optional[str] = None,
    exclude_market_lists: bool = Query(
        False,
        description=(
            "Exclude agents whose list is an ingest-created City/State market "
            "queue (auto_prune=1). Used by ad-hoc power dialing so freshly "
            "scraped market lists are not re-dialed from the global view."
        ),
    ),
    queue_order: bool = Query(
        False,
        description=(
            "Stable created_at/id order for paged dialer queues. Dialing "
            "mutates last_contacted_at, so the default order would reshuffle "
            "offset pages mid-session."
        ),
    ),
    page: int = 1,
    per_page: int = 50,
    owner: Optional[str] = Query(
        None,
        description=(
            "Relationship-ownership filter: all (default), mine, unassigned, "
            "inactive, or an operator id in the caller's permitted scope."
        ),
    ),
    acquisition_method: Optional[str] = Query(
        None,
        description=(
            "Acquisition attribution filter: listing_scrape, directory_scrape, "
            "csv_import, website_registration, referral, inbound, manual_entry, "
            "prospect_conversion, other, unknown, or directory (Directory-origin agents)."
        ),
    ),
    current_user: dict = Depends(require_agent_access)
):
    """
    List agents with optional status filter, search, market filter, and pagination.

    Per SYSTEM_DESIGN.md Section 3.6 GET /api/agents.
    Default sort: last_contacted_at DESC (NULLs last). The No-Answer redial
    list (agent-no-answer-list) is the exception — it sorts ascending so the
    most recently no-answered agent rotates to the bottom of the queue.
    """
    service = AgentService(request.app.state.db)

    # Clamp pagination bounds before the service (mirrors leads/router.py);
    # get_agents clamps again because the service must not trust its caller.
    page = max(1, page)
    per_page = min(max(1, per_page), 100)

    owner_filter = await _resolve_owner_filter(owner, current_user, request.app.state.db)

    agents, total = await service.get_agents(
        status=status,
        list_id=list_id,
        search=search,
        market=market,
        exclude_market_lists=exclude_market_lists,
        queue_order=queue_order,
        page=page,
        per_page=per_page,
        organization_id=current_user.get("organization_id"),
        owner_filter=owner_filter,
        acquisition_method=acquisition_method if isinstance(acquisition_method, str) else None,
    )

    pages = ceil(total / per_page) if per_page > 0 else 0

    return AgentListResponse(
        items=[AgentResponse(**a) for a in agents],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages
    )

@router.get(
    "/trash",
    response_model=AgentListResponse,
    responses={
        401: {"description": "Unauthorized"},
    }
)
async def list_trashed_agents(
    request: Request,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=100),
    current_user: dict = Depends(require_agent_access)
):
    """
    List all soft-deleted agents with pagination.
    """
    service = AgentService(request.app.state.db)
    agents, total = await service.get_trashed_agents(
        page=page, per_page=per_page,
        organization_id=current_user.get("organization_id"),
    )
    pages = ceil(total / per_page) if total > 0 else 0

    return AgentListResponse(
        items=[AgentResponse(**a) for a in agents],
        total=total,
        page=page,
        per_page=per_page,
        pages=pages,
    )

@router.post("/trash/bulk-restore", summary="Bulk restore trashed agents")
async def bulk_restore_agents(
    request: Request,
    data: BulkActionRequest,
    current_user: dict = Depends(require_agent_access)
):
    service = AgentService(request.app.state.db)
    count = await service.bulk_restore(data.ids, organization_id=current_user.get("organization_id"))
    return {"restored_count": count}

@router.post("/trash/bulk-permanent-delete", summary="Bulk permanent delete agents")
async def bulk_permanent_delete_agents(
    request: Request,
    data: BulkActionRequest,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_agent_access)
):
    service = AgentService(request.app.state.db)
    count = await service.bulk_permanent_delete(
        data.ids,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return {"deleted_count": count}

@router.post("/trash/empty", summary="Empty the trash for agents")
async def empty_agents_trash(
    request: Request,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_agent_access)
):
    service = AgentService(request.app.state.db)
    count = await service.empty_trash(
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )
    return {"deleted_count": count}

@router.post(
    "/bulk-ownership",
    response_model=BulkOwnershipUpdateResponse,
    summary="Bulk assign, reassign, or remove agent relationship ownership",
)
async def bulk_update_agent_ownership(
    request: Request,
    data: BulkOwnershipUpdateRequest,
    current_user: dict = Depends(require_agent_access),
):
    """POST /api/agents/bulk-ownership — managers/admins and permitted self-assign."""
    service = AgentService(request.app.state.db)
    ids = data.agent_ids or []
    if not ids:
        return BulkOwnershipUpdateResponse(updated=0, entity_ids=[])
    scoped = await get_scoped_operator_ids(current_user, request.app.state.db)
    try:
        result = await service.bulk_update_agent_ownership(
            ids,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise _ownership_forbidden(request, str(exc))
    except OwnershipReasonRequiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except OwnershipTargetInvalidError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    return BulkOwnershipUpdateResponse(**result)


@router.get(
    "/{agent_id}/ownership-history",
    response_model=list[OwnershipHistoryEntry],
    summary="Audited relationship-ownership history for an agent",
)
async def get_agent_ownership_history(
    request: Request,
    agent_id: str,
    current_user: dict = Depends(require_agent_access),
):
    service = AgentService(request.app.state.db)
    history = await service.get_agent_ownership_history(
        agent_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=request.url.path,
            ),
        )
    return [OwnershipHistoryEntry(**entry) for entry in history]


@router.put(
    "/{agent_id}/owner",
    response_model=AgentResponse,
    summary="Assign, reassign, or remove an agent's relationship owner",
)
async def update_agent_owner(
    request: Request,
    agent_id: str,
    data: OwnershipUpdateRequest,
    current_user: dict = Depends(require_agent_access),
):
    """PUT /api/agents/{agent_id}/owner — null removes ownership."""
    service = AgentService(request.app.state.db)
    scoped = await get_scoped_operator_ids(current_user, request.app.state.db)
    try:
        agent = await service.update_agent_ownership(
            agent_id,
            data.owner_operator_id,
            actor_operator_id=current_user.get("operator_id"),
            actor_role=current_user.get("role"),
            organization_id=current_user.get("organization_id"),
            scoped_operator_ids=scoped,
            reason=data.reason,
        )
    except OwnershipForbiddenError as exc:
        raise _ownership_forbidden(request, str(exc))
    except OwnershipReasonRequiredError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    except OwnershipTargetInvalidError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=request.url.path,
            ),
        )
    return AgentResponse(**agent)


@router.post(
    "/{agent_id}/no-answer",
    response_model=AgentResponse,
    summary="Record a power-dialer No Answer disposition",
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found"},
    },
)
async def record_agent_no_answer(
    request: Request,
    agent_id: str,
    data: AgentNoAnswerRequest,
    current_user: dict = Depends(require_agent_access),
):
    """
    Record a No Answer from the agent power dialer.

    Increments the monotonic no_answer_count, reassigns the agent to the
    No-Answer redial list, and stamps last_contacted_at. This is the ONLY
    surface that may increment the counter — the details-modal status change
    no longer offers No Answer — so the redial queue always terminates.
    """
    service = AgentService(request.app.state.db)
    agent = await service.record_no_answer(
        agent_id,
        description=data.description,
        organization_id=current_user.get("organization_id"),
    )

    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found",
                "instance": f"/api/agents/{agent_id}/no-answer",
            },
        )

    return AgentResponse(**agent)


@router.post(
    "/{agent_id}/personal-phone",
    response_model=AgentResponse,
    summary="Record a directory agent's personal phone number (power dialer)",
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found"},
        422: {"description": "Invalid phone or agent is not a directory agent"},
    },
)
async def set_agent_personal_phone(
    request: Request,
    agent_id: str,
    data: AgentPersonalPhoneRequest,
    current_user: dict = Depends(require_agent_access),
):
    """
    Promote a directory agent's personal phone number to the dialed primary.

    Directory imports only carry the public directory/office line, so the
    agent power dialer lets operators record the agent's personal number. The
    personal number becomes the primary `phone` (used by calls and SMS) with
    phone_type='direct'; the old directory number is preserved as the
    secondary contact.
    """
    service = AgentService(request.app.state.db)

    try:
        agent = await service.set_personal_phone(
            agent_id,
            data.phone,
            organization_id=current_user.get("organization_id"),
        )
    except AgentValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation-error",
                title="Validation Error",
                detail=str(e),
                instance=f"/api/agents/{agent_id}/personal-phone",
            ),
        )

    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=f"/api/agents/{agent_id}/personal-phone",
            ),
        )

    return AgentResponse(**agent)


@router.patch(
    "/{agent_id}/relationship",
    response_model=AgentResponse,
    summary="Explicitly change an agent's relationship status",
)
async def update_agent_relationship(
    request: Request,
    agent_id: str,
    data: AgentRelationshipUpdateRequest,
    current_user: dict = Depends(require_agent_access),
):
    """Explicit relationship action: status, structured reason, notes, check-in override."""
    service = AgentService(request.app.state.db)
    kwargs = {"reason": data.reason, "notes": data.notes}
    if "next_check_in_at" in data.model_fields_set:
        kwargs["next_check_in_at"] = data.next_check_in_at
    try:
        agent = await service.update_agent_relationship(
            agent_id,
            data.status,
            organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
            actor_username=current_user.get("sub"),
            actor_role=current_user.get("role"),
            **kwargs,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=create_problem_detail(
                status_code=422,
                error_type="https://dba-system.example.com/errors/validation",
                title="Validation Error",
                detail=str(exc),
                instance=request.url.path,
            ),
        )
    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=request.url.path,
            ),
        )
    return AgentResponse(**agent)


@router.get(
    "/{agent_id}/relationship-history",
    response_model=list[RelationshipHistoryEntry],
    summary="Audited relationship status history for an agent",
)
async def get_agent_relationship_history(
    request: Request,
    agent_id: str,
    current_user: dict = Depends(require_agent_access),
):
    service = AgentService(request.app.state.db)
    history = await service.get_agent_relationship_history(
        agent_id, organization_id=current_user.get("organization_id")
    )
    if history is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=request.url.path,
            ),
        )
    return [RelationshipHistoryEntry(**entry) for entry in history]


@router.post(
    "/{agent_id}/meaningful-interaction",
    response_model=AgentResponse,
    summary="Explicitly record a meaningful conversation with an agent",
)
async def record_agent_meaningful_interaction(
    request: Request,
    agent_id: str,
    data: MeaningfulInteractionRequest,
    current_user: dict = Depends(require_agent_access),
):
    service = AgentService(request.app.state.db)
    agent = await service.record_agent_meaningful_interaction(
        agent_id,
        notes=data.notes,
        call_sid=data.call_sid,
        sms_message_id=data.sms_message_id,
        source_type=data.source_type,
        source_id=data.source_id,
        occurred_at=data.occurred_at,
        logged_by_operator_id=current_user.get("operator_id"),
        organization_id=current_user.get("organization_id"),
    )
    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=create_problem_detail(
                status_code=404,
                error_type="https://dba-system.example.com/errors/not-found",
                title="Resource Not Found",
                detail=f"Agent with id '{agent_id}' not found",
                instance=request.url.path,
            ),
        )
    return AgentResponse(**agent)


@router.get(
    "/{agent_id}",
    response_model=AgentResponse,
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found"},
    }
)
async def get_agent(
    request: Request,
    agent_id: str,
    current_user: dict = Depends(require_agent_access)
):
    """
    Get a single agent by ID.

    Per SYSTEM_DESIGN.md Section 3.6 GET /api/agents/{id}.
    """
    service = AgentService(request.app.state.db)
    agent = await service.get_agent_detail(agent_id, organization_id=current_user.get("organization_id"))

    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found",
                "instance": f"/api/agents/{agent_id}",
            },
        )

    return AgentResponse(**agent)


@router.patch(
    "/{agent_id}",
    response_model=AgentResponse,
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found"},
    }
)
async def update_agent(
    request: Request,
    agent_id: str,
    data: AgentUpdateRequest,
    current_user: dict = Depends(require_agent_access)
):
    """
    Update an agent.

    Per SYSTEM_DESIGN.md Section 3.6 PATCH /api/agents/{id}.
    """
    service = AgentService(request.app.state.db)

    # exclude_unset so omitted fields are ignored, but explicit nulls
    # (e.g. list_id=null to clear a list assignment) still reach the service.
    update_data = data.model_dump(exclude_unset=True)
    update_data["_actor_role"] = current_user.get("role")
    update_data["_trigger_source"] = "agent_patch"

    try:
        agent = await service.update_agent(
            agent_id, update_data,
            operator_id=current_user.get("sub"),
            organization_id=current_user.get("organization_id"),
            actor_operator_id=current_user.get("operator_id"),
        )
    except AgentValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "type": "https://dba-system.example.com/errors/validation-error",
                "title": "Validation Error",
                "status": 422,
                "detail": str(e),
                "instance": f"/api/agents/{agent_id}",
            },
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "type": "https://dba-system.example.com/errors/duplicate-email",
                "title": "Duplicate Resource",
                "status": 409,
                "detail": str(e),
                "instance": f"/api/agents/{agent_id}",
            },
        )

    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found",
                "instance": f"/api/agents/{agent_id}",
            },
        )

    detail = await service.get_agent_detail(agent_id, organization_id=current_user.get("organization_id"))
    return AgentResponse(**(detail or agent))


@router.post(
    "/{agent_id}/restore",
    response_model=AgentResponse,
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found in trash"},
    }
)
async def restore_agent(
    request: Request,
    agent_id: str,
    current_user: dict = Depends(require_agent_access)
):
    """
    Restore a soft-deleted agent from trash.
    """
    service = AgentService(request.app.state.db)
    agent = await service.restore_agent(agent_id, organization_id=current_user.get("organization_id"))

    if agent is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found in trash.",
                "instance": f"/api/agents/{agent_id}/restore",
            },
        )

    return AgentResponse(**agent)


@router.delete(
    "/{agent_id}/permanent",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found in trash"},
    }
)
async def permanent_delete_agent(
    request: Request,
    agent_id: str,
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(require_agent_access)
):
    """
    Permanently delete a soft-deleted agent from trash.
    """
    service = AgentService(request.app.state.db)
    deleted = await service.permanent_delete_agent(
        agent_id,
        organization_id=current_user.get("organization_id"),
        background_tasks=background_tasks,
    )

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found in trash.",
                "instance": f"/api/agents/{agent_id}/permanent",
            },
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT    )


@router.delete(
    "/{agent_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        401: {"description": "Unauthorized"},
        404: {"description": "Agent not found"},
    }
)
async def delete_agent(
    request: Request,
    agent_id: str,
    current_user: dict = Depends(require_agent_access)
):
    """
    Soft-delete an agent.

    Per SYSTEM_DESIGN.md Section 3.6 DELETE /api/agents/{id}.
    Sets deleted_at to current UTC timestamp.
    """
    service = AgentService(request.app.state.db)

    deleted = await service.delete_agent(agent_id, organization_id=current_user.get("organization_id"))

    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "type": "https://dba-system.example.com/errors/not-found",
                "title": "Resource Not Found",
                "status": 404,
                "detail": f"Agent with id '{agent_id}' not found",
                "instance": f"/api/agents/{agent_id}",
            },
        )

    return Response(status_code=status.HTTP_204_NO_CONTENT)
