"""
backend/agents/router.py

FastAPI router for Agent / Birddog Ledger endpoints.
Based on SYSTEM_DESIGN.md Section 3.6.
"""

from __future__ import annotations

from typing import Optional
from pydantic import BaseModel
from math import ceil

from fastapi import APIRouter, Depends, Request, HTTPException, status, Query
from fastapi.responses import Response

from agents.schemas import (
    AgentCreateRequest,
    AgentUpdateRequest,
    AgentResponse,
    AgentListResponse,
)
from leads.router import get_current_user


router = APIRouter(prefix="/api/agents", tags=["agents"])

class BulkActionRequest(BaseModel):
    ids: list[str]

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
    current_user: dict = Depends(get_current_user)
):
    """
    Create a new agent.
    
    Per SYSTEM_DESIGN.md Section 3.6 POST /api/agents.
    """
    from agents.service import AgentService
    
    service = AgentService(request.app.state.db)
    
    try:
        agent_id = await service.create_agent(data.model_dump())
        agent = await service.get_agent_by_id(agent_id)
        return AgentResponse(**agent)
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
    page: int = 1,
    per_page: int = 50,
    current_user: dict = Depends(get_current_user)
):
    """
    List agents with optional status filter, search, and pagination.

    Per SYSTEM_DESIGN.md Section 3.6 GET /api/agents.
    Default sort: last_contacted_at DESC (NULLs last).
    """
    from agents.service import AgentService

    service = AgentService(request.app.state.db)

    agents, total = await service.get_agents(
        status=status,
        list_id=list_id,
        search=search,
        page=page,
        per_page=per_page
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
    current_user: dict = Depends(get_current_user)
):
    """
    List all soft-deleted agents with pagination.
    """
    from agents.service import AgentService

    service = AgentService(request.app.state.db)
    agents, total = await service.get_trashed_agents(page=page, per_page=per_page)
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
    current_user: dict = Depends(get_current_user)
):
    from agents.service import AgentService
    service = AgentService(request.app.state.db)
    count = await service.bulk_restore(data.ids)
    return {"restored_count": count}

@router.post("/trash/bulk-permanent-delete", summary="Bulk permanent delete agents")
async def bulk_permanent_delete_agents(
    request: Request, 
    data: BulkActionRequest, 
    current_user: dict = Depends(get_current_user)
):
    from agents.service import AgentService
    service = AgentService(request.app.state.db)
    count = await service.bulk_permanent_delete(data.ids)
    return {"deleted_count": count}

@router.post("/trash/empty", summary="Empty the trash for agents")
async def empty_agents_trash(
    request: Request, 
    current_user: dict = Depends(get_current_user)
):
    from agents.service import AgentService
    service = AgentService(request.app.state.db)
    count = await service.empty_trash()
    return {"deleted_count": count}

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
    current_user: dict = Depends(get_current_user)
):
    """
    Get a single agent by ID.
    
    Per SYSTEM_DESIGN.md Section 3.6 GET /api/agents/{id}.
    """
    from agents.service import AgentService
    
    service = AgentService(request.app.state.db)
    agent = await service.get_agent_by_id(agent_id)
    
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
    current_user: dict = Depends(get_current_user)
):
    """
    Update an agent.
    
    Per SYSTEM_DESIGN.md Section 3.6 PATCH /api/agents/{id}.
    """
    from agents.service import AgentService
    
    service = AgentService(request.app.state.db)
    
    # Filter out None values
    update_data = {k: v for k, v in data.model_dump().items() if v is not None}

    agent = await service.update_agent(agent_id, update_data, operator_id=current_user.get("sub"))
    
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
    current_user: dict = Depends(get_current_user)
):
    """
    Restore a soft-deleted agent from trash.
    """
    from agents.service import AgentService

    service = AgentService(request.app.state.db)
    agent = await service.restore_agent(agent_id)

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
    current_user: dict = Depends(get_current_user)
):
    """
    Permanently delete a soft-deleted agent from trash.
    """
    from agents.service import AgentService

    service = AgentService(request.app.state.db)
    deleted = await service.permanent_delete_agent(agent_id)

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
    current_user: dict = Depends(get_current_user)
):
    """
    Soft-delete an agent.

    Per SYSTEM_DESIGN.md Section 3.6 DELETE /api/agents/{id}.
    Sets deleted_at to current UTC timestamp.
    """
    from agents.service import AgentService

    service = AgentService(request.app.state.db)

    deleted = await service.delete_agent(agent_id)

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
