"""Phase 5E departmental workspace and module context API."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from core.deps import get_current_user, get_db
from workspaces.service import WorkspaceContextService

router = APIRouter(prefix="/api/workspaces", tags=["workspaces"])


@router.get("/context", response_model=dict)
async def get_workspace_context(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    service = WorkspaceContextService(get_db(request))
    return await service.get_context(current_user)
