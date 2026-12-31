"""Feature-gate dependency for Phase 5E-specific backend endpoints."""

from __future__ import annotations

from fastapi import HTTPException, Request, status

from core.errors import ERROR_BASE, problem
from core.feature_flags import phase5e_enabled


def require_phase5e(request: Request) -> None:
    if phase5e_enabled():
        return
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=problem(
            404,
            f"{ERROR_BASE}/not-found",
            "Resource Not Found",
            "Phase 5E workspaces are not enabled in this environment.",
            request.url.path,
        ),
    )
