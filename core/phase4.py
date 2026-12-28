"""
backend/core/phase4.py

Feature-gate dependency for Phase 4 performance analytics and deal workflow
endpoints. The flag defaults off so merged code and migration 110 do not
activate new workflows in production until explicitly enabled.
"""

from __future__ import annotations

from fastapi import HTTPException, Request, status

from core.errors import ERROR_BASE, problem
from core.feature_flags import phase4_enabled


def require_phase4(request: Request) -> None:
    if phase4_enabled():
        return
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=problem(
            404,
            f"{ERROR_BASE}/not-found",
            "Resource Not Found",
            "Phase 4 analytics and deal workflows are not enabled in this environment.",
            request.url.path,
        ),
    )
