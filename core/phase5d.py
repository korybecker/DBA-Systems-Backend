"""
backend/core/phase5d.py

Feature-gate dependency for Phase 5D interdepartmental deal workflow
endpoints (dispositions/transaction coordination responsibilities, handoffs,
collaborators). The flag defaults off so deploying code and migration 117
preserves Phase 5C-era behavior until explicitly enabled.
"""

from __future__ import annotations

from fastapi import HTTPException, Request, status

from core.errors import ERROR_BASE, problem
from core.feature_flags import phase5d_enabled


def require_phase5d(request: Request) -> None:
    if phase5d_enabled():
        return
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=problem(
            404,
            f"{ERROR_BASE}/not-found",
            "Resource Not Found",
            "Phase 5D deal workflow is not enabled in this environment.",
            request.url.path,
        ),
    )
