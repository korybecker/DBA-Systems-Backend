"""
backend/relationships/router.py

Shared relationship-lifecycle configuration contract consumed by the frontend:
canonical statuses/labels/definitions, maintenance interval defaults,
structured reason vocabularies, acquisition methods, and the one-release
legacy status alias. Centralizing the rules here prevents the frontend from
maintaining a divergent copy of business defaults.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from core.acquisition import acquisition_config_payload
from core.deps import get_current_user
from core.relationships import build_relationship_config

router = APIRouter(prefix="/api/relationships", tags=["relationships"])


@router.get(
    "/config",
    summary="Relationship lifecycle, maintenance, and acquisition config",
)
async def get_relationship_config(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    return {
        "relationships": build_relationship_config(),
        "acquisition": acquisition_config_payload(),
    }
