"""
backend/inventory/router.py

FastAPI router for Phase 3 shared inventory, allocation, personal work queues,
management, needs-review and attribution foundations.

SYSTEM_DESIGN.md §3 (Shared Inventory / Personal Work Queues).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from core.deps import get_current_user, get_db
from core.feature_flags import phase3_flags
from inventory.schemas import InventoryConfigEnvelope
from inventory.service import InventoryService

router = APIRouter(prefix="/api/inventory", tags=["inventory"])


@router.get(
    "/config",
    response_model=InventoryConfigEnvelope,
    summary="Effective Phase 3 inventory, work queue and allocation configuration",
)
async def get_inventory_config(
    request: Request,
    current_user: dict = Depends(get_current_user),
):
    db = get_db(request)
    service = InventoryService(db)
    config = await service.get_config(
        organization_id=current_user.get("organization_id"),
        role=current_user.get("role"),
    )
    return {"flags": phase3_flags(), "config": config}
