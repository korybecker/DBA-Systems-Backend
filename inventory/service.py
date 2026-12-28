"""
backend/inventory/service.py

Phase 3 inventory domain service. Phase 3A establishes feature/policy config;
3B–3E extend this class with campaign inventory summaries, transactional
allocation, work queues, management/reassignment and attribution reporting.

SYSTEM_DESIGN.md §3 (Shared Inventory, Personal Work Queues).
"""

from __future__ import annotations

from typing import Optional

from core.feature_flags import (
    continuous_allocation_flag_enabled,
    inventory_allocation_enabled,
    work_queues_enabled,
)
from dialer.eligibility_policy import get_retry_policy

NO_CONTACT_ATTEMPT_CAP = 2
DEFAULT_ALLOCATION_CAP = 100


class InventoryService:
    def __init__(self, db):
        self.db = db

    async def get_config(self, *, organization_id: Optional[str], role: Optional[str] = None) -> dict:
        cap = DEFAULT_ALLOCATION_CAP
        continuous_enabled = False
        batch_size = 10
        if organization_id:
            try:
                row = await self.db.fetchrow(
                    """
                    SELECT default_allocation_cap,
                           continuous_allocation_enabled,
                           continuous_allocation_batch_size
                    FROM organizations WHERE id = $1
                    """,
                    organization_id,
                )
            except Exception:
                row = None
            if row:
                cap = int(row["default_allocation_cap"] or DEFAULT_ALLOCATION_CAP)
                continuous_enabled = bool(int(row["continuous_allocation_enabled"] or 0))
                batch_size = int(row["continuous_allocation_batch_size"] or 10)
        return {
            "inventory_allocation_enabled": inventory_allocation_enabled(),
            "work_queues_enabled": work_queues_enabled(),
            "continuous_allocation_enabled": continuous_enabled and continuous_allocation_flag_enabled(),
            "continuous_allocation_available": continuous_allocation_flag_enabled(),
            "continuous_allocation_batch_size": batch_size,
            "allocation_cap": cap,
            "retry_interval_minutes": get_retry_policy().minutes,
            "no_contact_attempt_cap": NO_CONTACT_ATTEMPT_CAP,
        }
