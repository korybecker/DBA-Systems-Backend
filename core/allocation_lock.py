"""backend/core/allocation_lock.py — canonical Phase 3 per-representative
allocation advisory lock shared by inventory allocation and Phase 5C handoffs."""

from __future__ import annotations

from typing import Optional


def allocation_rep_lock_key(organization_id: Optional[str], operator_id: str) -> str:
    return f"alloc-rep:{organization_id or ''}:{operator_id}"


async def acquire_allocation_rep_lock(
    executor, organization_id: Optional[str], operator_id: Optional[str]
) -> None:
    if not operator_id:
        return
    await executor.execute(
        "SELECT pg_advisory_xact_lock(hashtext($1))",
        allocation_rep_lock_key(organization_id, operator_id),
    )
