"""Database-backed Phase 5E workspace context service."""

from __future__ import annotations

from typing import Any, Optional

from core.feature_flags import (
    inventory_allocation_enabled,
    phase4_enabled,
    phase5d_enabled,
    phase5e_enabled,
    work_queues_enabled,
)
from workspaces.catalog import ResolverFlags
from workspaces.resolver import resolve_workspace_context


class WorkspaceContextService:
    def __init__(self, db: Any):
        self.db = db

    async def get_context(self, current_user: dict[str, Any]) -> dict[str, Any]:
        if not phase5e_enabled():
            return resolve_workspace_context(
                None,
                primary_department=None,
                flags=ResolverFlags(
                    work_queues=False,
                    inventory_allocation=False,
                    phase4=False,
                    phase5d=False,
                ),
            )

        primary_department: Optional[str] = None
        operator_id = current_user.get("operator_id")
        organization_id = current_user.get("organization_id")
        if operator_id and not current_user.get("training_restricted"):
            primary_department = await self.db.fetchval(
                """
                SELECT primary_department
                FROM operators
                WHERE id = $1
                  AND deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR organization_id = $2)
                """,
                operator_id,
                organization_id,
            )

        return resolve_workspace_context(
            current_user,
            primary_department=primary_department,
            flags=ResolverFlags(
                work_queues=work_queues_enabled(),
                inventory_allocation=inventory_allocation_enabled(),
                phase4=phase4_enabled(),
                phase5d=phase5d_enabled(),
            ),
        )
