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
from deals.ownership import effective_task_owner_sql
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
        has_task_responsibility = False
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
            if phase5d_enabled() and organization_id:
                task_owner = effective_task_owner_sql(
                    "t", "l", "a", "ddr", "tdr"
                )
                has_task_responsibility = bool(
                    await self.db.fetchval(
                        f"""
                        SELECT EXISTS (
                            SELECT 1
                            FROM deal_tasks t
                            JOIN deals d
                              ON d.id = t.deal_id
                             AND d.organization_id = t.organization_id
                            JOIN leads l
                              ON l.id = t.lead_id
                             AND l.organization_id = t.organization_id
                             AND l.deleted_at IS NULL
                            WHERE t.organization_id = $2
                              AND t.status = 'pending'
                              AND ({task_owner}) = $1
                        )
                        """,
                        operator_id,
                        organization_id,
                    )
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
            has_task_responsibility=has_task_responsibility,
        )
