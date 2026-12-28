"""
backend/work/service.py

Personal work queue service (Phase 3C): summaries, item lists and manual
Call Again / Parked actions. Dynamic queue predicates live in work.queues; all
state mutations live in work.state.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.db import transaction
from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.feature_flags import work_queues_enabled
from dialer.eligibility_policy import get_retry_policy
from inventory.eligibility import ENTITY_CONFIG, contact_row_sql, normalize_domain
from work.queues import (
    DIALER_QUEUES,
    FOLLOW_UP_HORIZON_DAYS,
    QUEUE_LABELS,
    WORK_QUEUE_PREFIX,
    is_work_queue_key,
    list_queue_contact_ids,
    normalize_queue_name,
    queue_key,
    summary_counts,
)
from work.state import set_call_again, set_parked


class WorkDisabledError(Exception):
    pass


class WorkValidationError(Exception):
    pass


class WorkForbiddenError(Exception):
    pass


class WorkNotFoundError(Exception):
    pass


def _now() -> datetime:
    return datetime.now(timezone.utc)


class WorkService:
    def __init__(self, db):
        self.db = db

    def _require_enabled(self) -> None:
        if not work_queues_enabled():
            raise WorkDisabledError("Phase 3 work queues are disabled for this environment.")

    def _require_domain_access(self, current_user: dict, domain: str) -> None:
        checks = {"agent": has_agent_access, "buyer": has_buyer_access, "lead": has_prospect_access}
        if not checks[domain](current_user):
            raise WorkForbiddenError(f"You do not have access to the {domain} domain.")

    async def _resolve_target(self, current_user: dict, domain: str, target_operator_id: Optional[str]) -> str:
        actor_id = current_user.get("operator_id")
        if not actor_id:
            raise WorkForbiddenError("Unknown actor.")
        target = target_operator_id or actor_id
        if target != actor_id:
            if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
                raise WorkForbiddenError("Only managers or administrators can view another representative's queues.")
            scoped = await get_scoped_operator_ids(current_user, self.db)
            if scoped is not None and target not in scoped:
                raise WorkForbiddenError("Target representative is outside your team scope.")
        org = current_user.get("organization_id")
        op = await self.db.fetchrow(
            "SELECT id, is_active FROM operators WHERE id = $1 AND ($2::TEXT IS NULL OR organization_id = $2)",
            target, org,
        )
        if not op or not int(op["is_active"] or 0):
            raise WorkValidationError("Representative not found or inactive.")
        return target

    async def get_summary(
        self, *, current_user: dict, domain: str, target_operator_id: Optional[str] = None
    ) -> dict:
        self._require_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        target = await self._resolve_target(current_user, domain, target_operator_id)
        now = _now()
        counts = await summary_counts(
            self.db,
            entity=domain,
            organization_id=current_user.get("organization_id"),
            operator_id=target,
            now_iso=now.isoformat(),
            horizon_iso=(now + timedelta(days=FOLLOW_UP_HORIZON_DAYS)).isoformat(),
        )
        return {
            "domain": domain,
            "operator_id": target,
            "operator_name": None,
            "labels": {**QUEUE_LABELS, "relationships": "Relationships"},
            "dialer_queues": {q: queue_key(q) for q in sorted(DIALER_QUEUES)},
            "counts": counts,
            "retry_interval_minutes": get_retry_policy().minutes,
            "attempt_cap": 2,
        }

    async def list_items(
        self,
        *,
        current_user: dict,
        domain: str,
        queue: str,
        page: int = 1,
        per_page: int = 50,
        target_operator_id: Optional[str] = None,
    ) -> dict:
        self._require_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        target = await self._resolve_target(current_user, domain, target_operator_id)
        q = normalize_queue_name(queue)
        if q not in QUEUE_LABELS:
            raise WorkValidationError("Unsupported work queue.")
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 50)), 100)
        now = _now()
        ids, total = await list_queue_contact_ids(
            self.db,
            entity=domain,
            queue=q,
            organization_id=current_user.get("organization_id"),
            operator_id=target,
            now_iso=now.isoformat(),
            horizon_iso=(now + timedelta(days=FOLLOW_UP_HORIZON_DAYS)).isoformat(),
            page=page,
            per_page=per_page,
            ready_only=(q == "work_queue"),
        )
        items: list[dict] = []
        if ids:
            base = contact_row_sql(domain, "c")
            rows = await self.db.fetch(
                f"SELECT * FROM ({base}) q WHERE q.id = ANY($1::TEXT[])",
                ids,
            )
            by_id = {row["id"]: dict(row) for row in rows}
            for cid in ids:
                row = by_id.get(cid)
                if not row:
                    continue
                owner_name = " ".join(
                    p for p in [row.get("owner_first_name"), row.get("owner_last_name")] if p
                ).strip() or row.get("owner_username")
                items.append({
                    "id": row["id"],
                    "name": row.get("name"),
                    "phone": row.get("phone"),
                    "email": row.get("email"),
                    "city": row.get("city"),
                    "state": row.get("state"),
                    "status": row.get("status"),
                    "acquisition_source": row.get("acquisition_source"),
                    "acquisition_method": row.get("acquisition_method"),
                    "owner_operator_id": row.get("owner_operator_id") or target,
                    "owner_username": row.get("owner_username"),
                    "owner_name": owner_name,
                    "original_campaign_list_id": row.get("original_campaign_list_id"),
                    "created_at": row.get("created_at"),
                    "first_outreach_completed_at": row.get("first_outreach_completed_at"),
                    "last_completed_outcome": row.get("last_completed_outcome"),
                    "no_contact_attempt_count": int(row.get("no_contact_attempt_count") or 0),
                    "inventory_state": row.get("inventory_state"),
                    "exclusion_reason": row.get("exclusion_reason"),
                    "queue": q,
                    "queue_label": QUEUE_LABELS[q],
                    "available_to_dial": q in DIALER_QUEUES,
                    "dialer_key": queue_key(q) if q in DIALER_QUEUES else None,
                })
        return {
            "domain": domain,
            "operator_id": target,
            "queue": q,
            "queue_label": QUEUE_LABELS[q],
            "dialer_queue_key": queue_key(q) if q in DIALER_QUEUES else None,
            "items": items,
            "total": int(total),
            "page": page,
            "per_page": per_page,
            "pages": max(1, math.ceil(int(total) / per_page)) if total else 1,
        }

    async def _authorize_contact_action(self, current_user: dict, domain: str, entity_id: str) -> dict:
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        cfg = ENTITY_CONFIG[domain]
        org = current_user.get("organization_id")
        row = await self.db.fetchrow(
            f"""
            SELECT c.id, c.organization_id, c.{cfg['owner_col']} AS owner_id
            FROM {cfg['table']} c
            WHERE c.id = $1 AND c.deleted_at IS NULL
              AND ($2::TEXT IS NULL OR c.organization_id = $2)
            """,
            entity_id, org,
        )
        if not row:
            raise WorkNotFoundError("Contact not found.")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        if row["owner_id"] != actor_id:
            if role not in (ROLE_ADMIN, ROLE_MANAGER):
                raise WorkForbiddenError("Only the assigned representative, a manager or an administrator can change this contact's work queue.")
            scoped = await get_scoped_operator_ids(current_user, self.db)
            if scoped is not None and row["owner_id"] not in scoped:
                raise WorkForbiddenError("Contact is outside your team scope.")
        return {"domain": domain, "entity_id": entity_id, "organization_id": row["organization_id"] or org, "owner_id": row["owner_id"]}

    async def mark_call_again(self, *, current_user: dict, domain: str, entity_id: str) -> dict:
        self._require_enabled()
        ctx = await self._authorize_contact_action(current_user, domain, entity_id)
        async with transaction(self.db) as conn:
            state = await set_call_again(
                conn, entity_type=ctx["domain"], entity_id=entity_id,
                organization_id=ctx["organization_id"],
            )
        return {"entity_type": ctx["domain"], "entity_id": entity_id, "work_state": state}

    async def park_contact(
        self, *, current_user: dict, domain: str, entity_id: str,
        note: Optional[str] = None, follow_up_at: Optional[str] = None,
    ) -> dict:
        self._require_enabled()
        ctx = await self._authorize_contact_action(current_user, domain, entity_id)
        if follow_up_at:
            try:
                datetime.fromisoformat(follow_up_at.replace("Z", "+00:00"))
            except ValueError as exc:
                raise WorkValidationError("follow_up_at must be an ISO 8601 timestamp.") from exc
        async with transaction(self.db) as conn:
            state = await set_parked(
                conn, entity_type=ctx["domain"], entity_id=entity_id,
                organization_id=ctx["organization_id"], note=note, follow_up_at=follow_up_at,
            )
        return {"entity_type": ctx["domain"], "entity_id": entity_id, "work_state": state}

    async def unpark_contact(self, *, current_user: dict, domain: str, entity_id: str) -> dict:
        self._require_enabled()
        ctx = await self._authorize_contact_action(current_user, domain, entity_id)
        now = datetime.now(timezone.utc).isoformat()
        async with transaction(self.db) as conn:
            await conn.execute(
                """
                UPDATE contact_work_state
                SET parked_at = NULL, parked_note = NULL, parked_follow_up_at = NULL, updated_at = $3
                WHERE entity_type = $1 AND entity_id = $2
                """,
                ctx["domain"], entity_id, now,
            )
        return {"entity_type": ctx["domain"], "entity_id": entity_id, "parked": False}
