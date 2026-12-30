"""
backend/inventory/service.py

Phase 3 shared inventory, allocation, campaign management and Needs Review.

SYSTEM_DESIGN.md §3 (Shared Inventory, Personal Work Queues, Allocation).
Key invariants:
- Existing owner columns remain the single current assignment authority.
- Allocation is persistent responsibility in work_allocations + ownership
  history; dialing reservations remain separate short-lived locks.
- All availability decisions use inventory.eligibility SQL builders shared with
  work queues and dialer eligibility.
- Original campaign buckets do not overlap; curated campaigns allocate from
  their active membership without changing original acquisition provenance.
- Allocation/cap/idempotency are transactionally safe (rep advisory lock,
  FOR UPDATE SKIP LOCKED conditional owner update, unique active allocation).
"""

from __future__ import annotations

import math
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from asyncpg.exceptions import UniqueViolationError

from core.db import transaction
from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_scoped_operator_ids,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from core.feature_flags import (
    continuous_allocation_flag_enabled,
    inventory_allocation_enabled,
    work_queues_enabled,
)
from core.ownership import (
    OwnershipForbiddenError,
    OwnershipTargetInvalidError,
    apply_ownership_change,
    record_ownership_history,
    validate_owner_operator,
)
from db.system_lists import SYSTEM_LIST_IDS_SET
from dialer.eligibility_policy import get_retry_policy
from inventory.eligibility import (
    ENTITY_CONFIG,
    available_sql,
    cold_condition,
    contact_row_sql,
    established_condition,
    evidence_sql,
    inventory_state_sql,
    normalize_domain,
    restricted_sql,
    review_sql,
    ready_core_sql,
    worked_sql,
)

NO_CONTACT_ATTEMPT_CAP = 2
DEFAULT_ALLOCATION_CAP = 100
VALID_ALLOCATABLE_ROLES = frozenset({"import_inventory", "curated", "inbound_source"})
LIST_TYPE_BY_DOMAIN = {"agent": "AGENT", "buyer": "BUYER", "lead": "PROSPECT"}


class InventoryError(Exception):
    status_code = 400

    def __init__(self, detail: str, *, slug: str = "inventory-error"):
        super().__init__(detail)
        self.detail = detail
        self.slug = slug


class InventoryDisabledError(InventoryError):
    status_code = 404
    slug = "inventory-disabled"


class InventoryNotFoundError(InventoryError):
    status_code = 404
    slug = "inventory-not-found"


class InventoryForbiddenError(InventoryError):
    status_code = 403
    slug = "inventory-forbidden"


class InventoryConflictError(InventoryError):
    status_code = 409
    slug = "inventory-conflict"


class InventoryCapError(InventoryConflictError):
    slug = "allocation-cap"


class InventoryValidationError(InventoryError):
    status_code = 422
    slug = "inventory-validation"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _counts_from_rows(rows) -> dict:
    counts = {
        "unique_total": 0,
        "available": 0,
        "unallocated_blocked": 0,
        "assigned_unworked_ready": 0,
        "assigned_unworked_blocked": 0,
        "assigned_worked": 0,
        "worked_unowned": 0,
        "needs_review": 0,
        "established_relationships": 0,
        "disqualified": 0,
        "restricted": 0,
    }
    state_to_field = {
        "available": "available",
        "unallocated_blocked": "unallocated_blocked",
        "assigned_unworked_ready": "assigned_unworked_ready",
        "assigned_unworked_blocked": "assigned_unworked_blocked",
        "assigned_worked": "assigned_worked",
        "worked_unowned": "worked_unowned",
        "relationships": "established_relationships",
        "disqualified": "disqualified",
        "restricted": "restricted",
    }
    for row in rows:
        state = row["inventory_state"]
        field = state_to_field.get(state)
        if field:
            counts[field] += int(row["count"] or 0)
            counts["unique_total"] += int(row["count"] or 0)
        counts["needs_review"] += int(row.get("needs_review_count") or 0)
    return counts


def _campaign_dict(row, domain: str, counts: Optional[dict] = None) -> dict:
    return {
        "id": row["id"],
        "organization_id": row.get("organization_id"),
        "name": row["name"],
        "domain": domain,
        "list_type": row.get("list_type") or LIST_TYPE_BY_DOMAIN[domain],
        "campaign_role": row.get("campaign_role") or "legacy_system",
        "source_channel": row.get("source_channel"),
        "market_city": row.get("market_city"),
        "market_state": row.get("market_state"),
        "is_directory": bool(int(row.get("is_directory") or 0)),
        "is_system": row["id"] in SYSTEM_LIST_IDS_SET,
        "shared_allocation_enabled": bool(int(row.get("shared_allocation_enabled") if row.get("shared_allocation_enabled") is not None else 1)),
        "archived_at": row.get("archived_at"),
        "deleted_at": row.get("deleted_at"),
        "created_at": row.get("created_at"),
        "counts": counts or {
            "unique_total": 0, "available": 0, "unallocated_blocked": 0,
            "assigned_unworked_ready": 0, "assigned_unworked_blocked": 0,
            "assigned_worked": 0, "worked_unowned": 0, "needs_review": 0,
            "established_relationships": 0, "disqualified": 0, "restricted": 0,
        },
    }


class InventoryService:
    def __init__(self, db):
        self.db = db

    # ── Config ──────────────────────────────────────────────────────────────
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

    async def get_capacity(self, *, current_user: dict, domain: str) -> dict:
        self._require_allocation_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        actor_id = current_user.get("operator_id")
        org = current_user.get("organization_id")
        if not actor_id:
            raise InventoryForbiddenError("Unknown representative.")
        cap, _, _ = await self._organization_cap(self.db, org)
        active_unworked = await self._count_active_unworked_for_operator(self.db, org, actor_id)
        return {
            "domain": domain,
            "operator_id": actor_id,
            "cap": cap,
            "active_unworked": active_unworked,
            "remaining_capacity": max(0, cap - active_unworked),
        }

    # ── Guards ──────────────────────────────────────────────────────────────
    def _require_allocation_enabled(self) -> None:
        if not inventory_allocation_enabled():
            raise InventoryDisabledError("Phase 3 shared inventory is disabled for this environment.")

    def _require_domain_access(self, current_user: dict, domain: str) -> None:
        checks = {
            "agent": has_agent_access,
            "buyer": has_buyer_access,
            "lead": has_prospect_access,
        }
        if not checks[domain](current_user):
            raise InventoryForbiddenError(f"You do not have access to the {domain} domain.")

    def _require_manager_or_admin(self, current_user: dict) -> None:
        if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
            raise InventoryForbiddenError("Manager or administrator access is required.")

    async def _scoped_operator_ids_for(self, current_user: dict) -> Optional[list[str]]:
        """Phase 4: manager sees self + direct reports (incl. inactive), admin all."""
        role = current_user.get("role")
        if role == ROLE_ADMIN:
            return None
        if role != ROLE_MANAGER:
            raise InventoryForbiddenError("Manager or administrator access is required.")
        actor_id = current_user.get("operator_id")
        org = current_user.get("organization_id")
        if not actor_id:
            raise InventoryForbiddenError("Unknown manager identity.")
        rows = await self.db.fetch(
            """
            SELECT id FROM operators
            WHERE manager_id = $1 AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            actor_id, org,
        )
        return [actor_id] + [r["id"] for r in rows if r["id"] != actor_id]

    async def _resolve_target_operator(
        self, conn, current_user: dict, domain: str, target_operator_id: Optional[str]
    ) -> str:
        actor_id = current_user.get("operator_id")
        if not actor_id:
            raise InventoryForbiddenError("Unknown actor.")
        org = current_user.get("organization_id")
        target = target_operator_id or actor_id
        role = current_user.get("role")
        if target != actor_id:
            if role not in (ROLE_ADMIN, ROLE_MANAGER):
                raise InventoryForbiddenError("Only managers or administrators can allocate to another representative.")
            scoped = await get_scoped_operator_ids(current_user, conn)
            if scoped is not None and target not in scoped:
                raise InventoryForbiddenError("Target representative is outside your team scope.")
        try:
            await validate_owner_operator(conn, target, org)
        except OwnershipTargetInvalidError as exc:
            raise InventoryValidationError(str(exc)) from exc
        # Representative must have access to the domain they are receiving work for.
        op = await conn.fetchrow("SELECT prospect_dialer_access, agent_dialer_access, buyer_dialer_access, role FROM operators WHERE id = $1", target)
        if not op:
            raise InventoryValidationError("Target representative is not active.")
        if op["role"] != ROLE_ADMIN:
            flag = {"agent": "agent_dialer_access", "buyer": "buyer_dialer_access", "lead": "prospect_dialer_access"}[domain]
            if not int(op.get(flag) or 0):
                raise InventoryValidationError("Target representative does not have access to this contact domain.")
        return target

    # ── Representatives (manager/admin assignment targets, 3D reuse) ───────
    async def list_representatives(self, *, current_user: dict) -> dict:
        self._require_manager_or_admin(current_user)
        org = current_user.get("organization_id")
        scoped = await get_scoped_operator_ids(current_user, self.db)
        params: list[Any] = [org]
        where = ["is_active = 1", "($1::TEXT IS NULL OR organization_id = $1)"]
        if scoped is not None:
            params.append(scoped)
            where.append("id = ANY($2::TEXT[])")
        rows = await self.db.fetch(
            f"""
            SELECT id, username, first_name, last_name, role,
                   prospect_dialer_access, agent_dialer_access, buyer_dialer_access
            FROM operators
            WHERE {' AND '.join(where)}
            ORDER BY first_name NULLS LAST, last_name NULLS LAST, username
            """,
            *params,
        )
        items = []
        for row in rows:
            name = " ".join(p for p in [row.get("first_name"), row.get("last_name")] if p).strip() or row["username"]
            items.append({
                "id": row["id"],
                "username": row["username"],
                "name": name,
                "role": row["role"],
                "agent_access": bool(int(row.get("agent_dialer_access") or 0)) or row["role"] == ROLE_ADMIN,
                "buyer_access": bool(int(row.get("buyer_dialer_access") or 0)) or row["role"] == ROLE_ADMIN,
                "lead_access": bool(int(row.get("prospect_dialer_access") or 0)) or row["role"] == ROLE_ADMIN,
            })
        return {"items": items, "total": len(items)}

    # ── Campaign helpers ────────────────────────────────────────────────────
    async def _get_campaign_row(self, conn, campaign_id: str, org: Optional[str], domain: str) -> dict:
        row = await conn.fetchrow(
            """
            SELECT * FROM campaign_lists
            WHERE id = $1 AND deleted_at IS NULL
              AND list_type = $2
              AND ($3::TEXT IS NULL OR organization_id = $3 OR organization_id IS NULL)
            """,
            campaign_id, LIST_TYPE_BY_DOMAIN[domain], org,
        )
        if not row:
            raise InventoryNotFoundError("Campaign not found.")
        campaign = dict(row)
        if campaign["id"] in SYSTEM_LIST_IDS_SET or campaign.get("campaign_role") in ("legacy_system", "legacy_archive"):
            raise InventoryValidationError("Legacy operational lists are not shared inventory campaigns.")
        return campaign

    def _campaign_match_sql(self, campaign: dict, domain: str, alias: str = "c", *, history: bool = False) -> str:
        """Campaign membership predicate. $1 is the campaign id parameter."""
        if history:
            return f"""(
                {alias}.list_id = $1
                OR EXISTS (
                    SELECT 1 FROM campaign_memberships cm
                    WHERE cm.entity_type = '{domain}' AND cm.entity_id = {alias}.id
                      AND cm.campaign_list_id = $1
                )
            )"""
        if campaign.get("campaign_role") == "curated":
            return f"""(
                {alias}.original_campaign_list_id = $1
                OR {alias}.list_id = $1
                OR EXISTS (
                    SELECT 1 FROM campaign_memberships cm
                    WHERE cm.entity_type = '{domain}' AND cm.entity_id = {alias}.id
                      AND cm.campaign_list_id = $1 AND cm.removed_at IS NULL
                )
            )"""
        return f"({alias}.original_campaign_list_id = $1 OR ({alias}.original_campaign_list_id IS NULL AND {alias}.list_id = $1))"

    async def _campaign_counts_by_id(
        self, conn, domain: str, organization_id: Optional[str], campaign_ids: list[str], campaigns: dict[str, dict]
    ) -> dict[str, dict]:
        if not campaign_ids:
            return {}
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        origin_rows = await conn.fetch(
            f"""
            SELECT
                c.original_campaign_list_id AS campaign_id,
                {inventory_state_sql(domain, 'c')} AS inventory_state,
                COUNT(*) AS count,
                SUM(CASE WHEN {review_sql(domain, 'c')} THEN 1 ELSE 0 END) AS needs_review_count
            FROM {table} c
            WHERE c.deleted_at IS NULL AND c.original_campaign_list_id = ANY($2::TEXT[])
              AND ($1::TEXT IS NULL OR c.organization_id = $1)
            GROUP BY c.original_campaign_list_id, inventory_state
            """,
            organization_id, campaign_ids,
        )
        grouped: dict[str, list] = {cid: [] for cid in campaign_ids}
        for row in origin_rows:
            grouped.setdefault(row["campaign_id"], []).append(row)

        curated_ids = [cid for cid in campaign_ids if campaigns[cid].get("campaign_role") == "curated"]
        if curated_ids:
            # Curated campaigns are selection containers: counts follow active
            # membership (or scalar pointer) while attribution stays original.
            for cid in curated_ids:
                grouped[cid] = []
            curated_rows = await conn.fetch(
                f"""
                WITH member_ids AS (
                    SELECT cm.campaign_list_id AS campaign_id, c.id AS entity_id
                    FROM campaign_memberships cm
                    JOIN {table} c ON c.id = cm.entity_id AND c.deleted_at IS NULL
                    WHERE cm.entity_type = $1 AND cm.campaign_list_id = ANY($2::TEXT[])
                      AND cm.removed_at IS NULL
                      {("AND c.organization_id = $3" if organization_id else "")}
                    UNION
                    SELECT c.list_id AS campaign_id, c.id AS entity_id
                    FROM {table} c
                    WHERE c.deleted_at IS NULL AND c.list_id = ANY($2::TEXT[])
                      {("AND c.organization_id = $3" if organization_id else "")}
                ), states AS (
                    SELECT m.campaign_id,
                           {inventory_state_sql(domain, 'c')} AS inventory_state,
                           {review_sql(domain, 'c')} AS is_review
                    FROM member_ids m
                    JOIN {table} c ON c.id = m.entity_id
                )
                SELECT campaign_id, inventory_state, COUNT(*) AS count,
                       SUM(CASE WHEN is_review THEN 1 ELSE 0 END) AS needs_review_count
                FROM states
                GROUP BY campaign_id, inventory_state
                """,
                *([domain, curated_ids] + ([organization_id] if organization_id else [])),
            )
            for row in curated_rows:
                grouped.setdefault(row["campaign_id"], []).append(row)

        return {cid: _counts_from_rows(rows) for cid, rows in grouped.items()}

    # ── Campaign list / detail ──────────────────────────────────────────────
    async def list_campaigns(
        self,
        *,
        domain: str,
        organization_id: Optional[str],
        include_archived: bool = False,
        include_legacy: bool = False,
        current_user: Optional[dict] = None,
    ) -> dict:
        self._require_allocation_enabled()
        if current_user is not None:
            self._require_domain_access(current_user, domain)
        list_type = LIST_TYPE_BY_DOMAIN[domain]
        roles = ["import_inventory", "curated", "inbound_source"]
        if include_legacy:
            roles += ["legacy_system", "legacy_archive"]
        rows = await self.db.fetch(
            f"""
            SELECT cl.*
            FROM campaign_lists cl
            WHERE cl.deleted_at IS NULL
              AND cl.list_type = $2
              AND cl.campaign_role = ANY($3::TEXT[])
              AND ($1::TEXT IS NULL OR cl.organization_id = $1 OR cl.organization_id IS NULL)
              {"" if include_archived else "AND cl.archived_at IS NULL"}
            ORDER BY cl.archived_at NULLS FIRST, cl.created_at DESC, cl.name ASC
            """,
            organization_id, list_type, roles,
        )
        campaigns = {row["id"]: dict(row) for row in rows}
        counts = await self._campaign_counts_by_id(
            self.db, domain, organization_id, list(campaigns.keys()), campaigns
        )
        items = [_campaign_dict(campaigns[cid], domain, counts.get(cid)) for cid in campaigns]
        return {"items": items, "total": len(items)}

    async def get_campaign_summary(self, *, domain: str, campaign_id: str, organization_id: Optional[str], current_user: Optional[dict] = None) -> dict:
        self._require_allocation_enabled()
        if current_user is not None:
            self._require_domain_access(current_user, domain)
        conn = self.db
        campaign = await self._get_campaign_row(conn, campaign_id, organization_id, domain)
        counts = await self._campaign_counts_by_id(conn, domain, organization_id, [campaign_id], {campaign_id: campaign})
        return _campaign_dict(campaign, domain, counts.get(campaign_id))

    async def list_campaign_contacts(
        self,
        *,
        domain: str,
        campaign_id: str,
        organization_id: Optional[str],
        current_user: Optional[dict] = None,
        view: str = "available",
        page: int = 1,
        per_page: int = 50,
        market: Optional[str] = None,
        source: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        if current_user is not None:
            self._require_domain_access(current_user, domain)
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 50)), 100)
        conn = self.db
        campaign = await self._get_campaign_row(conn, campaign_id, organization_id, domain)
        counts = await self._campaign_counts_by_id(conn, domain, organization_id, [campaign_id], {campaign_id: campaign})
        summary = _campaign_dict(campaign, domain, counts.get(campaign_id))
        view = (view or "available").strip().lower()
        history = view == "history"
        match = self._campaign_match_sql(campaign, domain, "c", history=history)
        where = ["1=1", match]
        params: list[Any] = [campaign_id]
        idx = 2
        # Organization isolation applies even to historical membership views
        # so inconsistent cross-org membership rows can never leak contacts.
        if organization_id:
            where.append(f"c.organization_id = ${idx}")
            params.append(organization_id)
            idx += 1
        if not history:
            where.append("c.deleted_at IS NULL")
        if view == "available":
            where.append(available_sql(domain, "c"))
        elif view == "assigned":
            owner = f"c.{ENTITY_CONFIG[domain]['owner_col']}"
            where.append(f"{owner} IS NOT NULL")
        elif view == "worked":
            where.append(worked_sql(domain, "c"))
        elif view == "relationships":
            where.append(established_condition(domain, "c"))
        elif view == "restricted":
            where.append(restricted_sql(domain, "c"))
        elif view == "review":
            where.append(review_sql(domain, "c"))
        elif view == "blocked":
            where.append(f"({inventory_state_sql(domain, 'c')} IN ('unallocated_blocked','assigned_unworked_blocked'))")
        elif view == "all":
            pass
        elif view == "history":
            pass
        else:
            raise InventoryValidationError("Unsupported campaign view.")
        if market:
            cfg = ENTITY_CONFIG[domain]
            where.append(f"(LOWER({cfg['city_expr']}) = LOWER(${idx}) OR LOWER({cfg['state_expr']}) = LOWER(${idx}))")
            params.append(market.strip())
            idx += 1
        if source:
            cfg = ENTITY_CONFIG[domain]
            where.append(f"LOWER({cfg['source_expr']}) = LOWER(${idx})")
            params.append(source.strip())
            idx += 1
        where_sql = " AND ".join(where)
        base = contact_row_sql(domain, "c")
        id_rows = await conn.fetch(
            f"""
            SELECT c.id
            FROM {ENTITY_CONFIG[domain]['table']} c
            WHERE {where_sql}
            ORDER BY c.created_at DESC NULLS LAST, c.id ASC
            LIMIT ${idx} OFFSET ${idx + 1}
            """,
            *params, per_page, (page - 1) * per_page,
        )
        total = await conn.fetchval(
            f"SELECT COUNT(*) FROM {ENTITY_CONFIG[domain]['table']} c WHERE {where_sql}",
            *params,
        ) or 0
        ids = [r["id"] for r in id_rows]
        items: list[dict] = []
        if ids:
            rows = await conn.fetch(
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
                ).strip() or None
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
                    "owner_operator_id": row.get("owner_operator_id"),
                    "owner_username": row.get("owner_username"),
                    "owner_name": owner_name,
                    "original_campaign_list_id": row.get("original_campaign_list_id"),
                    "created_at": row.get("created_at"),
                    "first_outreach_completed_at": row.get("first_outreach_completed_at"),
                    "last_completed_outcome": row.get("last_completed_outcome"),
                    "no_contact_attempt_count": int(row.get("no_contact_attempt_count") or 0),
                    "inventory_state": row.get("inventory_state"),
                    "exclusion_reason": row.get("exclusion_reason"),
                })
                row["owner_name"] = owner_name
        return {
            "campaign": summary,
            "view": view,
            "items": items,
            "total": int(total),
            "page": page,
            "per_page": per_page,
            "pages": max(1, math.ceil(int(total) / per_page)) if total else 1,
        }

    # ── Allocation ──────────────────────────────────────────────────────────
    async def _organization_cap(self, conn, org: Optional[str]) -> tuple[int, bool, int]:
        if not org:
            return DEFAULT_ALLOCATION_CAP, False, 10
        row = await conn.fetchrow(
            "SELECT default_allocation_cap, continuous_allocation_enabled, continuous_allocation_batch_size FROM organizations WHERE id = $1",
            org,
        )
        if not row:
            return DEFAULT_ALLOCATION_CAP, False, 10
        return (
            int(row["default_allocation_cap"] or DEFAULT_ALLOCATION_CAP),
            bool(int(row["continuous_allocation_enabled"] or 0)),
            int(row["continuous_allocation_batch_size"] or 10),
        )

    async def _count_active_unworked_for_operator(self, conn, org: Optional[str], operator_id: str) -> int:
        total = 0
        for entity in ("agent", "buyer", "lead"):
            cfg = ENTITY_CONFIG[entity]
            org_clause = "AND c.organization_id = $2" if org else ""
            count = await conn.fetchval(
                f"""
                SELECT COUNT(*)
                FROM work_allocations wa
                JOIN {cfg['table']} c ON c.id = wa.entity_id
                WHERE wa.entity_type = $1 AND wa.allocated_to_operator_id = $3
                  AND wa.state = 'active' AND c.deleted_at IS NULL
                  AND ($2::TEXT IS NULL OR c.organization_id = $2)
                  AND ($2::TEXT IS NULL OR wa.organization_id = $2 OR wa.organization_id IS NULL)
                  AND NOT {worked_sql(entity, 'c')}
                """,
                entity, org, operator_id,
            )
            total += int(count or 0)
        return total

    def _apply_campaign_filters(self, campaign: dict, domain: str, filters: Optional[dict], params: list, idx: int) -> tuple[list[str], int]:
        clauses: list[str] = []
        cfg = ENTITY_CONFIG[domain]
        filters = filters or {}
        market = filters.get("market_city") or filters.get("city")
        state = filters.get("market_state") or filters.get("state")
        if market:
            clauses.append(f"LOWER({cfg['city_expr']}) = LOWER(${idx})")
            params.append(str(market).strip())
            idx += 1
        if state:
            clauses.append(f"LOWER({cfg['state_expr']}) = LOWER(${idx})")
            params.append(str(state).strip())
            idx += 1
        source = filters.get("acquisition_source") or filters.get("source")
        if source:
            clauses.append(f"LOWER({cfg['source_expr']}) = LOWER(${idx})")
            params.append(str(source).strip())
            idx += 1
        method = filters.get("acquisition_method")
        if method:
            clauses.append(f"LOWER({cfg['method_expr']}) = LOWER(${idx})")
            params.append(str(method).strip())
            idx += 1
        search = filters.get("search")
        if search and str(search).strip():
            like = f"%{str(search).strip().lower()}%"
            digits = "".join(ch for ch in str(search) if ch.isdigit())
            phone_part = ""
            if digits:
                phone_part = f" OR COALESCE({cfg['phone_key_expr']}, '') LIKE ${idx + 2}"
            clauses.append(
                f"""(
                    LOWER(COALESCE({cfg['name_expr']}, '')) LIKE ${idx}
                    OR LOWER(COALESCE({cfg['email_expr']}, '')) LIKE ${idx + 1}
                    {phone_part}
                )"""
            )
            params.extend([like, like])
            if digits:
                params.append(f"%{digits}%")
                idx += 3
            else:
                idx += 2
        return clauses, idx

    async def allocate(
        self,
        *,
        current_user: dict,
        domain: str,
        campaign_id: str,
        count: int = 1,
        entity_id: Optional[str] = None,
        entity_ids: Optional[list[str]] = None,
        target_operator_id: Optional[str] = None,
        filters: Optional[dict] = None,
        idempotency_key: Optional[str] = None,
        cap_override: Optional[int] = None,
        override_reason: Optional[str] = None,
        method: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        selected_ids: list[str] = []
        if entity_ids:
            selected_ids = list(dict.fromkeys(str(x) for x in entity_ids if x))
            if not selected_ids:
                raise InventoryValidationError("Select at least one contact.")
        if entity_id:
            selected_ids = [str(entity_id)]
        if selected_ids:
            count = len(selected_ids)
        if count < 1:
            raise InventoryValidationError("Count must be at least 1.")
        if cap_override is not None and role not in (ROLE_ADMIN, ROLE_MANAGER):
            raise InventoryForbiddenError("Only managers or administrators can override allocation caps.")
        if cap_override is not None and not (override_reason or "").strip():
            raise InventoryValidationError("An override reason is required to exceed the allocation cap.")
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        owner_col = cfg["owner_col"]
        effective_method = method or ("single_select" if entity_id else "self_pull")
        if effective_method not in ("self_pull", "manager", "single_select", "continuous_pull", "balanced"):
            raise InventoryValidationError("Unsupported allocation method.")
        if effective_method == "continuous_pull":
            cap_value, continuous_enabled, batch_size = await self._organization_cap(self.db, org)
            if not (continuous_enabled and continuous_allocation_flag_enabled()):
                raise InventoryValidationError("Continuous allocation is not enabled for this organization.")
            if count > batch_size:
                raise InventoryValidationError(
                    f"Continuous allocation is bounded to {batch_size} contacts per pull."
                )

        async with transaction(self.db) as conn:
            # Idempotency key is serialized independently of the target rep so
            # repeats can never allocate twice.
            if idempotency_key:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    f"alloc-idem:{org or ''}:{domain}:{idempotency_key}",
                )
                existing = await conn.fetchrow(
                    """
                    SELECT * FROM allocation_batches
                    WHERE COALESCE(organization_id, '') = COALESCE($1, '')
                      AND entity_type = $2 AND idempotency_key = $3
                    """,
                    org, domain, idempotency_key,
                )
                if existing:
                    ids = [
                        r["entity_id"] for r in await conn.fetch(
                            "SELECT entity_id FROM work_allocations WHERE allocation_batch_id = $1 ORDER BY allocated_at, id",
                            existing["id"],
                        )
                    ]
                    campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
                    remaining = await self._remaining_eligible(conn, domain, campaign, org, filters)
                    return {
                        "batch_id": existing["id"],
                        "domain": domain,
                        "campaign_id": campaign_id,
                        "requested_count": int(existing["requested_count"] or 0),
                        "allocated_count": int(existing["allocated_count"] or 0),
                        "status": existing["status"],
                        "contact_ids": ids,
                        "remaining_eligible": remaining,
                        "cap": DEFAULT_ALLOCATION_CAP,
                        "active_unworked_before": 0,
                        "cap_limited": False,
                        "cap_override_applied": False,
                        "idempotent_replay": True,
                    }

            target = await self._resolve_target_operator(conn, current_user, domain, target_operator_id)
            if effective_method == "continuous_pull" and target != actor_id:
                raise InventoryForbiddenError("Continuous allocation can only pull for yourself.")
            # Serialize all allocations for the same target rep so cap checks
            # and same-rep concurrent requests cannot over-allocate.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                f"alloc-rep:{org or ''}:{target}",
            )
            if effective_method == "manager" and target == actor_id and role not in (ROLE_ADMIN, ROLE_MANAGER):
                raise InventoryForbiddenError("Manager or administrator access is required.")

            campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
            if campaign.get("archived_at"):
                raise InventoryConflictError("This campaign is archived. Restore it before allocating contacts.")
            if campaign.get("campaign_role") not in VALID_ALLOCATABLE_ROLES:
                raise InventoryValidationError("This campaign does not support shared allocation.")
            if not int(campaign.get("shared_allocation_enabled") if campaign.get("shared_allocation_enabled") is not None else 1):
                raise InventoryValidationError("Shared allocation is disabled for this campaign.")

            org_cap, _, _ = await self._organization_cap(conn, org)
            active_before = await self._count_active_unworked_for_operator(conn, org, target)
            cap_override_applied = cap_override is not None
            effective_cap = int(cap_override) if cap_override is not None else org_cap
            remaining_cap = max(0, effective_cap - active_before)
            if remaining_cap <= 0:
                raise InventoryCapError(
                    f"Allocation cap reached for the selected representative ({active_before}/{effective_cap} active unworked)."
                )
            requested_count = int(count)
            to_allocate = min(requested_count, remaining_cap)
            cap_limited = to_allocate < requested_count

            match = self._campaign_match_sql(campaign, domain, "c")
            where = ["c.deleted_at IS NULL", available_sql(domain, "c"), match]
            params: list[Any] = [campaign_id]
            idx = 2
            if selected_ids:
                where.append(f"c.id = ANY(${idx}::TEXT[])")
                params.append(selected_ids)
                idx += 1
            else:
                filter_clauses, idx = self._apply_campaign_filters(campaign, domain, filters, params, idx)
                where.extend(filter_clauses)
            # If an entity id is explicitly selected, make sure it is in this
            # campaign; otherwise single-select would silently allocate foreign contacts.
            where_sql = " AND ".join(where)

            now = _now()
            batch_id = str(uuid.uuid4())
            notes = None
            if cap_override_applied:
                notes = f"cap_override={effective_cap}; reason={(override_reason or '').strip()}"
            await conn.execute(
                """
                INSERT INTO allocation_batches (
                    id, organization_id, entity_type, campaign_list_id,
                    created_by_operator_id, method, requested_count, allocated_count,
                    status, filters_json, idempotency_key, notes,
                    cap_override, cap_override_reason, cap_override_by_operator_id,
                    created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,0,'empty',$8,$9,$10,$11,$12,$13,$14)
                """,
                batch_id, org, domain, campaign_id, actor_id, effective_method,
                requested_count,
                None if not filters else str(filters),
                idempotency_key,
                notes,
                cap_override, (override_reason or "").strip() or None,
                actor_id if cap_override_applied else None,
                now,
            )
            lock_param = idx
            params.extend([target, now, to_allocate])
            opportunity_sync_sql = (
                f", opportunity_owner_operator_id = CASE WHEN c.agent_id IS NULL AND COALESCE(c.opportunity_reassignment_required, 0) = 0 "
                f"THEN ${lock_param} ELSE c.opportunity_owner_operator_id END"
                if domain == "lead" else ""
            )
            returning_extra = ", c.agent_id" if domain == "lead" else ""
            rows = await conn.fetch(
                f"""
                WITH candidates AS (
                    SELECT c.id
                    FROM {table} c
                    WHERE {where_sql}
                    ORDER BY c.created_at ASC NULLS LAST, c.id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT ${lock_param + 2}
                )
                UPDATE {table} c
                SET {owner_col} = ${lock_param}, updated_at = ${lock_param + 1}{opportunity_sync_sql}
                FROM candidates cand
                WHERE c.id = cand.id
                  AND c.{owner_col} IS NULL
                  AND c.deleted_at IS NULL
                RETURNING c.id, c.organization_id, c.original_campaign_list_id{returning_extra}
                """,
                *params,
            )
            allocated_ids: list[str] = []
            for row in rows:
                alloc_id = str(uuid.uuid4())
                await conn.execute(
                    """
                    INSERT INTO work_allocations (
                        id, organization_id, entity_type, entity_id,
                        campaign_list_id, allocation_batch_id,
                        allocated_to_operator_id, allocated_by_operator_id,
                        allocated_at, method, state
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active')
                    """,
                    alloc_id, row["organization_id"] or org, domain, row["id"],
                    campaign_id, batch_id, target, actor_id, now, effective_method,
                )
                await record_ownership_history(
                    conn,
                    organization_id=row["organization_id"] or org,
                    entity_type=domain,
                    entity_id=row["id"],
                    previous_owner_operator_id=None,
                    new_owner_operator_id=target,
                    changed_by_operator_id=actor_id,
                    action="assigned",
                    trigger_source="continuous_allocation" if effective_method == "continuous_pull" else "inventory_allocation",
                    operation_id=batch_id,
                    created_at=now,
                    assignment_purpose="work_allocation",
                    source_campaign_list_id=campaign_id,
                    work_allocation_id=alloc_id,
                )
                if domain == "lead" and not row.get("agent_id"):
                    await conn.execute(
                        """
                        INSERT INTO lead_opportunity_responsibility_history (
                            id, organization_id, lead_id, previous_operator_id,
                            new_operator_id, changed_by_operator_id, change_source,
                            reason, created_at
                        ) VALUES ($1,$2,$3,NULL,$4,$5,'inventory_allocation',$6,$7)
                        """,
                        str(uuid.uuid4()), row["organization_id"] or org, row["id"],
                        target, actor_id, "Allocated from shared inventory", now,
                    )
                allocated_ids.append(row["id"])

            allocated_count = len(allocated_ids)
            status = "completed" if allocated_count >= requested_count else ("empty" if allocated_count == 0 else "partial")
            await conn.execute(
                "UPDATE allocation_batches SET allocated_count = $2, status = $3 WHERE id = $1",
                batch_id, allocated_count, status,
            )
            remaining = await self._remaining_eligible(conn, domain, campaign, org, filters)
            return {
                "batch_id": batch_id,
                "domain": domain,
                "campaign_id": campaign_id,
                "requested_count": requested_count,
                "allocated_count": allocated_count,
                "status": status,
                "contact_ids": allocated_ids,
                "remaining_eligible": remaining,
                "cap": effective_cap,
                "active_unworked_before": active_before,
                "cap_limited": cap_limited,
                "cap_override_applied": cap_override_applied,
                "idempotent_replay": False,
            }

    async def _remaining_eligible(self, conn, domain: str, campaign: dict, org: Optional[str], filters: Optional[dict]) -> int:
        match = self._campaign_match_sql(campaign, domain, "c")
        where = ["c.deleted_at IS NULL", available_sql(domain, "c"), match]
        params: list[Any] = [campaign["id"]]
        idx = 2
        if org:
            where.append(f"c.organization_id = ${idx}")
            params.append(org)
            idx += 1
        clauses, idx = self._apply_campaign_filters(campaign, domain, filters, params, idx)
        where.extend(clauses)
        value = await conn.fetchval(
            f"SELECT COUNT(*) FROM {ENTITY_CONFIG[domain]['table']} c WHERE " + " AND ".join(where),
            *params,
        )
        return int(value or 0)

    # ── Return untouched ────────────────────────────────────────────────────
    async def return_untouched(
        self,
        *,
        current_user: dict,
        domain: str,
        entity_ids: list[str],
        reason: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        owner_col = cfg["owner_col"]
        scoped = await get_scoped_operator_ids(current_user, self.db)
        returned = 0
        skipped: list[dict] = []
        clean_reason = (reason or "").strip() or "Returned untouched to shared inventory"
        operation_id = str(uuid.uuid4())
        for entity_id in list(dict.fromkeys(entity_ids)):
            async with transaction(self.db) as conn:
                row = await conn.fetchrow(
                    f"""
                    SELECT c.id, c.{owner_col} AS owner_id, c.deleted_at,
                           wa.id AS allocation_id,
                           ws.parked_at, ws.manual_call_again_at,
                           ({ready_core_sql(domain, 'c')} AND NOT {worked_sql(domain, 'c')}) AS eligible_return
                    FROM {table} c
                    LEFT JOIN work_allocations wa
                      ON wa.entity_type = $2 AND wa.entity_id = c.id AND wa.state = 'active'
                    LEFT JOIN contact_work_state ws
                      ON ws.entity_type = $2 AND ws.entity_id = c.id
                    WHERE c.id = $1
                      AND ($3::TEXT IS NULL OR c.organization_id = $3)
                    """,
                    entity_id, domain, org,
                )
                if not row:
                    skipped.append({"entity_id": entity_id, "reason": "not_found"})
                    continue
                if row["deleted_at"]:
                    skipped.append({"entity_id": entity_id, "reason": "deleted"})
                    continue
                if not row["owner_id"]:
                    skipped.append({"entity_id": entity_id, "reason": "not_assigned"})
                    continue
                if row["owner_id"] != actor_id and role not in (ROLE_ADMIN, ROLE_MANAGER):
                    skipped.append({"entity_id": entity_id, "reason": "forbidden"})
                    continue
                if scoped is not None and row["owner_id"] not in scoped:
                    skipped.append({"entity_id": entity_id, "reason": "outside_scope"})
                    continue
                if not row["allocation_id"]:
                    skipped.append({"entity_id": entity_id, "reason": "no_active_allocation"})
                    continue
                if row.get("parked_at"):
                    skipped.append({"entity_id": entity_id, "reason": "parked_unpark_first"})
                    continue
                if row.get("manual_call_again_at"):
                    skipped.append({"entity_id": entity_id, "reason": "call_again_clear_first"})
                    continue
                if not row["eligible_return"]:
                    skipped.append({"entity_id": entity_id, "reason": "already_worked_or_not_eligible"})
                    continue
                try:
                    await apply_ownership_change(
                        conn,
                        entity_type=domain,
                        entity_id=entity_id,
                        organization_id=org,
                        current_owner_operator_id=row["owner_id"],
                        new_owner_operator_id=None,
                        actor_operator_id=actor_id,
                        actor_role=role,
                        scoped_operator_ids=scoped,
                        trigger_source="returned_to_inventory",
                        reason=clean_reason,
                        operation_id=operation_id,
                    )
                    returned += 1
                except (OwnershipForbiddenError, OwnershipTargetInvalidError, InventoryError) as exc:
                    skipped.append({"entity_id": entity_id, "reason": getattr(exc, "detail", str(exc))})
                except Exception as exc:  # pragma: no cover - defensive boundary
                    skipped.append({"entity_id": entity_id, "reason": str(exc)})
        return {"returned_count": returned, "skipped": skipped}

    # ── Campaign archive / restore ──────────────────────────────────────────
    async def archive_campaign(
        self, *, current_user: dict, campaign_id: str, domain: str, reason: Optional[str] = None
    ) -> dict:
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
            if campaign.get("archived_at"):
                counts = await self._campaign_counts_by_id(conn, domain, org, [campaign_id], {campaign_id: campaign})
                return _campaign_dict(campaign, domain, counts.get(campaign_id))
            counts = await self._campaign_counts_by_id(conn, domain, org, [campaign_id], {campaign_id: campaign})
            available = int((counts.get(campaign_id) or {}).get("available") or 0)
            if available > 0:
                raise InventoryConflictError(
                    f"Cannot archive while {available} contacts remain available to pull. Allocate them first or keep the campaign active."
                )
            now = _now()
            await conn.execute(
                "UPDATE campaign_lists SET archived_at = $2, archived_by_operator_id = $3 WHERE id = $1",
                campaign_id, now, current_user.get("operator_id"),
            )
            campaign["archived_at"] = now
        counts = await self._campaign_counts_by_id(self.db, domain, org, [campaign_id], {campaign_id: campaign})
        return _campaign_dict(campaign, domain, counts.get(campaign_id))

    async def restore_campaign(self, *, current_user: dict, campaign_id: str, domain: str) -> dict:
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
            await conn.execute(
                "UPDATE campaign_lists SET archived_at = NULL, archived_by_operator_id = NULL WHERE id = $1",
                campaign_id,
            )
            campaign["archived_at"] = None
        counts = await self._campaign_counts_by_id(self.db, domain, org, [campaign_id], {campaign_id: campaign})
        return _campaign_dict(campaign, domain, counts.get(campaign_id))

    # ── Management: reassignment / balanced distribution / workload ────────
    async def _validate_receiver_access(self, conn, target: str, org: Optional[str], domain: str) -> None:
        op = await conn.fetchrow(
            "SELECT role, prospect_dialer_access, agent_dialer_access, buyer_dialer_access FROM operators WHERE id=$1 AND is_active=1 AND ($2::TEXT IS NULL OR organization_id=$2)",
            target, org,
        )
        if not op:
            raise InventoryValidationError("Target representative is not active.")
        flag = {"agent": "agent_dialer_access", "buyer": "buyer_dialer_access", "lead": "prospect_dialer_access"}[domain]
        if op["role"] != ROLE_ADMIN and not int(op.get(flag) or 0):
            raise InventoryValidationError("Target representative does not have access to this contact domain.")

    async def _transfer_open_commitments(
        self, conn, *, domain: str, entity_id: str, old_owner_id: Optional[str],
        new_owner_id: str, actor_id: Optional[str], org: Optional[str], now: str,
    ) -> dict:
        """Audited transfer of commitments currently owned/unassigned by the old owner."""
        cfg = ENTITY_CONFIG[domain]
        event_col = cfg["event_col"]
        sms_kind = "prospect" if domain == "lead" else domain
        transferred = {"events": 0, "callbacks": 0, "conversations": 0}
        status = await conn.execute(
            f"""
            UPDATE events
            SET assigned_operator_id = $2, assigned_by_operator_id = $3, assigned_at = $4
            WHERE {event_col} = $1 AND status = 'Pending' AND deleted_at IS NULL
              AND (assigned_operator_id = $5 OR assigned_operator_id IS NULL)
            """,
            entity_id, new_owner_id, actor_id, now, old_owner_id,
        )
        try:
            transferred["events"] = int(status.split()[-1])
        except Exception:
            pass
        status = await conn.execute(
            """
            UPDATE communication_obligations
            SET assigned_operator_id = $2, assignment_source = 'assigned_representative',
                assigned_at = $3, assigned_by_operator_id = $4
            WHERE kind = 'callback'
              AND state IN ('needs_callback','scheduled')
              AND contact_type = $5 AND contact_id = $1
              AND ($6::TEXT IS NULL OR organization_id = $6)
              AND (assigned_operator_id = $7 OR assigned_operator_id IS NULL)
            """,
            entity_id, new_owner_id, now, actor_id, domain, org, old_owner_id,
        )
        try:
            transferred["callbacks"] = int(status.split()[-1])
        except Exception:
            pass
        # message_response obligations must keep assigned_operator_id NULL
        # (DB CHECK); responsibility is represented on the conversation.
        status = await conn.execute(
            """
            UPDATE sms_conversations
            SET assigned_operator_id = $2, assigned_at = $3, assigned_by_operator_id = $4
            WHERE entity_kind = $5 AND entity_id = $1
              AND ($6::TEXT IS NULL OR organization_id = $6)
              AND deleted_at IS NULL
              AND (assigned_operator_id = $7 OR assigned_operator_id IS NULL)
            """,
            entity_id, new_owner_id, now, actor_id, sms_kind, org, old_owner_id,
        )
        try:
            transferred["conversations"] = int(status.split()[-1])
        except Exception:
            pass
        return transferred

    async def reassign_allocations(
        self,
        *,
        current_user: dict,
        domain: str,
        entity_ids: list[str],
        target_operator_id: str,
        transfer_commitments: bool = True,
        reason: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        owner_col = cfg["owner_col"]
        now = _now()
        operation_id = str(uuid.uuid4())
        reassigned = 0
        skipped: list[dict] = []
        transfer_summary = {"events": 0, "callbacks": 0, "conversations": 0}
        scoped = await get_scoped_operator_ids(current_user, self.db)
        for entity_id in list(dict.fromkeys(entity_ids)):
            async with transaction(self.db) as conn:
                target = await self._resolve_target_operator(conn, current_user, domain, target_operator_id)
                await self._validate_receiver_access(conn, target, org, domain)
                row = await conn.fetchrow(
                    f"SELECT id, organization_id, {owner_col} AS owner_id, deleted_at FROM {table} WHERE id=$1",
                    entity_id,
                )
                if not row or row["deleted_at"] or (org and row["organization_id"] != org):
                    skipped.append({"entity_id": entity_id, "reason": "not_found"})
                    continue
                old_owner = row["owner_id"]
                if not old_owner:
                    skipped.append({"entity_id": entity_id, "reason": "not_assigned"})
                    continue
                if old_owner == target:
                    skipped.append({"entity_id": entity_id, "reason": "already_assigned"})
                    continue
                if scoped is not None and old_owner not in scoped:
                    skipped.append({"entity_id": entity_id, "reason": "outside_scope"})
                    continue
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    f"alloc-rep:{org or ''}:{target}",
                )
                org_cap, _, _ = await self._organization_cap(conn, org)
                target_unworked = await self._count_active_unworked_for_operator(conn, org, target)
                if target_unworked >= org_cap:
                    # Only unworked allocations count toward the cap; worked
                    # reassignments do not consume additional unworked capacity.
                    if not await conn.fetchval(
                        f"SELECT {worked_sql(domain, 'c')} FROM {table} c WHERE c.id = $1",
                        entity_id,
                    ):
                        skipped.append({"entity_id": entity_id, "reason": "allocation_cap"})
                        continue
                active_call = await conn.fetchrow(
                    f"SELECT 1 FROM active_call_sessions WHERE status='active' AND deleted_at IS NULL AND {cfg['call_col']} = $1 LIMIT 1",
                    entity_id,
                )
                reservation = await conn.fetchrow(
                    """
                    SELECT id FROM contact_reservations
                    WHERE status='active' AND expires_at > $3
                      AND (
                        (entity_type = $1 AND entity_id = $2)
                        OR (phone_key IS NOT NULL AND phone_key = (SELECT {pk} FROM {table} WHERE id = $2))
                      )
                    LIMIT 1
                    """.replace("{pk}", cfg["phone_key_expr"].replace("c.", "")).replace("{table}", table),
                    domain, entity_id, now,
                )
                if active_call or reservation:
                    skipped.append({"entity_id": entity_id, "reason": "active_call_or_reservation"})
                    continue
                try:
                    await apply_ownership_change(
                        conn,
                        entity_type=domain,
                        entity_id=entity_id,
                        organization_id=row["organization_id"] or org,
                        current_owner_operator_id=old_owner,
                        new_owner_operator_id=target,
                        actor_operator_id=actor_id,
                        actor_role=role,
                        scoped_operator_ids=scoped,
                        trigger_source="manager_reassignment",
                        reason=(reason or "Reassigned by manager").strip(),
                        operation_id=f"{operation_id}:{entity_id}",
                    )
                except Exception as exc:
                    skipped.append({"entity_id": entity_id, "reason": getattr(exc, "detail", str(exc))})
                    continue
                if transfer_commitments:
                    moved = await self._transfer_open_commitments(
                        conn, domain=domain, entity_id=entity_id,
                        old_owner_id=old_owner, new_owner_id=target,
                        actor_id=actor_id, org=row["organization_id"] or org, now=now,
                    )
                    for key in transfer_summary:
                        transfer_summary[key] += moved.get(key, 0)
                reassigned += 1
        return {
            "reassigned_count": reassigned,
            "skipped": skipped,
            "transferred": transfer_summary,
        }

    async def allocate_balanced(
        self,
        *,
        current_user: dict,
        domain: str,
        campaign_id: str,
        count: int,
        target_operator_ids: list[str],
        filters: Optional[dict] = None,
        idempotency_key: Optional[str] = None,
        override_reason: Optional[str] = None,
    ) -> dict:
        """Single-transaction balanced allocation across multiple reps.

        All representative locks are acquired in sorted order, caps are checked
        before any row changes, and any error rolls back the entire operation.
        Insufficient inventory is reported as an explicit partial result.
        """
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        targets = list(dict.fromkeys(t for t in target_operator_ids if t))
        if not targets:
            raise InventoryValidationError("Select at least one representative.")
        if count < len(targets):
            raise InventoryValidationError("Total count must be at least the number of selected representatives.")
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        scoped = await get_scoped_operator_ids(current_user, self.db)
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        owner_col = cfg["owner_col"]
        ordered_targets = sorted(targets)

        async with transaction(self.db) as conn:
            if idempotency_key:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    f"alloc-idem:{org or ''}:{domain}:{idempotency_key}",
                )
                existing = await conn.fetchrow(
                    """
                    SELECT * FROM allocation_batches
                    WHERE COALESCE(organization_id, '') = COALESCE($1, '')
                      AND entity_type = $2 AND idempotency_key = $3
                    """,
                    org, domain, idempotency_key,
                )
                if existing:
                    rows = await conn.fetch(
                        "SELECT entity_id, allocated_to_operator_id FROM work_allocations WHERE allocation_batch_id = $1 ORDER BY allocated_at, id",
                        existing["id"],
                    )
                    by_rep: dict[str, list[str]] = {t: [] for t in targets}
                    for r in rows:
                        by_rep.setdefault(r["allocated_to_operator_id"], []).append(r["entity_id"])
                    campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
                    remaining = await self._remaining_eligible(conn, domain, campaign, org, filters)
                    batches = [
                        {
                            "batch_id": existing["id"], "domain": domain, "campaign_id": campaign_id,
                            "requested_count": 0, "allocated_count": len(ids),
                            "status": "completed" if ids else "empty", "contact_ids": ids,
                            "remaining_eligible": remaining, "cap": DEFAULT_ALLOCATION_CAP,
                            "active_unworked_before": 0, "cap_limited": False,
                            "cap_override_applied": False, "idempotent_replay": True,
                        }
                        for _, ids in by_rep.items()
                    ]
                    return {
                        "batch_id": existing["id"],
                        "requested_count": int(existing["requested_count"] or 0),
                        "allocated_count": int(existing["allocated_count"] or 0),
                        "batches": batches,
                        "targets": targets,
                        "status": existing["status"],
                        "idempotent_replay": True,
                    }

            # Deadlock-safe per-rep serialization, sorted by operator id.
            for target in ordered_targets:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    f"alloc-rep:{org or ''}:{target}",
                )
            for target in ordered_targets:
                await self._resolve_target_operator(conn, current_user, domain, target)
                await self._validate_receiver_access(conn, target, org, domain)

            campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
            if campaign.get("archived_at"):
                raise InventoryConflictError("This campaign is archived. Restore it before allocating contacts.")
            if campaign.get("campaign_role") not in VALID_ALLOCATABLE_ROLES:
                raise InventoryValidationError("This campaign does not support shared allocation.")
            if not int(campaign.get("shared_allocation_enabled") if campaign.get("shared_allocation_enabled") is not None else 1):
                raise InventoryValidationError("Shared allocation is disabled for this campaign.")

            org_cap, _, _ = await self._organization_cap(conn, org)
            active_before: dict[str, int] = {}
            capacity: dict[str, int] = {}
            for target in targets:
                before = await self._count_active_unworked_for_operator(conn, org, target)
                active_before[target] = before
                capacity[target] = max(0, org_cap - before)
            if sum(capacity.values()) < count:
                raise InventoryCapError(
                    "Not enough active-unworked allocation capacity across the selected representatives: "
                    + ", ".join(f"{t}: {capacity[t]} remaining" for t in targets)
                )

            # Equal split with remainder, then move excess above a rep's
            # remaining cap to reps that still have capacity.
            base, rem = divmod(int(count), len(targets))
            desired = {target: base + (1 if i < rem else 0) for i, target in enumerate(targets)}
            excess = sum(max(0, share - capacity[t]) for t, share in desired.items())
            for target, share in list(desired.items()):
                if share > capacity[target]:
                    desired[target] = capacity[target]
            idx = 0
            while excess > 0:
                progressed = False
                for target in targets:
                    if excess <= 0:
                        break
                    room = capacity[target] - desired[target]
                    if room > 0:
                        add = min(room, excess)
                        desired[target] += add
                        excess -= add
                        progressed = True
                if not progressed:
                    break
            if excess > 0:
                raise InventoryCapError("Not enough active-unworked allocation capacity across the selected representatives.")

            now = _now()
            batch_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO allocation_batches (
                    id, organization_id, entity_type, campaign_list_id,
                    created_by_operator_id, method, requested_count, allocated_count,
                    status, filters_json, idempotency_key, notes, created_at
                ) VALUES ($1,$2,$3,$4,$5,'balanced',$6,0,'empty',$7,$8,$9,$10)
                """,
                batch_id, org, domain, campaign_id, actor_id, int(count),
                None if not filters else str(filters), idempotency_key,
                (override_reason or "").strip() or None, now,
            )

            match = self._campaign_match_sql(campaign, domain, "c")
            allocated_by_target: dict[str, list[str]] = {t: [] for t in targets}
            for target in targets:
                share = desired[target]
                if share <= 0:
                    continue
                where = ["c.deleted_at IS NULL", available_sql(domain, "c"), match]
                params: list[Any] = [campaign_id]
                pidx = 2
                if org:
                    where.append(f"c.organization_id = ${pidx}")
                    params.append(org)
                    pidx += 1
                filter_clauses, pidx = self._apply_campaign_filters(campaign, domain, filters, params, pidx)
                where.extend(filter_clauses)
                where_sql = " AND ".join(where)
                owner_param = pidx
                now_param = pidx + 1
                limit_param = pidx + 2
                params.extend([target, now, share])
                opportunity_sync_sql = (
                    f", opportunity_owner_operator_id = CASE WHEN c.agent_id IS NULL AND COALESCE(c.opportunity_reassignment_required, 0) = 0 "
                    f"THEN ${owner_param} ELSE c.opportunity_owner_operator_id END"
                    if domain == "lead" else ""
                )
                returning_extra = ", c.agent_id" if domain == "lead" else ""
                rows = await conn.fetch(
                    f"""
                    WITH candidates AS (
                        SELECT c.id
                        FROM {table} c
                        WHERE {where_sql}
                        ORDER BY c.created_at ASC NULLS LAST, c.id ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT ${limit_param}
                    )
                    UPDATE {table} c
                    SET {owner_col} = ${owner_param}, updated_at = ${now_param}{opportunity_sync_sql}
                    FROM candidates cand
                    WHERE c.id = cand.id
                      AND c.{owner_col} IS NULL
                      AND c.deleted_at IS NULL
                    RETURNING c.id, c.organization_id{returning_extra}
                    """,
                    *params,
                )
                for row in rows:
                    alloc_id = str(uuid.uuid4())
                    await conn.execute(
                        """
                        INSERT INTO work_allocations (
                            id, organization_id, entity_type, entity_id,
                            campaign_list_id, allocation_batch_id,
                            allocated_to_operator_id, allocated_by_operator_id,
                            allocated_at, method, state
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'balanced','active')
                        """,
                        alloc_id, row["organization_id"] or org, domain, row["id"],
                        campaign_id, batch_id, target, actor_id, now,
                    )
                    await record_ownership_history(
                        conn,
                        organization_id=row["organization_id"] or org,
                        entity_type=domain,
                        entity_id=row["id"],
                        previous_owner_operator_id=None,
                        new_owner_operator_id=target,
                        changed_by_operator_id=actor_id,
                        action="assigned",
                        trigger_source="inventory_allocation",
                        operation_id=batch_id,
                        created_at=now,
                        assignment_purpose="work_allocation",
                        source_campaign_list_id=campaign_id,
                        work_allocation_id=alloc_id,
                    )
                    if domain == "lead" and not row.get("agent_id"):
                        await conn.execute(
                            """
                            INSERT INTO lead_opportunity_responsibility_history (
                                id, organization_id, lead_id, previous_operator_id,
                                new_operator_id, changed_by_operator_id, change_source,
                                reason, created_at
                            ) VALUES ($1,$2,$3,NULL,$4,$5,'inventory_allocation',$6,$7)
                            """,
                            str(uuid.uuid4()), row["organization_id"] or org, row["id"],
                            target, actor_id, "Balanced allocation from shared inventory", now,
                        )
                    allocated_by_target[target].append(row["id"])

            total_allocated = sum(len(v) for v in allocated_by_target.values())
            status = "completed" if total_allocated >= int(count) else ("empty" if total_allocated == 0 else "partial")
            await conn.execute(
                "UPDATE allocation_batches SET allocated_count = $2, status = $3 WHERE id = $1",
                batch_id, total_allocated, status,
            )
            remaining = await self._remaining_eligible(conn, domain, campaign, org, filters)
            batches = [
                {
                    "batch_id": batch_id, "domain": domain, "campaign_id": campaign_id,
                    "requested_count": desired[t], "allocated_count": len(allocated_by_target[t]),
                    "status": "completed" if len(allocated_by_target[t]) >= desired[t] else ("empty" if not allocated_by_target[t] else "partial"),
                    "contact_ids": allocated_by_target[t],
                    "remaining_eligible": remaining, "cap": org_cap,
                    "active_unworked_before": active_before[t], "cap_limited": False,
                    "cap_override_applied": False, "idempotent_replay": False,
                }
                for t in targets
            ]
            return {
                "batch_id": batch_id,
                "requested_count": int(count),
                "allocated_count": total_allocated,
                "status": status,
                "batches": batches,
                "targets": targets,
                "remaining_eligible": remaining,
                "idempotent_replay": False,
            }

    async def return_untouched_for_operator(
        self, *, current_user: dict, operator_id: str, domain: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        org = current_user.get("organization_id")
        scoped = await get_scoped_operator_ids(current_user, self.db)
        if scoped is not None and operator_id not in scoped:
            raise InventoryForbiddenError("Representative is outside your team scope.")
        params: list[Any] = [operator_id]
        where = ["state = 'active'", "allocated_to_operator_id = $1"]
        if org:
            params.append(org)
            where.append(f"($2::TEXT IS NULL OR organization_id = $2 OR organization_id IS NULL)")
        if domain:
            params.append(domain)
            where.append(f"entity_type = ${len(params)}")
        rows = await self.db.fetch(
            f"SELECT entity_type, entity_id FROM work_allocations WHERE {' AND '.join(where)}",
            *params,
        )
        by_domain: dict[str, list[str]] = {}
        for row in rows:
            by_domain.setdefault(row["entity_type"], []).append(row["entity_id"])
        returned = 0
        skipped: list[dict] = []
        for dtype, ids in by_domain.items():
            res = await self.return_untouched(
                current_user=current_user, domain=dtype, entity_ids=ids,
                reason=reason or "Returned untouched during employee deactivation",
            )
            returned += res["returned_count"]
            skipped.extend(res["skipped"])
        return {"returned_count": returned, "skipped": skipped}

    async def workload_summary(
        self, *, current_user: dict, domain: str, include_inactive: bool = True
    ) -> dict:
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        scope_ids = await self._scoped_operator_ids_for(current_user)
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        owner_col = cfg["owner_col"]
        state_sql = inventory_state_sql(domain, "c")
        rows = await self.db.fetch(
            f"""
            SELECT c.{owner_col} AS operator_id,
                   {state_sql} AS inventory_state,
                   COUNT(*) AS count
            FROM {table} c
            WHERE c.deleted_at IS NULL AND c.{owner_col} IS NOT NULL
              AND ($1::TEXT IS NULL OR c.organization_id = $1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
            GROUP BY c.{owner_col}, inventory_state
            """,
            org, scope_ids,
        )
        ops = await self.db.fetch(
            """
            SELECT id, username, first_name, last_name, role, is_active,
                   agent_dialer_access, buyer_dialer_access, prospect_dialer_access
            FROM operators
            WHERE ($1::TEXT IS NULL OR organization_id = $1)
              AND ($2::BOOLEAN OR is_active = 1)
              AND ($3::TEXT[] IS NULL OR id = ANY($3::TEXT[]))
            ORDER BY is_active DESC, first_name NULLS LAST, username
            """,
            org, include_inactive, scope_ids,
        )
        by_rep: dict[str, dict] = {}
        for op in ops:
            name = " ".join(p for p in [op.get("first_name"), op.get("last_name")] if p).strip() or op["username"]
            by_rep[op["id"]] = {
                "operator_id": op["id"],
                "username": op["username"],
                "name": name,
                "role": op["role"],
                "is_active": bool(int(op["is_active"] or 0)),
                "work_queue": 0,
                "blocked": 0,
                "assigned_worked": 0,
                "established_relationships": 0,
                "disqualified": 0,
                "restricted": 0,
                "other_owned": 0,
                "total_owned": 0,
                "oldest_unworked_allocated_at": None,
                "oldest_unworked_age_days": None,
                "last_activity_at": None,
            }
        state_map = {
            "assigned_unworked_ready": "work_queue",
            "assigned_unworked_blocked": "blocked",
            "assigned_worked": "assigned_worked",
            "relationships": "established_relationships",
            "disqualified": "disqualified",
            "restricted": "restricted",
        }
        for row in rows:
            key = state_map.get(row["inventory_state"])
            op_id = row["operator_id"]
            if op_id not in by_rep:
                by_rep[op_id] = {
                    "operator_id": op_id, "username": "(inactive/unknown)", "name": "Inactive or removed representative",
                    "role": "unknown", "is_active": False, "work_queue": 0, "blocked": 0,
                    "assigned_worked": 0, "established_relationships": 0,
                    "disqualified": 0, "restricted": 0, "other_owned": 0,
                    "total_owned": 0, "oldest_unworked_allocated_at": None,
                    "oldest_unworked_age_days": None, "last_activity_at": None,
                }
            count = int(row["count"] or 0)
            by_rep[op_id]["total_owned"] += count
            if key:
                by_rep[op_id][key] += count
            else:
                by_rep[op_id]["other_owned"] += count
        # Oldest active unworked allocation and most recent activity per rep.
        oldest_rows = await self.db.fetch(
            f"""
            SELECT wa.allocated_to_operator_id AS operator_id, MIN(wa.allocated_at) AS oldest
            FROM work_allocations wa
            JOIN {table} c ON c.id = wa.entity_id
            WHERE wa.entity_type = $2 AND wa.state = 'active'
              AND c.deleted_at IS NULL AND c.{owner_col} = wa.allocated_to_operator_id
              AND ($1::TEXT IS NULL OR c.organization_id = $1)
              AND ($3::TEXT[] IS NULL OR wa.allocated_to_operator_id = ANY($3::TEXT[]))
              AND NOT {worked_sql(domain, 'c')}
            GROUP BY wa.allocated_to_operator_id
            """,
            org, domain, scope_ids,
        )
        now_dt = datetime.now(timezone.utc)
        for row in oldest_rows:
            bucket = by_rep.get(row["operator_id"])
            if not bucket:
                continue
            bucket["oldest_unworked_allocated_at"] = row["oldest"]
            parsed = None
            try:
                parsed = datetime.fromisoformat(str(row["oldest"]).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
            except Exception:
                parsed = None
            if parsed:
                bucket["oldest_unworked_age_days"] = round(max(0.0, (now_dt - parsed).total_seconds() / 86400.0), 1)
        activity_rows = await self.db.fetch(
            f"""
            SELECT c.{owner_col} AS operator_id, MAX(cl.created_at) AS last_activity
            FROM call_logs cl
            JOIN {table} c ON c.id = cl.{cfg['call_col']}
            WHERE c.deleted_at IS NULL AND c.{owner_col} IS NOT NULL
              AND ($1::TEXT IS NULL OR c.organization_id = $1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
            GROUP BY c.{owner_col}
            """,
            org, scope_ids,
        )
        for row in activity_rows:
            bucket = by_rep.get(row["operator_id"])
            if bucket:
                bucket["last_activity_at"] = row["last_activity"]
        items = list(by_rep.values())
        total_fields = (
            "work_queue", "blocked", "assigned_worked", "established_relationships",
            "disqualified", "restricted", "other_owned", "total_owned",
        )
        return {
            "domain": domain,
            "items": items,
            "total": len(items),
            "totals": {field: sum(int(i.get(field) or 0) for i in items) for field in total_fields},
        }

    async def workload_contacts(
        self, *, current_user: dict, domain: str, operator_id: str,
        bucket: Optional[str] = None, search: Optional[str] = None,
    ) -> dict:
        """Manager drill-down for one representative's workload bucket."""
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        scope_ids = await self._scoped_operator_ids_for(current_user)
        if scope_ids is not None and operator_id not in scope_ids:
            raise InventoryForbiddenError("Representative is outside your team scope.")
        cfg = ENTITY_CONFIG[domain]
        bucket_map = {
            "work_queue": "assigned_unworked_ready",
            "blocked": "assigned_unworked_blocked",
            "assigned_worked": "assigned_worked",
            "established_relationships": "relationships",
            "relationships": "relationships",
            "disqualified": "disqualified",
            "restricted": "restricted",
        }
        target_state = bucket_map.get((bucket or "total_owned").strip().lower())
        base = contact_row_sql(domain, "c")
        params: list[Any] = [operator_id]
        where = ["q.owner_operator_id = $1"]
        if org:
            params.append(org)
            where.append(f"q.organization_id = ${len(params)}")
        if target_state:
            params.append(target_state)
            where.append(f"q.inventory_state = ${len(params)}")
        if search and search.strip():
            params.append(f"%{search.strip().lower()}%")
            idx = len(params)
            where.append(
                f"(LOWER(COALESCE(q.name,'')) LIKE ${idx} OR COALESCE(q.phone,'') LIKE ${idx} OR LOWER(COALESCE(q.email,'')) LIKE ${idx})"
            )
        rows = await self.db.fetch(
            f"""
            SELECT q.* FROM ({base}) q
            WHERE {' AND '.join(where)}
            ORDER BY (q.allocated_at IS NULL), q.allocated_at ASC NULLS LAST,
                     COALESCE(q.last_attempt_at, q.created_at) ASC
            LIMIT 500
            """,
            *params,
        )
        items = []
        for row in rows:
            row = dict(row)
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
                "owner_operator_id": row.get("owner_operator_id") or operator_id,
                "owner_username": row.get("owner_username"),
                "owner_name": owner_name,
                "original_campaign_list_id": row.get("original_campaign_list_id"),
                "created_at": row.get("created_at"),
                "allocated_at": row.get("allocated_at"),
                "last_attempt_at": row.get("last_attempt_at") or row.get("last_completed_attempt_at"),
                "first_outreach_completed_at": row.get("first_outreach_completed_at"),
                "last_completed_outcome": row.get("last_completed_outcome"),
                "no_contact_attempt_count": int(row.get("no_contact_attempt_count") or 0),
                "inventory_state": row.get("inventory_state"),
                "exclusion_reason": row.get("exclusion_reason"),
            })
        return {"domain": domain, "operator_id": operator_id, "bucket": bucket or "total_owned", "items": items, "total": len(items)}

    async def list_needs_attention(self, *, current_user: dict, domain: str) -> dict:
        """Owned contacts flagged under inactive owners (management view)."""
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        scope_ids = await self._scoped_operator_ids_for(current_user)
        cfg = ENTITY_CONFIG[domain]
        base = contact_row_sql(domain, "c")
        rows = await self.db.fetch(
            f"""
            SELECT q.* FROM ({base}) q
            JOIN operators o ON o.id = q.owner_operator_id
                             AND (o.organization_id = q.organization_id OR o.organization_id IS NULL)
            WHERE q.owner_operator_id IS NOT NULL AND o.is_active = 0
              AND ($1::TEXT IS NULL OR q.organization_id = $1)
              AND ($2::TEXT[] IS NULL OR q.owner_operator_id = ANY($2::TEXT[]))
            ORDER BY q.created_at ASC NULLS LAST, q.id ASC
            LIMIT 500
            """,
            org, scope_ids,
        )
        items = []
        for row in rows:
            row = dict(row)
            items.append({
                "id": row["id"], "name": row.get("name"), "phone": row.get("phone"),
                "owner_operator_id": row.get("owner_operator_id"),
                "owner_username": row.get("owner_username"),
                "inventory_state": row.get("inventory_state"),
                "status": row.get("status"),
                "exclusion_reason": row.get("exclusion_reason"),
            })
        return {"domain": domain, "items": items, "total": len(items)}

    async def attribution_summary(
        self, *, current_user: dict, domain: str
    ) -> dict:
        """Phase 3E attribution foundations (minimal, additive reporting).

        Phase 4: management-only and scoped to the manager's direct reports
        (or the full organization for administrators)."""
        self._require_allocation_enabled()
        self._require_manager_or_admin(current_user)
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        scope_ids = await self._scoped_operator_ids_for(current_user)
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        call_col = cfg["call_col"]
        owner_col = cfg["owner_col"]
        state_sql = inventory_state_sql(domain, "c")
        state_rows = await self.db.fetch(
            f"""
            SELECT {state_sql} AS inventory_state, COUNT(*) AS count
            FROM {table} c
            WHERE c.deleted_at IS NULL AND ($1::TEXT IS NULL OR c.organization_id = $1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
            GROUP BY inventory_state
            """,
            org, scope_ids,
        )
        inventory = {row["inventory_state"]: int(row["count"] or 0) for row in state_rows}
        import_row = await self.db.fetchrow(
            """
            SELECT COALESCE(SUM(rows_received),0) AS rows_received,
                   COALESCE(SUM(created_count),0) AS unique_created,
                   COALESCE(SUM(matched_existing_count),0) AS matched_existing,
                   COALESCE(SUM(duplicate_count),0) AS duplicates,
                   COALESCE(SUM(invalid_count),0) AS invalid
            FROM campaign_import_batches
            WHERE entity_type = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
              AND ($3::TEXT[] IS NULL OR imported_by_operator_id = ANY($3::TEXT[]))
            """,
            domain, org, scope_ids,
        )
        alloc_rows = await self.db.fetch(
            """
            SELECT method, state, COUNT(*) AS count
            FROM work_allocations
            WHERE entity_type = $1 AND ($2::TEXT IS NULL OR organization_id = $2)
              AND ($3::TEXT[] IS NULL OR allocated_to_operator_id = ANY($3::TEXT[]))
            GROUP BY method, state
            """,
            domain, org, scope_ids,
        )
        allocations: dict[str, int] = {}
        for row in alloc_rows:
            allocations[row["state"]] = allocations.get(row["state"], 0) + int(row["count"] or 0)
        attempts = await self.db.fetchval(
            f"SELECT COUNT(*) FROM call_logs cl JOIN {table} c ON c.id = cl.{call_col} WHERE cl.direction='outbound' AND ($1::TEXT IS NULL OR c.organization_id=$1) AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))",
            org, scope_ids,
        ) or 0
        attempted_contacts = await self.db.fetchval(
            f"SELECT COUNT(DISTINCT cl.{call_col}) FROM call_logs cl JOIN {table} c ON c.id = cl.{call_col} WHERE cl.direction='outbound' AND ($1::TEXT IS NULL OR c.organization_id=$1) AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))",
            org, scope_ids,
        ) or 0
        contact_attempts = await self.db.fetchval(
            f"""
            SELECT COUNT(DISTINCT cl.{call_col}) FROM call_logs cl JOIN {table} c ON c.id = cl.{call_col}
            WHERE cl.direction='outbound'
              AND (cl.meaningful_interaction = 1 OR COALESCE(cl.business_outcome,'') IN
                   ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact'))
              AND ($1::TEXT IS NULL OR c.organization_id=$1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
            """,
            org, scope_ids,
        ) or 0
        meaningful = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM contact_meaningful_interactions mi
            JOIN {table} c ON c.id = mi.entity_id
            WHERE mi.entity_type=$1 AND ($2::TEXT IS NULL OR mi.organization_id=$2)
              AND ($3::TEXT[] IS NULL OR c.{owner_col} = ANY($3::TEXT[]))
            """,
            domain, org, scope_ids,
        ) or 0
        completed_outreach = await self.db.fetchval(
            f"""
            SELECT COUNT(*) FROM {table} c
            WHERE c.deleted_at IS NULL AND ($1::TEXT IS NULL OR c.organization_id=$1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
              AND ({evidence_sql(domain, 'c')})
            """,
            org, scope_ids,
        ) or 0
        # Median allocation -> first completed outreach (hours), from real
        # allocation/work-state timestamps only; null when no completed sample.
        pairs = await self.db.fetch(
            f"""
            SELECT wa.allocated_at, ws.first_outreach_completed_at
            FROM work_allocations wa
            JOIN {table} c ON c.id = wa.entity_id
            JOIN contact_work_state ws ON ws.entity_type = wa.entity_type AND ws.entity_id = wa.entity_id
            WHERE wa.entity_type = $1 AND ($2::TEXT IS NULL OR wa.organization_id = $2)
              AND ws.first_outreach_completed_at IS NOT NULL
            LIMIT 5000
            """,
            domain, org,
        )
        durations = []
        for row in pairs:
            try:
                a = datetime.fromisoformat(row["allocated_at"].replace("Z", "+00:00"))
                b = datetime.fromisoformat(row["first_outreach_completed_at"].replace("Z", "+00:00"))
                if b >= a:
                    durations.append((b - a).total_seconds() / 3600.0)
            except Exception:
                pass
        durations.sort()
        median_hours = None
        if durations:
            mid = len(durations) // 2
            median_hours = durations[mid] if len(durations) % 2 else (durations[mid - 1] + durations[mid]) / 2

        # Attribution by representative (wherever supported by existing schema).
        reps: dict[str, dict] = {}

        def rep_bucket(op_id: Optional[str]) -> dict:
            key = op_id or "unattributed"
            if key not in reps:
                reps[key] = {
                    "operator_id": op_id, "imported": 0, "allocated": 0,
                    "contacted_contacts": 0, "meaningful_interactions": 0,
                    "relationships_established": 0, "appointments_scheduled": 0,
                    "appointments_completed": 0, "opportunities_progressed": 0,
                }
            return reps[key]

        for row in await self.db.fetch(
            """
            SELECT acquired_by_operator_id AS op, COUNT(DISTINCT entity_id) AS count
            FROM contact_acquisition_events
            WHERE entity_type=$1 AND ($2::TEXT IS NULL OR organization_id=$2)
            GROUP BY acquired_by_operator_id
            """,
            domain, org,
        ):
            rep_bucket(row["op"])["imported"] += int(row["count"] or 0)
        for row in await self.db.fetch(
            """
            SELECT allocated_to_operator_id AS op, COUNT(*) AS count
            FROM work_allocations
            WHERE entity_type=$1 AND ($2::TEXT IS NULL OR organization_id=$2)
              AND ($3::TEXT[] IS NULL OR allocated_to_operator_id = ANY($3::TEXT[]))
            GROUP BY allocated_to_operator_id
            """,
            domain, org, scope_ids,
        ):
            rep_bucket(row["op"])["allocated"] += int(row["count"] or 0)
        for row in await self.db.fetch(
            f"""
            SELECT cl.operator_id AS op, COUNT(DISTINCT cl.{call_col}) AS contacts,
                   SUM(CASE WHEN cl.meaningful_interaction=1 OR COALESCE(cl.business_outcome,'') IN
                       ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact') THEN 1 ELSE 0 END) AS meaningful
            FROM call_logs cl JOIN {table} c ON c.id = cl.{call_col}
            WHERE cl.direction='outbound' AND ($1::TEXT IS NULL OR c.organization_id=$1)
            GROUP BY cl.operator_id
            """,
            org,
        ):
            b = rep_bucket(row["op"])
            b["contacted_contacts"] += int(row["contacts"] or 0)
            b["meaningful_interactions"] += int(row["meaningful"] or 0)
        if domain != "lead":
            for row in await self.db.fetch(
                """
                SELECT changed_by_operator_id AS op, COUNT(DISTINCT entity_id) AS count
                FROM relationship_status_history
                WHERE entity_type=$1 AND new_status IN ('Nurture','Active')
                  AND ($2::TEXT IS NULL OR organization_id=$2)
                GROUP BY changed_by_operator_id
                """,
                domain, org,
            ):
                rep_bucket(row["op"])["relationships_established"] += int(row["count"] or 0)
        for row in await self.db.fetch(
            """
            SELECT COALESCE(booked_by_operator_id, operator_id) AS op,
                   SUM(CASE WHEN event_purpose='appointment' THEN 1 ELSE 0 END) AS scheduled,
                   SUM(CASE WHEN event_purpose='appointment' AND status='Completed' THEN 1 ELSE 0 END) AS completed
            FROM events
            WHERE deleted_at IS NULL AND ($1::TEXT IS NULL OR organization_id=$1)
              AND ($2::TEXT[] IS NULL OR COALESCE(booked_by_operator_id, operator_id) = ANY($2::TEXT[]))
            GROUP BY COALESCE(booked_by_operator_id, operator_id)
            """,
            org, scope_ids,
        ):
            b = rep_bucket(row["op"])
            b["appointments_scheduled"] += int(row["scheduled"] or 0)
            b["appointments_completed"] += int(row["completed"] or 0)
        if domain == "lead":
            for row in await self.db.fetch(
                """
                SELECT lsh.operator_id AS op, COUNT(DISTINCT lsh.lead_id) AS count
                FROM lead_stage_history lsh JOIN leads l ON l.id = lsh.lead_id
                WHERE lsh.to_stage NOT IN ('Ingested','Prospect','Agent Listing')
                  AND ($1::TEXT IS NULL OR l.organization_id=$1)
                  AND ($2::TEXT[] IS NULL OR lsh.operator_id = ANY($2::TEXT[]))
                GROUP BY lsh.operator_id
                """,
                org, scope_ids,
            ):
                rep_bucket(row["op"])["opportunities_progressed"] += int(row["count"] or 0)

        # Source performance — normalize equivalent labels (manual/Manual,
        # whitespace/underscore differences) before grouping.
        source_rows = await self.db.fetch(
            f"""
            SELECT LOWER(TRIM(REPLACE({cfg['source_expr']}, '_', ' '))) AS source,
                   COUNT(*) AS contacts,
                   COUNT(*) FILTER (WHERE {state_sql} = 'available') AS available,
                   COUNT(*) FILTER (WHERE c.{owner_col} IS NOT NULL) AS assigned,
                   COUNT(*) FILTER (WHERE {worked_sql(domain, 'c')}) AS worked,
                   COUNT(*) FILTER (WHERE {established_condition(domain, 'c')}) AS relationships
            FROM {table} c
            WHERE c.deleted_at IS NULL AND ($1::TEXT IS NULL OR c.organization_id = $1)
              AND ($2::TEXT[] IS NULL OR c.{owner_col} = ANY($2::TEXT[]))
            GROUP BY LOWER(TRIM(REPLACE({cfg['source_expr']}, '_', ' ')))
            ORDER BY contacts DESC
            """,
            org, scope_ids,
        )
        return {
            "domain": domain,
            "inventory": inventory,
            "imports": {
                "rows_received": int(import_row["rows_received"] or 0),
                "unique_created": int(import_row["unique_created"] or 0),
                "matched_existing": int(import_row["matched_existing"] or 0),
                "duplicates": int(import_row["duplicates"] or 0),
                "invalid": int(import_row["invalid"] or 0),
            },
            "allocations": allocations,
            "outcomes": {
                "attempts": int(attempts),
                "contacts_attempted": int(attempted_contacts),
                "contacts_with_human_outcome": int(contact_attempts),
                "contact_rate": round((contact_attempts / attempted_contacts), 4) if attempted_contacts else 0.0,
                "meaningful_interactions": int(meaningful),
                "outreach_completed": int(completed_outreach),
                "median_hours_allocation_to_first_outreach": round(median_hours, 2) if median_hours is not None else None,
            },
            "by_representative": list(reps.values()),
            "by_source": [
                {
                    "source": row["source"],
                    "contacts": int(row["contacts"] or 0),
                    "available": int(row["available"] or 0),
                    "assigned": int(row["assigned"] or 0),
                    "worked": int(row["worked"] or 0),
                    "relationships": int(row["relationships"] or 0),
                }
                for row in source_rows
            ],
        }

    # ── Needs Review ────────────────────────────────────────────────────────
    async def list_review(
        self,
        *,
        current_user: dict,
        domain: str,
        organization_id: Optional[str],
        page: int = 1,
        per_page: int = 50,
    ) -> dict:
        self._require_allocation_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        self._require_manager_or_admin(current_user)
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 50)), 100)
        cfg = ENTITY_CONFIG[domain]
        params: list[Any] = []
        org_clause = ""
        if organization_id:
            params.append(organization_id)
            org_clause = "AND c.organization_id = $1"
        idx = len(params) + 1
        where = f"c.deleted_at IS NULL AND {review_sql(domain, 'c')} {org_clause}"
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM {cfg['table']} c WHERE {where}", *params
        ) or 0
        rows = await self.db.fetch(
            f"""
            SELECT c.id FROM {cfg['table']} c
            WHERE {where}
            ORDER BY c.created_at ASC NULLS LAST, c.id ASC
            LIMIT ${idx} OFFSET ${idx + 1}
            """,
            *params, per_page, (page - 1) * per_page,
        )
        ids = [r["id"] for r in rows]
        items = []
        if ids:
            base = contact_row_sql(domain, "c")
            detail_rows = await self.db.fetch(
                f"SELECT * FROM ({base}) q WHERE q.id = ANY($1::TEXT[])",
                ids,
            )
            by_id = {r["id"]: dict(r) for r in detail_rows}
            for cid in ids:
                row = by_id.get(cid)
                if not row:
                    continue
                owner_name = " ".join(p for p in [row.get("owner_first_name"), row.get("owner_last_name")] if p).strip() or None
                items.append({
                    "id": row["id"], "name": row.get("name"), "phone": row.get("phone"),
                    "email": row.get("email"), "city": row.get("city"), "state": row.get("state"),
                    "status": row.get("status"), "acquisition_source": row.get("acquisition_source"),
                    "acquisition_method": row.get("acquisition_method"),
                    "owner_operator_id": row.get("owner_operator_id"),
                    "owner_username": row.get("owner_username"), "owner_name": owner_name,
                    "original_campaign_list_id": row.get("original_campaign_list_id"),
                    "created_at": row.get("created_at"),
                    "first_outreach_completed_at": row.get("first_outreach_completed_at"),
                    "last_completed_outcome": row.get("last_completed_outcome"),
                    "no_contact_attempt_count": int(row.get("no_contact_attempt_count") or 0),
                    "inventory_state": row.get("inventory_state"),
                    "exclusion_reason": row.get("exclusion_reason"),
                })
        return {
            "items": items, "total": int(total), "page": page,
            "per_page": per_page,
            "pages": max(1, math.ceil(int(total) / per_page)) if total else 1,
        }

    async def resolve_review(
        self,
        *,
        current_user: dict,
        domain: str,
        entity_ids: list[str],
        action: str,
        target_operator_id: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> dict:
        self._require_allocation_enabled()
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        self._require_manager_or_admin(current_user)
        org = current_user.get("organization_id")
        actor_id = current_user.get("operator_id")
        role = current_user.get("role")
        cfg = ENTITY_CONFIG[domain]
        table = cfg["table"]
        now = _now()
        resolved = 0
        skipped: list[dict] = []
        scoped = await get_scoped_operator_ids(current_user, self.db)
        for entity_id in list(dict.fromkeys(entity_ids)):
            async with transaction(self.db) as conn:
                row = await conn.fetchrow(
                    f"SELECT id, organization_id, {cfg['owner_col']} AS owner_id, deleted_at FROM {table} WHERE id = $1",
                    entity_id,
                )
                if not row or row["deleted_at"] or (org and row["organization_id"] != org):
                    skipped.append({"entity_id": entity_id, "reason": "not_found"})
                    continue
                if row["owner_id"]:
                    skipped.append({"entity_id": entity_id, "reason": "already_assigned"})
                    continue
                is_review = await conn.fetchval(
                    f"SELECT {review_sql(domain, 'c')} FROM {table} c WHERE c.id = $1", entity_id
                )
                if not is_review:
                    skipped.append({"entity_id": entity_id, "reason": "not_in_review"})
                    continue
                if action == "assign":
                    if not target_operator_id:
                        skipped.append({"entity_id": entity_id, "reason": "target_required"})
                        continue
                    if scoped is not None and target_operator_id not in scoped:
                        skipped.append({"entity_id": entity_id, "reason": "outside_scope"})
                        continue
                    if target_operator_id != actor_id and role not in (ROLE_ADMIN, ROLE_MANAGER):
                        skipped.append({"entity_id": entity_id, "reason": "forbidden"})
                        continue
                    try:
                        await validate_owner_operator(conn, target_operator_id, org)
                        await apply_ownership_change(
                            conn,
                            entity_type=domain,
                            entity_id=entity_id,
                            organization_id=org,
                            current_owner_operator_id=None,
                            new_owner_operator_id=target_operator_id,
                            actor_operator_id=actor_id,
                            actor_role=role,
                            scoped_operator_ids=scoped,
                            trigger_source="needs_review_assignment",
                            reason=(reason or "Assigned after manager Needs Review").strip(),
                            operation_id=str(uuid.uuid4()),
                        )
                        await conn.execute(
                            """
                            INSERT INTO contact_work_state (
                                entity_type, entity_id, organization_id, needs_review,
                                review_reason, created_at, updated_at
                            ) VALUES ($1,$2,$3,0,$4,$5,$5)
                            ON CONFLICT (entity_type, entity_id)
                            DO UPDATE SET needs_review = 0, review_reason = $4, updated_at = $5
                            """,
                            domain, entity_id, row["organization_id"] or org,
                            (reason or "Assigned after manager Needs Review").strip(), now,
                        )
                        resolved += 1
                    except Exception as exc:
                        skipped.append({"entity_id": entity_id, "reason": getattr(exc, "detail", str(exc))})
                elif action == "not_inventory":
                    await conn.execute(
                        """
                        INSERT INTO contact_work_state (
                            entity_type, entity_id, organization_id, needs_review,
                            review_reason, parked_at, parked_note, created_at, updated_at
                        ) VALUES ($1,$2,$3,0,$4,$5,$4,$5,$5)
                        ON CONFLICT (entity_type, entity_id)
                        DO UPDATE SET needs_review = 0, review_reason = $4,
                            parked_at = COALESCE(contact_work_state.parked_at, $5),
                            parked_note = COALESCE(contact_work_state.parked_note, $4),
                            updated_at = $5
                        """,
                        domain, entity_id, row["organization_id"] or org,
                        (reason or "Reviewed: not shared inventory").strip(), now,
                    )
                    resolved += 1
                else:
                    skipped.append({"entity_id": entity_id, "reason": "unsupported_action"})
        return {"resolved_count": resolved, "skipped": skipped}
