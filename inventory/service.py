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
              {archived_clause}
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
        if not history:
            where.append("c.deleted_at IS NULL")
            if organization_id:
                where.append(f"c.organization_id = ${idx}")
                params.append(organization_id)
                idx += 1
        if view == "available":
            where.append(available_sql(domain, "c"))
        elif view == "assigned":
            owner = f"c.{ENTITY_CONFIG[domain]['owner_col']}"
            where.append(f"{owner} IS NOT NULL")
        elif view == "worked":
            where.append(evidence_sql(domain, "c"))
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
                  {org_clause}
                  AND ($2::TEXT IS NULL OR wa.organization_id = $2 OR wa.organization_id IS NULL)
                  AND NOT {evidence_sql(entity, 'c')}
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
        return clauses, idx

    async def allocate(
        self,
        *,
        current_user: dict,
        domain: str,
        campaign_id: str,
        count: int = 1,
        entity_id: Optional[str] = None,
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
        if entity_id:
            count = 1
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
            cap_value, continuous_enabled, _ = await self._organization_cap(self.db, org)
            if not (continuous_enabled and continuous_allocation_flag_enabled()):
                raise InventoryValidationError("Continuous allocation is not enabled for this organization.")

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
            if entity_id:
                where.append(f"c.id = ${idx}")
                params.append(entity_id)
                idx += 1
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
                SET {owner_col} = ${lock_param}, updated_at = ${lock_param + 1}
                FROM candidates cand
                WHERE c.id = cand.id
                  AND c.{owner_col} IS NULL
                  AND c.deleted_at IS NULL
                RETURNING c.id, c.organization_id, c.original_campaign_list_id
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
                           ({ready_core_sql(domain, 'c')} AND NOT {evidence_sql(domain, 'c')}) AS eligible_return
                    FROM {table} c
                    LEFT JOIN work_allocations wa
                      ON wa.entity_type = $2 AND wa.entity_id = c.id AND wa.state = 'active'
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
        domain = normalize_domain(domain)
        self._require_domain_access(current_user, domain)
        org = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            campaign = await self._get_campaign_row(conn, campaign_id, org, domain)
            if campaign.get("archived_at"):
                counts = await self._campaign_counts_by_id(conn, domain, org, [campaign_id], {campaign_id: campaign})
                return _campaign_dict(campaign, domain, counts.get(campaign_id))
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
        params: list[Any] = [domain]
        org_clause = ""
        if organization_id:
            params.append(organization_id)
            org_clause = "AND c.organization_id = $2"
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
                if not row or row["deleted_at"] or (org and row["organization_id"] not in (org, None)):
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
