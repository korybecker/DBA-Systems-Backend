"""
backend/deals/permissions.py

Explicit deal permissions built on existing authorization primitives:
role (admin/manager/employee), domain access flags (prospect/buyer), explicit
Phase 5D departmental capability flags, and team scope. Responsibility presets
are never used as permissions.

Scopes:
- admin: all organization deals, full permissions.
- manager: deals involving self or a direct report, subject to domain flags
  and explicit Phase 5D operational capabilities.
- employee: deals where the employee is actually involved (lead owner,
  opportunity owner, creator/updater, closing coordinator, recorded
  contributor, engagement creator/updater, selected buyer owner, disposition
  owner/collaborator, or transaction coordination owner).

Phase 5D capability checks apply to non-admins, including managers who
personally perform operational work. Manager role adds scoped oversight and
management authority, never unreviewed operational capability.

Financial visibility is split: acquisition contract price requires prospect or
buyer access (or an explicit Phase 5D responsibility/capability); disposition
financials (assignment price, fees, receipts, outstanding, gross profit)
require buyer access or an assigned Phase 5D responsibility with the relevant
capability. Unrelated employees cannot enumerate deal or buyer directories.
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Optional

from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    get_scoped_operator_ids,
    has_buyer_access,
    has_prospect_access,
)
from core.feature_flags import phase5d_enabled


class DealForbiddenError(Exception):
    pass


_PHASE5D_CAPABILITY_KEYS = (
    "can_manage_dispositions",
    "can_prepare_buyer_marketing",
    "can_approve_buyer_marketing",
    "can_dispatch_assignment_agreements",
    "can_execute_assignment",
    "can_coordinate_transactions",
    "can_close_transactions",
    "can_view_deal_financials",
    "can_manage_deal_financials",
    "can_manage_deal_corrections",
)


@dataclass
class DealPermission:
    can_read: bool = False
    can_write: bool = False
    can_manage_engagements: bool = False
    can_sign_assignment: bool = False
    can_close: bool = False
    can_manage_financials: bool = False
    can_view_acquisition_price: bool = False
    can_view_disposition_financials: bool = False
    can_view_buyer_details: bool = False
    can_correct: bool = False
    # Phase 5D departmental capabilities (all default denied).
    can_manage_dispositions: bool = False
    can_prepare_marketing: bool = False
    can_approve_marketing: bool = False
    can_dispatch_assignment: bool = False
    can_execute_assignment: bool = False
    can_coordinate_transactions: bool = False
    can_close_transactions: bool = False
    can_manage_responsibilities: bool = False
    can_manage_collaborators: bool = False
    is_disposition_owner: bool = False
    is_tc_owner: bool = False
    is_disposition_collaborator: bool = False
    is_admin: bool = False
    is_manager: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


async def resolve_deal_scope(db: Any, current_user: Optional[dict]) -> dict[str, Any]:
    """Resolve org/domain/team/Phase 5D capability context."""
    phase5d = phase5d_enabled()
    if current_user is None:
        return {
            "internal": True,
            "is_admin": True,
            "is_manager": False,
            "actor_id": None,
            "organization_id": None,
            "has_prospect": True,
            "has_buyer": True,
            "scope_ids": None,
            "phase5d": phase5d,
            **{key: True for key in _PHASE5D_CAPABILITY_KEYS},
        }
    org = current_user.get("organization_id")
    role = current_user.get("role")
    actor_id = current_user.get("operator_id")
    is_admin = role == ROLE_ADMIN
    is_manager = role == ROLE_MANAGER
    scope_ids: Optional[list[str]] = None
    if not is_admin:
        base = await get_scoped_operator_ids(current_user, db) or []
        if actor_id and actor_id not in base:
            base = [actor_id] + list(base)
        scope_ids = base
    return {
        "internal": False,
        "is_admin": is_admin,
        "is_manager": is_manager,
        "actor_id": actor_id,
        "organization_id": org,
        "has_prospect": has_prospect_access(current_user),
        "has_buyer": has_buyer_access(current_user),
        "scope_ids": scope_ids,
        "phase5d": phase5d,
        **{key: bool(current_user.get(key)) for key in _PHASE5D_CAPABILITY_KEYS},
    }


def deal_involvement(context: dict[str, Any]) -> set[str]:
    ids: set[str] = set()
    for key in (
        "lead_owner_id", "lead_opportunity_owner_id", "created_by_operator_id", "updated_by_operator_id",
        "closing_coordinator_operator_id", "assignment_buyer_owner_id",
        "recorded_by_operator_id", "disposition_owner_id", "tc_owner_id",
    ):
        val = context.get(key)
        if val:
            ids.add(str(val))
    for key in (
        "contributor_ids", "engagement_creator_ids", "assignment_performer_ids",
        "collaborator_ids", "task_responsible_ids",
    ):
        for val in context.get(key) or []:
            if val:
                ids.add(str(val))
    return ids


def _cap(scope: dict[str, Any], key: str) -> bool:
    return bool(scope.get(key))


def permissions_for_scope(scope: dict[str, Any], context: dict[str, Any]) -> DealPermission:
    if scope.get("internal") or scope.get("is_admin"):
        return DealPermission(
            can_read=True, can_write=True, can_manage_engagements=True,
            can_sign_assignment=True, can_close=True, can_manage_financials=True,
            can_view_acquisition_price=True, can_view_disposition_financials=True,
            can_view_buyer_details=True, can_correct=True,
            can_manage_dispositions=True, can_prepare_marketing=True,
            can_approve_marketing=True, can_dispatch_assignment=True,
            can_execute_assignment=True, can_coordinate_transactions=True,
            can_close_transactions=True, can_manage_responsibilities=True,
            can_manage_collaborators=True,
            is_admin=True, is_manager=bool(scope.get("is_manager")),
        )
    has_prospect = bool(scope.get("has_prospect"))
    has_buyer = bool(scope.get("has_buyer"))
    phase5d = bool(scope.get("phase5d"))
    actor_id = scope.get("actor_id")
    disposition_owner_id = context.get("disposition_owner_id")
    tc_owner_id = context.get("tc_owner_id")
    collaborator_ids = {str(x) for x in (context.get("collaborator_ids") or []) if x}
    is_disp_owner = bool(actor_id and disposition_owner_id and actor_id == disposition_owner_id)
    is_tc_owner = bool(actor_id and tc_owner_id and actor_id == tc_owner_id)
    is_disp_collab = bool(actor_id and actor_id in collaborator_ids)
    disposition_ctx = is_disp_owner or is_disp_collab

    if not phase5d:
        # Preserve Phase 4/5C permission behavior exactly when the flag is off.
        domain_ok = has_prospect or has_buyer
        if not domain_ok:
            return DealPermission()
        involved = deal_involvement(context)
        if scope.get("is_manager"):
            team = set(scope.get("scope_ids") or [])
            in_scope = bool(involved & team)
            return DealPermission(
                can_read=in_scope,
                can_write=in_scope,
                can_manage_engagements=in_scope and has_buyer,
                can_sign_assignment=in_scope and has_buyer,
                can_close=in_scope and has_buyer,
                can_manage_financials=in_scope and has_buyer,
                can_view_acquisition_price=in_scope and (has_prospect or has_buyer),
                can_view_disposition_financials=in_scope and has_buyer,
                can_view_buyer_details=in_scope and has_buyer,
                can_correct=in_scope,
                is_admin=False,
                is_manager=True,
            )
        self_in_scope = bool(actor_id and actor_id in involved)
        return DealPermission(
            can_read=self_in_scope,
            can_write=self_in_scope,
            can_manage_engagements=self_in_scope and has_buyer,
            can_sign_assignment=self_in_scope and has_buyer,
            can_close=self_in_scope and has_buyer,
            can_manage_financials=self_in_scope and has_buyer,
            can_view_acquisition_price=self_in_scope and (has_prospect or has_buyer),
            can_view_disposition_financials=self_in_scope and has_buyer,
            can_view_buyer_details=self_in_scope and has_buyer,
            can_correct=False,
            is_admin=False,
            is_manager=False,
        )

    # Phase 5D: deal-scoped access is distinct from directory/domain access.
    capabilities = {key: _cap(scope, key) for key in _PHASE5D_CAPABILITY_KEYS}
    any_capability = any(capabilities.values())
    domain_ok = has_prospect or has_buyer or any_capability
    if not domain_ok:
        return DealPermission()
    involved = deal_involvement(context)
    involved_with_actor = actor_id and actor_id in involved
    is_manager = bool(scope.get("is_manager"))
    if is_manager:
        team = set(scope.get("scope_ids") or [])
        in_scope = bool(involved & team)
        # A manager personally assigned responsibility remains in scope even if
        # not in their direct-report list (they are in scope_ids anyway).
        if involved_with_actor and actor_id in team:
            in_scope = True
    else:
        in_scope = bool(involved_with_actor)
    if not in_scope:
        return DealPermission(is_disposition_owner=is_disp_owner,
                              is_tc_owner=is_tc_owner,
                              is_disposition_collaborator=is_disp_collab)
    can_manage_disp = capabilities["can_manage_dispositions"]
    can_coord = capabilities["can_coordinate_transactions"]
    can_manage_fin = capabilities["can_manage_deal_financials"]
    can_view_fin = capabilities["can_view_deal_financials"]
    manager_scope = is_manager and in_scope
    can_operate_dispositions = disposition_ctx or manager_scope
    can_operate_tc = is_tc_owner or manager_scope
    return DealPermission(
        can_read=True,
        can_write=True,
        can_manage_engagements=can_manage_disp and can_operate_dispositions,
        can_sign_assignment=capabilities["can_execute_assignment"] and can_operate_dispositions,
        can_close=capabilities["can_close_transactions"] and in_scope,
        can_manage_financials=can_manage_fin,
        can_view_acquisition_price=(
            can_view_fin or has_prospect or has_buyer or disposition_ctx or is_tc_owner
        ),
        can_view_disposition_financials=(
            can_view_fin
            or can_manage_fin
            or (is_tc_owner and can_coord)
            or (disposition_ctx and can_manage_disp)
        ),
        can_view_buyer_details=(
            has_buyer
            or (disposition_ctx and can_manage_disp)
            or (is_tc_owner and can_coord)
            or (manager_scope and can_manage_disp)
        ),
        can_correct=(
            (is_manager and in_scope and capabilities["can_manage_deal_corrections"])
        ),
        can_manage_dispositions=can_manage_disp,
        can_prepare_marketing=(
            capabilities["can_prepare_buyer_marketing"] and disposition_ctx
        ),
        can_approve_marketing=capabilities["can_approve_buyer_marketing"],
        can_dispatch_assignment=(
            capabilities["can_dispatch_assignment_agreements"]
            and can_operate_dispositions
        ),
        can_execute_assignment=(
            capabilities["can_execute_assignment"] and can_operate_dispositions
        ),
        can_coordinate_transactions=can_coord,
        can_close_transactions=capabilities["can_close_transactions"],
        can_manage_responsibilities=(
            (is_disp_owner and can_manage_disp)
            or (is_tc_owner and can_coord)
            or (manager_scope and (can_manage_disp or can_coord or capabilities["can_close_transactions"]))
        ),
        can_manage_collaborators=(
            (is_disp_owner and can_manage_disp)
            or (manager_scope and can_manage_disp)
        ),
        is_disposition_owner=is_disp_owner,
        is_tc_owner=is_tc_owner,
        is_disposition_collaborator=is_disp_collab,
        is_admin=False,
        is_manager=is_manager,
    )


def redact_deal_public(deal: dict[str, Any], perms: DealPermission) -> dict[str, Any]:
    """Apply field-level financial/buyer redaction to a public deal dict."""
    out = dict(deal)
    out["permissions"] = perms.as_dict()
    out["permissions"]["phase5d"] = phase5d_enabled()
    if not perms.can_view_disposition_financials:
        for key in (
            "buyer_assignment_price_cents", "buyer_assignment_price",
            "expected_assignment_fee_cents", "expected_assignment_fee",
            "actual_assignment_fee_cents", "actual_assignment_fee",
            "actual_assignment_costs_cents", "actual_assignment_costs",
            "funds_received_cents", "funds_received", "funds_received_at",
            "outstanding_receivables_cents", "outstanding_receivables",
            "deal_gross_profit_cents", "deal_gross_profit",
        ):
            if key in out:
                out[key] = None
        out["disposition_financials_restricted"] = True
    else:
        out["disposition_financials_restricted"] = False
    if not perms.can_view_acquisition_price:
        out["acquisition_purchase_price_cents"] = None
        out["acquisition_purchase_price"] = None
        out["acquisition_price_restricted"] = True
    else:
        out["acquisition_price_restricted"] = False
    if not perms.can_view_buyer_details:
        out["assignment_buyer_id"] = None
        out["assignment_buyer_name"] = None
        out["buyer_details_restricted"] = True
    else:
        out["buyer_details_restricted"] = False
    return out
