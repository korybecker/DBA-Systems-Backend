"""
backend/deals/permissions.py

Explicit deal permissions built on existing authorization primitives:
role (admin/manager/employee), domain access flags (prospect/buyer), and team
scope (manager = self + direct reports). Responsibility presets are never used
as permissions.

Scopes:
- admin: all organization deals, full permissions.
- manager: deals involving self or a direct report, subject to domain flags.
- employee: deals where the employee is actually involved (lead owner,
  creator/updater, closing coordinator, recorded contributor, engagement
  creator/updater, or owner of the selected buyer), subject to domain flags.

Financial visibility is split: acquisition contract price requires prospect
or buyer access; disposition financials (assignment price, fees, receipts,
outstanding, gross profit) require buyer access. Unrelated employees cannot
enumerate deal directories or buyer contact directories.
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


class DealForbiddenError(Exception):
    pass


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
    is_admin: bool = False
    is_manager: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


async def resolve_deal_scope(db: Any, current_user: Optional[dict]) -> dict[str, Any]:
    """Resolve org/domain/team context using existing auth primitives."""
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
    }


def deal_involvement(context: dict[str, Any]) -> set[str]:
    ids: set[str] = set()
    for key in (
        "lead_owner_id", "lead_opportunity_owner_id", "created_by_operator_id", "updated_by_operator_id",
        "closing_coordinator_operator_id", "assignment_buyer_owner_id",
        "recorded_by_operator_id",
    ):
        val = context.get(key)
        if val:
            ids.add(str(val))
    for key in ("contributor_ids", "engagement_creator_ids", "assignment_performer_ids"):
        for val in context.get(key) or []:
            if val:
                ids.add(str(val))
    return ids


def permissions_for_scope(scope: dict[str, Any], context: dict[str, Any]) -> DealPermission:
    if scope.get("internal") or scope.get("is_admin"):
        return DealPermission(
            can_read=True, can_write=True, can_manage_engagements=True,
            can_sign_assignment=True, can_close=True, can_manage_financials=True,
            can_view_acquisition_price=True, can_view_disposition_financials=True,
            can_view_buyer_details=True, can_correct=True,
            is_admin=True, is_manager=bool(scope.get("is_manager")),
        )
    has_prospect = bool(scope.get("has_prospect"))
    has_buyer = bool(scope.get("has_buyer"))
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
    actor_id = scope.get("actor_id")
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


def redact_deal_public(deal: dict[str, Any], perms: DealPermission) -> dict[str, Any]:
    """Apply field-level financial/buyer redaction to a public deal dict."""
    out = dict(deal)
    out["permissions"] = perms.as_dict()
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
