"""Phase 5E workspace and module authorization resolver.

Visibility is derived only from effective domain access, role scope, explicit
capabilities, and dependent feature availability. Responsibility presets and
affiliations never grant access; primary department only affects ordering.
"""

from __future__ import annotations

from typing import Any, Optional

from core.deps import (
    ROLE_ADMIN,
    ROLE_MANAGER,
    has_agent_access,
    has_buyer_access,
    has_prospect_access,
)
from workspaces.catalog import (
    MODULE_ACQ_CONTRACTS,
    MODULE_ACQ_DIRECT_TO_AGENT,
    MODULE_ACQ_DIRECT_TO_SELLER,
    MODULE_ACQ_HANDOFFS,
    MODULE_ACQ_OFFERS,
    MODULE_ACQ_RELEASE,
    MODULE_DISPO_ASSIGNMENT_AGREEMENTS,
    MODULE_DISPO_BUYER_RELATIONSHIPS,
    MODULE_DISPO_DEAL_FINANCIALS,
    MODULE_DISPO_DEALS,
    MODULE_DISPO_HANDOFFS,
    MODULE_DISPO_MARKETING,
    MODULE_PERSONAL_AGENT_WORK,
    MODULE_PERSONAL_BUYER_WORK,
    MODULE_PERSONAL_CALENDAR,
    MODULE_PERSONAL_COMMITMENTS,
    MODULE_PERSONAL_DEAL_HANDOFFS,
    MODULE_PERSONAL_SELLER_WORK,
    MODULE_TC_CLOSING_READINESS,
    MODULE_TC_DEALS,
    MODULE_TC_HANDOFFS,
    MODULE_TC_TASKS,
    MODULE_TEAM_ACQUISITION_HANDOFFS,
    MODULE_TEAM_ATTENTION,
    MODULE_TEAM_CALENDAR,
    MODULE_TEAM_DEAL_CORRECTIONS,
    MODULE_TEAM_DEAL_HANDOFFS,
    MODULE_TEAM_WORKLOAD,
    MODULES,
    MODULES_BY_KEY,
    PRIMARY_DEPARTMENT_WORKSPACE,
    ResolverFlags,
    WORKSPACE_TEAM_OVERSIGHT,
    WORKSPACES,
    WORKSPACES_BY_KEY,
)

DEFAULT_ROUTE = "/dashboard"

_DISPOSITION_OPERATIONAL_CAPABILITY_KEYS = (
    "can_manage_dispositions",
    "can_prepare_buyer_marketing",
    "can_approve_buyer_marketing",
    "can_dispatch_assignment_agreements",
    "can_execute_assignment",
)


def _empty_context(*, enabled: bool) -> dict[str, Any]:
    return {
        "enabled": enabled,
        "default_route": DEFAULT_ROUTE,
        "primary_workspace_key": None,
        "workspaces": [],
        "personal_modules": [],
    }


def _training_blocked(current_user: dict[str, Any]) -> bool:
    return bool(
        current_user.get("is_training_context")
        or (
            current_user.get("training_restricted")
            and current_user.get("role") != ROLE_ADMIN
        )
    )


def _available_module_keys(
    current_user: dict[str, Any],
    flags: ResolverFlags,
    *,
    has_task_responsibility: bool = False,
) -> set[str]:
    role = str(current_user.get("role") or "")
    is_admin = role == ROLE_ADMIN
    is_manager = role == ROLE_MANAGER
    is_leader = is_admin or is_manager

    has_agent = has_agent_access(current_user)
    has_buyer = has_buyer_access(current_user)
    has_prospect = has_prospect_access(current_user)
    has_any_domain = has_agent or has_buyer or has_prospect
    has_acquisition_domain = has_agent or has_prospect

    can_send_draft_offers = bool(current_user.get("can_send_draft_offers"))
    can_send_official_offers = bool(current_user.get("can_send_official_offers"))
    can_offer = is_admin or is_manager or can_send_draft_offers or can_send_official_offers
    can_contract = is_admin or is_manager or can_send_official_offers

    can_manage_dispositions = bool(current_user.get("can_manage_dispositions"))
    can_prepare_marketing = bool(current_user.get("can_prepare_buyer_marketing"))
    can_approve_marketing = bool(current_user.get("can_approve_buyer_marketing"))
    can_dispatch_assignment = bool(
        current_user.get("can_dispatch_assignment_agreements")
    )
    can_execute_assignment = bool(current_user.get("can_execute_assignment"))
    can_coordinate = bool(current_user.get("can_coordinate_transactions"))
    can_close = bool(current_user.get("can_close_transactions"))
    can_view_deal_financials = bool(current_user.get("can_view_deal_financials"))
    can_manage_deal_financials = bool(current_user.get("can_manage_deal_financials"))
    can_manage_deal_corrections = bool(
        current_user.get("can_manage_deal_corrections")
    )

    disposition_operational_capability = any(
        bool(current_user.get(key))
        for key in _DISPOSITION_OPERATIONAL_CAPABILITY_KEYS
    )

    deal_workflow = flags.deal_workflow

    available = {
        MODULE_PERSONAL_CALENDAR: True,
        # Capability-only and task-only deal participants retain their
        # authorized departmental deal/transaction task commitments without
        # receiving contact-domain (prospect/agent/buyer) directory access.
        MODULE_PERSONAL_COMMITMENTS: has_any_domain
        or (
            deal_workflow
            and (
                is_admin
                or can_manage_dispositions
                or can_coordinate
                or has_task_responsibility
            )
        ),
        MODULE_PERSONAL_AGENT_WORK: flags.work_queues and has_agent,
        MODULE_PERSONAL_SELLER_WORK: flags.work_queues and has_prospect,
        MODULE_PERSONAL_BUYER_WORK: flags.work_queues and has_buyer,
        MODULE_ACQ_DIRECT_TO_AGENT: has_agent,
        MODULE_ACQ_DIRECT_TO_SELLER: has_prospect,
        MODULE_ACQ_HANDOFFS: has_prospect,
        MODULE_ACQ_OFFERS: has_acquisition_domain and can_offer,
        MODULE_ACQ_CONTRACTS: has_acquisition_domain and can_contract,
        MODULE_ACQ_RELEASE: deal_workflow and (has_prospect or has_agent),
        MODULE_DISPO_BUYER_RELATIONSHIPS: has_buyer,
        MODULE_DISPO_DEALS: flags.phase4
        and (
            has_buyer
            or (flags.phase5d and disposition_operational_capability)
        ),
        MODULE_DISPO_DEAL_FINANCIALS: flags.phase4
        and flags.phase5d
        and (
            is_admin
            or (
                not has_buyer
                and (
                    can_view_deal_financials
                    or can_manage_deal_financials
                )
            )
        ),
        MODULE_DISPO_HANDOFFS: deal_workflow
        and (is_admin or can_manage_dispositions),
        MODULE_DISPO_MARKETING: deal_workflow
        and (is_admin or can_prepare_marketing or can_approve_marketing),
        MODULE_DISPO_ASSIGNMENT_AGREEMENTS: deal_workflow
        and (is_admin or can_dispatch_assignment or can_execute_assignment),
        MODULE_TC_HANDOFFS: deal_workflow and (is_admin or can_coordinate),
        MODULE_TC_TASKS: deal_workflow
        and (is_admin or can_coordinate or has_task_responsibility),
        MODULE_TC_DEALS: deal_workflow
        and (is_admin or can_coordinate or can_close),
        MODULE_TC_CLOSING_READINESS: deal_workflow
        and (is_admin or can_coordinate or can_close),
        MODULE_TEAM_WORKLOAD: is_leader
        and flags.inventory_allocation
        and has_any_domain,
        MODULE_TEAM_CALENDAR: is_leader,
        MODULE_TEAM_ATTENTION: is_leader and flags.phase4,
        MODULE_TEAM_DEAL_HANDOFFS: is_leader and deal_workflow,
        MODULE_TEAM_DEAL_CORRECTIONS: is_leader
        and deal_workflow
        and (
            is_admin
            or (is_manager and can_manage_deal_corrections)
        ),
        MODULE_TEAM_ACQUISITION_HANDOFFS: is_leader and has_prospect,
        MODULE_PERSONAL_DEAL_HANDOFFS: deal_workflow
        and (is_admin or can_manage_dispositions or can_coordinate),
    }
    return {key for key, allowed in available.items() if allowed}


def _module_href(module_key: str, current_user: dict[str, Any]) -> str:
    if module_key in (MODULE_ACQ_OFFERS, MODULE_ACQ_CONTRACTS):
        if has_prospect_access(current_user):
            return "/leads"
        if has_agent_access(current_user):
            return "/agents"
    return MODULES_BY_KEY[module_key].href


def _module_payload(module_key: str, current_user: dict[str, Any]) -> dict[str, Any]:
    module = MODULES_BY_KEY[module_key]
    return {
        "key": module.key,
        "label": module.label,
        "description": module.description,
        "href": _module_href(module.key, current_user),
        "workspace": module.workspace,
    }


def _workspace_scope(workspace_key: str, current_user: dict[str, Any]) -> str:
    if workspace_key != WORKSPACE_TEAM_OVERSIGHT:
        return "personal"
    return "company" if current_user.get("role") == ROLE_ADMIN else "team"


def resolve_workspace_context(
    current_user: Optional[dict[str, Any]],
    *,
    primary_department: Optional[str],
    flags: ResolverFlags,
    has_task_responsibility: bool = False,
) -> dict[str, Any]:
    if not current_user or _training_blocked(current_user):
        return _empty_context(enabled=False)

    available_keys = _available_module_keys(
        current_user,
        flags,
        has_task_responsibility=has_task_responsibility,
    )
    workspace_modules: dict[str, list[dict[str, Any]]] = {
        workspace.key: [] for workspace in WORKSPACES
    }
    personal_modules: list[tuple[int, int, dict[str, Any]]] = []

    for order, module in enumerate(MODULES):
        if module.key not in available_keys:
            continue
        payload = _module_payload(module.key, current_user)
        if module.workspace:
            workspace_modules[module.workspace].append(payload)
        if module.personal:
            personal_modules.append((module.personal_order, order, payload))

    primary_workspace = PRIMARY_DEPARTMENT_WORKSPACE.get(primary_department or "")
    available_workspace_keys = {
        key for key, modules in workspace_modules.items() if modules
    }
    if primary_workspace not in available_workspace_keys:
        primary_workspace = None

    workspaces: list[dict[str, Any]] = []
    ordered_definitions = sorted(
        (WORKSPACES_BY_KEY[key] for key in available_workspace_keys),
        key=lambda item: (item.key != primary_workspace, item.order),
    )
    for definition in ordered_definitions:
        modules = sorted(
            workspace_modules[definition.key],
            key=lambda payload: MODULES_BY_KEY[payload["key"]].order,
        )
        workspaces.append(
            {
                "key": definition.key,
                "label": definition.label,
                "description": definition.description,
                "href": definition.href,
                "scope": _workspace_scope(definition.key, current_user),
                "modules": modules,
            }
        )

    personal_modules.sort(key=lambda item: (item[0], item[1]))

    return {
        "enabled": True,
        "default_route": DEFAULT_ROUTE,
        "primary_workspace_key": primary_workspace,
        "workspaces": workspaces,
        "personal_modules": [item[2] for item in personal_modules],
    }
