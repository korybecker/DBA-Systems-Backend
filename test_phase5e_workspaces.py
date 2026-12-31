"""Phase 5E workspace resolver permission-matrix unit tests."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
from fastapi import FastAPI

from core.deps import get_current_user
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
    ResolverFlags,
)
from workspaces.resolver import resolve_workspace_context
from workspaces.router import router as workspaces_router

_CAPABILITY_KEYS = (
    "can_send_draft_offers",
    "can_send_official_offers",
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


def _user(
    role: str = "employee",
    *,
    prospect: bool = False,
    agent: bool = False,
    buyer: bool = False,
    training_restricted: bool = False,
    is_training_context: bool = False,
    **capabilities: bool,
) -> dict[str, Any]:
    user: dict[str, Any] = {
        "role": role,
        "operator_id": "op-test",
        "organization_id": "org-test",
        "prospect_dialer_access": prospect,
        "agent_dialer_access": agent,
        "buyer_dialer_access": buyer,
        "training_restricted": training_restricted,
        "is_training_context": is_training_context,
    }
    for key in _CAPABILITY_KEYS:
        user[key] = bool(capabilities.get(key, False))
    return user


def _flags(**overrides: bool) -> ResolverFlags:
    values = {
        "work_queues": True,
        "inventory_allocation": True,
        "phase4": True,
        "phase5d": True,
    }
    values.update(overrides)
    return ResolverFlags(**values)


def _workspace_modules(context: dict[str, Any]) -> dict[str, list[str]]:
    return {
        workspace["key"]: [module["key"] for module in workspace["modules"]]
        for workspace in context["workspaces"]
    }


def _personal_modules(context: dict[str, Any]) -> list[str]:
    return [module["key"] for module in context["personal_modules"]]


def _module_href(context: dict[str, Any], workspace_key: str, module_key: str) -> str:
    for workspace in context["workspaces"]:
        if workspace["key"] == workspace_key:
            for module in workspace["modules"]:
                if module["key"] == module_key:
                    return module["href"]
    raise AssertionError(f"{module_key} not found in {workspace_key}")


def test_no_access_and_training_never_gain_workspaces_from_affiliations():
    context = resolve_workspace_context(
        _user(),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert context["enabled"] is True
    assert context["primary_workspace_key"] is None
    assert context["workspaces"] == []
    assert _personal_modules(context) == ["personal.calendar"]

    disabled = resolve_workspace_context(
        None,
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert disabled["enabled"] is False
    assert disabled["workspaces"] == []
    assert disabled["personal_modules"] == []

    blocked = resolve_workspace_context(
        _user(prospect=True, training_restricted=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert blocked["enabled"] is False
    assert blocked["workspaces"] == []
    assert blocked["personal_modules"] == []

    training_context = resolve_workspace_context(
        _user(agent=True, is_training_context=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert training_context["enabled"] is False


def test_direct_to_agent_workspace_without_prospect_directory_access():
    draft_only = _user(agent=True, can_send_draft_offers=True)
    context = resolve_workspace_context(
        draft_only,
        primary_department="acquisitions",
        flags=_flags(),
    )
    workspaces = _workspace_modules(context)
    assert list(workspaces) == ["acquisitions"]
    assert workspaces["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_AGENT,
        MODULE_ACQ_OFFERS,
        MODULE_ACQ_RELEASE,
    ]
    assert _module_href(context, "acquisitions", MODULE_ACQ_OFFERS) == "/agents"
    assert context["primary_workspace_key"] == "acquisitions"
    assert _personal_modules(context) == [
        "personal.calendar",
        "personal.commitments",
        "personal.agent_work",
    ]

    official = _user(
        agent=True,
        can_send_draft_offers=True,
        can_send_official_offers=True,
    )
    official_context = resolve_workspace_context(
        official,
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(official_context)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_AGENT,
        MODULE_ACQ_OFFERS,
        MODULE_ACQ_CONTRACTS,
        MODULE_ACQ_RELEASE,
    ]
    assert _module_href(official_context, "acquisitions", MODULE_ACQ_CONTRACTS) == "/agents"

    outreach_only = resolve_workspace_context(
        _user(agent=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(outreach_only)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_AGENT,
        MODULE_ACQ_RELEASE,
    ]


def test_direct_to_seller_offer_and_contract_capabilities_are_independent():
    full = resolve_workspace_context(
        _user(
            prospect=True,
            can_send_draft_offers=True,
            can_send_official_offers=True,
        ),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(full)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_SELLER,
        MODULE_ACQ_HANDOFFS,
        MODULE_ACQ_OFFERS,
        MODULE_ACQ_CONTRACTS,
        MODULE_ACQ_RELEASE,
    ]
    assert _module_href(full, "acquisitions", MODULE_ACQ_OFFERS) == "/leads"
    assert _personal_modules(full) == [
        "personal.calendar",
        "personal.commitments",
        "personal.seller_work",
        MODULE_ACQ_HANDOFFS,
    ]

    draft_only = resolve_workspace_context(
        _user(prospect=True, can_send_draft_offers=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(draft_only)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_SELLER,
        MODULE_ACQ_HANDOFFS,
        MODULE_ACQ_OFFERS,
        MODULE_ACQ_RELEASE,
    ]

    no_offer_capability = resolve_workspace_context(
        _user(prospect=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(no_offer_capability)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_SELLER,
        MODULE_ACQ_HANDOFFS,
        MODULE_ACQ_RELEASE,
    ]


def test_capability_only_dispositions_and_coordination_workspaces():
    disposition_context = resolve_workspace_context(
        _user(
            can_manage_dispositions=True,
            can_prepare_buyer_marketing=True,
            can_dispatch_assignment_agreements=True,
        ),
        primary_department="dispositions",
        flags=_flags(),
    )
    assert _workspace_modules(disposition_context) == {
        "dispositions": [
            MODULE_DISPO_DEALS,
            MODULE_DISPO_HANDOFFS,
            MODULE_DISPO_MARKETING,
            MODULE_DISPO_ASSIGNMENT_AGREEMENTS,
        ]
    }
    assert "personal.deal_handoffs" in _personal_modules(disposition_context)
    assert "personal.commitments" not in _personal_modules(disposition_context)
    assert disposition_context["primary_workspace_key"] == "dispositions"

    coordination_context = resolve_workspace_context(
        _user(
            can_coordinate_transactions=True,
            can_close_transactions=True,
        ),
        primary_department="transaction_coordination",
        flags=_flags(),
    )
    assert _workspace_modules(coordination_context) == {
        "transaction_coordination": [
            MODULE_TC_HANDOFFS,
            MODULE_TC_TASKS,
            MODULE_TC_DEALS,
            MODULE_TC_CLOSING_READINESS,
        ]
    }
    assert _personal_modules(coordination_context) == [
        "personal.calendar",
        "personal.deal_handoffs",
        MODULE_TC_TASKS,
    ]
    assert "personal.commitments" not in _personal_modules(coordination_context)

    close_only = resolve_workspace_context(
        _user(can_close_transactions=True),
        primary_department="transaction_coordination",
        flags=_flags(),
    )
    assert _workspace_modules(close_only)["transaction_coordination"] == [
        MODULE_TC_DEALS,
        MODULE_TC_CLOSING_READINESS,
    ]
    assert _personal_modules(close_only) == ["personal.calendar"]


def test_multi_responsibility_primary_ordering_and_no_duplicate_modules():
    context = resolve_workspace_context(
        _user(
            agent=True,
            prospect=True,
            buyer=True,
            can_manage_dispositions=True,
            can_coordinate_transactions=True,
            can_send_official_offers=True,
        ),
        primary_department="dispositions",
        flags=_flags(),
    )
    assert list(_workspace_modules(context)) == [
        "dispositions",
        "acquisitions",
        "transaction_coordination",
    ]
    assert context["primary_workspace_key"] == "dispositions"
    assert _workspace_modules(context)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_AGENT,
        MODULE_ACQ_DIRECT_TO_SELLER,
        MODULE_ACQ_HANDOFFS,
        MODULE_ACQ_OFFERS,
        MODULE_ACQ_CONTRACTS,
        MODULE_ACQ_RELEASE,
    ]
    assert _workspace_modules(context)["dispositions"] == [
        MODULE_DISPO_BUYER_RELATIONSHIPS,
        MODULE_DISPO_DEALS,
        MODULE_DISPO_HANDOFFS,
    ]
    assert _workspace_modules(context)["transaction_coordination"] == [
        MODULE_TC_HANDOFFS,
        MODULE_TC_TASKS,
        MODULE_TC_DEALS,
        MODULE_TC_CLOSING_READINESS,
    ]
    personal = _personal_modules(context)
    assert personal == [
        "personal.calendar",
        "personal.commitments",
        "personal.agent_work",
        "personal.seller_work",
        "personal.buyer_work",
        MODULE_ACQ_HANDOFFS,
        "personal.deal_handoffs",
        MODULE_TC_TASKS,
    ]
    assert len(personal) == len(set(personal))


def test_manager_and_admin_oversight_are_scope_separated():
    manager_context = resolve_workspace_context(
        _user(
            "manager",
            prospect=True,
            can_manage_dispositions=True,
        ),
        primary_department="acquisitions",
        flags=_flags(),
    )
    workspaces = _workspace_modules(manager_context)
    assert list(workspaces) == ["acquisitions", "dispositions", "team_oversight"]
    assert workspaces["team_oversight"] == [
        MODULE_TEAM_WORKLOAD,
        MODULE_TEAM_CALENDAR,
        MODULE_TEAM_ATTENTION,
        MODULE_TEAM_DEAL_HANDOFFS,
        MODULE_TEAM_ACQUISITION_HANDOFFS,
    ]
    scopes = {w["key"]: w["scope"] for w in manager_context["workspaces"]}
    assert scopes == {
        "acquisitions": "personal",
        "dispositions": "personal",
        "team_oversight": "team",
    }
    assert manager_context["primary_workspace_key"] == "acquisitions"
    assert "personal.deal_handoffs" in _personal_modules(manager_context)

    role_only_manager = resolve_workspace_context(
        _user("manager"),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(role_only_manager) == {
        "team_oversight": [
            MODULE_TEAM_CALENDAR,
            MODULE_TEAM_ATTENTION,
            MODULE_TEAM_DEAL_HANDOFFS,
        ]
    }
    assert role_only_manager["primary_workspace_key"] is None

    admin_context = resolve_workspace_context(
        _user("admin"),
        primary_department="administration",
        flags=_flags(),
    )
    admin_workspaces = _workspace_modules(admin_context)
    assert list(admin_workspaces) == [
        "acquisitions",
        "dispositions",
        "transaction_coordination",
        "team_oversight",
    ]
    assert len(admin_workspaces["acquisitions"]) == 6
    assert len(admin_workspaces["dispositions"]) == 6
    assert len(admin_workspaces["transaction_coordination"]) == 4
    assert admin_workspaces["team_oversight"] == [
        MODULE_TEAM_WORKLOAD,
        MODULE_TEAM_CALENDAR,
        MODULE_TEAM_ATTENTION,
        MODULE_TEAM_DEAL_HANDOFFS,
        MODULE_TEAM_DEAL_CORRECTIONS,
        MODULE_TEAM_ACQUISITION_HANDOFFS,
    ]
    assert {w["key"]: w["scope"] for w in admin_context["workspaces"]}[
        "team_oversight"
    ] == "company"
    assert admin_context["primary_workspace_key"] is None
    personal = _personal_modules(admin_context)
    assert len(personal) == 8
    available = {
        module_key
        for module_keys in admin_workspaces.values()
        for module_key in module_keys
    } | set(personal)
    assert available == {module.key for module in MODULES}


def test_dependent_feature_flags_remove_unusable_modules():
    agent_only = _user(agent=True)
    no_queues = resolve_workspace_context(
        agent_only,
        primary_department="acquisitions",
        flags=_flags(work_queues=False),
    )
    assert _personal_modules(no_queues) == [
        "personal.calendar",
        "personal.commitments",
    ]
    assert _workspace_modules(no_queues)["acquisitions"] == [
        MODULE_ACQ_DIRECT_TO_AGENT,
        MODULE_ACQ_RELEASE,
    ]

    buyer = _user(buyer=True)
    phase5d_off = resolve_workspace_context(
        buyer,
        primary_department="dispositions",
        flags=_flags(phase5d=False),
    )
    assert _workspace_modules(phase5d_off)["dispositions"] == [
        MODULE_DISPO_BUYER_RELATIONSHIPS,
        MODULE_DISPO_DEALS,
    ]
    phase4_off = resolve_workspace_context(
        buyer,
        primary_department="dispositions",
        flags=_flags(phase4=False),
    )
    assert _workspace_modules(phase4_off)["dispositions"] == [
        MODULE_DISPO_BUYER_RELATIONSHIPS
    ]

    coordinator = _user(
        can_coordinate_transactions=True,
        can_close_transactions=True,
    )
    for dependent in (
        _flags(phase4=False),
        _flags(phase5d=False),
    ):
        context = resolve_workspace_context(
            coordinator,
            primary_department="transaction_coordination",
            flags=dependent,
        )
        assert context["workspaces"] == []
        assert _personal_modules(context) == ["personal.calendar"]

    manager = _user("manager", prospect=True)
    no_allocation = resolve_workspace_context(
        manager,
        primary_department="acquisitions",
        flags=_flags(inventory_allocation=False),
    )
    assert MODULE_TEAM_WORKLOAD not in _workspace_modules(no_allocation)[
        "team_oversight"
    ]


def test_financial_correction_and_task_only_participants_get_minimal_contract():
    financial_only = resolve_workspace_context(
        _user(can_view_deal_financials=True),
        primary_department="dispositions",
        flags=_flags(),
    )
    assert _workspace_modules(financial_only) == {
        "dispositions": [MODULE_DISPO_DEAL_FINANCIALS]
    }
    assert _module_href(
        financial_only, "dispositions", MODULE_DISPO_DEAL_FINANCIALS
    ) == "/deals?scope=mine"
    assert _personal_modules(financial_only) == ["personal.calendar"]

    financial_disabled = resolve_workspace_context(
        _user(can_view_deal_financials=True),
        primary_department="dispositions",
        flags=_flags(phase5d=False),
    )
    assert financial_disabled["workspaces"] == []

    correction_only = resolve_workspace_context(
        _user(
            "manager",
            can_manage_deal_corrections=True,
        ),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert _workspace_modules(correction_only) == {
        "team_oversight": [
            MODULE_TEAM_CALENDAR,
            MODULE_TEAM_ATTENTION,
            MODULE_TEAM_DEAL_HANDOFFS,
            MODULE_TEAM_DEAL_CORRECTIONS,
        ]
    }
    employee_correction = resolve_workspace_context(
        _user(can_manage_deal_corrections=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert employee_correction["workspaces"] == []

    task_only = resolve_workspace_context(
        _user(),
        primary_department="acquisitions",
        flags=_flags(),
        has_task_responsibility=True,
    )
    assert _workspace_modules(task_only) == {
        "transaction_coordination": [MODULE_TC_TASKS]
    }
    assert _personal_modules(task_only) == [
        "personal.calendar",
        "transaction_coordination.tasks",
    ]

    task_only_phase5d_off = resolve_workspace_context(
        _user(),
        primary_department="acquisitions",
        flags=_flags(phase5d=False),
        has_task_responsibility=True,
    )
    assert task_only_phase5d_off["workspaces"] == []
    assert _personal_modules(task_only_phase5d_off) == ["personal.calendar"]

    # Outgoing acquisition departmental release remains available to
    # authorized acquisition participants without adding disposition access.
    agent_only = resolve_workspace_context(
        _user(agent=True),
        primary_department="acquisitions",
        flags=_flags(),
    )
    assert MODULE_ACQ_RELEASE in _workspace_modules(agent_only)["acquisitions"]
    assert "dispositions" not in _workspace_modules(agent_only)


def test_context_endpoint_returns_disabled_shape_without_touching_database(monkeypatch):
    monkeypatch.setenv("PHASE5E_ENABLED", "false")

    class _FailDb:
        async def fetchval(self, *args, **kwargs):
            raise AssertionError("database must not be queried when Phase 5E is disabled")

    app = FastAPI()
    app.state.db = _FailDb()
    app.include_router(workspaces_router)
    user = _user("admin")
    app.dependency_overrides[get_current_user] = lambda: user

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get("/api/workspaces/context")

    response = asyncio.run(run())
    assert response.status_code == 200
    assert response.json() == {
        "enabled": False,
        "default_route": "/dashboard",
        "primary_workspace_key": None,
        "workspaces": [],
        "personal_modules": [],
    }
