"""Phase 5E workspace context PostgreSQL permission-matrix tests."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import httpx
from fastapi import FastAPI

from core.deps import get_current_user
from test_phase2_communication_db import Fixture, _connect
from test_phase5d_responsibilities_db import _add_operator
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


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _set_flags(monkeypatch, **overrides: str) -> None:
    values = {
        "PHASE5E_ENABLED": "true",
        "PHASE4_ENABLED": "true",
        "PHASE5D_ENABLED": "true",
        "PHASE3_WORK_QUEUES_ENABLED": "true",
        "PHASE3_ALLOCATION_ENABLED": "true",
    }
    values.update(overrides)
    for key, value in values.items():
        monkeypatch.setenv(key, value)


async def _set_access(
    conn,
    operator_id: str,
    *,
    prospect: int = 0,
    agent: int = 0,
    buyer: int = 0,
    **capabilities: int,
) -> None:
    fields: dict[str, Any] = {
        "prospect_dialer_access": prospect,
        "agent_dialer_access": agent,
        "buyer_dialer_access": buyer,
    }
    for key in _CAPABILITY_KEYS:
        fields[key] = int(capabilities.get(key, 0))
    assignments = ", ".join(f"{key} = ${index + 2}" for index, key in enumerate(fields))
    await conn.execute(
        f"UPDATE operators SET {assignments} WHERE id = $1",
        operator_id,
        *fields.values(),
    )


async def _set_affiliations(
    conn,
    operator_id: str,
    *,
    primary_department: Optional[str],
    departments: tuple[str, ...] = (),
    responsibilities: tuple[str, ...] = (),
) -> None:
    await conn.execute(
        "UPDATE operators SET primary_department = $2 WHERE id = $1",
        operator_id,
        primary_department,
    )
    await conn.execute(
        "DELETE FROM operator_departments WHERE operator_id = $1", operator_id
    )
    await conn.execute(
        "DELETE FROM operator_responsibilities WHERE operator_id = $1", operator_id
    )
    now = _iso()
    if departments:
        await conn.executemany(
            "INSERT INTO operator_departments (operator_id, department_id, created_at) "
            "VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            [(operator_id, department_id, now) for department_id in departments],
        )
    if responsibilities:
        await conn.executemany(
            "INSERT INTO operator_responsibilities "
            "(operator_id, responsibility_id, created_at) "
            "VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            [(operator_id, responsibility_id, now) for responsibility_id in responsibilities],
        )


async def _live_user(conn, operator_id: str) -> dict[str, Any]:
    row = dict(await conn.fetchrow("SELECT * FROM operators WHERE id = $1", operator_id))
    user: dict[str, Any] = {
        "sub": row["username"],
        "username": row["username"],
        "operator_id": row["id"],
        "role": row["role"],
        "organization_id": row["organization_id"],
        "prospect_dialer_access": bool(row.get("prospect_dialer_access")),
        "agent_dialer_access": bool(row.get("agent_dialer_access")),
        "buyer_dialer_access": bool(row.get("buyer_dialer_access")),
        "training_restricted": False,
        "is_training_context": False,
    }
    for key in _CAPABILITY_KEYS:
        user[key] = bool(row.get(key))
    return user


async def _get_context(conn, current_user: dict[str, Any]) -> dict[str, Any]:
    app = FastAPI()
    app.state.db = conn
    app.include_router(workspaces_router)
    app.dependency_overrides[get_current_user] = lambda: current_user
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.get("/api/workspaces/context")
    assert response.status_code == 200, response.text
    return response.json()


def _workspace_modules(context: dict[str, Any]) -> dict[str, list[str]]:
    return {
        workspace["key"]: [module["key"] for module in workspace["modules"]]
        for workspace in context["workspaces"]
    }


def _personal_modules(context: dict[str, Any]) -> list[str]:
    return [module["key"] for module in context["personal_modules"]]


def _module_href(context: dict[str, Any], workspace_key: str, module_key: str) -> str:
    for workspace in context["workspaces"]:
        if workspace["key"] != workspace_key:
            continue
        for module in workspace["modules"]:
            if module["key"] == module_key:
                return module["href"]
    raise AssertionError(f"{module_key} not found in {workspace_key}")


def test_workspace_context_is_isolated_during_training_context(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            await _set_access(
                conn,
                rep_a,
                prospect=1,
                agent=1,
                buyer=1,
                can_coordinate_transactions=1,
                can_view_deal_financials=1,
            )
            await _set_affiliations(
                conn,
                rep_a,
                primary_department="acquisitions",
                departments=("acquisitions", "transaction_coordination"),
                responsibilities=("seller_outreach",),
            )
            production = await _get_context(conn, await _live_user(conn, rep_a))
            assert production["enabled"] is True
            assert production["workspaces"]

            # Qualified/admin preview in an isolated training exercise must not
            # receive production workspace state.
            preview_user = await _live_user(conn, rep_a)
            preview_user["is_training_context"] = True
            preview = await _get_context(conn, preview_user)
            assert preview["enabled"] is False
            assert preview["workspaces"] == []
            assert preview["personal_modules"] == []

            # Mandatory training-restricted operators are blocked identically.
            restricted_user = await _live_user(conn, rep_a)
            restricted_user["is_training_context"] = True
            restricted_user["training_restricted"] = True
            restricted = await _get_context(conn, restricted_user)
            assert restricted["enabled"] is False
            assert restricted["workspaces"] == []
            assert restricted["personal_modules"] == []

            # Production context returns normally once the isolated context exits.
            restored = await _get_context(conn, await _live_user(conn, rep_a))
            assert restored == production
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_preset_affiliations_do_not_grant_workspace_until_effective_access(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            preset_only = await _add_operator(conn, fx, "preset-only")
            await _set_access(conn, preset_only)
            await _set_affiliations(
                conn,
                preset_only,
                primary_department="acquisitions",
                departments=("acquisitions",),
                responsibilities=("agent_outreach", "seller_outreach"),
            )
            user = await _live_user(conn, preset_only)
            context = await _get_context(conn, user)
            assert context["enabled"] is True
            assert context["workspaces"] == []
            assert context["primary_workspace_key"] is None
            assert _personal_modules(context) == ["personal.calendar"]

            await conn.execute(
                "UPDATE operators SET prospect_dialer_access = 1 WHERE id = $1",
                preset_only,
            )
            user = await _live_user(conn, preset_only)
            context = await _get_context(conn, user)
            assert list(_workspace_modules(context)) == ["acquisitions"]
            assert _workspace_modules(context)["acquisitions"] == [
                "acquisitions.direct_to_seller",
                "acquisitions.handoffs",
                "acquisitions.release",
            ]
            assert context["primary_workspace_key"] == "acquisitions"
            assert _personal_modules(context) == [
                "personal.calendar",
                "personal.commitments",
                "personal.seller_work",
                "acquisitions.handoffs",
            ]
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_agent_only_workspace_and_independent_offer_contract_capabilities(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            agent_only = await _add_operator(conn, fx, "agent-acq")
            await _set_access(conn, agent_only, agent=1)
            await _set_affiliations(
                conn,
                agent_only,
                primary_department="acquisitions",
                departments=("acquisitions",),
                responsibilities=("agent_outreach", "offer_preparation"),
            )
            user = await _live_user(conn, agent_only)
            context = await _get_context(conn, user)
            assert list(_workspace_modules(context)) == ["acquisitions"]
            assert _workspace_modules(context)["acquisitions"] == [
                "acquisitions.direct_to_agent",
                "acquisitions.release",
            ]
            assert _personal_modules(context) == [
                "personal.calendar",
                "personal.commitments",
                "personal.agent_work",
            ]
            assert context["primary_workspace_key"] == "acquisitions"

            await conn.execute(
                "UPDATE operators SET can_send_draft_offers = 1 WHERE id = $1",
                agent_only,
            )
            user = await _live_user(conn, agent_only)
            context = await _get_context(conn, user)
            assert _workspace_modules(context)["acquisitions"] == [
                "acquisitions.direct_to_agent",
                "acquisitions.offers",
                "acquisitions.release",
            ]
            assert "acquisitions.contracts" not in _workspace_modules(context)["acquisitions"]
            assert _module_href(context, "acquisitions", "acquisitions.offers") == "/agents"

            await conn.execute(
                "UPDATE operators SET can_send_official_offers = 1 WHERE id = $1",
                agent_only,
            )
            user = await _live_user(conn, agent_only)
            context = await _get_context(conn, user)
            assert _workspace_modules(context)["acquisitions"] == [
                "acquisitions.direct_to_agent",
                "acquisitions.offers",
                "acquisitions.contracts",
                "acquisitions.release",
            ]
            assert _module_href(context, "acquisitions", "acquisitions.contracts") == "/agents"
            assert "acquisitions.direct_to_seller" not in _workspace_modules(context)[
                "acquisitions"
            ]
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_financial_correction_and_task_only_workspace_contracts(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            financial = await _add_operator(conn, fx, "ctx-fin")
            await _set_access(conn, financial, can_view_deal_financials=1)
            await _set_affiliations(
                conn,
                financial,
                primary_department="dispositions",
                departments=("dispositions",),
            )
            context = await _get_context(conn, await _live_user(conn, financial))
            assert _workspace_modules(context) == {
                "dispositions": ["dispositions.deal_financials"]
            }
            assert _personal_modules(context) == ["personal.calendar"]
            assert context["primary_workspace_key"] == "dispositions"

            manager = fx.operator_ids["mgr"]
            await _set_access(conn, manager, can_manage_deal_corrections=1)
            await _set_affiliations(
                conn,
                manager,
                primary_department="acquisitions",
                departments=("acquisitions",),
            )
            context = await _get_context(conn, await _live_user(conn, manager))
            assert _workspace_modules(context) == {
                "team_oversight": [
                    "team_oversight.calendar",
                    "team_oversight.attention",
                    "team_oversight.deal_handoffs",
                    "team_oversight.deal_corrections",
                ]
            }
            assert _personal_modules(context) == ["personal.calendar"]
            assert context["primary_workspace_key"] is None

            task_only = await _add_operator(conn, fx, "ctx-task")
            await _set_access(conn, task_only)
            from test_phase5e_deal_access_db import _insert_task, _make_deal

            deal_id, lead_id = await _make_deal(
                conn,
                fx,
                "ctxtask",
                opp_owner=fx.operator_ids["admin"],
                lead_owner=fx.operator_ids["admin"],
                created_by=fx.operator_ids["admin"],
                released=True,
            )
            await _insert_task(
                conn,
                fx,
                deal_id=deal_id,
                lead_id=lead_id,
                title="Context task",
                responsible_operator_id=task_only,
                due_at=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
            )
            context = await _get_context(conn, await _live_user(conn, task_only))
            assert _workspace_modules(context) == {
                "transaction_coordination": ["transaction_coordination.tasks"]
            }
            assert _personal_modules(context) == [
                "personal.calendar",
                "personal.commitments",
                "transaction_coordination.tasks",
            ]
            assert context["primary_workspace_key"] is None
        finally:
            await conn.execute(
                "DELETE FROM deal_task_events WHERE organization_id = $1", fx.org_id
            )
            await conn.execute(
                "DELETE FROM deal_tasks WHERE organization_id = $1", fx.org_id
            )
            await fx.cleanup()

    asyncio.run(run())


def test_capability_only_disposition_and_coordination_contexts_and_flag_dependency(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            disposition = await _add_operator(conn, fx, "dispo-cap")
            await _set_access(
                conn,
                disposition,
                can_manage_dispositions=1,
                can_prepare_buyer_marketing=1,
                can_dispatch_assignment_agreements=1,
            )
            await _set_affiliations(
                conn,
                disposition,
                primary_department="dispositions",
                departments=("dispositions",),
                responsibilities=("deal_marketing", "assignment_coordination"),
            )
            context = await _get_context(conn, await _live_user(conn, disposition))
            assert _workspace_modules(context) == {
                "dispositions": [
                    "dispositions.deals",
                    "dispositions.handoffs",
                    "dispositions.marketing",
                    "dispositions.assignment_agreements",
                ]
            }
            assert "dispositions.buyer_relationships" not in _workspace_modules(context)[
                "dispositions"
            ]
            assert _personal_modules(context) == [
                "personal.calendar",
                "personal.commitments",
                "personal.deal_handoffs",
            ]
            assert context["primary_workspace_key"] == "dispositions"

            coordinator = await _add_operator(conn, fx, "tc-cap")
            await _set_access(
                conn,
                coordinator,
                can_coordinate_transactions=1,
                can_close_transactions=1,
            )
            await _set_affiliations(
                conn,
                coordinator,
                primary_department="transaction_coordination",
                departments=("transaction_coordination",),
                responsibilities=("transaction_management", "closing_coordination"),
            )
            context = await _get_context(conn, await _live_user(conn, coordinator))
            assert _workspace_modules(context) == {
                "transaction_coordination": [
                    "transaction_coordination.handoffs",
                    "transaction_coordination.tasks",
                    "transaction_coordination.deals",
                    "transaction_coordination.closing_readiness",
                ]
            }
            assert _personal_modules(context) == [
                "personal.calendar",
                "personal.commitments",
                "personal.deal_handoffs",
                "transaction_coordination.tasks",
            ]
            assert context["primary_workspace_key"] == "transaction_coordination"

            monkeypatch.setenv("PHASE5D_ENABLED", "false")
            context = await _get_context(conn, await _live_user(conn, coordinator))
            assert context["workspaces"] == []
            assert _personal_modules(context) == ["personal.calendar"]
            assert context["primary_workspace_key"] is None
            monkeypatch.setenv("PHASE5D_ENABLED", "true")

            preset_only = await _add_operator(conn, fx, "tc-preset-only")
            await _set_access(conn, preset_only)
            await _set_affiliations(
                conn,
                preset_only,
                primary_department="transaction_coordination",
                departments=("transaction_coordination",),
                responsibilities=("transaction_management", "closing_coordination"),
            )
            context = await _get_context(conn, await _live_user(conn, preset_only))
            assert context["workspaces"] == []
            assert context["primary_workspace_key"] is None
            assert _personal_modules(context) == ["personal.calendar"]
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_closing_only_capability_workspace_contract(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            closing = await _add_operator(conn, fx, "tc-closing-only")
            await _set_access(conn, closing, can_close_transactions=1)
            await _set_affiliations(
                conn,
                closing,
                primary_department="transaction_coordination",
                departments=("transaction_coordination",),
                responsibilities=("closing_coordination",),
            )
            context = await _get_context(conn, await _live_user(conn, closing))
            assert _workspace_modules(context) == {
                "transaction_coordination": [
                    "transaction_coordination.deals",
                    "transaction_coordination.closing_readiness",
                ]
            }
            assert _personal_modules(context) == ["personal.calendar"]
            assert context["primary_workspace_key"] == "transaction_coordination"
            assert (
                "transaction_coordination.handoffs"
                not in _workspace_modules(context)["transaction_coordination"]
            )
            assert (
                "transaction_coordination.tasks"
                not in _workspace_modules(context)["transaction_coordination"]
            )
        finally:
            await fx.cleanup()

    asyncio.run(run())


def test_manager_admin_scope_and_cross_organization_affiliation_filter(monkeypatch):
    _set_flags(monkeypatch)

    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            manager = fx.operator_ids["mgr"]
            await _set_access(
                conn,
                manager,
                prospect=1,
                agent=1,
                buyer=1,
                can_manage_dispositions=1,
            )
            await _set_affiliations(
                conn,
                manager,
                primary_department="acquisitions",
                departments=("acquisitions", "administration"),
                responsibilities=("employee_management", "contract_acquisition"),
            )
            context = await _get_context(conn, await _live_user(conn, manager))
            assert list(_workspace_modules(context)) == [
                "acquisitions",
                "dispositions",
                "team_oversight",
            ]
            assert _workspace_modules(context)["team_oversight"] == [
                "team_oversight.workload",
                "team_oversight.calendar",
                "team_oversight.attention",
                "team_oversight.deal_handoffs",
                "team_oversight.acquisition_handoffs",
            ]
            scopes = {w["key"]: w["scope"] for w in context["workspaces"]}
            assert scopes["team_oversight"] == "team"
            assert context["primary_workspace_key"] == "acquisitions"

            admin = fx.operator_ids["admin"]
            await _set_access(conn, admin)
            await _set_affiliations(
                conn,
                admin,
                primary_department="administration",
                departments=("administration",),
                responsibilities=("employee_management", "operational_oversight"),
            )
            context = await _get_context(conn, await _live_user(conn, admin))
            modules = _workspace_modules(context)
            assert list(modules) == [
                "acquisitions",
                "dispositions",
                "transaction_coordination",
                "team_oversight",
            ]
            assert len(modules["acquisitions"]) == 6
            assert len(modules["dispositions"]) == 6
            assert len(modules["transaction_coordination"]) == 4
            assert len(modules["team_oversight"]) == 6
            scopes = {w["key"]: w["scope"] for w in context["workspaces"]}
            assert scopes["team_oversight"] == "company"
            assert context["primary_workspace_key"] is None

            cross_org_user = await _live_user(conn, fx.operator_ids["other"])
            cross_org_user.update(
                {
                    "operator_id": manager,
                    "organization_id": fx.org2_id,
                    "role": "employee",
                    "prospect_dialer_access": True,
                    "agent_dialer_access": False,
                    "buyer_dialer_access": False,
                }
            )
            for key in _CAPABILITY_KEYS:
                cross_org_user[key] = False
            context = await _get_context(conn, cross_org_user)
            assert list(_workspace_modules(context)) == ["acquisitions"]
            assert context["primary_workspace_key"] is None
        finally:
            await fx.cleanup()

    asyncio.run(run())
