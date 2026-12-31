"""Canonical Phase 5E workspace and module metadata.

This module contains presentation metadata only. Workspace and module
visibility is resolved from effective authorization and feature availability in
workspaces.resolver.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from core.departments import (
    DEPARTMENT_ACQUISITIONS,
    DEPARTMENT_DISPOSITIONS,
    DEPARTMENT_TRANSACTION_COORDINATION,
)

WORKSPACE_ACQUISITIONS = DEPARTMENT_ACQUISITIONS
WORKSPACE_DISPOSITIONS = DEPARTMENT_DISPOSITIONS
WORKSPACE_TRANSACTION_COORDINATION = DEPARTMENT_TRANSACTION_COORDINATION
WORKSPACE_TEAM_OVERSIGHT = "team_oversight"

WORKSPACE_KEYS = frozenset(
    {
        WORKSPACE_ACQUISITIONS,
        WORKSPACE_DISPOSITIONS,
        WORKSPACE_TRANSACTION_COORDINATION,
        WORKSPACE_TEAM_OVERSIGHT,
    }
)

PRIMARY_DEPARTMENT_WORKSPACE = {
    DEPARTMENT_ACQUISITIONS: WORKSPACE_ACQUISITIONS,
    DEPARTMENT_DISPOSITIONS: WORKSPACE_DISPOSITIONS,
    DEPARTMENT_TRANSACTION_COORDINATION: WORKSPACE_TRANSACTION_COORDINATION,
}

MODULE_ACQ_DIRECT_TO_AGENT = "acquisitions.direct_to_agent"
MODULE_ACQ_DIRECT_TO_SELLER = "acquisitions.direct_to_seller"
MODULE_ACQ_HANDOFFS = "acquisitions.handoffs"
MODULE_ACQ_OFFERS = "acquisitions.offers"
MODULE_ACQ_CONTRACTS = "acquisitions.contracts"
MODULE_ACQ_RELEASE = "acquisitions.release"

MODULE_DISPO_BUYER_RELATIONSHIPS = "dispositions.buyer_relationships"
MODULE_DISPO_DEALS = "dispositions.deals"
MODULE_DISPO_DEAL_FINANCIALS = "dispositions.deal_financials"
MODULE_DISPO_HANDOFFS = "dispositions.handoffs"
MODULE_DISPO_MARKETING = "dispositions.marketing"
MODULE_DISPO_ASSIGNMENT_AGREEMENTS = "dispositions.assignment_agreements"

MODULE_TC_HANDOFFS = "transaction_coordination.handoffs"
MODULE_TC_TASKS = "transaction_coordination.tasks"
MODULE_TC_DEALS = "transaction_coordination.deals"
MODULE_TC_CLOSING_READINESS = "transaction_coordination.closing_readiness"

MODULE_TEAM_WORKLOAD = "team_oversight.workload"
MODULE_TEAM_CALENDAR = "team_oversight.calendar"
MODULE_TEAM_ATTENTION = "team_oversight.attention"
MODULE_TEAM_DEAL_HANDOFFS = "team_oversight.deal_handoffs"
MODULE_TEAM_DEAL_CORRECTIONS = "team_oversight.deal_corrections"
MODULE_TEAM_ACQUISITION_HANDOFFS = "team_oversight.acquisition_handoffs"

MODULE_PERSONAL_CALENDAR = "personal.calendar"
MODULE_PERSONAL_COMMITMENTS = "personal.commitments"
MODULE_PERSONAL_AGENT_WORK = "personal.agent_work"
MODULE_PERSONAL_SELLER_WORK = "personal.seller_work"
MODULE_PERSONAL_BUYER_WORK = "personal.buyer_work"
MODULE_PERSONAL_DEAL_HANDOFFS = "personal.deal_handoffs"


@dataclass(frozen=True)
class WorkspaceDefinition:
    key: str
    label: str
    description: str
    href: str
    order: int


@dataclass(frozen=True)
class ModuleDefinition:
    key: str
    label: str
    description: str
    href: str
    workspace: Optional[str]
    personal: bool
    order: int
    personal_order: int = 0


@dataclass(frozen=True)
class ResolverFlags:
    work_queues: bool
    inventory_allocation: bool
    phase4: bool
    phase5d: bool

    @property
    def deal_workflow(self) -> bool:
        return self.phase4 and self.phase5d


WORKSPACES: tuple[WorkspaceDefinition, ...] = (
    WorkspaceDefinition(
        key=WORKSPACE_ACQUISITIONS,
        label="Acquisitions",
        description="Direct-to-Agent and Direct-to-Seller acquisition workflows.",
        href="/workspaces/acquisitions",
        order=10,
    ),
    WorkspaceDefinition(
        key=WORKSPACE_DISPOSITIONS,
        label="Dispositions",
        description="Buyer relationships, released deals, and disposition workflow.",
        href="/workspaces/dispositions",
        order=20,
    ),
    WorkspaceDefinition(
        key=WORKSPACE_TRANSACTION_COORDINATION,
        label="Transaction Coordination",
        description="Coordination handoffs, transaction tasks, and closing readiness.",
        href="/workspaces/transaction-coordination",
        order=30,
    ),
    WorkspaceDefinition(
        key=WORKSPACE_TEAM_OVERSIGHT,
        label="Team Oversight",
        description="Managerial team attention, workload, and handoff oversight.",
        href="/workspaces/team",
        order=40,
    ),
)

WORKSPACES_BY_KEY = {workspace.key: workspace for workspace in WORKSPACES}

MODULES: tuple[ModuleDefinition, ...] = (
    ModuleDefinition(
        key=MODULE_ACQ_DIRECT_TO_AGENT,
        label="Direct to Agent",
        description="Agent relationships, outreach, and agent-originated opportunities.",
        href="/agents",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=False,
        order=10,
    ),
    ModuleDefinition(
        key=MODULE_ACQ_DIRECT_TO_SELLER,
        label="Direct to Seller",
        description="Seller leads, outreach, and seller-originated opportunities.",
        href="/leads",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=False,
        order=20,
    ),
    ModuleDefinition(
        key=MODULE_ACQ_HANDOFFS,
        label="Opportunity handoffs",
        description="Incoming and outgoing acquisition opportunity handoffs.",
        href="/work?view=acquisition_handoffs",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=True,
        order=30,
        personal_order=60,
    ),
    ModuleDefinition(
        key=MODULE_ACQ_OFFERS,
        label="Offers",
        description="Draft acquisition offer preparation and dispatch.",
        href="/leads",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=False,
        order=40,
    ),
    ModuleDefinition(
        key=MODULE_ACQ_CONTRACTS,
        label="Official offers & contracts",
        description="Official offer and acquisition contract dispatch.",
        href="/leads",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=False,
        order=50,
    ),
    ModuleDefinition(
        key=MODULE_ACQ_RELEASE,
        label="Release to Dispositions",
        description="Acquisition contract evidence and release-to-Dispositions work.",
        href="/deals?scope=mine&responsibility=acquisitions",
        workspace=WORKSPACE_ACQUISITIONS,
        personal=False,
        order=60,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_BUYER_RELATIONSHIPS,
        label="Buyer relationships",
        description="Buyer directory, outreach, and relationship work.",
        href="/buyers",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=110,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_DEALS,
        label="Disposition deals",
        description="Released deals and buyer engagement work.",
        href="/deals?scope=mine&responsibility=dispositions",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=120,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_DEAL_FINANCIALS,
        label="Deal financials",
        description="Deal pricing, fees, and receipts you are authorized to view.",
        href="/deals?scope=mine",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=125,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_HANDOFFS,
        label="Disposition handoffs",
        description="Disposition queue and responsibility handoffs.",
        href="/work?view=deal_handoffs&department=dispositions",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=130,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_MARKETING,
        label="Buyer marketing",
        description="Buyer marketing preparation and approval work.",
        href="/deals?scope=mine&responsibility=dispositions",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=140,
    ),
    ModuleDefinition(
        key=MODULE_DISPO_ASSIGNMENT_AGREEMENTS,
        label="Assignment agreements",
        description="Assignment agreement dispatch and execution work.",
        href="/deals?scope=mine&responsibility=dispositions",
        workspace=WORKSPACE_DISPOSITIONS,
        personal=False,
        order=150,
    ),
    ModuleDefinition(
        key=MODULE_TC_HANDOFFS,
        label="Coordination handoffs",
        description="Transaction coordination queue and responsibility handoffs.",
        href="/work?view=deal_handoffs&department=transaction_coordination",
        workspace=WORKSPACE_TRANSACTION_COORDINATION,
        personal=False,
        order=210,
    ),
    ModuleDefinition(
        key=MODULE_TC_TASKS,
        label="Transaction tasks",
        description="Assigned transaction and closing tasks across coordination deals.",
        href="/work?view=transaction_tasks",
        workspace=WORKSPACE_TRANSACTION_COORDINATION,
        personal=True,
        order=220,
        personal_order=80,
    ),
    ModuleDefinition(
        key=MODULE_TC_DEALS,
        label="Coordination deals",
        description="Deals with active transaction coordination responsibility.",
        href="/deals?scope=mine&responsibility=transaction_coordination",
        workspace=WORKSPACE_TRANSACTION_COORDINATION,
        personal=False,
        order=230,
    ),
    ModuleDefinition(
        key=MODULE_TC_CLOSING_READINESS,
        label="Closing readiness",
        description="Closing requirements, blockers, and readiness status.",
        href="/deals?scope=mine&responsibility=transaction_coordination",
        workspace=WORKSPACE_TRANSACTION_COORDINATION,
        personal=False,
        order=240,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_WORKLOAD,
        label="Team workload",
        description="Workload distribution and capacity across the team.",
        href="/workload",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=310,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_CALENDAR,
        label="Team calendar",
        description="Team appointments and scheduled commitments.",
        href="/calendar?scope=all",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=320,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_ATTENTION,
        label="Team attention",
        description="Operational workload and team attention summaries.",
        href="/performance?view=team",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=330,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_DEAL_HANDOFFS,
        label="Deal handoffs",
        description="Departmental handoffs oversight across the team.",
        href="/workspaces/team#handoffs",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=340,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_DEAL_CORRECTIONS,
        label="Deal corrections",
        description="Authorized corrections and reopening for team deals.",
        href="/deals?scope=team",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=345,
    ),
    ModuleDefinition(
        key=MODULE_TEAM_ACQUISITION_HANDOFFS,
        label="Acquisition handoffs",
        description="Acquisition opportunity handoffs across the team.",
        href="/work?view=acquisition_handoffs&scope=team",
        workspace=WORKSPACE_TEAM_OVERSIGHT,
        personal=False,
        order=350,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_CALENDAR,
        label="Calendar",
        description="Your appointments and schedule.",
        href="/calendar",
        workspace=None,
        personal=True,
        order=0,
        personal_order=10,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_COMMITMENTS,
        label="Commitments",
        description="Follow-ups, callbacks, and due commitments assigned to you.",
        href="/work?view=commitments",
        workspace=None,
        personal=True,
        order=0,
        personal_order=20,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_AGENT_WORK,
        label="Agent work queue",
        description="Your agent outreach work queue.",
        href="/work?domain=agent",
        workspace=None,
        personal=True,
        order=0,
        personal_order=30,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_SELLER_WORK,
        label="Seller work queue",
        description="Your seller prospect work queue.",
        href="/work?domain=lead",
        workspace=None,
        personal=True,
        order=0,
        personal_order=40,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_BUYER_WORK,
        label="Buyer work queue",
        description="Your buyer work queue.",
        href="/work?domain=buyer",
        workspace=None,
        personal=True,
        order=0,
        personal_order=50,
    ),
    ModuleDefinition(
        key=MODULE_PERSONAL_DEAL_HANDOFFS,
        label="Deal handoffs",
        description="Departmental deal handoffs awaiting or sent by you.",
        href="/work?view=deal_handoffs",
        workspace=None,
        personal=True,
        order=0,
        personal_order=70,
    ),
)

MODULES_BY_KEY = {module.key: module for module in MODULES}
