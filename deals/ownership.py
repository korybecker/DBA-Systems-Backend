"""Canonical SQL ownership expressions for acquisition opportunities and tasks."""

from __future__ import annotations


def acquisition_owner_sql(lead_alias: str = "l", agent_alias: str = "a") -> str:
    return (
        "(CASE "
        f"WHEN {lead_alias}.opportunity_owner_operator_id IS NOT NULL "
        f"THEN {lead_alias}.opportunity_owner_operator_id "
        f"WHEN {lead_alias}.agent_id IS NOT NULL THEN {agent_alias}.owner_operator_id "
        f"ELSE {lead_alias}.assigned_representative_id END)"
    )


def effective_task_owner_sql(
    task_alias: str = "t",
    lead_alias: str = "l",
    agent_alias: str = "a",
    disposition_alias: str = "ddr",
    tc_alias: str = "tdr",
) -> str:
    acquisition_owner = acquisition_owner_sql(lead_alias, agent_alias)
    return (
        "COALESCE("
        f"{task_alias}.responsible_operator_id, "
        "CASE "
        f"WHEN {task_alias}.responsible_department = 'acquisitions' THEN {acquisition_owner} "
        f"WHEN {task_alias}.responsible_department = 'dispositions' "
        f"THEN {disposition_alias}.operator_id "
        f"WHEN {task_alias}.responsible_department = 'transaction_coordination' "
        f"THEN {tc_alias}.operator_id "
        "END)"
    )
