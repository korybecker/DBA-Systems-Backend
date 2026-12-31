"""Canonical SQL ownership expressions for acquisition opportunities and tasks.

Mirrors ``handoffs.service._effective_opportunity_owner`` exactly: an explicit
opportunity owner wins, durable management-reassignment state suppresses any
relationship-owner fallback, and only direct-to-seller opportunities without an
agent relationship fall back to the assigned representative. Relationship
ownership is never promoted into opportunity ownership.
"""

from __future__ import annotations


def acquisition_owner_sql(lead_alias: str = "l", agent_alias: str = "a") -> str:
    return (
        "(CASE "
        f"WHEN NULLIF({lead_alias}.opportunity_owner_operator_id, '') IS NOT NULL "
        f"THEN {lead_alias}.opportunity_owner_operator_id "
        f"WHEN COALESCE({lead_alias}.opportunity_reassignment_required, 0) = 1 THEN NULL "
        f"WHEN {lead_alias}.agent_id IS NULL "
        f"AND NULLIF({lead_alias}.assigned_representative_id, '') IS NOT NULL "
        f"THEN {lead_alias}.assigned_representative_id "
        "ELSE NULL END)"
    )


def live_department_owner_sql(
    alias: str, department: str, capability_column: str
) -> str:
    """Current, live department responsibility owner for a deal-scoped row.

    Explicit task assignment is handled separately and survives capability
    revocation. Department-derived responsibility requires the current owner to
    be active in the row organization and hold the live department capability
    (with training validity), matching analytics/commitment eligibility.
    """
    return (
        "(SELECT dr.operator_id "
        "FROM deal_responsibilities dr "
        "JOIN operators dro ON dro.id = dr.operator_id "
        f"WHERE dr.deal_id = {alias}.deal_id "
        f"AND dr.department = '{department}' "
        f"AND dro.organization_id = {alias}.organization_id "
        "AND dro.deleted_at IS NULL AND dro.is_active = 1 "
        f"AND (dro.role = 'admin' OR dro.{capability_column} = 1) "
        "AND (dro.role = 'admin' OR COALESCE(dro.training_required, 0) = 0 "
        "OR (dro.training_qualified_at IS NOT NULL "
        "AND COALESCE(dro.training_requalification_required, 0) = 0)) "
        "LIMIT 1)"
    )


def _department_task_owner_sql(
    task_alias: str, department: str, capability_column: str
) -> str:
    return live_department_owner_sql(task_alias, department, capability_column)


def effective_task_owner_sql(
    task_alias: str = "t",
    lead_alias: str = "l",
    agent_alias: str = "a",
    disposition_alias: str = "ddr",
    tc_alias: str = "tdr",
) -> str:
    acquisition_owner = acquisition_owner_sql(lead_alias, agent_alias)
    disposition_owner = _department_task_owner_sql(
        task_alias, "dispositions", "can_manage_dispositions"
    )
    tc_owner = _department_task_owner_sql(
        task_alias, "transaction_coordination", "can_coordinate_transactions"
    )
    return (
        "COALESCE("
        f"NULLIF({task_alias}.responsible_operator_id, ''), "
        "CASE "
        f"WHEN {task_alias}.responsible_department = 'acquisitions' THEN {acquisition_owner} "
        f"WHEN {task_alias}.responsible_department = 'dispositions' THEN {disposition_owner} "
        f"WHEN {task_alias}.responsible_department = 'transaction_coordination' THEN {tc_owner} "
        "END)"
    )
