"""
backend/admin/service.py

Service layer for ADMIN team management: employee listing (with currently
claimed lists), employee creation, and account activation/deactivation.
All operations are scoped to the requesting admin's organization.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Optional

import anyio
import asyncpg

from auth.service import AuthService
from core.authorization import require_organization_id
from core.departments import (
    DEPARTMENT_LABELS,
    PRESETS,
    RESPONSIBILITY_DEPARTMENT,
    RESPONSIBILITY_LABELS,
    responsibilities_for_departments,
    validate_department,
    validate_departments,
    validate_responsibilities,
)
from core.deps import VALID_ROLES
from facebook_leads.alerts import parse_sms_numbers
from lists.service import ListClaimService
from db.seed import DEFAULT_ORG_ID
from core.models import DEFAULT_VOICEMAIL_TTS_MESSAGE

logger = logging.getLogger(__name__)

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
# Role vocabulary now imported from core/deps.py (canonical; mirrors the
# operators_role_check CHECK constraint from migration 013).


class EmailTakenError(Exception):
    """Raised when the email is already tied to an operator account."""


class EmployeeNotFoundError(Exception):
    """Raised when the target employee is not in the admin's organization."""


class SelfModificationError(Exception):
    """Raised when an admin tries to deactivate their own account."""


class LastAdminError(Exception):
    """Raised when an update would remove the organization's last active admin."""


class PresetChangeConfirmationRequiredError(ValueError):
    """Raised when replacing customized responsibilities via a preset needs confirmation."""


async def _load_affiliations(
    db,
    operator_ids: list[str],
) -> dict[str, dict]:
    """Bulk-load department memberships and responsibilities per operator."""
    result: dict[str, dict] = {
        op_id: {"departments": [], "responsibilities": []} for op_id in operator_ids
    }
    if not operator_ids:
        return result
    try:
        dept_rows = await db.fetch(
            """
            SELECT operator_id, department_id
            FROM operator_departments
            WHERE operator_id = ANY($1::TEXT[])
            ORDER BY department_id
            """,
            operator_ids,
        )
        for row in dept_rows:
            entry = result.setdefault(
                row["operator_id"], {"departments": [], "responsibilities": []}
            )
            entry["departments"].append(row["department_id"])
    except Exception:
        pass
    try:
        resp_rows = await db.fetch(
            """
            SELECT operator_id, responsibility_id
            FROM operator_responsibilities
            WHERE operator_id = ANY($1::TEXT[])
            ORDER BY responsibility_id
            """,
            operator_ids,
        )
        for row in resp_rows:
            entry = result.setdefault(
                row["operator_id"], {"departments": [], "responsibilities": []}
            )
            entry["responsibilities"].append(row["responsibility_id"])
    except Exception:
        pass
    return result


def _affiliation_payload(
    primary_department: Optional[str],
    departments: list[str],
    responsibilities: list[str],
) -> dict:
    ordered_departments = list(dict.fromkeys(departments))
    if primary_department and primary_department not in ordered_departments:
        ordered_departments.insert(0, primary_department)
    return {
        "primary_department": primary_department,
        "primary_department_label": (
            DEPARTMENT_LABELS.get(primary_department) if primary_department else None
        ),
        "departments": ordered_departments,
        "department_labels": [
            DEPARTMENT_LABELS.get(d, d) for d in ordered_departments
        ],
        "responsibilities": list(dict.fromkeys(responsibilities)),
        "responsibility_labels": [
            RESPONSIBILITY_LABELS.get(r, r) for r in dict.fromkeys(responsibilities)
        ],
    }


def _resolve_affiliation_update(
    *,
    existing_primary: Optional[str],
    existing_departments: list[str],
    existing_responsibilities: list[str],
    primary_department: Optional[str],
    primary_department_set: bool,
    additional_departments: Optional[list[str]],
    responsibilities: Optional[list[str]],
    responsibility_preset: Optional[str],
    confirm_preset_change: bool,
    require_primary: bool,
) -> tuple[Optional[str], list[str], list[str]]:
    """
    Validate and resolve an operator's department/responsibility configuration.

    - A preset expands to its default department + responsibility list unless
      the caller explicitly supplies primary_department/responsibilities.
    - Replacing existing customized responsibilities with a preset requires
      confirm_preset_change=true.
    - The primary department is always included in the memberships.
    - Selecting responsibilities from other departments implicitly adds those
      departments as memberships (multi-department employees are valid).
    """
    if responsibility_preset is not None:
        preset = PRESETS.get(responsibility_preset)
        if preset is None:
            raise ValueError(
                f"Unknown responsibility preset '{responsibility_preset}'."
            )

    primary = (
        validate_department(primary_department)
        if primary_department_set
        else validate_department(existing_primary)
    )
    depts = (
        validate_departments(additional_departments)
        if additional_departments is not None
        else list(existing_departments)
    )
    resp = (
        validate_responsibilities(responsibilities)
        if responsibilities is not None
        else list(existing_responsibilities)
    )

    if responsibility_preset is not None:
        preset = PRESETS[responsibility_preset]
        preset_responsibilities = list(preset["responsibilities"])
        existing_customized = bool(existing_responsibilities) and (
            list(existing_responsibilities) != preset_responsibilities
        )
        explicitly_overriding = (
            responsibilities is not None
            or primary_department_set
            or additional_departments is not None
        )
        if (
            existing_customized
            and not confirm_preset_change
            and not explicitly_overriding
        ):
            raise PresetChangeConfirmationRequiredError(
                "This employee has customized responsibilities. Confirm the preset "
                "change to replace them."
            )
        if not primary_department_set:
            primary = preset["default_department"]
        if responsibilities is None:
            resp = preset_responsibilities
        if additional_departments is None:
            depts = []

    if primary is None:
        if depts or resp or require_primary:
            raise ValueError(
                "A primary department is required for configured employees."
            )
        return None, [], []

    # Primary department is always included in the memberships.
    all_depts = [primary] + [d for d in depts if d != primary]
    # Responsibilities imply membership in their owning department.
    for resp_id in resp:
        dept_id = RESPONSIBILITY_DEPARTMENT.get(resp_id)
        if dept_id and dept_id not in all_depts:
            all_depts.append(dept_id)
    return primary, list(dict.fromkeys(all_depts)), list(dict.fromkeys(resp))


async def _save_affiliations(
    conn: asyncpg.Connection,
    operator_id: str,
    primary_department: Optional[str],
    departments: list[str],
    responsibilities: list[str],
    now: str,
    *,
    organization_id: Optional[str] = None,
    changed_by_operator_id: Optional[str] = None,
    change_source: str = "admin_update",
) -> None:
    await conn.execute(
        "UPDATE operators SET primary_department = $1 WHERE id = $2",
        primary_department,
        operator_id,
    )
    await conn.execute(
        "DELETE FROM operator_departments WHERE operator_id = $1", operator_id
    )
    await conn.execute(
        "DELETE FROM operator_responsibilities WHERE operator_id = $1", operator_id
    )
    if departments:
        await conn.executemany(
            "INSERT INTO operator_departments (operator_id, department_id, created_at) "
            "VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            [(operator_id, dept_id, now) for dept_id in departments],
        )
    if responsibilities:
        await conn.executemany(
            "INSERT INTO operator_responsibilities (operator_id, responsibility_id, created_at) "
            "VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            [(operator_id, resp_id, now) for resp_id in responsibilities],
        )
    # Phase 4A: persist prospective role-history snapshot for event-time
    # grouping. Existing configuration is never retroactively attributed to
    # prior activity.
    from core.role_history import record_role_snapshot

    await record_role_snapshot(
        conn,
        organization_id=organization_id,
        operator_id=operator_id,
        primary_department=primary_department,
        departments=departments,
        responsibilities=responsibilities,
        changed_by_operator_id=changed_by_operator_id,
        change_source=change_source,
        effective_from=now,
        force=False,
    )


# Administrative fields whose changes are recorded in admin_audit_log
# (Task 0.8 §13): roles, dialer scopes, activation, manager assignments and
# inbound-call routing (an access-affecting account setting).
AUDITED_EMPLOYEE_FIELDS: tuple[str, ...] = (
    "role",
    "is_active",
    "prospect_dialer_access",
    "agent_dialer_access",
    "buyer_dialer_access",
    "can_send_draft_offers",
    "can_send_official_offers",
    "can_manage_dispositions",
    "can_prepare_buyer_marketing",
    "can_approve_buyer_marketing",
    "can_coordinate_transactions",
    "manager_id",
    "receives_inbound_calls",
)


async def _record_admin_audit(
    conn: asyncpg.Connection,
    *,
    organization_id: Optional[str],
    actor_operator_id: Optional[str],
    actor_username: Optional[str],
    target_operator_id: str,
    target_username: Optional[str],
    action: str,
    changes: dict,
) -> None:
    """Insert one admin audit-trail row inside the caller's transaction."""
    await conn.execute(
        """
        INSERT INTO admin_audit_log (
            id, organization_id, actor_operator_id, actor_username,
            target_operator_id, target_username, action, changes, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        """,
        str(uuid.uuid4()),
        organization_id,
        actor_operator_id,
        actor_username,
        target_operator_id,
        target_username,
        action,
        json.dumps(changes, sort_keys=True),
        datetime.now(timezone.utc).isoformat(),
    )


def _display_name(row: dict) -> str:
    full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
    return full or row.get("username") or "Unknown"


def _default_training_fields(
    *,
    training_required: bool = False,
    qualification_status: Optional[str] = None,
    qualified_at: Optional[str] = None,
    requalification_required: bool = False,
    compliance_status: Optional[str] = None,
    ce_outstanding: int = 0,
    ce_overdue: int = 0,
) -> dict:
    """Fallback Academy summary when the Academy tables are unavailable."""
    from academy.constants import (
        COMPLIANCE_STATUS_LABELS,
        QUALIFICATION_STATUS_LABELS,
    )

    q_status = qualification_status or (
        "awaiting_configuration" if training_required else "not_required"
    )
    c_status = compliance_status or "not_applicable"
    if q_status == "not_required":
        display = "Not Required"
    elif q_status == "awaiting_configuration":
        display = "Awaiting Configuration"
    elif q_status == "requalification_required":
        display = "Requalification Required"
    elif q_status == "not_started" or q_status == "in_progress":
        display = "Initial Training — 0%"
    elif q_status == "qualified":
        if ce_overdue:
            display = f"Qualified — {ce_overdue} Overdue Lesson{'s' if ce_overdue != 1 else ''}"
        elif ce_outstanding:
            display = f"Qualified — {ce_outstanding} Outstanding Lesson{'s' if ce_outstanding != 1 else ''}"
        else:
            display = "Qualified — Up to Date"
    else:
        display = QUALIFICATION_STATUS_LABELS.get(q_status, "Not Required")
    return {
        "training_required": bool(training_required),
        "qualification_status": q_status,
        "qualification_status_label": QUALIFICATION_STATUS_LABELS.get(q_status, "Not Required"),
        "qualification_progress_percent": 0,
        "qualification_lessons_total": 0,
        "qualification_lessons_completed": 0,
        "training_qualified_at": qualified_at,
        "requalification_required": bool(requalification_required),
        "awaiting_configuration": q_status == "awaiting_configuration",
        "restricted": bool(training_required)
        and q_status not in ("qualified", "not_required"),
        "compliance_status": c_status,
        "compliance_status_label": COMPLIANCE_STATUS_LABELS.get(c_status, "Not Applicable"),
        "ce_outstanding_lessons": int(ce_outstanding or 0),
        "ce_overdue_lessons": int(ce_overdue or 0),
        "training_display_label": display,
        "assigned_program_ids": [],
    }


async def _training_fields_for_employee(
    db,
    employee_id: str,
    organization_id: Optional[str],
    fallback: Optional[dict] = None,
) -> dict:
    """Best-effort Academy training summary annotation for team responses."""
    try:
        from academy.service import AcademyService

        service = AcademyService(db)
        summary = await service.get_operator_training_status(
            employee_id, organization_id
        )
        return {
            "training_required": summary["training_required"],
            "qualification_status": summary["qualification_status"],
            "qualification_status_label": summary["qualification_status_label"],
            "qualification_progress_percent": summary["qualification_progress_percent"],
            "qualification_lessons_total": summary["qualification_lessons_total"],
            "qualification_lessons_completed": summary["qualification_lessons_completed"],
            "training_qualified_at": summary["qualified_at"],
            "requalification_required": summary["requalification_required"],
            "awaiting_configuration": summary["awaiting_configuration"],
            "restricted": summary["restricted"],
            "compliance_status": summary["compliance_status"],
            "compliance_status_label": summary["compliance_status_label"],
            "ce_outstanding_lessons": summary["ce_outstanding_lessons"],
            "ce_overdue_lessons": summary["ce_overdue_lessons"],
            "training_display_label": summary["training_display_label"],
            "assigned_program_ids": [p["id"] for p in summary.get("programs", [])],
        }
    except Exception:
        return fallback or _default_training_fields()


class AdminService:
    """Service class for team-management database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def _validate_manager(
        self,
        conn: asyncpg.Connection,
        manager_id: str,
        operator_id: str,
        organization_id: Optional[str],
    ) -> dict:
        """
        Validate a manager assignment and return the manager's operator row.

        Raises ValueError (surfaced as 422 by the router) when the target
        operator does not exist, is in another organization, is the operator
        being edited themselves, lacks the manager/admin role, or is inactive.
        """
        row = await conn.fetchrow(
            """
            SELECT id, first_name, last_name, username, role, is_active, organization_id
            FROM operators
            WHERE id = $1 AND deleted_at IS NULL
            """,
            manager_id,
        )
        if not row:
            raise ValueError("Assigned manager does not exist.")
        if row["organization_id"] != organization_id:
            raise ValueError("Assigned manager must be in the same organization.")
        if row["id"] == operator_id:
            raise ValueError("An operator cannot manage themselves.")
        if row["role"] not in ("manager", "admin"):
            raise ValueError("Assigned manager must have the manager or admin role.")
        if not row["is_active"]:
            raise ValueError("Assigned manager must be an active account.")
        return dict(row)

    async def _check_no_cycle(self, conn: asyncpg.Connection, operator_id: str, manager_id: str) -> None:
        """
        Reject circular management chains.

        Walking up the manager chain from the new manager must never reach the
        operator being edited (a cycle exists iff the operator is an ancestor
        of the new manager). The depth cap guards against corrupt data; 100
        levels is far beyond any realistic org tree.
        """
        current = manager_id
        depth = 0
        while current and current != operator_id and depth < 100:
            row = await conn.fetchrow(
                "SELECT manager_id FROM operators WHERE id = $1 AND deleted_at IS NULL",
                current,
            )
            current = row["manager_id"] if row else None
            depth += 1
        if current == operator_id:
            raise ValueError("Assigning this manager would create a circular management chain.")

    async def list_employees(self, organization_id: Optional[str]) -> list[dict]:
        """
        List all operators in the admin's organization, each annotated with
        the campaign lists they currently have claimed and the display name of
        their assigned manager (LEFT JOIN on the self-referencing manager_id).

        Phase 5F.1A: organization_id is required; a missing/NULL scope can no
        longer widen the listing to every organization.
        """
        organization_id = require_organization_id(organization_id, context="list_employees")
        rows = await self.db.fetch(
            """
            SELECT o.id, o.username, o.email, o.first_name, o.last_name, o.role,
                   o.organization_id,
                   o.is_active, o.prospect_dialer_access, o.agent_dialer_access,
                   o.buyer_dialer_access, o.receives_inbound_calls,
                   o.can_send_draft_offers, o.can_send_official_offers,
                   o.can_manage_dispositions, o.can_prepare_buyer_marketing,
                   o.can_approve_buyer_marketing, o.can_coordinate_transactions,
                   o.created_at, o.manager_id,
                   o.training_required, o.training_qualified_at,
                   o.training_requalification_required,
                   o.primary_department,
                   TRIM(COALESCE(m.first_name, '') || ' ' || COALESCE(m.last_name, '')) AS manager_name
            FROM operators o
            LEFT JOIN operators m ON m.id = o.manager_id
            WHERE o.deleted_at IS NULL
              AND o.organization_id = $1
            ORDER BY o.created_at ASC
            """,
            organization_id,
        )
        affiliations = await _load_affiliations(
            self.db, [row["id"] for row in rows]
        )

        claim_rows = await self.db.fetch(
            """
            SELECT cl.id, cl.name, cl.list_type, cl.claimed_by_user_id
            FROM campaign_lists cl
            WHERE cl.claimed_by_user_id IS NOT NULL
              AND cl.deleted_at IS NULL
            """
        )
        claims_by_user: dict[str, list[dict]] = {}
        for claim in claim_rows:
            claims_by_user.setdefault(claim["claimed_by_user_id"], []).append(
                {
                    "id": claim["id"],
                    "name": claim["name"],
                    "list_type": claim["list_type"] or "PROSPECT",
                }
            )

        employees = []
        for row in rows:
            emp = dict(row)
            training = await _training_fields_for_employee(
                self.db,
                emp["id"],
                emp.get("organization_id", organization_id),
                fallback=_default_training_fields(
                    training_required=bool(emp.get("training_required", 0)),
                    qualified_at=emp.get("training_qualified_at"),
                    requalification_required=bool(
                        emp.get("training_requalification_required", 0)
                    ),
                ),
            )
            employees.append(
                {
                    "id": emp["id"],
                    "first_name": emp.get("first_name"),
                    "last_name": emp.get("last_name"),
                    "display_name": _display_name(emp),
                    "email": emp.get("email"),
                    "username": emp["username"],
                    "role": emp.get("role") or "admin",
                    "is_active": bool(emp.get("is_active", 1)),
                    "prospect_dialer_access": bool(emp.get("prospect_dialer_access", 1)),
                    "agent_dialer_access": bool(emp.get("agent_dialer_access", 1)),
                    "buyer_dialer_access": bool(emp.get("buyer_dialer_access", 0)),
                    "receives_inbound_calls": bool(emp.get("receives_inbound_calls", 1)),
                    "can_send_draft_offers": bool(emp.get("can_send_draft_offers", 0)),
                    "can_send_official_offers": bool(emp.get("can_send_official_offers", 0)),
                    "can_manage_dispositions": bool(emp.get("can_manage_dispositions", 0)),
                    "can_prepare_buyer_marketing": bool(emp.get("can_prepare_buyer_marketing", 0)),
                    "can_approve_buyer_marketing": bool(emp.get("can_approve_buyer_marketing", 0)),
                    "can_coordinate_transactions": bool(emp.get("can_coordinate_transactions", 0)),
                    "manager_id": emp.get("manager_id"),
                    "manager_name": emp.get("manager_name") or None,
                    "claimed_lists": claims_by_user.get(emp["id"], []),
                    "created_at": emp["created_at"],
                    **_affiliation_payload(
                        emp.get("primary_department"),
                        affiliations.get(emp["id"], {}).get("departments", []),
                        affiliations.get(emp["id"], {}).get("responsibilities", []),
                    ),
                    **training,
                }
            )
        return employees

    async def create_employee(
        self,
        organization_id: Optional[str],
        first_name: str,
        last_name: str,
        email: str,
        password: str,
        role: str,
        prospect_dialer_access: bool,
        agent_dialer_access: bool,
        manager_id: Optional[str] = None,
        buyer_dialer_access: bool = False,
        can_send_draft_offers: bool = False,
        can_send_official_offers: bool = False,
        can_manage_dispositions: bool = False,
        can_prepare_buyer_marketing: bool = False,
        can_approve_buyer_marketing: bool = False,
        can_coordinate_transactions: bool = False,
        created_by_operator_id: Optional[str] = None,
        created_by_username: Optional[str] = None,
        program_ids: Optional[list[str]] = None,
        primary_department: Optional[str] = None,
        additional_departments: Optional[list[str]] = None,
        responsibility_preset: Optional[str] = None,
        responsibilities: Optional[list[str]] = None,
    ) -> dict:
        """Create an employee account in the admin's organization."""
        organization_id = require_organization_id(organization_id, context="create_employee")
        email = email.strip().lower()

        if not EMAIL_RE.match(email):
            raise ValueError("A valid email address is required.")
        if role not in VALID_ROLES:
            raise ValueError("Role must be admin, manager, or employee.")

        resolved_primary, resolved_departments, resolved_responsibilities = (
            _resolve_affiliation_update(
                existing_primary=None,
                existing_departments=[],
                existing_responsibilities=[],
                primary_department=primary_department,
                primary_department_set=primary_department is not None,
                additional_departments=additional_departments,
                responsibilities=responsibilities,
                responsibility_preset=responsibility_preset,
                confirm_preset_change=True,
                require_primary=True,
            )
        )

        existing = await self.db.fetchval(
            """
            SELECT id FROM operators
            WHERE (LOWER(username) = LOWER($1) OR LOWER(email) = LOWER($1))
              AND deleted_at IS NULL
            """,
            email,
        )
        if existing:
            raise EmailTakenError(email)

        operator_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        # bcrypt hashing is ~100 ms CPU — off the event loop (AGENTS.md).
        password_hash = await anyio.to_thread.run_sync(AuthService.hash_password, password)

        # A new operator has no subordinates yet, so a cycle is impossible —
        # only existence/org/role/active checks apply on create.
        manager_name = None
        if manager_id:
            manager = await self._validate_manager(self.db, manager_id, operator_id, organization_id)
            manager_name = _display_name(manager)

        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO operators (
                        id, username, password_hash, created_at, deleted_at,
                        email, first_name, last_name, role, organization_id,
                        is_active, prospect_dialer_access, agent_dialer_access,
                        manager_id, buyer_dialer_access,
                        can_send_draft_offers, can_send_official_offers,
                        training_required, primary_department,
                        can_manage_dispositions, can_prepare_buyer_marketing,
                        can_approve_buyer_marketing, can_coordinate_transactions
                    )
                    VALUES ($1, $2, $3, $4, NULL,
                            $5, $6, $7, $8, $9,
                            1, $10, $11, $12, $13, $14, $15,
                            CASE WHEN $8 = 'admin' THEN 0 ELSE 1 END, $16,
                            $17, $18, $19, $20)
                    """,
                    operator_id, email, password_hash, now,
                    email, first_name.strip(), last_name.strip(), role, organization_id,
                    1 if prospect_dialer_access else 0,
                    1 if agent_dialer_access else 0,
                    manager_id,
                    1 if buyer_dialer_access else 0,
                    1 if can_send_draft_offers else 0,
                    1 if can_send_official_offers else 0,
                    resolved_primary,
                    1 if can_manage_dispositions else 0,
                    1 if can_prepare_buyer_marketing else 0,
                    1 if can_approve_buyer_marketing else 0,
                    1 if can_coordinate_transactions else 0,
                )
                await _save_affiliations(
                    conn,
                    operator_id,
                    resolved_primary,
                    resolved_departments,
                    resolved_responsibilities,
                    now,
                    organization_id=organization_id,
                    changed_by_operator_id=created_by_operator_id,
                    change_source="employee_create",
                )
                if program_ids:
                    # New employee accounts are enrolled in mandatory training
                    # with the admin-selected programs. The Academy service
                    # owns enrollment rows and qualification state.
                    from academy.service import AcademyService

                    await AcademyService(conn).admin_set_enrollments(
                        operator_id,
                        organization_id,
                        list(program_ids),
                        training_required=True,
                        assigned_by_operator_id=created_by_operator_id,
                    )
                await _record_admin_audit(
                    conn,
                    organization_id=organization_id,
                    actor_operator_id=created_by_operator_id,
                    actor_username=created_by_username,
                    target_operator_id=operator_id,
                    target_username=email,
                    action="employee.created",
                    changes={
                        "role": role,
                        "is_active": True,
                        "prospect_dialer_access": bool(prospect_dialer_access),
                        "agent_dialer_access": bool(agent_dialer_access),
                        "buyer_dialer_access": bool(buyer_dialer_access),
                        "can_send_draft_offers": bool(can_send_draft_offers),
                        "can_send_official_offers": bool(can_send_official_offers),
                        "can_manage_dispositions": bool(can_manage_dispositions),
                        "can_prepare_buyer_marketing": bool(can_prepare_buyer_marketing),
                        "can_approve_buyer_marketing": bool(can_approve_buyer_marketing),
                        "can_coordinate_transactions": bool(can_coordinate_transactions),
                        "manager_id": manager_id,
                        "receives_inbound_calls": True,
                        "training_required": role != "admin",
                        "program_ids": list(program_ids or []),
                        "primary_department": resolved_primary,
                        "departments": resolved_departments,
                        "responsibilities": resolved_responsibilities,
                    },
                )

        # In-app notification (best-effort): the org learns a new team member
        # joined. Optional tier — each operator controls it for themselves.
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(
                event_type="team.employee_created",
                organization_id=organization_id,
                title="New team member",
                body=f"{first_name.strip()} {last_name.strip()} joined as {role}.",
                entity_type="operator",
                entity_id=operator_id,
                link="/admin/team",
            )
        except Exception:
            logger.exception(
                "team.employee_created notification emit failed for operator %s (best-effort)",
                operator_id,
            )

        training_required_default = role != "admin"
        training_fields = await _training_fields_for_employee(
            self.db,
            operator_id,
            organization_id,
            fallback=_default_training_fields(
                training_required=training_required_default,
                qualified_at=None,
                requalification_required=False,
            ),
        )
        return {
            "id": operator_id,
            "first_name": first_name.strip(),
            "last_name": last_name.strip(),
            "display_name": f"{first_name.strip()} {last_name.strip()}".strip(),
            "email": email,
            "username": email,
            "role": role,
            "is_active": True,
            "prospect_dialer_access": prospect_dialer_access,
            "agent_dialer_access": agent_dialer_access,
            "buyer_dialer_access": bool(buyer_dialer_access),
            "receives_inbound_calls": True,
            "can_send_draft_offers": bool(can_send_draft_offers),
            "can_send_official_offers": bool(can_send_official_offers),
            "can_manage_dispositions": bool(can_manage_dispositions),
            "can_prepare_buyer_marketing": bool(can_prepare_buyer_marketing),
            "can_approve_buyer_marketing": bool(can_approve_buyer_marketing),
            "can_coordinate_transactions": bool(can_coordinate_transactions),
            "manager_id": manager_id,
            "manager_name": manager_name,
            "claimed_lists": [],
            "created_at": now,
            **_affiliation_payload(
                resolved_primary, resolved_departments, resolved_responsibilities
            ),
            **training_fields,
        }

    async def get_deactivation_impact(
        self, employee_id: str, organization_id: Optional[str] = None
    ) -> dict:
        """Counts of relationships/responsibilities that survive deactivation."""
        organization_id = require_organization_id(
            organization_id, context="get_deactivation_impact"
        )
        row = await self.db.fetchrow(
            """
            SELECT id FROM operators
            WHERE id = $1 AND deleted_at IS NULL
              AND organization_id = $2
            """,
            employee_id,
            organization_id,
        )
        if not row:
            raise EmployeeNotFoundError(employee_id)
        counts = {
            "owned_agents": 0,
            "owned_buyers": 0,
            "assigned_leads": 0,
            "assigned_prospects": 0,
            "outstanding_follow_ups": 0,
            "assigned_conversations": 0,
        }
        try:
            counts["owned_agents"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM agents WHERE owner_operator_id = $1 "
                    "AND deleted_at IS NULL",
                    employee_id,
                )
                or 0
            )
            counts["owned_buyers"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM buyers WHERE assigned_representative_id = $1 "
                    "AND deleted_at IS NULL",
                    employee_id,
                )
                or 0
            )
            counts["assigned_leads"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE assigned_representative_id = $1 "
                    "AND deleted_at IS NULL",
                    employee_id,
                )
                or 0
            )
            counts["assigned_prospects"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM leads WHERE assigned_representative_id = $1 "
                    "AND deleted_at IS NULL AND kanban_stage = 'Prospect'",
                    employee_id,
                )
                or 0
            )
            counts["outstanding_follow_ups"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM events WHERE assigned_operator_id = $1 "
                    "AND status = 'Pending' AND deleted_at IS NULL",
                    employee_id,
                )
                or 0
            )
        except Exception:
            pass
        try:
            counts["assigned_conversations"] = int(
                await self.db.fetchval(
                    "SELECT COUNT(*) FROM sms_conversations "
                    "WHERE assigned_operator_id = $1 AND deleted_at IS NULL",
                    employee_id,
                )
                or 0
            )
        except Exception:
            pass
        return {"employee_id": employee_id, **counts}

    async def update_employee(
        self,
        organization_id: Optional[str],
        employee_id: str,
        requesting_admin_id: str,
        is_active: Optional[bool] = None,
        role: Optional[str] = None,
        prospect_dialer_access: Optional[bool] = None,
        agent_dialer_access: Optional[bool] = None,
        buyer_dialer_access: Optional[bool] = None,
        can_send_draft_offers: Optional[bool] = None,
        can_send_official_offers: Optional[bool] = None,
        can_manage_dispositions: Optional[bool] = None,
        can_prepare_buyer_marketing: Optional[bool] = None,
        can_approve_buyer_marketing: Optional[bool] = None,
        can_coordinate_transactions: Optional[bool] = None,
        receives_inbound_calls: Optional[bool] = None,
        manager_id: Optional[str] = None,
        manager_id_set: bool = False,
        return_untouched_allocations: bool = False,
        requesting_admin_username: Optional[str] = None,
        program_ids: Optional[list[str]] = None,
        training_required: Optional[bool] = None,
        require_requalification: Optional[bool] = None,
        primary_department: Optional[str] = None,
        primary_department_set: bool = False,
        additional_departments: Optional[list[str]] = None,
        responsibility_preset: Optional[str] = None,
        responsibilities: Optional[list[str]] = None,
        confirm_preset_change: bool = False,
    ) -> dict:
        """
        Update an employee's activation state, role, scopes, or manager.
        Deactivation instantly revokes access (enforced per-request in
        core.deps.get_current_user) and releases all of the employee's
        claimed lists so nothing stays locked.

        manager_id follows clear-vs-ignore semantics: pass manager_id_set=True
        with manager_id=None to clear the assignment, or omit the flag entirely
        to leave it untouched.
        """
        organization_id = require_organization_id(organization_id, context="update_employee")
        if role is not None and role not in VALID_ROLES:
            raise ValueError("Role must be admin, manager, or employee.")

        if is_active is False and employee_id == requesting_admin_id:
            raise SelfModificationError()

        if return_untouched_allocations and is_active is False:
            # Phase 3D: explicitly approved return of untouched allocations
            # before the account becomes inactive. Worked/established contacts
            # stay owned for deliberate manager reassignment.
            try:
                from inventory.service import InventoryService

                await InventoryService(self.db).return_untouched_for_operator(
                    current_user={
                        "operator_id": requesting_admin_id,
                        "role": "admin",
                        "organization_id": organization_id,
                    },
                    operator_id=employee_id,
                    reason="Returned untouched during employee deactivation",
                )
            except Exception:
                pass

        released_sms_conversations: list[dict] = []
        async with self.db.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT o.id, o.username, o.email, o.first_name, o.last_name,
                           o.role, o.organization_id,
                           o.is_active, o.prospect_dialer_access,
                           o.agent_dialer_access, o.buyer_dialer_access,
                           o.receives_inbound_calls,
                           o.can_send_draft_offers, o.can_send_official_offers,
                           o.can_manage_dispositions, o.can_prepare_buyer_marketing,
                           o.can_approve_buyer_marketing, o.can_coordinate_transactions,
                           o.created_at, o.manager_id,
                           o.primary_department,
                           TRIM(COALESCE(m.first_name, '') || ' ' || COALESCE(m.last_name, '')) AS manager_name
                    FROM operators o
                    LEFT JOIN operators m ON m.id = o.manager_id
                    WHERE o.id = $1 AND o.deleted_at IS NULL
                      AND o.organization_id = $2
                    """,
                    employee_id, organization_id,
                )
                if not row:
                    raise EmployeeNotFoundError(employee_id)

                emp = dict(row)
                existing_affiliations = await _load_affiliations(
                    conn, [employee_id]
                )
                existing_depts = existing_affiliations.get(employee_id, {}).get(
                    "departments", []
                ) or ([emp.get("primary_department")] if emp.get("primary_department") else [])
                existing_resps = existing_affiliations.get(employee_id, {}).get(
                    "responsibilities", []
                )
                affiliations_provided = (
                    primary_department_set
                    or additional_departments is not None
                    or responsibility_preset is not None
                    or responsibilities is not None
                )
                resolved_primary = emp.get("primary_department")
                resolved_depts = list(existing_depts)
                resolved_resps = list(existing_resps)
                if affiliations_provided:
                    resolved_primary, resolved_depts, resolved_resps = (
                        _resolve_affiliation_update(
                            existing_primary=emp.get("primary_department"),
                            existing_departments=existing_depts,
                            existing_responsibilities=existing_resps,
                            primary_department=primary_department,
                            primary_department_set=primary_department_set,
                            additional_departments=additional_departments,
                            responsibilities=responsibilities,
                            responsibility_preset=responsibility_preset,
                            confirm_preset_change=confirm_preset_change,
                            require_primary=False,
                        )
                    )

                new_is_active = emp["is_active"] if is_active is None else (1 if is_active else 0)
                new_role = role if role is not None else (emp.get("role") or "admin")
                new_prospect = (
                    emp["prospect_dialer_access"] if prospect_dialer_access is None
                    else (1 if prospect_dialer_access else 0)
                )
                new_agent = (
                    emp["agent_dialer_access"] if agent_dialer_access is None
                    else (1 if agent_dialer_access else 0)
                )
                new_buyer = (
                    int(emp.get("buyer_dialer_access", 0)) if buyer_dialer_access is None
                    else (1 if buyer_dialer_access else 0)
                )
                new_receives_calls = (
                    emp.get("receives_inbound_calls", 1) if receives_inbound_calls is None
                    else (1 if receives_inbound_calls else 0)
                )
                new_draft_offers = (
                    int(emp.get("can_send_draft_offers", 0)) if can_send_draft_offers is None
                    else (1 if can_send_draft_offers else 0)
                )
                new_official_offers = (
                    int(emp.get("can_send_official_offers", 0)) if can_send_official_offers is None
                    else (1 if can_send_official_offers else 0)
                )
                new_manage_dispositions = (
                    int(emp.get("can_manage_dispositions", 0)) if can_manage_dispositions is None
                    else (1 if can_manage_dispositions else 0)
                )
                new_prepare_marketing = (
                    int(emp.get("can_prepare_buyer_marketing", 0)) if can_prepare_buyer_marketing is None
                    else (1 if can_prepare_buyer_marketing else 0)
                )
                new_approve_marketing = (
                    int(emp.get("can_approve_buyer_marketing", 0)) if can_approve_buyer_marketing is None
                    else (1 if can_approve_buyer_marketing else 0)
                )
                new_coordinate_transactions = (
                    int(emp.get("can_coordinate_transactions", 0)) if can_coordinate_transactions is None
                    else (1 if can_coordinate_transactions else 0)
                )

                # Manager reassignment: validate the target (existence, org,
                # role, active, no self-management) and reject any chain that
                # would loop back to this operator.
                new_manager_id = emp.get("manager_id")
                new_manager_name = emp.get("manager_name") or None
                if manager_id_set:
                    if manager_id is None:
                        new_manager_id = None
                        new_manager_name = None
                    else:
                        manager = await self._validate_manager(
                            conn, manager_id, employee_id, organization_id
                        )
                        await self._check_no_cycle(conn, employee_id, manager_id)
                        new_manager_id = manager_id
                        new_manager_name = _display_name(manager)

                # Prevent locking the organization out of administrative
                # access: demoting or deactivating an active admin requires at
                # least one other active admin in the same organization.
                old_role = emp.get("role") or "admin"
                old_is_active = bool(emp.get("is_active"))
                loses_admin = (
                    old_role == "admin"
                    and old_is_active
                    and (new_role != "admin" or not new_is_active)
                )
                if loses_admin:
                    other_admins = await conn.fetchval(
                        """
                        SELECT COUNT(*) FROM operators
                        WHERE role = 'admin'
                          AND is_active = 1
                          AND deleted_at IS NULL
                          AND id <> $1
                          AND organization_id = $2
                        """,
                        employee_id,
                        emp.get("organization_id") or organization_id,
                    )
                    if not other_admins:
                        raise LastAdminError()

                await conn.execute(
                    """
                    UPDATE operators
                    SET is_active = $1, role = $2,
                        prospect_dialer_access = $3, agent_dialer_access = $4,
                        buyer_dialer_access = $5,
                        receives_inbound_calls = $6, manager_id = $7,
                        primary_department = $9,
                        can_send_draft_offers = $10,
                        can_send_official_offers = $11,
                        can_manage_dispositions = $12,
                        can_prepare_buyer_marketing = $13,
                        can_approve_buyer_marketing = $14,
                        can_coordinate_transactions = $15
                    WHERE id = $8
                    """,
                    new_is_active, new_role, new_prospect, new_agent, new_buyer,
                    new_receives_calls, new_manager_id, employee_id, resolved_primary,
                    new_draft_offers, new_official_offers,
                    new_manage_dispositions, new_prepare_marketing,
                    new_approve_marketing, new_coordinate_transactions,
                )
                if affiliations_provided:
                    now_iso = datetime.now(timezone.utc).isoformat()
                    await _save_affiliations(
                        conn,
                        employee_id,
                        resolved_primary,
                        resolved_depts,
                        resolved_resps,
                        now_iso,
                        organization_id=emp.get("organization_id") or organization_id,
                        changed_by_operator_id=requesting_admin_id,
                        change_source="admin_update",
                    )
                    audit_changes_affiliations = {
                        "primary_department": {
                            "from": emp.get("primary_department"),
                            "to": resolved_primary,
                        },
                        "departments": {
                            "from": existing_depts,
                            "to": resolved_depts,
                        },
                        "responsibilities": {
                            "from": existing_resps,
                            "to": resolved_resps,
                        },
                    }
                else:
                    audit_changes_affiliations = {}

                # Audit trail (Task 0.8 §13): record only actual changes to
                # role, scopes, activation, manager assignment or call routing.
                audit_changes: dict[str, dict] = {}
                previous_values = {
                    "role": old_role,
                    "is_active": old_is_active,
                    "prospect_dialer_access": bool(emp.get("prospect_dialer_access", 0)),
                    "agent_dialer_access": bool(emp.get("agent_dialer_access", 0)),
                    "buyer_dialer_access": bool(emp.get("buyer_dialer_access", 0)),
                    "can_send_draft_offers": bool(emp.get("can_send_draft_offers", 0)),
                    "can_send_official_offers": bool(emp.get("can_send_official_offers", 0)),
                    "can_manage_dispositions": bool(emp.get("can_manage_dispositions", 0)),
                    "can_prepare_buyer_marketing": bool(emp.get("can_prepare_buyer_marketing", 0)),
                    "can_approve_buyer_marketing": bool(emp.get("can_approve_buyer_marketing", 0)),
                    "can_coordinate_transactions": bool(emp.get("can_coordinate_transactions", 0)),
                    "manager_id": emp.get("manager_id"),
                    "receives_inbound_calls": bool(emp.get("receives_inbound_calls", 1)),
                }
                updated_values = {
                    "role": new_role,
                    "is_active": bool(new_is_active),
                    "prospect_dialer_access": bool(new_prospect),
                    "agent_dialer_access": bool(new_agent),
                    "buyer_dialer_access": bool(new_buyer),
                    "can_send_draft_offers": bool(new_draft_offers),
                    "can_send_official_offers": bool(new_official_offers),
                    "can_manage_dispositions": bool(new_manage_dispositions),
                    "can_prepare_buyer_marketing": bool(new_prepare_marketing),
                    "can_approve_buyer_marketing": bool(new_approve_marketing),
                    "can_coordinate_transactions": bool(new_coordinate_transactions),
                    "manager_id": new_manager_id,
                    "receives_inbound_calls": bool(new_receives_calls),
                }
                for field in AUDITED_EMPLOYEE_FIELDS:
                    if previous_values[field] != updated_values[field]:
                        audit_changes[field] = {
                            "from": previous_values[field],
                            "to": updated_values[field],
                        }
                audit_changes.update(audit_changes_affiliations)
                if audit_changes:
                    await _record_admin_audit(
                        conn,
                        organization_id=emp.get("organization_id"),
                        actor_operator_id=requesting_admin_id,
                        actor_username=requesting_admin_username,
                        target_operator_id=emp["id"],
                        target_username=emp.get("username"),
                        action="employee.updated",
                        changes=audit_changes,
                    )

                # A deactivated caller must never keep lists locked.
                deactivated = not new_is_active and old_is_active
                if deactivated:
                    await ListClaimService(self.db).release_all_for_operator(conn, employee_id)
                    # Phase 2C: outstanding callback responsibility must not be
                    # stranded on a deactivated account. Release obligations to
                    # the queue, preserve any scheduled commitment/event, and
                    # alert management that reassignment is required.
                    from callbacks.service import CallbackService

                    try:
                        await CallbackService(conn).release_callbacks_for_deactivated_operator(
                            operator_id=employee_id,
                            organization_id=emp.get("organization_id"),
                            actor_id=requesting_admin_id,
                            actor_username=requesting_admin_username,
                        )
                    except (NotImplementedError, AssertionError):
                        # Unit-test fake DBs without callback tables; real DBs
                        # always execute the release (even during rollback so
                        # existing migrated obligations are never stranded).
                        pass
                    # Phase 2E: release explicit SMS conversation assignments;
                    # effective responsibility falls back to an active
                    # relationship owner or the shared unassigned queue.
                    try:
                        from sms.assignment import (
                            release_conversations_for_deactivated_operator,
                        )

                        released_sms_conversations = (
                            await release_conversations_for_deactivated_operator(
                                conn,
                                operator_id=employee_id,
                                organization_id=emp.get("organization_id") or organization_id,
                                actor_operator_id=requesting_admin_id,
                            )
                        )
                    except (NotImplementedError, AssertionError):
                        released_sms_conversations = []
                    # Safely release unused contact reservations while
                    # protecting genuinely in-progress calls (reservation has a
                    # call_sid tied to an active call session).
                    try:
                        await conn.execute(
                            """
                            UPDATE contact_reservations cr
                            SET status = 'released',
                                released_at = $1,
                                release_reason = 'operator_deactivated'
                            WHERE cr.operator_id = $2
                              AND cr.status = 'active'
                              AND cr.initiation_call_sid IS NULL
                              AND (
                                  cr.call_sid IS NULL
                                  OR NOT EXISTS (
                                      SELECT 1 FROM active_call_sessions acs
                                      WHERE acs.status = 'active'
                                        AND acs.deleted_at IS NULL
                                        AND acs.agent_call_sid = cr.call_sid
                                  )
                              )
                            """,
                            datetime.now(timezone.utc).isoformat(),
                            employee_id,
                        )
                    except Exception:
                        logger.debug(
                            "reservation release on deactivation failed",
                            exc_info=True,
                        )

                claim_rows = await conn.fetch(
                    """
                    SELECT id, name, list_type FROM campaign_lists
                    WHERE claimed_by_user_id = $1
                      AND deleted_at IS NULL
                    """,
                    employee_id,
                )

        if released_sms_conversations:
            try:
                from sms.assignment import (
                    notify_management_of_released_conversations,
                )

                await notify_management_of_released_conversations(
                    self.db,
                    released=released_sms_conversations,
                    organization_id=emp.get("organization_id") or organization_id,
                )
            except Exception:
                logger.exception(
                    "SMS reassignment notification emit failed for operator %s (best-effort)",
                    employee_id,
                )

        # In-app notification (best-effort): the affected operator learns
        # their reporting line changed. Optional tier, per-user control.
        if manager_id_set and new_manager_id != emp.get("manager_id"):
            try:
                from notifications.service import NotificationService

                await NotificationService(self.db).emit(
                    event_type="team.manager_changed",
                    organization_id=organization_id,
                    title="Your reporting line changed",
                    body=(
                        f"Your manager was updated to "
                        f"{new_manager_name or 'no manager (unassigned)'}."
                    ),
                    entity_type="operator",
                    entity_id=employee_id,
                    recipient_operator_ids=[employee_id],
                    link="/settings",
                )
            except Exception:
                logger.exception(
                    "team.manager_changed notification emit failed for operator %s (best-effort)",
                    employee_id,
                )

        if program_ids is not None or training_required is not None:
            from academy.service import AcademyError, AcademyService

            try:
                await AcademyService(self.db).admin_set_enrollments(
                    employee_id,
                    emp.get("organization_id") or organization_id,
                    list(program_ids or []),
                    training_required=training_required,
                    assigned_by_operator_id=requesting_admin_id,
                )
            except AcademyError as exc:
                raise ValueError(str(exc))
        if require_requalification:
            from academy.service import AcademyError, AcademyService

            try:
                await AcademyService(self.db).admin_require_requalification(
                    employee_id,
                    emp.get("organization_id") or organization_id,
                    note="Requalification required by administrator.",
                    actor_operator_id=requesting_admin_id,
                    confirm=True,
                )
            except AcademyError as exc:
                raise ValueError(str(exc))

        training_fields = await _training_fields_for_employee(
            self.db,
            employee_id,
            emp.get("organization_id") or organization_id,
            fallback=_default_training_fields(
                training_required=bool(emp.get("training_required", 0)),
                qualified_at=emp.get("training_qualified_at"),
                requalification_required=bool(
                    emp.get("training_requalification_required", 0)
                ),
            ),
        )

        return {
            "id": emp["id"],
            "first_name": emp.get("first_name"),
            "last_name": emp.get("last_name"),
            "display_name": _display_name(emp),
            "email": emp.get("email"),
            "username": emp["username"],
            "role": new_role,
            "is_active": bool(new_is_active),
            "prospect_dialer_access": bool(new_prospect),
            "agent_dialer_access": bool(new_agent),
            "buyer_dialer_access": bool(new_buyer),
            "receives_inbound_calls": bool(new_receives_calls),
            "can_send_draft_offers": bool(new_draft_offers),
            "can_send_official_offers": bool(new_official_offers),
            "can_manage_dispositions": bool(new_manage_dispositions),
            "can_prepare_buyer_marketing": bool(new_prepare_marketing),
            "can_approve_buyer_marketing": bool(new_approve_marketing),
            "can_coordinate_transactions": bool(new_coordinate_transactions),
            "manager_id": new_manager_id,
            "manager_name": new_manager_name,
            "claimed_lists": [
                {"id": c["id"], "name": c["name"], "list_type": c["list_type"] or "PROSPECT"}
                for c in claim_rows
            ],
            "created_at": emp["created_at"],
            **_affiliation_payload(
                resolved_primary, resolved_depts, resolved_resps
            ),
            **training_fields,
        }

    # ── Administrative audit trail (Task 0.8 §13) ────────────────────────────

    async def list_audit_log(
        self,
        organization_id: Optional[str],
        target_operator_id: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict]:
        """Return recent administrative access changes, newest first.

        Phase 5F.1A: org-scoped for every organization administrator; a
        missing/NULL organization is rejected rather than returning audit
        entries for every organization.
        """
        organization_id = require_organization_id(organization_id, context="list_audit_log")
        safe_limit = min(max(1, int(limit or 100)), 200)
        rows = await self.db.fetch(
            """
            SELECT id, organization_id, actor_operator_id, actor_username,
                   target_operator_id, target_username, action, changes, created_at
            FROM admin_audit_log
            WHERE organization_id = $1
              AND ($2::TEXT IS NULL OR target_operator_id = $2)
            ORDER BY created_at DESC
            LIMIT $3
            """,
            organization_id,
            target_operator_id,
            safe_limit,
        )
        entries = []
        for row in rows:
            entry = dict(row)
            raw_changes = entry.get("changes")
            if isinstance(raw_changes, str):
                try:
                    entry["changes"] = json.loads(raw_changes)
                except (TypeError, ValueError):
                    entry["changes"] = {}
            elif raw_changes is None:
                entry["changes"] = {}
            entries.append(entry)
        return entries

    # ── Organization telephony settings ──────────────────────────────────────
    # Phase 5F.1A: authenticated admins always carry a validated live
    # organization, so this resolves to that org. The DEFAULT_ORG_ID fallback
    # is retained only for legacy internal callers until the settings data
    # plan (Phase 5F.1B schema hardening) replaces org-less records; it is not
    # an authorization path for NULL-org identities (blocked at the boundary).

    @staticmethod
    def _settings_org(organization_id: Optional[str]) -> str:
        return organization_id or DEFAULT_ORG_ID

    async def get_org_settings(self, organization_id: Optional[str]) -> dict:
        """
        Return the organization's telephony settings (recording + voicemail
        drop) plus the Meta lead SMS alert numbers. A missing org row defaults
        to the pre-toggle behavior: recording enabled, auto-TTS voicemail
        enabled with the default script, and no SMS alerts.
        """
        row = await self.db.fetchrow(
            """
            SELECT call_recordings_enabled, auto_tts_voicemail_enabled,
                   voicemail_tts_message, facebook_lead_sms_numbers,
                   offline_forward_number
            FROM organizations WHERE id = $1
            """,
            self._settings_org(organization_id),
        )
        if not row:
            return {
                "call_recordings_enabled": True,
                "auto_tts_voicemail_enabled": True,
                "voicemail_tts_message": DEFAULT_VOICEMAIL_TTS_MESSAGE,
                "facebook_lead_sms_numbers": [],
                "offline_forward_number": "",
            }
        # Defensive normalization at the boundary: a blank/missing stored
        # script falls back to the default rather than sending empty TTS.
        message = (row["voicemail_tts_message"] or "").strip() or DEFAULT_VOICEMAIL_TTS_MESSAGE
        return {
            "call_recordings_enabled": bool(row["call_recordings_enabled"]),
            "auto_tts_voicemail_enabled": bool(row["auto_tts_voicemail_enabled"]),
            "voicemail_tts_message": message,
            "facebook_lead_sms_numbers": parse_sms_numbers(
                row["facebook_lead_sms_numbers"]
            ),
            "offline_forward_number": (row["offline_forward_number"] or "").strip(),
        }

    async def update_org_settings(
        self,
        organization_id: Optional[str],
        call_recordings_enabled: Optional[bool] = None,
        auto_tts_voicemail_enabled: Optional[bool] = None,
        voicemail_tts_message: Optional[str] = None,
        facebook_lead_sms_numbers: Optional[list[str]] = None,
        offline_forward_number: Optional[str] = None,
    ) -> dict:
        """
        Persist the organization's telephony and lead-alert settings.

        PATCH semantics: an omitted (None) field is left unchanged, so the
        recording, voicemail, and SMS-alert controls persist independently.
        Upsert keeps the write idempotent for any org row (the default org
        always exists via migration 003's backfill; a fallback row is created
        only in the impossible case it does not). Returns the full, re-read
        settings so callers always see the effective values (including
        defaults).
        """
        org_id = self._settings_org(organization_id)
        now = datetime.now(timezone.utc).isoformat()

        def _bit(value: Optional[bool]) -> Optional[int]:
            return None if value is None else (1 if value else 0)

        # A whitespace-only script is treated as "no change" rather than
        # persisting a blank TTS message the caller did not intend.
        message = voicemail_tts_message.strip() if voicemail_tts_message is not None else None
        if message == "":
            message = None

        # Numbers are stored as a JSON array (migration 041). None means
        # "leave unchanged" (COALESCE); an explicit [] clears the list.
        numbers_json = (
            json.dumps([n.strip() for n in facebook_lead_sms_numbers])
            if facebook_lead_sms_numbers is not None
            else None
        )

        # Offline-forward number: None means "leave unchanged" (COALESCE); an
        # explicit "" clears it (empty strings survive COALESCE, unlike NULL).
        forward_number = (
            offline_forward_number.strip()
            if offline_forward_number is not None
            else None
        )

        await self.db.execute(
            """
            INSERT INTO organizations (
                id, name, is_approved, created_at,
                call_recordings_enabled, auto_tts_voicemail_enabled,
                voicemail_tts_message, facebook_lead_sms_numbers,
                offline_forward_number
            )
            VALUES ($1, $2, 0, $3, COALESCE($4, 1), COALESCE($5, 1), COALESCE($6, $7), COALESCE($8, '[]'), $9)
            ON CONFLICT (id) DO UPDATE SET
                call_recordings_enabled = COALESCE($4, organizations.call_recordings_enabled),
                auto_tts_voicemail_enabled = COALESCE($5, organizations.auto_tts_voicemail_enabled),
                voicemail_tts_message = COALESCE($6, organizations.voicemail_tts_message),
                facebook_lead_sms_numbers = COALESCE($8, organizations.facebook_lead_sms_numbers),
                offline_forward_number = COALESCE($9, organizations.offline_forward_number)
            """,
            org_id, org_id, now,
            _bit(call_recordings_enabled),
            _bit(auto_tts_voicemail_enabled),
            message,
            DEFAULT_VOICEMAIL_TTS_MESSAGE,
            numbers_json,
            forward_number,
        )
        return await self.get_org_settings(organization_id)
