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


# Administrative fields whose changes are recorded in admin_audit_log
# (Task 0.8 §13): roles, dialer scopes, activation, manager assignments and
# inbound-call routing (an access-affecting account setting).
AUDITED_EMPLOYEE_FIELDS: tuple[str, ...] = (
    "role",
    "is_active",
    "prospect_dialer_access",
    "agent_dialer_access",
    "buyer_dialer_access",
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
        """
        rows = await self.db.fetch(
            """
            SELECT o.id, o.username, o.email, o.first_name, o.last_name, o.role,
                   o.organization_id,
                   o.is_active, o.prospect_dialer_access, o.agent_dialer_access,
                   o.buyer_dialer_access, o.receives_inbound_calls,
                   o.created_at, o.manager_id,
                   o.training_required, o.training_qualified_at,
                   o.training_requalification_required,
                   TRIM(COALESCE(m.first_name, '') || ' ' || COALESCE(m.last_name, '')) AS manager_name
            FROM operators o
            LEFT JOIN operators m ON m.id = o.manager_id
            WHERE o.deleted_at IS NULL
              AND ($1::TEXT IS NULL OR o.organization_id = $1)
            ORDER BY o.created_at ASC
            """,
            organization_id,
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
                    "manager_id": emp.get("manager_id"),
                    "manager_name": emp.get("manager_name") or None,
                    "claimed_lists": claims_by_user.get(emp["id"], []),
                    "created_at": emp["created_at"],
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
        created_by_operator_id: Optional[str] = None,
        created_by_username: Optional[str] = None,
        program_ids: Optional[list[str]] = None,
    ) -> dict:
        """Create an employee account in the admin's organization."""
        email = email.strip().lower()

        if not EMAIL_RE.match(email):
            raise ValueError("A valid email address is required.")
        if role not in VALID_ROLES:
            raise ValueError("Role must be admin, manager, or employee.")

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
                        manager_id, buyer_dialer_access, training_required
                    )
                    VALUES ($1, $2, $3, $4, NULL,
                            $5, $6, $7, $8, $9,
                            1, $10, $11, $12, $13,
                            CASE WHEN $8 = 'admin' THEN 0 ELSE 1 END)
                    """,
                    operator_id, email, password_hash, now,
                    email, first_name.strip(), last_name.strip(), role, organization_id,
                    1 if prospect_dialer_access else 0,
                    1 if agent_dialer_access else 0,
                    manager_id,
                    1 if buyer_dialer_access else 0,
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
                        "manager_id": manager_id,
                        "receives_inbound_calls": True,
                        "training_required": role != "admin",
                        "program_ids": list(program_ids or []),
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
            "manager_id": manager_id,
            "manager_name": manager_name,
            "claimed_lists": [],
            "created_at": now,
            **training_fields,
        }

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
        receives_inbound_calls: Optional[bool] = None,
        manager_id: Optional[str] = None,
        manager_id_set: bool = False,
        requesting_admin_username: Optional[str] = None,
        program_ids: Optional[list[str]] = None,
        training_required: Optional[bool] = None,
        require_requalification: Optional[bool] = None,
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
        if role is not None and role not in VALID_ROLES:
            raise ValueError("Role must be admin, manager, or employee.")

        if is_active is False and employee_id == requesting_admin_id:
            raise SelfModificationError()

        async with self.db.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT o.id, o.username, o.email, o.first_name, o.last_name,
                           o.role, o.organization_id,
                           o.is_active, o.prospect_dialer_access,
                           o.agent_dialer_access, o.buyer_dialer_access,
                           o.receives_inbound_calls,
                           o.created_at, o.manager_id,
                           TRIM(COALESCE(m.first_name, '') || ' ' || COALESCE(m.last_name, '')) AS manager_name
                    FROM operators o
                    LEFT JOIN operators m ON m.id = o.manager_id
                    WHERE o.id = $1 AND o.deleted_at IS NULL
                      AND ($2::TEXT IS NULL OR o.organization_id = $2)
                    """,
                    employee_id, organization_id,
                )
                if not row:
                    raise EmployeeNotFoundError(employee_id)

                emp = dict(row)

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
                          AND (
                              ($2::TEXT IS NULL AND organization_id IS NULL)
                              OR organization_id = $2
                          )
                        """,
                        employee_id,
                        emp.get("organization_id"),
                    )
                    if not other_admins:
                        raise LastAdminError()

                await conn.execute(
                    """
                    UPDATE operators
                    SET is_active = $1, role = $2,
                        prospect_dialer_access = $3, agent_dialer_access = $4,
                        buyer_dialer_access = $5,
                        receives_inbound_calls = $6, manager_id = $7
                    WHERE id = $8
                    """,
                    new_is_active, new_role, new_prospect, new_agent, new_buyer,
                    new_receives_calls, new_manager_id, employee_id,
                )

                # Audit trail (Task 0.8 §13): record only actual changes to
                # role, scopes, activation, manager assignment or call routing.
                audit_changes: dict[str, dict] = {}
                previous_values = {
                    "role": old_role,
                    "is_active": old_is_active,
                    "prospect_dialer_access": bool(emp.get("prospect_dialer_access", 0)),
                    "agent_dialer_access": bool(emp.get("agent_dialer_access", 0)),
                    "buyer_dialer_access": bool(emp.get("buyer_dialer_access", 0)),
                    "manager_id": emp.get("manager_id"),
                    "receives_inbound_calls": bool(emp.get("receives_inbound_calls", 1)),
                }
                updated_values = {
                    "role": new_role,
                    "is_active": bool(new_is_active),
                    "prospect_dialer_access": bool(new_prospect),
                    "agent_dialer_access": bool(new_agent),
                    "buyer_dialer_access": bool(new_buyer),
                    "manager_id": new_manager_id,
                    "receives_inbound_calls": bool(new_receives_calls),
                }
                for field in AUDITED_EMPLOYEE_FIELDS:
                    if previous_values[field] != updated_values[field]:
                        audit_changes[field] = {
                            "from": previous_values[field],
                            "to": updated_values[field],
                        }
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
                if not new_is_active:
                    await ListClaimService(self.db).release_all_for_operator(conn, employee_id)

                claim_rows = await conn.fetch(
                    """
                    SELECT id, name, list_type FROM campaign_lists
                    WHERE claimed_by_user_id = $1
                      AND deleted_at IS NULL
                    """,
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
            "manager_id": new_manager_id,
            "manager_name": new_manager_name,
            "claimed_lists": [
                {"id": c["id"], "name": c["name"], "list_type": c["list_type"] or "PROSPECT"}
                for c in claim_rows
            ],
            "created_at": emp["created_at"],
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

        Org-scoped for org admins; platform admins (organization_id NULL) see
        org-less entries only, matching the rest of the admin surface.
        """
        safe_limit = min(max(1, int(limit or 100)), 200)
        rows = await self.db.fetch(
            """
            SELECT id, organization_id, actor_operator_id, actor_username,
                   target_operator_id, target_username, action, changes, created_at
            FROM admin_audit_log
            WHERE ($1::TEXT IS NULL OR organization_id = $1)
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
    # Org-less admins (seeded/legacy platform accounts, migration 003's
    # backfill) read and write the default org's row so the Team-page toggle
    # always has somewhere to live. CallService resolves NULL operator orgs to
    # the same DEFAULT_ORG_ID, keeping both sides consistent.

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
