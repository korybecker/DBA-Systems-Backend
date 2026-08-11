"""
backend/admin/service.py

Service layer for ADMIN team management: employee listing (with currently
claimed lists), employee creation, and account activation/deactivation.
All operations are scoped to the requesting admin's organization.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from auth.service import AuthService
from lists.service import ListClaimService

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
# Mirrors the operators_role_check CHECK constraint (migration 013).
VALID_ROLES = ("admin", "manager", "employee")


class EmailTakenError(Exception):
    """Raised when the email is already tied to an operator account."""


class EmployeeNotFoundError(Exception):
    """Raised when the target employee is not in the admin's organization."""


class SelfModificationError(Exception):
    """Raised when an admin tries to deactivate their own account."""


def _display_name(row: dict) -> str:
    full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
    return full or row.get("username") or "Unknown"


class AdminService:
    """Service class for team-management database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def list_employees(self, organization_id: Optional[str]) -> list[dict]:
        """
        List all operators in the admin's organization, each annotated with
        the campaign lists they currently have claimed.
        """
        rows = await self.db.fetch(
            """
            SELECT id, username, email, first_name, last_name, role, is_active,
                   prospect_dialer_access, agent_dialer_access, created_at
            FROM operators
            WHERE deleted_at IS NULL
              AND ($1::TEXT IS NULL OR organization_id = $1)
            ORDER BY created_at ASC
            """,
            organization_id,
        )

        claim_rows = await self.db.fetch(
            """
            SELECT cl.id, cl.name, cl.list_type, cl.claimed_by_user_id
            FROM campaign_lists cl
            WHERE cl.claimed_by_user_id IS NOT NULL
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
                    "claimed_lists": claims_by_user.get(emp["id"], []),
                    "created_at": emp["created_at"],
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
        password_hash = AuthService.hash_password(password)

        await self.db.execute(
            """
            INSERT INTO operators (
                id, username, password_hash, created_at, deleted_at,
                email, first_name, last_name, role, organization_id,
                is_active, prospect_dialer_access, agent_dialer_access
            )
            VALUES ($1, $2, $3, $4, NULL,
                    $5, $6, $7, $8, $9,
                    1, $10, $11)
            """,
            operator_id, email, password_hash, now,
            email, first_name.strip(), last_name.strip(), role, organization_id,
            1 if prospect_dialer_access else 0,
            1 if agent_dialer_access else 0,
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
            "claimed_lists": [],
            "created_at": now,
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
    ) -> dict:
        """
        Update an employee's activation state, role, or scopes.
        Deactivation instantly revokes access (enforced per-request in
        core.deps.get_current_user) and releases all of the employee's
        claimed lists so nothing stays locked.
        """
        if role is not None and role not in VALID_ROLES:
            raise ValueError("Role must be admin, manager, or employee.")

        if is_active is False and employee_id == requesting_admin_id:
            raise SelfModificationError()

        async with self.db.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT id, username, email, first_name, last_name, role, is_active,
                           prospect_dialer_access, agent_dialer_access, created_at
                    FROM operators
                    WHERE id = $1 AND deleted_at IS NULL
                      AND ($2::TEXT IS NULL OR organization_id = $2)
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

                await conn.execute(
                    """
                    UPDATE operators
                    SET is_active = $1, role = $2,
                        prospect_dialer_access = $3, agent_dialer_access = $4
                    WHERE id = $5
                    """,
                    new_is_active, new_role, new_prospect, new_agent, employee_id,
                )

                # A deactivated caller must never keep lists locked.
                if not new_is_active:
                    await ListClaimService(self.db).release_all_for_operator(conn, employee_id)

                claim_rows = await conn.fetch(
                    """
                    SELECT id, name, list_type FROM campaign_lists
                    WHERE claimed_by_user_id = $1
                    """,
                    employee_id,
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
            "claimed_lists": [
                {"id": c["id"], "name": c["name"], "list_type": c["list_type"] or "PROSPECT"}
                for c in claim_rows
            ],
            "created_at": emp["created_at"],
        }
