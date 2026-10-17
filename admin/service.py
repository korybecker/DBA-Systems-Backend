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


def _display_name(row: dict) -> str:
    full = f"{row.get('first_name') or ''} {row.get('last_name') or ''}".strip()
    return full or row.get("username") or "Unknown"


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
                   o.is_active, o.prospect_dialer_access, o.agent_dialer_access,
                   o.receives_inbound_calls,
                   o.created_at, o.manager_id,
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
                    "receives_inbound_calls": bool(emp.get("receives_inbound_calls", 1)),
                    "manager_id": emp.get("manager_id"),
                    "manager_name": emp.get("manager_name") or None,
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
        manager_id: Optional[str] = None,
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

        await self.db.execute(
            """
            INSERT INTO operators (
                id, username, password_hash, created_at, deleted_at,
                email, first_name, last_name, role, organization_id,
                is_active, prospect_dialer_access, agent_dialer_access,
                manager_id
            )
            VALUES ($1, $2, $3, $4, NULL,
                    $5, $6, $7, $8, $9,
                    1, $10, $11, $12)
            """,
            operator_id, email, password_hash, now,
            email, first_name.strip(), last_name.strip(), role, organization_id,
            1 if prospect_dialer_access else 0,
            1 if agent_dialer_access else 0,
            manager_id,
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
            "receives_inbound_calls": True,
            "manager_id": manager_id,
            "manager_name": manager_name,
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
        receives_inbound_calls: Optional[bool] = None,
        manager_id: Optional[str] = None,
        manager_id_set: bool = False,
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
                           o.role, o.is_active, o.prospect_dialer_access,
                           o.agent_dialer_access, o.receives_inbound_calls,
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

                await conn.execute(
                    """
                    UPDATE operators
                    SET is_active = $1, role = $2,
                        prospect_dialer_access = $3, agent_dialer_access = $4,
                        receives_inbound_calls = $5, manager_id = $6
                    WHERE id = $7
                    """,
                    new_is_active, new_role, new_prospect, new_agent,
                    new_receives_calls, new_manager_id, employee_id,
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
            "receives_inbound_calls": bool(new_receives_calls),
            "manager_id": new_manager_id,
            "manager_name": new_manager_name,
            "claimed_lists": [
                {"id": c["id"], "name": c["name"], "list_type": c["list_type"] or "PROSPECT"}
                for c in claim_rows
            ],
            "created_at": emp["created_at"],
        }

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
