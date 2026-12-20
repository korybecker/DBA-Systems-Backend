"""
backend/organizations/service.py

Service layer for organization onboarding. Creates the organization record
(PoC-locked: is_approved = 0) together with its initial ADMIN operator in a
single transaction.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from auth.service import AuthService

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class OrganizationExistsError(Exception):
    """Raised when the organization name is already registered."""


class EmailTakenError(Exception):
    """Raised when the admin email is already tied to an operator account."""


class OrganizationService:
    """Service class for organization database operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def create_organization_with_admin(
        self,
        organization_name: str,
        first_name: str,
        last_name: str,
        email: str,
        password: str,
    ) -> dict:
        """
        Create a new organization (is_approved = 0 — PoC global lock) and its
        primary ADMIN operator. The admin's username is the email address so
        the existing username-based login keeps working unchanged.
        """
        org_name = organization_name.strip()
        email = email.strip().lower()

        if not EMAIL_RE.match(email):
            raise ValueError("A valid email address is required.")

        async with self.db.acquire() as conn:
            async with conn.transaction():
                existing_org = await conn.fetchval(
                    "SELECT id FROM organizations WHERE LOWER(name) = LOWER($1)",
                    org_name,
                )
                if existing_org:
                    raise OrganizationExistsError(org_name)

                existing_user = await conn.fetchval(
                    """
                    SELECT id FROM operators
                    WHERE (LOWER(username) = LOWER($1) OR LOWER(email) = LOWER($1))
                      AND deleted_at IS NULL
                    """,
                    email,
                )
                if existing_user:
                    raise EmailTakenError(email)

                now = datetime.now(timezone.utc).isoformat()
                org_id = str(uuid.uuid4())
                operator_id = str(uuid.uuid4())
                password_hash = AuthService.hash_password(password)

                await conn.execute(
                    """
                    INSERT INTO organizations (id, name, is_approved, created_at)
                    VALUES ($1, $2, 0, $3)
                    """,
                    org_id, org_name, now,
                )

                await conn.execute(
                    """
                    INSERT INTO operators (
                        id, username, password_hash, created_at, deleted_at,
                        email, first_name, last_name, role, organization_id,
                        is_active, prospect_dialer_access, agent_dialer_access,
                        buyer_dialer_access
                    )
                    VALUES ($1, $2, $3, $4, NULL,
                            $5, $6, $7, 'admin', $8,
                            1, 1, 1, 1)
                    """,
                    operator_id, email, password_hash, now,
                    email, first_name.strip(), last_name.strip(), org_id,
                )

        return {
            "organization_id": org_id,
            "organization_name": org_name,
            "is_approved": False,
        }
