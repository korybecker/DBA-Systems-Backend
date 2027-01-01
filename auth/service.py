"""
backend/auth/service.py

Authentication service with JWT token generation/verification and password hashing.
Uses PyJWT for JWT and bcrypt for password hashing.
All token expiries use datetime.now(timezone.utc) per NFR-007.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from typing import Optional
import logging
import os
import threading
import time
import uuid

import anyio
import jwt
import bcrypt

import asyncpg

from dotenv import load_dotenv

load_dotenv(os.getenv("DOTENV_FILE", ".env"))

logger = logging.getLogger(__name__)

# JWT Configuration
# In production, this should be loaded from environment variables
SECRET_KEY = os.getenv("SECRET_KEY")
ALGORITHM = os.getenv("ALGORITHM")
ACCESS_TOKEN_EXPIRE_HOURS = int(os.getenv("ACCESS_TOKEN_EXPIRE_HOURS", "24"))

# P3-3: constant-time login for unknown usernames. When the account does not
# exist we still run a bcrypt comparison against this dummy hash, so response
# timing no longer reveals whether a username is registered.
_DUMMY_HASH = bcrypt.hashpw(b"timing-equalization", bcrypt.gensalt())

# P3-6: in-memory token denylist (jti -> exp epoch). Logged-out tokens are
# rejected until their natural expiry, then purged. Process-local by design —
# matches the single-worker deployment; the live operator reload in
# get_current_user remains the deactivation backstop.
#
# Process-local, so a logout on one worker is invisible to another. Hardening
# that (a persisted `revoked_tokens(jti, exp)` table checked inside
# verify_token) is a schema + infra change tracked separately; it is NOT
# implemented here. A lock is still required: the dict is read/written from
# the threadpool that runs sync request handlers.
_revoked_tokens: dict[str, float] = {}
_revoked_lock = threading.Lock()


def revoke_token(jti: Optional[str], exp: Optional[int]) -> None:
    """
    Mark a token id as revoked until its own expiry. No-op for legacy tokens
    minted before the jti claim existed (they expire naturally, as before).
    """
    if not jti or not exp:
        return
    now = time.time()
    with _revoked_lock:
        # Lazy purge keeps the dict bounded to unexpired revoked tokens.
        expired = [key for key, expiry in _revoked_tokens.items() if expiry <= now]
        for key in expired:
            del _revoked_tokens[key]
        _revoked_tokens[jti] = float(exp)


def _is_revoked(jti: Optional[str]) -> bool:
    if not jti:
        return False
    with _revoked_lock:
        return jti in _revoked_tokens


class AccountDeactivatedError(Exception):
    """Raised when a deactivated operator attempts to authenticate."""


class OrganizationPendingError(Exception):
    """Raised when an operator's organization is not yet approved (PoC lock)."""

    def __init__(self, organization_name: Optional[str] = None):
        super().__init__("Organization pending activation")
        self.organization_name = organization_name


class OrganizationRequiredError(Exception):
    """Raised when an authenticated operator has no valid organization ownership."""

    def __init__(self, detail: Optional[str] = None):
        self.detail = detail or "This account is not assigned to an active organization."
        super().__init__(self.detail)


async def load_eligible_operator_organization(db, organization_id: Optional[str]) -> dict:
    """Load the live organization for an operator and fail closed if ineligible.

    Phase 5F.1A: authenticated identity must be backed by an existing, approved
    organization row. Missing/NULL/blank ids and unresolved organization rows
    raise OrganizationRequiredError; unapproved organizations raise
    OrganizationPendingError (preserving the existing org-pending contract).
    """
    org_id = str(organization_id).strip() if organization_id is not None else ""
    if not org_id:
        raise OrganizationRequiredError()
    row = await db.fetchrow(
        """
        SELECT id, name, is_approved, COALESCE(is_demo, 0) AS is_demo
        FROM organizations
        WHERE id = $1
        """,
        org_id,
    )
    if not row:
        raise OrganizationRequiredError()
    org = dict(row)
    if not org.get("is_approved"):
        raise OrganizationPendingError(org.get("name"))
    return org


class AuthService:
    """Service class for authentication operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db
    
    @staticmethod
    def verify_password(plain_password: str, hashed_password: str) -> bool:
        """Verify a plaintext password against a bcrypt hash."""
        try:
            return bcrypt.checkpw(
                plain_password.encode('utf-8'),
                hashed_password.encode('utf-8')
            )
        except Exception:
            return False
    
    @staticmethod
    def hash_password(password: str) -> str:
        """Hash a plaintext password using bcrypt."""
        password_bytes = password.encode('utf-8')
        salt = bcrypt.gensalt()
        return bcrypt.hashpw(password_bytes, salt).decode('utf-8')
    
    async def authenticate_user(self, username: str, password: str) -> Optional[dict]:
        """
        Authenticate a user by username (or email) and password.

        Raises AccountDeactivatedError / OrganizationPendingError for accounts
        that exist and match, but are not allowed to log in (PoC global lock).
        Returns None for plain credential mismatches.
        """
        row = await self.db.fetchrow(
            """
            SELECT
                o.id, o.username, o.password_hash, o.created_at, o.deleted_at,
                o.email, o.first_name, o.last_name, o.role, o.organization_id,
                o.is_active, o.prospect_dialer_access, o.agent_dialer_access,
                o.buyer_dialer_access,
                org.name AS organization_name, org.is_approved AS organization_is_approved,
                COALESCE(org.is_demo, 0) AS organization_is_demo
            FROM operators o
            LEFT JOIN organizations org ON org.id = o.organization_id
            WHERE (LOWER(o.username) = LOWER($1) OR LOWER(o.email) = LOWER($1))
              AND o.deleted_at IS NULL
            """,
            username
        )

        if not row:
            # P3-3: burn a bcrypt comparison so unknown usernames take the
            # same time as known ones (username-enumeration timing oracle).
            # Offloaded to a worker thread: bcrypt is ~100 ms of pure CPU and
            # must never block the event loop (AGENTS.md async rule).
            await anyio.to_thread.run_sync(
                bcrypt.checkpw, password.encode("utf-8"), _DUMMY_HASH
            )
            # PII: log the failure without the attempted username.
            logger.warning("LOGIN FAILED: unknown account")
            return None

        operator = dict(row)

        # Same offload for the real comparison (bcrypt is CPU-bound).
        if not await anyio.to_thread.run_sync(
            AuthService.verify_password, password, operator["password_hash"]
        ):
            # Operator UUID only; never log passwords, hashes, or tokens.
            # nosemgrep: python.lang.security.audit.logging.logger-credential-leak.python-logger-credential-disclosure
            logger.warning("LOGIN FAILED: credential mismatch for operator %s", operator["id"])
            return None

        # PoC global lock + deactivation gates (only after password matches,
        # so unapproved/deactivated status never leaks to invalid logins).
        if not operator.get("is_active", 1):
            logger.warning("LOGIN BLOCKED: operator %s is deactivated", operator["id"])
            raise AccountDeactivatedError()

        # Phase 5F.1A fail-closed identity boundary: a missing/NULL/blank
        # organization, or a dangling organization_id with no matching row,
        # can never authenticate as an unscoped operator.
        if not str(operator.get("organization_id") or "").strip():
            logger.warning("LOGIN BLOCKED: operator %s has no organization assignment", operator["id"])
            raise OrganizationRequiredError()
        if operator.get("organization_name") is None:
            logger.warning("LOGIN BLOCKED: operator %s organization no longer exists", operator["id"])
            raise OrganizationRequiredError()
        if not operator.get("organization_is_approved"):
            logger.warning("LOGIN BLOCKED: operator %s org pending activation", operator["id"])
            raise OrganizationPendingError(operator.get("organization_name"))

        logger.info("LOGIN SUCCESS: operator %s authenticated", operator["id"])
        return operator

    async def get_operator_profile(self, username: str) -> Optional[dict]:
        """Load the full operator profile (with organization) for /auth/me."""
        row = await self.db.fetchrow(
            """
            SELECT
                o.id, o.username, o.email, o.first_name, o.last_name, o.role,
                o.organization_id, o.is_active, o.manager_id,
                o.training_required, o.training_qualified_at,
                o.training_requalification_required,
                TRIM(COALESCE(m.first_name, '') || ' ' || COALESCE(m.last_name, '')) AS manager_name,
                o.prospect_dialer_access, o.agent_dialer_access,
                o.buyer_dialer_access, o.receives_inbound_calls,
                o.can_send_draft_offers, o.can_send_official_offers,
                o.can_manage_dispositions, o.can_prepare_buyer_marketing,
                o.can_approve_buyer_marketing, o.can_dispatch_assignment_agreements,
                o.can_execute_assignment, o.can_coordinate_transactions,
                o.can_close_transactions, o.can_view_deal_financials,
                o.can_manage_deal_financials, o.can_manage_deal_corrections,
                org.name AS organization_name, org.is_approved AS organization_is_approved,
                COALESCE(org.is_demo, 0) AS organization_is_demo
            FROM operators o
            LEFT JOIN organizations org ON org.id = o.organization_id
            LEFT JOIN operators m ON m.id = o.manager_id
            WHERE LOWER(o.username) = LOWER($1) AND o.deleted_at IS NULL
            """,
            username
        )
        return dict(row) if row else None

    @staticmethod
    def token_operator_id_matches(payload: dict, operator_id: Optional[str]) -> bool:
        """Bind a token's immutable operator id claim to the resolved operator.

        Login mints the `oid` claim from the operator's immutable UUID. Live
        account reloads still resolve by username, so if an account row is ever
        replaced/reassigned under the same username an existing token must not
        inherit the new identity. Tokens minted before the `oid` claim existed
        (claim absent) keep the legacy username-only compatibility path.
        """
        if not isinstance(payload, dict) or "oid" not in payload:
            return True
        claimed = payload.get("oid")
        if claimed is None:
            return True
        return bool(operator_id) and str(claimed).strip() == str(operator_id).strip()

    @staticmethod
    def require_profile_organization(profile: dict) -> dict:
        """Fail closed when an /auth/me profile lacks a valid organization.

        The profile query LEFT JOINs organizations: a missing row leaves
        organization_is_approved NULL, an unapproved org is 0, and a missing
        assignment leaves organization_id empty.
        """
        org_id = str(profile.get("organization_id") or "").strip()
        if not org_id or profile.get("organization_is_approved") is None:
            raise OrganizationRequiredError()
        if not profile.get("organization_is_approved"):
            raise OrganizationPendingError(profile.get("organization_name"))
        return profile

    async def list_org_operators(self, organization_id: Optional[str]) -> list[dict]:
        """Active operators in the caller's org for appointment assignment and
        team calendar filters. Names only — no auth/scope fields.

        Phase 5F.1A: a missing organization argument is never treated as
        unrestricted access to every organization's operators.
        """
        from core.authorization import require_organization_id

        scoped_org = require_organization_id(organization_id, context="list_org_operators")
        rows = await self.db.fetch(
            """
            SELECT id, username, first_name, last_name, role, manager_id
            FROM operators
            WHERE deleted_at IS NULL AND is_active = 1
              AND organization_id = $1
            ORDER BY COALESCE(
                NULLIF(TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')), ''),
                username
            ) ASC
            """,
            scoped_org,
        )
        operators = []
        for row in rows:
            op = dict(row)
            full = f"{op.get('first_name') or ''} {op.get('last_name') or ''}".strip()
            operators.append({
                "id": op["id"],
                "username": op["username"],
                "display_name": full or op["username"],
                "role": op.get("role"),
                "manager_id": op.get("manager_id"),
            })
        return operators
    
    @staticmethod
    def create_access_token(
        subject: str,
        expires_delta: Optional[timedelta] = None,
        extra_claims: Optional[dict] = None,
    ) -> str:
        """
        Create a JWT access token.
        Uses datetime.now(timezone.utc) for all timestamps per NFR-007.

        Args:
            subject: Token subject (typically username)
            expires_delta: Optional custom expiration time
            extra_claims: Optional additional JWT claims (e.g. operator role/org)

        Returns:
            Encoded JWT token string
        """
        now = datetime.now(timezone.utc)

        if expires_delta:
            expire = now + expires_delta
        else:
            expire = now + timedelta(hours=ACCESS_TOKEN_EXPIRE_HOURS)

        payload = {
            "sub": subject,
            "exp": int(expire.timestamp()),
            "iat": int(now.timestamp()),
            # P3-6: unique token id enables logout revocation via the denylist.
            "jti": str(uuid.uuid4()),
        }
        if extra_claims:
            # Never allow extras to override the core identity/timestamp claims.
            for key, value in extra_claims.items():
                if key not in payload and value is not None:
                    payload[key] = value

        return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)
    
    @staticmethod
    def decode_token(token: str) -> dict:
        """
        Decode and verify a JWT token.
        
        Args:
            token: JWT token string
            
        Returns:
            Decoded token payload dict
            
        Raises:
            jwt.ExpiredSignatureError: If token has expired
            jwt.InvalidTokenError: If token is invalid
        """
        return jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    
    @staticmethod
    def verify_token(token: str) -> tuple[bool, Optional[str], Optional[str]]:
        """
        Verify a JWT token and return status, error type, and error detail.
        
        Args:
            token: JWT token string
            
        Returns:
            Tuple of (is_valid, error_type, error_detail)
            If valid, error_type and error_detail are None
        """
        try:
            payload = AuthService.decode_token(token)
            # P3-6: revoked (logged-out) tokens are rejected like invalid ones.
            if _is_revoked(payload.get("jti")):
                return False, "https://dba-system.example.com/errors/auth-failed", "Token has been revoked."
            return True, None, None
        except jwt.ExpiredSignatureError:
            return False, "https://dba-system.example.com/errors/auth-failed", "Token has expired."
        except jwt.InvalidTokenError:
            return False, "https://dba-system.example.com/errors/auth-failed", "Invalid token."