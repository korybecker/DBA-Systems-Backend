"""
backend/core/deps.py

Canonical FastAPI dependencies shared by every router.

Routers must NOT redefine these locally — import from here instead:

    from core.deps import get_db, get_current_user

- get_db: returns the app-state asyncpg pool created in main.lifespan.
  The pool exposes the same query API as a connection
  (execute/fetch/fetchrow/fetchval) plus acquire() for transactions.
- get_current_user: validates the Bearer JWT, then loads the live operator
  row so deactivation/role/scope changes take effect immediately. Returns the
  identity dict: {"authenticated": True, "sub": <username>, "username": <username>,
  "operator_id", "role", "organization_id", "prospect_dialer_access",
  "agent_dialer_access", "buyer_dialer_access", "first_name", "last_name", "is_demo"}.
- require_admin: builds on get_current_user and rejects non-admin users (403).
- require_manager_or_admin: builds on get_current_user and rejects employees
  (403) — gates team-performance surfaces.
- require_not_demo: builds on get_current_user and rejects accounts in the
  read-only demo organization (403) — gates outbound communication and other
  side-effecting actions (calls, SMS, emails, contract envelopes, external
  sourcing, API-key creation).
- require_prospect_access / require_agent_access / require_buyer_access:
  domain-scope gates for the prospect, agent and buyer/disposition surfaces
  (/api/leads, /api/agents, /api/buyers, dialer endpoints). Admins bypass
  scope checks; every other role needs the matching *_dialer_access flag
  (403 otherwise).
- get_scoped_operator_ids(current_user, db): resolves the operators the
  current user may see as a list of operators.id values — None for admins
  (unrestricted), [self] + direct reports for managers, [self] for employees.
- bearer_scheme: the shared HTTPBearer security scheme.
"""

from __future__ import annotations

from enum import Enum
from typing import Optional

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPBearer
import asyncpg

from auth.service import (
    AuthService,
    OrganizationPendingError,
    OrganizationRequiredError,
    load_eligible_operator_organization,
)
from core.authorization import ORG_PENDING_ERROR_TYPE, ORG_REQUIRED_ERROR_TYPE
from core.demo import DEMO_ORG_ID
from core.training import (
    TRAINING_ALLOWED_EXACT_PATHS,
    TRAINING_ALLOWED_PREFIXES,
    TRAINING_CONTEXT_ALLOWED_PREFIXES,
    TRAINING_CONTEXT_HEADER,
    is_training_org,
    is_training_restricted,
    training_org_id,
)

# HTTP Bearer security scheme - auto_error=False allows manual 401 handling
bearer_scheme = HTTPBearer(auto_error=False)

# Operator role vocabulary — mirrors the operators_role_check CHECK constraint
# added by migration 013 (db/migrations/013_operator_hierarchy.py). Legacy
# 'ADMIN'/'COLD_CALLER' values were normalized to 'admin'/'employee' there.
ROLE_ADMIN = "admin"
ROLE_MANAGER = "manager"
ROLE_EMPLOYEE = "employee"

# Canonical ordered role vocabulary (audit PR 4 §2). Mirrors the DB CHECK and
# the frontend OperatorRole/TeamRole types; schemas import this instead of
# re-declaring the tuple.
VALID_ROLES: tuple[str, ...] = (ROLE_ADMIN, ROLE_MANAGER, ROLE_EMPLOYEE)


class Role(str, Enum):
    """Typed operator role; str-valued so it compares/serializes as the slug."""

    ADMIN = ROLE_ADMIN
    MANAGER = ROLE_MANAGER
    EMPLOYEE = ROLE_EMPLOYEE


def get_db(request: Request) -> asyncpg.Pool:
    """Get the database pool from app state."""
    return request.app.state.db


def _organization_required_http(request: Request) -> HTTPException:
    """Controlled 403 for an authenticated identity without valid org scope."""
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail={
            "type": ORG_REQUIRED_ERROR_TYPE,
            "title": "Organization Assignment Required",
            "status": 403,
            "detail": "This account is not assigned to an active organization.",
            "instance": request.url.path,
        },
    )


def _organization_pending_http(request: Request, organization_name: Optional[str] = None) -> HTTPException:
    """Controlled 403 for an authenticated identity in an unapproved org."""
    detail: dict = {
        "type": ORG_PENDING_ERROR_TYPE,
        "title": "Organization Pending Activation",
        "status": 403,
        "detail": "Organization pending activation",
        "instance": request.url.path,
    }
    if organization_name:
        detail["organization_name"] = organization_name
    return HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)


def _require_organization_identity(current_user: dict, request: Request) -> str:
    """Defense-in-depth org-scope gate for role/domain dependencies.

    get_current_user already fails closed on missing/invalid organizations;
    this also protects alternate identities injected directly into a
    dependency override and ensures role-only checks carry a real org scope.
    """
    org_id = str(current_user.get("organization_id") or "").strip()
    if not org_id:
        raise _organization_required_http(request)
    return org_id


async def get_current_user(request: Request) -> dict:
    """
    Dependency that validates the JWT token and returns the current user.
    Raises 401 (RFC 7807) if the token is missing, invalid, expired, or the
    operator no longer exists / has been deactivated (instant revocation).
    """
    auth_header = request.headers.get("Authorization")

    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Missing or invalid Authorization header.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = auth_header.replace("Bearer ", "")

    is_valid, error_type, error_detail = AuthService.verify_token(token)

    if not is_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": error_type,
                "title": "Authentication Failed",
                "status": 401,
                "detail": error_detail,
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    payload = AuthService.decode_token(token)
    username = payload.get("sub")

    # Load the live operator row so deactivation and scope changes apply
    # immediately, even while an otherwise-valid JWT is still unexpired.
    db = get_db(request)
    operator = await db.fetchrow(
        """
        SELECT id, username, role, organization_id, is_active,
               first_name, last_name, email,
               prospect_dialer_access, agent_dialer_access,
               buyer_dialer_access, receives_inbound_calls,
               can_send_draft_offers, can_send_official_offers,
               can_manage_dispositions, can_prepare_buyer_marketing,
               can_approve_buyer_marketing, can_dispatch_assignment_agreements,
               can_execute_assignment, can_coordinate_transactions,
               can_close_transactions, can_view_deal_financials,
               can_manage_deal_financials, can_manage_deal_corrections,
               training_required, training_qualified_at,
               training_requalification_required
        FROM operators
        WHERE LOWER(username) = LOWER($1) AND deleted_at IS NULL
        """,
        username,
    )

    if not operator or not operator["is_active"]:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Account is no longer active.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Immutable identity binding: a token carrying an operator id claim must
    # resolve to that exact operator, never a different account that later
    # reused/reassigned the username.
    if not AuthService.token_operator_id_matches(payload, operator["id"]):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "type": "https://dba-system.example.com/errors/auth-failed",
                "title": "Authentication Failed",
                "status": 401,
                "detail": "Token identity does not match the active account.",
                "instance": request.url.path,
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Phase 5F.1A fail-closed identity boundary: validate the live
    # organization ownership (not token claims). Missing, dangling, or
    # unapproved organizations cannot access protected surfaces.
    try:
        organization = await load_eligible_operator_organization(
            db, operator["organization_id"]
        )
    except OrganizationRequiredError:
        raise _organization_required_http(request)
    except OrganizationPendingError as exc:
        raise _organization_pending_http(request, exc.organization_name)

    training_required = bool(operator.get("training_required", 0))
    training_qualified_at = operator.get("training_qualified_at")
    training_requalification_required = bool(
        operator.get("training_requalification_required", 0)
    )
    training_restricted = is_training_restricted(
        operator["role"],
        training_required,
        training_qualified_at,
        training_requalification_required,
    )

    # Return the decoded identity so downstream handlers can attribute
    # activity to the operator (JWT `sub` = username) for analytics, plus the
    # live role/scope fields for permission-aware endpoints.
    identity = {
        "authenticated": True,
        "sub": operator["username"],
        "username": operator["username"],
        "operator_id": operator["id"],
        "role": operator["role"],
        "organization_id": operator["organization_id"],
        "first_name": operator["first_name"],
        "last_name": operator["last_name"],
        "email": operator["email"],
        "prospect_dialer_access": bool(operator["prospect_dialer_access"]),
        "agent_dialer_access": bool(operator["agent_dialer_access"]),
        "buyer_dialer_access": bool(operator.get("buyer_dialer_access", 0)),
        "receives_inbound_calls": bool(operator.get("receives_inbound_calls", 0)),
        # Phase 5C correction: explicit, independently grantable offer dispatch
        # capabilities. Only employees rely on these; admin/manager effective
        # capability is role/scope based with live revalidation at dispatch.
        "can_send_draft_offers": bool(operator.get("can_send_draft_offers", 0)),
        "can_send_official_offers": bool(operator.get("can_send_official_offers", 0)),
        # Phase 5D explicit departmental capability flags (default denied).
        "can_manage_dispositions": bool(operator.get("can_manage_dispositions", 0)),
        "can_prepare_buyer_marketing": bool(operator.get("can_prepare_buyer_marketing", 0)),
        "can_approve_buyer_marketing": bool(operator.get("can_approve_buyer_marketing", 0)),
        "can_dispatch_assignment_agreements": bool(operator.get("can_dispatch_assignment_agreements", 0)),
        "can_execute_assignment": bool(operator.get("can_execute_assignment", 0)),
        "can_coordinate_transactions": bool(operator.get("can_coordinate_transactions", 0)),
        "can_close_transactions": bool(operator.get("can_close_transactions", 0)),
        "can_view_deal_financials": bool(operator.get("can_view_deal_financials", 0)),
        "can_manage_deal_financials": bool(operator.get("can_manage_deal_financials", 0)),
        "can_manage_deal_corrections": bool(operator.get("can_manage_deal_corrections", 0)),
        # DBA Academy onboarding state (migration 090). Existing accounts
        # default to training_required=0 so their access is unchanged.
        "training_required": training_required,
        "training_qualified_at": training_qualified_at,
        "training_requalification_required": training_requalification_required,
        "training_restricted": training_restricted,
        "is_training_context": False,
        # Demo organizations are sandboxed to seeded dummy data and blocked
        # from outbound side effects (require_not_demo). The seeded demo org id
        # is canonical; organization_is_demo allows fakes/rows that carry the
        # flag explicitly without requiring a join in the hot auth query.
        "is_demo": bool(organization.get("is_demo", 0))
        or organization.get("id") == DEMO_ORG_ID,
    }

    if training_restricted:
        path = request.url.path
        if _is_training_path_allowed(path):
            return identity

        context_requested = (
            request.headers.get(TRAINING_CONTEXT_HEADER, "").strip().lower()
            in ("1", "true", "yes")
        )
        if context_requested and _is_training_context_path(path):
            # Reuse production CRM endpoints safely by swapping the identity's
            # organization to the employee's isolated sandbox organization.
            # Production rows are unreachable; outbound/admin/analytics paths
            # are not on the training-context allowlist.
            from db.training_seed import ensure_training_environment

            sandbox_org = training_org_id(operator["id"])
            await ensure_training_environment(
                db, operator["id"], operator["organization_id"]
            )
            identity["production_organization_id"] = operator["organization_id"]
            identity["organization_id"] = sandbox_org
            identity["training_sandbox_organization_id"] = sandbox_org
            identity["is_training_context"] = True
            return identity

        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/training-required",
                "title": "Training Required",
                "status": 403,
                "detail": (
                    "Complete your required DBA Academy training before "
                    "accessing production features."
                ),
                "instance": path,
            },
        )

    return identity


def _path_matches_prefix(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix.rstrip("/") + "/")


def _is_training_path_allowed(path: str) -> bool:
    if path in TRAINING_ALLOWED_EXACT_PATHS:
        return True
    return any(_path_matches_prefix(path, prefix) for prefix in TRAINING_ALLOWED_PREFIXES)


def _is_training_context_path(path: str) -> bool:
    return any(
        _path_matches_prefix(path, prefix)
        for prefix in TRAINING_CONTEXT_ALLOWED_PREFIXES
    )


async def require_admin(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to admin-role operators.
    Raises 403 (RFC 7807) for authenticated non-admin users and for identities
    without a valid organization scope (no platform-admin bypass exists).
    """
    _require_organization_identity(current_user, request)
    if current_user.get("role") != ROLE_ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/forbidden",
                "title": "Forbidden",
                "status": 403,
                "detail": "Administrator role required.",
                "instance": request.url.path,
            },
        )
    return current_user


async def require_manager_or_admin(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to admin or manager roles (the
    team-leadership surfaces). Raises 403 (RFC 7807) for employees.
    """
    _require_organization_identity(current_user, request)
    if current_user.get("role") not in (ROLE_ADMIN, ROLE_MANAGER):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/forbidden",
                "title": "Forbidden",
                "status": 403,
                "detail": "Manager or administrator role required.",
                "instance": request.url.path,
            },
        )
    return current_user


async def require_not_demo(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that rejects accounts in the read-only demo organization.

    The demo account can browse seeded dummy data and perform local actions
    (follow-ups, notes, stage/disposition updates), but every outbound side
    effect — Twilio calls/SMS, Resend email, Documenso envelopes, marketing
    sends, buyer blasts, external sourcing jobs, API-key minting — must be
    blocked. Raises 403 (RFC 7807) with a dedicated demo-restricted type.
    """
    _require_organization_identity(current_user, request)
    if current_user.get("is_demo"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/demo-restricted",
                "title": "Demo Account Restricted",
                "status": 403,
                "detail": "This action is disabled for the read-only demo account.",
                "instance": request.url.path,
            },
        )
    # Defense in depth for DBA Academy training mode: even if a training
    # context request reaches a side-effecting endpoint, outbound actions are
    # never allowed from an isolated sandbox.
    if current_user.get("is_training_context") or is_training_org(
        current_user.get("organization_id")
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/training-restricted",
                "title": "Training Mode Restricted",
                "status": 403,
                "detail": "This action is unavailable in training mode.",
                "instance": request.url.path,
            },
        )
    return current_user


async def get_scoped_operator_ids(current_user: dict, db) -> Optional[list[str]]:
    """
    Resolve the operators the current user may see, as operators.id values:

    - admin:    returns None (unrestricted across the organization)
    - manager:  [current_user.id] + direct reports (active operators whose
                manager_id == current_user.id)
    - employee: [current_user.id]

    Services pass the result as an `operator_ids` scoping parameter: None
    means no operator restriction, a list means "only these operators". Call
    logs and stage-history tables store the JWT `sub` (username) in their
    operator_id columns, so callers translate ids -> usernames (via a
    `username IN (SELECT ... WHERE id = ANY($n))` subquery) when filtering.

    Phase 5F.1A: an admin identity with a missing organization no longer gets
    unrestricted scope; the helper fails closed with an empty operator list.
    """
    org_id = str(current_user.get("organization_id") or "").strip()
    if not org_id:
        return []
    role = current_user.get("role")
    if role == ROLE_ADMIN:
        return None

    operator_id = current_user.get("operator_id")
    if role == ROLE_MANAGER:
        rows = await db.fetch(
            """
            SELECT id FROM operators
            WHERE manager_id = $1 AND deleted_at IS NULL AND is_active = 1
              AND organization_id = $2
            """,
            operator_id,
            org_id,
        )
        return [operator_id] + [row["id"] for row in rows]

    return [operator_id]


def has_prospect_access(current_user: dict) -> bool:
    """Return True when the identity may access prospect/seller-scoped data.

    Mirrors require_prospect_access (admins bypass; other roles need the
    prospect_dialer_access flag) for handlers that scope individual rows
    instead of gating the whole endpoint.
    """
    if current_user.get("role") == ROLE_ADMIN:
        return True
    if current_user.get("is_training_context"):
        return True
    return bool(current_user.get("prospect_dialer_access", False))


def has_buyer_access(current_user: dict) -> bool:
    """Return True when the identity may access buyer/disposition data.

    Mirrors require_buyer_access (admins bypass; other roles need the
    buyer_dialer_access flag) for handlers that scope individual rows —
    buyer-owned events, buyer SMS conversations, buyer call logs/recordings.
    """
    if current_user.get("role") == ROLE_ADMIN:
        return True
    if current_user.get("is_training_context"):
        return True
    return bool(current_user.get("buyer_dialer_access", False))


def has_agent_access(current_user: dict) -> bool:
    """Return True when the identity may access agent-scoped data."""
    if current_user.get("role") == ROLE_ADMIN:
        return True
    if current_user.get("is_training_context"):
        return True
    return bool(current_user.get("agent_dialer_access", False))


def _require_scope(
    request: Request,
    current_user: dict,
    scope_field: str,
    scope_label: str,
) -> dict:
    """
    Shared domain-scope gate behind require_prospect_access /
    require_agent_access. Admins bypass scope checks (matching the
    list-claiming rule); every other role needs its scope flag set.
    """
    _require_organization_identity(current_user, request)
    if current_user.get("role") == ROLE_ADMIN:
        return current_user
    # Isolated training sandbox: training-restricted employees may explore
    # CRM-like surfaces against their sandbox regardless of production scopes;
    # qualification never alters their production scope flags.
    if current_user.get("is_training_context"):
        return current_user
    if not current_user.get(scope_field, False):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "type": "https://dba-system.example.com/errors/forbidden",
                "title": "Forbidden",
                "status": 403,
                # Wording mirrors the list-claim scope gate (lists/router.py).
                "detail": f"You do not have {scope_label} dialer access. Contact your administrator.",
                "instance": request.url.path,
            },
        )
    return current_user


async def require_prospect_access(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to operators with prospect-domain
    scope (admins bypass). Gates /api/leads and prospect dialer surfaces.
    Raises 403 (RFC 7807) for authenticated operators without the scope.
    """
    return _require_scope(request, current_user, "prospect_dialer_access", "prospect")


async def require_agent_access(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to operators with agent-domain
    scope (admins bypass). Gates /api/agents and agent dialer surfaces.
    Raises 403 (RFC 7807) for authenticated operators without the scope.
    """
    return _require_scope(request, current_user, "agent_dialer_access", "agent")


async def require_buyer_access(
    request: Request,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Dependency that restricts an endpoint to operators with buyer-domain
    scope (admins bypass). Gates /api/buyers, buyer lists, buyer events and
    the buyer dialer surfaces, independently of prospect access.
    Raises 403 (RFC 7807) for authenticated operators without the scope.
    """
    return _require_scope(request, current_user, "buyer_dialer_access", "buyer")
