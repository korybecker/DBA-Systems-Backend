"""
backend/core/training.py

Shared DBA Academy / training-mode constants and helpers. Kept dependency-free
so both core.deps (request gating) and the academy module can import it
without circular imports.
"""

from __future__ import annotations

TRAINING_ORG_PREFIX = "training-sandbox-"

# Training-restricted operators may always reach these API surfaces (auth
# session/account security + the Academy itself).
TRAINING_ALLOWED_EXACT_PATHS = frozenset({
    "/api/auth/me",
    "/api/auth/logout",
})
TRAINING_ALLOWED_PREFIXES: tuple[str, ...] = ("/api/training",)

# CRM-like, local-only surfaces that a training-restricted operator may use
# against their isolated sandbox organization by sending X-Training-Context.
# Outbound communication, billing, admin, analytics, documents, marketing,
# sourcing and notification surfaces are deliberately excluded.
TRAINING_CONTEXT_ALLOWED_PREFIXES: tuple[str, ...] = (
    "/api/agents",
    "/api/leads",
    "/api/buyers",
    "/api/contacts",
    "/api/lists",
    "/api/events",
    "/api/markets",
)
TRAINING_CONTEXT_HEADER = "x-training-context"


def training_org_id(operator_id: str) -> str:
    """Deterministic isolated sandbox organization id for one employee."""
    return f"{TRAINING_ORG_PREFIX}{operator_id}"


def is_training_org(organization_id: str | None) -> bool:
    """True when the given organization id belongs to a training sandbox."""
    return bool(organization_id and str(organization_id).startswith(TRAINING_ORG_PREFIX))


def is_training_restricted(
    role: str | None,
    training_required: bool,
    training_qualified_at: str | None,
    training_requalification_required: bool,
) -> bool:
    """Whether the operator is currently blocked from production surfaces.

    Only initial qualification (or an explicit administrator requalification)
    restricts access; continuing education never restricts. Admins are never
    restricted so the organization administrator can always configure and
    administer the Academy. Existing accounts default to training_required=0,
    so they are unaffected by the migration.
    """
    if role == "admin":
        return False
    if not training_required:
        return False
    return (not training_qualified_at) or bool(training_requalification_required)
