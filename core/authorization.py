"""
backend/core/authorization.py

Phase 5F.1A authorization-scope primitives.

DBA Systems is an internal application for Driven By Assets LLC. Authenticated
operators are organization-scoped actors; a missing or inactive organization
assignment is never evidence of system authority. This module makes the four
authorization scopes explicit:

1. Authenticated organization-scoped operators: every user-facing HTTP entry
   point resolves a validated, live organization from the operator row and
   fails closed when it is missing/invalid/ineligible.
2. Trusted internal jobs and system processes: background workers, scheduled
   reports, webhooks and bootstrap scripts call services directly (without an
   HTTP identity) and may pass ``organization_id=None`` for an explicit
   system-wide operation. That value must never be derived from an
   authenticated request identity.
3. Intentionally shared or historical records: rows with
   ``organization_id IS NULL`` (shared buyer pool, global suppressions, system
   lists, global templates/report defaults) remain visible/enforced through
   explicit shared-record predicates, not through missing caller scope.
4. Exceptional administrative operations requiring system-wide or shared
   authority: there is no blanket platform-admin bypass. Operations whose
   authority cannot be represented by the existing capability storage (for
   example revoking a global suppression) fail closed until 5F.1B adds an
   explicit capability/schema representation.
"""

from __future__ import annotations

from typing import Optional

# RFC 7807 error type slugs used by the centralized identity boundary.
ORG_REQUIRED_ERROR_TYPE = "https://dba-system.example.com/errors/org-required"
ORG_PENDING_ERROR_TYPE = "https://dba-system.example.com/errors/org-pending"


class OrganizationScopeError(Exception):
    """Raised by user-facing services when a caller lacks organization scope."""

    status_code = 403
    error_type = ORG_REQUIRED_ERROR_TYPE
    title = "Organization Assignment Required"

    def __init__(self, detail: str = "An active organization assignment is required."):
        super().__init__(detail)
        self.detail = detail


def normalize_organization_id(value: Optional[str]) -> Optional[str]:
    """Return a trimmed organization id, or None for missing/blank values."""
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def require_organization_id(
    organization_id: Optional[str],
    *,
    context: Optional[str] = None,
) -> str:
    """Return a non-empty organization id or fail closed.

    Used by directly affected user-facing service methods; trusted internal
    callers that intentionally operate system-wide do not call this helper.
    """
    normalized = normalize_organization_id(organization_id)
    if normalized is None:
        detail = "An active organization assignment is required."
        if context:
            detail = f"{detail} ({context})"
        raise OrganizationScopeError(detail)
    return normalized
