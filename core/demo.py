"""
backend/core/demo.py

Canonical registry and helpers for the tenant-isolated demo (read-only) account.

The demo account exists so the app can be shown to prospects without exposing
proprietary production data or allowing outbound side effects (calls, texts,
emails, contract envelopes). It belongs to a dedicated organization
(`org-demo-sandbox`, flagged `organizations.is_demo = 1`) whose rows are seeded
as obviously-fake fixtures, and every shared-pool query excludes shared
organization_id IS NULL rows for that organization so public buyer-pool /
global data is never visible to a demo visitor.

Identity-level gating (`is_demo` on the auth identity from core.deps) is the
authoritative signal used by `require_not_demo` to block outbound actions.
"""

from __future__ import annotations

from core.training import is_training_org

DEMO_ORG_ID = "org-demo-sandbox"
DEMO_ORG_NAME = "Demo Sandbox"
DEMO_USERNAME = "demo"
DEMO_EMAIL = "demo@demo-sandbox.invalid"
DEMO_PASSWORD_ENV_VAR = "SEED_DEMO_PASSWORD"


def is_demo_org(organization_id: str | None) -> bool:
    """Return True when the organization id is the seeded demo tenant."""
    return organization_id == DEMO_ORG_ID


def shared_org_visible(organization_id: str | None) -> bool:
    """Whether shared (organization_id IS NULL) rows are visible to this org.

    Real organizations intentionally see shared pool rows (e.g. public buyer
    signups); the demo organization and per-employee training sandboxes must
    only ever see their own fixtures and never production/shared records.
    """
    return not is_demo_org(organization_id) and not is_training_org(organization_id)


def shared_org_visibility_sql(org_param: str, column: str = "organization_id") -> str:
    """SQL predicate for "belongs to caller org, or is shared".

    Shared (NULL-org) rows are visible to every organization EXCEPT the demo
    organization and training sandbox organizations. `org_param` is a
    positional parameter placeholder (e.g. "$2") or a literal column expression
    that evaluates to the caller org id.
    """
    return (
        f"({column} = {org_param} OR "
        f"({column} IS NULL AND {org_param} <> '{DEMO_ORG_ID}' "
        f"AND {org_param} NOT LIKE 'training-sandbox-%'))"
    )
