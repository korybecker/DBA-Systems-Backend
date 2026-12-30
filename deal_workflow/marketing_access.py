"""
backend/deal_workflow/marketing_access.py

Deal-scoped buyer-marketing authorization for Phase 5D.3.

Separates:
- Buyer-facing marketing preparation (owner/collaborator + can_prepare_buyer_marketing).
- Blast preview/queue submission (same preparation authority).
- Approval and authorized sending (independent can_approve_buyer_marketing).

Admins bypass capability checks. Non-admin operators (including managers) must
be active, non-training-restricted, same-organization, live-revalidated from
the database, and hold the explicit capability for the action. Preparation is
deal-scoped to disposition participants (primary owner or named collaborator)
or a scoped manager with oversight. Approval requires the explicit approval
capability and deal involvement. When Phase 5D is disabled the legacy admin-only
behavior is preserved.
"""

from __future__ import annotations

from typing import Any, Optional

from core.feature_flags import phase5d_enabled
from core.training import is_training_restricted


class MarketingAccessError(Exception):
    """Authorization failure for a buyer-marketing operation."""

    def __init__(self, message: str, *, status_code: int = 403):
        super().__init__(message)
        self.status_code = status_code


async def _live_operator(db: Any, operator_id: Optional[str]) -> Optional[dict[str, Any]]:
    if not operator_id:
        return None
    row = await db.fetchrow(
        """
        SELECT id, role, organization_id, is_active, manager_id,
               can_manage_dispositions, can_prepare_buyer_marketing,
               can_approve_buyer_marketing,
               training_required, training_qualified_at,
               training_requalification_required
        FROM operators
        WHERE id = $1
        """,
        operator_id,
    )
    return dict(row) if row is not None else None


async def _deal_for_lead(
    db: Any, lead_id: str, organization_id: Optional[str]
) -> Optional[dict[str, Any]]:
    row = await db.fetchrow(
        """
        SELECT d.*, d.id AS deal_id
        FROM deals d
        WHERE d.lead_id = $1
          AND ($2::TEXT IS NULL OR d.organization_id = $2)
        ORDER BY d.updated_at DESC NULLS LAST
        LIMIT 1
        """,
        lead_id,
        organization_id,
    )
    return dict(row) if row is not None else None


async def _deal_involvement_ids(db: Any, deal: dict[str, Any], lead: Optional[dict[str, Any]]) -> set[str]:
    """Return authoritative CURRENT deal-scoped actors for marketing oversight.

    Uses current departmental ownership (disposition/TC responsibilities),
    active collaborators, and current lead/deal role assignments. Historical
    contribution/engagement/update activity is intentionally excluded so a
    manager's oversight follows current responsibilities and reporting lines.
    """
    ids: set[str] = set()
    for key in (
        "lead_owner_id", "lead_opportunity_owner_id",
        "closing_coordinator_operator_id",
    ):
        val = deal.get(key)
        if val:
            ids.add(str(val))
    if lead:
        for key in (
            "assigned_representative_id", "opportunity_owner_operator_id",
            "acquired_by_operator_id",
        ):
            val = lead.get(key)
            if val:
                ids.add(str(val))
    if deal.get("id"):
        resp_rows = await db.fetch(
            """
            SELECT operator_id FROM deal_responsibilities
            WHERE deal_id = $1 AND operator_id IS NOT NULL
            """,
            deal["id"],
        )
        for row in resp_rows:
            if row["operator_id"]:
                ids.add(str(row["operator_id"]))
        collab_rows = await db.fetch(
            """
            SELECT operator_id FROM deal_collaborators
            WHERE deal_id = $1 AND removed_at IS NULL
              AND operator_id IS NOT NULL
            """,
            deal["id"],
        )
        for row in collab_rows:
            if row["operator_id"]:
                ids.add(str(row["operator_id"]))
    return ids


async def resolve_marketing_access(
    db: Any,
    *,
    lead_id: str,
    organization_id: Optional[str],
    current_user: Optional[dict],
) -> dict[str, Any]:
    """Resolve deal-scoped marketing permissions for the current actor.

    Raises MarketingAccessError(status_code=404) when the lead is missing or
    outside the actor's organization, so existence is not leaked cross-org.
    """
    # Internal server callers and admins act with full authority; no deal
    # lookup is needed (service-layer org scoping still applies downstream).
    if current_user is None or current_user.get("role") == "admin":
        return {
            "lead": None, "deal": None, "deal_id": None,
            "operator_id": (
                current_user.get("operator_id") if current_user else None
            ),
            "is_admin": True,
            "is_disposition_owner": False,
            "is_disposition_collaborator": False,
            "is_manager_in_scope": False,
            "can_prepare": True, "can_approve": True, "can_view": True,
            "phase5d": phase5d_enabled(),
        }

    lead = await db.fetchrow(
        "SELECT id, organization_id, assigned_representative_id, "
        "opportunity_owner_operator_id, acquired_by_operator_id "
        "FROM leads WHERE id = $1 AND deleted_at IS NULL",
        lead_id,
    )
    lead_row = dict(lead) if lead is not None else None
    if lead_row is None:
        raise MarketingAccessError("Lead not found.", status_code=404)
    lead_org = lead_row.get("organization_id")
    if organization_id and lead_org not in (None, organization_id):
        raise MarketingAccessError("Lead not found.", status_code=404)

    result: dict[str, Any] = {
        "lead": lead_row,
        "deal": None,
        "deal_id": None,
        "operator_id": None,
        "is_admin": False,
        "is_disposition_owner": False,
        "is_disposition_collaborator": False,
        "is_manager_in_scope": False,
        "can_prepare": False,
        "can_approve": False,
        "can_view": False,
        "phase5d": phase5d_enabled(),
    }

    role = current_user.get("role") or ""

    if not result["phase5d"]:
        # Legacy behavior: admin-only marketing/distribution operations.
        raise MarketingAccessError(
            "Buyer marketing operations require an administrator.", status_code=403
        )

    operator = await _live_operator(db, current_user.get("operator_id"))
    if operator is None or not operator.get("is_active"):
        raise MarketingAccessError("Your account is not active.", status_code=403)
    actor_id = operator["id"]
    actor_org = operator.get("organization_id")
    if lead_org and actor_org != lead_org:
        raise MarketingAccessError("Lead not found.", status_code=404)
    if organization_id and actor_org != organization_id:
        raise MarketingAccessError("Lead not found.", status_code=404)
    if is_training_restricted(
        role=operator.get("role"),
        training_required=bool(operator.get("training_required", 0)),
        training_qualified_at=operator.get("training_qualified_at"),
        training_requalification_required=bool(
            operator.get("training_requalification_required", 0)
        ),
    ):
        raise MarketingAccessError(
            "Complete training qualification before working buyer marketing.",
            status_code=403,
        )

    # Live role/capabilities from DB (session caches may be stale).
    live_role = operator.get("role") or role
    if live_role == "admin":
        result.update({
            "is_admin": True, "can_prepare": True, "can_approve": True,
            "can_view": True, "operator_id": actor_id,
        })
        return result

    deal = await _deal_for_lead(db, lead_id, lead_org)
    result["deal"] = deal
    result["deal_id"] = deal.get("deal_id") if deal else None
    result["operator_id"] = actor_id

    is_owner = False
    is_collaborator = False
    if deal:
        resp = await db.fetchrow(
            """
            SELECT operator_id FROM deal_responsibilities
            WHERE deal_id = $1 AND department = 'dispositions'
              AND operator_id IS NOT NULL
            """,
            deal["deal_id"],
        )
        is_owner = bool(resp and resp["operator_id"] == actor_id)
        collab = await db.fetchrow(
            """
            SELECT 1 FROM deal_collaborators
            WHERE deal_id = $1 AND operator_id = $2
              AND role = 'dispositions' AND removed_at IS NULL
            LIMIT 1
            """,
            deal["deal_id"],
            actor_id,
        )
        is_collaborator = collab is not None

    is_manager_in_scope = False
    involved: set[str] = set()
    if live_role == "manager":
        team_rows = await db.fetch(
            """
            SELECT id FROM operators
            WHERE manager_id = $1 AND is_active = 1
              AND ($2::TEXT IS NULL OR organization_id = $2)
            """,
            actor_id,
            actor_org,
        )
        team = {str(r["id"]) for r in team_rows}
        team.add(actor_id)
        if deal:
            involved = await _deal_involvement_ids(db, deal, lead_row)
        else:
            for key in (
                "assigned_representative_id", "opportunity_owner_operator_id",
                "acquired_by_operator_id",
            ):
                if lead_row.get(key):
                    involved.add(str(lead_row[key]))
        is_manager_in_scope = bool(involved & team)

    disposition_participant = is_owner or is_collaborator or is_manager_in_scope
    can_prepare_cap = bool(operator.get("can_prepare_buyer_marketing", 0))
    can_approve_cap = bool(operator.get("can_approve_buyer_marketing", 0))

    result.update({
        "is_disposition_owner": is_owner,
        "is_disposition_collaborator": is_collaborator,
        "is_manager_in_scope": is_manager_in_scope,
        "can_prepare": bool(disposition_participant and can_prepare_cap),
        "can_approve": bool(can_approve_cap and disposition_participant),
        "can_view": bool(disposition_participant),
    })
    return result


async def require_marketing_action(
    db: Any,
    *,
    lead_id: str,
    organization_id: Optional[str],
    current_user: Optional[dict],
    action: str,
) -> dict[str, Any]:
    """Authorize `view`, `prepare`, or `approve` for a lead's deal."""
    access = await resolve_marketing_access(
        db, lead_id=lead_id, organization_id=organization_id,
        current_user=current_user,
    )
    flag = {
        "view": "can_view",
        "prepare": "can_prepare",
        "approve": "can_approve",
    }.get(action)
    if flag is None:
        raise MarketingAccessError("Unknown marketing action.", status_code=403)
    if not access.get(flag):
        if action == "approve":
            raise MarketingAccessError(
                "Approving buyer marketing requires explicit approval capability "
                "and current deal-scoped marketing authorization.",
                status_code=403,
            )
        if action == "prepare":
            raise MarketingAccessError(
                "Preparing buyer marketing requires disposition responsibility "
                "(or scoped manager oversight) and the marketing preparation capability.",
                status_code=403,
            )
        raise MarketingAccessError(
            "You do not have access to this deal's marketing.", status_code=403
        )
    return access
