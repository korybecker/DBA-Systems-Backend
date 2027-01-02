"""
backend/lists/memberships.py

Durable contact-oriented campaign membership service.

Campaign membership answers "which campaigns does this contact belong to"
independently of relationship status, operational dialer queues and
acquisition attribution. The legacy scalar `list_id` remains temporarily as
the current operational queue pointer / compatibility mechanism; durable
memberships live in `campaign_memberships` (polymorphic lead/agent/buyer,
consistent with `contact_reservations`).

Classification (Phase 1):
- Custom, market, directory and source-based campaigns -> durable membership.
- Nurture / Active Relationships / Dormant -> derived from relationship
  status, NOT membership rows.
- No Answer / Call Again / Callbacks / Callbacks Unknown / Texted Back /
  Facebook Inbound / Facebook No Answer -> existing operational queue logic,
  NOT membership rows.

This module centralizes membership writes, the legacy list_id -> membership
compatibility hook, membership-aware contact filtering, and automatic
campaign retirement.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Iterable, Optional

from core.demo import shared_org_visible

ENTITY_TYPE_TO_LIST_TYPE = {
    "lead": "PROSPECT",
    "agent": "AGENT",
    "buyer": "BUYER",
}

# System lists that must NEVER be treated as durable campaign memberships:
# operational queues and relationship-status-derived lists.
NON_MEMBERSHIP_SYSTEM_LISTS: dict[str, frozenset[str]] = {
    "agent": frozenset(
        {
            "agent-no-answer-list",
            "agent-texted-back-list",
            "agent-callbacks-list",
            "agent-call-again-list",
            "agent-nurture-list",
            "agent-active-deals-list",
        }
    ),
    "buyer": frozenset(
        {
            "buyer-active-deals-list",
            "buyer-nurture-list",
            "buyer-no-answer-list",
            "buyer-call-again-list",
            "buyer-texted-back-list",
            "buyer-callbacks-list",
        }
    ),
    "lead": frozenset(
        {
            "prospect-no-answer-list",
            "prospect-callbacks-list",
            "prospect-callbacks-unknown-list",
            "prospect-nurture-list",
            "prospect-call-again-list",
            "prospect-texted-back-list",
            "prospect-facebook-list",
            "prospect-facebook-no-answer-list",
        }
    ),
}


class MembershipValidationError(ValueError):
    """Raised when a membership request violates list/entity/org rules."""


def is_durable_campaign_list(entity_type: str, list_row: dict) -> bool:
    """Return True when a campaign list can hold durable memberships."""
    if not list_row:
        return False
    list_id = list_row.get("id")
    list_type = (list_row.get("list_type") or "").upper()
    expected = ENTITY_TYPE_TO_LIST_TYPE.get(entity_type)
    if list_type and expected and list_type != expected:
        return False
    if list_id in NON_MEMBERSHIP_SYSTEM_LISTS.get(entity_type, frozenset()):
        return False
    return True


def list_matches_membership_entity(entity_type: str, list_row: dict) -> bool:
    """Validate that a list belongs to the entity type (raising on mismatch)."""
    list_type = (list_row.get("list_type") or "").upper()
    expected = ENTITY_TYPE_TO_LIST_TYPE.get(entity_type)
    if expected and list_type and list_type != expected:
        raise MembershipValidationError(
            f"Campaign list '{list_row.get('id')}' is not a {expected} list."
        )
    if list_row.get("is_buyer_list") and entity_type != "buyer":
        raise MembershipValidationError(
            "Buyer-oriented campaign lists can only contain buyers."
        )
    return True


def membership_queue_condition(
    entity_alias: str,
    entity_type: str,
    list_param_sql: str,
) -> str:
    """
    SQL predicate selecting contacts associated with a campaign list through
    either the legacy list_id pointer or a durable active membership.
    """
    return (
        f"({entity_alias}.list_id = {list_param_sql} OR EXISTS ("
        f"SELECT 1 FROM campaign_memberships cm "
        f"WHERE cm.entity_type = '{entity_type}' "
        f"AND cm.entity_id = {entity_alias}.id "
        f"AND cm.campaign_list_id = {list_param_sql} "
        f"AND cm.removed_at IS NULL))"
    )


async def _load_list(executor, campaign_list_id: str) -> Optional[dict]:
    try:
        row = await executor.fetchrow(
            """
            SELECT id, name, list_type, is_buyer_list, is_directory,
                   organization_id, auto_prune, deleted_at
            FROM campaign_lists
            WHERE id = $1 AND deleted_at IS NULL
            """,
            campaign_list_id,
        )
    except Exception:
        return None
    return dict(row) if row else None


async def add_membership(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    campaign_list_id: str,
    organization_id: Optional[str] = None,
    actor_operator_id: Optional[str] = None,
    origin: str = "manual",
) -> Optional[str]:
    """
    Idempotently add an active campaign membership.

    Returns the membership id (existing or new), or None when the list is not
    a durable campaign for this entity type / is not visible to the org.
    """
    if not entity_id or not campaign_list_id:
        return None
    list_row = await _load_list(executor, campaign_list_id)
    if list_row is None:
        return None
    if not list_matches_membership_entity(entity_type, list_row):
        return None
    if not is_durable_campaign_list(entity_type, list_row):
        return None
    list_org = list_row.get("organization_id")
    if list_org and organization_id and list_org != organization_id:
        return None
    if list_org is None and organization_id and not shared_org_visible(organization_id):
        # Demo/training identities must never attach memberships to shared or
        # live company campaigns.
        return None

    existing = await executor.fetchrow(
        """
        SELECT id FROM campaign_memberships
        WHERE entity_type = $1 AND entity_id = $2
          AND campaign_list_id = $3 AND removed_at IS NULL
        LIMIT 1
        """,
        entity_type,
        entity_id,
        campaign_list_id,
    )
    if existing:
        return dict(existing).get("id")

    membership_id = str(uuid.uuid4())
    await executor.execute(
        """
        INSERT INTO campaign_memberships (
            id, organization_id, entity_type, entity_id, campaign_list_id,
            added_at, added_by_operator_id, membership_origin
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT DO NOTHING
        """,
        membership_id,
        organization_id or list_org,
        entity_type,
        entity_id,
        campaign_list_id,
        datetime.now(timezone.utc).isoformat(),
        actor_operator_id,
        origin,
    )
    return membership_id


async def add_membership_for_list_if_durable(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    list_id: Optional[str],
    organization_id: Optional[str],
    actor_operator_id: Optional[str] = None,
    origin: str = "list_move",
) -> Optional[str]:
    """
    Compatibility hook called whenever a contact's legacy list_id is set.

    Only durable campaign lists create a membership row; operational queues
    and relationship lists are ignored so a queue move never destroys or
    fabricates campaign membership.
    """
    if not list_id:
        return None
    try:
        return await add_membership(
            executor,
            entity_type=entity_type,
            entity_id=entity_id,
            campaign_list_id=list_id,
            organization_id=organization_id,
            actor_operator_id=actor_operator_id,
            origin=origin,
        )
    except Exception:
        # Compatibility hook must never break existing list-move endpoints
        # when a test double / legacy list shape is encountered.
        return None


async def remove_membership(
    executor,
    *,
    membership_id: Optional[str] = None,
    entity_type: Optional[str] = None,
    entity_id: Optional[str] = None,
    campaign_list_id: Optional[str] = None,
    actor_operator_id: Optional[str] = None,
    reason: Optional[str] = None,
) -> bool:
    """Deactivate one active membership preserving the historical row."""
    now = datetime.now(timezone.utc).isoformat()
    if membership_id:
        result = await executor.execute(
            """
            UPDATE campaign_memberships
            SET removed_at = $1, removed_by_operator_id = $2, removal_reason = $3
            WHERE id = $4 AND removed_at IS NULL
            """,
            now,
            actor_operator_id,
            reason,
            membership_id,
        )
    else:
        if not (entity_type and entity_id and campaign_list_id):
            return False
        result = await executor.execute(
            """
            UPDATE campaign_memberships
            SET removed_at = $1, removed_by_operator_id = $2, removal_reason = $3
            WHERE entity_type = $4 AND entity_id = $5
              AND campaign_list_id = $6 AND removed_at IS NULL
            """,
            now,
            actor_operator_id,
            reason,
            entity_type,
            entity_id,
            campaign_list_id,
        )
    try:
        return int(str(result).split()[-1]) > 0
    except (ValueError, IndexError):
        return False


async def deactivate_memberships_for_campaign(
    executor,
    campaign_list_id: str,
    *,
    actor_operator_id: Optional[str] = None,
    reason: str = "campaign_deleted",
) -> int:
    """Deactivate every active membership of a retired campaign list."""
    now = datetime.now(timezone.utc).isoformat()
    result = await executor.execute(
        """
        UPDATE campaign_memberships
        SET removed_at = $1, removed_by_operator_id = $2, removal_reason = $3
        WHERE campaign_list_id = $4 AND removed_at IS NULL
        """,
        now,
        actor_operator_id,
        reason,
        campaign_list_id,
    )
    try:
        return int(str(result).split()[-1])
    except (ValueError, IndexError):
        return 0


async def get_memberships_for_entity(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    include_removed: bool = False,
) -> list[dict]:
    """Return campaign memberships for one contact, newest first."""
    removed_clause = "" if include_removed else "AND cm.removed_at IS NULL"
    rows = await executor.fetch(
        f"""
        SELECT cm.id, cm.entity_type, cm.entity_id, cm.campaign_list_id,
               cm.added_at, cm.added_by_operator_id, cm.membership_origin,
               cm.removed_at, cm.removed_by_operator_id, cm.removal_reason,
               cl.name AS campaign_list_name, cl.list_type
        FROM campaign_memberships cm
        LEFT JOIN campaign_lists cl ON cl.id = cm.campaign_list_id
        WHERE cm.entity_type = $1 AND cm.entity_id = $2 {removed_clause}
        ORDER BY cm.added_at DESC, cm.id DESC
        """,
        entity_type,
        entity_id,
    )
    return [dict(row) for row in rows]


async def attach_memberships(
    executor,
    *,
    entity_type: str,
    rows: list[dict],
    id_key: str = "id",
) -> list[dict]:
    """Attach `campaign_memberships` lists to a batch of contact rows."""
    if not rows:
        return rows
    ids = [row.get(id_key) for row in rows if row.get(id_key)]
    if not ids:
        return rows
    try:
        membership_rows = await executor.fetch(
            """
            SELECT cm.id, cm.entity_type, cm.entity_id, cm.campaign_list_id,
                   cm.added_at, cm.added_by_operator_id, cm.membership_origin,
                   cl.name AS campaign_list_name, cl.list_type
            FROM campaign_memberships cm
            LEFT JOIN campaign_lists cl ON cl.id = cm.campaign_list_id
            WHERE cm.entity_type = $1 AND cm.entity_id = ANY($2::TEXT[])
              AND cm.removed_at IS NULL
            ORDER BY cm.added_at DESC, cm.id DESC
            """,
            entity_type,
            ids,
        )
    except Exception:
        membership_rows = []
    grouped: dict[str, list[dict]] = {}
    for membership in membership_rows:
        entry = dict(membership)
        grouped.setdefault(entry.get("entity_id"), []).append(entry)
    for row in rows:
        row["campaign_memberships"] = grouped.get(row.get(id_key), [])
    return rows


async def prune_empty_auto_list(executor, list_id: Optional[str]) -> None:
    """
    Retire an empty ingestion-created auto-prune campaign list.

    Emptiness is determined by active durable memberships and remaining
    operational list_id references across all three contact tables — not by
    list_id alone. Manually created lists and system lists are never pruned.
    """
    if not list_id:
        return
    from core.feature_flags import inventory_allocation_enabled
    if inventory_allocation_enabled():
        # Phase 3: exhausted campaigns stay accessible as archives.
        return
    try:
        now = datetime.now(timezone.utc).isoformat()
        await executor.execute(
            """
            UPDATE campaign_lists
            SET deleted_at = $1
            WHERE id = $2
              AND deleted_at IS NULL
              AND auto_prune = 1
              AND NOT EXISTS (
                  SELECT 1 FROM campaign_memberships cm
                  WHERE cm.campaign_list_id = $2 AND cm.removed_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM leads l
                  WHERE l.list_id = $2 AND l.deleted_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM agents a
                  WHERE a.list_id = $2 AND a.deleted_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM buyers b
                  WHERE b.list_id = $2 AND b.deleted_at IS NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM buyer_markets bm
                  WHERE bm.campaign_list_id = $2
              )
            """,
            now,
            list_id,
        )
    except Exception:
        # Test doubles / databases without the optional tables are tolerated.
        return


async def membership_campaign_ids_for_entities(
    executor, entity_type: str, entity_ids: Iterable[str]
) -> dict[str, set[str]]:
    """Return mapping entity_id -> set of active campaign ids (for tests/tools)."""
    ids = list(entity_ids)
    if not ids:
        return {}
    rows = await executor.fetch(
        """
        SELECT entity_id, campaign_list_id
        FROM campaign_memberships
        WHERE entity_type = $1 AND entity_id = ANY($2::TEXT[])
          AND removed_at IS NULL
        """,
        entity_type,
        ids,
    )
    result: dict[str, set[str]] = {}
    for row in rows:
        entry = dict(row)
        result.setdefault(entry["entity_id"], set()).add(entry["campaign_list_id"])
    return result
