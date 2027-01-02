"""
backend/lists/service.py

Service layer for the explicit List Claiming engine.

Rules (per Phase 5A design):
- An employee may hold at most MAX_ACTIVE_CLAIMS claimed lists at once,
  across both Prospect and Agent lists. Admins are exempt from the cap.
- Non-admin roles may only claim list types covered by their access scopes
  (prospect_dialer_access / agent_dialer_access / buyer_dialer_access).
  Admins bypass scope checks.
- Claims are atomic: the UPDATE only succeeds while the list is unclaimed,
  so two callers can never claim the same list concurrently.
- Unclaiming is allowed for the claim owner; admins may force-release any list.
- Deleting a list (ADMIN only) soft-deletes the list plus every member
  prospect/agent, releasing the claim in the same transaction. Seeded system
  lists are protected from deletion.
- Any authenticated caller with the matching dialer scope may create a custom
  list; names are unique per organization + list type (case-insensitive,
  whitespace-collapsed) so two sidebar rows never look identical.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.deps import ROLE_ADMIN
from core.demo import shared_org_visible
from core.feature_flags import inventory_allocation_enabled
from core.models import DEFAULT_ORG_ID
from db.system_lists import SYSTEM_LIST_IDS_SET

logger = logging.getLogger(__name__)

MAX_ACTIVE_CLAIMS = 2

CLAIM_LIMIT_MESSAGE = (
    "You have reached your limit of 2 active claimed lists. "
    "Please unclaim or finish a list before claiming a new one."
)

# Seeded system lists are shared infrastructure and must never be deleted.
# The canonical registry is the single source, so a newly seeded list is
# protected automatically instead of needing a second hand-maintained copy.
SYSTEM_LIST_IDS = SYSTEM_LIST_IDS_SET


class ListNotFoundError(Exception):
    """Raised when the target campaign list does not exist."""


class SystemListProtectedError(Exception):
    """Raised when deletion is attempted on a seeded system list."""


class ClaimRetiredError(Exception):
    """Raised when a claim write is attempted while Phase 3 allocation is on."""


class ListArchiveBlockedError(Exception):
    """Raised when archiving would orphan available shared inventory."""


class DuplicateListNameError(Exception):
    """Raised when a live list with the same name already exists in scope."""

    def __init__(self, name: str):
        super().__init__("Campaign list already exists")
        self.name = name


class InvalidListNameError(Exception):
    """Raised when a list name is blank after whitespace normalization."""


class AlreadyClaimedError(Exception):
    """Raised when the list is already claimed by another caller."""

    def __init__(self, claimed_by_name: Optional[str] = None):
        super().__init__("List already claimed")
        self.claimed_by_name = claimed_by_name


class ClaimLimitReachedError(Exception):
    """Raised when the caller already holds the maximum number of claims."""


class ScopeForbiddenError(Exception):
    """Raised when the caller lacks the dialer scope for this list type."""


class NotClaimOwnerError(Exception):
    """Raised when a non-admin tries to unclaim someone else's list."""


class ListClaimService:
    """Service class for campaign list claiming operations."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    async def _get_list(self, conn: asyncpg.Connection, list_id: str) -> Optional[dict]:
        row = await conn.fetchrow(
            """
            SELECT cl.id, cl.name, cl.list_type,
                   cl.is_directory,
                   cl.claimed_by_user_id, cl.claimed_at, cl.organization_id,
                   TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, '')) AS claimed_by_name,
                   op.username AS claimed_by_username
            FROM campaign_lists cl
            LEFT JOIN operators op ON op.id = cl.claimed_by_user_id
            WHERE cl.id = $1 AND cl.deleted_at IS NULL
            """,
            list_id,
        )
        return dict(row) if row else None

    @staticmethod
    def _check_tenant_scope(lst: dict, user: dict) -> None:
        """
        P1-5: a list owned by another organization is invisible (reported as
        not-found so its existence never leaks). Lists with no owner
        organization are seeded system lists — shared across real
        organizations, but never visible to demo or training identities.
        """
        list_org = lst.get("organization_id")
        user_org = user.get("organization_id")
        if list_org and user_org and list_org != user_org:
            raise ListNotFoundError(lst.get("id"))
        if list_org is None and user_org and not shared_org_visible(user_org):
            raise ListNotFoundError(lst.get("id"))

    @staticmethod
    def _scope_denial(list_type: str, user: dict) -> Optional[str]:
        """Return the missing scope label for a non-admin caller, else None.

        AGENT lists need agent_dialer_access, BUYER lists need
        buyer_dialer_access, and everything else is a prospect list.
        """
        if user.get("role") == ROLE_ADMIN:
            return None
        normalized = (list_type or "PROSPECT").upper()
        if normalized == "AGENT":
            return None if user.get("agent_dialer_access", False) else "agent"
        if normalized == "BUYER":
            return None if user.get("buyer_dialer_access", False) else "buyer"
        return None if user.get("prospect_dialer_access", False) else "prospect"

    @staticmethod
    def _display_name(user: dict) -> str:
        full = f"{user.get('first_name') or ''} {user.get('last_name') or ''}".strip()
        return full or user.get("username") or "Unknown"

    async def create_list(self, name: str, list_type: str, user: dict) -> dict:
        """
        Create a custom campaign list owned by the caller's organization.

        Duplicate names are rejected with DuplicateListNameError (409 at the
        HTTP layer). campaign_lists.name has no unique index, so same-name
        creators are serialized with a transaction-scoped advisory lock — the
        same idiom the scrape get-or-create path uses — and then checked under
        the lock. Adding a real unique index would require merging or renaming
        existing duplicate rows first.

        Admins bypass the dialer-scope gate; everyone else needs the scope
        matching the list type (agent, buyer, or prospect).
        """
        normalized_type = (list_type or "PROSPECT").upper()
        denial = self._scope_denial(normalized_type, user)
        if denial:
            raise ScopeForbiddenError(denial)

        clean_name = " ".join(str(name or "").split())
        if not clean_name:
            # Schema validation rejects blanks; keep the service safe for
            # direct callers (tests, future internal use).
            raise InvalidListNameError()

        # A caller without an organization still gets a private, non-shared
        # list (organization_id NULL means "seeded system list, shared by all").
        organization_id = user.get("organization_id") or DEFAULT_ORG_ID
        list_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    f"campaign-list:{organization_id}:{normalized_type}:{clean_name.lower()}",
                )
                existing = await conn.fetchrow(
                    """
                    SELECT id FROM campaign_lists
                    WHERE deleted_at IS NULL
                      AND list_type = $2
                      AND organization_id IS NOT DISTINCT FROM $3
                      AND LOWER(TRIM(name)) = LOWER($1)
                    LIMIT 1
                    """,
                    clean_name, normalized_type, organization_id,
                )
                if existing:
                    raise DuplicateListNameError(clean_name)

                await conn.execute(
                    """
                    INSERT INTO campaign_lists (id, name, list_type, created_at, organization_id)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    list_id, clean_name, normalized_type, now, organization_id,
                )

        return {
            "id": list_id,
            "name": clean_name,
            "list_type": normalized_type,
            "is_directory": False,
            "created_at": now,
        }

    async def claim_list(self, list_id: str, user: dict) -> dict:
        if inventory_allocation_enabled():
            raise ClaimRetiredError("List claiming is retired under shared inventory allocation.")
        """
        Atomically claim a list for the given operator.

        Raises ListNotFoundError, ScopeForbiddenError, ClaimLimitReachedError,
        or AlreadyClaimedError.
        """
        is_admin = user.get("role") == ROLE_ADMIN
        now = datetime.now(timezone.utc).isoformat()

        async with self.db.acquire() as conn:
            async with conn.transaction():
                lst = await self._get_list(conn, list_id)
                if not lst:
                    raise ListNotFoundError(list_id)
                self._check_tenant_scope(lst, user)

                # Scope gate for non-admin roles (admins dial everything).
                if not is_admin:
                    list_type = (lst.get("list_type") or "PROSPECT").upper()
                    denial = self._scope_denial(list_type, user)
                    if denial:
                        raise ScopeForbiddenError(denial)

                    # Max-N active-claims cap folded INTO the atomic claim: the
                    # count is evaluated by the same statement that grants the
                    # claim, so two concurrent claims can never together exceed
                    # the cap (the old read-then-claim COUNT was a TOCTOU).
                    # Soft-deleted lists no longer consume a claim slot. The
                    # first disjunct still allows an idempotent re-claim of a
                    # list you already own even when at the cap.
                    claimed_row = await conn.fetchrow(
                        """
                        UPDATE campaign_lists
                        SET claimed_by_user_id = $1, claimed_at = $2
                        WHERE id = $3 AND deleted_at IS NULL
                          AND (claimed_by_user_id IS NULL OR claimed_by_user_id = $1)
                          AND (claimed_by_user_id = $1
                               OR (SELECT COUNT(*) FROM campaign_lists
                                     WHERE claimed_by_user_id = $1 AND deleted_at IS NULL) < $4)
                        RETURNING id
                        """,
                        user["operator_id"], now, list_id, MAX_ACTIVE_CLAIMS,
                    )
                    if claimed_row is None:
                        # The row is either owned by someone else or the cap
                        # blocked a free list — discriminate for the caller.
                        current = await self._get_list(conn, list_id)
                        owner = (current or {}).get("claimed_by_user_id")
                        if owner not in (None, user["operator_id"]):
                            raise AlreadyClaimedError(
                                (current or {}).get("claimed_by_name")
                                or (current or {}).get("claimed_by_username")
                            )
                        raise ClaimLimitReachedError()
                else:
                    # Admins bypass the cap: plain atomic claim (still cannot
                    # steal a list another operator holds).
                    claimed_row = await conn.fetchrow(
                        """
                        UPDATE campaign_lists
                        SET claimed_by_user_id = $1, claimed_at = $2
                        WHERE id = $3 AND deleted_at IS NULL
                          AND (claimed_by_user_id IS NULL OR claimed_by_user_id = $1)
                        RETURNING id
                        """,
                        user["operator_id"], now, list_id,
                    )
                    if claimed_row is None:
                        current = await self._get_list(conn, list_id)
                        raise AlreadyClaimedError(
                            (current or {}).get("claimed_by_name")
                            or (current or {}).get("claimed_by_username")
                        )

                claimed = await self._get_list(conn, list_id)

        return {
            "list_id": claimed["id"],
            "list_name": claimed["name"],
            "claimed_by_user_id": claimed["claimed_by_user_id"],
            "claimed_by_name": self._display_name(user),
            "claimed_at": claimed["claimed_at"],
        }

    async def unclaim_list(self, list_id: str, user: dict) -> dict:
        if inventory_allocation_enabled():
            raise ClaimRetiredError("List claiming is retired under shared inventory allocation.")
        """
        Release a claim. The owner may unclaim their own list; admins may
        force-release any list (the "Admin Release" action).
        """
        is_admin = user.get("role") == ROLE_ADMIN

        async with self.db.acquire() as conn:
            async with conn.transaction():
                lst = await self._get_list(conn, list_id)
                if not lst:
                    raise ListNotFoundError(list_id)
                self._check_tenant_scope(lst, user)

                if lst["claimed_by_user_id"] and lst["claimed_by_user_id"] != user["operator_id"] and not is_admin:
                    raise NotClaimOwnerError(list_id)

                await conn.execute(
                    """
                    UPDATE campaign_lists
                    SET claimed_by_user_id = NULL, claimed_at = NULL
                    WHERE id = $1
                    """,
                    list_id,
                )

        # In-app notification (best-effort): when an admin force-releases
        # someone else's claim, the previous owner must learn their working
        # list is gone — otherwise they only find out when the dialer shows
        # nothing. Optional tier; per-recipient dedupe keeps retries silent.
        if is_admin and lst["claimed_by_user_id"] and lst["claimed_by_user_id"] != user["operator_id"]:
            try:
                from notifications.service import NotificationService

                await NotificationService(self.db).emit(
                    event_type="list.claim_released",
                    organization_id=user.get("organization_id") or lst.get("organization_id"),
                    title="Your list claim was released",
                    body=(
                        f"{self._display_name(user)} released your claim on "
                        f"\"{lst['name']}\"."
                    ),
                    entity_type="list",
                    entity_id=list_id,
                    recipient_operator_ids=[lst["claimed_by_user_id"]],
                    link="/dashboard",
                )
            except Exception:
                logger.exception(
                    "list.claim_released notification emit failed for list %s (best-effort)",
                    list_id,
                )

        return {
            "list_id": lst["id"],
            "list_name": lst["name"],
            "claimed_by_user_id": None,
            "claimed_by_name": None,
            "claimed_at": None,
        }

    async def release_all_for_operator(self, conn: asyncpg.Connection, operator_id: str) -> None:
        """Release every list claimed by an operator (used on deactivation)."""
        await conn.execute(
            """
            UPDATE campaign_lists
            SET claimed_by_user_id = NULL, claimed_at = NULL
            WHERE claimed_by_user_id = $1
            """,
            operator_id,
        )

    async def delete_list(self, list_id: str, user: dict) -> dict:
        """
        Soft-delete a campaign list together with every member it contains.

        Transactional cascade (one unit of work — a crash never leaves the
        list gone with its prospects/agents/buyers live, or vice versa):
        1. Trash all leads assigned to the list (they surface on the Trash
           page's Leads/Prospects sections).
        2. Trash all agents assigned to the list (Trash page's Agents section).
        3. Trash all buyers assigned to the list (buyer dialer queues).
        4. Clear the list's claim and soft-delete the list itself.

        Seeded system lists are protected: raising SystemListProtectedError
        keeps shared dialer infrastructure intact.
        """
        now = datetime.now(timezone.utc).isoformat()

        async with self.db.acquire() as conn:
            async with conn.transaction():
                lst = await self._get_list(conn, list_id)
                if not lst:
                    raise ListNotFoundError(list_id)
                self._check_tenant_scope(lst, user)
                if lst["id"] in SYSTEM_LIST_IDS:
                    raise SystemListProtectedError(lst["id"])

                # Phase 3: normal deletion is replaced by archiving. Contacts,
                # ownership, memberships and acquisition history stay attached.
                if inventory_allocation_enabled():
                    from inventory.eligibility import ENTITY_CONFIG, available_sql

                    domain = {"AGENT": "agent", "BUYER": "buyer", "PROSPECT": "lead"}.get(
                        str(lst.get("list_type") or "").upper(), "lead"
                    )
                    cfg = ENTITY_CONFIG[domain]
                    available = await conn.fetchval(
                        f"""
                        SELECT COUNT(*) FROM {cfg['table']} c
                        WHERE c.deleted_at IS NULL
                          AND (c.original_campaign_list_id = $1 OR c.list_id = $1)
                          AND {available_sql(domain, 'c')}
                        """,
                        list_id,
                    ) or 0
                    if int(available) > 0:
                        raise ListArchiveBlockedError(
                            f"Cannot archive while {available} contacts remain available to pull. Allocate them first."
                        )
                    await conn.execute(
                        """
                        UPDATE campaign_lists
                        SET archived_at = COALESCE(archived_at, $1),
                            archived_by_operator_id = COALESCE(archived_by_operator_id, $2),
                            claimed_by_user_id = NULL, claimed_at = NULL
                        WHERE id = $3 AND deleted_at IS NULL
                        """,
                        now, user.get("operator_id"), list_id,
                    )
                    return {
                        "list_id": lst["id"],
                        "list_name": lst["name"],
                        "trashed_prospects": 0,
                        "trashed_agents": 0,
                        "message": (
                            f'Archived campaign "{lst["name"]}". Contacts, ownership, '
                            "acquisition and campaign history were preserved."
                        ),
                    }

                # Phase 1 (campaign deletion semantics): deleting/retiring a
                # campaign NEVER deletes contacts, relationships, ownership,
                # history or other memberships. Contacts pointing at the
                # retired list as their legacy operational pointer are
                # detached safely; durable memberships are deactivated with
                # history preserved; the list itself is soft-deleted.
                await conn.execute(
                    """
                    UPDATE campaign_memberships
                    SET removed_at = $1, removal_reason = 'campaign_deleted'
                    WHERE campaign_list_id = $2 AND removed_at IS NULL
                    """,
                    now, list_id,
                )
                prospects = await conn.execute(
                    """
                    UPDATE leads
                    SET list_id = NULL, updated_at = $1
                    WHERE list_id = $2 AND deleted_at IS NULL
                    """,
                    now, list_id,
                )
                agents = await conn.execute(
                    """
                    UPDATE agents
                    SET list_id = NULL, updated_at = $1
                    WHERE list_id = $2 AND deleted_at IS NULL
                    """,
                    now, list_id,
                )
                buyers = await conn.execute(
                    """
                    UPDATE buyers
                    SET list_id = NULL, updated_at = $1
                    WHERE list_id = $2 AND deleted_at IS NULL
                    """,
                    now, list_id,
                )

                # Release the claim (callers must never keep a deleted list
                # locked) and hide the list from every read path.
                await conn.execute(
                    """
                    UPDATE campaign_lists
                    SET deleted_at = $1, claimed_by_user_id = NULL, claimed_at = NULL
                    WHERE id = $2 AND deleted_at IS NULL
                    """,
                    now, list_id,
                )

        detached_total = int(prospects.split()[-1]) + int(agents.split()[-1]) + int(buyers.split()[-1])
        return {
            "list_id": lst["id"],
            "list_name": lst["name"],
            "trashed_prospects": 0,
            "trashed_agents": 0,
            "message": (
                f"Deleted list \"{lst['name']}\". All contacts, relationships, "
                f"ownership and history were preserved"
                + (
                    f"; {detached_total} contact(s) were detached from this retired campaign."
                    if detached_total
                    else "."
                )
            ),
        }
