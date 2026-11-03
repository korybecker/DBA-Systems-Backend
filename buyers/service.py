"""
backend/buyers/service.py

BuyerService: all SQL and business rules for the buyer-blaster module.

Owns:
- buyer CRUD (admin-managed + public self-signup with restore-on-resign)
- buyer_markets (multiple markets per buyer; city NULL = entire state)
- market matching: parse a lead's free-text address into (city, state) and
  return every active buyer whose markets contain that lead
- the blast_queue / blast_recipients approval-queue pattern: enqueue_blast is
  the idempotency gate (one awaiting/pending/in_progress blast per lead unless
  force=true) and writes the queue + recipient snapshot rows. Nothing is sent
  at enqueue time — an admin must approve the blast (approve_blast), which
  claims the row and registers the in-app background task (FastAPI
  BackgroundTasks — was previously Celery). This keeps a signed contract from
  reaching buyers before a human confirms the distribution.

Address parsing mirrors leads/service.py resolve_scraped_agent_id: split on
commas, second-to-last token = city, last token = "STATE ZIP" -> state.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg
from fastapi import BackgroundTasks

from buyers.tasks import process_buyer_blast
from core.address import parse_address_market  # re-exported canonical helper
from core.db import transaction
from core.phone import phone_key

logger = logging.getLogger(__name__)


class BuyerEmailTakenError(Exception):
    """Raised when creating/restoring a buyer whose email is already active."""


class BuyerLeadIncompleteError(Exception):
    """Raised when a prospect lead lacks the fields a buyer requires."""

    def __init__(self, missing: list[str]):
        self.missing = missing
        super().__init__("Missing: " + ", ".join(missing))


class BuyerBlastStateError(Exception):
    """Raised when a blast cannot move through the approval state machine."""


class BuyerService:
    def __init__(
        self,
        db: asyncpg.Connection,
        background_tasks: Optional[BackgroundTasks] = None,
    ):
        self.db = db
        self.background_tasks = background_tasks

    # ==========================================================================
    # BUYER CRUD
    # ==========================================================================

    async def create_buyer(
        self,
        full_name: str,
        phone: str,
        email: Optional[str],
        markets: list[dict],
        source: str = "manual",
        buyer_type: str = "buyer",
        is_nationwide: bool = False,
        organization_id: Optional[str] = None,
        facebook_url: Optional[str] = None,
        origin_lead_id: Optional[str] = None,
        origin_lead_source: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Insert a buyer plus their markets in one transaction.

        Email is optional (buyers qualified from a buyer list may only have a
        name and phone): a blank/None email is stored as NULL and skipped by
        the email-identity rules below. When an email is present it must be
        unique among active buyers:
        - active buyer with this email -> raise BuyerEmailTakenError
        - soft-deleted buyer with this email -> restore the row, replace
          markets, and update the contact fields (re-subscription)
        - no match (or no email) -> fresh insert

        `buyer_type` is 'buyer' or 'developer'; `is_nationwide` flags a buyer
        who receives every blast regardless of market (markets are typically
        empty in that case). A manual add carrying a `facebook_url` is stored
        with source='facebook' so the Buyers page can render the profile link.

        Returns the created buyer (with markets) or None on unexpected failure.
        """
        now = datetime.now(timezone.utc).isoformat()
        email = (email or "").strip() or None
        facebook_url = (facebook_url or "").strip() or None
        nationwide_flag = 1 if is_nationwide else 0
        # A manual buyer with a Facebook profile is a distinct 'facebook'
        # source; every other source (signup/dialer) is left untouched.
        if source == "manual" and facebook_url:
            source = "facebook"

        existing = None
        if email:
            existing = await self.db.fetchrow(
                "SELECT * FROM buyers WHERE LOWER(email) = LOWER($1)",
                email,
            )

        if existing and existing.get("deleted_at") is None:
            raise BuyerEmailTakenError(email)

        if existing:
            # Re-subscription: restore the soft-deleted row and refresh fields.
            buyer_id = existing["id"]
            await self.db.execute(
                """
                UPDATE buyers
                SET full_name = $1, phone = $2, email = $3,
                    source = $4, buyer_type = $5, is_nationwide = $6,
                    updated_at = $7, facebook_url = $8,
                    origin_lead_id = COALESCE($9, origin_lead_id),
                    origin_lead_source = COALESCE($10, origin_lead_source),
                    deleted_at = NULL
                WHERE id = $11
                """,
                full_name, phone, email, source, buyer_type, nationwide_flag,
                now, facebook_url, origin_lead_id, origin_lead_source, buyer_id,
            )
            await self.db.execute(
                "DELETE FROM buyer_markets WHERE buyer_id = $1", buyer_id
            )
            if markets:
                # O-20: one executemany for the whole market set.
                await self.db.executemany(
                    """
                    INSERT INTO buyer_markets (id, buyer_id, city, state, created_at)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    [
                        (str(uuid.uuid4()), buyer_id, m.get("city"), m["state"], now)
                        for m in markets
                    ],
                )
        else:
            buyer_id = str(uuid.uuid4())
            # Acquire a connection from the pool
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        INSERT INTO buyers (
                            id, organization_id, full_name, phone, email,
                            source, buyer_type, is_nationwide,
                            created_at, updated_at, facebook_url,
                            origin_lead_id, origin_lead_source
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9, $10, $11, $12)
                        """,
                        buyer_id, organization_id, full_name, phone, email,
                        source, buyer_type, nationwide_flag, now, facebook_url,
                        origin_lead_id, origin_lead_source,
                    )
                    if markets:
                        # O-20: one executemany for the whole market set.
                        await conn.executemany(
                            """
                            INSERT INTO buyer_markets (id, buyer_id, city, state, created_at)
                            VALUES ($1, $2, $3, $4, $5)
                            """,
                            [
                                (str(uuid.uuid4()), buyer_id, m.get("city"), m["state"], now)
                                for m in markets
                            ],
                        )

        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def create_buyer_from_lead(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """
        Upgrade a prospect lead into a buyer ("Qualify to Buyer").

        Contact resolution mirrors the dialer's contact model: prefer the
        promoted owner_name/owner_phone (set when a contact is verified or
        called), then fall back to the first potential_contacts entry (bulk
        imports store identity there). owner_email comes from the CSV Email
        column and is optional — a buyer-list prospect frequently has only a
        name and phone, and the upgrade must still succeed. The lead's address
        yields the (city, state) market so the new buyer can receive blasts for
        that market.

        Idempotent: qualifying a lead whose email is already an active buyer
        returns that buyer instead of raising a duplicate-email error. On
        success the prospect lead is soft-deleted (moved to trash) — it has
        been upgraded out of the prospect pool. Returns None when the lead
        does not exist.
        """
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [lead_id, organization_id] if organization_id else [lead_id]
        lead = await self.db.fetchrow(
            f"SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if lead is None:
            return None

        full_name = (lead.get("owner_name") or "").strip()
        phone = (lead.get("owner_phone") or "").strip()
        email = (lead.get("owner_email") or "").strip() or None

        potential = lead.get("potential_contacts")
        if potential and (not full_name or not phone):
            try:
                contacts = json.loads(potential)
            except (TypeError, ValueError):
                contacts = []
            if contacts:
                primary = contacts[0]
                full_name = full_name or str(primary.get("name") or "").strip()
                if not phone and primary.get("phones"):
                    phone = str(primary["phones"][0]).strip()

        missing = []
        if not full_name:
            missing.append("name")
        if not phone:
            missing.append("phone")
        if missing:
            raise BuyerLeadIncompleteError(missing)

        lead_org = lead.get("organization_id") or organization_id
        city, state = parse_address_market(lead.get("address"))
        markets = [{"city": city, "state": state}] if state else []

        try:
            buyer = await self.create_buyer(
                full_name, phone, email, markets,
                source="dialer", organization_id=lead_org,
                # Preserve the acquisition source through the upgrade: the lead
                # row is soft-deleted below, so Analytics can only attribute the
                # qualified buyer if the origin is copied here (migration 061).
                origin_lead_id=lead_id,
                origin_lead_source=lead.get("lead_source"),
            )
        except BuyerEmailTakenError:
            # Already a buyer (e.g. a retry after a partial upgrade) — treat the
            # upgrade as idempotent and return the existing record.
            existing = (
                await self.db.fetchrow(
                    "SELECT * FROM buyers WHERE LOWER(email) = LOWER($1)", email
                )
                if email
                else None
            )
            buyer = (
                await self.get_buyer_by_id(existing["id"], organization_id=lead_org)
                if existing else None
            )

        # An idempotent re-upgrade can land on an existing buyer — backfill the
        # origin without overwriting an earlier attribution.
        if buyer and buyer.get("id"):
            await self.db.execute(
                """
                UPDATE buyers
                SET origin_lead_id = COALESCE(origin_lead_id, $1),
                    origin_lead_source = COALESCE(origin_lead_source, $2)
                WHERE id = $3
                """,
                lead_id, lead.get("lead_source"), buyer["id"],
            )

        # The upgrade moves the prospect out of the prospect pool (soft-delete;
        # the row is restorable from the trash page).
        from leads.service import LeadService

        await LeadService(self.db).soft_delete_lead(
            lead_id, organization_id=organization_id
        )

        return buyer

    async def get_buyer_by_id(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Fetch one non-deleted buyer with their markets (org-scoped)."""
        org_clause = ""
        params: list = [buyer_id]
        if organization_id:
            # Shared-pool buyers (NULL org) are visible to every org.
            org_clause = " AND (organization_id IS NULL OR organization_id = $2)"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"SELECT * FROM buyers WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if row is None:
            return None
        result = dict(row)
        result["markets"] = (await self._get_markets_for_buyers([buyer_id])).get(buyer_id, [])
        return result

    async def get_buyer_by_phone(self, phone: str) -> Optional[dict]:
        """
        Look up a buyer by phone number using digit-only normalization
        (last 10 digits) on both sides — the same pattern as
        AgentService.get_agent_by_phone, so '(314) 555-1234', '314-555-1234'
        and '+1 314 555 1234' all match the same record.

        Returns None when the input carries fewer than 10 digits
        (e.g. 'N/A' placeholders from external forms) or no row matches.
        """
        key = phone_key(phone)
        if key is None:
            return None
        row = await self.db.fetchrow(
            """
            SELECT * FROM buyers
            WHERE phone_key = $1
              AND deleted_at IS NULL
            ORDER BY created_at ASC
            LIMIT 1
            """,
            key,
        )
        return dict(row) if row else None

    async def _get_markets_for_buyers(self, buyer_ids: list[str]) -> dict[str, list[dict]]:
        """Load markets for many buyer ids in one query, keyed by buyer_id."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            "SELECT id, buyer_id, city, state FROM buyer_markets "
            "WHERE buyer_id = ANY($1::TEXT[]) ORDER BY state, city",
            buyer_ids,
        )
        grouped: dict[str, list[dict]] = {}
        for row in rows:
            grouped.setdefault(row["buyer_id"], []).append(dict(row))
        return grouped

    async def list_buyers(
        self,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
        search: Optional[str] = None,
        buyer_type: Optional[str] = None,
        source: Optional[str] = None,
        market: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated active buyers, each with their markets.

        Optional filters (all ANDed):
        - `search`: case-insensitive substring over name/phone/email
        - `buyer_type` / `source`: exact match
        - `market` ('City, STATE'): buyers whose markets contain that market.
          Whole-state markets (city NULL) match every city in the state, and
          nationwide buyers always match.
        """
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["deleted_at IS NULL"]
        params: list = []
        param_idx = 1
        if organization_id:
            where_clauses.append(f"(${param_idx}::TEXT IS NULL OR organization_id IS NULL OR organization_id = ${param_idx})")
            params.append(organization_id)
            param_idx += 1

        if search:
            where_clauses.append(
                f"(full_name ILIKE ${param_idx} OR phone ILIKE ${param_idx} "
                f"OR email ILIKE ${param_idx})"
            )
            params.append(f"%{search}%")
            param_idx += 1

        if buyer_type:
            where_clauses.append(f"buyer_type = ${param_idx}")
            params.append(buyer_type)
            param_idx += 1

        if source:
            where_clauses.append(f"source = ${param_idx}")
            params.append(source)
            param_idx += 1

        if market:
            # Market filter mirrors the agents page: "City, STATE" matched
            # against the buyer's markets. A malformed value matches nothing
            # rather than silently returning every row.
            city, sep, state = market.rpartition(",")
            city = city.strip()
            state = state.strip().upper()
            if not sep or not city or len(state) != 2 or not state.isalpha():
                where_clauses.append("1 = 0")
            else:
                where_clauses.append(
                    f"""(
                        is_nationwide = 1 OR EXISTS (
                            SELECT 1 FROM buyer_markets bm
                            WHERE bm.buyer_id = buyers.id
                              AND bm.state = ${param_idx + 1}
                              AND (bm.city IS NULL OR LOWER(bm.city) = LOWER(${param_idx}))
                        )
                    )"""
                )
                params.append(city)
                params.append(state)
                param_idx += 2

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(f"SELECT COUNT(*) FROM buyers WHERE {where_sql}", *params)

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"SELECT * FROM buyers WHERE {where_sql} "
            f"ORDER BY created_at DESC LIMIT ${param_idx} OFFSET ${param_idx + 1}",
            *params,
        )

        buyers = [dict(row) for row in rows]
        markets = await self._get_markets_for_buyers([b["id"] for b in buyers])
        for buyer in buyers:
            buyer["markets"] = markets.get(buyer["id"], [])
        return buyers, total or 0

    async def update_buyer(
        self,
        buyer_id: str,
        fields: dict,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Update a buyer's contact fields and optionally replace their markets
        (when `markets` is present in fields). Org-scoped.
        """
        buyer = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if buyer is None:
            return None

        now = datetime.now(timezone.utc).isoformat()
        set_clauses = []
        params: list = []
        param_idx = 1

        for key in ("full_name", "phone", "email", "buyer_type", "is_nationwide", "facebook_url"):
            if key in fields:
                value = fields[key]
                # is_nationwide is INTEGER 0/1 in the DB; asyncpg binds Python
                # bool as boolean, so coerce explicitly.
                if key == "is_nationwide":
                    value = 1 if value else 0
                set_clauses.append(f"{key} = ${param_idx}")
                params.append(value)
                param_idx += 1

        # Keep the source in sync for manual/facebook buyers: adding a Facebook
        # URL promotes 'manual' -> 'facebook', clearing it demotes back.
        # Sources set elsewhere (public_form/dialer) are never rewritten.
        current_source = buyer.get("source")
        if current_source in ("manual", "facebook"):
            effective_url = fields.get("facebook_url", buyer.get("facebook_url"))
            desired_source = "facebook" if effective_url else "manual"
            if desired_source != current_source:
                set_clauses.append(f"source = ${param_idx}")
                params.append(desired_source)
                param_idx += 1

        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(buyer_id)
        id_idx = param_idx
        param_idx += 1

        org_clause = ""
        if organization_id:
            org_clause = f" AND (organization_id IS NULL OR organization_id = ${param_idx})"
            params.append(organization_id)

        status = await self.db.execute(
            f"""
            UPDATE buyers
            SET {', '.join(set_clauses)}
            WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        if int(status.split()[-1]) == 0:
            return None

        if "markets" in fields:
            # Acquire a connection from the pool
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        "DELETE FROM buyer_markets WHERE buyer_id = $1", buyer_id
                    )
                    if fields["markets"]:
                        # O-20: one executemany for the whole market set.
                        await conn.executemany(
                            """
                            INSERT INTO buyer_markets (id, buyer_id, city, state, created_at)
                            VALUES ($1, $2, $3, $4, $5)
                            """,
                            [
                                (str(uuid.uuid4()), buyer_id, m.get("city"), m["state"], now)
                                for m in fields["markets"]
                            ],
                        )

        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def soft_delete_buyer(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> bool:
        """Soft-delete a buyer by stamping deleted_at (never hard-delete)."""
        now = datetime.now(timezone.utc).isoformat()
        org_clause = ""
        params = [now, buyer_id]
        if organization_id:
            org_clause = " AND (organization_id IS NULL OR organization_id = $3)"
            params.append(organization_id)
        status = await self.db.execute(
            f"""
            UPDATE buyers
            SET deleted_at = $1, updated_at = $1
            WHERE id = $2 AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        return int(status.split()[-1]) > 0

    # ==========================================================================
    # MARKET MATCHING
    # ==========================================================================

    async def match_buyers_for_lead(
        self, address: Optional[str], organization_id: Optional[str] = None
    ) -> list[dict]:
        """
        Return every active buyer whose markets contain the lead's market.

        Matching rules:
        - parse (city, state) from the address; unparseable -> no match
        - state must equal the buyer market's state
        - a city-specific market matches the exact city (case-insensitive);
          a whole-state market (city NULL) matches every city in that state
        - a nationwide buyer (is_nationwide = 1) matches every lead regardless
          of state/city, even with no markets
        - buyers with organization_id NULL (shared pool) match every org;
          org-scoped buyers match only their own org's leads
        - buyers without an email are skipped: blasts are email-only, so an
          email-less buyer (e.g. qualified from a buyer list) has no address to
          send to until one is added on the Buyers page
        - buyers who opted out (do_not_contact), unsubscribed, or appear on the
          email-unsubscribe suppression list are skipped — mirrors
          MarketingService.match_buyers_for_market so the automatic Under
          Contract blast honors the same compliance rules
        """
        city, state = parse_address_market(address)
        if not state:
            return []

        rows = await self.db.fetch(
            """
            SELECT DISTINCT b.id, b.full_name, b.phone, b.email,
                   b.organization_id, b.created_at, b.updated_at, b.source,
                   b.buyer_type, b.is_nationwide
            FROM buyers b
            LEFT JOIN buyer_markets bm ON bm.buyer_id = b.id
            WHERE b.deleted_at IS NULL
              AND b.email IS NOT NULL AND b.email <> ''
              AND COALESCE(b.do_not_contact, 0) = 0
              AND COALESCE(b.email_subscribed, 1) = 1
              AND LOWER(b.email) NOT IN (
                  SELECT LOWER(email) FROM email_unsubscribes
              )
              AND (
                    b.is_nationwide = 1
                    OR (
                      bm.state = $1
                      AND (bm.city IS NULL OR LOWER(bm.city) = LOWER($2::TEXT))
                    )
                  )
              AND ($3::TEXT IS NULL OR b.organization_id IS NULL OR b.organization_id = $3)
            ORDER BY b.created_at ASC
            """,
            state, city, organization_id,
        )
        return [dict(row) for row in rows]

    # ==========================================================================
    # BLAST QUEUE (approval gate + background task dispatch)
    # ==========================================================================

    async def enqueue_blast(
        self,
        lead_id: str,
        organization_id: Optional[str] = None,
        force: bool = False,
    ) -> Optional[dict]:
        """
        Queue a buyer blast for admin approval. Nothing is emailed here.

        A signed contract (Documenso completion) or a manual stage move to
        'Under Contract' lands the blast in `awaiting_approval` with a snapshot
        of the matching buyers; `approve_blast` is the only path that moves it
        to `pending` and starts the email worker. The listing-agent toggle no
        longer implies automatic distribution to buyers.

        Idempotency gate (unless `force=True`): a partial unique index on
        blast_queue enforces at most one awaiting/pending/in_progress blast per
        lead, so the insert uses ON CONFLICT DO NOTHING. When a concurrent
        completion (or a webhook retry) loses the race, the existing active row
        is echoed — the Documenso webhook can fire repeatedly for one
        completion and must never double-queue. `force=True` (admin-triggered
        resend) first retires any active blast so a fresh one can be inserted.

        Returns the blast row dict, or None when the lead does not exist.
        """
        lead = await self.db.fetchrow(
            "SELECT id, address, organization_id FROM leads "
            "WHERE id = $1 AND deleted_at IS NULL",
            lead_id,
        )
        if lead is None:
            return None

        buyers = await self.match_buyers_for_lead(
            lead["address"], organization_id=organization_id
        )

        blast_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        blast_org = lead["organization_id"]

        # Acquire a connection from the pool (Pool has no transaction() method)
        async with transaction(self.db) as conn:
            if force:
                # Admin resend: retire any active blast so the fresh insert
                # below does not collide with the partial unique index. It is
                # cancelled, not completed — no email was ever sent for it.
                await conn.execute(
                    """
                    UPDATE blast_queue
                    SET status = 'cancelled', completed_at = $2,
                        error = 'superseded by a new blast'
                    WHERE lead_id = $1
                      AND status IN ('awaiting_approval', 'pending', 'in_progress')
                    """,
                    lead_id, now,
                )
            row = await conn.fetchrow(
                """
                INSERT INTO blast_queue (
                    id, lead_id, organization_id, status,
                    recipient_count, sent_count, created_at
                ) VALUES ($1, $2, $3, 'awaiting_approval', $4, 0, $5)
                ON CONFLICT (lead_id) WHERE status IN
                    ('awaiting_approval', 'pending', 'in_progress')
                    AND lead_id IS NOT NULL
                DO NOTHING
                RETURNING id, lead_id, organization_id, status, recipient_count, created_at
                """,
                blast_id, lead_id, blast_org, len(buyers), now,
            )
            if row is None:
                # Lost the race (or an active blast already existed): echo the
                # existing active blast so the 202 response contract is uniform.
                existing = await conn.fetchrow(
                    """
                    SELECT id, lead_id, organization_id, status, recipient_count,
                           created_at
                    FROM blast_queue
                    WHERE lead_id = $1
                      AND status IN ('awaiting_approval', 'pending', 'in_progress')
                    """,
                    lead_id,
                )
                if existing is None:
                    # The conflicting row vanished between the failed insert and
                    # this read (retired concurrently); report no blast rather
                    # than fabricating one.
                    return None
                return {
                    "blast_id": existing["id"],
                    "lead_id": existing["lead_id"],
                    "organization_id": existing["organization_id"],
                    "status": existing["status"],
                    "recipient_count": existing["recipient_count"],
                    "created_at": existing["created_at"],
                }
            for buyer in buyers:
                await conn.execute(
                    """
                    INSERT INTO blast_recipients (id, blast_id, buyer_id, email, status)
                    VALUES ($1, $2, $3, $4, 'queued')
                    """,
                    str(uuid.uuid4()), blast_id, buyer["id"], buyer["email"],
                )

        # In-app notifications (best-effort):
        # - awaiting_approval: buyers matched, so an admin must approve the
        #   distribution. Mandatory tier — the queue is now a human gate.
        # - zero_recipients: nothing matched, so the queued blast can never be
        #   approved. Emitted at enqueue so the team sees the silent failure;
        #   the per-recipient dedupe key (lead id) keeps retries silent.
        try:
            from notifications.service import NotificationService

            notifier = NotificationService(self.db)
            if buyers:
                await notifier.emit(
                    event_type="blast.awaiting_approval",
                    organization_id=blast_org,
                    title="Buyer blast awaiting approval",
                    body=(
                        f"The signed contract for "
                        f"{lead['address'] or 'the property'} matched "
                        f"{len(buyers)} buyer(s). Approve it to send."
                    ),
                    entity_type="lead",
                    entity_id=lead_id,
                    link="/admin/buyers",
                )
            else:
                await notifier.emit(
                    event_type="blast.zero_recipients",
                    organization_id=blast_org,
                    title="No buyers matched this market",
                    body=(
                        f"No active buyers subscribe to the market for "
                        f"{lead['address'] or 'the signed property'}."
                    ),
                    entity_type="lead",
                    entity_id=lead_id,
                    link="/admin/buyers",
                )
        except Exception:
            logger.exception(
                "Blast queue notification emit failed for lead %s (best-effort)",
                lead_id,
            )

        return {
            "blast_id": blast_id,
            "lead_id": lead_id,
            "organization_id": blast_org,
            "status": "awaiting_approval",
            "recipient_count": len(buyers),
            "created_at": now,
        }

    async def approve_blast(
        self,
        blast_id: str,
        organization_id: Optional[str] = None,
        background_tasks: Optional[BackgroundTasks] = None,
    ) -> Optional[dict]:
        """
        Approve a queued blast and dispatch the email worker.

        Admin-only (enforced by the router). The CAS on `status` means only one
        approval can win, so a double-click or two admins cannot double-send.
        A blast with zero matched buyers stays in the queue but cannot be
        approved — the history table disables the button and this raises a
        state error if called anyway.

        Returns the blast row (status 'pending'), or None when the blast does
        not exist / is out of the caller's organization.
        """
        row = await self._load_blast_row(blast_id, organization_id)
        if row is None:
            return None
        self._require_awaiting_approval(row)
        if int(row["recipient_count"] or 0) <= 0:
            raise BuyerBlastStateError(
                "This blast has no matching buyers — add buyer markets before "
                "approving it."
            )

        org_clause = " AND organization_id = $2" if organization_id else ""
        params: list = [blast_id, organization_id] if organization_id else [blast_id]
        changed = await self.db.execute(
            f"""
            UPDATE blast_queue
            SET status = 'pending'
            WHERE id = $1 AND status = 'awaiting_approval'{org_clause}
            """,
            *params,
        )
        if int(changed.split()[-1]) == 0:
            # Lost a concurrent approval/cancel race.
            raise BuyerBlastStateError(
                "This blast was already approved or cancelled."
            )

        if background_tasks is not None:
            background_tasks.add_task(process_buyer_blast, blast_id)

        return {
            "blast_id": row["id"],
            "lead_id": row["lead_id"],
            "organization_id": row["organization_id"],
            "status": "pending",
            "recipient_count": row["recipient_count"],
            "created_at": row["created_at"],
        }

    async def cancel_blast(
        self,
        blast_id: str,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Cancel a blast that is still awaiting approval.

        Only `awaiting_approval` rows can be cancelled — a send that is already
        pending/in_progress cannot be recalled. Returns the blast row (status
        'cancelled'), or None when the blast does not exist / is out of org.
        """
        row = await self._load_blast_row(blast_id, organization_id)
        if row is None:
            return None
        self._require_awaiting_approval(row)

        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        params: list = [blast_id, now]
        if organization_id:
            params.append(organization_id)
        changed = await self.db.execute(
            f"""
            UPDATE blast_queue
            SET status = 'cancelled', completed_at = $2, error = 'cancelled by admin'
            WHERE id = $1 AND status = 'awaiting_approval'{org_clause}
            """,
            *params,
        )
        if int(changed.split()[-1]) == 0:
            raise BuyerBlastStateError(
                "This blast was already approved or cancelled."
            )

        return {
            "blast_id": row["id"],
            "lead_id": row["lead_id"],
            "organization_id": row["organization_id"],
            "status": "cancelled",
            "recipient_count": row["recipient_count"],
            "created_at": row["created_at"],
        }

    async def _load_blast_row(
        self, blast_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Load the queue row the approval state machine acts on."""
        org_clause = " AND organization_id = $2" if organization_id else ""
        params: list = [blast_id, organization_id] if organization_id else [blast_id]
        row = await self.db.fetchrow(
            f"""
            SELECT id, lead_id, organization_id, status, recipient_count,
                   sent_count, created_at, started_at, completed_at
            FROM blast_queue
            WHERE id = $1{org_clause}
            """,
            *params,
        )
        return dict(row) if row is not None else None

    @staticmethod
    def _require_awaiting_approval(row: dict) -> None:
        if row["status"] != "awaiting_approval":
            raise BuyerBlastStateError(
                "Only a blast awaiting approval can be approved or cancelled."
            )

    async def advance_lead_after_blast(self, lead_id: str, changed_at: str) -> bool:
        """
        Advance a lead from 'Under Contract' to 'Sent to Buyers'.

        Called by the background blast task (buyers/tasks.py) after at least
        one blast email was actually sent — the automation's counterpart to
        the enqueue side. The pipeline stage means "contract sent to buyers",
        so a blast that sent nothing (no matching buyers, or every send
        failed) leaves the lead 'Under Contract'.

        Guarded on `kanban_stage = 'Under Contract'` so a concurrent operator
        stage change between enqueue and task run is never stomped, and an
        already-advanced lead (admin force-resend) is a no-op. Returns True
        only when the transition actually happened; the history row records
        the system-driven move (operator_id NULL).
        """
        status = await self.db.execute(
            """
            UPDATE leads
            SET kanban_stage = 'Sent to Buyers', updated_at = $2
            WHERE id = $1 AND deleted_at IS NULL AND kanban_stage = 'Under Contract'
            """,
            lead_id, changed_at,
        )
        if int(status.split()[-1]) == 0:
            return False

        await self.db.execute(
            """
            INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
            VALUES ($1, $2, 'Under Contract', 'Sent to Buyers', NULL, $3)
            """,
            str(uuid.uuid4()), lead_id, changed_at,
        )
        return True

    async def get_blast(
        self, blast_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Fetch one blast with its recipients (org-scoped)."""
        org_clause = " AND ($2::TEXT IS NULL OR organization_id = $2)" if organization_id else ""
        params: list = [blast_id]
        if organization_id:
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"SELECT * FROM blast_queue WHERE id = $1{org_clause}",
            *params,
        )
        if row is None:
            return None
        result = dict(row)
        recipients = await self.db.fetch(
            "SELECT id, buyer_id, email, status, error, sent_at "
            "FROM blast_recipients WHERE blast_id = $1 ORDER BY sent_at NULLS LAST, id",
            blast_id,
        )
        result["recipients"] = [dict(r) for r in recipients]
        return result

    async def list_blasts(
        self,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated blast history, newest first, with the lead address joined."""
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["1 = 1"]
        params: list = []
        param_idx = 1
        if organization_id:
            where_clauses.append(f"bq.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM blast_queue bq WHERE {where_sql}", *params
        )

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"""
            SELECT bq.id, bq.lead_id, bq.organization_id, bq.status,
                   bq.recipient_count, bq.sent_count, bq.error,
                   bq.created_at, bq.started_at, bq.completed_at,
                   l.address AS lead_address
            FROM blast_queue bq
            LEFT JOIN leads l ON l.id = bq.lead_id
            WHERE {where_sql}
            ORDER BY bq.created_at DESC
            LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *params,
        )
        return [dict(row) for row in rows], total or 0
