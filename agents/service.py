"""
backend/agents/service.py

Agent service for database operations.
Handles CRUD operations for agents with soft-delete support.
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from core.models import DEFAULT_ORG_ID
from twilio_integration.service import get_twilio_service

logger = logging.getLogger(__name__)


# Source-to-pipeline-list mapping for agent creation. An explicit
# list_id always wins (webhook scrapes pass their market list); when no
# list_id is supplied, agents with these sources land in the matching
# system list so they appear on the Agents page and are power-dialable.
# 'Website' is written by the public self-signup endpoint (main website
# form) — every self-registered agent lands in agent-website-list.
SOURCE_TO_SYSTEM_LIST = {
    "Facebook": "agent-facebook-list",
    "Referral": "agent-referral-list",
    "Website": "agent-website-list",
}

# The agent No-Answer redial list is a rotation queue, not a recency feed:
# marking an agent No Answer stamps `last_contacted_at = now`, and that call
# must sink the agent to the BOTTOM so restarting the dialer surfaces the
# least-recently-called agents first. Every other agent list keeps the default
# most-recently-contacted-first order. Mirrors the prospect no-answer rotation
# in leads/service.py (which keys off `updated_at`, the lead equivalent).
AGENT_NO_ANSWER_LIST_ID = "agent-no-answer-list"


class AgentService:
    """Service class for agent database operations."""
    
    def __init__(self, db: asyncpg.Connection):
        self.db = db
        # §4: reuse the shared TwilioService singleton (no per-request Client).
        self.twilio_svc = get_twilio_service()
    
    async def create_agent(self, data: dict, organization_id: Optional[str] = None) -> str:
        agent_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        list_id = data.get("list_id") or SOURCE_TO_SYSTEM_LIST.get(data.get("source"))

        try:
            await self.db.execute("""
                INSERT INTO agents (
                    id, full_name, phone, email, state_licensed,
                    license_number, licensed_city, licensed_state,
                    connection_status, last_contacted_at,
                    created_at, updated_at, list_id, source, organization_id
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            """,
                agent_id,
                data["full_name"],
                data["phone"],
                data["email"],
                1 if data.get("state_licensed") else 0,
                data.get("license_number"),
                data.get("licensed_city"),
                data.get("licensed_state"),
                data.get("connection_status", "Cold"),
                None,
                now,
                now,
                list_id,             # $13
                data.get("source"),  # $14
                organization_id      # $15 (P1-5 tenant scope)
            )
            return agent_id
        except asyncpg.IntegrityError as e:
            if "duplicate key value violates unique constraint" in str(e) and "email" in str(e):
                raise ValueError(f"An agent with email '{data['email']}' already exists.")
            raise

    async def signup_agent(self, data: dict) -> str:
        """
        Create an agent from the public main-website form (source='Website').

        Mirrors BuyerService.create_buyer's email identity rules:
        - active agent with this email -> raise ValueError (router -> 409,
          generic message, no enumeration)
        - soft-deleted agent with this email -> restore the row and refresh
          the contact + license fields (re-subscription)
        - no match -> fresh insert via create_agent, which lands the agent
          in agent-website-list through SOURCE_TO_SYSTEM_LIST

        Website self-registrations carry no operator context, so the row is
        attributed to the default organization (the same no-identity legacy
        path the ingest webhook uses) — otherwise the org-scoped Agents page
        and power dialer could never see them.
        """
        email = (data.get("email") or "").lower().strip()
        existing = await self.get_agent_by_email(email, include_deleted=True)

        if existing:
            if existing.get("deleted_at") is None:
                raise ValueError(f"An agent with email '{email}' already exists.")

            now = datetime.now(timezone.utc).isoformat()
            await self.db.execute(
                """
                UPDATE agents
                SET full_name = $1, phone = $2, license_number = $3,
                    licensed_city = $4, licensed_state = $5,
                    state_licensed = $6, source = 'Website',
                    list_id = 'agent-website-list',
                    deleted_at = NULL, updated_at = $7
                WHERE id = $8
                """,
                data["full_name"],
                data["phone"],
                data.get("license_number"),
                data.get("licensed_city"),
                data.get("licensed_state"),
                1 if data.get("license_number") else 0,
                now,
                existing["id"],
            )
            return existing["id"]

        return await self.create_agent(
            {
                "full_name": data["full_name"],
                "phone": data["phone"],
                "email": email,
                "license_number": data.get("license_number"),
                "licensed_city": data.get("licensed_city"),
                "licensed_state": data.get("licensed_state"),
                "state_licensed": bool(data.get("license_number")),
                "connection_status": "Cold",
                "source": "Website",
            },
            organization_id=DEFAULT_ORG_ID,
        )

    async def get_agent_by_id(self, agent_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        # P1-5: when an organization scope is supplied, rows outside it are
        # invisible (treated as non-existent -> router 404).
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [agent_id, organization_id] if organization_id else [agent_id]
        row = await self.db.fetchrow(
            f"SELECT * FROM agents WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params
        )
        return dict(row) if row else None
    
    async def get_agent_by_email(self, email: str, include_deleted: bool = False) -> Optional[dict]:
        """
        Look up an agent by exact email match.

        Args:
            email: Email address (normalized to lower/strip before query).
            include_deleted: When True, also matches soft-deleted rows.
                Used by webhook ingestion so a re-scraped agent that was
                trashed can be restored instead of crashing on the UNIQUE
                email constraint or creating a duplicate.
        """
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        row = await self.db.fetchrow(
            f"SELECT * FROM agents WHERE email = $1 {deleted_clause}",
            email.lower().strip()
        )
        return dict(row) if row else None

    async def get_agent_by_phone(self, phone: str) -> Optional[dict]:
        """
        Look up an agent by phone number using digit-only normalization
        (last 10 digits) on both sides, so '(314) 555-1234', '314-555-1234'
        and '+1 314 555 1234' all match the same record.

        Returns None when the input carries fewer than 10 digits
        (e.g. 'N/A' placeholders from the bookmarklet).
        """
        digits = re.sub(r"\D", "", phone or "")
        if len(digits) < 10:
            return None
        phone_key = digits[-10:]
        row = await self.db.fetchrow(
            """
            SELECT * FROM agents
            WHERE right(regexp_replace(phone, '\\D', '', 'g'), 10) = $1
              AND deleted_at IS NULL
            ORDER BY created_at ASC
            LIMIT 1
            """,
            phone_key
        )
        return dict(row) if row else None

    async def get_scraped_agent_by_name(self, full_name: str) -> Optional[dict]:
        """
        Look up a scraped agent by normalized full name.

        Scoped to agents with placeholder '@scraped.com' emails so that
        manually-created agents who happen to share a name are never
        auto-merged. Used as the last-resort dedup key when a scrape
        carries no usable phone number.
        """
        name_key = (full_name or "").strip().lower()
        if not name_key:
            return None
        row = await self.db.fetchrow(
            """
            SELECT * FROM agents
            WHERE lower(btrim(full_name)) = $1
              AND email LIKE '%@scraped.com'
              AND deleted_at IS NULL
            ORDER BY created_at ASC
            LIMIT 1
            """,
            name_key
        )
        return dict(row) if row else None

    async def get_agents(
        self,
        status: Optional[str] = None,
        list_id: Optional[str] = None,
        search: Optional[str] = None,
        market: Optional[str] = None,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        # Clamp defensively — the router clamps too, but the service must never
        # trust its caller: raw values would flow straight into LIMIT/OFFSET.
        page = max(1, page)
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page
        conditions = ["a.deleted_at IS NULL"]
        params = []
        param_idx = 1

        if status:
            conditions.append(f"a.connection_status = ${param_idx}")
            params.append(status)
            param_idx += 1

        if list_id:
            conditions.append(f"a.list_id = ${param_idx}")
            params.append(list_id)
            param_idx += 1

        if search:
            conditions.append(f"a.full_name ILIKE ${param_idx}")
            params.append(f"%{search}%")
            param_idx += 1

        if market:
            # Market filter: "City, STATE" (e.g. "Nashville, TN") matched
            # against the city/state parsed from the agent's latest
            # non-deleted listing address — the same "street, City, STATE
            # ZIP" shape the buyer-blaster market matcher consumes. The
            # 'latest listing' scope keeps the filter consistent with the
            # property_address the grid already displays.
            city, sep, state = market.rpartition(",")
            city = city.strip()
            state = state.strip().upper()
            if not sep or not city or len(state) != 2 or not state.isalpha():
                # Malformed filter: match nothing rather than silently
                # returning every row (defensive normalization at boundaries).
                conditions.append("1 = 0")
            else:
                conditions.append(f"""
                    EXISTS (
                        SELECT 1
                        FROM (
                            SELECT l.address
                            FROM leads l
                            WHERE l.agent_id = a.id AND l.deleted_at IS NULL
                            ORDER BY l.created_at DESC
                            LIMIT 1
                        ) latest
                        WHERE latest.address IS NOT NULL
                          AND array_length(string_to_array(latest.address, ','), 1) >= 3
                          AND lower(btrim(split_part(latest.address, ',',
                              array_length(string_to_array(latest.address, ','), 1) - 1))) = lower(${param_idx})
                          AND upper(split_part(btrim(split_part(latest.address, ',',
                              array_length(string_to_array(latest.address, ','), 1))), ' ', 1)) = ${param_idx + 1}
                    )
                """)
                params.append(city)
                params.append(state)
                param_idx += 2

        # P1-5: tenant scope
        if organization_id:
            conditions.append(f"a.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1

        where_clause = " AND ".join(conditions)
        
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM agents a WHERE {where_clause}",
            *params
        )
        
        # Rotation order for the agent No-Answer list (AGENT_NO_ANSWER_LIST_ID):
        # oldest contact first so a freshly no-answered agent lands at the
        # bottom of the redial queue instead of the top.
        order_clause = (
            "a.last_contacted_at ASC NULLS LAST"
            if list_id == AGENT_NO_ANSWER_LIST_ID
            else "a.last_contacted_at DESC NULLS LAST"
        )

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"""
            WITH call_stats AS (
                -- Aggregate every agent's call_logs in ONE grouped scan instead
                -- of a per-row LATERAL. idx_call_logs_lead_dir_created (PR 1)
                -- still backs the per-agent access; MAX(FILTER) supplies the
                -- "Last Callback" inbound timestamp the lc LATERAL used to.
                SELECT agent_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND disposition = 'Answered'
                       ) AS answered_count
                FROM call_logs
                WHERE agent_id IS NOT NULL
                GROUP BY agent_id
            )
            SELECT a.*,
                   l.address AS property_address,
                   l.listed_price AS property_price,
                   l.source_url AS property_source_url,
                   cs.last_inbound_call_at,
                   COALESCE(cs.call_count, 0) AS call_count,
                   COALESCE(cs.answered_count, 0) AS answered_count
            FROM agents a
            LEFT JOIN LATERAL (
                SELECT address, listed_price, source_url
                FROM leads
                WHERE agent_id = a.id AND deleted_at IS NULL
                ORDER BY created_at DESC
                LIMIT 1
            ) l ON TRUE
            LEFT JOIN call_stats cs ON cs.agent_id = a.id
            WHERE {where_clause}
            ORDER BY {order_clause}
            LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *params
        )
        
        return [dict(row) for row in rows], total or 0
    
    async def update_agent(self, agent_id: str, data: dict, operator_id: Optional[str] = None, organization_id: Optional[str] = None) -> Optional[dict]:
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None

        now = datetime.now(timezone.utc).isoformat()
        
        update_fields = []
        params = []
        param_idx = 1
        
        if "full_name" in data and data["full_name"] is not None:
            update_fields.append(f"full_name = ${param_idx}")
            params.append(data["full_name"])
            param_idx += 1
        
        if "phone" in data and data["phone"] is not None:
            update_fields.append(f"phone = ${param_idx}")
            params.append(data["phone"])
            param_idx += 1
        
        if "email" in data and data["email"] is not None:
            update_fields.append(f"email = ${param_idx}")
            params.append(data["email"])
            param_idx += 1
        
        if "state_licensed" in data and data["state_licensed"] is not None:
            update_fields.append(f"state_licensed = ${param_idx}")
            params.append(1 if data["state_licensed"] else 0)
            param_idx += 1
        
        if "license_number" in data:
            update_fields.append(f"license_number = ${param_idx}")
            params.append(data["license_number"])
            param_idx += 1
        
        if "connection_status" in data and data["connection_status"] is not None:
            update_fields.append(f"connection_status = ${param_idx}")
            params.append(data["connection_status"])
            param_idx += 1
        
        if "last_contacted_at" in data:
            update_fields.append(f"last_contacted_at = ${param_idx}")
            params.append(data["last_contacted_at"])
            param_idx += 1

        if "list_id" in data:
            update_fields.append(f"list_id = ${param_idx}")
            params.append(data["list_id"])
            param_idx += 1
            
        if "description" in data:
            update_fields.append(f"description = ${param_idx}")
            params.append(data["description"])
            param_idx += 1

        if "source" in data:
            update_fields.append(f"source = ${param_idx}")
            params.append(data["source"])
            param_idx += 1

        if not update_fields:
            return existing

        update_fields.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(agent_id)
        id_idx = param_idx
        param_idx += 1

        # P1-5: tenant scope on the mutation (defense in depth)
        org_clause = ""
        if organization_id:
            org_clause = f" AND organization_id = ${param_idx}"
            params.append(organization_id)

        try:
            await self.db.execute(
                f"""
                UPDATE agents
                SET {', '.join(update_fields)}
                WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
                """,
                *params
            )
        except asyncpg.IntegrityError as e:
            if "duplicate key value violates unique constraint" in str(e) and "email" in str(e):
                raise ValueError(f"An agent with email '{data['email']}' already exists.")
            raise

        # Funnel audit trail for connection_status transitions
        new_status = data.get("connection_status")
        if new_status is not None and new_status != existing.get("connection_status"):
            await self.db.execute("""
                INSERT INTO agent_status_history (id, agent_id, from_status, to_status, operator_id, changed_at)
                VALUES ($1, $2, $3, $4, $5, $6)
            """, str(uuid.uuid4()), agent_id, existing.get("connection_status"), new_status, operator_id, now)

        return await self.get_agent_by_id(agent_id, organization_id=organization_id)

    async def delete_agent(self, agent_id: str, organization_id: Optional[str] = None) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [now, agent_id, organization_id] if organization_id else [now, agent_id]
        status = await self.db.execute(
            f"UPDATE agents SET deleted_at = $1 WHERE id = $2 AND deleted_at IS NULL{org_clause}",
            *params
        )
        # Check if the execution returned 'UPDATE 1' or higher
        return int(status.split()[-1]) > 0

    async def restore_agent(self, agent_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [now, agent_id, organization_id] if organization_id else [now, agent_id]
        status = await self.db.execute(
            f"UPDATE agents SET deleted_at = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NOT NULL{org_clause}",
            *params
        )
        if int(status.split()[-1]) == 0:
            return None
        return await self.get_agent_by_id(agent_id, organization_id=organization_id)

    async def purge_recordings(self, recording_sids: list[str]) -> None:
        """
        Best-effort Twilio recording purge, off the request path.

        Runs the blocking Twilio delete in a worker thread so neither the
        event loop nor the HTTP response waits on N network round-trips.
        """
        for sid in recording_sids:
            try:
                await asyncio.to_thread(self.twilio_svc.delete_recording, sid)
            except Exception:
                logger.exception(
                    "recording purge failed", extra={"recording_sid": sid}
                )

    async def permanent_delete_agent(
        self,
        agent_id: str,
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> bool:
        """Thin wrapper over the batched cascade + off-path recording purge."""
        count = await self.bulk_permanent_delete(
            [agent_id], organization_id=organization_id, background_tasks=background_tasks
        )
        return count > 0

    async def bulk_permanent_delete(
        self,
        agent_ids: list[str],
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> int:
        """
        Permanently delete a batch of soft-deleted agents in set-based SQL.

        Ids resolve to the in-scope set first (soft-deleted, caller's org when
        scoped) so children are never cascaded for an out-of-scope agent, and
        the Twilio recording purge runs off the request path.
        """
        if not agent_ids:
            return 0

        async with self.db.acquire() as conn:
            async with conn.transaction():
                org_clause = " AND organization_id = $2" if organization_id else ""
                params = [agent_ids, organization_id] if organization_id else [agent_ids]
                allowed_rows = await conn.fetch(
                    f"SELECT id FROM agents WHERE id = ANY($1::text[]) "
                    f"AND deleted_at IS NOT NULL{org_clause}",
                    *params,
                )
                allowed_ids = [r["id"] for r in allowed_rows]
                if not allowed_ids:
                    return 0

                sid_rows = await conn.fetch(
                    "SELECT recording_sid FROM call_logs "
                    "WHERE agent_id = ANY($1::text[]) AND recording_sid IS NOT NULL",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM call_logs WHERE agent_id = ANY($1::text[])", allowed_ids
                )
                await conn.execute(
                    "DELETE FROM events WHERE agent_id = ANY($1::text[])", allowed_ids
                )
                # SAFETY: nullify agent_id on associated leads (never delete them).
                await conn.execute(
                    "UPDATE leads SET agent_id = NULL WHERE agent_id = ANY($1::text[])",
                    allowed_ids,
                )
                status = await conn.execute(
                    "DELETE FROM agents WHERE id = ANY($1::text[]) AND deleted_at IS NOT NULL",
                    allowed_ids,
                )

        count = int(status.split()[-1])
        sids = [r["recording_sid"] for r in sid_rows]
        if sids:
            if background_tasks is not None:
                background_tasks.add_task(self.purge_recordings, sids)
            else:
                await self.purge_recordings(sids)
        return count

    async def bulk_restore(self, agent_ids: list[str], organization_id: Optional[str] = None) -> int:
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [agent_ids, organization_id] if organization_id else [agent_ids]
        status = await self.db.execute(
            f"UPDATE agents SET deleted_at = NULL WHERE id = ANY($1){org_clause}",
            *params
        )
        return int(status.split()[-1])

    async def empty_trash(self, organization_id: Optional[str] = None, background_tasks=None) -> int:
        org_clause = " AND organization_id = $1" if organization_id else ""
        params = [organization_id] if organization_id else []
        rows = await self.db.fetch(
            f"SELECT id FROM agents WHERE deleted_at IS NOT NULL{org_clause}",
            *params
        )
        agent_ids = [row["id"] for row in rows]
        if not agent_ids:
            return 0
        return await self.bulk_permanent_delete(
            agent_ids, organization_id=organization_id, background_tasks=background_tasks
        )

    async def get_trashed_agents(self, page: int = 1, per_page: int = 50, organization_id: Optional[str] = None) -> tuple[list[dict], int]:
        offset = (page - 1) * per_page
        org_clause = " AND organization_id = $3" if organization_id else ""
        count_clause = " AND organization_id = $1" if organization_id else ""

        if organization_id:
            total = await self.db.fetchval(
                f"SELECT COUNT(*) FROM agents WHERE deleted_at IS NOT NULL{count_clause}",
                organization_id
            )
            rows = await self.db.fetch(
                f"SELECT * FROM agents WHERE deleted_at IS NOT NULL{org_clause} ORDER BY deleted_at DESC LIMIT $1 OFFSET $2",
                per_page, offset, organization_id
            )
        else:
            total = await self.db.fetchval("SELECT COUNT(*) FROM agents WHERE deleted_at IS NOT NULL")
            rows = await self.db.fetch(
                "SELECT * FROM agents WHERE deleted_at IS NOT NULL ORDER BY deleted_at DESC LIMIT $1 OFFSET $2",
                per_page, offset
            )
        return [dict(row) for row in rows], total or 0

    async def email_exists(self, email: str) -> bool:
        row = await self.db.fetchrow(
            "SELECT id FROM agents WHERE email = $1 AND deleted_at IS NULL",
            email
        )
        return row is not None