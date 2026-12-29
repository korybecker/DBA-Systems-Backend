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
from asyncpg import exceptions as asyncpg_exceptions

from core.email import (
    AGENT_EMAIL_STATUS_UNKNOWN,
    AGENT_EMAIL_STATUS_UNVERIFIED,
    is_synthetic_placeholder_email,
    normalize_email_value,
    validate_email_status_pair,
)
from core.models import DEFAULT_ORG_ID
from core.acquisition import (
    ACQUISITION_DIRECTORY_SCRAPE,
    ACQUISITION_INBOUND,
    ACQUISITION_LISTING_SCRAPE,
    ACQUISITION_MANUAL_ENTRY,
    ACQUISITION_REFERRAL,
    ACQUISITION_WEBSITE_REGISTRATION,
    append_acquisition_event,
    record_original_acquisition,
)
from core.meaningful_interactions import (
    SOURCE_CALL,
    SOURCE_MANUAL,
    SOURCE_SMS,
    list_meaningful_interactions,
    record_meaningful_interaction,
)
from core.ownership import (
    ENTITY_AGENT,
    apply_ownership_change,
)
from core.phone import PHONE_KEY_SQL_EXPRESSION, phone_key
from core.relationships import (
    RELATIONSHIP_STATUS_COLD,
    RELATIONSHIP_STATUS_DISQUALIFIED,
    apply_relationship_status_change,
    get_relationship_status_history,
    hydrate_relationship_state,
    normalize_relationship_status,
)
from core.db import transaction
from db.system_lists import SYSTEM_LIST_IDS_SET
from lists.memberships import (
    add_membership_for_list_if_durable,
    attach_memberships,
    membership_queue_condition,
    prune_empty_auto_list as _prune_empty_auto_list_central,
)
from twilio_integration.service import get_twilio_service

logger = logging.getLogger(__name__)


class AgentValidationError(ValueError):
    """Raised when an agent field combination fails domain validation."""


# Credential suffixes that vary between portals but do not change the person.
_NAME_SUFFIX_RE = re.compile(
    r"\b(?:pa|pllc|llc|inc|realtor|realtors|crs|gri|abr|sres|mrp|sfr|epro)\b",
    re.IGNORECASE,
)


def _normalize_person_name(name: Optional[str]) -> str:
    """Lowercase, strip punctuation/credential suffixes, collapse whitespace."""
    cleaned = (name or "").replace("&", " and ")
    cleaned = re.sub(r"[^\w\s'-]", " ", cleaned)
    cleaned = _NAME_SUFFIX_RE.sub(" ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip().lower()


def _normalize_brokerage(brokerage: Optional[str]) -> str:
    """Lowercase and strip common legal suffixes from an office/brokerage name."""
    cleaned = re.sub(r"[^\w\s&'-]", " ", brokerage or "")
    cleaned = re.sub(r"\b(?:llc|inc|corp|company|co)\b", " ", cleaned, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", cleaned).strip().lower()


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
AGENT_NURTURE_LIST_ID = "agent-nurture-list"
AGENT_ACTIVE_DEALS_LIST_ID = "agent-active-deals-list"
# Meaningful relationship actions that auto-establish ownership when the
# agent is currently unassigned. Dialing, No Answer, and Call Again never
# appear here.
AGENT_AUTO_OWNERSHIP_LIST_IDS = frozenset({
    AGENT_NURTURE_LIST_ID,
    AGENT_ACTIVE_DEALS_LIST_ID,
})

# Monotonic No-Answer attempt cap. The dialer hides the "No Answer" action once
# an agent's no_answer_count reaches this value, forcing a follow-up (Nurture),
# a Call Again list move, or a trash — so the redial queue always terminates
# instead of looping on never-answering agents. Only the power dialer increments
# the counter (POST /api/agents/{id}/no-answer); no other surface may, so it
# can't drift by entry point.
AGENT_NO_ANSWER_COUNT_CAP = 2

# Engaged cohort: an agent who replies by text while sitting on the No-Answer
# queue is moved here (SmsService.handle_inbound_sms), leaving the dial loop
# regardless of how many attempts remain.
AGENT_TEXTED_BACK_LIST_ID = "agent-texted-back-list"


async def prune_empty_auto_list(db, list_id: Optional[str]) -> None:
    """
    Silently soft-delete an emptied ingest-created AGENT campaign list.

    A campaign list is a "not yet dialed" queue: once its last live member
    has been dialed out (to a default list) or trashed, the list is stale
    and must leave the sidebar. Only ingest-created lists (auto_prune=1)
    are affected — hand-made lists and seeded system lists never are. The
    soft-delete (never a hard delete) keeps the agents.list_id FK valid and
    lets a restore/scrape revive the same row.

    Module-level (not a method) so the Twilio inbound/AMD webhooks can prune
    on their own connection without constructing AgentService, whose
    constructor owns the API-level Twilio singleton.
    """
    if not list_id or list_id in SYSTEM_LIST_IDS_SET:
        return
    # Phase 1: emptiness is judged by active durable memberships as well as
    # remaining list_id pointers, and all three contact tables count.
    await _prune_empty_auto_list_central(db, list_id)


class AgentService:
    """Service class for agent database operations."""
    
    def __init__(self, db: asyncpg.Connection):
        self.db = db
        # §4: reuse the shared TwilioService singleton (no per-request Client).
        self.twilio_svc = get_twilio_service()
    
    async def create_agent(
        self,
        data: dict,
        organization_id: Optional[str] = None,
        *,
        acquisition_method: Optional[str] = None,
        acquisition_source: Optional[str] = None,
        acquired_by_operator_id: Optional[str] = None,
        acquisition_evidence_key: Optional[str] = None,
        referring_operator_id: Optional[str] = None,
        referring_external: Optional[str] = None,
        acquisition_metadata: Optional[dict] = None,
    ) -> str:
        agent_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        list_id = data.get("list_id") or SOURCE_TO_SYSTEM_LIST.get(data.get("source"))

        # Defensive normalization: legacy callers may still submit a synthetic
        # @scraped.com placeholder. Never store it; treat it as no email.
        raw_email = normalize_email_value(data.get("email"))
        email = None if is_synthetic_placeholder_email(raw_email) else raw_email
        requested_status = data.get("email_status")
        if email is None and requested_status not in (None, AGENT_EMAIL_STATUS_UNKNOWN):
            requested_status = None
        try:
            email_status = validate_email_status_pair(email, requested_status)
        except ValueError as exc:
            raise AgentValidationError(str(exc))
        is_scraped = 1 if data.get("is_scraped") else 0

        try:
            await self.db.execute("""
                INSERT INTO agents (
                    id, full_name, phone, email, state_licensed,
                    license_number, licensed_city, licensed_state,
                    connection_status, last_contacted_at,
                    created_at, updated_at, list_id, source, organization_id,
                    phone_secondary, phone_type, brokerage,
                    email_status, is_scraped
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                    $14, $15, $16, $17, $18, $19, $20
                )
            """,
                agent_id,
                data["full_name"],
                data["phone"],
                email,
                1 if data.get("state_licensed") else 0,
                data.get("license_number"),
                data.get("licensed_city"),
                data.get("licensed_state"),
                data.get("connection_status", "Cold"),
                None,
                now,
                now,
                list_id,                       # $13
                data.get("source"),            # $14
                organization_id,               # $15 (P1-5 tenant scope)
                data.get("phone_secondary"),   # $16
                data.get("phone_type"),        # $17
                data.get("brokerage"),         # $18
                email_status,                  # $19
                is_scraped,                    # $20
            )
        except asyncpg_exceptions.IntegrityConstraintViolationError as e:
            if "duplicate key value violates unique constraint" in str(e) and "email" in str(e):
                raise ValueError(f"An agent with email '{data.get('email')}' already exists.")
            raise

        # Durable acquisition attribution + campaign membership (Phase 1).
        # Compatibility hooks: fake DBs without these tables tolerate them.
        source = data.get("source")
        method = acquisition_method
        resolved_source = acquisition_source
        if method is None:
            if source == "Website":
                method, resolved_source = (
                    ACQUISITION_WEBSITE_REGISTRATION,
                    resolved_source or "Driven By Assets",
                )
            elif source == "Facebook":
                method, resolved_source = ACQUISITION_INBOUND, "Facebook"
            elif source == "Referral":
                method = ACQUISITION_REFERRAL
            elif is_scraped:
                method = ACQUISITION_LISTING_SCRAPE
                resolved_source = resolved_source or source
            elif (data.get("phone_type") or "").strip().lower() == "directory":
                method, resolved_source = ACQUISITION_DIRECTORY_SCRAPE, source
            else:
                method = ACQUISITION_MANUAL_ENTRY
                resolved_source = resolved_source or source
        try:
            await record_original_acquisition(
                self.db,
                entity_type=ENTITY_AGENT,
                entity_id=agent_id,
                organization_id=organization_id or DEFAULT_ORG_ID,
                method=method,
                source=resolved_source,
                acquired_by_operator_id=acquired_by_operator_id,
                acquired_at=now,
                metadata=acquisition_metadata,
                referring_operator_id=referring_operator_id,
                referring_external=referring_external,
                evidence_key=acquisition_evidence_key,
            )
            await add_membership_for_list_if_durable(
                self.db,
                entity_type=ENTITY_AGENT,
                entity_id=agent_id,
                list_id=list_id,
                organization_id=organization_id,
                actor_operator_id=acquired_by_operator_id,
                origin="created",
            )
            if list_id:
                from core.feature_flags import inventory_allocation_enabled
                if inventory_allocation_enabled():
                    await self.db.execute(
                        """
                        UPDATE agents
                        SET original_campaign_list_id = COALESCE(original_campaign_list_id, $2)
                        WHERE id = $1
                        """,
                        agent_id, list_id,
                    )
                    await self.db.execute(
                        """
                        UPDATE campaign_memberships
                        SET membership_kind = 'original_import', is_inventory_origin = 1
                        WHERE entity_type = 'agent' AND entity_id = $1
                          AND campaign_list_id = $2 AND removed_at IS NULL
                          AND EXISTS (
                              SELECT 1 FROM campaign_lists cl
                              WHERE cl.id = campaign_memberships.campaign_list_id
                                AND cl.campaign_role IN ('import_inventory','curated')
                          )
                        """,
                        agent_id, list_id,
                    )
        except AttributeError:
            pass
        return agent_id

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
        if is_synthetic_placeholder_email(email):
            raise AgentValidationError(
                "A generated placeholder email address cannot be used for agent signup."
            )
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
                    list_id = 'agent-website-list', email_status = 'unverified',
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
            # Re-subscription through the website is rediscovery evidence:
            # never overwrite a known original acquisition.
            try:
                await record_original_acquisition(
                    self.db,
                    entity_type=ENTITY_AGENT,
                    entity_id=existing["id"],
                    organization_id=existing.get("organization_id") or DEFAULT_ORG_ID,
                    method=ACQUISITION_WEBSITE_REGISTRATION,
                    source="Driven By Assets",
                    acquired_at=now,
                    evidence_key=f"website-signup:{existing['id']}",
                )
            except Exception:
                pass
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
            acquisition_method=ACQUISITION_WEBSITE_REGISTRATION,
            acquisition_source="Driven By Assets",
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
        if not row:
            return None
        result = dict(row)
        effective = normalize_relationship_status(
            result.get("connection_status")
        ) or RELATIONSHIP_STATUS_COLD
        result["connection_status"] = effective
        result["relationship_status"] = effective
        return result

    async def get_agent_by_email(
        self,
        email: str,
        include_deleted: bool = False,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Look up an agent by exact email match.

        Args:
            email: Email address (normalized to lower/strip before query).
            include_deleted: When True, also matches soft-deleted rows.
                Used by webhook ingestion so a re-scraped agent that was
                trashed can be restored instead of crashing on the UNIQUE
                email constraint or creating a duplicate.
            organization_id: When provided, restricts the lookup to that
                organization (phase 3 org isolation).
        """
        cleaned = normalize_email_value(email)
        if cleaned is None or is_synthetic_placeholder_email(cleaned):
            return None
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        org_clause = "AND organization_id = $2" if organization_id else ""
        params = [cleaned]
        if organization_id:
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"SELECT * FROM agents WHERE email = $1 {deleted_clause} {org_clause}",
            *params,
        )
        return dict(row) if row else None

    async def get_agent_by_phone(
        self,
        phone: str,
        include_deleted: bool = False,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Look up an agent by phone number using digit-only normalization
        (last 10 digits) on both sides, so '(314) 555-1234', '314-555-1234'
        and '+1 314 555 1234' all match the same record.

        Rows whose only stored phone is labelled `phone_type='broker'` are
        excluded: an office/brokerage line is shared by every agent there and
        must never become an identity key (Task 0.7 requirement 7).

        Returns None when the input carries fewer than 10 digits
        (e.g. 'N/A' placeholders from the bookmarklet).
        """
        key = phone_key(phone)
        if key is None:
            return None
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        org_clause = "AND organization_id = $2" if organization_id else ""
        params = [key]
        if organization_id:
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT * FROM agents
            WHERE phone_key = $1
              AND COALESCE(phone_type, '') <> 'broker'
              {deleted_clause}
              {org_clause}
            ORDER BY created_at ASC
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

    async def get_agent_by_secondary_phone(
        self, phone: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """
        Resolve an active non-broker agent whose `phone_secondary` matches.

        Directory agents are dialed at their public directory/tracking line and
        often reply from a second (personal/office) number. `set_personal_phone`
        also moves the old directory number into `phone_secondary`. Matching
        the alternate slot keeps those inbound texts attributed to the agent.

        Brokerage/office-type agents are excluded (same identity-key rule as
        get_agent_by_phone) and ambiguous matches — e.g. a shared brokerage line
        stored on several agents — return None rather than guessing.
        """
        key = phone_key(phone)
        if key is None:
            return None
        secondary_key = PHONE_KEY_SQL_EXPRESSION.format(column="COALESCE(phone_secondary, '')")
        org_clause = "AND organization_id = $2" if organization_id else ""
        params = [key]
        if organization_id:
            params.append(organization_id)
        rows = await self.db.fetch(
            f"""
            SELECT * FROM agents
            WHERE deleted_at IS NULL
              AND COALESCE(phone_type, '') <> 'broker'
              AND phone_secondary IS NOT NULL
              AND {secondary_key} = $1
              {org_clause}
            ORDER BY created_at ASC
            LIMIT 2
            """,
            *params,
        )
        if len(rows) != 1:
            return None
        return dict(rows[0])

    async def list_recent_directory_agent_calls(
        self, since_iso: str, until_iso: str
    ) -> list[dict]:
        """
        Outbound calls to directory agents in [since_iso, until_iso], newest
        first (TEXT ISO-8601 UTC, matching the stored call_logs.created_at
        format so the created_at index stays usable).

        SMS inbound attribution uses this: directory agents are dialed at their
        public directory line, while replies (carrier auto-replies and manual
        texts) arrive from the agent's real phone. The call log is the link
        back to the agent record, since the reply number is not stored on it.
        """
        rows = await self.db.fetch(
            """
            SELECT a.id, a.full_name, a.brokerage, a.organization_id,
                   a.phone_type, cl.created_at AS call_created_at,
                   COALESCE(cl.duration, 0) AS call_duration
            FROM call_logs cl
            JOIN agents a ON a.id = cl.agent_id
            LEFT JOIN campaign_lists cl2 ON cl2.id = a.list_id
            WHERE cl.direction = 'outbound'
              AND cl.agent_id IS NOT NULL
              AND a.deleted_at IS NULL
              AND (a.phone_type = 'directory' OR COALESCE(cl2.is_directory, 0) = 1)
              AND cl.created_at >= $1
              AND cl.created_at <= $2
            ORDER BY cl.created_at DESC
            """,
            since_iso,
            until_iso,
        )
        return [dict(row) for row in rows]

    async def get_agent_by_license(
        self,
        license_number: str,
        include_deleted: bool = False,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Look up an agent by real-estate license number."""
        license_key = (license_number or "").strip()
        if not license_key:
            return None
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        org_clause = "AND organization_id = $2" if organization_id else ""
        params = [license_key]
        if organization_id:
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT * FROM agents
            WHERE license_number = $1
              {deleted_clause}
              {org_clause}
            ORDER BY created_at ASC
            LIMIT 1
            """,
            *params,
        )
        return dict(row) if row else None

    async def get_scraped_agent_by_name_and_brokerage(
        self,
        full_name: str,
        brokerage: Optional[str] = None,
        include_deleted: bool = False,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Look up a scraped agent by normalized name, optionally narrowed to a
        normalized brokerage.

        Multi-platform scrapers see the same agent with different listing
        phones and shared brokerage numbers. Matching name + brokerage (rather
        than phone alone) prevents merging two agents who share an office line.
        Scoped to scraped agents (`is_scraped=1`, plus legacy '@scraped.com'
        rows for mixed-version safety) so manually-entered names are never
        auto-merged.
        """
        name_key = _normalize_person_name(full_name)
        if not name_key:
            return None
        brokerage_key = _normalize_brokerage(brokerage)
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        org_clause = "AND organization_id = $3" if organization_id else ""
        if brokerage_key:
            params = [name_key, brokerage_key]
            if organization_id:
                params.append(organization_id)
            row = await self.db.fetchrow(
                f"""
                SELECT * FROM agents
                WHERE lower(btrim(full_name)) = $1
                  AND lower(btrim(COALESCE(brokerage, ''))) LIKE '%' || $2 || '%'
                  AND (is_scraped = 1 OR email LIKE '%@scraped.com')
                  {deleted_clause}
                  {org_clause}
                ORDER BY created_at ASC
                LIMIT 1
                """,
                *params,
            )
        else:
            params = [name_key]
            if organization_id:
                params.append(organization_id)
            row = await self.db.fetchrow(
                f"""
                SELECT * FROM agents
                WHERE lower(btrim(full_name)) = $1
                  AND (is_scraped = 1 OR email LIKE '%@scraped.com')
                  {deleted_clause}
                  {"AND organization_id = $2" if organization_id else ""}
                ORDER BY created_at ASC
                LIMIT 1
                """,
                *params,
            )
        return dict(row) if row else None

    async def get_scraped_agent_by_name(
        self,
        full_name: str,
        include_deleted: bool = False,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Look up a scraped agent by normalized full name.

        Scoped to scraped agents (`is_scraped=1` or legacy '@scraped.com'
        emails) so manually-created agents who happen to share a name are
        never auto-merged. Used as the last-resort dedup key when a scrape
        carries no usable phone number.
        """
        name_key = (full_name or "").strip().lower()
        if not name_key:
            return None
        deleted_clause = "" if include_deleted else "AND deleted_at IS NULL"
        org_clause = "AND organization_id = $2" if organization_id else ""
        params = [name_key]
        if organization_id:
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT * FROM agents
            WHERE lower(btrim(full_name)) = $1
              AND (is_scraped = 1 OR email LIKE '%@scraped.com')
              {deleted_clause}
              {org_clause}
            ORDER BY created_at ASC
            LIMIT 1
            """,
            *params
        )
        return dict(row) if row else None

    async def get_agents(
        self,
        status: Optional[str] = None,
        list_id: Optional[str] = None,
        search: Optional[str] = None,
        market: Optional[str] = None,
        exclude_market_lists: bool = False,
        queue_order: bool = False,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
        owner_filter: Optional[str] = None,
        acquisition_method: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        # Clamp defensively — the router clamps too, but the service must never
        # trust its caller: raw values would flow straight into LIMIT/OFFSET.
        page = max(1, page)
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page
        conditions = ["a.deleted_at IS NULL"]
        params = []
        param_idx = 1
        list_param_idx: Optional[int] = None
        org_param_idx: Optional[int] = None

        if status:
            try:
                status = normalize_relationship_status(status) or status
            except ValueError:
                pass
            conditions.append(f"a.connection_status = ${param_idx}")
            params.append(status)
            param_idx += 1

        if list_id:
            from core.feature_flags import inventory_allocation_enabled, work_queues_enabled
            from inventory.eligibility import available_sql

            phase3_inventory = (
                (inventory_allocation_enabled() or work_queues_enabled())
                and list_id not in SYSTEM_LIST_IDS_SET
            )
            membership_clause = membership_queue_condition("a", ENTITY_AGENT, f"${param_idx}")
            if phase3_inventory:
                membership_clause = f"({membership_clause} OR a.original_campaign_list_id = ${param_idx})"
            conditions.append(membership_clause)
            params.append(list_id)
            list_param_idx = param_idx
            param_idx += 1
            if phase3_inventory:
                # Phase 3: existing campaign views default to remaining
                # available shared inventory; processed/allocated contacts stay
                # accessible through Shared Inventory history/Assigned views.
                conditions.append(available_sql("agent", "a"))

        if acquisition_method:
            if str(acquisition_method).strip().lower() == "directory":
                conditions.append(
                    "(a.acquisition_method = 'directory_scrape' "
                    "OR lower(COALESCE(a.phone_type, '')) = 'directory' "
                    "OR EXISTS (SELECT 1 FROM campaign_lists dl "
                    "WHERE dl.id = a.list_id AND dl.is_directory = 1))"
                )
            else:
                conditions.append(f"a.acquisition_method = ${param_idx}")
                params.append(str(acquisition_method).strip().lower())
                param_idx += 1

        if search:
            conditions.append(f"a.full_name ILIKE ${param_idx}")
            params.append(f"%{search}%")
            param_idx += 1

        # Relationship-ownership filter: None = all, '__unassigned__' = no
        # owner, otherwise an operators.id value. Ownership is global per
        # agent (independent of market/list), so it composes with list_id.
        if owner_filter == "__unassigned__":
            conditions.append("a.owner_operator_id IS NULL")
        elif owner_filter == "__inactive__":
            conditions.append(
                "a.owner_operator_id IN (SELECT o.id FROM operators o "
                "WHERE (o.is_active = 0 OR o.deleted_at IS NOT NULL))"
            )
        elif owner_filter:
            conditions.append(f"a.owner_operator_id = ${param_idx}")
            params.append(owner_filter)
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

        if exclude_market_lists:
            # Ad-hoc dialing must not re-dial the newly scraped City/State
            # queues: those lists are the "not yet dialed" pipeline and are
            # drained deliberately from their own tab. auto_prune=1 is the
            # ingest/market-list marker (migration 058/066); hand-made lists
            # never carry it, and seeded system lists are excluded by the
            # list_type check. The filter is opt-in so the Agents page itself
            # still shows every row.
            conditions.append(
                "NOT EXISTS ("
                "SELECT 1 FROM campaign_lists cl "
                "WHERE cl.id = a.list_id "
                "AND cl.list_type = 'AGENT' "
                "AND cl.auto_prune = 1"
                ")"
            )

        # P1-5: tenant scope
        if organization_id:
            conditions.append(f"a.organization_id = ${param_idx}")
            params.append(organization_id)
            org_param_idx = param_idx
            param_idx += 1

        # Min-count gate for the agent No-Answer redial queue: only the lowest
        # no_answer_count tier is dialable, so a pass drains the count-0 agents
        # (each leaving for a default list/trash, or bumping to count 1), then
        # the next tier opens — the queue can never loop on the same
        # never-answering agents. The floor is computed inside the same tenant
        # scope as the outer query so a multi-org list can't under-select.
        if list_id == AGENT_NO_ANSWER_LIST_ID and list_param_idx is not None:
            floor = (
                "SELECT MIN(a2.no_answer_count) FROM agents a2 "
                f"WHERE a2.list_id = ${list_param_idx} AND a2.deleted_at IS NULL"
            )
            if org_param_idx is not None:
                floor += f" AND a2.organization_id = ${org_param_idx}"
            conditions.append(f"a.no_answer_count = ({floor})")

        where_clause = " AND ".join(conditions)
        
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM agents a WHERE {where_clause}",
            *params
        )
        
        # Rotation order for the agent No-Answer list (AGENT_NO_ANSWER_LIST_ID):
        # oldest contact first so a freshly no-answered agent lands at the
        # bottom of the redial queue instead of the top.
        # Ad-hoc global queues ask for queue_order=True: dial attempts stamp
        # last_contacted_at, so the default order would reshuffle the offset
        # window between pages. A created_at/id order is stable for paging.
        if queue_order:
            order_clause = "a.created_at ASC, a.id ASC"
        else:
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
                           WHERE direction = 'outbound' AND (COALESCE(business_outcome, '') IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact') OR (business_outcome IS NULL AND disposition = 'Answered'))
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
                   COALESCE(cs.answered_count, 0) AS answered_count,
                   TRIM(COALESCE(owner_op.first_name, '') || ' ' || COALESCE(owner_op.last_name, ''))
                       AS owner_name,
                   TRIM(COALESCE(notes_op.first_name, '') || ' ' || COALESCE(notes_op.last_name, ''))
                       AS notes_updated_by_name,
                   TRIM(COALESCE(acq_op.first_name, '') || ' ' || COALESCE(acq_op.last_name, ''))
                       AS acquired_by_name
            FROM agents a
            LEFT JOIN operators owner_op
              ON owner_op.id = a.owner_operator_id AND owner_op.deleted_at IS NULL
            LEFT JOIN operators notes_op
              ON notes_op.id = a.notes_updated_by_operator_id AND notes_op.deleted_at IS NULL
            LEFT JOIN operators acq_op
              ON acq_op.id = a.acquired_by_operator_id AND acq_op.deleted_at IS NULL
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

        rows = [dict(row) for row in rows]
        await hydrate_relationship_state(
            self.db,
            entity_type=ENTITY_AGENT,
            organization_id=organization_id,
            rows=rows,
        )
        await attach_memberships(
            self.db, entity_type=ENTITY_AGENT, rows=rows
        )
        for row in rows:
            effective = normalize_relationship_status(
                row.get("connection_status")
            ) or RELATIONSHIP_STATUS_COLD
            row["connection_status"] = effective
            row["relationship_status"] = effective
            row["is_directory_origin"] = bool(
                row.get("acquisition_method") == ACQUISITION_DIRECTORY_SCRAPE
                or (row.get("phone_type") or "").strip().lower() == "directory"
            )
        return rows, total or 0

    async def get_agent_detail(
        self, agent_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Load one agent with relationship, acquisition, and membership data."""
        agent = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if agent is None:
            return None
        rows = [agent]
        await hydrate_relationship_state(
            self.db,
            entity_type=ENTITY_AGENT,
            organization_id=organization_id,
            rows=rows,
        )
        await attach_memberships(self.db, entity_type=ENTITY_AGENT, rows=rows)
        effective = normalize_relationship_status(agent.get("connection_status")) or RELATIONSHIP_STATUS_COLD
        agent["connection_status"] = effective
        agent["relationship_status"] = effective
        agent["is_directory_origin"] = bool(
            agent.get("acquisition_method") == ACQUISITION_DIRECTORY_SCRAPE
            or (agent.get("phone_type") or "").strip().lower() == "directory"
        )
        agent["meaningful_interactions"] = await list_meaningful_interactions(
            self.db, entity_type=ENTITY_AGENT, entity_id=agent_id
        )
        return agent

    async def update_agent_relationship(
        self,
        agent_id: str,
        status: str,
        *,
        reason: Optional[str] = None,
        notes: Optional[str] = None,
        next_check_in_at: object = "__unset__",
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
        actor_role: Optional[str] = None,
        trigger_source: str = "relationship_api",
    ) -> Optional[dict]:
        """Explicit relationship-status change (the only lifecycle writer)."""
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        await apply_relationship_status_change(
            self.db,
            entity_type=ENTITY_AGENT,
            entity_id=agent_id,
            organization_id=organization_id or existing.get("organization_id"),
            existing=existing,
            new_status=status,
            actor_operator_id=actor_operator_id,
            actor_role=actor_role,
            actor_username=actor_username,
            reason=reason,
            notes=notes,
            next_check_in_at=next_check_in_at,
            trigger_source=trigger_source,
        )
        return await self.get_agent_detail(agent_id, organization_id=organization_id)

    async def record_agent_meaningful_interaction(
        self,
        agent_id: str,
        *,
        notes: Optional[str] = None,
        call_sid: Optional[str] = None,
        sms_message_id: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        occurred_at: Optional[str] = None,
        logged_by_operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Explicitly record a meaningful conversation with its source reference."""
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        now = datetime.now(timezone.utc).isoformat()
        call_ref = call_sid or (
            source_id if (source_type or "").lower() == SOURCE_CALL else None
        )
        sms_ref = sms_message_id or (
            source_id if (source_type or "").lower() == SOURCE_SMS else None
        )
        if call_ref:
            resolved_source_type, resolved_source_id = SOURCE_CALL, call_ref
        elif sms_ref:
            resolved_source_type, resolved_source_id = SOURCE_SMS, sms_ref
        elif source_type and source_type.lower() in (SOURCE_CALL, SOURCE_SMS):
            resolved_source_type, resolved_source_id = source_type.lower(), source_id
        else:
            resolved_source_type, resolved_source_id = SOURCE_MANUAL, None

        result = await record_meaningful_interaction(
            self.db,
            entity_type=ENTITY_AGENT,
            entity_id=agent_id,
            organization_id=organization_id or existing.get("organization_id"),
            source_type=resolved_source_type,
            source_id=resolved_source_id,
            notes=notes,
            logged_by_operator_id=logged_by_operator_id,
            occurred_at=occurred_at,
        )
        if result.get("inserted") and notes:
            await self.db.execute(
                """
                UPDATE agents
                SET description = CASE
                    WHEN description IS NULL OR description = '' THEN $1
                    ELSE description || E'\n' || $1
                END,
                updated_at = $2
                WHERE id = $3
                """,
                f"[Conversation logged] {notes}",
                now,
                agent_id,
            )
        return await self.get_agent_detail(agent_id, organization_id=organization_id)

    async def get_agent_relationship_history(
        self,
        agent_id: str,
        *,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        return await get_relationship_status_history(
            self.db,
            entity_type=ENTITY_AGENT,
            entity_id=agent_id,
            organization_id=organization_id,
        )

    async def update_agent(
        self,
        agent_id: str,
        data: dict,
        operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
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

        if "phone_secondary" in data:
            update_fields.append(f"phone_secondary = ${param_idx}")
            params.append(data["phone_secondary"])
            param_idx += 1

        if "phone_type" in data:
            update_fields.append(f"phone_type = ${param_idx}")
            params.append(data["phone_type"])
            param_idx += 1

        if "brokerage" in data:
            update_fields.append(f"brokerage = ${param_idx}")
            params.append(data["brokerage"])
            param_idx += 1
        
        # Email + availability/verification state move together. Explicit null
        # clears the address; a changed address resets to 'unverified' unless
        # the caller explicitly supplied a status.
        if "email" in data:
            raw_email = normalize_email_value(data.get("email"))
            if is_synthetic_placeholder_email(raw_email):
                raise AgentValidationError(
                    "A generated placeholder email address cannot be stored."
                )
            new_email = raw_email
            explicit_status = data.get("email_status") if "email_status" in data else None
            try:
                if new_email is None:
                    if explicit_status is not None and str(explicit_status).strip().lower() != AGENT_EMAIL_STATUS_UNKNOWN:
                        raise AgentValidationError(
                            "email_status must be 'unknown' when no email address is stored"
                        )
                    new_status = AGENT_EMAIL_STATUS_UNKNOWN
                elif explicit_status is not None:
                    new_status = validate_email_status_pair(new_email, explicit_status)
                else:
                    existing_raw_email = normalize_email_value(existing.get("email"))
                    existing_email = (
                        None
                        if is_synthetic_placeholder_email(existing_raw_email)
                        else existing_raw_email
                    )
                    existing_status = existing.get("email_status")
                    if existing_email == new_email and existing_status in (
                        "unverified", "verified", "bounced"
                    ):
                        new_status = existing_status
                    else:
                        new_status = AGENT_EMAIL_STATUS_UNVERIFIED
            except AgentValidationError:
                raise
            except ValueError as exc:
                raise AgentValidationError(str(exc))
            update_fields.append(f"email = ${param_idx}")
            params.append(new_email)
            param_idx += 1
            update_fields.append(f"email_status = ${param_idx}")
            params.append(new_status)
            param_idx += 1
        elif "email_status" in data:
            if data.get("email_status") is not None:
                existing_raw_email = normalize_email_value(existing.get("email"))
                existing_email = (
                    None
                    if is_synthetic_placeholder_email(existing_raw_email)
                    else existing_raw_email
                )
                try:
                    new_status = validate_email_status_pair(
                        existing_email, data.get("email_status")
                    )
                except ValueError as exc:
                    raise AgentValidationError(str(exc))
                update_fields.append(f"email_status = ${param_idx}")
                params.append(new_status)
                param_idx += 1
        
        if "state_licensed" in data and data["state_licensed"] is not None:
            update_fields.append(f"state_licensed = ${param_idx}")
            params.append(1 if data["state_licensed"] else 0)
            param_idx += 1
        
        if "license_number" in data:
            update_fields.append(f"license_number = ${param_idx}")
            params.append(data["license_number"])
            param_idx += 1

        if "licensed_city" in data:
            update_fields.append(f"licensed_city = ${param_idx}")
            params.append(data["licensed_city"])
            param_idx += 1

        if "licensed_state" in data:
            update_fields.append(f"licensed_state = ${param_idx}")
            params.append(data["licensed_state"])
            param_idx += 1
        
        # Relationship status is never written through the generic field
        # update: it must flow through the relationship service so history,
        # ownership, maintenance override rules and legacy mirroring apply.
        requested_status = data.get("connection_status")
        if requested_status is not None:
            normalized_status = normalize_relationship_status(requested_status)
            if normalized_status is None:
                raise AgentValidationError("Relationship status is required.")
            if normalized_status == RELATIONSHIP_STATUS_DISQUALIFIED and not (
                data.get("relationship_reason") or ""
            ).strip():
                raise AgentValidationError(
                    "A reason is required when disqualifying a relationship."
                )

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
            # Notes attribution: record the operator editing the note (stable
            # operator id, never a display name). Legacy rows stay NULL.
            update_fields.append(f"notes_updated_at = ${param_idx}")
            params.append(now)
            param_idx += 1
            if actor_operator_id:
                update_fields.append(f"notes_updated_by_operator_id = ${param_idx}")
                params.append(actor_operator_id)
                param_idx += 1

        if "source" in data:
            update_fields.append(f"source = ${param_idx}")
            params.append(data["source"])
            param_idx += 1

        if not update_fields and requested_status is None:
            return existing

        if update_fields:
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
            except asyncpg_exceptions.IntegrityConstraintViolationError as e:
                if "duplicate key value violates unique constraint" in str(e) and "email" in str(e):
                    raise ValueError(f"An agent with email '{data.get('email')}' already exists.")
                raise

        # Explicit relationship status changes go through the relationship
        # service (single lifecycle writer).
        if requested_status is not None:
            normalized_status = normalize_relationship_status(requested_status)
            try:
                await apply_relationship_status_change(
                    self.db,
                    entity_type=ENTITY_AGENT,
                    entity_id=agent_id,
                    organization_id=organization_id or existing.get("organization_id"),
                    existing=existing,
                    new_status=normalized_status,
                    actor_operator_id=actor_operator_id,
                    actor_role=data.get("_actor_role"),
                    actor_username=operator_id,
                    reason=data.get("relationship_reason"),
                    notes=data.get("relationship_notes"),
                    next_check_in_at=(
                        data.get("next_check_in_at")
                        if "next_check_in_at" in data
                        else "__unset__"
                    ),
                    trigger_source=data.get("_trigger_source") or "agent_patch",
                    now=now,
                )
            except ValueError as exc:
                raise AgentValidationError(str(exc))

        # Compatibility: moving a contact into a durable campaign list adds a
        # membership; operational queues and relationship lists do not. A
        # generic campaign move has NO relationship lifecycle side effects.
        if "list_id" in data and existing.get("list_id") != data.get("list_id"):
            await add_membership_for_list_if_durable(
                self.db,
                entity_type=ENTITY_AGENT,
                entity_id=agent_id,
                list_id=data.get("list_id"),
                organization_id=organization_id or existing.get("organization_id"),
                actor_operator_id=actor_operator_id,
                origin="list_move",
            )
            await _prune_empty_auto_list_central(self.db, existing.get("list_id"))

        return await self.get_agent_by_id(agent_id, organization_id=organization_id)

    # ── Relationship ownership ─────────────────────────────────────────────
    async def update_agent_ownership(
        self,
        agent_id: str,
        new_owner_operator_id: Optional[str],
        *,
        actor_operator_id: Optional[str],
        actor_role: Optional[str],
        organization_id: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
        trigger_source: str = "manual",
        reason: Optional[str] = None,
        operation_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Assign, reassign, or remove an agent's relationship owner."""
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        result = await apply_ownership_change(
            self.db,
            entity_type=ENTITY_AGENT,
            entity_id=agent_id,
            organization_id=organization_id or existing.get("organization_id"),
            current_owner_operator_id=existing.get("owner_operator_id"),
            new_owner_operator_id=new_owner_operator_id,
            actor_operator_id=actor_operator_id,
            actor_role=actor_role,
            scoped_operator_ids=scoped_operator_ids,
            trigger_source=trigger_source,
            reason=reason,
            operation_id=operation_id,
        )
        updated = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if updated is not None:
            updated["ownership_changed"] = result.get("changed", False)
            updated["previous_owner_operator_id"] = result.get("previous_owner_operator_id")
        return updated

    async def bulk_update_agent_ownership(
        self,
        agent_ids: list[str],
        new_owner_operator_id: Optional[str],
        *,
        actor_operator_id: Optional[str],
        actor_role: Optional[str],
        organization_id: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
        trigger_source: str = "bulk_manual",
        reason: Optional[str] = None,
    ) -> dict:
        """Apply one ownership change to many agents; all-or-nothing on auth."""
        operation_id = str(uuid.uuid4())
        updated_ids: list[str] = []
        for agent_id in agent_ids:
            existing = await self.get_agent_by_id(
                agent_id, organization_id=organization_id
            )
            if existing is None:
                continue
            result = await apply_ownership_change(
                self.db,
                entity_type=ENTITY_AGENT,
                entity_id=agent_id,
                organization_id=organization_id or existing.get("organization_id"),
                current_owner_operator_id=existing.get("owner_operator_id"),
                new_owner_operator_id=new_owner_operator_id,
                actor_operator_id=actor_operator_id,
                actor_role=actor_role,
                scoped_operator_ids=scoped_operator_ids,
                trigger_source=trigger_source,
                reason=reason,
                operation_id=operation_id,
            )
            if result.get("changed"):
                updated_ids.append(agent_id)
        return {
            "updated": len(updated_ids),
            "entity_ids": updated_ids,
            "operation_id": operation_id,
        }

    async def get_agent_ownership_history(
        self,
        agent_id: str,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        """Ownership audit trail (previous/new owner, actor, timestamp)."""
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        rows = await self.db.fetch(
            """
            SELECT h.id, h.entity_type, h.entity_id,
                   h.previous_owner_operator_id, h.new_owner_operator_id,
                   h.changed_by_operator_id, h.action, h.trigger_source,
                   h.reason, h.operation_id, h.created_at,
                   TRIM(COALESCE(prev.first_name, '') || ' ' || COALESCE(prev.last_name, ''))
                       AS previous_owner_name,
                   TRIM(COALESCE(next_op.first_name, '') || ' ' || COALESCE(next_op.last_name, ''))
                       AS new_owner_name,
                   TRIM(COALESCE(actor.first_name, '') || ' ' || COALESCE(actor.last_name, ''))
                       AS changed_by_name
            FROM relationship_ownership_history h
            LEFT JOIN operators prev ON prev.id = h.previous_owner_operator_id
            LEFT JOIN operators next_op ON next_op.id = h.new_owner_operator_id
            LEFT JOIN operators actor ON actor.id = h.changed_by_operator_id
            WHERE h.entity_type = 'agent' AND h.entity_id = $1
            ORDER BY h.created_at DESC, h.id DESC
            LIMIT 200
            """,
            agent_id,
        )
        return [dict(row) for row in rows]

    async def _is_directory_agent(self, agent: dict) -> bool:
        """
        True when the agent belongs to the Homes.com directory cohort.

        Durable origin marker is the original acquisition method
        ('directory_scrape', backfilled in migration 092). Legacy markers
        (`phone_type='directory'` and membership in an is_directory list)
        remain accepted for records without attribution yet; durable
        identification survives phone promotion, list moves, and repeat
        listing scrapes.
        """
        if agent.get("acquisition_method") == ACQUISITION_DIRECTORY_SCRAPE:
            return True
        if (agent.get("phone_type") or "").strip().lower() == "directory":
            return True
        list_id = agent.get("list_id")
        if not list_id:
            return False
        marker = await self.db.fetchval(
            """
            SELECT 1 FROM campaign_lists
            WHERE id = $1 AND is_directory = 1 AND deleted_at IS NULL
            """,
            list_id,
        )
        return bool(marker)

    async def set_personal_phone(
        self,
        agent_id: str,
        phone: str,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Promote a directory agent's personal phone number to the dialed primary.

        Directory cards only expose a public directory/office line, so the
        power dialer lets operators record the agent's personal number. The new
        number becomes `phone` with `phone_type='direct'` (matching the
        direct-wins rule in LeadService.resolve_scraped_agent) and the previous
        directory number is preserved as `phone_secondary` when no alternate is
        already stored. Because call and SMS paths resolve the agent through
        `agents.phone`, the promoted personal number becomes the primary for
        both calls and texts. Restricted to directory agents; returns None for
        missing/out-of-scope rows so the router can 404.
        """
        normalized_phone = (phone or "").strip()
        if phone_key(normalized_phone) is None:
            raise AgentValidationError("Enter a valid phone number with at least 10 digits.")

        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None
        if not await self._is_directory_agent(existing):
            raise AgentValidationError(
                "Personal phone can only be added for directory agents."
            )

        updates: dict = {
            "phone": normalized_phone,
            "phone_type": "direct",
        }
        old_phone = (existing.get("phone") or "").strip()
        old_key = phone_key(old_phone)
        if (
            old_phone
            and old_key
            and old_key != phone_key(normalized_phone)
            and not (existing.get("phone_secondary") or "").strip()
        ):
            updates["phone_secondary"] = old_phone

        return await self.update_agent(
            agent_id,
            updates,
            organization_id=organization_id,
        )

    async def record_no_answer(
        self, agent_id: str, description: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Record a No Answer disposition from the power dialer.

        Increments the monotonic attempt counter (capped implicitly by the UI,
        which hides the action at AGENT_NO_ANSWER_COUNT_CAP), reassigns the
        agent to the No-Answer redial list, and stamps last_contacted_at so the
        rotation sinks them to the bottom. This is the ONLY path that may
        increment no_answer_count — the details-modal status change no longer
        offers No Answer.
        """
        existing = await self.get_agent_by_id(agent_id, organization_id=organization_id)
        if existing is None:
            return None

        now = datetime.now(timezone.utc).isoformat()
        fields = [
            "list_id = $1",
            "no_answer_count = no_answer_count + 1",
            "last_contacted_at = $2",
        ]
        params: list = [AGENT_NO_ANSWER_LIST_ID, now]
        if description is not None:
            params.append(description)
            fields.append(f"description = ${len(params)}")
        params.append(agent_id)
        id_idx = len(params)
        org_clause = ""
        if organization_id:
            params.append(organization_id)
            org_clause = f" AND organization_id = ${len(params)}"
        params.append(now)
        updated_at_idx = len(params)
        fields.append(f"updated_at = ${updated_at_idx}")

        async with transaction(self.db) as conn:
            await conn.execute(
                f"""
                UPDATE agents
                SET {', '.join(fields)}
                WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
                """,
                *params,
            )
            from core.feature_flags import work_queues_enabled
            if work_queues_enabled():
                # Dynamic No Answer queue: keep campaign pointer intact and
                # derive queue placement from contact_work_state.
                await conn.execute(
                    "UPDATE agents SET list_id = $2 WHERE id = $1",
                    agent_id, existing.get("list_id"),
                )
                from work.state import record_call_outcome
                await record_call_outcome(
                    conn,
                    entity_type="agent",
                    entity_id=agent_id,
                    organization_id=organization_id or existing.get("organization_id"),
                    outcome="no_answer",
                    source_key=f"manual-no-answer:{uuid.uuid4()}",
                    completed_at=now,
                )
            # No Answer is a dial-out: the source market list may now be empty
            # and must leave the sidebar like any other move. Same transaction
            # so a failed prune cannot leave the list permanently orphaned.
            # Skipped when the agent was already on the No-Answer queue (a
            # system list, never pruned).
            if existing.get("list_id") != AGENT_NO_ANSWER_LIST_ID and not work_queues_enabled():
                await prune_empty_auto_list(conn, existing.get("list_id"))
        return await self.get_agent_by_id(agent_id, organization_id=organization_id)

    async def _prune_list_if_empty_for_agent(self, agent_id: str) -> None:
        """
        Prune the market list a just-trashed agent left behind.

        The soft-deleted agent keeps its list_id, so the list is resolved from
        the agent row and pruned only when no live member remains.
        """
        from core.feature_flags import inventory_allocation_enabled
        if inventory_allocation_enabled():
            return
        now = datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            UPDATE campaign_lists
            SET deleted_at = $1
            WHERE deleted_at IS NULL
              AND auto_prune = 1
              AND id = (SELECT list_id FROM agents WHERE id = $2)
              AND NOT EXISTS (
                  SELECT 1 FROM agents a
                  WHERE a.list_id = campaign_lists.id AND a.deleted_at IS NULL
              )
            """,
            now, agent_id,
        )

    async def _revive_list_for_restored_agents(self, agent_ids: list[str]) -> None:
        """
        Un-delete the auto-prune market list(s) of restored agents.

        A trashed agent keeps its list_id; if that market list was auto-pruned
        while the agent sat in the trash, restoring the agent must bring the
        list back so it is not stranded in All Agents.
        """
        if not agent_ids:
            return
        await self.db.execute(
            """
            UPDATE campaign_lists
            SET deleted_at = NULL
            WHERE deleted_at IS NOT NULL
              AND auto_prune = 1
              AND id IN (
                  SELECT list_id FROM agents WHERE id = ANY($1::text[])
              )
            """,
            agent_ids,
        )

    async def delete_agent(self, agent_id: str, organization_id: Optional[str] = None) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [now, agent_id, organization_id] if organization_id else [now, agent_id]
        status = await self.db.execute(
            f"UPDATE agents SET deleted_at = $1 WHERE id = $2 AND deleted_at IS NULL{org_clause}",
            *params
        )
        # Check if the execution returned 'UPDATE 1' or higher
        deleted = int(status.split()[-1]) > 0
        if deleted:
            # The soft-deleted agent retains its list_id; if it was the last
            # live member, its market list is now stale and is pruned.
            await self._prune_list_if_empty_for_agent(agent_id)
        return deleted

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
        # Bring back the agent's market list if it was auto-pruned while the
        # agent sat in the trash, so the restore is not stranded.
        await self._revive_list_for_restored_agents([agent_id])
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
        count = int(status.split()[-1])
        if count > 0:
            await self._revive_list_for_restored_agents(agent_ids)
        return count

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
        cleaned = normalize_email_value(email)
        if cleaned is None or is_synthetic_placeholder_email(cleaned):
            return False
        row = await self.db.fetchrow(
            "SELECT id FROM agents WHERE email = $1 AND deleted_at IS NULL",
            cleaned
        )
        return row is not None
