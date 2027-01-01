"""
backend/leads/service.py

Lead service for database operations.
Handles CRUD operations for leads with proper cent conversion.

Updated for Off-Market & Campaign List architecture:
- Prospect stage added to STAGE_ORDER
- New fields handled in create_lead, update_lead_fields
- Bulk import with transactional rollback
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import logging
import uuid
import json
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from agents.service import AgentService
from core.acquisition import (
    ACQUISITION_CSV_IMPORT,
    ACQUISITION_DIRECTORY_SCRAPE,
    ACQUISITION_INBOUND,
    ACQUISITION_LISTING_SCRAPE,
    ACQUISITION_MANUAL_ENTRY,
    ACQUISITION_OTHER,
    ACQUISITION_UNKNOWN,
    ACQUISITION_WEBSITE_REGISTRATION,
    append_acquisition_event,
    record_original_acquisition,
    record_original_acquisition_many,
    record_supplementary_acquisition,
)
from core.address import parse_address_market
from core.db import transaction
from core.demo import DEMO_ORG_ID
from core.deps import has_agent_access, has_prospect_access
from core.email import (
    AGENT_EMAIL_STATUS_UNKNOWN,
    AGENT_EMAIL_STATUS_UNVERIFIED,
    is_synthetic_placeholder_email,
    normalize_email_value,
)
from core.models import ADDRESS_FALLBACK, DEFAULT_ORG_ID
from core.ownership import (
    ENTITY_LEAD,
    apply_ownership_change,
    assert_can_change_ownership,
)
from core.phone import phone_key
from lists.memberships import (
    add_membership_for_list_if_durable,
    attach_memberships,
    membership_queue_condition,
    prune_empty_auto_list as prune_empty_auto_list_central,
)
from core.lead_events import record_initial_stage
from leads.constants import (
    ACQUISITION_TRACK_AGENT,
    DRAFT_SENT_ADVANCEABLE_STAGES,
    STAGE_ORDER,
    classify_acquisition_track,
)
from leads.schemas import (
    BOARD_KANBAN_STAGES,
    SORTABLE_LEAD_COLUMNS,
    BulkLeadItem,
    DirectoryAgentsIngestRequest,
    WebhookIngestRequest,
)
from twilio_integration.service import get_twilio_service

logger = logging.getLogger(__name__)

# Hard server-side ceiling for the kanban board payload. The board is one
# un-paginated query by design (all five columns at once), but an unbounded
# active pipeline would let one request materialize the whole table. The cap is
# far above any realistic pipeline size, so current boards are unchanged while
# memory stays bounded.
BOARD_LEADS_MAX = 2000

# Rows materialized per chunk when streaming the CSV export, so peak memory is
# O(chunk) instead of O(all leads).
CSV_EXPORT_CHUNK_SIZE = 500

# Pipeline stage ordering and the draft-advanceable stage set now live in the
# canonical leads/constants.py (re-exported here for any legacy importer). See
# that module for the full stage history and the DB-CHECK parity contract.

# Fields the PATCH /api/leads/{id} endpoint may update. Whitelisted in the
# service (audit PR 4 §7) so the router stays thin and an unlisted key can never
# reach the UPDATE builder. Clear-vs-ignore semantics: a key present in the
# request body is applied verbatim (null clears, a value sets) while absent
# keys are left untouched.
LEAD_PATCHABLE_FIELDS = (
    "arv_override", "owner_name", "owner_phone", "lead_source",
    "agent_id", "list_id", "next_follow_up_at",
    "address", "listed_price", "beds", "baths", "sqft", "notes",
)

# Prospect No-Answer lists are rotation queues, not recency feeds. Marking a
# lead No Answer reassigns it onto one of these lists (bumping `updated_at`),
# and the dialer must then surface the LEAST-recently-touched leads first so a
# restart never opens on the leads just called. Every other prospect list keeps
# the default newest-first order. Mirrors the agent-side rotation in
# agents/service.py (keyed on `last_contacted_at`).
NO_ANSWER_ROTATION_LIST_IDS = frozenset({
    "prospect-no-answer-list",
    "prospect-facebook-no-answer-list",
})


def _get_stage_index(stage: str) -> int:
    """
    Get the numeric index of a kanban stage for comparison.

    Returns -1 for a stage absent from STAGE_ORDER. Callers must never let a
    -1 index reach a ratchet comparison (it makes an unknown stage look like it
    precedes everything); update_lead_stage rejects such a stage up front.
    """
    try:
        return STAGE_ORDER.index(stage)
    except ValueError:
        return -1


def _infer_lead_acquisition(
    lead_source: Optional[str],
    address: Optional[str] = None,
) -> tuple[str, Optional[str]]:
    """Conservative acquisition inference from existing lead evidence."""
    source = (lead_source or "").strip()
    lowered = source.lower()
    if lowered == "facebook":
        return ACQUISITION_INBOUND, "Facebook"
    if lowered in ("website", "driven by assets"):
        return ACQUISITION_WEBSITE_REGISTRATION, "Driven By Assets"
    if lowered == "zillow":
        return ACQUISITION_LISTING_SCRAPE, "Zillow"
    if lowered == "agent listing":
        return ACQUISITION_LISTING_SCRAPE, None
    if "propwire" in lowered:
        return ACQUISITION_CSV_IMPORT, "PropWire"
    if lowered == "other" and str(address or "").startswith("Inbound Call ("):
        return ACQUISITION_INBOUND, "Phone"
    if source:
        return ACQUISITION_OTHER, source
    return ACQUISITION_UNKNOWN, None


def _normalize_address(value: Optional[str]) -> str:
    """Collapse case + whitespace so equivalent address strings share a key."""
    return " ".join(str(value or "").strip().lower().split())


def ingest_track_authorized(identity: object, acquisition_track: str) -> bool:
    """Return True when the ingest identity may act in the acquisition track."""
    if not isinstance(identity, dict):
        return False
    if acquisition_track == ACQUISITION_TRACK_AGENT:
        return has_agent_access(identity)
    return has_prospect_access(identity)


class IngestExistingDomainError(Exception):
    """Raised when an ingest-key conflict resolves outside the caller's domain."""

    def __init__(self, acquisition_track: str):
        self.acquisition_track = acquisition_track
        super().__init__(
            "Ingest conflict resolved to an unauthorized acquisition domain."
        )


def _ensure_existing_ingest_authorized(existing, identity: object) -> None:
    existing_track = classify_acquisition_track(
        kanban_stage=existing.get("kanban_stage"),
        lead_source=existing.get("lead_source"),
        has_agent_association=existing.get("agent_id") is not None,
    )
    if not ingest_track_authorized(identity, existing_track):
        raise IngestExistingDomainError(existing_track)


def ingest_webhook_acquisition_track(data: WebhookIngestRequest) -> str:
    """Classify the acquisition track a webhook ingest payload will persist.

    Mirrors `LeadService.ingest_webhook_lead` field projection so router-level
    departmental authorization runs against the canonical track before any
    business-data mutation. Agent-domain payloads include Agent Listing
    listings (even when agent contact details could not be extracted),
    listing-source scrapes, and agent-associated payloads (explicit agent
    reference or scraped agent details that will resolve an agent).
    """
    kanban_stage = (
        data.kanban_stage if data.kanban_stage == "Agent Listing" else "Ingested"
    )
    source = (data.source or data.lead_source or "").strip()
    if not source:
        source = "Zillow" if kanban_stage == "Agent Listing" else None
    lead_source = (data.lead_source or source or "").strip() or None
    will_resolve_agent = bool(data.agent_name) and bool(
        data.agent_phone
        or data.agent_broker_phone
        or data.agent_email
        or data.agent_license
    )
    has_agent_association = data.agent_id is not None or will_resolve_agent
    return classify_acquisition_track(
        kanban_stage=kanban_stage,
        lead_source=lead_source,
        has_agent_association=has_agent_association,
    )


def _real_email_or_none(value: Optional[str]) -> Optional[str]:
    """Normalize an incoming email, treating legacy @scraped.com placeholders as absent.

    Backward compatibility for older installed bookmarklets that still submit
    generated placeholder addresses: they are ignored rather than stored.
    """
    cleaned = normalize_email_value(value)
    if cleaned is None or is_synthetic_placeholder_email(cleaned):
        return None
    return cleaned


async def insert_leads_into_list(
    conn,
    *,
    list_name: str,
    organization_id: Optional[str],
    is_buyer_list: bool,
    list_type: Optional[str],
    leads_data: list[dict],
    import_request_id: Optional[str] = None,
    acquisition_method: Optional[str] = None,
    acquisition_source: Optional[str] = None,
    acquired_by_operator_id: Optional[str] = None,
    acquisition_evidence_prefix: Optional[str] = None,
    target_campaign_list_id: Optional[str] = None,
    stats: Optional[dict] = None,
) -> tuple[str, list[str]]:
    """
    Create a campaign_list plus its leads with the guarded NOT EXISTS(address)
    insert, returning (list_id, inserted_lead_ids). Caller owns the transaction.

    Extracted from LeadService.bulk_import (S1 §7.1) so the sourcing commit path
    reuses the exact bulk-insert semantics instead of duplicating them. The
    dedupe guard is scoped to the organization: a lead owned by another org must
    never suppress this org's import (cross-tenant existence leak / data loss).

    `potential_contacts` is derived from the owner/phone grouping exactly as the
    CSV import does. The read-back of actually-inserted ids keeps imported_count
    correct when the guard suppresses a duplicate.
    """
    from collections import defaultdict
    from core.feature_flags import inventory_allocation_enabled

    allocation_enabled = inventory_allocation_enabled() or bool(target_campaign_list_id)

    if import_request_id:
        # Serialize retries of the same client request id and replay a prior
        # committed import instead of creating a duplicate list.
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext('import:' || $1))",
            import_request_id,
        )
        existing = await conn.fetchrow(
            "SELECT id FROM campaign_lists WHERE import_request_id = $1 "
            "AND deleted_at IS NULL",
            import_request_id,
        )
        if existing is not None:
            existing_id = existing["id"]
            id_rows = await conn.fetch(
                "SELECT id FROM leads WHERE list_id = $1 AND deleted_at IS NULL",
                existing_id,
            )
            return existing_id, [r["id"] for r in id_rows]

    now = datetime.now(timezone.utc).isoformat()
    batch_id = str(uuid.uuid4())
    campaign_row = None
    if target_campaign_list_id:
        campaign_row = await conn.fetchrow(
            """
            SELECT id, name, campaign_role, archived_at, list_type
            FROM campaign_lists
            WHERE id = $1 AND deleted_at IS NULL
              AND ($2::TEXT IS NULL OR organization_id = $2 OR organization_id IS NULL)
            """,
            target_campaign_list_id, organization_id,
        )
        if not campaign_row:
            raise ValueError("Target campaign not found.")
        if campaign_row["list_type"] not in ("PROSPECT", list_type or "PROSPECT"):
            raise ValueError("Target campaign type does not match this import.")
        if campaign_row["campaign_role"] not in ("import_inventory", "curated", "inbound_source"):
            raise ValueError("Target campaign does not support imports.")
        if campaign_row["archived_at"]:
            # Appending to an archived/exhausted campaign intentionally reopens it.
            await conn.execute(
                "UPDATE campaign_lists SET archived_at = NULL, archived_by_operator_id = NULL WHERE id = $1",
                target_campaign_list_id,
            )
        list_id = campaign_row["id"]
        list_name = campaign_row["name"]
        existing_campaign = True
    else:
        existing_campaign = False
        list_id = str(uuid.uuid4())
        if import_request_id:
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, is_buyer_list, list_type,
                    import_request_id, campaign_role
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, 'import_inventory')
                """,
                list_id, list_name, now, organization_id, 1 if is_buyer_list else 0,
                list_type or "PROSPECT", import_request_id,
            )
        else:
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, is_buyer_list, list_type,
                    campaign_role
                )
                VALUES ($1, $2, $3, $4, $5, $6, 'import_inventory')
                """,
                list_id, list_name, now, organization_id, 1 if is_buyer_list else 0,
                list_type or "PROSPECT",
            )

    if allocation_enabled:
        await conn.execute(
            """
            INSERT INTO campaign_import_batches (
                id, organization_id, campaign_list_id, entity_type,
                acquisition_method, acquisition_source, imported_by_operator_id,
                rows_received, created_count, matched_existing_count,
                duplicate_count, invalid_count, import_request_id, created_at
            ) VALUES ($1,$2,$3,'lead',$4,$5,$6,$7,0,0,0,0,$8,$9)
            ON CONFLICT (id) DO NOTHING
            """,
            batch_id, organization_id, list_id,
            acquisition_method or ACQUISITION_CSV_IMPORT,
            acquisition_source or list_name, acquired_by_operator_id,
            len(leads_data), import_request_id, now,
        )

    address_groups: dict[str, list[dict]] = defaultdict(list)
    for lead_data in leads_data:
        address_groups[lead_data["address"]].append(lead_data)

    duplicate_in_batch = sum(max(0, len(rows) - 1) for rows in address_groups.values())
    existing_active: dict[str, str] = {}
    existing_deleted: dict[str, str] = {}
    if allocation_enabled:
        existing_rows = await conn.fetch(
            """
            SELECT id, address, deleted_at
            FROM leads
            WHERE address = ANY($1::TEXT[])
              AND organization_id IS NOT DISTINCT FROM $2
            ORDER BY (deleted_at IS NULL) DESC, created_at ASC, id ASC
            """,
            list(address_groups.keys()), organization_id,
        )
        for row in existing_rows:
            addr = row["address"]
            if row["deleted_at"] is None and addr not in existing_active:
                existing_active[addr] = row["id"]
            elif row["deleted_at"] is not None and addr not in existing_active and addr not in existing_deleted:
                existing_deleted[addr] = row["id"]
    matched_existing_addresses: dict[str, str] = {}
    matched_deleted_addresses: dict[str, str] = {}

    # Build the guarded INSERT's parameter sets once, then send the whole batch
    # with executemany (asyncpg pipelines them) instead of one round-trip per
    # address group. The WHERE NOT EXISTS guard keeps the import idempotent (the
    # previous `ON CONFLICT (address)` assumed a unique constraint that was
    # never created and raised). $20 is the org id, so the guard only matches
    # leads owned by the same organization (NULL-org system rows match NULL).
    insert_sql = """
        INSERT INTO leads (
            id, source_url, address, listed_price,
            owner_name, owner_phone, potential_contacts, lead_source,
            beds, baths, sqft, year_built, dom,
            raw_description, kanban_stage,
            list_id, agent_id, created_at, updated_at,
            organization_id, owner_email, buyer_intent, city, state
        )
        SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24
        WHERE NOT EXISTS (
            SELECT 1 FROM leads
             WHERE address = $3 AND deleted_at IS NULL
               AND organization_id IS NOT DISTINCT FROM $20
        )
    """
    insert_params: list[tuple] = []
    candidate_ids: list[str] = []

    for address, rows in address_groups.items():
        # Rediscovery/duplicate handling: active matches get a membership and
        # supplementary acquisition evidence; trashed matches are intentionally
        # not silently restored. Neither creates a duplicate contact or returns
        # processed contacts to shared inventory.
        if address in existing_active:
            matched_existing_addresses[address] = existing_active[address]
            continue
        if address in existing_deleted:
            matched_deleted_addresses[address] = existing_deleted[address]
            continue
        contacts_map: dict[str, set[str]] = {}
        for row in rows:
            name = row.get("owner_name")
            phone = row.get("owner_phone")
            if name:
                if name not in contacts_map:
                    contacts_map[name] = set()
                if phone:
                    contacts_map[name].add(phone)

        potential_contacts_json = json.dumps([
            {"name": name, "phones": sorted(list(phones))}
            for name, phones in sorted(contacts_map.items())
            if name
        ])

        merged: dict[str, object] = {}
        scalar_keys = (
            "source_url", "listed_price", "lead_source",
            "beds", "baths", "sqft", "year_built", "dom",
            "raw_description", "agent_id", "owner_email", "city", "state",
        )
        for key in scalar_keys:
            for row in rows:
                val = row.get(key)
                if val is not None:
                    merged[key] = val
                    break

        lead_id = str(uuid.uuid4())
        candidate_ids.append(lead_id)
        # Persist market at import/sourcing (decision 3): explicit values from
        # the source win; otherwise parse the address as a backup.
        city = merged.get("city")
        state = merged.get("state")
        if not city or not state:
            parsed_city, parsed_state = parse_address_market(address)
            city = city or parsed_city
            state = state or parsed_state
        insert_params.append((
            lead_id,
            merged.get("source_url"),
            address,
            merged.get("listed_price"),
            None,
            None,
            potential_contacts_json,
            merged.get("lead_source"),
            merged.get("beds"),
            merged.get("baths"),
            merged.get("sqft"),
            merged.get("year_built"),
            merged.get("dom"),
            merged.get("raw_description"),
            "Prospect",
            list_id,
            merged.get("agent_id"),
            now,
            now,
            organization_id,
            merged.get("owner_email"),
            1 if is_buyer_list else 0,
            city,
            state,
        ))

    inserted_ids: set[str] = set()
    if insert_params:
        # The guarded INSERT may insert nothing per row, so the actually-
        # inserted ids are read back (not assumed) — this preserves
        # imported_count for a fully deduped import.
        await conn.executemany(insert_sql, insert_params)
        inserted = await conn.fetch(
            "SELECT id FROM leads WHERE id = ANY($1::text[])",
            candidate_ids,
        )
        inserted_ids = {r["id"] for r in inserted}

    lead_ids = [cid for cid in candidate_ids if cid in inserted_ids]
    if lead_ids:
        # Every imported row enters at 'Prospect'; seed the funnel base so the
        # Stage-to-Stage chart can convert out of the lane entry (migration 060).
        await conn.executemany(
            """
            INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
            VALUES ($1, $2, NULL, 'Prospect', NULL, $3)
            ON CONFLICT DO NOTHING
            """,
            [(str(uuid.uuid4()), lid, now) for lid in lead_ids],
        )
        # Durable acquisition attribution + campaign memberships for the
        # imported batch (idempotent via unique evidence key / active index).
        try:
            resolved_method = acquisition_method or ACQUISITION_CSV_IMPORT
            resolved_source = acquisition_source or list_name
            evidence_prefix = acquisition_evidence_prefix or (
                f"import-list:{list_id}"
            )
            await conn.execute(
                """
                UPDATE leads
                SET acquisition_method = $1,
                    acquisition_source = $2,
                    acquired_by_operator_id = $3,
                    acquired_at = $4
                WHERE id = ANY($5::TEXT[])
                  AND (acquisition_method IS NULL OR acquisition_method = ''
                       OR acquisition_method = 'unknown')
                """,
                resolved_method,
                resolved_source,
                acquired_by_operator_id,
                now,
                lead_ids,
            )
            await conn.executemany(
                """
                INSERT INTO contact_acquisition_events (
                    id, organization_id, entity_type, entity_id,
                    acquisition_method, acquisition_source,
                    acquired_by_operator_id, acquired_at, metadata,
                    evidence_key, created_at
                ) VALUES ($1, $2, 'lead', $3, $4, $5, $6, $7, NULL, $8, $9)
                ON CONFLICT DO NOTHING
                """,
                [
                    (
                        str(uuid.uuid4()),
                        organization_id,
                        lid,
                        resolved_method,
                        resolved_source,
                        acquired_by_operator_id,
                        now,
                        f"{evidence_prefix}:{lid}",
                        now,
                    )
                    for lid in lead_ids
                ],
            )
            await conn.executemany(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id, campaign_list_id,
                    added_at, added_by_operator_id, membership_origin,
                    membership_kind, import_batch_id, is_inventory_origin
                ) VALUES ($1, $2, 'lead', $3, $4, $5, $6, 'import', 'original_import', $7, 1)
                ON CONFLICT DO NOTHING
                """,
                [
                    (
                        str(uuid.uuid4()),
                        organization_id,
                        lid,
                        list_id,
                        now,
                        acquired_by_operator_id,
                        batch_id,
                    )
                    for lid in lead_ids
                ],
            )
            await conn.execute(
                """
                UPDATE leads
                SET original_campaign_list_id = COALESCE(original_campaign_list_id, $2)
                WHERE id = ANY($1::TEXT[])
                """,
                lead_ids, list_id,
            )
        except (AssertionError, KeyError, AttributeError):
            pass

    # Existing active rediscoveries: add campaign membership + supplementary
    # evidence without changing ownership, list pointer or work history.
    matched_ids = list(matched_existing_addresses.values())
    if matched_ids:
        resolved_method = acquisition_method or ACQUISITION_CSV_IMPORT
        resolved_source = acquisition_source or list_name
        evidence_prefix = acquisition_evidence_prefix or f"import-list:{list_id}"
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext('import:' || $1))",
            import_request_id or f"{list_id}:{batch_id}",
        )
        await conn.executemany(
            """
            INSERT INTO campaign_memberships (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                added_at, added_by_operator_id, membership_origin,
                membership_kind, import_batch_id, is_inventory_origin
            ) VALUES ($1,$2,'lead',$3,$4,$5,$6,'import','rediscovery',$7,0)
            ON CONFLICT DO NOTHING
            """,
            [
                (
                    str(uuid.uuid4()), organization_id, lid, list_id, now,
                    acquired_by_operator_id, batch_id,
                )
                for lid in matched_ids
            ],
        )
        await conn.executemany(
            """
            INSERT INTO contact_acquisition_events (
                id, organization_id, entity_type, entity_id,
                acquisition_method, acquisition_source,
                acquired_by_operator_id, acquired_at, metadata,
                evidence_key, created_at
            ) VALUES ($1,$2,'lead',$3,$4,$5,$6,$7,$8,$9,$7)
            ON CONFLICT DO NOTHING
            """,
            [
                (
                    str(uuid.uuid4()), organization_id, lid, resolved_method,
                    resolved_source, acquired_by_operator_id, now,
                    json.dumps({"import_batch_id": batch_id, "rediscovery": True}),
                    f"{evidence_prefix}:rediscovery:{batch_id}:{lid}",
                )
                for lid in matched_ids
            ],
        )
        await conn.execute(
            """
            UPDATE leads
            SET original_campaign_list_id = COALESCE(original_campaign_list_id, $2)
            WHERE id = ANY($1::TEXT[])
            """,
            matched_ids, list_id,
        )

    created_count = len(lead_ids)
    matched_existing_count = len(matched_existing_addresses) + len(matched_deleted_addresses)
    if allocation_enabled:
        await conn.execute(
            """
            UPDATE campaign_import_batches
            SET rows_received = $2, created_count = $3,
                matched_existing_count = $4, duplicate_count = $5, invalid_count = $6,
                acquisition_method = $7, acquisition_source = $8
            WHERE id = $1
            """,
            batch_id, len(leads_data), created_count, matched_existing_count,
            duplicate_in_batch, len(matched_deleted_addresses),
            acquisition_method or ACQUISITION_CSV_IMPORT,
            acquisition_source or list_name,
        )
    if stats is not None:
        stats.update({
            "batch_id": batch_id,
            "rows_received": len(leads_data),
            "created_count": created_count,
            "matched_existing_count": len(matched_existing_addresses),
            "duplicate_count": duplicate_in_batch + len(matched_deleted_addresses),
            "invalid_count": len(matched_deleted_addresses),
            "deleted_matches": len(matched_deleted_addresses),
        })
    return list_id, lead_ids


class IngestAgentReferenceError(Exception):
    """Raised when an explicit ingest agent_id is missing or out of scope."""


class LeadService:
    def __init__(self, db: asyncpg.Connection):
        self.db = db
        # §4: reuse the shared TwilioService singleton instead of constructing
        # a new SDK Client per request (round-robin caller-ID state is shared).
        self.twilio_svc = get_twilio_service()

    async def _get_ingest_conflict_lead(
        self,
        organization_id: Optional[str],
        ingest_key: str,
        *,
        lock: bool = False,
        db=None,
    ):
        query = (
            "SELECT id, kanban_stage, lead_source, agent_id FROM leads "
            "WHERE organization_id = $1 AND ingest_key = $2"
        )
        if lock:
            query += " FOR UPDATE"
        return await (db or self.db).fetchrow(
            query, organization_id, ingest_key
        )

    async def create_lead(
        self,
        data: dict,
        organization_id: Optional[str] = None,
        ingest_key: Optional[str] = None,
        *,
        acquisition_method: Optional[str] = None,
        acquisition_source: Optional[str] = None,
        acquired_by_operator_id: Optional[str] = None,
        acquisition_evidence_key: Optional[str] = None,
        referring_operator_id: Optional[str] = None,
        referring_external: Optional[str] = None,
        acquisition_metadata: Optional[dict] = None,
        ingest_identity: Optional[dict] = None,
    ) -> tuple[str, bool]:
        lead_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        inferred_method, inferred_source = _infer_lead_acquisition(
            data.get("lead_source"), data.get("address")
        )
        resolved_method = acquisition_method or inferred_method
        resolved_source = (
            acquisition_source
            if acquisition_source is not None
            else inferred_source
        )

        async def _record_acquisition(target_lead_id: str) -> None:
            try:
                await record_original_acquisition(
                    self.db,
                    entity_type=ENTITY_LEAD,
                    entity_id=target_lead_id,
                    organization_id=organization_id,
                    method=resolved_method,
                    source=resolved_source,
                    acquired_by_operator_id=acquired_by_operator_id,
                    acquired_at=now,
                    metadata=acquisition_metadata,
                    referring_operator_id=referring_operator_id,
                    referring_external=referring_external,
                    evidence_key=acquisition_evidence_key or ingest_key,
                )
            except AttributeError:
                pass

        # A pocket listing always has a listing source; if a legacy caller omits
        # it, attribute the lead rather than writing a NULL that would later be
        # reported as the 'Prospects' bucket.
        if data.get("kanban_stage") == "Agent Listing" and not data.get("lead_source"):
            data = {**data, "lead_source": "Agent Listing"}

        if ingest_key is not None:
            # Ingest idempotency: a re-delivered bookmarklet POST (same
            # normalized address + source_url) conflicts on the partial unique
            # index and returns no row — echo the existing lead instead of
            # creating a duplicate. Non-ingest callers keep the plain insert.
            row = await self.db.fetchrow("""
                INSERT INTO leads (
                    id, source_url, address, listed_price, arv_override,
                    owner_name, owner_phone, lead_source, agent_id,
                    beds, baths, sqft, year_built, dom, price_cuts,
                    raw_description, kanban_stage, created_at, updated_at,
                    organization_id, ingest_key
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
                ON CONFLICT (organization_id, ingest_key)
                WHERE ingest_key IS NOT NULL DO NOTHING
                RETURNING id
            """,
                lead_id,
                data.get("source_url"),
                data["address"],
                data.get("listed_price"),
                data.get("arv_override"),
                data.get("owner_name"),
                data.get("owner_phone"),
                data.get("lead_source"),
                data.get("agent_id"),
                data.get("beds"),
                data.get("baths"),
                data.get("sqft"),
                data.get("year_built"),
                data.get("dom"),
                data.get("price_cuts"),
                data.get("raw_description"),
                data.get("kanban_stage", "Ingested"),
                now,
                now,
                organization_id,
                ingest_key,
            )
            if row is None:
                # Idempotency is organization-scoped (migration 120): never
                # resolve or echo a lead belonging to another organization.
                # Re-read the committed conflict row under a row lock and
                # re-check its acquisition domain before mutating evidence, so
                # concurrent conflict resolution cannot bypass authorization.
                async with transaction(self.db) as conn:
                    existing = await self._get_ingest_conflict_lead(
                        organization_id, ingest_key, lock=True, db=conn
                    )
                    if not existing:
                        raise RuntimeError(
                            "ingest conflict could not be resolved within organization"
                        )
                    _ensure_existing_ingest_authorized(existing, ingest_identity)
                    # Rediscovery of an existing listing: preserve original
                    # acquisition and append idempotent supplementary evidence.
                    await record_original_acquisition(
                        conn,
                        entity_type=ENTITY_LEAD,
                        entity_id=existing["id"],
                        organization_id=organization_id,
                        method=resolved_method,
                        source=resolved_source,
                        acquired_by_operator_id=acquired_by_operator_id,
                        acquired_at=now,
                        metadata=acquisition_metadata,
                        evidence_key=ingest_key,
                    )
                    return existing["id"], False
            await _record_acquisition(str(row["id"]))
            # Fresh ingest: seed the lane entry (Ingested, or Agent Listing for
            # the bookmarklet's pocket-listing mode) as the funnel base.
            await record_initial_stage(
                self.db, str(row["id"]), data.get("kanban_stage", "Ingested"), now
            )
            return lead_id, True

        await self.db.execute("""
            INSERT INTO leads (
                id, source_url, address, listed_price, arv_override,
                owner_name, owner_phone, lead_source, agent_id,
                beds, baths, sqft, year_built, dom, price_cuts,
                raw_description, kanban_stage, created_at, updated_at,
                organization_id
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
        """,
            lead_id,
            data.get("source_url"),
            data["address"],
            data.get("listed_price"),
            data.get("arv_override"),
            data.get("owner_name"),
            data.get("owner_phone"),
            data.get("lead_source"),
            data.get("agent_id"),
            data.get("beds"),
            data.get("baths"),
            data.get("sqft"),
            data.get("year_built"),
            data.get("dom"),
            data.get("price_cuts"),
            data.get("raw_description"),
            data.get("kanban_stage", "Ingested"),
            now,
            now,
            organization_id
        )
        # Seed the creation stage so a lead that never transitions still has a
        # funnel denominator (migration 060 backfills the same for old rows).
        await record_initial_stage(
            self.db, lead_id, data.get("kanban_stage", "Ingested"), now
        )
        await _record_acquisition(lead_id)
        return lead_id, True

    async def get_lead_by_id(self, lead_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        # P1-5: when an organization scope is supplied, rows outside it are
        # invisible (treated as non-existent -> router 404).
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [lead_id, organization_id] if organization_id else [lead_id]
        row = await self.db.fetchrow(
            f"SELECT * FROM leads WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params
        )
        return dict(row) if row else None

    async def get_lead_detail(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Single lead with memberships and hydrated operator display names."""
        lead = await self.get_lead_by_id(lead_id, organization_id=organization_id)
        if lead is None:
            return None
        rows = [lead]
        try:
            await attach_memberships(self.db, entity_type=ENTITY_LEAD, rows=rows)
            names = await self.db.fetch(
                """
                SELECT id,
                       TRIM(COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')) AS full_name
                FROM operators
                WHERE id = ANY($1::TEXT[])
                """,
                [
                    op_id
                    for op_id in (
                        lead.get("assigned_representative_id"),
                        lead.get("acquired_by_operator_id"),
                        lead.get("opportunity_owner_operator_id"),
                    )
                    if op_id
                ],
            )
            name_map = {row["id"]: row["full_name"] for row in names}
            lead["assigned_representative_name"] = name_map.get(
                lead.get("assigned_representative_id")
            )
            lead["acquired_by_name"] = name_map.get(lead.get("acquired_by_operator_id"))
            lead["opportunity_owner_name"] = name_map.get(
                lead.get("opportunity_owner_operator_id")
            )
        except Exception:
            pass
        return lead

    async def update_lead_assignment(
        self,
        lead_id: str,
        assigned_representative_id: Optional[str],
        *,
        actor_operator_id: Optional[str] = None,
        actor_role: Optional[str] = None,
        organization_id: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
        trigger_source: str = "manual",
        reason: Optional[str] = None,
        operation_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Assign, reassign, or clear a seller prospect's assigned representative."""
        existing = await self.get_lead_by_id(lead_id, organization_id=organization_id)
        if existing is None:
            return None
        await apply_ownership_change(
            self.db,
            entity_type=ENTITY_LEAD,
            entity_id=lead_id,
            organization_id=organization_id or existing.get("organization_id"),
            current_owner_operator_id=existing.get("assigned_representative_id"),
            new_owner_operator_id=assigned_representative_id,
            actor_operator_id=actor_operator_id,
            actor_role=actor_role,
            scoped_operator_ids=scoped_operator_ids,
            trigger_source=trigger_source,
            reason=reason,
            operation_id=operation_id,
        )
        return await self.get_lead_detail(lead_id, organization_id=organization_id)

    async def bulk_update_lead_assignment(
        self,
        lead_ids: list[str],
        assigned_representative_id: Optional[str],
        *,
        actor_operator_id: Optional[str] = None,
        actor_role: Optional[str] = None,
        organization_id: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
        trigger_source: str = "bulk_manual",
        reason: Optional[str] = None,
    ) -> dict:
        operation_id = str(uuid.uuid4())
        updated_ids: list[str] = []
        for lead_id in lead_ids:
            existing = await self.get_lead_by_id(lead_id, organization_id=organization_id)
            if existing is None:
                continue
            result = await apply_ownership_change(
                self.db,
                entity_type=ENTITY_LEAD,
                entity_id=lead_id,
                organization_id=organization_id or existing.get("organization_id"),
                current_owner_operator_id=existing.get("assigned_representative_id"),
                new_owner_operator_id=assigned_representative_id,
                actor_operator_id=actor_operator_id,
                actor_role=actor_role,
                scoped_operator_ids=scoped_operator_ids,
                trigger_source=trigger_source,
                reason=reason,
                operation_id=operation_id,
            )
            if result.get("changed"):
                updated_ids.append(lead_id)
        return {
            "updated": len(updated_ids),
            "entity_ids": updated_ids,
            "operation_id": operation_id,
        }

    async def get_lead_ownership_history(
        self,
        lead_id: str,
        *,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        existing = await self.get_lead_by_id(lead_id, organization_id=organization_id)
        if existing is None:
            return None
        rows = await self.db.fetch(
            """
            SELECT h.id, h.entity_type, h.entity_id,
                   h.previous_owner_operator_id, h.new_owner_operator_id,
                   h.changed_by_operator_id, h.action, h.trigger_source,
                   h.reason, h.operation_id, h.created_at,
                   TRIM(COALESCE(op.first_name, '') || ' ' || COALESCE(op.last_name, ''))
                       AS changed_by_name,
                   TRIM(COALESCE(prev.first_name, '') || ' ' || COALESCE(prev.last_name, ''))
                       AS previous_owner_name,
                   TRIM(COALESCE(next_op.first_name, '') || ' ' || COALESCE(next_op.last_name, ''))
                       AS new_owner_name
            FROM relationship_ownership_history h
            LEFT JOIN operators op ON op.id = h.changed_by_operator_id AND op.deleted_at IS NULL
            LEFT JOIN operators prev ON prev.id = h.previous_owner_operator_id AND prev.deleted_at IS NULL
            LEFT JOIN operators next_op ON next_op.id = h.new_owner_operator_id AND next_op.deleted_at IS NULL
            WHERE h.entity_type = 'lead' AND h.entity_id = $1
            ORDER BY h.created_at DESC, h.id DESC
            """,
            lead_id,
        )
        return [dict(row) for row in rows]

    async def get_lead_by_phone(self, phone: str, organization_id: Optional[str] = None) -> Optional[dict]:
        """
        Look up a lead by owner_phone using digit-only normalization (last 10
        digits) on both sides — the same pattern as
        AgentService.get_agent_by_phone, so '(314) 555-1234', '314-555-1234'
        and '+1 314 555 1234' all match the same record.

        Returns None when the input carries fewer than 10 digits
        (e.g. 'N/A' placeholders from the bookmarklet) or no row matches.

        Tenant scope: when organization_id is supplied the lookup is
        restricted to that organization, so a public/webhook path can never
        merge a same-phone lead out of another tenant's book. Callers with a
        known tenant (the Facebook leadgen ingest) must always pass it.
        """
        key = phone_key(phone)
        if key is None:
            return None
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [key, organization_id] if organization_id else [key]
        row = await self.db.fetchrow(
            f"""
            SELECT * FROM leads
            WHERE owner_phone_key = $1
              AND deleted_at IS NULL{org_clause}
            ORDER BY created_at DESC
            LIMIT 1
            """,
            *params
        )
        return dict(row) if row else None

    async def get_leads(
        self,
        stage: Optional[str] = None,
        list_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
        assigned_operator_id: Optional[str] = None,
        search: Optional[str] = None,
        lead_source: Optional[str] = None,
        market: Optional[str] = None,
        pipeline_only: bool = False,
        buyer_intent: Optional[bool] = None,
        sort_by: Optional[str] = None,
        sort_dir: Optional[str] = None,
        assigned_representative_id: Optional[str] = None,
        acquisition_method: Optional[str] = None,
        opportunity_owner_operator_id: Optional[str] = None,
        needs_reassignment_scope_ids: Optional[list[str]] = None,
        personal_seller_operator_id: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        # All filters are qualified on `leads.` because the paginated SELECT
        # joins call_logs below (shared column names like agent_id/list_id
        # would otherwise be ambiguous).
        where_clauses = ["leads.deleted_at IS NULL"]
        params = []
        param_idx = 1

        if stage:
            where_clauses.append(f"leads.kanban_stage = ${param_idx}")
            params.append(stage)
            param_idx += 1

        # The Leads list view shows only active pipeline stages (Prospect and
        # Agent Listing live in the dialer/agent sections). Scope it in SQL so
        # the paginated count/total only ever covers the visible set.
        if pipeline_only:
            where_clauses.append(f"leads.kanban_stage = ANY(${param_idx})")
            params.append(list(BOARD_KANBAN_STAGES))
            param_idx += 1

        if lead_source:
            where_clauses.append(f"leads.lead_source = ${param_idx}")
            params.append(lead_source)
            param_idx += 1

        if market:
            # Prospect market filter: "City, STATE" (e.g. "Nashville, TN")
            # matched against the persisted city/state (migration 073). The
            # same defensive shape as the agents market filter — a malformed
            # value matches nothing instead of returning every lead.
            city, sep, state = market.rpartition(",")
            city = city.strip()
            state = state.strip().upper()
            if not sep or not city or len(state) != 2 or not state.isalpha():
                where_clauses.append("1 = 0")
            else:
                where_clauses.append(
                    f"(lower(leads.city) = lower(${param_idx}) "
                    f"AND upper(leads.state) = ${param_idx + 1})"
                )
                params.append(city)
                params.append(state)
                param_idx += 2

        # Buyer/seller domain separation (migration 073): buyer imports create
        # buyer rows, so seller surfaces pass buyer_intent=False as a hard
        # backstop against any historical buyer-intent row leaking in.
        if buyer_intent is not None:
            where_clauses.append(f"leads.buyer_intent = ${param_idx}")
            params.append(1 if buyer_intent else 0)
            param_idx += 1

        # Phase 5E.3/5E.6 personal seller activity (Operational Home and the
        # Direct-to-Seller workspace track): seller-intent (never buyer-intent)
        # direct-to-seller leads with no agent association where the caller is
        # the canonical effective acquisition owner. acquisition_owner_sql
        # mirrors the handoff/deal resolver exactly: explicit opportunity
        # ownership wins, durable management reassignment suppresses fallback,
        # and only direct-to-seller opportunities without an agent relationship
        # fall back to the assigned representative. Agent-associated
        # opportunities belong to the Direct-to-Agent track, so they are
        # excluded here. Filtering happens before count and pagination; the
        # global Leads directory is unchanged unless it explicitly opts in.
        if personal_seller_operator_id:
            from deals.ownership import acquisition_owner_sql
            where_clauses.append("COALESCE(leads.buyer_intent, 0) = 0")
            where_clauses.append("leads.agent_id IS NULL")
            where_clauses.append(
                f"{acquisition_owner_sql('leads', 'a')} = ${param_idx}"
            )
            params.append(personal_seller_operator_id)
            param_idx += 1

        if list_id:
            from core.feature_flags import inventory_allocation_enabled, work_queues_enabled
            from db.system_lists import SYSTEM_LIST_IDS_SET
            from inventory.eligibility import available_sql

            phase3_inventory = (
                (inventory_allocation_enabled() or work_queues_enabled())
                and list_id not in SYSTEM_LIST_IDS_SET
            )
            membership_clause = membership_queue_condition("leads", ENTITY_LEAD, f"${param_idx}")
            if phase3_inventory:
                membership_clause = f"({membership_clause} OR leads.original_campaign_list_id = ${param_idx})"
            where_clauses.append(membership_clause)
            params.append(list_id)
            param_idx += 1
            if phase3_inventory:
                where_clauses.append(available_sql("lead", "leads"))

        if acquisition_method:
            if str(acquisition_method).strip().lower() == "directory":
                where_clauses.append("leads.acquisition_method = 'directory_scrape'")
            else:
                where_clauses.append(f"leads.acquisition_method = ${param_idx}")
                params.append(str(acquisition_method).strip().lower())
                param_idx += 1

        # Assigned Representative filter (Phase 1 seller-prospect assignment).
        if assigned_representative_id == "__unassigned__":
            where_clauses.append("leads.assigned_representative_id IS NULL")
        elif assigned_representative_id == "__inactive__":
            where_clauses.append(
                "leads.assigned_representative_id IN ("
                "SELECT o.id FROM operators o "
                "WHERE (o.is_active = 0 OR o.deleted_at IS NOT NULL))"
            )
        elif assigned_representative_id:
            where_clauses.append(
                f"leads.assigned_representative_id = ${param_idx}"
            )
            params.append(assigned_representative_id)
            param_idx += 1

        if opportunity_owner_operator_id == "__unassigned__":
            where_clauses.append("leads.opportunity_owner_operator_id IS NULL")
            where_clauses.append("COALESCE(leads.opportunity_reassignment_required, 0) = 0")
        elif opportunity_owner_operator_id == "__needs_reassignment__":
            where_clauses.append("COALESCE(leads.opportunity_reassignment_required, 0) = 1")
            if needs_reassignment_scope_ids is not None:
                where_clauses.append(
                    f"(leads.assigned_representative_id = ANY(${param_idx}::TEXT[]) "
                    f"OR leads.agent_id IN (SELECT id FROM agents WHERE owner_operator_id = ANY(${param_idx}::TEXT[])))"
                )
                params.append(needs_reassignment_scope_ids)
                param_idx += 1
        elif opportunity_owner_operator_id:
            where_clauses.append(
                f"leads.opportunity_owner_operator_id = ${param_idx}"
            )
            params.append(opportunity_owner_operator_id)
            param_idx += 1

        if agent_id:
            where_clauses.append(f"leads.agent_id = ${param_idx}")
            params.append(agent_id)
            param_idx += 1

        # Free-text search across the identity fields a user is most likely
        # to type: property address, owner name/phone/email.
        if search:
            where_clauses.append(
                f"(leads.address ILIKE ${param_idx} OR leads.owner_name ILIKE ${param_idx} "
                f"OR leads.owner_phone ILIKE ${param_idx} OR leads.owner_email ILIKE ${param_idx})"
            )
            params.append(f"%{search}%")
            param_idx += 1

        # "Assigned operator" = the operator who has the lead's list claimed
        # (the dialer works out of claimed lists). The router enforces that
        # non-admins may only filter operators inside their scoped ID list.
        if assigned_operator_id:
            where_clauses.append(
                f"leads.list_id IN (SELECT id FROM campaign_lists WHERE claimed_by_user_id = ${param_idx} AND deleted_at IS NULL)"
            )
            params.append(assigned_operator_id)
            param_idx += 1

        # P1-5: tenant scope
        if organization_id:
            where_clauses.append(f"leads.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)

        # Ordering precedence:
        #   1. An explicit, whitelisted column sort (the Leads list view's
        #      clickable headers). created_at DESC is the stable tiebreaker.
        #   2. No-Answer rotation (see NO_ANSWER_ROTATION_LIST_IDS): oldest
        #      touch first so the just-reassigned lead sinks to the bottom of
        #      the redial queue.
        #   3. Default newest-first.
        if sort_by in SORTABLE_LEAD_COLUMNS:
            direction = "ASC" if str(sort_dir or "").lower() == "asc" else "DESC"
            order_clause = (
                f"{SORTABLE_LEAD_COLUMNS[sort_by]} {direction} NULLS LAST, leads.created_at DESC"
            )
        elif list_id in NO_ANSWER_ROTATION_LIST_IDS:
            order_clause = "leads.updated_at ASC NULLS LAST, leads.created_at ASC"
        else:
            order_clause = "created_at DESC"

        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM leads WHERE {where_sql}", *params
        )

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"""
            WITH call_stats AS (
                -- Aggregate each lead's call_logs in ONE grouped scan instead
                -- of per-row LATERALs. idx_call_logs_lead_dir_created (PR 1)
                -- backs the grouped access; MAX(FILTER) supplies the "Last
                -- Callback" inbound timestamp the old lc LATERAL selected.
                SELECT lead_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND disposition = 'Answered'
                       ) AS answered_count
                FROM call_logs
                WHERE lead_id IS NOT NULL
                GROUP BY lead_id
            )
            SELECT leads.*, cs.last_inbound_call_at,
                   COALESCE(cs.call_count, 0) AS call_count,
                   COALESCE(cs.answered_count, 0) AS answered_count,
                   TRIM(COALESCE(rep_op.first_name, '') || ' ' || COALESCE(rep_op.last_name, ''))
                       AS assigned_representative_name,
                   TRIM(COALESCE(opp_op.first_name, '') || ' ' || COALESCE(opp_op.last_name, ''))
                       AS opportunity_owner_name,
                   TRIM(COALESCE(acq_op.first_name, '') || ' ' || COALESCE(acq_op.last_name, ''))
                       AS acquired_by_name
            FROM leads
            LEFT JOIN call_stats cs ON cs.lead_id = leads.id
            LEFT JOIN operators rep_op
              ON rep_op.id = leads.assigned_representative_id AND rep_op.deleted_at IS NULL
            LEFT JOIN operators opp_op
              ON opp_op.id = leads.opportunity_owner_operator_id AND opp_op.deleted_at IS NULL
            LEFT JOIN operators acq_op
              ON acq_op.id = leads.acquired_by_operator_id AND acq_op.deleted_at IS NULL
            WHERE {where_sql}
            ORDER BY {order_clause} LIMIT ${param_idx} OFFSET ${param_idx + 1}
            """,
            *params
        )
        result_rows = [dict(row) for row in rows]
        for row in result_rows:
            if not row.get("acquired_by_name"):
                row["acquired_by_name"] = None
        try:
            await attach_memberships(self.db, entity_type=ENTITY_LEAD, rows=result_rows)
        except AttributeError:
            pass
        return result_rows, total or 0

    async def get_board_leads(self, organization_id: Optional[str] = None) -> list[dict]:
        """
        Fetch every lead in the active pipeline stages for the kanban board.

        The board shows all five columns at once, so this loads the whole set in
        ONE query instead of the client walking `/api/leads` page by page. It is
        deliberately un-paginated but slim: only card fields are selected, the
        per-row `call_logs` LATERAL join used by the Callbacks list is omitted,
        and the stage scope is applied in SQL (Prospect/Agent Listing never
        leave the database). Ordered newest-first within each stage.
        """
        org_clause = " AND leads.organization_id = $2" if organization_id else ""
        params: list = [list(BOARD_KANBAN_STAGES)]
        if organization_id:
            params.append(organization_id)
        rows = await self.db.fetch(
            f"""
            SELECT leads.id, leads.address, leads.owner_name, leads.listed_price,
                   leads.lead_source, leads.kanban_stage, leads.created_at,
                   leads.agent_id, a.full_name AS agent_name,
                   leads.verbal_offer_given_at
            FROM leads
            LEFT JOIN agents a
              ON a.id = leads.agent_id AND a.deleted_at IS NULL
            WHERE leads.deleted_at IS NULL
              AND leads.kanban_stage = ANY($1){org_clause}
            ORDER BY leads.created_at DESC
            LIMIT {BOARD_LEADS_MAX}
            """,
            *params,
        )
        return [dict(row) for row in rows]

    async def update_lead_stage(
        self,
        lead_id: str,
        kanban_stage: str,
        operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
        background_tasks=None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Transition a lead's kanban stage with one-way ratchet timestamp rules.

        `background_tasks` (FastAPI BackgroundTasks from the calling route)
        carries the buyer-blast task registered when a lead transitions INTO
        'Under Contract'; None for direct calls (tests) skips registration.
        """
        # Defensive guard: the router validates against VALID_KANBAN_STAGES
        # first, but the service must not trust its caller. A stage absent from
        # STAGE_ORDER indexes to -1 and would slip past every ratchet
        # comparison below (then violate the DB CHECK -> 500), so reject it
        # before any read or write.
        if kanban_stage not in STAGE_ORDER:
            raise ValueError(f"Unsupported kanban stage: {kanban_stage}")

        now = datetime.now(timezone.utc).isoformat()
        current_lead = await self.get_lead_by_id(lead_id, organization_id=organization_id)

        if current_lead is None:
            return None

        current_stage = current_lead["kanban_stage"]
        current_idx = _get_stage_index(current_stage)
        new_idx = _get_stage_index(kanban_stage)

        offer_submitted_at = current_lead.get("offer_submitted_at")
        contract_signed_at = current_lead.get("contract_signed_at")

        if kanban_stage == "Offer Submitted" and not offer_submitted_at:
            offer_submitted_at = now

        if kanban_stage == "Under Contract" and not contract_signed_at:
            contract_signed_at = now

        if new_idx < current_idx:
            if current_stage == "Under Contract":
                contract_signed_at = None

            if kanban_stage in ("Prospect", "Ingested"):
                if new_idx < _get_stage_index("Offer Submitted"):
                    offer_submitted_at = None
                    contract_signed_at = None

        # P1-5: tenant scope on the mutation itself (defense in depth beyond
        # the get_lead_by_id gate above).
        org_clause = " AND organization_id = $6" if organization_id else ""
        params = [kanban_stage, offer_submitted_at, contract_signed_at, now, lead_id]
        if organization_id:
            params.append(organization_id)

        status = None
        advanced_to_under_contract = False
        # The stage write and its funnel-audit row are one unit of work: a
        # crash between them would leave a stage change with no audit trail.
        async with transaction(self.db) as conn:
            status = await conn.execute(f"""
                UPDATE leads
                SET kanban_stage = $1,
                    offer_submitted_at = $2,
                    contract_signed_at = $3,
                    updated_at = $4
                WHERE id = $5 AND deleted_at IS NULL{org_clause}
            """, *params)

            if int(status.split()[-1]) == 0:
                return None

            # Funnel audit trail — only record actual transitions
            if current_stage != kanban_stage:
                await conn.execute("""
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1, $2, $3, $4, $5, $6)
                """, str(uuid.uuid4()), lead_id, current_stage, kanban_stage, operator_id, now)
                advanced_to_under_contract = kanban_stage == "Under Contract"

        # Phase 1 (Q2/Q6.1): qualifying an agent-listed property does NOT
        # automatically establish relationship ownership. Ownership is
        # explicit or established only through the relationship service.

        # Buyer blast approval queue: the moment a lead transitions INTO Under
        # Contract, every buyer whose markets contain this lead's market is
        # snapshotted into a blast awaiting admin approval. Nothing is emailed
        # until the blast is approved on the Buyers page. Fires only on actual
        # transitions (no-op re-sets to the same stage skip). Best-effort and
        # idempotent — a blast failure never fails the stage update. Runs AFTER
        # the transaction commits (enqueue_blast acquires its own connection).
        if advanced_to_under_contract:
            from core.feature_flags import phase5d_enabled
            if phase5d_enabled():
                # Phase 5D replaces automatic actionable blast queueing with
                # explicit Dispositions marketing readiness/approval. Existing
                # queued blasts are preserved for authorized review.
                logger.info(
                    "Skipping automatic buyer blast enqueue for lead %s (Phase 5D released workflow)",
                    lead_id,
                )
            else:
                try:
                    from buyers.service import BuyerService
                    await BuyerService(self.db).enqueue_blast(
                        lead_id,
                        organization_id=organization_id,
                    )
                except Exception:
                    logger.exception(
                        "Buyer blast enqueue failed for lead %s (stage -> Under Contract)",
                        lead_id,
                    )

        return await self.get_lead_by_id(lead_id, organization_id=organization_id)

    async def update_lead_arv(self, lead_id: str, arv_override: Optional[int], organization_id: Optional[str] = None) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $4" if organization_id else ""
        params = [arv_override, now, lead_id, organization_id] if organization_id else [arv_override, now, lead_id]
        status = await self.db.execute(f"""
            UPDATE leads
            SET arv_override = $1, updated_at = $2
            WHERE id = $3 AND deleted_at IS NULL{org_clause}
        """, *params)

        if int(status.split()[-1]) == 0:
            return None

        return await self.get_lead_by_id(lead_id, organization_id=organization_id)

    @staticmethod
    def filter_patch_fields(explicit_fields: dict) -> dict:
        """
        Whitelist an explicit PATCH payload to the fields the endpoint may
        update (audit PR 4 §7). Keeps unknown keys out of the UPDATE builder.
        """
        return {
            key: value
            for key, value in explicit_fields.items()
            if key in LEAD_PATCHABLE_FIELDS
        }

    async def update_lead_fields(
        self,
        lead_id: str,
        fields: dict,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()

        from core.feature_flags import work_queues_enabled
        queue_action: Optional[str] = None
        if work_queues_enabled() and isinstance(fields, dict) and "list_id" in fields:
            target_list = fields.get("list_id")
            mapping = {
                "prospect-no-answer-list": "no_answer",
                "prospect-facebook-no-answer-list": "no_answer",
                "prospect-call-again-list": "call_again",
                "prospect-nurture-list": "parked",
            }
            if target_list in mapping:
                fields = dict(fields)
                fields.pop("list_id", None)
                queue_action = mapping[target_list]

        set_clauses = []
        params = []
        param_idx = 1

        for key, value in fields.items():
            set_clauses.append(f"{key} = ${param_idx}")
            params.append(value)
            param_idx += 1

        # Notes attribution: current editor as a stable operator id.
        if "notes" in fields and actor_operator_id:
            set_clauses.append(f"notes_updated_by_operator_id = ${param_idx}")
            params.append(actor_operator_id)
            param_idx += 1
            set_clauses.append(f"notes_updated_at = ${param_idx}")
            params.append(now)
            param_idx += 1

        if not set_clauses and not queue_action:
            return await self.get_lead_by_id(lead_id, organization_id=organization_id)

        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(lead_id)
        id_idx = param_idx
        param_idx += 1

        # P1-5: tenant scope
        org_clause = ""
        if organization_id:
            org_clause = f" AND organization_id = ${param_idx}"
            params.append(organization_id)

        status = await self.db.execute(f"""
            UPDATE leads
            SET {', '.join(set_clauses)}
            WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
        """, *params)

        if int(status.split()[-1]) == 0:
            return None

        if "list_id" in fields:
            # Compatibility: a generic campaign move preserves durable
            # memberships and only adds one when the target is a durable
            # campaign list (never changes relationship-like state).
            old_lead = await self.get_lead_by_id(lead_id, organization_id=organization_id)
            old_list_id = old_lead.get("list_id") if old_lead else None
            await add_membership_for_list_if_durable(
                self.db,
                entity_type=ENTITY_LEAD,
                entity_id=lead_id,
                list_id=fields.get("list_id"),
                organization_id=organization_id,
                actor_operator_id=actor_operator_id,
                origin="list_move",
            )
            if old_list_id and old_list_id != fields.get("list_id"):
                await prune_empty_auto_list_central(self.db, old_list_id)

        if queue_action:
            lead_row = await self.get_lead_by_id(lead_id, organization_id=organization_id)
            lead_org = (lead_row or {}).get("organization_id") or organization_id
            if queue_action == "no_answer":
                from work.state import record_call_outcome
                await record_call_outcome(
                    self.db, entity_type="lead", entity_id=lead_id,
                    organization_id=lead_org, outcome="no_answer",
                    source_key=f"manual-no-answer:{uuid.uuid4()}", completed_at=now,
                )
            elif queue_action == "call_again":
                from work.state import set_call_again
                await set_call_again(
                    self.db, entity_type="lead", entity_id=lead_id,
                    organization_id=lead_org, now=now,
                )
            elif queue_action == "parked":
                from work.state import set_parked
                await set_parked(
                    self.db, entity_type="lead", entity_id=lead_id,
                    organization_id=lead_org, note="Moved from legacy Nurture list", now=now,
                )

        return await self.get_lead_by_id(lead_id, organization_id=organization_id)

    async def update_lead_loi(self, lead_id: str, offer_type: str, loi_pdf_path: str, operator_id: Optional[str] = None, organization_id: Optional[str] = None) -> Optional[dict]:
        """
        Persist the generated LOI and advance the lead straight to
        'Offer Submitted' — an offer cannot be generated without being
        submitted, so the intermediate 'Offer Generated' stage was removed
        (migration 010). Stamps offer_submitted_at on first submission only
        (COALESCE ratchet) and writes the funnel audit trail.
        """
        now = datetime.now(timezone.utc).isoformat()

        current_lead = await self.get_lead_by_id(lead_id, organization_id=organization_id)
        if current_lead is None:
            return None
        current_stage = current_lead["kanban_stage"]

        org_clause = " AND organization_id = $5" if organization_id else ""
        params = [offer_type, loi_pdf_path, now, lead_id, organization_id] if organization_id else [offer_type, loi_pdf_path, now, lead_id]
        # Persist the LOI + stage advance and its funnel-audit row together.
        async with transaction(self.db) as conn:
            status = await conn.execute(f"""
                UPDATE leads
                SET offer_type = $1,
                    loi_pdf_path = $2,
                    kanban_stage = 'Offer Submitted',
                    offer_submitted_at = COALESCE(offer_submitted_at, $3),
                    updated_at = $3
                WHERE id = $4 AND deleted_at IS NULL{org_clause}
            """, *params)

            if int(status.split()[-1]) == 0:
                return None

            # Funnel audit trail — only record actual transitions
            if current_stage != "Offer Submitted":
                await conn.execute("""
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1, $2, $3, 'Offer Submitted', $4, $5)
                """, str(uuid.uuid4()), lead_id, current_stage, operator_id, now)

        return await self.get_lead_by_id(lead_id, organization_id=organization_id)

    async def soft_delete_lead(self, lead_id: str, organization_id: Optional[str] = None) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $4" if organization_id else ""
        params = [now, now, lead_id, organization_id] if organization_id else [now, now, lead_id]
        status = await self.db.execute(
            f"UPDATE leads SET deleted_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL{org_clause}",
            *params
        )
        return int(status.split()[-1]) > 0

    async def restore_lead(self, lead_id: str, organization_id: Optional[str] = None) -> Optional[dict]:
        now = datetime.now(timezone.utc).isoformat()
        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [now, lead_id, organization_id] if organization_id else [now, lead_id]
        status = await self.db.execute(
            f"UPDATE leads SET deleted_at = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NOT NULL{org_clause}",
            *params
        )
        if int(status.split()[-1]) == 0:
            return None
        return await self.get_lead_by_id(lead_id, organization_id=organization_id)

    async def purge_recordings(self, recording_sids: list[str]) -> None:
        """
        Best-effort Twilio recording purge, off the request path.

        Runs the blocking Twilio delete in a worker thread (the SDK is
        synchronous) so neither the event loop nor the HTTP response waits on
        N network round-trips. Called from a BackgroundTask by the bulk/empty
        trash routes; tests and direct calls await it inline.
        """
        for sid in recording_sids:
            try:
                await asyncio.to_thread(self.twilio_svc.delete_recording, sid)
            except Exception:
                logger.exception(
                    "recording purge failed", extra={"recording_sid": sid}
                )

    async def permanent_delete_lead(
        self,
        lead_id: str,
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> bool:
        """
        Permanently delete one soft-deleted lead.

        Thin wrapper over the batch path so a single delete uses the same
        batched cascade and off-request-path recording purge.
        """
        count = await self.bulk_permanent_delete(
            [lead_id], organization_id=organization_id, background_tasks=background_tasks
        )
        return count > 0

    async def bulk_permanent_delete(
        self,
        lead_ids: list[str],
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> int:
        """
        Permanently delete a batch of soft-deleted leads in set-based SQL.

        All cascade deletes are `= ANY($1::text[])` (one round-trip per table,
        not per lead), ids are resolved to the in-scope set first so children
        are never deleted for a lead the caller cannot see, and the Twilio
        recording purge runs OFF the request path (BackgroundTask) so the
        response never waits on N network round-trips.
        """
        if not lead_ids:
            return 0

        async with self.db.acquire() as conn:
            async with conn.transaction():
                # Only soft-deleted rows, scoped to the caller's org when set.
                # Deleting children for an out-of-scope id would be a
                # cross-tenant cascade, so resolve the allow-list first.
                org_clause = " AND organization_id = $2" if organization_id else ""
                params = [lead_ids, organization_id] if organization_id else [lead_ids]
                allowed_rows = await conn.fetch(
                    f"SELECT id FROM leads WHERE id = ANY($1::text[]) "
                    f"AND deleted_at IS NOT NULL{org_clause}",
                    *params,
                )
                allowed_ids = [r["id"] for r in allowed_rows]
                if not allowed_ids:
                    return 0

                sid_rows = await conn.fetch(
                    "SELECT recording_sid FROM call_logs "
                    "WHERE lead_id = ANY($1::text[]) AND recording_sid IS NOT NULL",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM call_logs WHERE lead_id = ANY($1::text[])", allowed_ids
                )
                await conn.execute(
                    "DELETE FROM events WHERE lead_id = ANY($1::text[])", allowed_ids
                )
                status = await conn.execute(
                    "DELETE FROM leads WHERE id = ANY($1::text[]) AND deleted_at IS NOT NULL",
                    allowed_ids,
                )

        count = int(status.split()[-1])
        sids = [r["recording_sid"] for r in sid_rows]
        if sids:
            if background_tasks is not None:
                # Response returns immediately; the purge drains in the
                # background (fastapi BackgroundTasks).
                background_tasks.add_task(self.purge_recordings, sids)
            else:
                await self.purge_recordings(sids)  # tests / direct calls
        return count

    async def bulk_restore(self, lead_ids: list[str], organization_id: Optional[str] = None) -> int:
        """Restores a batch of soft-deleted leads."""
        org_clause = " AND organization_id = $2" if organization_id else ""
        params = [lead_ids, organization_id] if organization_id else [lead_ids]
        status = await self.db.execute(
            f"UPDATE leads SET deleted_at = NULL WHERE id = ANY($1){org_clause}",
            *params
        )
        return int(status.split()[-1])

    async def empty_trash(
        self,
        is_prospect: bool = False,
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> int:
        """
        Purge every soft-deleted record for the given stage partition.

        Enumerates ids only (never full rows) and hands them to the batched
        bulk_permanent_delete, which cascades in set-based SQL and schedules
        the Twilio recording purge off the request path.
        """
        stage_condition = (
            "kanban_stage = 'Prospect'"
            if is_prospect
            else "(kanban_stage != 'Prospect' OR kanban_stage IS NULL)"
        )

        org_clause = " AND organization_id = $1" if organization_id else ""
        params = [organization_id] if organization_id else []
        rows = await self.db.fetch(
            f"SELECT id FROM leads WHERE deleted_at IS NOT NULL AND {stage_condition}{org_clause}",
            *params
        )

        lead_ids = [row["id"] for row in rows]
        if not lead_ids:
            return 0
        return await self.bulk_permanent_delete(
            lead_ids, organization_id=organization_id, background_tasks=background_tasks
        )

    async def get_trashed_leads(self, is_prospect: bool = False, page: int = 1, per_page: int = 50, organization_id: Optional[str] = None) -> tuple[list[dict], int]:
        """Paginated fetch for trashed leads/prospects to support Phase 2."""
        offset = (page - 1) * per_page
        stage_cond = "kanban_stage = 'Prospect'" if is_prospect else "(kanban_stage != 'Prospect' OR kanban_stage IS NULL)"

        # P1-5: tenant scope (org param rides after the pagination params).
        if organization_id:
            total = await self.db.fetchval(
                f"SELECT COUNT(*) FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond} AND organization_id = $1",
                organization_id
            )
            rows = await self.db.fetch(
                f"SELECT * FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond} AND organization_id = $3 ORDER BY deleted_at DESC LIMIT $1 OFFSET $2",
                per_page, offset, organization_id
            )
        else:
            total = await self.db.fetchval(f"SELECT COUNT(*) FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond}")
            rows = await self.db.fetch(
                f"SELECT * FROM leads WHERE deleted_at IS NOT NULL AND {stage_cond} ORDER BY deleted_at DESC LIMIT $1 OFFSET $2",
                per_page, offset
            )
        return [dict(row) for row in rows], total or 0

    async def get_import_status(
        self,
        request_id: str,
        organization_id: Optional[str] = None,
    ) -> dict:
        """
        Resolve a client import request_id against campaign_lists.

        Returns {"status": "completed", list_id, list_name, imported_count,
        is_buyer_list} when the import committed, or {"status": "pending"}
        when no list exists for that request id yet. Org-scoped so one org can
        never probe another org's import.
        """
        clean_id = str(request_id or "").strip()
        if not clean_id:
            return {"status": "pending"}
        org_clause = ""
        params: list = [clean_id]
        if organization_id:
            org_clause = (
                " AND (organization_id = $2 OR (organization_id IS NULL AND "
                f"$2 <> '{DEMO_ORG_ID}'))"
            )
            params.append(organization_id)
        row = await self.db.fetchrow(
            "SELECT id, name, list_type, is_buyer_list FROM campaign_lists "
            f"WHERE import_request_id = $1 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if row is None:
            return {"status": "pending"}
        is_buyer = row.get("list_type") == "BUYER" or bool(row.get("is_buyer_list"))
        if is_buyer:
            count = await self.db.fetchval(
                "SELECT COUNT(*) FROM buyers WHERE list_id = $1 AND deleted_at IS NULL",
                row["id"],
            )
        else:
            count = await self.db.fetchval(
                "SELECT COUNT(*) FROM leads WHERE list_id = $1 AND deleted_at IS NULL",
                row["id"],
            )
        return {
            "status": "completed",
            "request_id": clean_id,
            "list_id": row["id"],
            "list_name": row["name"],
            "imported_count": int(count or 0),
            "is_buyer_list": is_buyer,
        }

    async def _replay_import_result(
        self,
        request_id: str,
        organization_id: Optional[str],
    ) -> Optional[dict]:
        """Return a completed import result for an already-seen request id."""
        status = await self.get_import_status(request_id, organization_id=organization_id)
        if status.get("status") != "completed":
            return None
        lead_ids: list[str] = []
        if not status["is_buyer_list"]:
            rows = await self.db.fetch(
                "SELECT id FROM leads WHERE list_id = $1 AND deleted_at IS NULL",
                status["list_id"],
            )
            lead_ids = [r["id"] for r in rows]
        return {
            "list_id": status["list_id"],
            "list_name": status["list_name"],
            "imported_count": status["imported_count"],
            "lead_ids": lead_ids,
            "request_id": request_id,
            "skipped_count": 0,
            "created_count": status["imported_count"],
            "enriched_count": 0,
            "duplicate_count": 0,
            "invalid_count": 0,
        }

    async def bulk_import(
        self,
        list_name: str,
        leads: list[BulkLeadItem],
        organization_id: Optional[str] = None,
        is_buyer_list: bool = False,
        request_id: Optional[str] = None,
        investment_markets: Optional[list] = None,
        market_city: Optional[str] = None,
        market_state: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        target_campaign_list_id: Optional[str] = None,
    ) -> dict:
        """
        Create a campaign list and import validated lead/buyer rows.

        `request_id` is an optional idempotency key (migration 075): replaying
        the request returns the list created by the first successful attempt
        instead of duplicating it. Errors are NOT swallowed here — the router
        maps them to a logged RFC 7807 500 so a real failure is diagnosable
        (the old `except Exception: return None` produced an opaque 422).
        """
        request_id = (str(request_id).strip() or None) if request_id else None
        if request_id:
            replay = await self._replay_import_result(request_id, organization_id)
            if replay is not None:
                return replay

        # Map validated request items onto lead column dicts.
        # Note: listed_price is already converted to cents (or None) by Pydantic.
        leads_data = [
            {
                "source_url": item.source_url,
                "address": item.address,
                "listed_price": item.listed_price,
                "owner_name": item.owner_name,
                "owner_phone": item.owner_phone,
                "owner_email": item.owner_email,
                "lead_source": item.lead_source,
                "agent_id": item.agent_id,
                "beds": item.beds,
                "baths": item.baths,
                "sqft": item.sqft,
                "year_built": item.year_built,
                "dom": item.dom,
                "raw_description": item.raw_description,
            }
            for item in leads
        ]

        if is_buyer_list:
            # Buyer lists are first-class buyer dialer queues now
            # (migration 073): rows land in `buyers`, not `leads`. Structured
            # vendor observations (migration 078) ride along as intelligence.
            from buyers.service import BuyerService

            buyer_rows = []
            for item in leads:
                intelligence = None
                if item.intelligence is not None:
                    intelligence = item.intelligence.model_dump()
                    avg_cents = intelligence.pop("avg_sale_price", None)
                    intelligence["avg_sale_price_cents"] = (
                        int(round(avg_cents)) if avg_cents is not None else None
                    )
                buyer_rows.append({
                    "full_name": item.owner_name,
                    "phone": item.owner_phone,
                    "email": item.owner_email,
                    "address": item.address,
                    "mailing_address": item.mailing_address,
                    "mailing_city": item.mailing_city,
                    "mailing_state": item.mailing_state,
                    "mailing_zip": item.mailing_zip,
                    "property_address": item.property_address,
                    "property_city": item.property_city,
                    "property_state": item.property_state,
                    "property_zip": item.property_zip,
                    "lead_source": item.lead_source,
                    "source_url": item.source_url,
                    "intelligence": intelligence,
                })
            stats: dict = {}
            list_id, imported_count = await BuyerService(
                self.db
            ).import_buyers_into_list(
                list_name,
                buyer_rows,
                organization_id=organization_id,
                import_request_id=request_id,
                stats=stats,
                investment_markets=investment_markets,
                market_city=market_city,
                market_state=market_state,
                actor_operator_id=actor_operator_id,
                acquisition_method=ACQUISITION_CSV_IMPORT,
                acquisition_batch_key=(
                    f"import-batch:{request_id}" if request_id else None
                ),
                target_campaign_list_id=target_campaign_list_id,
            )
            invalid_count = int(stats.get("invalid_count", 0))
            duplicate_count = int(stats.get("duplicate_count", 0))
            return {
                "list_id": list_id,
                "list_name": list_name,
                "imported_count": imported_count,
                "lead_ids": [],
                "request_id": request_id,
                "skipped_count": int(
                    stats.get("skipped_count", invalid_count + duplicate_count)
                ),
                "created_count": int(stats.get("created_count", imported_count)),
                "enriched_count": int(stats.get("enriched_count", 0)),
                "duplicate_count": duplicate_count,
                "invalid_count": invalid_count,
            }

        # Acquire a dedicated connection from the pool for the transaction;
        # the list + guarded lead inserts live in insert_leads_into_list so
        # the sourcing commit path reuses the exact bulk-import semantics.
        async with self.db.acquire() as conn:
            async with conn.transaction():
                lead_stats: dict = {}
                list_id, lead_ids = await insert_leads_into_list(
                    conn,
                    list_name=list_name,
                    organization_id=organization_id,
                    is_buyer_list=is_buyer_list,
                    list_type=None,
                    leads_data=leads_data,
                    import_request_id=request_id,
                    acquisition_method=ACQUISITION_CSV_IMPORT,
                    acquisition_source=None,
                    acquired_by_operator_id=actor_operator_id,
                    acquisition_evidence_prefix=(
                        f"import-batch:{request_id}" if request_id else None
                    ),
                    target_campaign_list_id=target_campaign_list_id,
                    stats=lead_stats,
                )

        return {
            "list_id": list_id,
            "list_name": list_name,
            "imported_count": len(lead_ids),
            "lead_ids": lead_ids,
            "request_id": request_id,
            "skipped_count": int(lead_stats.get("matched_existing_count", 0)) + int(lead_stats.get("duplicate_count", 0)),
            "created_count": len(lead_ids),
            "enriched_count": int(lead_stats.get("matched_existing_count", 0)),
            "duplicate_count": int(lead_stats.get("duplicate_count", 0)),
            "invalid_count": int(lead_stats.get("invalid_count", 0)),
        }

    # ==========================================================================
    # Webhook ingestion
    # ==========================================================================

    async def get_or_create_agent_campaign_list(
        self, list_name: str, organization_id: Optional[str] = None
    ) -> str:
        """
        Find an AGENT campaign list by name, creating it when missing.

        A transaction-scoped advisory lock serializes concurrent creators: the
        plain SELECT-then-INSERT let concurrent Meta ingest for a new market
        create duplicate lists. A unique index is deliberately NOT used here —
        it would require merging operator-created lists and repointing FKs (a
        risky data migration); the lock needs no schema change.

        A previously auto-pruned list (every member dialed out/trashed, then
        silently soft-deleted) is REVIVED by name rather than duplicated, so a
        new scrape in that market lands back in the same list. Ingest-created
        lists carry auto_prune=1; hand-made lists never do and are never
        auto-removed. A live market list found by name is adopted into the
        auto-prune lifecycle (its flag is upgraded), so a market list that
        predates migration 058 cannot stay permanently exempt from pruning.
        """
        org_id = str(organization_id or "").strip()
        if not org_id:
            raise ValueError("organization_id is required for agent campaign lists")
        async with transaction(self.db) as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                f"agent-list:{org_id}:{list_name}",
            )
            row = await conn.fetchrow(
                "SELECT id, auto_prune FROM campaign_lists WHERE name = $1 AND list_type = 'AGENT' "
                "AND is_directory = 0 AND deleted_at IS NULL "
                "AND COALESCE(organization_id, $2) = $2",
                list_name, org_id,
            )
            if row:
                # Adopt a pre-existing market list into the prune lifecycle.
                # Without this, a list created before migration 058 (or by
                # hand) could never be removed when it later falls empty.
                if row.get("auto_prune") != 1:
                    await conn.execute(
                        "UPDATE campaign_lists SET auto_prune = 1 WHERE id = $1 AND auto_prune = 0",
                        row["id"],
                    )
                return row["id"]

            # Revive a soft-deleted market list (most recent first) instead of
            # creating a duplicate name. Restricted to auto-prunable rows so an
            # explicitly deleted hand-made list is never resurrected.
            pruned = await conn.fetchrow(
                """
                SELECT id FROM campaign_lists
                WHERE name = $1 AND list_type = 'AGENT' AND deleted_at IS NOT NULL
                  AND is_directory = 0
                  AND auto_prune = 1
                  AND COALESCE(organization_id, $2) = $2
                ORDER BY created_at DESC LIMIT 1
                """,
                list_name, org_id,
            )
            if pruned:
                await conn.execute(
                    """
                    UPDATE campaign_lists
                    SET deleted_at = NULL, archived_at = NULL, campaign_role = 'import_inventory'
                    WHERE id = $1
                    """,
                    pruned["id"],
                )
                return pruned["id"]

            list_id = str(uuid.uuid4())
            now = datetime.now(timezone.utc).isoformat()
            # Ingest-created lists belong to the scraping operator's
            # organization (API-key identity). auto_prune=1 marks the list as
            # silently removable once it falls empty.
            await conn.execute(
                """
                INSERT INTO campaign_lists
                    (id, name, list_type, created_at, organization_id, auto_prune, campaign_role)
                VALUES ($1, $2, 'AGENT', $3, $4, 1, 'import_inventory')
                """,
                list_id, list_name, now, org_id
            )
            return list_id

    async def get_or_create_agent_directory_list(
        self, list_name: str, organization_id: Optional[str] = None
    ) -> str:
        """
        Find or create the Homes.com Directory list for a market.

        Directory lists are AGENT lists operationally (claimable, dialable,
        auto-pruned) but carry is_directory=1 so the sidebar can render them in
        their own section. A market can therefore have both an active-agent
        list and a directory list with the same "City, ST" name.
        """
        org_id = str(organization_id or "").strip()
        if not org_id:
            raise ValueError("organization_id is required for agent directory lists")
        async with transaction(self.db) as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                f"agent-directory-list:{org_id}:{list_name}",
            )
            row = await conn.fetchrow(
                """
                SELECT id, auto_prune FROM campaign_lists
                WHERE name = $1 AND list_type = 'AGENT'
                  AND is_directory = 1 AND deleted_at IS NULL
                  AND COALESCE(organization_id, $2) = $2
                """,
                list_name, org_id,
            )
            if row:
                if row.get("auto_prune") != 1:
                    await conn.execute(
                        "UPDATE campaign_lists SET auto_prune = 1 "
                        "WHERE id = $1 AND auto_prune = 0",
                        row["id"],
                    )
                return row["id"]

            pruned = await conn.fetchrow(
                """
                SELECT id FROM campaign_lists
                WHERE name = $1 AND list_type = 'AGENT' AND is_directory = 1
                  AND deleted_at IS NOT NULL AND auto_prune = 1
                  AND COALESCE(organization_id, $2) = $2
                ORDER BY created_at DESC LIMIT 1
                """,
                list_name, org_id,
            )
            if pruned:
                await conn.execute(
                    """
                    UPDATE campaign_lists
                    SET deleted_at = NULL, archived_at = NULL, campaign_role = 'import_inventory'
                    WHERE id = $1
                    """,
                    pruned["id"],
                )
                return pruned["id"]

            list_id = str(uuid.uuid4())
            now = datetime.now(timezone.utc).isoformat()
            await conn.execute(
                """
                INSERT INTO campaign_lists
                    (id, name, list_type, created_at, organization_id, auto_prune, is_directory,
                     campaign_role, source_channel)
                VALUES ($1, $2, 'AGENT', $3, $4, 1, 1, 'import_inventory', 'Homes.com')
                """,
                list_id,
                list_name,
                now,
                org_id,
            )
            return list_id

    async def ingest_directory_agents(
        self,
        data: DirectoryAgentsIngestRequest,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        """
        Import one page of directory agents (Homes.com agent directory).

        Directory agents have no listing and are not confirmed active, so they
        are placed in a dedicated is_directory AGENT list. Existing agents are
        reported, not moved or duplicated. No synthetic listing/lead is
        created: the agent details accurately show no listings, and the
        Directory list remains a pure power-dial queue.

        The bookmarklet posts one batch per directory page (48 agents); this is
        deliberately separate from the one-listing ingest endpoint so it does
        not create a listing lead per card or hit the 30/min listing limit.
        """
        agent_service = AgentService(self.db)
        org_id = str(organization_id or "").strip()
        if not org_id:
            raise ValueError("organization_id is required for directory agent ingestion")
        source = (data.source or "Homes.com").strip()
        market_city = " ".join((data.market_city or "").split())
        market_state = (data.market_state or "").strip().upper()
        list_name = f"{market_city}, {market_state}"

        pending: list[tuple[object, str]] = []
        results: list[dict] = []
        existing_count = 0
        skipped_count = 0
        list_id: Optional[str] = None

        for item in data.agents:
            name = (item.name or "").strip()
            phone = phone_key(item.phone or "")
            if not name:
                skipped_count += 1
                results.append({"name": name or "Unknown", "status": "skipped", "reason": "missing name"})
                continue
            if not phone:
                skipped_count += 1
                results.append({"name": name, "status": "skipped", "reason": "no dialable phone"})
                continue

            # Existing agents stay where they are: a directory import must not
            # move a confirmed active agent into the unconfirmed queue.
            real_email = _real_email_or_none(item.email)
            existing = await agent_service.get_agent_by_email(
                real_email, include_deleted=True, organization_id=org_id
            ) if real_email else None
            if not existing and item.license:
                existing = await agent_service.get_agent_by_license(
                    item.license, organization_id=org_id
                )
            if not existing:
                existing = await agent_service.get_agent_by_phone(
                    item.phone or "", organization_id=org_id
                )
            if not existing:
                existing = await agent_service.get_scraped_agent_by_name_and_brokerage(
                    name, item.brokerage, organization_id=org_id
                )

            if existing:
                if existing.get("deleted_at"):
                    skipped_count += 1
                    results.append({
                        "name": name,
                        "status": "skipped",
                        "reason": "agent is in trash",
                    })
                    continue
                # Directory rediscovery evidence: never overwrite a known
                # original acquisition, ownership or list pointer; append an
                # idempotent supplementary event and a membership association
                # for this directory campaign.
                evidence = item.profile_url or f"{source}:{phone}:{name.lower()}"
                try:
                    if list_id is None:
                        list_id = await self.get_or_create_agent_directory_list(list_name, org_id)
                    await record_supplementary_acquisition(
                        self.db,
                        entity_type="agent",
                        entity_id=existing["id"],
                        organization_id=existing.get("organization_id") or org_id,
                        method=ACQUISITION_DIRECTORY_SCRAPE,
                        source=source,
                        acquired_by_operator_id=actor_operator_id,
                        evidence_key=f"directory:{evidence}",
                        metadata={"rediscovery": True, "directory_list_id": list_id},
                    )
                    await add_membership_for_list_if_durable(
                        self.db,
                        entity_type="agent",
                        entity_id=existing["id"],
                        list_id=list_id,
                        organization_id=existing.get("organization_id") or org_id,
                        added_by_operator_id=actor_operator_id,
                        origin="directory_rediscovery",
                    )
                except Exception:
                    pass
                existing_count += 1
                results.append({
                    "name": existing.get("full_name") or name,
                    "status": "existing",
                    "agent_id": existing["id"],
                })
                continue

            pending.append((item, name, real_email))

        if not pending:
            return {
                "list_id": None,
                "list_name": list_name,
                "created": 0,
                "existing": existing_count,
                "skipped": skipped_count,
                "results": results,
            }

        list_id = await self.get_or_create_agent_directory_list(list_name, org_id)

        for item, name, real_email in pending:
            try:
                agent_id = await agent_service.create_agent(
                    {
                        "full_name": name,
                        "email": real_email,
                        "email_status": (
                            AGENT_EMAIL_STATUS_UNVERIFIED
                            if real_email
                            else AGENT_EMAIL_STATUS_UNKNOWN
                        ),
                        "phone": item.phone,
                        "phone_secondary": item.phone_secondary,
                        "phone_type": "directory",
                        "brokerage": item.brokerage,
                        "license_number": item.license,
                        "connection_status": "Cold",
                        "list_id": list_id,
                        "source": source,
                        "is_scraped": 1,
                    },
                    organization_id=org_id,
                    acquisition_method=ACQUISITION_DIRECTORY_SCRAPE,
                    acquisition_source=source,
                    acquired_by_operator_id=actor_operator_id,
                    acquisition_evidence_key=(
                        f"directory:{item.profile_url}"
                        if item.profile_url
                        else f"directory:{source}:{phone_key(item.phone or '')}:{name.lower()}"
                    ),
                    acquisition_metadata={
                        "directory_list_id": list_id,
                        "profile_url": item.profile_url,
                        "source_url": data.source_url,
                    },
                )
            except ValueError:
                skipped_count += 1
                results.append({
                    "name": name,
                    "status": "skipped",
                    "reason": "email already belongs to another agent",
                })
                continue

            results.append({
                "name": name,
                "status": "created",
                "agent_id": agent_id,
            })

        return {
            "list_id": list_id,
            "list_name": list_name,
            "created": sum(1 for r in results if r.get("status") == "created"),
            "existing": existing_count,
            "skipped": skipped_count,
            "results": results,
        }

    async def resolve_scraped_agent(
        self,
        agent_name: str,
        agent_email: Optional[str],
        agent_phone: Optional[str],
        agent_broker_phone: Optional[str] = None,
        agent_broker: Optional[str] = None,
        agent_license: Optional[str] = None,
        address: Optional[str] = None,
        source: str = "Zillow",
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> dict:
        """
        Resolve a scraped listing agent to one canonical agents row and return
        the outcome the bookmarklet needs (created/existing, phone enriched).

        Match order (first match wins):
          1. exact email (real addresses only; legacy @scraped.com placeholders
             from older bookmarklets are ignored and treated as absent)
          2. license number (strongest non-email identity)
          3. direct phone (digit-normalized; broker-phone primary rows excluded)
          4. normalized name + brokerage (scraped agents only)
          5. normalized name only (scraped agents, last resort)

        Broker/office phones are deliberately NEVER an identity key: every
        agent at one brokerage can share that number. They are stored as the
        secondary phone (or the primary only when no direct number exists).

        New scraped agents without a real email are stored with email=NULL and
        email_status='unknown' — no synthetic placeholder is fabricated.
        """
        org_id = str(organization_id or "").strip()
        if not org_id:
            raise ValueError("organization_id is required for scraped agent resolution")
        agent_service = AgentService(self.db)
        direct_key = phone_key(agent_phone)
        broker_key = phone_key(agent_broker_phone)
        incoming_email = _real_email_or_none(agent_email)

        existing_agent = None
        matched_by = None
        if incoming_email:
            existing_agent = await agent_service.get_agent_by_email(
                incoming_email, include_deleted=True, organization_id=org_id
            )
            matched_by = "email" if existing_agent else None

        if existing_agent is None and agent_license:
            existing_agent = await agent_service.get_agent_by_license(
                agent_license, organization_id=org_id
            )
            if existing_agent:
                matched_by = "license"

        if existing_agent is None and direct_key:
            existing_agent = await agent_service.get_agent_by_phone(
                agent_phone or "", organization_id=org_id
            )
            if existing_agent:
                matched_by = "phone"

        if existing_agent is None:
            existing_agent = await agent_service.get_scraped_agent_by_name_and_brokerage(
                agent_name, agent_broker, organization_id=org_id
            )
            if existing_agent:
                matched_by = "name_brokerage"

        if existing_agent is None:
            existing_agent = await agent_service.get_scraped_agent_by_name(
                agent_name, organization_id=org_id
            )
            if existing_agent:
                matched_by = "name"

        # Trashed agents have no placeholder email to match anymore; fall back
        # to the same strong identifiers (license, direct phone, name+brokerage)
        # including soft-deleted rows so re-scraping restores them in place
        # instead of creating a duplicate.
        if existing_agent is None and agent_license:
            existing_agent = await agent_service.get_agent_by_license(
                agent_license, include_deleted=True, organization_id=org_id
            )
            if existing_agent:
                matched_by = "license_restore"
        if existing_agent is None and direct_key:
            existing_agent = await agent_service.get_agent_by_phone(
                agent_phone or "", include_deleted=True, organization_id=org_id
            )
            if existing_agent:
                matched_by = "phone_restore"
        if existing_agent is None:
            existing_agent = await agent_service.get_scraped_agent_by_name_and_brokerage(
                agent_name, agent_broker, include_deleted=True, organization_id=org_id
            )
            if existing_agent:
                matched_by = "name_brokerage_restore"

        list_name = "Agent List - Unknown Market"
        if address and address != "Address not available":
            parts = [p.strip() for p in address.split(",")]
            if len(parts) >= 3:
                city = parts[-2].strip().title()
                state_zip = parts[-1].strip()
                state = state_zip.split(" ")[0].upper()
                list_name = f"{city}, {state}"

        listing_evidence = (
            f"listing:{source or 'listing'}:"
            f"{_normalize_address(address) if address else agent_name}"
        )

        if existing_agent:
            restored = False
            if existing_agent.get("deleted_at"):
                restored_row = await agent_service.restore_agent(existing_agent["id"])
                existing_agent = restored_row or existing_agent
                restored = True

            updates: dict = {}
            phone_filled = False
            email_filled = False

            existing_phone = existing_agent.get("phone") or ""
            existing_key = phone_key(existing_phone)
            existing_secondary = existing_agent.get("phone_secondary") or ""
            existing_secondary_key = phone_key(existing_secondary)
            existing_type = (existing_agent.get("phone_type") or "").lower()

            # Direct phone wins. If the primary is currently a broker/office
            # number, replace it and preserve the old number as secondary.
            if direct_key:
                if not existing_key or existing_type == "broker":
                    if existing_key and existing_phone != agent_phone and not existing_secondary_key:
                        updates["phone_secondary"] = existing_phone
                    updates["phone"] = agent_phone
                    updates["phone_type"] = "direct"
                    phone_filled = True
                elif existing_key != direct_key and not existing_secondary_key:
                    # Existing primary is a different direct number: keep it and
                    # record this one as the secondary contact.
                    updates["phone_secondary"] = agent_phone
                    phone_filled = True

            if broker_key:
                current_primary = updates.get("phone", existing_phone)
                current_secondary = updates.get("phone_secondary", existing_secondary)
                current_primary_key = phone_key(current_primary)
                current_secondary_key = phone_key(current_secondary)
                if not current_primary_key:
                    updates["phone"] = agent_broker_phone
                    updates["phone_type"] = "broker"
                    phone_filled = True
                elif (
                    current_primary_key != broker_key
                    and current_secondary_key != broker_key
                    and not current_secondary
                ):
                    updates["phone_secondary"] = agent_broker_phone

            # Only fill a missing email (or replace a legacy synthetic
            # placeholder) with a REAL email. Never overwrite an existing real
            # address with a different scraped one.
            existing_email = _real_email_or_none(existing_agent.get("email"))
            if incoming_email and not existing_email:
                updates["email"] = incoming_email
                updates["email_status"] = AGENT_EMAIL_STATUS_UNVERIFIED
                email_filled = True

            if agent_license and not existing_agent.get("license_number"):
                updates["license_number"] = agent_license
            if agent_broker and not existing_agent.get("brokerage"):
                updates["brokerage"] = agent_broker

            if updates:
                try:
                    await agent_service.update_agent(
                        existing_agent["id"], updates, organization_id=org_id
                    )
                except ValueError:
                    # Real email already belongs to another row; keep the
                    # contact/phone enrichment and skip only the email update.
                    updates.pop("email", None)
                    updates.pop("email_status", None)
                    email_filled = False
                    if updates:
                        await agent_service.update_agent(
                            existing_agent["id"], updates, organization_id=org_id
                        )

            # Directory rediscovery / listing association: never overwrite
            # original acquisition (a directory agent stays directory-origin),
            # append supplementary listing evidence, and add the listing
            # campaign membership without moving the agent's operational queue.
            try:
                await record_supplementary_acquisition(
                    self.db,
                    entity_type="agent",
                    entity_id=existing_agent["id"],
                    organization_id=org_id,
                    method=ACQUISITION_LISTING_SCRAPE,
                    source=source or "Zillow",
                    acquired_by_operator_id=actor_operator_id,
                    metadata={"listing_address": address},
                    evidence_key=listing_evidence,
                )
                listing_list_id = await self.get_or_create_agent_campaign_list(
                    list_name, organization_id
                )
                await add_membership_for_list_if_durable(
                    self.db,
                    entity_type="agent",
                    entity_id=existing_agent["id"],
                    list_id=listing_list_id,
                    organization_id=org_id,
                    actor_operator_id=actor_operator_id,
                    origin="listing_rediscovery",
                )
            except Exception:
                logger.debug(
                    "supplementary listing acquisition failed for agent %s",
                    existing_agent.get("id"),
                )

            return {
                "agent_id": existing_agent["id"],
                "created": False,
                "restored": restored,
                "phone_filled": phone_filled,
                "email_filled": email_filled,
                "phone_type": updates.get("phone_type", existing_agent.get("phone_type")),
                "agent_name": existing_agent.get("full_name") or agent_name,
                "matched_by": matched_by,
            }

        # New agent: direct phone is primary when present; otherwise the broker
        # phone is stored as a labelled fallback so the broker-only sources
        # (Realtor.com) are still dialable without pretending it is direct.
        primary_phone = (
            agent_phone if direct_key else (agent_broker_phone if broker_key else "N/A")
        )
        primary_type = "direct" if direct_key else ("broker" if broker_key else None)
        secondary_phone = None
        if direct_key and broker_key and direct_key != broker_key:
            secondary_phone = agent_broker_phone

        list_id = await self.get_or_create_agent_campaign_list(list_name, organization_id)

        agent_id = await agent_service.create_agent(
            {
                "full_name": agent_name,
                "email": incoming_email,
                "email_status": (
                    AGENT_EMAIL_STATUS_UNVERIFIED
                    if incoming_email
                    else AGENT_EMAIL_STATUS_UNKNOWN
                ),
                "phone": primary_phone,
                "phone_secondary": secondary_phone,
                "phone_type": primary_type,
                "brokerage": agent_broker,
                "license_number": agent_license,
                "connection_status": "Cold",
                "list_id": list_id,
                "source": source or "Zillow",
                "is_scraped": 1,
            },
            organization_id=org_id,
            acquisition_method=ACQUISITION_LISTING_SCRAPE,
            acquisition_source=source or "Zillow",
            acquired_by_operator_id=actor_operator_id,
            acquisition_evidence_key=listing_evidence,
            acquisition_metadata={"listing_address": address},
        )
        return {
            "agent_id": agent_id,
            "created": True,
            "restored": False,
            "phone_filled": bool(primary_type),
            "email_filled": bool(incoming_email),
            "phone_type": primary_type,
            "agent_name": agent_name,
            "matched_by": None,
        }

    async def resolve_scraped_agent_id(
        self,
        agent_name: str,
        agent_email: str,
        agent_phone: str,
        address: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> str:
        """Backward-compatible id-only wrapper around resolve_scraped_agent."""
        result = await self.resolve_scraped_agent(
            agent_name=agent_name,
            agent_email=agent_email,
            agent_phone=agent_phone,
            address=address,
            organization_id=organization_id,
        )
        return result["agent_id"]

    async def ingest_webhook_lead(
        self,
        data: WebhookIngestRequest,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        ingest_identity: Optional[dict] = None,
    ) -> dict:
        """
        Ingest a new lead from the bookmarklet webhook.

        Maps the request onto lead columns, resolves the scraped agent (when
        agent details are supplied without an explicit agent_id), and creates
        the lead. Returns the lead id plus the agent/lead status flags the
        bookmarklet uses for its "already in database" message.

        organization_id comes from the authenticated API-key identity and is
        required; the retired legacy no-identity path can no longer fall back
        to a default organization.

        Every ingestion-related business mutation (agent create/restore/enrich,
        campaign-list and membership writes, acquisition evidence, stage
        history, and lead insert) runs inside one transaction bound to a single
        connection so a conflict authorization failure rolls all of them back
        together. The best-effort in-app notification is emitted after commit.
        """
        org_id = str(organization_id or "").strip()
        if not org_id:
            raise ValueError("organization_id is required for ingest webhook leads")
        async with transaction(self.db) as conn:
            service = self if conn is self.db else LeadService(conn)
            result = await service._ingest_webhook_lead_transactional(
                data,
                organization_id=org_id,
                actor_operator_id=actor_operator_id,
                ingest_identity=ingest_identity,
            )

        lead_id = result["lead_id"]
        # In-app notification (best-effort): every active operator in the org
        # learns a new inbound lead arrived from an external source (the
        # bookmarklet / ingest webhook). Optional tier — each operator
        # controls it for themselves; per-recipient dedupe key (lead id)
        # keeps webhook retries silent. Batch imports do NOT emit here
        # (bulk_import is a separate path), avoiding notification spam.
        # Emitted after commit so a best-effort notification failure can never
        # roll back the committed ingestion transaction.
        if result["lead_created"]:
            kanban_stage = (
                data.kanban_stage
                if data.kanban_stage == "Agent Listing"
                else "Ingested"
            )
            source = (data.source or data.lead_source or "").strip()
            if not source:
                source = "Zillow" if kanban_stage == "Agent Listing" else None
            lead_source = data.lead_source or source
            try:
                from notifications.service import NotificationService

                await NotificationService(self.db).emit(
                    event_type="lead.ingested",
                    organization_id=org_id,
                    title=f"New {lead_source or 'inbound'} lead",
                    body=(
                        f"{data.address or 'A new property'} was added from "
                        f"{lead_source or 'an external source'}."
                    ),
                    entity_type="lead",
                    entity_id=lead_id,
                    link=f"/leads/{lead_id}",
                )
            except Exception:
                logger.exception(
                    "lead.ingested notification emit failed for lead %s (best-effort)",
                    lead_id,
                )

        return result

    async def _ingest_webhook_lead_transactional(
        self,
        data: WebhookIngestRequest,
        *,
        organization_id: str,
        actor_operator_id: Optional[str],
        ingest_identity: Optional[dict],
    ) -> dict:
        org_id = organization_id
        # Only pass kanban_stage if explicitly set to "Agent Listing";
        # otherwise let create_lead default to "Ingested"
        kanban_stage = data.kanban_stage if data.kanban_stage == "Agent Listing" else "Ingested"

        # New bookmarklet builds send `source`. Older builds did not send
        # lead_source, so backstop the attribution here — every scraped listing
        # must carry a platform source even from a stale install.
        source = (data.source or data.lead_source or "").strip()
        if not source:
            source = "Zillow" if kanban_stage == "Agent Listing" else None
        lead_source = data.lead_source or source

        lead_data = {
            "source_url": data.source_url,
            "address": data.address,
            "listed_price": data.listed_price,  # Already in cents (or None)
            "beds": data.beds,
            "baths": data.baths,
            "sqft": data.sqft,
            "year_built": data.year_built,
            "dom": data.dom,
            "price_cuts": json.dumps([int(round(p * 100)) for p in data.price_cuts]) if data.price_cuts else None,
            "raw_description": data.raw_description,
            "owner_name": data.owner_name,
            "owner_phone": data.owner_phone,
            "lead_source": lead_source,
            "agent_id": data.agent_id,
            "kanban_stage": kanban_stage,
        }

        ingest_key = hashlib.sha256(
            f"{_normalize_address(data.address)}|{data.source_url or ''}".encode()
        ).hexdigest()
        existing_ingest = await self._get_ingest_conflict_lead(org_id, ingest_key)
        if existing_ingest is not None:
            _ensure_existing_ingest_authorized(existing_ingest, ingest_identity)

        if data.agent_id is not None:
            # Explicit agent references must resolve to a live, same-org
            # agent before any ingestion-related mutation. Missing, deleted,
            # and cross-organization ids share one opaque rejection so another
            # organization's records are never disclosed.
            agent_ref = str(data.agent_id).strip()
            if not agent_ref:
                raise IngestAgentReferenceError("Invalid agent reference.")
            referenced_agent = await AgentService(self.db).get_agent_by_id(
                agent_ref, organization_id=org_id
            )
            if referenced_agent is None:
                raise IngestAgentReferenceError("Invalid agent reference.")
            lead_data["agent_id"] = referenced_agent["id"]

        agent_result = None
        if data.agent_id is None and data.agent_name and (
            data.agent_phone
            or data.agent_broker_phone
            or data.agent_email
            or data.agent_license
        ):
            agent_result = await self.resolve_scraped_agent(
                agent_name=data.agent_name,
                agent_email=data.agent_email,
                agent_phone=data.agent_phone,
                agent_broker_phone=data.agent_broker_phone,
                agent_broker=data.agent_broker,
                agent_license=data.agent_license,
                address=data.address,
                source=source or "Zillow",
                organization_id=org_id,
                actor_operator_id=actor_operator_id,
            )
            lead_data["agent_id"] = agent_result["agent_id"]

        # API-key-authenticated scrapes attribute rows to the operator's
        # organization. The ingest key (normalized address + source_url)
        # makes a re-delivered POST idempotent: it conflicts on the partial
        # unique index and create_lead echoes the existing lead.
        lead_id, lead_created = await self.create_lead(
            lead_data,
            organization_id=org_id,
            ingest_key=ingest_key,
            acquisition_method=ACQUISITION_LISTING_SCRAPE,
            acquisition_source=source or "Zillow",
            acquired_by_operator_id=actor_operator_id,
            acquisition_evidence_key=ingest_key,
            acquisition_metadata={
                "source_url": data.source_url,
                "ingest_key": ingest_key,
            },
            ingest_identity=ingest_identity,
        )

        # In-app notification (best-effort) is emitted by the caller after the
        # transaction commits so notification failures never roll back ingest.
        return {
            "lead_id": lead_id,
            "lead_created": lead_created,
            "agent_id": agent_result["agent_id"] if agent_result else lead_data.get("agent_id"),
            "agent_created": bool(agent_result and agent_result["created"]),
            "agent_restored": bool(agent_result and agent_result["restored"]),
            "agent_name": agent_result["agent_name"] if agent_result else None,
            "phone_filled": bool(agent_result and agent_result["phone_filled"]),
            "phone_type": agent_result["phone_type"] if agent_result else None,
            "email_filled": bool(agent_result and agent_result["email_filled"]),
        }

    # ==========================================================================
    # Public website cash-offer signup (two-step Meta funnel completion)
    # ==========================================================================

    async def signup_lead(
        self,
        *,
        full_name: str,
        phone: str,
        address: str,
        email: Optional[str] = None,
        notes: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> dict:
        """
        Handle the public website cash-offer form (POST /api/leads/signup).

        Two-step Meta funnel: the Instant Form (housing special ad category)
        cannot ask for a street address, so it creates the lead with the
        `[Address Pending - Meta Lead]` sentinel and captures name + phone; the
        seller then lands on the website and submits the property address here.
        This method matches that submission back onto the existing lead by
        normalized phone — the same last-10-digit key the Facebook ingest uses —
        and fills only what the Instant Form could not collect.

        Merge rules (never clobber operator/verified data):
        - address: replaced only when the stored value is empty or the sentinel;
          a real address is kept and a "differs" line is appended instead.
        - owner_email / owner_name: filled only when empty.
        - notes: append-only audit line; exact replays are no-ops (idempotent).
        - list_id / kanban_stage / lead_source: never changed by a completion.

        When no phone match exists the submission is a brand-new inbound seller
        (or raced ahead of the Meta webhook): a fresh 'Ingested' lead is created
        so the property details are never lost. The Facebook ingest's own
        phone-dedup then merges the delayed Instant Form onto it, so the two
        orderings converge on one lead.

        Returns {"lead_id", "matched", "address", "kanban_stage"}.
        """
        full_name = (full_name or "").strip()
        phone = (phone or "").strip()
        address = (address or "").strip()
        email = (email or "").strip().lower() or None
        notes = (notes or "").strip() or None
        org_id = organization_id or DEFAULT_ORG_ID

        match = await self.get_lead_by_phone(phone, organization_id=org_id)
        if match is not None:
            return await self._merge_website_completion(
                match, full_name=full_name, address=address, email=email, notes=notes
            )

        return await self._create_website_lead(
            full_name=full_name,
            phone=phone,
            address=address,
            email=email,
            notes=notes,
            org_id=org_id,
        )

    async def _merge_website_completion(
        self,
        match: dict,
        *,
        full_name: str,
        address: str,
        email: Optional[str],
        notes: Optional[str],
    ) -> dict:
        """Fill a matched lead's missing property fields and audit the completion."""
        lead_id = str(match["id"])
        now = datetime.now(timezone.utc).isoformat()
        submission_date = datetime.now(timezone.utc).date().isoformat()

        existing_address = (match.get("address") or "").strip()
        address_is_placeholder = existing_address in ("", ADDRESS_FALLBACK)
        new_address = address if address_is_placeholder else existing_address
        new_email = match.get("owner_email") or email
        new_name = match.get("owner_name") or full_name

        existing_notes = match.get("notes") or ""
        line = f"Website cash-offer form submitted on {submission_date}: {address}"
        if notes:
            line += f"\nWebsite form message: {notes}"
        if not address_is_placeholder and existing_address != address:
            line += f"\nWebsite-submitted address differs from record: {address}"

        # Idempotency: a retried/duplicate submission appends nothing and does
        # not re-notify (the notification dedupe key also guards the emit).
        if line in existing_notes:
            return {
                "lead_id": lead_id,
                "matched": True,
                "address": new_address or ADDRESS_FALLBACK,
                "kanban_stage": match.get("kanban_stage"),
            }

        merged_notes = f"{existing_notes}\n{line}" if existing_notes else line

        await self.db.execute(
            """
            UPDATE leads
            SET address = $1,
                owner_email = $2,
                owner_name = $3,
                notes = $4,
                updated_at = $5
            WHERE id = $6 AND deleted_at IS NULL
            """,
            new_address or ADDRESS_FALLBACK,
            new_email,
            new_name,
            merged_notes,
            now,
            lead_id,
        )

        try:
            await record_supplementary_acquisition(
                self.db,
                entity_type=ENTITY_LEAD,
                entity_id=lead_id,
                organization_id=match.get("organization_id") or DEFAULT_ORG_ID,
                method=ACQUISITION_WEBSITE_REGISTRATION,
                source="Driven By Assets",
                metadata={"form": "website_cash_offer"},
                evidence_key=f"website-form:{lead_id}:{_normalize_address(address)}",
            )
        except Exception:
            pass

        # Mandatory-tier alert: the Facebook lead is now actionable (address in
        # hand). Best-effort; the emit never raises.
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(
                event_type="lead.property_completed",
                organization_id=match.get("organization_id") or DEFAULT_ORG_ID,
                title="Property info completed",
                body=f"{new_address or address} completed the property details form on the website.",
                entity_type="lead",
                entity_id=lead_id,
                link=f"/leads/{lead_id}",
            )
        except Exception:
            logger.exception(
                "Property-completed notification emit failed for lead %s", lead_id
            )

        # Second SMS alert of the lead-alert pair: the Meta Instant Form text
        # was sent when the lead was ingested; now send the website-submitted
        # address. Only for a Meta lead being completed (the two-step funnel);
        # a phone match on a non-Facebook lead has no first text to follow up.
        if match.get("facebook_lead_id"):
            try:
                from facebook_leads.alerts import send_facebook_lead_sms

                sms_lines = ["Facebook Lead Address Received"]
                if new_name:
                    sms_lines.append(f"Name: {new_name}")
                phone = (match.get("owner_phone") or "").strip()
                if phone:
                    sms_lines.append(f"Phone: {phone}")
                sms_lines.append(f"Address: {new_address or address}")
                await send_facebook_lead_sms(
                    self.db,
                    organization_id=match.get("organization_id") or DEFAULT_ORG_ID,
                    body="\n".join(sms_lines),
                )
            except Exception:
                logger.exception(
                    "Website-completion SMS emit failed for lead %s", lead_id
                )

        return {
            "lead_id": lead_id,
            "matched": True,
            "address": new_address or ADDRESS_FALLBACK,
            "kanban_stage": match.get("kanban_stage"),
        }

    async def _create_website_lead(
        self,
        *,
        full_name: str,
        phone: str,
        address: str,
        email: Optional[str],
        notes: Optional[str],
        org_id: str,
    ) -> dict:
        """Create a new inbound seller from the website form (no phone match)."""
        lead_id, _ = await self.create_lead(
            {
                "address": address,
                "owner_name": full_name,
                "owner_phone": phone,
                "lead_source": "Website",
                "kanban_stage": "Ingested",
            },
            organization_id=org_id,
            acquisition_method=ACQUISITION_WEBSITE_REGISTRATION,
            acquisition_source="Driven By Assets",
            acquisition_evidence_key=f"website-form:{_normalize_address(address)}:{phone_key(phone) or ''}",
            acquisition_metadata={"form": "website_cash_offer"},
        )

        # create_lead does not insert owner_email/notes; stamp them separately
        # (mirrors facebook_leads._create_new_lead's provenance update).
        if email or notes:
            await self.db.execute(
                """
                UPDATE leads
                SET owner_email = $1, notes = $2, updated_at = $3
                WHERE id = $4
                """,
                email,
                notes,
                datetime.now(timezone.utc).isoformat(),
                lead_id,
            )

        # Optional-tier catch-all, mirroring the bookmarklet ingest path so a
        # website-only seller still raises a "new inbound lead" alert.
        try:
            from notifications.service import NotificationService

            await NotificationService(self.db).emit(
                event_type="lead.ingested",
                organization_id=org_id,
                title="New Website lead",
                body=f"{address} was added from the website cash-offer form.",
                entity_type="lead",
                entity_id=lead_id,
                link=f"/leads/{lead_id}",
            )
        except Exception:
            logger.exception("Website-lead notification emit failed for lead %s", lead_id)

        return {
            "lead_id": lead_id,
            "matched": False,
            "address": address,
            "kanban_stage": "Ingested",
        }

    # ==========================================================================
    # CSV export
    # ==========================================================================

    def leads_export_filename(self) -> str:
        """Dated CSV export filename (shared by the streamed route)."""
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        return f"leads_export_{today}.csv"

    async def export_leads_csv(self, organization_id: Optional[str] = None) -> tuple[str, str]:
        """
        Export all non-deleted leads as CSV.

        Returns (filename, csv_text). Price fields are converted from cents
        to dollars for the export. Kept for callers that want the whole file
        at once; the /api/leads/export route uses stream_leads_csv instead so
        peak memory stays O(chunk) (§6).
        """
        filename = self.leads_export_filename()
        chunks = [chunk async for chunk in self.stream_leads_csv(organization_id)]
        return filename, "".join(chunks)

    async def stream_leads_csv(self, organization_id: Optional[str] = None):
        """
        Yield the leads CSV in fixed-size pages (async generator).

        Peak memory is O(chunk), not O(all leads) + the whole string (§6).
        The column set and cents->dollars conversion match the previous
        single-shot export; the ONLY addition is an `id` tiebreaker so chunked
        LIMIT/OFFSET paging is a stable total order (no row can repeat or be
        skipped across pages). File bytes are identical for the same data.
        """
        header = [
            "address", "listed_price", "arv_override", "kanban_stage",
            "offer_submitted_at", "contract_signed_at", "estimated_repairs",
            "motivation_level",
        ]
        buf = io.StringIO()
        csv.writer(buf).writerow(header)
        yield buf.getvalue()

        org_clause = " AND organization_id = $1" if organization_id else ""
        limit_idx = 2 if organization_id else 1
        offset = 0
        while True:
            params = (
                [organization_id, CSV_EXPORT_CHUNK_SIZE, offset]
                if organization_id
                else [CSV_EXPORT_CHUNK_SIZE, offset]
            )
            rows = await self.db.fetch(
                f"""
                SELECT address, listed_price, arv_override, kanban_stage,
                       offer_submitted_at, contract_signed_at, estimated_repairs,
                       motivation_level
                FROM leads
                WHERE deleted_at IS NULL{org_clause}
                ORDER BY created_at DESC, id DESC
                LIMIT ${limit_idx} OFFSET ${limit_idx + 1}
                """,
                *params,
            )
            if not rows:
                break

            buf = io.StringIO()
            writer = csv.writer(buf)
            for row in rows:
                writer.writerow([
                    row["address"],
                    row["listed_price"] / 100.0 if row["listed_price"] else "",
                    row["arv_override"] / 100.0 if row["arv_override"] else "",
                    row["kanban_stage"] or "",
                    row["offer_submitted_at"] or "",
                    row["contract_signed_at"] or "",
                    row["estimated_repairs"] / 100.0 if row["estimated_repairs"] else "",
                    row["motivation_level"] or "",
                ])
            yield buf.getvalue()

            if len(rows) < CSV_EXPORT_CHUNK_SIZE:
                break
            offset += CSV_EXPORT_CHUNK_SIZE

    # ==========================================================================
    # Draft sends (agent offer drafts emailed from the Marketing page)
    # ==========================================================================

    async def mark_draft_sent(
        self,
        lead_id: str,
        operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Record that a draft contract was emailed to the listing agent for this
        lead's property, and advance the lead to 'Draft Sent'.

        Called by the Marketing send path (MarketingService.process_entry_sends)
        once per covered lead after the agent email is dispatched. Stamps
        draft_sent_at (the 'Drafts Sent' KPI source) on every send, and moves a
        lead to 'Draft Sent' only from 'Ingested'/'Agent Listing' — an agent's
        listings may skip 'Ingested' and land here directly (migration 054). A
        lead already past that threshold keeps its stage (forward-only; a
        re-send never regresses a deal) but still refreshes draft_sent_at.

        The transition writes a funnel-audit row (from_stage -> 'Draft Sent').
        Returns {id, kanban_stage, draft_sent_at}, or None when the lead does
        not exist / is out of scope.
        """
        now = datetime.now(timezone.utc).isoformat()

        # Read the current stage first: the audit row needs the from_stage, and
        # a missing / out-of-scope lead returns None so the caller can skip it.
        org_clause = " AND organization_id = $2" if organization_id else ""
        select_params = [lead_id, organization_id] if organization_id else [lead_id]
        row = await self.db.fetchrow(
            f"SELECT kanban_stage FROM leads WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *select_params,
        )
        if row is None:
            return None

        current_stage = row["kanban_stage"]
        advances = current_stage in DRAFT_SENT_ADVANCEABLE_STAGES

        update_org = " AND organization_id = $3" if organization_id else ""
        params = [now, lead_id, organization_id] if organization_id else [now, lead_id]
        # The Draft-Sent transition and its funnel-audit row are one unit of
        # work: a crash between them would lose the audit trail entry.
        async with transaction(self.db) as conn:
            if advances:
                await conn.execute(
                    f"""
                    UPDATE leads
                    SET kanban_stage = 'Draft Sent',
                        draft_sent_at = $1,
                        updated_at = $1
                    WHERE id = $2 AND deleted_at IS NULL{update_org}
                    """,
                    *params,
                )
                # Funnel audit trail — the stage actually changed.
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1, $2, $3, 'Draft Sent', $4, $5)
                    """,
                    str(uuid.uuid4()), lead_id, current_stage, operator_id, now,
                )
            else:
                # Already at Draft Sent or further: refresh the marker only, so
                # the KPI counts the re-send without regressing the pipeline.
                await conn.execute(
                    f"""
                    UPDATE leads
                    SET draft_sent_at = $1, updated_at = $1
                    WHERE id = $2 AND deleted_at IS NULL{update_org}
                    """,
                    *params,
                )

        return {
            "id": lead_id,
            "kanban_stage": "Draft Sent" if advances else current_stage,
            "draft_sent_at": now,
        }

    # ==========================================================================
    # Offer submission
    # ==========================================================================

    async def submit_lead(self, lead_id: str, current_stage: Optional[str], operator_id: Optional[str] = None, organization_id: Optional[str] = None) -> dict:
        """
        Transition a lead to 'Offer Submitted', stamping offer_submitted_at
        and writing the funnel audit trail. Returns the response payload.
        """
        now_utc = datetime.now(timezone.utc)
        offer_submitted_at = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

        org_clause = " AND organization_id = $3" if organization_id else ""
        params = [offer_submitted_at, lead_id, organization_id] if organization_id else [offer_submitted_at, lead_id]
        # Submit write + funnel-audit row commit together.
        async with transaction(self.db) as conn:
            await conn.execute(
                f"""
                UPDATE leads
                SET kanban_stage = 'Offer Submitted',
                    offer_submitted_at = $1,
                    updated_at = $1
                WHERE id = $2{org_clause}
                """,
                *params
            )

            # Funnel audit trail
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1, $2, $3, 'Offer Submitted', $4, $5)
                """,
                str(uuid.uuid4()), lead_id, current_stage,
                operator_id, offer_submitted_at
            )

        return {
            "id": lead_id,
            "kanban_stage": "Offer Submitted",
            "offer_submitted_at": offer_submitted_at,
        }

    # ==========================================================================
    # Verbal offers
    # ==========================================================================

    async def record_verbal_offer(
        self,
        lead_id: str,
        operator_id: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Record the first verbal offer for a lead, returning the updated lead.

        A verbal offer captures seller intent during a call. It is a *marker*,
        not pipeline progress: it stamps verbal_offer_given_at/verbal_offer_given_by
        and never moves the lead's kanban stage (migration 054 retired the
        'Verbal Offer Submitted' stage; the marker now renders as a card badge).
        No buyer blast is triggered.

        Idempotent by construction: the conditional UPDATE only fires while
        verbal_offer_given_at is still NULL, so concurrent presses (lead
        details + power dialer, or double-clicks) can never produce two
        records — one call wins, the rest observe the already-set timestamp
        and the router returns the lead as-is (200, not an error).
        """
        now = datetime.now(timezone.utc).isoformat()

        # Confirm the lead exists and is in scope first — a missing or
        # out-of-scope lead returns None so the router raises 404.
        current = await self.get_lead_by_id(lead_id, organization_id=organization_id)
        if current is None:
            return None

        org_clause = " AND organization_id = $4" if organization_id else ""
        params = [now, operator_id, lead_id, organization_id] if organization_id else [now, operator_id, lead_id]
        await self.db.execute(f"""
            UPDATE leads
            SET verbal_offer_given_at = $1,
                verbal_offer_given_by = $2,
                updated_at = $1
            WHERE id = $3 AND deleted_at IS NULL
              AND verbal_offer_given_at IS NULL{org_clause}
        """, *params)

        # 0 rows updated means the offer was already recorded (idempotent
        # success — return the current lead).
        return await self.get_lead_by_id(lead_id, organization_id=organization_id)