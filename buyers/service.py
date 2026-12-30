"""
backend/buyers/service.py

BuyerService: all SQL and business rules for the buyer-blaster module.

Owns:
- buyer CRUD (admin-managed + public self-signup with restore-on-resign)
- buyer dialer queues (migration 073): list membership, market-scoped
  No-Answer floor/cap, attempt counters, call stats, buyer list imports
- buyer_markets (multiple markets per buyer; city NULL = entire state)
- market matching: parse a lead's free-text address into (city, state) and
  return every active buyer whose markets contain that lead
- the blast_queue / blast_recipients approval-queue pattern: enqueue_blast is
  the idempotency gate (one awaiting/pending/in_progress blast per lead unless
  force=true) and writes the queue + recipient snapshot rows. Nothing is sent
  at enqueue time — an admin must approve the blast (approve_blast), which
  snapshots the approved buyer-facing distribution content and registers the
  in-app background task (FastAPI BackgroundTasks — was previously Celery).
  This keeps a signed contract from reaching buyers before a human confirms
  the distribution.
- buyer-facing distributions (migration 076): a dedicated, explicitly approved
  record per lead/contract (asking price, description, ARV, renovation cost,
  earnest money, deadlines, terms, disclosure basis, selected documents). The
  acquisition offer price and signed acquisition PDF are never substituted or
  auto-attached; approval previews and dispatches the same snapshot; material
  edits invalidate pending approvals; joint-property contracts share one
  distribution/combined price across covered listings.
- structured investment buy boxes (migration 085, Task 1.2): BuyerBuyBoxService
  owns independent per-buyer buy boxes, criteria validation (min/max + money),
  create/edit/duplicate/deactivate/reactivate/archive lifecycle, auditable
  change history, active-matching selection (non-archived + is_active), and
  effective market attribution where manual buy box geography takes precedence
  over conflicting inferred data without deleting existing attribution rows.

Address parsing mirrors leads/service.py resolve_scraped_agent_id: split on
commas, second-to-last token = city, last token = "STATE ZIP" -> state.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import uuid
from datetime import date as date_type, datetime, timezone
from typing import Optional

import asyncpg
from asyncpg import exceptions as asyncpg_exceptions
from fastapi import BackgroundTasks

from buyers.schemas import (
    BUY_BOX_COVERAGE_LOCAL,
    BUY_BOX_COVERAGE_NATIONWIDE,
    BUY_BOX_COVERAGE_SCOPES,
    BUY_BOX_COVERAGE_STATEWIDE,
    BUY_BOX_CRITERIA,
    BUY_BOX_HISTORY_ARCHIVED,
    BUY_BOX_HISTORY_CREATED,
    BUY_BOX_HISTORY_DEACTIVATED,
    BUY_BOX_HISTORY_DUPLICATED,
    BUY_BOX_HISTORY_REACTIVATED,
    BUY_BOX_HISTORY_UPDATED,
    BUY_BOX_MIN_MAX_PAIRS,
    BUY_BOX_OCCUPANCY_PREFERENCES,
    BUY_BOX_PROPERTY_TYPES,
    BUY_BOX_RENOVATION_SEVERITIES,
    BUYER_AVAILABILITY_UNKNOWN,
    BUYER_HISTORY_PROFILE_UPDATED,
    BUYER_HISTORY_QUALIFICATION_UPDATED,
    BUYER_HISTORY_VERIFICATION_RECORDED,
    BUYER_PROOF_OF_FUNDS_UNKNOWN,
    BUYER_PROOF_OF_FUNDS_VERIFIED,
    BUYER_QUALIFICATION_ACTIVE_DEALS,
    BUYER_QUALIFICATION_QUALIFIED,
    BUYER_QUALIFICATION_UNQUALIFIED,
    BUYER_QUALIFICATION_UPDATE,
    BUYER_QUALIFICATION_VERIFICATION,
    BUYER_QUALIFICATION_VERIFIED,
    BUYER_QUALIFYING_SOURCES,
    DEFAULT_BUY_BOX_HARD_REQUIREMENTS,
    MISSING_BUYER_ASKING_PRICE,
    MISSING_RECIPIENTS,
    QUALIFICATION_HISTORY_FIELDS,
    SALE_BASIS_ASSIGNABLE_CONTRACT,
    VALID_CLOSING_TIMEFRAMES,
    VALID_COMMUNICATION_METHODS,
    VALID_FUNDING_METHODS,
    VALID_INVESTMENT_STRATEGIES,
    VALID_PROOF_OF_FUNDS_STATUSES,
    VALID_PURCHASE_FREQUENCIES,
    VALID_PURCHASING_AVAILABILITIES,
    VALID_QUALIFICATION_STATUSES,
    VALID_SALE_BASES,
    effective_sale_disclosure,
    normalize_buy_box_county,
    normalize_buy_box_zip_list,
)
from buyers.tasks import (
    build_distribution_snapshot,
    compute_preview_hash,
    format_cents_display,
    process_buyer_blast,
    render_blast_email,
)
from core.address import parse_address_market  # re-exported canonical helper
from core.acquisition import (
    ACQUISITION_CSV_IMPORT,
    ACQUISITION_DIRECTORY_SCRAPE,
    ACQUISITION_INBOUND,
    ACQUISITION_LISTING_SCRAPE,
    ACQUISITION_MANUAL_ENTRY,
    ACQUISITION_PROSPECT_CONVERSION,
    ACQUISITION_REFERRAL,
    ACQUISITION_UNKNOWN,
    ACQUISITION_WEBSITE_REGISTRATION,
    append_acquisition_event,
    record_original_acquisition,
    record_original_acquisition_many,
)
from core.db import transaction
from core.demo import DEMO_ORG_ID, shared_org_visibility_sql
from core.money import cents_to_dollars, dollars_to_cents
from core.meaningful_interactions import (
    SOURCE_CALL,
    SOURCE_MANUAL,
    SOURCE_SMS,
    list_meaningful_interactions,
    record_meaningful_interaction,
)
from core.ownership import (
    ENTITY_BUYER,
    OwnershipForbiddenError,
    assert_can_change_ownership,
    apply_ownership_change,
    record_ownership_history,
)
from core.phone import phone_key
from core.relationships import (
    RELATIONSHIP_STATUS_COLD,
    apply_relationship_status_change,
    get_relationship_status_history,
    hydrate_relationship_state,
    normalize_relationship_status,
)
from lists.memberships import (
    add_membership_for_list_if_durable,
    attach_memberships,
    membership_queue_condition,
    prune_empty_auto_list as prune_empty_auto_list_central,
)
from db.system_lists import (
    BUYER_ACTIVE_DEALS_LIST_ID,
    BUYER_NO_ANSWER_LIST_ID,
    BUYER_NURTURE_LIST_ID,
)
from markets.geography import (
    MARKET_PROVENANCE_CAMPAIGN_IMPORT,
    MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
    MARKET_PROVENANCE_LEGACY_INFERENCE,
    MARKET_PROVENANCE_MANUAL_CONFIRMATION,
    MARKET_PROVENANCE_SELF_REGISTRATION,
    VALID_MARKET_PROVENANCES,
    buyer_market_exists_condition,
    buyer_market_match_condition,
    buyer_sendable_condition,
    market_key,
    normalize_city,
    normalize_market_pair,
    normalize_market_selections,
    normalize_state,
    parse_location,
    parse_mailing_address,
    parse_market_text,
)
from twilio_integration.service import get_twilio_service

logger = logging.getLogger(__name__)

# The buyer No-Answer queue mirrors the agent cap: the dialer hides the No
# Answer action after two No-Answer dispositions. Floor/cap scoping by market
# happens in list_buyers (floor) and the UI (cap).
BUYER_NO_ANSWER_COUNT_CAP = 2

# ─────────────────────────────────────────────────────────────────────────────
# Buyer intelligence (migration 078)
# ─────────────────────────────────────────────────────────────────────────────
# Vendor-provided observations (PropWire etc.) live in their own table keyed
# by (buyer_id, provider) so they never overwrite manually verified buyer
# fields. Missing vendor cells are stored as NULL (unknown), never zero.

INTELLIGENCE_DATA_FIELDS = (
    "source_buyer_type",
    "total_transactions",
    "avg_sale_price_cents",
    "properties_owned",
    "county",
    "last_transaction_date",
    "contact_name",
    "source_profile_url",
    "source_metadata",
)

INTELLIGENCE_SORT_COLUMNS = {
    "total_transactions": "li.total_transactions",
    "properties_owned": "li.properties_owned",
    "avg_sale_price": "li.avg_sale_price_cents",
}

INTELLIGENCE_UPSERT_SQL = """
INSERT INTO buyer_intelligence (
    id, buyer_id, organization_id, provider, source_buyer_type,
    total_transactions, avg_sale_price_cents, properties_owned, county,
    last_transaction_date, contact_name, source_profile_url,
    source_metadata, first_imported_at, last_imported_at,
    import_count, created_at, updated_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
    $14, $14, 1, $14, $14
)
ON CONFLICT (buyer_id, provider) DO UPDATE SET
    source_buyer_type = COALESCE(EXCLUDED.source_buyer_type, buyer_intelligence.source_buyer_type),
    total_transactions = COALESCE(EXCLUDED.total_transactions, buyer_intelligence.total_transactions),
    avg_sale_price_cents = COALESCE(EXCLUDED.avg_sale_price_cents, buyer_intelligence.avg_sale_price_cents),
    properties_owned = COALESCE(EXCLUDED.properties_owned, buyer_intelligence.properties_owned),
    county = COALESCE(EXCLUDED.county, buyer_intelligence.county),
    last_transaction_date = COALESCE(EXCLUDED.last_transaction_date, buyer_intelligence.last_transaction_date),
    contact_name = COALESCE(EXCLUDED.contact_name, buyer_intelligence.contact_name),
    source_profile_url = COALESCE(EXCLUDED.source_profile_url, buyer_intelligence.source_profile_url),
    source_metadata = COALESCE(EXCLUDED.source_metadata, buyer_intelligence.source_metadata),
    organization_id = COALESCE(buyer_intelligence.organization_id, EXCLUDED.organization_id),
    last_imported_at = EXCLUDED.last_imported_at,
    import_count = buyer_intelligence.import_count + 1,
    updated_at = EXCLUDED.updated_at
"""


def _clean_optional_text(value: object, max_length: Optional[int] = None) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned:
        return None
    if max_length is not None and len(cleaned) > max_length:
        cleaned = cleaned[:max_length]
    return cleaned


def _clean_optional_int(value: object) -> Optional[int]:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        try:
            parsed = int(float(str(value)))
        except (TypeError, ValueError):
            return None
    return parsed if parsed >= 0 else None


def _metadata_dict(value: object) -> Optional[dict]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _normalize_intelligence_input(raw: object) -> Optional[dict]:
    """Normalize a row's intelligence payload; None when no vendor data."""
    if not isinstance(raw, dict):
        return None
    provider = str(raw.get("provider") or "propwire").strip().lower() or "propwire"
    avg_cents = raw.get("avg_sale_price_cents")
    if avg_cents is None and raw.get("avg_sale_price") is not None:
        converted = dollars_to_cents(raw.get("avg_sale_price"))
        avg_cents = int(round(converted)) if isinstance(converted, (int, float)) else None
    elif avg_cents is not None:
        avg_cents = _clean_optional_int(avg_cents)
    metadata = _metadata_dict(raw.get("source_metadata"))
    normalized = {
        "provider": provider,
        "source_buyer_type": _clean_optional_text(raw.get("source_buyer_type"), 120),
        "total_transactions": _clean_optional_int(raw.get("total_transactions")),
        "avg_sale_price_cents": avg_cents,
        "properties_owned": _clean_optional_int(raw.get("properties_owned")),
        "county": _clean_optional_text(raw.get("county"), 120),
        "last_transaction_date": _clean_optional_text(raw.get("last_transaction_date"), 40),
        "contact_name": _clean_optional_text(raw.get("contact_name"), 200),
        "source_profile_url": _clean_optional_text(raw.get("source_profile_url"), 1000),
        "source_metadata": metadata,
    }
    if not any(normalized[field] is not None for field in INTELLIGENCE_DATA_FIELDS):
        return None
    return normalized


def _intelligence_upsert_params(
    buyer_id: str,
    organization_id: Optional[str],
    intelligence: dict,
    now: str,
    intelligence_id: Optional[str] = None,
) -> tuple:
    metadata = intelligence.get("source_metadata")
    metadata_json = json.dumps(metadata, sort_keys=True) if isinstance(metadata, dict) else None
    return (
        intelligence_id or str(uuid.uuid4()),
        buyer_id,
        organization_id,
        intelligence.get("provider") or "propwire",
        intelligence.get("source_buyer_type"),
        intelligence.get("total_transactions"),
        intelligence.get("avg_sale_price_cents"),
        intelligence.get("properties_owned"),
        intelligence.get("county"),
        intelligence.get("last_transaction_date"),
        intelligence.get("contact_name"),
        intelligence.get("source_profile_url"),
        metadata_json,
        now,
    )


def _intelligence_changed(existing: dict, incoming: dict) -> bool:
    """True when an incoming observation adds or changes a non-null field."""
    for field in INTELLIGENCE_DATA_FIELDS:
        value = incoming.get(field)
        if value is None:
            continue
        if field == "source_metadata":
            if _metadata_dict(existing.get(field)) != value:
                return True
        elif existing.get(field) != value:
            return True
    return False


def _attach_intelligence_rows(buyers: list[dict], rows: list) -> None:
    by_buyer: dict[str, list[dict]] = {}
    for row in rows or []:
        record = dict(row)
        metadata = _metadata_dict(record.get("source_metadata"))
        record["source_metadata"] = metadata
        by_buyer.setdefault(record.get("buyer_id"), []).append(record)
    for buyer in buyers:
        records = by_buyer.get(buyer.get("id"), [])
        records.sort(
            key=lambda r: (r.get("last_imported_at") or "", r.get("id") or ""),
            reverse=True,
        )
        buyer["intelligence"] = records


def _attach_market_observations(buyers: list[dict], rows: list) -> None:
    """Attach historical observations and a deduped observed-market summary."""
    by_buyer: dict[str, list[dict]] = {}
    for row in rows or []:
        record = dict(row)
        record.setdefault("provenance", MARKET_PROVENANCE_HISTORICAL_TRANSACTION)
        by_buyer.setdefault(record.get("buyer_id"), []).append(record)
    for buyer in buyers:
        records = by_buyer.get(buyer.get("id"), [])
        buyer["market_observations"] = records
        seen: set[tuple[str, str]] = set()
        observed: list[dict] = []
        for record in records:
            state = (record.get("state") or "").strip().upper()
            city = (record.get("city") or "").strip() or None
            if not state:
                continue
            key = (city or "", state)
            if key in seen:
                continue
            seen.add(key)
            observed.append({"city": city, "state": state})
        buyer["observed_markets"] = observed


def _default_market_provenance(source: Optional[str]) -> str:
    """Public self-registration is self-attested; every other path is manual."""
    if (source or "").strip().lower() == "public_form":
        return MARKET_PROVENANCE_SELF_REGISTRATION
    return MARKET_PROVENANCE_MANUAL_CONFIRMATION


# ─────────────────────────────────────────────────────────────────────────────
# Structured investor profiles & qualification history (migration 084)
# ─────────────────────────────────────────────────────────────────────────────

HISTORY_FIELD_LABELS: dict[str, str] = {
    "full_name": "Name",
    "phone": "Phone",
    "email": "Email",
    "buyer_type": "Buyer type",
    "is_nationwide": "Nationwide",
    "facebook_url": "Facebook",
    "mailing_address": "Mailing address",
    "mailing_city": "Mailing city",
    "mailing_state": "Mailing state",
    "mailing_zip": "Mailing ZIP",
    "notes": "Notes",
    "company_name": "Company / LLC",
    "primary_decision_maker": "Primary decision-maker",
    "preferred_communication_method": "Preferred communication",
    "assigned_representative_id": "Relationship representative",
    "typical_closing_timeframe": "Closing timeframe",
    "purchase_frequency": "Purchase frequency",
    "last_confirmed_acquisition_date": "Last confirmed acquisition",
    "last_qualification_date": "Last qualification date",
    "expected_capital_availability_date": "Expected capital availability",
    "proof_of_funds_status": "Proof of funds",
    "qualification_notes": "Qualification notes",
    "status_reason": "Disqualification / pause reason",
    "qualification_status": "Qualification status",
    "purchasing_availability": "Purchasing availability",
    "investment_strategies": "Investment strategies",
    "funding_methods": "Funding methods",
}


def _history_value_label(value: object) -> str:
    """Render a history value compactly for the activity timeline summary."""
    if value is None or value == "":
        return "Unknown"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, (list, tuple, set)):
        tokens = [str(item).replace("_", " ") for item in value if item not in (None, "")]
        return ", ".join(tokens) if tokens else "None"
    return str(value).replace("_", " ")


def _history_summary(action: str, changes: dict) -> str:
    """Build a human-readable summary of a qualification/profile change set."""
    if action == BUYER_HISTORY_VERIFICATION_RECORDED:
        return "Investor verified — proof of funds recorded"
    parts: list[str] = []
    for key in changes:
        change = changes.get(key) or {}
        label = HISTORY_FIELD_LABELS.get(key, key.replace("_", " ").title())
        old = _history_value_label(change.get("from"))
        new = _history_value_label(change.get("to"))
        parts.append(f"{label}: {old} → {new}")
    if not parts:
        return "Investor profile updated"
    summary = "; ".join(parts)
    return summary[:1000]


def _profile_value_equal(old: object, new: object) -> bool:
    """Compare profile values, treating empty lists/None consistently."""
    if old in (None, "") and new in (None, ""):
        return True
    if isinstance(old, bool) or isinstance(new, bool):
        return bool(old) == bool(new)
    return old == new


def _clean_enum_value(
    value: object,
    allowed: tuple[str, ...],
    field_name: str,
    *,
    default_if_blank: Optional[str] = None,
) -> Optional[str]:
    """Normalize a service-boundary enum; raise on unsupported values."""
    if value is None:
        return default_if_blank
    cleaned = str(value).strip().lower()
    if not cleaned:
        return default_if_blank
    if cleaned not in allowed:
        raise BuyerProfileFieldInvalidError(
            f"{field_name} must be one of {', '.join(allowed)}"
        )
    return cleaned


def _clean_date_value(value: object, field_name: str) -> Optional[str]:
    """Normalize an optional ISO date (YYYY-MM-DD) at the service boundary."""
    cleaned = _clean_optional_text(value, 40)
    if cleaned is None:
        return None
    try:
        return date_type.fromisoformat(cleaned).isoformat()
    except ValueError:
        raise BuyerProfileFieldInvalidError(
            f"{field_name} must be an ISO date (YYYY-MM-DD)"
        )


def _clean_enum_list_value(
    value: object, allowed: tuple[str, ...], field_name: str
) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_items: list = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raise BuyerProfileFieldInvalidError(f"{field_name} must be a list")
    cleaned: set[str] = set()
    for raw in raw_items:
        if raw is None:
            continue
        token = str(raw).strip().lower()
        if not token:
            continue
        if token not in allowed:
            raise BuyerProfileFieldInvalidError(
                f"{field_name} contains unsupported value '{token}'"
            )
        cleaned.add(token)
    return [item for item in allowed if item in cleaned]


def _market_insert_rows(
    buyer_id: str,
    markets: Optional[list],
    now: str,
    *,
    default_provenance: str,
    campaign_list_id: Optional[str] = None,
    existing_keys: Optional[set[tuple[str, str]]] = None,
) -> list[tuple]:
    """Build deduped buyer_markets INSERT rows with attribution provenance.

    Column order keeps the legacy 5 params first so older fakes/serializers
    can still read (id, buyer_id, city, state, created_at); provenance and
    campaign_list_id follow.
    """
    rows: list[tuple] = []
    seen = set(existing_keys or set())
    for market in markets or []:
        if isinstance(market, dict):
            city_raw = market.get("city")
            state_raw = market.get("state")
            provenance = market.get("provenance") or default_provenance
            linked_campaign = market.get("campaign_list_id", campaign_list_id)
        elif isinstance(market, (tuple, list)) and len(market) == 2:
            city_raw, state_raw = market[0], market[1]
            provenance = default_provenance
            linked_campaign = campaign_list_id
        else:
            continue
        pair = normalize_market_pair(city_raw, state_raw)
        if pair is None:
            continue
        city, state = pair
        key = (city or "", state)
        if key in seen:
            continue
        seen.add(key)
        if provenance not in VALID_MARKET_PROVENANCES:
            provenance = default_provenance
        rows.append((
            str(uuid.uuid4()), buyer_id, city, state, now,
            provenance, linked_campaign,
        ))
    return rows


def _import_mailing_fields(row: dict) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Resolve a buyer CSV row's mailing location without ever matching on it."""
    explicit_mailing = row.get("mailing_address")
    raw_address = explicit_mailing if explicit_mailing is not None else row.get("address")
    city_in = row.get("mailing_city")
    if city_in is None:
        city_in = row.get("city")
    state_in = row.get("mailing_state")
    if state_in is None:
        state_in = row.get("state")
    zip_in = row.get("mailing_zip")
    if zip_in is None:
        zip_in = row.get("zip") or row.get("zip_code")
    return parse_mailing_address(raw_address, city_in, state_in, zip_in)


def _import_observed_location(
    row: dict,
    organization_id: Optional[str],
    intelligence: Optional[dict],
    now: str,
) -> Optional[dict]:
    """Extract an explicitly confirmed transaction/property location from a CSV row.

    Only dedicated transaction/property columns are considered; mailing
    columns are deliberately ignored so an out-of-state mailing address can
    never masquerade as observed investment activity.
    """
    obs_address = (
        row.get("property_address")
        or row.get("transaction_address")
        or row.get("last_transaction_address")
    )
    obs_city_in = (
        row.get("property_city")
        or row.get("transaction_city")
        or row.get("last_transaction_city")
    )
    obs_state_in = (
        row.get("property_state")
        or row.get("transaction_state")
        or row.get("last_transaction_state")
    )
    obs_zip_in = (
        row.get("property_zip")
        or row.get("transaction_zip")
        or row.get("last_transaction_zip")
    )
    if not any((obs_address, obs_city_in, obs_state_in, obs_zip_in)):
        return None
    city, state, postal = parse_location(
        address=obs_address, city=obs_city_in, state=obs_state_in, zip_code=obs_zip_in
    )
    if not state:
        return None
    county = (intelligence or {}).get("county") or row.get("county") or row.get("property_county")
    observed_at = (
        (intelligence or {}).get("last_transaction_date")
        or row.get("last_transaction_date")
        or row.get("transaction_date")
    )
    source = (intelligence or {}).get("provider") or row.get("lead_source") or "import"
    address_text = str(obs_address).strip() if obs_address is not None and str(obs_address).strip() else None
    return {
        "city": city,
        "state": state,
        "postal_code": postal,
        "address": address_text,
        "county": str(county).strip() if county else None,
        "observed_at": str(observed_at).strip() if observed_at else None,
        "source": str(source).strip().lower() or "import",
        "source_detail": "buyer_import_transaction_location",
        "provenance": MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
    }


def _observation_insert_row(
    buyer_id: str,
    organization_id: Optional[str],
    observation: dict,
    now: str,
) -> tuple:
    return (
        str(uuid.uuid4()),
        buyer_id,
        organization_id,
        observation.get("city"),
        observation["state"],
        observation.get("postal_code"),
        observation.get("address"),
        observation.get("county"),
        observation.get("observed_at"),
        observation.get("source") or "import",
        observation.get("source_detail"),
        observation.get("provenance") or MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
        now,
    )


def _observation_key(observation: dict) -> tuple:
    return (
        (observation.get("city") or "").lower(),
        (observation.get("state") or "").upper(),
        (observation.get("address") or "").strip().lower(),
        (observation.get("observed_at") or "").strip(),
    )


BUYER_MARKET_INSERT_SQL = """
INSERT INTO buyer_markets (
    id, buyer_id, city, state, created_at, provenance, campaign_list_id
) VALUES ($1, $2, $3, $4, $5, $6, $7)
"""

MARKET_OBSERVATION_INSERT_SQL = """
INSERT INTO buyer_market_observations (
    id, buyer_id, organization_id, city, state, postal_code, address,
    county, observed_at, source, source_detail, provenance, created_at, updated_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13
)
"""


class BuyerEmailTakenError(Exception):
    """Raised when creating/restoring a buyer whose email is already active."""


class BuyerLeadIncompleteError(Exception):
    """Raised when a prospect lead lacks the fields a buyer requires."""

    def __init__(self, missing: list[str]):
        self.missing = missing
        super().__init__("Missing: " + ", ".join(missing))


class BuyerBlastStateError(Exception):
    """Raised when a blast cannot move through the approval state machine."""


class BuyerDistributionValidationError(Exception):
    """Raised when buyer-facing distribution input is incomplete/invalid."""


class BuyerListInvalidError(Exception):
    """Raised when a dialer disposition targets a non-buyer list."""


class BuyerVerificationRequiredError(Exception):
    """Raised when a generic update tries to establish verified status.

    Verification is only permitted through the explicit authorized
    verification endpoint (Task 1.1 requirement 14).
    """


class BuyerRepresentativeInvalidError(Exception):
    """Raised when assigned_representative_id is not an active operator."""


class BuyerProfileFieldInvalidError(Exception):
    """Raised when a structured profile field carries an unsupported value."""


class BuyerBuyBoxValidationError(Exception):
    """Raised when buy box criteria violate value or min/max relationships."""


class BuyerBuyBoxStateError(Exception):
    """Raised when a buy box lifecycle transition is not permitted."""


class BuyerService:
    def __init__(
        self,
        db: asyncpg.Connection,
        background_tasks: Optional[BackgroundTasks] = None,
    ):
        self.db = db
        self.background_tasks = background_tasks
        # Reuse the shared TwilioService singleton for off-path recording
        # purges during permanent trash deletion (mirrors leads/agents).
        self.twilio_svc = get_twilio_service()

    # ==========================================================================
    # BUYER CRUD
    # ==========================================================================

    async def _mark_qualified(
        self, buyer_id: str, qualification_source: str, now: str
    ) -> None:
        """Stamp the first explicit qualification event; never overwrite it."""
        await self.db.execute(
            """
            UPDATE buyers
            SET qualified_at = COALESCE(NULLIF(qualified_at, ''), $1),
                qualification_source = COALESCE(qualification_source, $2)
            WHERE id = $3 AND deleted_at IS NULL
              AND NULLIF(qualified_at, '') IS NULL
            """,
            now, qualification_source, buyer_id,
        )

    async def _get_strategies_for_buyers(
        self, buyer_ids: list[str]
    ) -> dict[str, list[str]]:
        """Load active investment strategies keyed by buyer id (canonical order)."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT buyer_id, strategy
            FROM buyer_investment_strategies
            WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL
            """,
            buyer_ids,
        )
        raw: dict[str, set[str]] = {}
        for row in rows:
            record = dict(row)
            raw.setdefault(record["buyer_id"], set()).add(record["strategy"])
        return {
            buyer_id: [s for s in VALID_INVESTMENT_STRATEGIES if s in values]
            for buyer_id, values in raw.items()
        }

    async def _get_funding_methods_for_buyers(
        self, buyer_ids: list[str]
    ) -> dict[str, list[str]]:
        """Load active funding methods keyed by buyer id (canonical order)."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT buyer_id, method
            FROM buyer_funding_methods
            WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL
            """,
            buyer_ids,
        )
        raw: dict[str, set[str]] = {}
        for row in rows:
            record = dict(row)
            raw.setdefault(record["buyer_id"], set()).add(record["method"])
        return {
            buyer_id: [m for m in VALID_FUNDING_METHODS if m in values]
            for buyer_id, values in raw.items()
        }

    async def _get_representative_names(
        self, representative_ids: list[str]
    ) -> dict[str, str]:
        """Resolve assigned relationship-representative ids to display names."""
        ids = [rid for rid in representative_ids if rid]
        if not ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id, username, first_name, last_name
            FROM operators
            WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL
            """,
            ids,
        )
        names: dict[str, str] = {}
        for row in rows:
            record = dict(row)
            full = (
                f"{record.get('first_name') or ''} {record.get('last_name') or ''}".strip()
            )
            names[record["id"]] = full or record.get("username") or "Unknown"
        return names

    async def _attach_profile_fields(self, buyers: list[dict]) -> None:
        """Hydrate structured profile/qualification fields on buyer rows.

        Missing keys default to the explicit unknown values ('unqualified',
        'unknown', empty lists) so existing buyer rows stay readable without
        re-entry.
        """
        if not buyers:
            return
        buyer_ids = [b["id"] for b in buyers if b.get("id")]
        strategies = await self._get_strategies_for_buyers(buyer_ids)
        funding = await self._get_funding_methods_for_buyers(buyer_ids)
        rep_ids = [
            b.get("assigned_representative_id")
            for b in buyers
            if b.get("assigned_representative_id")
        ]
        notes_ids = [
            b.get("notes_updated_by_operator_id")
            for b in buyers
            if b.get("notes_updated_by_operator_id")
        ]
        rep_names = await self._get_representative_names(rep_ids + notes_ids)
        for buyer in buyers:
            buyer_id = buyer.get("id")
            raw_q_status = str(buyer.get("qualification_status") or "").strip().lower()
            if not raw_q_status:
                # Defensive legacy fallback for rows predating migration 084:
                # Phase 0 qualified_at is the only qualification evidence.
                raw_q_status = (
                    BUYER_QUALIFICATION_QUALIFIED
                    if str(buyer.get("qualified_at") or "").strip()
                    else BUYER_QUALIFICATION_UNQUALIFIED
                )
            buyer["qualification_status"] = (
                raw_q_status
                if raw_q_status in VALID_QUALIFICATION_STATUSES
                else BUYER_QUALIFICATION_UNQUALIFIED
            )
            availability = str(buyer.get("purchasing_availability") or "").strip().lower()
            buyer["purchasing_availability"] = (
                availability
                if availability in VALID_PURCHASING_AVAILABILITIES
                else BUYER_AVAILABILITY_UNKNOWN
            )
            pof = str(buyer.get("proof_of_funds_status") or "").strip().lower()
            buyer["proof_of_funds_status"] = (
                pof if pof in VALID_PROOF_OF_FUNDS_STATUSES else BUYER_PROOF_OF_FUNDS_UNKNOWN
            )
            buyer["investment_strategies"] = strategies.get(buyer_id, [])
            buyer["funding_methods"] = funding.get(buyer_id, [])
            rep_id = buyer.get("assigned_representative_id")
            rep_name = rep_names.get(rep_id) if rep_id else None
            buyer["assigned_representative_name"] = rep_name
            buyer["owner_operator_id"] = rep_id
            buyer["owner_name"] = rep_name
            notes_id = buyer.get("notes_updated_by_operator_id")
            buyer["notes_updated_by_name"] = rep_names.get(notes_id) if notes_id else None

    async def _record_qualification_history(
        self,
        buyer_id: str,
        organization_id: Optional[str],
        actor_operator_id: Optional[str],
        actor_username: Optional[str],
        action: str,
        changes: dict,
        *,
        note: Optional[str] = None,
        created_at: Optional[str] = None,
    ) -> None:
        """Append an immutable audit row for a relationship/qualification change."""
        if not changes:
            return
        now = created_at or datetime.now(timezone.utc).isoformat()
        await self.db.execute(
            """
            INSERT INTO buyer_qualification_history (
                id, buyer_id, organization_id, actor_operator_id, actor_username,
                action, changes, summary, note, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            """,
            str(uuid.uuid4()),
            buyer_id,
            organization_id,
            actor_operator_id,
            actor_username,
            action,
            json.dumps(changes, sort_keys=True, default=str),
            _history_summary(action, changes),
            note,
            now,
        )

    async def _validate_representative(
        self, representative_id: str, organization_id: Optional[str]
    ) -> None:
        """Ensure the assigned representative is an active operator in scope."""
        row = await self.db.fetchrow(
            """
            SELECT id, organization_id
            FROM operators
            WHERE id = $1 AND deleted_at IS NULL AND is_active = 1
            """,
            representative_id,
        )
        if row is None:
            raise BuyerRepresentativeInvalidError(representative_id)
        row_org = dict(row).get("organization_id")
        if organization_id and row_org not in (None, organization_id):
            raise BuyerRepresentativeInvalidError(representative_id)

    async def _sync_investment_strategies(
        self,
        buyer_id: str,
        organization_id: Optional[str],
        strategies: list[str],
        now: str,
    ) -> None:
        """Replace a buyer's active strategy set using soft-delete + insert."""
        rows = await self.db.fetch(
            """
            SELECT strategy
            FROM buyer_investment_strategies
            WHERE buyer_id = $1 AND deleted_at IS NULL
            """,
            buyer_id,
        )
        existing = {dict(row).get("strategy") for row in rows}
        removed = sorted(existing - set(strategies))
        if removed:
            await self.db.execute(
                """
                UPDATE buyer_investment_strategies
                SET deleted_at = $1, updated_at = $1
                WHERE buyer_id = $2 AND strategy = ANY($3::TEXT[])
                  AND deleted_at IS NULL
                """,
                now,
                buyer_id,
                removed,
            )
        for strategy in strategies:
            if strategy in existing:
                continue
            await self.db.execute(
                """
                INSERT INTO buyer_investment_strategies (
                    id, organization_id, buyer_id, strategy, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $5)
                """,
                str(uuid.uuid4()),
                organization_id,
                buyer_id,
                strategy,
                now,
            )

    async def _sync_funding_methods(
        self,
        buyer_id: str,
        organization_id: Optional[str],
        methods: list[str],
        now: str,
    ) -> None:
        """Replace a buyer's active funding-method set using soft-delete + insert."""
        rows = await self.db.fetch(
            """
            SELECT method
            FROM buyer_funding_methods
            WHERE buyer_id = $1 AND deleted_at IS NULL
            """,
            buyer_id,
        )
        existing = {dict(row).get("method") for row in rows}
        removed = sorted(existing - set(methods))
        if removed:
            await self.db.execute(
                """
                UPDATE buyer_funding_methods
                SET deleted_at = $1, updated_at = $1
                WHERE buyer_id = $2 AND method = ANY($3::TEXT[])
                  AND deleted_at IS NULL
                """,
                now,
                buyer_id,
                removed,
            )
        for method in methods:
            if method in existing:
                continue
            await self.db.execute(
                """
                INSERT INTO buyer_funding_methods (
                    id, organization_id, buyer_id, method, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $5)
                """,
                str(uuid.uuid4()),
                organization_id,
                buyer_id,
                method,
                now,
            )

    async def list_representatives(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """Active operators eligible as relationship representatives (buyer scope)."""
        if organization_id:
            rows = await self.db.fetch(
                """
                SELECT id, username, first_name, last_name, role
                FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                  AND organization_id = $1
                """,
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT id, username, first_name, last_name, role
                FROM operators
                WHERE deleted_at IS NULL AND is_active = 1
                """
            )
        reps = []
        for row in rows:
            record = dict(row)
            full = (
                f"{record.get('first_name') or ''} {record.get('last_name') or ''}".strip()
            )
            reps.append(
                {
                    "id": record["id"],
                    "display_name": full or record.get("username") or "Unknown",
                    "username": record.get("username") or "",
                    "role": record.get("role") or "employee",
                }
            )
        reps.sort(key=lambda r: r["display_name"].lower())
        return reps

    # ── Relationship ownership (buyers reuse assigned_representative_id) ───
    async def update_buyer_ownership(
        self,
        buyer_id: str,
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
        """Assign, reassign, or remove a buyer's relationship owner."""
        existing = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if existing is None:
            return None
        await apply_ownership_change(
            self.db,
            entity_type=ENTITY_BUYER,
            entity_id=buyer_id,
            organization_id=organization_id or existing.get("organization_id"),
            current_owner_operator_id=existing.get("assigned_representative_id"),
            new_owner_operator_id=new_owner_operator_id,
            actor_operator_id=actor_operator_id,
            actor_role=actor_role,
            scoped_operator_ids=scoped_operator_ids,
            trigger_source=trigger_source,
            reason=reason,
            operation_id=operation_id,
        )
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def bulk_update_buyer_ownership(
        self,
        buyer_ids: list[str],
        new_owner_operator_id: Optional[str],
        *,
        actor_operator_id: Optional[str],
        actor_role: Optional[str],
        organization_id: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
        trigger_source: str = "bulk_manual",
        reason: Optional[str] = None,
    ) -> dict:
        """Bulk ownership update with the same role/scope gate per buyer."""
        operation_id = str(uuid.uuid4())
        updated_ids: list[str] = []
        for buyer_id in buyer_ids:
            existing = await self.get_buyer_by_id(
                buyer_id, organization_id=organization_id
            )
            if existing is None:
                continue
            result = await apply_ownership_change(
                self.db,
                entity_type=ENTITY_BUYER,
                entity_id=buyer_id,
                organization_id=organization_id or existing.get("organization_id"),
                current_owner_operator_id=existing.get("assigned_representative_id"),
                new_owner_operator_id=new_owner_operator_id,
                actor_operator_id=actor_operator_id,
                actor_role=actor_role,
                scoped_operator_ids=scoped_operator_ids,
                trigger_source=trigger_source,
                reason=reason,
                operation_id=operation_id,
            )
            if result.get("changed"):
                updated_ids.append(buyer_id)
        return {
            "updated": len(updated_ids),
            "entity_ids": updated_ids,
            "operation_id": operation_id,
        }

    async def get_buyer_ownership_history(
        self,
        buyer_id: str,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        """Ownership audit trail for a buyer."""
        existing = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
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
            WHERE h.entity_type = 'buyer' AND h.entity_id = $1
            ORDER BY h.created_at DESC, h.id DESC
            LIMIT 200
            """,
            buyer_id,
        )
        return [dict(row) for row in rows]

    async def get_buyer_qualification_history(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[list[dict]]:
        """Auditable qualification/profile change history for one buyer."""
        org_clause = ""
        params: list = [buyer_id]
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$2')}"
            params.append(organization_id)
        exists = await self.db.fetchrow(
            f"SELECT id FROM buyers WHERE id = $1 AND deleted_at IS NULL{org_clause}",
            *params,
        )
        if exists is None:
            return None
        rows = await self.db.fetch(
            """
            SELECT h.id, h.buyer_id, h.organization_id, h.actor_operator_id,
                   h.actor_username, h.action, h.changes, h.summary, h.note,
                   h.created_at,
                   TRIM(COALESCE(o.first_name, '') || ' ' || COALESCE(o.last_name, ''))
                       AS actor_display_name
            FROM buyer_qualification_history h
            LEFT JOIN operators o
              ON o.id = h.actor_operator_id AND o.deleted_at IS NULL
            WHERE h.buyer_id = $1
            ORDER BY h.created_at DESC, h.id DESC
            LIMIT 200
            """,
            buyer_id,
        )
        history: list[dict] = []
        for row in rows:
            record = dict(row)
            record["changes"] = _metadata_dict(record.get("changes")) or {}
            display = (record.get("actor_display_name") or "").strip()
            record["actor_display_name"] = display or record.get("actor_username")
            history.append(record)
        return history

    async def verify_buyer(
        self,
        buyer_id: str,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
        note: Optional[str] = None,
    ) -> Optional[dict]:
        """Explicit authorized verification: marks qualification + proof of funds verified.

        Never invoked by vendor imports or generic PATCH; appends an auditable
        history row with the responsible operator.
        """
        buyer = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if buyer is None:
            return None
        now = datetime.now(timezone.utc).isoformat()
        today = now[:10]
        old_status = buyer.get("qualification_status") or BUYER_QUALIFICATION_UNQUALIFIED
        old_pof = buyer.get("proof_of_funds_status") or BUYER_PROOF_OF_FUNDS_UNKNOWN
        old_verified_at = buyer.get("proof_of_funds_verified_at")
        old_last_qual = buyer.get("last_qualification_date")

        params: list = [
            BUYER_QUALIFICATION_VERIFIED,
            BUYER_PROOF_OF_FUNDS_VERIFIED,
            now,
            today,
            now,
            BUYER_QUALIFICATION_VERIFICATION,
            buyer_id,
        ]
        org_clause = ""
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$8')}"
            params.append(organization_id)
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
        status = await self.db.execute(
            f"""
            UPDATE buyers
            SET qualification_status = $1,
                proof_of_funds_status = $2,
                proof_of_funds_verified_at = $3,
                last_qualification_date = $4,
                qualified_at = COALESCE(NULLIF(qualified_at, ''), $5),
                qualification_source = COALESCE(qualification_source, $6),
                updated_at = $3
            WHERE id = $7 AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        if int(status.split()[-1]) == 0:
            return None

        changes: dict = {}
        if old_status != BUYER_QUALIFICATION_VERIFIED:
            changes["qualification_status"] = {
                "from": old_status,
                "to": BUYER_QUALIFICATION_VERIFIED,
            }
        if old_pof != BUYER_PROOF_OF_FUNDS_VERIFIED:
            changes["proof_of_funds_status"] = {
                "from": old_pof,
                "to": BUYER_PROOF_OF_FUNDS_VERIFIED,
            }
        changes["proof_of_funds_verified_at"] = {"from": old_verified_at, "to": now}
        if old_last_qual != today:
            changes["last_qualification_date"] = {"from": old_last_qual, "to": today}
        await self._record_qualification_history(
            buyer_id,
            organization_id or buyer.get("organization_id"),
            actor_operator_id,
            actor_username,
            BUYER_HISTORY_VERIFICATION_RECORDED,
            changes,
            note=note,
            created_at=now,
        )
        # Phase 1: verification/qualification is independent of relationship
        # ownership and maintenance; it must not establish ownership.
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    # ── Relationship lifecycle (Phase 1) ────────────────────────────────
    async def update_buyer_relationship(
        self,
        buyer_id: str,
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
        existing = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if existing is None:
            return None
        await apply_relationship_status_change(
            self.db,
            entity_type=ENTITY_BUYER,
            entity_id=buyer_id,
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
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def record_buyer_meaningful_interaction(
        self,
        buyer_id: str,
        *,
        notes: Optional[str] = None,
        call_sid: Optional[str] = None,
        sms_message_id: Optional[str] = None,
        source_type: Optional[str] = None,
        source_id: Optional[str] = None,
        occurred_at: Optional[str] = None,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        existing = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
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
            entity_type=ENTITY_BUYER,
            entity_id=buyer_id,
            organization_id=organization_id or existing.get("organization_id"),
            source_type=resolved_source_type,
            source_id=resolved_source_id,
            notes=notes,
            logged_by_operator_id=actor_operator_id,
            occurred_at=occurred_at,
        )
        if result.get("inserted") and notes:
            await self.db.execute(
                """
                UPDATE buyers
                SET notes = CASE
                    WHEN notes IS NULL OR notes = '' THEN $1
                    ELSE notes || E'\n' || $1
                END,
                updated_at = $2
                WHERE id = $3
                """,
                f"[Conversation logged] {notes}",
                now,
                buyer_id,
            )
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def get_buyer_relationship_history(
        self,
        buyer_id: str,
        *,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        existing = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if existing is None:
            return None
        return await get_relationship_status_history(
            self.db,
            entity_type=ENTITY_BUYER,
            entity_id=buyer_id,
            organization_id=organization_id,
        )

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
        list_id: Optional[str] = None,
        mailing_address: Optional[str] = None,
        mailing_city: Optional[str] = None,
        mailing_state: Optional[str] = None,
        mailing_zip: Optional[str] = None,
        acquired_by_operator_id: Optional[str] = None,
        acquisition_method: Optional[str] = None,
        acquisition_source: Optional[str] = None,
        acquisition_evidence_key: Optional[str] = None,
        referring_operator_id: Optional[str] = None,
        referring_external: Optional[str] = None,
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
        # Phase 1: relationship status (Cold by default) is independent of
        # dialer queue membership; new contacts no longer auto-land in the
        # Active Relationships system list. Callers may still pass list_id.
        # A manual buyer with a Facebook profile is a distinct 'facebook'
        # source; every other source (signup/dialer) is left untouched.
        if source == "manual" and facebook_url:
            source = "facebook"
        mailing_address, mailing_city, mailing_state, mailing_zip = parse_mailing_address(
            mailing_address, mailing_city, mailing_state, mailing_zip
        )
        market_provenance = _default_market_provenance(source)
        # Explicit qualification paths stamp qualified_at at creation. CSV
        # imports never come through create_buyer (they use
        # _import_buyers_with_conn) and stay unqualified; this guard keeps any
        # direct caller that passes source='import' unqualified too.
        qualifies_now = source in BUYER_QUALIFYING_SOURCES
        qualified_at = now if qualifies_now else None
        qualification_source = source if qualifies_now else None
        # New structured status: explicit creation paths start as qualified,
        # imported contacts stay unqualified. Verification is never automatic.
        qualification_status = (
            BUYER_QUALIFICATION_QUALIFIED
            if qualifies_now
            else BUYER_QUALIFICATION_UNQUALIFIED
        )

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
                    list_id = $9,
                    origin_lead_id = COALESCE($10, origin_lead_id),
                    origin_lead_source = COALESCE($11, origin_lead_source),
                    qualified_at = COALESCE(NULLIF(qualified_at, ''), $12),
                    qualification_source = COALESCE(qualification_source, $13),
                    qualification_status = CASE
                        WHEN $12 IS NOT NULL AND qualification_status = 'unqualified'
                        THEN 'qualified' ELSE qualification_status END,
                    mailing_address = $14, mailing_city = $15,
                    mailing_state = $16, mailing_zip = $17,
                    deleted_at = NULL
                WHERE id = $18
                """,
                full_name, phone, email, source, buyer_type, nationwide_flag,
                now, facebook_url, list_id,
                origin_lead_id, origin_lead_source,
                qualified_at, qualification_source,
                mailing_address, mailing_city, mailing_state, mailing_zip,
                buyer_id,
            )
            await self.db.execute(
                "DELETE FROM buyer_markets WHERE buyer_id = $1", buyer_id
            )
            market_rows = _market_insert_rows(
                buyer_id, markets, now, default_provenance=market_provenance
            )
            if market_rows:
                # O-20: one executemany for the whole market set.
                await self.db.executemany(BUYER_MARKET_INSERT_SQL, market_rows)
        else:
            buyer_id = str(uuid.uuid4())
            # Acquire a connection from the pool
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        INSERT INTO buyers (
                            id, organization_id, full_name, phone, email,
                            source, buyer_type, is_nationwide, list_id,
                            created_at, updated_at, facebook_url,
                            origin_lead_id, origin_lead_source,
                            mailing_address, mailing_city, mailing_state, mailing_zip,
                            qualified_at, qualification_source, qualification_status
                        ) VALUES (
                            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10,
                            $11, $12, $13, $14, $15, $16, $17,
                            $18, $19, $20
                        )
                        """,
                        buyer_id, organization_id, full_name, phone,
                        email, source, buyer_type,
                        nationwide_flag, list_id, now, facebook_url,
                        origin_lead_id, origin_lead_source,
                        mailing_address, mailing_city, mailing_state, mailing_zip,
                        qualified_at, qualification_source, qualification_status,
                    )
                    market_rows = _market_insert_rows(
                        buyer_id, markets, now, default_provenance=market_provenance
                    )
                    if market_rows:
                        # O-20: one executemany for the whole market set.
                        await conn.executemany(BUYER_MARKET_INSERT_SQL, market_rows)

        # Durable acquisition attribution + durable campaign membership.
        resolved_method = acquisition_method
        resolved_source = acquisition_source
        if resolved_method is None:
            if source == "public_form":
                resolved_method, resolved_source = (
                    ACQUISITION_WEBSITE_REGISTRATION,
                    resolved_source or "Driven By Assets",
                )
            elif source == "manual":
                resolved_method = ACQUISITION_MANUAL_ENTRY
            elif source == "facebook":
                resolved_method, resolved_source = ACQUISITION_INBOUND, "Facebook"
            elif source == "dialer":
                resolved_method = ACQUISITION_PROSPECT_CONVERSION
                resolved_source = resolved_source or origin_lead_source
            elif source == "import":
                resolved_method = ACQUISITION_CSV_IMPORT
                resolved_source = resolved_source or origin_lead_source
            else:
                resolved_method = ACQUISITION_UNKNOWN
        try:
            await record_original_acquisition(
                self.db,
                entity_type=ENTITY_BUYER,
                entity_id=buyer_id,
                organization_id=organization_id,
                method=resolved_method,
                source=resolved_source,
                acquired_by_operator_id=acquired_by_operator_id,
                acquired_at=now,
                referring_operator_id=referring_operator_id,
                referring_external=referring_external,
                evidence_key=acquisition_evidence_key,
            )
            await add_membership_for_list_if_durable(
                self.db,
                entity_type=ENTITY_BUYER,
                entity_id=buyer_id,
                list_id=list_id,
                organization_id=organization_id,
                actor_operator_id=acquired_by_operator_id,
                origin="created",
            )
        except AttributeError:
            pass

        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def create_buyer_from_lead(
        self,
        lead_id: str,
        organization_id: Optional[str] = None,
        markets: Optional[list[dict]] = None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Upgrade a prospect lead into a buyer ("Qualify to Buyer").

        Contact resolution mirrors the dialer's contact model: prefer the
        promoted owner_name/owner_phone (set when a contact is verified or
        called), then fall back to the first potential_contacts entry (bulk
        imports store identity there). owner_email comes from the CSV Email
        column and is optional — a buyer-list prospect frequently has only a
        name and phone, and the upgrade must still succeed. Task 0.4: the lead
        address is stored as the buyer's mailing address only; it is NEVER
        promoted to an investment market from the address alone. Buyers without
        explicit investment-market evidence stay unclassified until markets are
        selected explicitly.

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
        lead_city = (lead.get("city") or "").strip() or None
        lead_state = (lead.get("state") or "").strip().upper() or None
        if not lead_city or not lead_state:
            lead_city, lead_state = parse_address_market(lead.get("address"))
        mailing_address, mailing_city, mailing_state, mailing_zip = parse_mailing_address(
            lead.get("address"), lead_city, lead_state, lead.get("zip") or lead.get("zip_code")
        )
        explicit_markets = normalize_market_selections(markets) if markets else []
        market_inputs = [
            {"city": city, "state": state} for city, state in explicit_markets
        ]

        try:
            buyer = await self.create_buyer(
                full_name, phone, email, market_inputs,
                source="dialer", organization_id=lead_org,
                # Phase 1: qualification from a prospect no longer implies
                # Active relationship status or Active Relationships list
                # membership; relationship status starts Cold until explicitly
                # established.
                list_id=None,
                # Preserve the acquisition source through the upgrade: the lead
                # row is soft-deleted below, so Analytics can only attribute the
                # qualified buyer if the origin is copied here (migration 061).
                origin_lead_id=lead_id,
                origin_lead_source=lead.get("lead_source"),
                mailing_address=mailing_address,
                mailing_city=mailing_city,
                mailing_state=mailing_state,
                mailing_zip=mailing_zip,
                acquired_by_operator_id=actor_operator_id,
                acquisition_method=ACQUISITION_PROSPECT_CONVERSION,
                acquisition_source=lead.get("acquisition_source") or lead.get("lead_source"),
                acquisition_evidence_key=f"prospect-conversion:{lead_id}",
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
            # Explicit "Qualify to Buyer" is a durable qualification event even
            # when the upgrade lands on an existing unqualified contact.
            if not buyer.get("qualified_at"):
                await self._mark_qualified(
                    buyer["id"],
                    "dialer",
                    datetime.now(timezone.utc).isoformat(),
                )
            refreshed = await self.get_buyer_by_id(
                buyer["id"], organization_id=lead_org
            )
            if refreshed is not None:
                buyer = refreshed

        # The upgrade moves the prospect out of the prospect pool (soft-delete;
        # the row is restorable from the trash page).
        from leads.service import LeadService

        await LeadService(self.db).soft_delete_lead(
            lead_id, organization_id=organization_id
        )

        # Phase 1: qualifying a prospect into a buyer does not establish
        # relationship ownership; ownership is explicit or relationship-driven.
        return buyer

    async def get_active_buyer_reference(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Fetch minimal active buyer identity for cross-domain event validation.

        Mirrors get_buyer_by_id visibility: soft-deleted buyers are unavailable
        (deleted_at IS NOT NULL -> None); shared-pool buyers (organization_id
        NULL) are visible to every organization. EventService uses this before
        attaching a buyer follow-up so scheduling can never attach an event to
        a deleted or out-of-organization buyer.
        """
        org_clause = ""
        params: list = [buyer_id]
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$2')}"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT id, organization_id
            FROM buyers
            WHERE id = $1 AND deleted_at IS NULL{org_clause}
            """,
            *params,
        )
        return dict(row) if row else None

    async def get_buyer_by_id(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Fetch one non-deleted buyer with their markets (org-scoped)."""
        org_clause = ""
        params: list = [buyer_id]
        if organization_id:
            # Shared-pool buyers (NULL org) are visible to every real org,
            # but hidden from the read-only demo tenant.
            org_clause = f" AND {shared_org_visibility_sql('$2')}"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            WITH call_stats AS (
                SELECT buyer_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND (COALESCE(business_outcome, '') IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact') OR (business_outcome IS NULL AND disposition = 'Answered'))
                       ) AS answered_count
                FROM call_logs
                WHERE buyer_id IS NOT NULL
                GROUP BY buyer_id
            )
            SELECT b.*,
                   cs.last_inbound_call_at,
                   COALESCE(cs.call_count, 0) AS call_count,
                   COALESCE(cs.answered_count, 0) AS answered_count
            FROM buyers b
            LEFT JOIN call_stats cs ON cs.buyer_id = b.id
            WHERE b.id = $1 AND b.deleted_at IS NULL{org_clause.replace('organization_id', 'b.organization_id')}
            """,
            *params,
        )
        if row is None:
            return None
        result = dict(row)
        result["markets"] = (await self._get_markets_for_buyers([buyer_id])).get(buyer_id, [])
        result["intelligence"] = (
            await self._get_intelligence_for_buyers([buyer_id])
        ).get(buyer_id, [])
        observations = await self._get_market_observations_for_buyers([buyer_id])
        _attach_market_observations([result], observations.get(buyer_id, []))
        await self._attach_profile_fields([result])
        rows = [result]
        try:
            await hydrate_relationship_state(
                self.db,
                entity_type=ENTITY_BUYER,
                organization_id=organization_id,
                rows=rows,
            )
            await attach_memberships(self.db, entity_type=ENTITY_BUYER, rows=rows)
        except AttributeError:
            pass
        result["meaningful_interactions"] = await list_meaningful_interactions(
            self.db, entity_type=ENTITY_BUYER, entity_id=buyer_id
        )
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
        """Load confirmed markets for many buyer ids in one query, keyed by buyer_id."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            "SELECT id, buyer_id, city, state, provenance, campaign_list_id, "
            "created_at FROM buyer_markets "
            "WHERE buyer_id = ANY($1::TEXT[]) ORDER BY state, city",
            buyer_ids,
        )
        grouped: dict[str, list[dict]] = {}
        for row in rows:
            record = dict(row)
            provenance = str(record.get("provenance") or "").strip().lower()
            if provenance not in VALID_MARKET_PROVENANCES:
                provenance = MARKET_PROVENANCE_LEGACY_INFERENCE
            record["provenance"] = provenance
            record.setdefault("campaign_list_id", None)
            record.setdefault("created_at", None)
            grouped.setdefault(record["buyer_id"], []).append(record)
        return grouped

    async def _get_market_observations_for_buyers(
        self, buyer_ids: list[str]
    ) -> dict[str, list[dict]]:
        """Load historically observed transaction locations, keyed by buyer_id."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id, buyer_id, organization_id, city, state, postal_code,
                   address, county, observed_at, source, source_detail, provenance
            FROM buyer_market_observations
            WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL
            ORDER BY observed_at DESC NULLS LAST, created_at DESC
            """,
            buyer_ids,
        )
        grouped: dict[str, list[dict]] = {}
        for row in rows:
            record = dict(row)
            record.setdefault("provenance", MARKET_PROVENANCE_HISTORICAL_TRANSACTION)
            grouped.setdefault(record["buyer_id"], []).append(record)
        return grouped

    async def _get_intelligence_for_buyers(
        self, buyer_ids: list[str]
    ) -> dict[str, list[dict]]:
        """Load vendor intelligence rows for many buyers in one query."""
        if not buyer_ids:
            return {}
        rows = await self.db.fetch(
            """
            SELECT id, buyer_id, organization_id, provider, source_buyer_type,
                   total_transactions, avg_sale_price_cents, properties_owned,
                   county, last_transaction_date, contact_name, source_profile_url,
                   source_metadata, first_imported_at, last_imported_at, import_count
            FROM buyer_intelligence
            WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL
            ORDER BY last_imported_at DESC, id DESC
            """,
            buyer_ids,
        )
        grouped: dict[str, list[dict]] = {}
        for row in rows:
            record = dict(row)
            record["source_metadata"] = _metadata_dict(record.get("source_metadata"))
            grouped.setdefault(record["buyer_id"], []).append(record)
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
        list_id: Optional[str] = None,
        queue_order: bool = False,
        min_transactions: Optional[int] = None,
        max_transactions: Optional[int] = None,
        min_properties_owned: Optional[int] = None,
        max_properties_owned: Optional[int] = None,
        min_avg_sale_price: Optional[float] = None,
        max_avg_sale_price: Optional[float] = None,
        sort_by: Optional[str] = None,
        sort_dir: Optional[str] = None,
        qualification_status: Optional[str] = None,
        purchasing_availability: Optional[str] = None,
        investment_strategy: Optional[str] = None,
        funding_method: Optional[str] = None,
        assigned_representative_id: Optional[str] = None,
        owner_filter: Optional[str] = None,
        relationship_status: Optional[str] = None,
        acquisition_method: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated active buyers, each with markets, intelligence and call stats.

        Optional filters (all ANDed):
        - `list_id`: campaign-list membership (Buyer dialer queues)
        - `search`: case-insensitive substring over name/phone/email
        - `buyer_type` / `source`: exact match
        - `market` ('City, STATE'): buyers whose markets contain that market.
          Whole-state markets (city NULL) match every city in the state, and
          nationwide buyers always match.
        - Investment intelligence bounds (`min_transactions`, `max_transactions`,
          `min_properties_owned`, `max_properties_owned`, `min_avg_sale_price`,
          `max_avg_sale_price`) match against the buyer's latest vendor
          observation; buyers with unknown (NULL) values do not match a bound.
        - `sort_by` whitelist: total_transactions | properties_owned |
          avg_sale_price, with `sort_dir` asc/desc (default desc, NULLS LAST).
        - Structured profile filters (`qualification_status`,
          `purchasing_availability`, `investment_strategy`, `funding_method`,
          `assigned_representative_id`) are independent of dialer queue
          membership and never mutate the buyer.

        The No-Answer queue uses the agent-style min-count floor so repeated
        passes terminate. The floor is computed inside the same market scope as
        the outer query: a market-filtered redial must not wait for other
        markets to drain their lower tiers.
        """
        page = max(1, page)
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        sort_column = INTELLIGENCE_SORT_COLUMNS.get(sort_by or "")
        intelligence_join_needed = sort_column is not None or any(
            value is not None for value in (
                min_transactions, max_transactions,
                min_properties_owned, max_properties_owned,
                min_avg_sale_price, max_avg_sale_price,
            )
        )
        from_sql = "FROM buyers"
        if intelligence_join_needed:
            from_sql += (
                " LEFT JOIN LATERAL ("
                "SELECT total_transactions, avg_sale_price_cents, properties_owned, "
                "last_imported_at FROM buyer_intelligence bi "
                "WHERE bi.buyer_id = buyers.id AND bi.deleted_at IS NULL "
                "ORDER BY bi.last_imported_at DESC, bi.id DESC LIMIT 1"
                ") li ON TRUE"
            )

        where_clauses = ["deleted_at IS NULL"]
        params: list = []
        param_idx = 1
        list_param_idx: Optional[int] = None
        org_param_idx: Optional[int] = None
        market_city_idx: Optional[int] = None
        market_state_idx: Optional[int] = None

        if organization_id:
            where_clauses.append(
                f"(${param_idx}::TEXT IS NULL OR organization_id = ${param_idx} "
                f"OR (organization_id IS NULL AND ${param_idx} <> '{DEMO_ORG_ID}'))"
            )
            org_param_idx = param_idx
            params.append(organization_id)
            param_idx += 1

        if list_id:
            from core.feature_flags import inventory_allocation_enabled, work_queues_enabled
            from db.system_lists import SYSTEM_LIST_IDS_SET
            from inventory.eligibility import available_sql

            phase3_inventory = (
                (inventory_allocation_enabled() or work_queues_enabled())
                and list_id not in SYSTEM_LIST_IDS_SET
            )
            membership_clause = membership_queue_condition("buyers", ENTITY_BUYER, f"${param_idx}")
            if phase3_inventory:
                membership_clause = f"({membership_clause} OR buyers.original_campaign_list_id = ${param_idx})"
            where_clauses.append(membership_clause)
            list_param_idx = param_idx
            params.append(list_id)
            param_idx += 1
            if phase3_inventory:
                where_clauses.append(available_sql("buyer", "buyers"))

        if relationship_status:
            try:
                rstatus = normalize_relationship_status(relationship_status)
            except ValueError:
                rstatus = None
            where_clauses.append(f"relationship_status = ${param_idx}")
            params.append(rstatus or str(relationship_status).strip())
            param_idx += 1

        if acquisition_method:
            if str(acquisition_method).strip().lower() == "directory":
                where_clauses.append("acquisition_method = 'directory_scrape'")
            else:
                where_clauses.append(f"acquisition_method = ${param_idx}")
                params.append(str(acquisition_method).strip().lower())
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

        # ── Structured investor profile filters (Task 1.1) ───────────────────
        if qualification_status:
            where_clauses.append(f"qualification_status = ${param_idx}")
            params.append(str(qualification_status).strip().lower())
            param_idx += 1

        if purchasing_availability:
            where_clauses.append(f"purchasing_availability = ${param_idx}")
            params.append(str(purchasing_availability).strip().lower())
            param_idx += 1

        if assigned_representative_id:
            where_clauses.append(f"assigned_representative_id = ${param_idx}")
            params.append(assigned_representative_id)
            param_idx += 1

        # Unified ownership filter (stored in assigned_representative_id).
        if owner_filter == "__unassigned__":
            where_clauses.append("assigned_representative_id IS NULL")
        elif owner_filter == "__inactive__":
            where_clauses.append(
                "assigned_representative_id IN (SELECT o.id FROM operators o "
                "WHERE (o.is_active = 0 OR o.deleted_at IS NOT NULL))"
            )
        elif owner_filter:
            where_clauses.append(f"assigned_representative_id = ${param_idx}")
            params.append(owner_filter)
            param_idx += 1

        if investment_strategy:
            where_clauses.append(
                "EXISTS (SELECT 1 FROM buyer_investment_strategies bis "
                f"WHERE bis.buyer_id = buyers.id AND bis.deleted_at IS NULL "
                f"AND bis.strategy = ${param_idx})"
            )
            params.append(str(investment_strategy).strip().lower())
            param_idx += 1

        if funding_method:
            where_clauses.append(
                "EXISTS (SELECT 1 FROM buyer_funding_methods bfm "
                f"WHERE bfm.buyer_id = buyers.id AND bfm.deleted_at IS NULL "
                f"AND bfm.method = ${param_idx})"
            )
            params.append(str(funding_method).strip().lower())
            param_idx += 1

        if market:
            # Shared geographic filter: "City, STATE" matches the buyer's
            # confirmed markets; whole-state markets (city NULL) match every
            # city in the state and nationwide buyers always match. Malformed
            # values match nothing rather than returning every row.
            parsed = parse_market_text(market)
            if not parsed or not parsed[0]:
                where_clauses.append("1 = 0")
            else:
                city, state = parsed
                market_city_idx = param_idx
                market_state_idx = param_idx + 1
                where_clauses.append(
                    buyer_market_exists_condition(
                        buyer_table="buyers",
                        market_alias="bm",
                        state_param=f"${market_state_idx}",
                        city_param=f"${market_city_idx}",
                    )
                )
                params.append(city)
                params.append(state)
                param_idx += 2

        # ── Investment intelligence numeric filters (latest observation) ─────
        if min_transactions is not None:
            where_clauses.append(f"li.total_transactions >= ${param_idx}")
            params.append(int(min_transactions))
            param_idx += 1
        if max_transactions is not None:
            where_clauses.append(f"li.total_transactions <= ${param_idx}")
            params.append(int(max_transactions))
            param_idx += 1
        if min_properties_owned is not None:
            where_clauses.append(f"li.properties_owned >= ${param_idx}")
            params.append(int(min_properties_owned))
            param_idx += 1
        if max_properties_owned is not None:
            where_clauses.append(f"li.properties_owned <= ${param_idx}")
            params.append(int(max_properties_owned))
            param_idx += 1
        if min_avg_sale_price is not None:
            min_cents = dollars_to_cents(min_avg_sale_price)
            where_clauses.append(f"li.avg_sale_price_cents >= ${param_idx}")
            params.append(int(round(min_cents)) if isinstance(min_cents, (int, float)) else 0)
            param_idx += 1
        if max_avg_sale_price is not None:
            max_cents = dollars_to_cents(max_avg_sale_price)
            where_clauses.append(f"li.avg_sale_price_cents <= ${param_idx}")
            params.append(int(round(max_cents)) if isinstance(max_cents, (int, float)) else 0)
            param_idx += 1

        # Min-count gate for the buyer No-Answer redial queue. Mirrors
        # AGENT_NO_ANSWER_LIST_ID, but the floor is scoped by market so a
        # market-filtered queue can drain and reopen independently.
        if (
            list_id == BUYER_NO_ANSWER_LIST_ID
            and list_param_idx is not None
        ):
            floor = (
                "SELECT MIN(b2.no_answer_count) FROM buyers b2 "
                f"WHERE b2.list_id = ${list_param_idx} AND b2.deleted_at IS NULL"
            )
            if org_param_idx is not None:
                floor += (
                    f" AND (b2.organization_id = ${org_param_idx} "
                    f"OR (b2.organization_id IS NULL AND ${org_param_idx} <> '{DEMO_ORG_ID}'))"
                )
            if market_city_idx is not None and market_state_idx is not None:
                floor += " AND " + buyer_market_exists_condition(
                    buyer_table="b2",
                    market_alias="bm2",
                    state_param=f"${market_state_idx}",
                    city_param=f"${market_city_idx}",
                )
            where_clauses.append(f"no_answer_count = ({floor})")

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(
            f"SELECT COUNT(*) {from_sql} WHERE {where_sql}", *params
        )

        # Ad-hoc global queues ask for queue_order=True: dial attempts stamp
        # last_contacted_at, so the default order would reshuffle the offset
        # window between pages. A created_at/id order is stable for paging.
        if sort_column:
            direction = "ASC" if (sort_dir or "").lower() == "asc" else "DESC"
            order_clause = f"{sort_column} {direction} NULLS LAST, created_at DESC, id ASC"
        elif queue_order:
            order_clause = "created_at ASC, id ASC"
        else:
            order_clause = (
                "last_contacted_at ASC NULLS LAST"
                if list_id == BUYER_NO_ANSWER_LIST_ID
                else "last_contacted_at DESC NULLS LAST, created_at DESC"
            )
        params.extend([per_page, offset])
        select_clause = "SELECT *" if not intelligence_join_needed else "SELECT buyers.*"
        rows = await self.db.fetch(
            f"{select_clause} {from_sql} WHERE {where_sql} "
            f"ORDER BY {order_clause} LIMIT ${param_idx} OFFSET ${param_idx + 1}",
            *params,
        )

        buyers = [dict(row) for row in rows]
        if buyers:
            buyer_ids = [b["id"] for b in buyers]
            markets = await self._get_markets_for_buyers(buyer_ids)
            intelligence = await self._get_intelligence_for_buyers(buyer_ids)
            observations = await self._get_market_observations_for_buyers(buyer_ids)
            stats_rows = await self.db.fetch(
                """
                SELECT buyer_id,
                       MAX(created_at) FILTER (WHERE direction = 'inbound') AS last_inbound_call_at,
                       COUNT(*) FILTER (WHERE direction = 'outbound') AS call_count,
                       COUNT(*) FILTER (
                           WHERE direction = 'outbound' AND (COALESCE(business_outcome, '') IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact') OR (business_outcome IS NULL AND disposition = 'Answered'))
                       ) AS answered_count
                FROM call_logs
                WHERE buyer_id = ANY($1::TEXT[])
                GROUP BY buyer_id
                """,
                buyer_ids,
            )
            stats = {row["buyer_id"]: dict(row) for row in stats_rows}
            _attach_market_observations(
                buyers,
                [
                    {**obs, "buyer_id": buyer_id}
                    for buyer_id, obs_list in observations.items()
                    for obs in obs_list
                ],
            )
            for buyer in buyers:
                buyer["markets"] = markets.get(buyer["id"], [])
                buyer["intelligence"] = intelligence.get(buyer["id"], [])
                buyer_stats = stats.get(buyer["id"], {})
                buyer["last_inbound_call_at"] = buyer_stats.get("last_inbound_call_at")
                buyer["call_count"] = buyer_stats.get("call_count", 0)
                buyer["answered_count"] = buyer_stats.get("answered_count", 0)
            await self._attach_profile_fields(buyers)
            try:
                await hydrate_relationship_state(
                    self.db,
                    entity_type=ENTITY_BUYER,
                    organization_id=organization_id,
                    rows=buyers,
                )
                await attach_memberships(self.db, entity_type=ENTITY_BUYER, rows=buyers)
            except AttributeError:
                pass
        return buyers, total or 0

    async def update_buyer(
        self,
        buyer_id: str,
        fields: dict,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
        actor_role: Optional[str] = None,
        scoped_operator_ids: Optional[list[str]] = None,
    ) -> Optional[dict]:
        """
        Update a buyer's contact/relationship fields and optionally replace
        their markets (when `markets` is present in fields). Org-scoped.

        Structured qualification/relationship changes are recorded in the
        auditable buyer_qualification_history with the responsible operator.
        `verified` status is rejected here — use verify_buyer() (explicit
        authorized action) instead.
        """
        buyer = await self.get_buyer_by_id(buyer_id, organization_id=organization_id)
        if buyer is None:
            return None

        fields = dict(fields)
        requested_status = (
            str(fields.get("qualification_status") or "").strip().lower()
            if fields.get("qualification_status") is not None
            else ""
        )
        requested_pof = (
            str(fields.get("proof_of_funds_status") or "").strip().lower()
            if fields.get("proof_of_funds_status") is not None
            else ""
        )
        if (
            requested_status == BUYER_QUALIFICATION_VERIFIED
            or requested_pof == BUYER_PROOF_OF_FUNDS_VERIFIED
        ):
            raise BuyerVerificationRequiredError(
                "Verification requires the explicit authorized verification action."
            )

        # Required status fields cannot be cleared with null/blank.
        for required_key in (
            "qualification_status", "purchasing_availability", "proof_of_funds_status",
        ):
            if required_key in fields and fields[required_key] is None:
                fields.pop(required_key)

        # Multi-select fields are synced in their join tables after the UPDATE.
        strategy_values: Optional[list[str]] = None
        if "investment_strategies" in fields:
            strategy_values = _clean_enum_list_value(
                fields["investment_strategies"],
                VALID_INVESTMENT_STRATEGIES,
                "investment_strategies",
            )
            fields["investment_strategies"] = strategy_values
        funding_values: Optional[list[str]] = None
        if "funding_methods" in fields:
            funding_values = _clean_enum_list_value(
                fields["funding_methods"], VALID_FUNDING_METHODS, "funding_methods"
            )
            fields["funding_methods"] = funding_values

        if "assigned_representative_id" in fields:
            representative_id = _clean_optional_text(
                fields["assigned_representative_id"], 200
            )
            fields["assigned_representative_id"] = representative_id
            if representative_id:
                await self._validate_representative(representative_id, organization_id)
            current_owner = buyer.get("assigned_representative_id")
            if actor_role is not None and representative_id != current_owner:
                assert_can_change_ownership(
                    actor_role=actor_role,
                    actor_operator_id=actor_operator_id,
                    current_owner_operator_id=current_owner,
                    new_owner_operator_id=representative_id,
                    scoped_operator_ids=scoped_operator_ids,
                )

        # Active buyers must keep unique emails when edited (create_buyer
        # enforces the same rule). The DB UNIQUE constraint is the backstop.
        if fields.get("email"):
            conflict = await self.db.fetchrow(
                """
                SELECT id FROM buyers
                WHERE LOWER(email) = LOWER($1)
                  AND deleted_at IS NULL
                  AND id <> $2
                """,
                fields["email"],
                buyer_id,
            )
            if conflict is not None:
                raise BuyerEmailTakenError(fields["email"])

        now = datetime.now(timezone.utc).isoformat()
        today = now[:10]
        new_status = fields.get("qualification_status")
        if new_status in (BUYER_QUALIFICATION_QUALIFIED, BUYER_QUALIFICATION_VERIFIED):
            if not fields.get("last_qualification_date") and (
                new_status != buyer.get("qualification_status")
                or not buyer.get("last_qualification_date")
            ):
                fields["last_qualification_date"] = today

        clear_pof_verified = False
        if "proof_of_funds_status" in fields:
            if fields["proof_of_funds_status"] != BUYER_PROOF_OF_FUNDS_VERIFIED and (
                buyer.get("proof_of_funds_status") == BUYER_PROOF_OF_FUNDS_VERIFIED
                or buyer.get("proof_of_funds_verified_at")
            ):
                clear_pof_verified = True

        set_clauses = []
        params: list = []
        param_idx = 1

        # Ownership changes are applied through the shared ownership service
        # after the generic UPDATE (reason required for transfer/removal);
        # it is excluded from the generic column whitelist.
        requested_owner_change = (
            "assigned_representative_id" in fields
            and _clean_optional_text(
                fields.get("assigned_representative_id"), 200
            )
            != buyer.get("assigned_representative_id")
        )

        for key in (
            "full_name", "phone", "email", "buyer_type", "is_nationwide",
            "facebook_url", "notes", "mailing_address", "mailing_city",
            "mailing_state", "mailing_zip",
            "company_name", "primary_decision_maker",
            "preferred_communication_method",
            "typical_closing_timeframe", "purchase_frequency",
            "last_confirmed_acquisition_date", "last_qualification_date",
            "expected_capital_availability_date", "proof_of_funds_status",
            "qualification_notes", "status_reason",
            "qualification_status", "purchasing_availability",
        ):
            if key not in fields:
                continue
            value = fields[key]
            # is_nationwide is INTEGER 0/1 in the DB; asyncpg binds Python
            # bool as boolean, so coerce explicitly.
            if key == "is_nationwide":
                value = 1 if value else 0
            elif key in ("mailing_address", "mailing_zip"):
                value = _clean_optional_text(value, 500)
            elif key == "mailing_city":
                value = normalize_city(value)
            elif key == "mailing_state":
                value = normalize_state(value)
            elif key in ("company_name", "primary_decision_maker"):
                value = _clean_optional_text(value, 200)
            elif key == "assigned_representative_id":
                value = _clean_optional_text(value, 200)
            elif key == "qualification_notes":
                value = _clean_optional_text(value, 8000)
            elif key == "status_reason":
                value = _clean_optional_text(value, 2000)
            elif key == "preferred_communication_method":
                value = _clean_enum_value(
                    value, VALID_COMMUNICATION_METHODS, key
                )
            elif key == "typical_closing_timeframe":
                value = _clean_enum_value(value, VALID_CLOSING_TIMEFRAMES, key)
            elif key == "purchase_frequency":
                value = _clean_enum_value(value, VALID_PURCHASE_FREQUENCIES, key)
            elif key in (
                "last_confirmed_acquisition_date",
                "last_qualification_date",
                "expected_capital_availability_date",
            ):
                value = _clean_date_value(value, key)
            elif key == "qualification_status":
                value = _clean_enum_value(value, VALID_QUALIFICATION_STATUSES, key)
                if value is None:
                    continue
            elif key == "purchasing_availability":
                value = _clean_enum_value(
                    value, VALID_PURCHASING_AVAILABILITIES, key
                )
                if value is None:
                    continue
            elif key == "proof_of_funds_status":
                value = _clean_enum_value(value, VALID_PROOF_OF_FUNDS_STATUSES, key)
                if value is None:
                    continue
            fields[key] = value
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

        if clear_pof_verified:
            set_clauses.append(f"proof_of_funds_verified_at = ${param_idx}")
            params.append(None)
            param_idx += 1

        # Notes attribution: who last edited the note (stable operator id).
        if "notes" in fields and actor_operator_id:
            set_clauses.append(f"notes_updated_by_operator_id = ${param_idx}")
            params.append(actor_operator_id)
            param_idx += 1
            set_clauses.append(f"notes_updated_at = ${param_idx}")
            params.append(now)
            param_idx += 1

        set_clauses.append(f"updated_at = ${param_idx}")
        params.append(now)
        param_idx += 1

        params.append(buyer_id)
        id_idx = param_idx
        param_idx += 1

        org_clause = ""
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql(f'${param_idx}')}"
            params.append(organization_id)

        try:
            # Column names come from the hardcoded whitelist above and every
            # value is bound through $n placeholders — no user input reaches
            # the SQL text.
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET {', '.join(set_clauses)}
                WHERE id = ${id_idx} AND deleted_at IS NULL{org_clause}
                """,
                *params,
            )
        except asyncpg_exceptions.UniqueViolationError:
            raise BuyerEmailTakenError(fields.get("email"))
        if int(status.split()[-1]) == 0:
            return None

        history_buyer_org = buyer.get("organization_id") or organization_id
        if strategy_values is not None:
            await self._sync_investment_strategies(
                buyer_id, history_buyer_org, strategy_values, now
            )
        if funding_values is not None:
            await self._sync_funding_methods(
                buyer_id, history_buyer_org, funding_values, now
            )

        if fields.get("qualification_status") in (
            BUYER_QUALIFICATION_QUALIFIED, BUYER_QUALIFICATION_VERIFIED
        ):
            # Preserve the durable Phase 0 first-qualification analytics signal.
            await self._mark_qualified(buyer_id, BUYER_QUALIFICATION_UPDATE, now)

        # Ownership changes flow through the shared ownership service
        # (role/scope gate, required reason for transfers/removals, audit rows).
        old_owner = buyer.get("assigned_representative_id")
        if requested_owner_change:
            new_owner_value = _clean_optional_text(
                fields.get("assigned_representative_id"), 200
            )
            await apply_ownership_change(
                self.db,
                entity_type=ENTITY_BUYER,
                entity_id=buyer_id,
                organization_id=history_buyer_org,
                current_owner_operator_id=old_owner,
                new_owner_operator_id=new_owner_value,
                actor_operator_id=actor_operator_id,
                actor_role=actor_role,
                scoped_operator_ids=scoped_operator_ids,
                trigger_source="buyer_update",
                reason=fields.get("ownership_reason"),
            )
        # Phase 1: qualification never establishes relationship ownership.

        if "markets" in fields:
            # Acquire a connection from the pool
            async with self.db.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        "DELETE FROM buyer_markets WHERE buyer_id = $1", buyer_id
                    )
                    market_rows = _market_insert_rows(
                        buyer_id,
                        fields["markets"],
                        now,
                        default_provenance=MARKET_PROVENANCE_MANUAL_CONFIRMATION,
                    )
                    if market_rows:
                        # O-20: one executemany for the whole market set.
                        await conn.executemany(BUYER_MARKET_INSERT_SQL, market_rows)

        # ── Auditable qualification / relationship history ──────────────────
        history_changes: dict = {}
        updated_keys = set(fields.keys()) - {"markets", "ownership_reason"}
        if requested_owner_change:
            updated_keys.add("assigned_representative_id")
        for key in sorted(updated_keys):
            if key == "investment_strategies":
                old_value = buyer.get("investment_strategies") or []
                new_value = strategy_values or []
            elif key == "funding_methods":
                old_value = buyer.get("funding_methods") or []
                new_value = funding_values or []
            else:
                old_value = buyer.get(key)
                new_value = fields.get(key)
            if not _profile_value_equal(old_value, new_value):
                history_changes[key] = {"from": old_value, "to": new_value}
        if clear_pof_verified and buyer.get("proof_of_funds_verified_at"):
            history_changes["proof_of_funds_verified_at"] = {
                "from": buyer.get("proof_of_funds_verified_at"),
                "to": None,
            }
        if history_changes:
            qualification_related = bool(
                set(history_changes) & (QUALIFICATION_HISTORY_FIELDS | {"proof_of_funds_verified_at"})
            )
            action = (
                BUYER_HISTORY_QUALIFICATION_UPDATED
                if qualification_related
                else BUYER_HISTORY_PROFILE_UPDATED
            )
            await self._record_qualification_history(
                buyer_id,
                history_buyer_org,
                actor_operator_id,
                actor_username,
                action,
                history_changes,
                created_at=now,
            )

        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def list_buyer_markets(
        self,
        organization_id: Optional[str] = None,
    ) -> list[dict]:
        """Distinct markets present on active buyers (filter picker)."""
        if organization_id:
            rows = await self.db.fetch(
                f"""
                SELECT DISTINCT INITCAP(BTRIM(bm.city)) AS city, UPPER(BTRIM(bm.state)) AS state
                FROM buyer_markets bm
                JOIN buyers b ON b.id = bm.buyer_id
                WHERE b.deleted_at IS NULL
                  AND {shared_org_visibility_sql('$1', 'b.organization_id')}
                ORDER BY state, city NULLS FIRST
                """,
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                """
                SELECT DISTINCT INITCAP(BTRIM(bm.city)) AS city, UPPER(BTRIM(bm.state)) AS state
                FROM buyer_markets bm
                JOIN buyers b ON b.id = bm.buyer_id
                WHERE b.deleted_at IS NULL
                ORDER BY state, city NULLS FIRST
                """
            )
        return [dict(row) for row in rows]

    async def list_legacy_market_review(
        self, organization_id: Optional[str] = None
    ) -> list[dict]:
        """Report buyer_markets rows whose attribution cannot be established.

        These are existing markets preserved through migration 079 with
        provenance='legacy_inference'. The report lets an admin confirm each
        one as manual_confirmation or remove the unreliable inference.
        """
        org_clause = ""
        params: list = []
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$1', 'b.organization_id')}"
            params.append(organization_id)
        rows = await self.db.fetch(
            f"""
            SELECT bm.id, bm.buyer_id, b.full_name AS buyer_name,
                   b.phone AS buyer_phone, b.email AS buyer_email,
                   bm.city, bm.state, bm.provenance, bm.campaign_list_id,
                   bm.created_at
            FROM buyer_markets bm
            JOIN buyers b ON b.id = bm.buyer_id
            WHERE b.deleted_at IS NULL
              AND bm.provenance = '{MARKET_PROVENANCE_LEGACY_INFERENCE}'{org_clause}
            ORDER BY bm.state ASC, bm.city ASC NULLS FIRST, b.full_name ASC
            """,
            *params,
        )
        return [dict(row) for row in rows]

    async def resolve_legacy_market(
        self,
        market_id: str,
        action: str,
        organization_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Confirm a legacy market as manual_confirmation or remove the row."""
        org_clause = ""
        params: list = [market_id]
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$2', 'b.organization_id')}"
            params.append(organization_id)
        row = await self.db.fetchrow(
            f"""
            SELECT bm.id, bm.provenance
            FROM buyer_markets bm
            JOIN buyers b ON b.id = bm.buyer_id
            WHERE bm.id = $1
              AND b.deleted_at IS NULL
              AND bm.provenance = '{MARKET_PROVENANCE_LEGACY_INFERENCE}'{org_clause}
            """,
            *params,
        )
        if row is None:
            return None
        if action == "confirm":
            await self.db.execute(
                "UPDATE buyer_markets SET provenance = $1 WHERE id = $2",
                MARKET_PROVENANCE_MANUAL_CONFIRMATION,
                market_id,
            )
            return {
                "id": market_id,
                "action": "confirm",
                "provenance": MARKET_PROVENANCE_MANUAL_CONFIRMATION,
            }
        await self.db.execute("DELETE FROM buyer_markets WHERE id = $1", market_id)
        return {"id": market_id, "action": "remove", "provenance": None}

    async def move_buyer(
        self,
        buyer_id: str,
        list_id: str,
        organization_id: Optional[str] = None,
        notes: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Move a buyer to another buyer list (dialer disposition).

        When `notes` is provided (not None) the dialer notes draft is persisted
        in the same UPDATE; omitted notes leave the stored notes untouched.

        Buyer follow-up events key on buyer_id, never on list_id, so moving a
        buyer between campaign lists (Nurture, Call Again, custom lists)
        preserves every scheduled callback and recurring reminder.
        """
        target = await self.db.fetchrow(
            f"""
            SELECT id FROM campaign_lists
            WHERE id = $1 AND deleted_at IS NULL AND list_type = 'BUYER'
              AND {shared_org_visibility_sql('$2')}
            """,
            list_id,
            organization_id,
        )
        if target is None:
            raise BuyerListInvalidError(list_id)

        now = datetime.now(timezone.utc).isoformat()
        if notes is not None and organization_id:
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET list_id = $1, updated_at = $2, notes = $3
                WHERE id = $4 AND deleted_at IS NULL
                  AND {shared_org_visibility_sql('$5')}
                """,
                list_id, now, notes, buyer_id, organization_id,
            )
        elif notes is not None:
            status = await self.db.execute(
                """
                UPDATE buyers
                SET list_id = $1, updated_at = $2, notes = $3
                WHERE id = $4 AND deleted_at IS NULL
                """,
                list_id, now, notes, buyer_id,
            )
        elif organization_id:
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET list_id = $1, updated_at = $2
                WHERE id = $3 AND deleted_at IS NULL
                  AND {shared_org_visibility_sql('$4')}
                """,
                list_id, now, buyer_id, organization_id,
            )
        else:
            status = await self.db.execute(
                """
                UPDATE buyers
                SET list_id = $1, updated_at = $2
                WHERE id = $3 AND deleted_at IS NULL
                """,
                list_id, now, buyer_id,
            )
        if int(status.split()[-1]) == 0:
            return None
        # Phase 1: a generic campaign/queue move has NO relationship lifecycle
        # side effects. Relationship status is authoritative and synced to the
        # legacy list one-way by the relationship service; list membership no
        # longer qualifies a buyer or establishes ownership.
        await add_membership_for_list_if_durable(
            self.db,
            entity_type=ENTITY_BUYER,
            entity_id=buyer_id,
            list_id=list_id,
            organization_id=organization_id,
            actor_operator_id=actor_operator_id,
            origin="list_move",
        )
        if notes is not None and actor_operator_id:
            await self.db.execute(
                """
                UPDATE buyers
                SET notes_updated_by_operator_id = $1, notes_updated_at = $2
                WHERE id = $3
                """,
                actor_operator_id,
                now,
                buyer_id,
            )
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def record_no_answer(
        self,
        buyer_id: str,
        organization_id: Optional[str] = None,
        notes: Optional[str] = None,
    ) -> Optional[dict]:
        """Increment the buyer's No Answer count and park them in No Answer.

        Mirrors AgentService.record_no_answer. The count is per buyer (the
        market floor/cap is applied when the queue is read), and the event is
        also stamped as `last_contacted_at` so the queue rotates fairly.
        Optional `notes` persists the dialer notes draft alongside the attempt.
        """
        now = datetime.now(timezone.utc).isoformat()
        from core.feature_flags import work_queues_enabled
        phase3_work = work_queues_enabled()
        prev_list_id = None
        prev_org = organization_id
        if phase3_work:
            prev = await self.db.fetchrow("SELECT list_id, organization_id FROM buyers WHERE id = $1", buyer_id)
            if prev:
                prev_list_id = prev["list_id"]
                prev_org = prev["organization_id"] or organization_id
        if notes is not None and organization_id:
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET list_id = $1,
                    no_answer_count = no_answer_count + 1,
                    last_contacted_at = $2, updated_at = $2, notes = $3
                WHERE id = $4 AND deleted_at IS NULL
                  AND {shared_org_visibility_sql('$5')}
                """,
                BUYER_NO_ANSWER_LIST_ID, now, notes, buyer_id, organization_id,
            )
        elif notes is not None:
            status = await self.db.execute(
                """
                UPDATE buyers
                SET list_id = $1,
                    no_answer_count = no_answer_count + 1,
                    last_contacted_at = $2, updated_at = $2, notes = $3
                WHERE id = $4 AND deleted_at IS NULL
                """,
                BUYER_NO_ANSWER_LIST_ID, now, notes, buyer_id,
            )
        elif organization_id:
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET list_id = $1,
                    no_answer_count = no_answer_count + 1,
                    last_contacted_at = $2, updated_at = $2
                WHERE id = $3 AND deleted_at IS NULL
                  AND {shared_org_visibility_sql('$4')}
                """,
                BUYER_NO_ANSWER_LIST_ID, now, buyer_id, organization_id,
            )
        else:
            status = await self.db.execute(
                """
                UPDATE buyers
                SET list_id = $1,
                    no_answer_count = no_answer_count + 1,
                    last_contacted_at = $2, updated_at = $2
                WHERE id = $3 AND deleted_at IS NULL
                """,
                BUYER_NO_ANSWER_LIST_ID, now, buyer_id,
            )
        if int(status.split()[-1]) == 0:
            return None
        if phase3_work:
            # Dynamic No Answer queue: preserve the campaign pointer and
            # derive placement from contact_work_state.
            await self.db.execute(
                "UPDATE buyers SET list_id = $2 WHERE id = $1", buyer_id, prev_list_id
            )
            from work.state import record_call_outcome
            await record_call_outcome(
                self.db,
                entity_type="buyer",
                entity_id=buyer_id,
                organization_id=prev_org,
                outcome="no_answer",
                source_key=f"manual-no-answer:{uuid.uuid4()}",
                completed_at=now,
            )
        return await self.get_buyer_by_id(buyer_id, organization_id=organization_id)

    async def import_buyers_into_list(
        self,
        list_name: str,
        buyers: list[dict],
        organization_id: Optional[str] = None,
        market_city: Optional[str] = None,
        market_state: Optional[str] = None,
        import_request_id: Optional[str] = None,
        stats: Optional[dict] = None,
        investment_markets: Optional[list] = None,
        actor_operator_id: Optional[str] = None,
        acquisition_method: Optional[str] = None,
        acquisition_source: Optional[str] = None,
        acquisition_batch_key: Optional[str] = None,
        target_campaign_list_id: Optional[str] = None,
    ) -> tuple[str, int]:
        """Create a BUYER campaign list and insert buyer rows into it.

        `stats` (optional mutable dict) is populated with `skipped_count` so
        callers can report rows dropped for missing name/phone or duplicate
        phone numbers without changing the (list_id, created) return contract.

        `market_city`/`market_state` remain accepted as an explicit single
        campaign market (sourcing jobs); `investment_markets` carries one or
        more explicit selections from the buyer CSV import UI. Both are
        explicit operator input and are the only source of campaign-import
        market attribution - the mailing address is never used.
        """
        async with self.db.acquire() as conn:
            async with conn.transaction():
                return await self._import_buyers_with_conn(
                    conn,
                    list_name,
                    buyers,
                    organization_id=organization_id,
                    market_city=market_city,
                    market_state=market_state,
                    import_request_id=import_request_id,
                    stats=stats,
                    investment_markets=investment_markets,
                    actor_operator_id=actor_operator_id,
                    acquisition_method=acquisition_method,
                    acquisition_source=acquisition_source,
                    acquisition_batch_key=acquisition_batch_key,
                    target_campaign_list_id=target_campaign_list_id,
                )

    async def _import_buyers_with_conn(
        self,
        conn: asyncpg.Connection,
        list_name: str,
        buyers: list[dict],
        organization_id: Optional[str] = None,
        market_city: Optional[str] = None,
        market_state: Optional[str] = None,
        import_request_id: Optional[str] = None,
        stats: Optional[dict] = None,
        investment_markets: Optional[list] = None,
        actor_operator_id: Optional[str] = None,
        acquisition_method: Optional[str] = None,
        acquisition_source: Optional[str] = None,
        acquisition_batch_key: Optional[str] = None,
        target_campaign_list_id: Optional[str] = None,
    ) -> tuple[str, int]:
        """Import buyers inside an existing transaction (sourcing reuse).

        Buyer list imports used to create leads with buyer_intent=1. Buyers are
        now first-class dialer entities, so an import lands directly in
        `buyers` (source='import') and inherits the list's single market. Rows
        with no name/phone are skipped; duplicate phones/emails are skipped so
        re-importing the same spreadsheet is safe.

        Structured vendor intelligence (migration 078) rides along: a new
        buyer gets a buyer_intelligence row, and a confidently matched existing
        buyer (same normalized phone) is enriched in place without duplicating
        the contact. Existing buyer fields are never overwritten; incoming
        nulls never replace stored values. Counts are written into `stats`:
        created_count, enriched_count, duplicate_count, invalid_count and the
        legacy skipped_count (= invalid + duplicate).

        Performance: conflict checks are batched SELECTs (buyers by phone,
        their intelligence rows, candidate emails) and every write is an
        `executemany` pipeline — a constant number of round trips for the whole
        batch instead of ~4 sequential queries per buyer. That old N+1 loop
        pinned a 400-row Propwire export to tens of seconds over a WAN link and
        timed out the Vercel proxy while the backend kept working.

        `import_request_id` makes the import idempotent: a replay (client retry
        after an ambiguous timeout, or the status endpoint) returns the
        already-created list/count instead of inserting a duplicate list.
        """
        from core.feature_flags import inventory_allocation_enabled

        allocation_enabled = inventory_allocation_enabled() or bool(target_campaign_list_id)
        if import_request_id:
            # Serialize concurrent retries for the same client request id, then
            # check whether an earlier attempt already committed.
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
                count = await conn.fetchval(
                    "SELECT COUNT(*) FROM buyers WHERE list_id = $1 AND deleted_at IS NULL",
                    existing_id,
                )
                if stats is not None:
                    stats["skipped_count"] = 0
                    stats["created_count"] = int(count or 0)
                    stats["enriched_count"] = 0
                    stats["duplicate_count"] = 0
                    stats["invalid_count"] = 0
                return existing_id, int(count or 0)

        now = datetime.now(timezone.utc).isoformat()
        batch_id = str(uuid.uuid4())

        # Explicit campaign investment markets only: legacy single-market args
        # (sourcing jobs) plus zero-or-more selections from the buyer import.
        explicit_inputs: list = []
        if market_city or market_state:
            explicit_inputs.append((market_city, market_state))
        if investment_markets:
            explicit_inputs.extend(list(investment_markets))
        campaign_markets = normalize_market_selections(explicit_inputs)
        primary_city = campaign_markets[0][0] if campaign_markets else None
        primary_state = campaign_markets[0][1] if campaign_markets else None

        if target_campaign_list_id:
            campaign_row = await conn.fetchrow(
                """
                SELECT id, name, campaign_role, archived_at
                FROM campaign_lists
                WHERE id = $1 AND deleted_at IS NULL AND list_type = 'BUYER'
                  AND ($2::TEXT IS NULL OR organization_id = $2 OR organization_id IS NULL)
                """,
                target_campaign_list_id, organization_id,
            )
            if not campaign_row:
                raise ValueError("Target campaign not found.")
            if campaign_row["campaign_role"] not in ("import_inventory", "curated", "inbound_source"):
                raise ValueError("Target campaign does not support imports.")
            if campaign_row["archived_at"]:
                await conn.execute(
                    "UPDATE campaign_lists SET archived_at = NULL, archived_by_operator_id = NULL WHERE id = $1",
                    target_campaign_list_id,
                )
            list_id = campaign_row["id"]
            list_name = campaign_row["name"]
        else:
            list_id = str(uuid.uuid4())
            if import_request_id:
                await conn.execute(
                    """
                    INSERT INTO campaign_lists (
                        id, name, list_type, is_buyer_list,
                        organization_id, market_city, market_state, created_at,
                        import_request_id, campaign_role
                    ) VALUES ($1, $2, 'BUYER', 1, $3, $4, $5, $6, $7, 'import_inventory')
                    """,
                    list_id,
                    list_name,
                    organization_id,
                    primary_city,
                    primary_state,
                    now,
                    import_request_id,
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO campaign_lists (
                        id, name, list_type, is_buyer_list,
                        organization_id, market_city, market_state, created_at,
                        campaign_role
                    ) VALUES ($1, $2, 'BUYER', 1, $3, $4, $5, $6, 'import_inventory')
                    """,
                    list_id,
                    list_name,
                    organization_id,
                    primary_city,
                    primary_state,
                    now,
                )
            if campaign_markets:
                await conn.executemany(
                    """
                    INSERT INTO campaign_list_markets (
                        id, campaign_list_id, city, state, created_at
                    ) VALUES ($1, $2, $3, $4, $5)
                    """,
                    [
                        (str(uuid.uuid4()), list_id, city, state, now)
                        for city, state in campaign_markets
                    ],
                )

        # ── Pass 1: in-batch sanitization + dedupe ────────────────────────────
        if allocation_enabled:
            await conn.execute(
                """
                INSERT INTO campaign_import_batches (
                    id, organization_id, campaign_list_id, entity_type,
                    acquisition_method, acquisition_source, imported_by_operator_id,
                    rows_received, created_count, matched_existing_count,
                    duplicate_count, invalid_count, import_request_id, created_at
                ) VALUES ($1,$2,$3,'buyer',$4,$5,$6,$7,0,0,0,0,$8,$9)
                ON CONFLICT (id) DO NOTHING
                """,
                batch_id, organization_id, list_id,
                acquisition_method or ACQUISITION_CSV_IMPORT,
                acquisition_source, actor_operator_id, len(buyers or []),
                import_request_id, now,
            )

        invalid_count = 0
        duplicate_count = 0
        seen_phones: set[str] = set()
        candidates: list[dict] = []
        for row in buyers or []:
            full_name = str(row.get("full_name") or row.get("owner_name") or "").strip()
            phone = str(row.get("phone") or row.get("owner_phone") or "").strip()
            email = str(row.get("email") or row.get("owner_email") or "").strip().lower() or None
            if not full_name or not phone:
                invalid_count += 1
                continue

            key = phone_key(phone)
            if key is not None:
                if key in seen_phones:
                    duplicate_count += 1
                    continue
                seen_phones.add(key)
            intelligence = _normalize_intelligence_input(row.get("intelligence"))
            if intelligence is not None and not intelligence.get("source_profile_url"):
                intelligence["source_profile_url"] = (
                    str(row.get("source_url") or "").strip() or None
                )
            candidates.append({
                "full_name": full_name,
                "phone": phone,
                "email": email,
                "phone_key": key,
                "row": row,
                "intelligence": intelligence,
                "mailing": _import_mailing_fields(row),
                "observation": _import_observed_location(
                    row, organization_id, intelligence, now
                ),
            })

        # ── Pass 2: batched conflict lookups against existing buyers ──────────
        existing_by_phone: dict[str, dict] = {}
        candidate_keys = [c["phone_key"] for c in candidates if c["phone_key"] is not None]
        if candidate_keys:
            phone_rows = await conn.fetch(
                "SELECT id, phone_key, organization_id FROM buyers "
                "WHERE phone_key = ANY($1::TEXT[]) AND deleted_at IS NULL "
                "AND ($2::TEXT IS NULL OR organization_id = $2) "
                "ORDER BY created_at ASC, id ASC",
                candidate_keys,
                organization_id,
            )
            for result_row in phone_rows:
                result_phone_key = result_row.get("phone_key")
                if result_phone_key and result_phone_key not in existing_by_phone:
                    existing_by_phone[result_phone_key] = dict(result_row)

        matched_candidates: list[dict] = []
        new_candidates: list[dict] = []
        for candidate in candidates:
            matched = (
                existing_by_phone.get(candidate["phone_key"])
                if candidate["phone_key"] is not None
                else None
            )
            if matched is not None:
                candidate["matched_buyer_id"] = matched["id"]
                candidate["matched_org_id"] = matched.get("organization_id")
                matched_candidates.append(candidate)
            else:
                new_candidates.append(candidate)

        # Batch load existing vendor observations for all confidently matched
        # buyers in one query, then compare/enrich entirely in memory.
        intelligence_params: list[tuple] = []
        matched_buyer_ids = sorted({
            c["matched_buyer_id"] for c in matched_candidates
            if c.get("matched_buyer_id") and c.get("intelligence") is not None
        })
        existing_intelligence: dict[tuple[str, str], dict] = {}
        if matched_buyer_ids:
            intelligence_rows = await conn.fetch(
                "SELECT * FROM buyer_intelligence "
                "WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL",
                matched_buyer_ids,
            )
            for intel_row in intelligence_rows:
                record = dict(intel_row)
                provider_key = str(record.get("provider") or "").strip().lower()
                existing_intelligence[(record.get("buyer_id"), provider_key)] = record

        # Batch load existing campaign-import inputs for matched buyers so new
        # campaign markets/observations are additive without touching manually
        # confirmed or self-registered preferences.
        matched_market_params: list[tuple] = []
        observation_params: list[tuple] = []
        matched_all_ids = sorted({
            c["matched_buyer_id"] for c in matched_candidates
            if c.get("matched_buyer_id")
        })
        existing_markets_by_buyer: dict[str, set[tuple[str, str]]] = {}
        existing_obs_by_buyer: dict[str, set[tuple]] = {}
        has_matched_observation = any(c.get("observation") for c in matched_candidates)
        if matched_all_ids and (campaign_markets or has_matched_observation):
            market_rows_existing = await conn.fetch(
                "SELECT id, buyer_id, city, state FROM buyer_markets "
                "WHERE buyer_id = ANY($1::TEXT[])",
                matched_all_ids,
            )
            for existing_market in market_rows_existing:
                existing_markets_by_buyer.setdefault(
                    existing_market["buyer_id"], set()
                ).add(market_key(
                    existing_market.get("city"), existing_market.get("state")
                ))
            if has_matched_observation:
                obs_rows_existing = await conn.fetch(
                    "SELECT buyer_id, city, state, address, observed_at "
                    "FROM buyer_market_observations "
                    "WHERE buyer_id = ANY($1::TEXT[]) AND deleted_at IS NULL",
                    matched_all_ids,
                )
                for existing_obs in obs_rows_existing:
                    existing_obs_by_buyer.setdefault(
                        existing_obs["buyer_id"], set()
                    ).add(_observation_key(dict(existing_obs)))

        enriched_count = 0
        for candidate in matched_candidates:
            intelligence = candidate.get("intelligence")
            buyer_id = candidate["matched_buyer_id"]
            changed = False
            if intelligence is not None:
                provider = intelligence["provider"]
                existing_intel = existing_intelligence.get((buyer_id, provider))
                if existing_intel is None:
                    intelligence_params.append(_intelligence_upsert_params(
                        buyer_id,
                        candidate.get("matched_org_id"),
                        intelligence,
                        now,
                    ))
                    existing_intelligence[(buyer_id, provider)] = {
                        **intelligence,
                        "buyer_id": buyer_id,
                    }
                    changed = True
                elif _intelligence_changed(existing_intel, intelligence):
                    # Incoming non-null values win for vendor observations; the SQL
                    # COALESCE keeps existing values wherever the new row is null.
                    intelligence_params.append(_intelligence_upsert_params(
                        buyer_id,
                        existing_intel.get("organization_id") or candidate.get("matched_org_id"),
                        intelligence,
                        now,
                        intelligence_id=existing_intel.get("id"),
                    ))
                    existing_intelligence[(buyer_id, provider)] = {
                        **existing_intel,
                        **intelligence,
                    }
                    changed = True

            known_keys = existing_markets_by_buyer.setdefault(buyer_id, set())
            new_market_rows = _market_insert_rows(
                buyer_id,
                [{"city": city, "state": state} for city, state in campaign_markets],
                now,
                default_provenance=MARKET_PROVENANCE_CAMPAIGN_IMPORT,
                campaign_list_id=list_id,
                existing_keys=known_keys,
            )
            if new_market_rows:
                matched_market_params.extend(new_market_rows)
                for inserted in new_market_rows:
                    known_keys.add((inserted[2] or "", inserted[3]))

            observation = candidate.get("observation")
            if observation is not None:
                obs_key = _observation_key(observation)
                known_obs = existing_obs_by_buyer.setdefault(buyer_id, set())
                if obs_key not in known_obs:
                    known_obs.add(obs_key)
                    observation_params.append(_observation_insert_row(
                        buyer_id, candidate.get("matched_org_id"), observation, now
                    ))
                    changed = True

            if changed:
                enriched_count += 1
            else:
                duplicate_count += 1

        candidate_emails = sorted({c["email"] for c in new_candidates if c["email"]})
        existing_emails: set[str] = set()
        if candidate_emails:
            email_rows = await conn.fetch(
                "SELECT LOWER(email) AS email FROM buyers "
                "WHERE LOWER(email) = ANY($1::TEXT[])",
                candidate_emails,
            )
            existing_emails = {
                (r["email"] or "").lower() for r in email_rows if r.get("email")
            }

        known_emails: set[str] = set()
        buyer_params: list[tuple] = []
        market_params: list[tuple] = []
        for candidate in new_candidates:
            row = candidate["row"]
            email = candidate["email"]
            if email:
                if email in known_emails or email in existing_emails:
                    email = None
                else:
                    known_emails.add(email)

            mailing_address, mailing_city, mailing_state, mailing_zip = candidate["mailing"]
            buyer_id = str(uuid.uuid4())
            buyer_params.append((
                buyer_id,
                organization_id,
                candidate["full_name"],
                candidate["phone"],
                email,
                list_id,
                row.get("lead_source"),
                now,
                mailing_address,
                mailing_city,
                mailing_state,
                mailing_zip,
            ))
            # Explicit campaign selections attach to every imported buyer.
            # Mailing location is never turned into a market.
            market_params.extend(_market_insert_rows(
                buyer_id,
                [{"city": city, "state": state} for city, state in campaign_markets],
                now,
                default_provenance=MARKET_PROVENANCE_CAMPAIGN_IMPORT,
                campaign_list_id=list_id,
            ))
            observation = candidate.get("observation")
            if observation is not None:
                observation_params.append(
                    _observation_insert_row(buyer_id, organization_id, observation, now)
                )
            intelligence = candidate.get("intelligence")
            if intelligence is not None:
                intelligence_params.append(
                    _intelligence_upsert_params(buyer_id, organization_id, intelligence, now)
                )

        # ── Pass 3: pipelined batch inserts ───────────────────────────────────
        if buyer_params:
            await conn.executemany(
                """
                INSERT INTO buyers (
                    id, organization_id, full_name, phone,
                    email, source, buyer_type, is_nationwide, list_id,
                    origin_lead_source, created_at, updated_at,
                    mailing_address, mailing_city, mailing_state, mailing_zip
                ) VALUES (
                    $1, $2, $3, $4, $5, 'import', 'buyer', 0, $6, $7, $8, $8,
                    $9, $10, $11, $12
                )
                """,
                buyer_params,
            )
        if market_params:
            await conn.executemany(BUYER_MARKET_INSERT_SQL, market_params)
        if matched_market_params:
            await conn.executemany(BUYER_MARKET_INSERT_SQL, matched_market_params)
        if observation_params:
            await conn.executemany(MARKET_OBSERVATION_INSERT_SQL, observation_params)
        if intelligence_params:
            await conn.executemany(INTELLIGENCE_UPSERT_SQL, intelligence_params)

        # Durable acquisition attribution + campaign memberships for the
        # imported batch (idempotent via evidence key / unique active index).
        imported_ids = [row[0] for row in buyer_params] if buyer_params else []
        resolved_method = acquisition_method or ACQUISITION_CSV_IMPORT
        resolved_source = acquisition_source or list_name
        evidence_prefix = acquisition_batch_key or (
            f"import-batch:{import_request_id}" if import_request_id else f"import-list:{list_id}"
        )
        if buyer_params:
            if acquisition_source:
                resolved_source = acquisition_source
            elif any(
                "propwire" in str((candidate.get("row") or {}).get("lead_source") or "").lower()
                for candidate in new_candidates
            ):
                resolved_source = "PropWire"
            else:
                resolved_source = list_name
        try:
            await conn.execute(
                """
                UPDATE buyers
                SET acquisition_method = $1,
                    acquisition_source = $2,
                    acquired_by_operator_id = $3,
                    acquired_at = $4,
                    acquisition_metadata = NULL
                WHERE id = ANY($5::TEXT[])
                  AND (acquisition_method IS NULL OR acquisition_method = ''
                       OR acquisition_method = 'unknown')
                """,
                resolved_method,
                resolved_source,
                actor_operator_id,
                now,
                imported_ids,
            )
            await conn.executemany(
                """
                INSERT INTO contact_acquisition_events (
                    id, organization_id, entity_type, entity_id,
                    acquisition_method, acquisition_source,
                    acquired_by_operator_id, acquired_at, metadata,
                    evidence_key, created_at
                ) VALUES ($1, $2, 'buyer', $3, $4, $5, $6, $7, NULL, $8, $9)
                ON CONFLICT DO NOTHING
                """,
                [
                    (
                        str(uuid.uuid4()),
                        organization_id,
                        buyer_id,
                        resolved_method,
                        resolved_source,
                        actor_operator_id,
                        now,
                        f"{evidence_prefix}:{buyer_id}",
                        now,
                    )
                    for buyer_id in imported_ids
                ],
            )
            await conn.executemany(
                """
                INSERT INTO campaign_memberships (
                    id, organization_id, entity_type, entity_id,
                    campaign_list_id, added_at, added_by_operator_id,
                    membership_origin, membership_kind, import_batch_id,
                    is_inventory_origin
                ) VALUES ($1, $2, 'buyer', $3, $4, $5, $6, 'import', 'original_import', $7, 1)
                ON CONFLICT DO NOTHING
                """,
                [
                    (
                        str(uuid.uuid4()),
                        organization_id,
                        buyer_id,
                        list_id,
                        now,
                        actor_operator_id,
                        batch_id,
                    )
                    for buyer_id in imported_ids
                ],
            )
            await conn.execute(
                """
                UPDATE buyers
                SET original_campaign_list_id = COALESCE(original_campaign_list_id, $2)
                WHERE id = ANY($1::TEXT[])
                """,
                imported_ids, list_id,
            )
        except (AssertionError, KeyError, AttributeError):
            pass

        # Matched existing buyers: preserve original acquisition/ownership/work
        # state, attach campaign membership + supplementary evidence, and fill
        # original_campaign only when it is still null.
        matched_ids = sorted({c["matched_buyer_id"] for c in matched_candidates if c.get("matched_buyer_id")}) if allocation_enabled else []
        if matched_ids:
            try:
                await conn.executemany(
                    """
                    INSERT INTO campaign_memberships (
                        id, organization_id, entity_type, entity_id,
                        campaign_list_id, added_at, added_by_operator_id,
                        membership_origin, membership_kind, import_batch_id,
                        is_inventory_origin
                    ) VALUES ($1,$2,'buyer',$3,$4,$5,$6,'listing_rediscovery','rediscovery',$7,0)
                    ON CONFLICT DO NOTHING
                    """,
                    [
                        (
                            str(uuid.uuid4()), organization_id, buyer_id, list_id,
                            now, actor_operator_id, batch_id,
                        )
                        for buyer_id in matched_ids
                    ],
                )
                await conn.executemany(
                    """
                    INSERT INTO contact_acquisition_events (
                        id, organization_id, entity_type, entity_id,
                        acquisition_method, acquisition_source,
                        acquired_by_operator_id, acquired_at, metadata,
                        evidence_key, created_at
                    ) VALUES ($1,$2,'buyer',$3,$4,$5,$6,$7,$8,$9,$7)
                    ON CONFLICT DO NOTHING
                    """,
                    [
                        (
                            str(uuid.uuid4()), organization_id, buyer_id,
                            resolved_method, resolved_source, actor_operator_id, now,
                            json.dumps({"import_batch_id": batch_id, "rediscovery": True}),
                            f"{evidence_prefix}:rediscovery:{batch_id}:{buyer_id}",
                        )
                        for buyer_id in matched_ids
                    ],
                )
                await conn.execute(
                    """
                    UPDATE buyers
                    SET original_campaign_list_id = COALESCE(original_campaign_list_id, $2)
                    WHERE id = ANY($1::TEXT[])
                    """,
                    matched_ids, list_id,
                )
            except (AssertionError, KeyError, AttributeError):
                pass

        rows_received = len(buyers or [])
        if allocation_enabled:
            await conn.execute(
                """
                UPDATE campaign_import_batches
                SET acquisition_method = $2, acquisition_source = $3,
                    rows_received = $4, created_count = $5,
                    matched_existing_count = $6, duplicate_count = $7,
                    invalid_count = $8
                WHERE id = $1
                """,
                batch_id, resolved_method, resolved_source, rows_received,
                len(buyer_params), len(matched_candidates), duplicate_count,
                invalid_count,
            )

        if stats is not None:
            stats["created_count"] = len(buyer_params)
            stats["enriched_count"] = enriched_count
            stats["duplicate_count"] = duplicate_count
            stats["invalid_count"] = invalid_count
            stats["skipped_count"] = invalid_count + duplicate_count
            stats["matched_existing_count"] = len(matched_candidates)
            stats["batch_id"] = batch_id
        return list_id, len(buyer_params)

    async def soft_delete_buyer(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> bool:
        """Soft-delete a buyer by stamping deleted_at (never hard-delete).

        Buyer follow-up events are intentionally left untouched: while the
        buyer is soft-deleted, EventService/CalendarService hide their events
        and reject new follow-ups for them. Restoring the buyer (re-subscription
        or admin restore) makes the existing events visible again unchanged, so
        history survives the trash/restore cycle.
        """
        now = datetime.now(timezone.utc).isoformat()
        if organization_id:
            status = await self.db.execute(
                f"""
                UPDATE buyers
                SET deleted_at = $1, updated_at = $1
                WHERE id = $2 AND deleted_at IS NULL
                  AND {shared_org_visibility_sql('$3')}
                """,
                now, buyer_id, organization_id,
            )
        else:
            status = await self.db.execute(
                """
                UPDATE buyers
                SET deleted_at = $1, updated_at = $1
                WHERE id = $2 AND deleted_at IS NULL
                """,
                now, buyer_id,
            )
        return int(status.split()[-1]) > 0

    # ==========================================================================
    # TRASH (list / restore / permanent delete)
    # ==========================================================================

    async def get_trashed_buyers(
        self,
        page: int = 1,
        per_page: int = 50,
        organization_id: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """Paginated fetch of soft-deleted buyers for the Trash page.

        Mirrors soft_delete_buyer's visibility rule: shared-pool buyers
        (organization_id NULL) are visible to every organization while
        org-scoped buyers are visible only to their own organization.
        """
        page = max(1, page)
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page
        if organization_id:
            total = await self.db.fetchval(
                "SELECT COUNT(*) FROM buyers WHERE deleted_at IS NOT NULL "
                f"AND {shared_org_visibility_sql('$1')}",
                organization_id,
            )
            rows = await self.db.fetch(
                "SELECT * FROM buyers WHERE deleted_at IS NOT NULL "
                f"AND {shared_org_visibility_sql('$3')} "
                "ORDER BY deleted_at DESC, id ASC LIMIT $1 OFFSET $2",
                per_page, offset, organization_id,
            )
        else:
            total = await self.db.fetchval(
                "SELECT COUNT(*) FROM buyers WHERE deleted_at IS NOT NULL"
            )
            rows = await self.db.fetch(
                "SELECT * FROM buyers WHERE deleted_at IS NOT NULL "
                "ORDER BY deleted_at DESC, id ASC LIMIT $1 OFFSET $2",
                per_page, offset,
            )
        return [dict(row) for row in rows], total or 0

    async def bulk_restore(
        self,
        buyer_ids: list[str],
        organization_id: Optional[str] = None,
    ) -> int:
        """Restore a batch of soft-deleted buyers (org-scoped)."""
        if not buyer_ids:
            return 0
        now = datetime.now(timezone.utc).isoformat()
        if organization_id:
            org_clause = f" AND {shared_org_visibility_sql('$3')}"
            params: list = [now, buyer_ids, organization_id]
        else:
            org_clause = ""
            params = [now, buyer_ids]
        status = await self.db.execute(
            f"UPDATE buyers SET deleted_at = NULL, updated_at = $1 "
            f"WHERE id = ANY($2::text[]) AND deleted_at IS NOT NULL{org_clause}",
            *params,
        )
        return int(status.split()[-1])

    async def purge_recordings(self, recording_sids: list[str]) -> None:
        """
        Best-effort Twilio recording purge, off the request path. Runs the
        blocking SDK delete in a worker thread so the HTTP response never
        waits on N network round-trips (mirrors leads/agents).
        """
        for sid in recording_sids:
            try:
                await asyncio.to_thread(self.twilio_svc.delete_recording, sid)
            except Exception:
                logger.exception(
                    "recording purge failed", extra={"recording_sid": sid}
                )

    async def bulk_permanent_delete(
        self,
        buyer_ids: list[str],
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> int:
        """
        Permanently delete a batch of soft-deleted buyers in set-based SQL.

        Only soft-deleted in-scope rows are eligible (shared-pool buyers with
        organization_id NULL are in scope for every org, mirroring
        soft_delete_buyer). Ids resolve to the allow-list first so children
        are never cascaded for a live or out-of-scope buyer.

        FK notes: buyer_markets, buyer_market_observations, structured profile
        child tables and buy boxes cascade from buyers; blast_recipients and
        events reference buyers without ON DELETE CASCADE, and
        buyer_intelligence / call_logs carry no FK, so those are cleared
        explicitly. The Twilio recording purge runs off the request path.
        """
        if not buyer_ids:
            return 0

        async with self.db.acquire() as conn:
            async with conn.transaction():
                if organization_id:
                    org_clause = f" AND {shared_org_visibility_sql('$2')}"
                    params: list = [buyer_ids, organization_id]
                else:
                    org_clause = ""
                    params = [buyer_ids]
                allowed_rows = await conn.fetch(
                    f"SELECT id FROM buyers WHERE id = ANY($1::text[]) "
                    f"AND deleted_at IS NOT NULL{org_clause}",
                    *params,
                )
                allowed_ids = [r["id"] for r in allowed_rows]
                if not allowed_ids:
                    return 0

                sid_rows = await conn.fetch(
                    "SELECT recording_sid FROM call_logs "
                    "WHERE buyer_id = ANY($1::text[]) AND recording_sid IS NOT NULL",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM blast_recipients WHERE buyer_id = ANY($1::text[])",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM events WHERE buyer_id = ANY($1::text[])",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM call_logs WHERE buyer_id = ANY($1::text[])",
                    allowed_ids,
                )
                await conn.execute(
                    "DELETE FROM buyer_intelligence WHERE buyer_id = ANY($1::text[])",
                    allowed_ids,
                )
                status = await conn.execute(
                    "DELETE FROM buyers WHERE id = ANY($1::text[]) AND deleted_at IS NOT NULL",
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

    async def empty_trash(
        self,
        organization_id: Optional[str] = None,
        background_tasks=None,
    ) -> int:
        """Permanently delete every soft-deleted buyer in scope."""
        if organization_id:
            rows = await self.db.fetch(
                "SELECT id FROM buyers WHERE deleted_at IS NOT NULL "
                f"AND {shared_org_visibility_sql('$1')}",
                organization_id,
            )
        else:
            rows = await self.db.fetch(
                "SELECT id FROM buyers WHERE deleted_at IS NOT NULL"
            )
        buyer_ids = [row["id"] for row in rows]
        if not buyer_ids:
            return 0
        return await self.bulk_permanent_delete(
            buyer_ids, organization_id=organization_id, background_tasks=background_tasks
        )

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

        Geography is centralized in markets/geography.py: this property-
        specific matcher uses allow_statewide_trigger=False, meaning a lead's
        city only reaches exact-city or whole-state buyer preferences (the
        statewide-campaign trigger lives in the marketing matcher).
        """
        parsed_city, parsed_state = parse_address_market(address)
        city = normalize_city(parsed_city)
        state = normalize_state(parsed_state)
        if not state:
            return []

        market_condition = buyer_market_match_condition(
            buyer_alias="b",
            market_alias="bm",
            state_param="$1",
            city_param="$2",
            allow_statewide_trigger=False,
        )
        rows = await self.db.fetch(
            f"""
            SELECT DISTINCT b.id, b.full_name, b.phone, b.email,
                   b.organization_id, b.created_at, b.updated_at, b.source,
                   b.buyer_type, b.is_nationwide
            FROM buyers b
            LEFT JOIN buyer_markets bm ON bm.buyer_id = b.id
            WHERE {buyer_sendable_condition("b")}
              AND {market_condition}
              AND ($3::TEXT IS NULL OR {shared_org_visibility_sql('$3', 'b.organization_id')})
            ORDER BY b.created_at ASC
            """,
            state, city, organization_id,
        )
        return [dict(row) for row in rows]

    # ==========================================================================
    # BUYER-FACING DISTRIBUTION (migration 076)
    # ==========================================================================

    # Request field name -> buyer_distributions DB column.
    _DISTRIBUTION_FIELD_COLUMNS = {
        "buyer_asking_price": "buyer_asking_price_cents",
        "property_description": "property_description",
        "estimated_arv": "estimated_arv_cents",
        "estimated_renovation_cost": "estimated_renovation_cents",
        "buyer_earnest_money": "buyer_earnest_money_cents",
        "closing_deadline": "closing_deadline",
        "property_information": "property_information",
        "additional_terms": "additional_terms",
        "sale_basis": "sale_basis",
        "disclosure_text": "disclosure_text",
        "contract_document_id": "contract_document_id",
    }
    _MONEY_FIELD_COLUMNS = {
        "buyer_asking_price_cents",
        "estimated_arv_cents",
        "estimated_renovation_cents",
        "buyer_earnest_money_cents",
    }

    async def _find_distribution_row(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Find the active distribution covering a lead (primary or joint)."""
        row = await self.db.fetchrow(
            f"""
            SELECT d.* FROM buyer_distributions d
            WHERE d.deleted_at IS NULL
              AND ($2::TEXT IS NULL OR {shared_org_visibility_sql('$2', 'd.organization_id')})
              AND (
                d.lead_id = $1
                OR EXISTS (
                    SELECT 1 FROM buyer_distribution_leads dl
                    WHERE dl.distribution_id = d.id AND dl.lead_id = $1
                )
              )
            ORDER BY d.updated_at DESC
            LIMIT 1
            """,
            lead_id, organization_id,
        )
        return dict(row) if row is not None else None

    async def _coverage_lead_ids(self, distribution_id: str) -> list[str]:
        rows = await self.db.fetch(
            """
            SELECT lead_id FROM buyer_distribution_leads
            WHERE distribution_id = $1
            ORDER BY position ASC, lead_id ASC
            """,
            distribution_id,
        )
        return [r["lead_id"] for r in rows]

    async def _approved_documents(self, distribution_id: str) -> list[dict]:
        rows = await self.db.fetch(
            """
            SELECT id, document_id, title, filename, storage_key, is_sensitive,
                   approved_by, approved_at
            FROM buyer_distribution_documents
            WHERE distribution_id = $1 AND deleted_at IS NULL
            ORDER BY created_at ASC, id ASC
            """,
            distribution_id,
        )
        docs: list[dict] = []
        for r in rows:
            doc = dict(r)
            doc["is_sensitive"] = bool(doc.get("is_sensitive"))
            docs.append(doc)
        return docs

    async def _list_available_documents(
        self, lead_ids: list[str], organization_id: Optional[str] = None
    ) -> list[dict]:
        if not lead_ids:
            return []
        rows = await self.db.fetch(
            f"""
            SELECT id, title, kind, template_key, status, pdf_storage_key
            FROM documents
            WHERE deleted_at IS NULL
              AND lead_id = ANY($1::TEXT[])
              AND ($2::TEXT IS NULL OR {shared_org_visibility_sql('$2')})
            ORDER BY created_at DESC, id DESC
            """,
            lead_ids, organization_id,
        )
        out: list[dict] = []
        for row in rows:
            doc = dict(row)
            kind = doc.get("kind")
            out.append({
                "id": doc["id"],
                "title": doc.get("title"),
                "kind": kind,
                "template_key": doc.get("template_key"),
                "status": doc.get("status"),
                "has_pdf": bool(doc.get("pdf_storage_key")),
                "sensitive": kind == "envelope",
            })
        return out

    def _hydrate_distribution(
        self, row: dict, lead_ids: list[str], approved_docs: list[dict],
        available_docs: list[dict],
    ) -> dict:
        """Build the API/snapshot dict from a DB row plus related rows."""
        price_cents = row.get("buyer_asking_price_cents")
        missing: list[str] = []
        if price_cents is None or int(price_cents) <= 0:
            missing.append(MISSING_BUYER_ASKING_PRICE)
        api = dict(row)
        api.update({
            "lead_ids": lead_ids,
            "buyer_asking_price": cents_to_dollars(price_cents),
            "estimated_arv": cents_to_dollars(row.get("estimated_arv_cents")),
            "estimated_renovation_cost": cents_to_dollars(row.get("estimated_renovation_cents")),
            "buyer_earnest_money": cents_to_dollars(row.get("buyer_earnest_money_cents")),
            "sale_basis": row.get("sale_basis") or SALE_BASIS_ASSIGNABLE_CONTRACT,
            "effective_disclosure": effective_sale_disclosure(
                row.get("sale_basis"), row.get("disclosure_text")
            ),
            "version": int(row.get("version") or 1),
            "missing_required_fields": missing,
            "approved_documents": approved_docs,
            "available_documents": available_docs,
            # Keep raw cents keys (already on `row` for DB columns) so service
            # snapshot builders never re-derive via floats.
            "buyer_asking_price_cents": price_cents,
        })
        return api

    async def get_distribution_for_lead(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Hydrated buyer-facing distribution covering a lead, if any."""
        row = await self._find_distribution_row(lead_id, organization_id)
        if row is None:
            return None
        lead_ids = await self._coverage_lead_ids(row["id"]) or [row["lead_id"]]
        approved = await self._approved_documents(row["id"])
        available = await self._list_available_documents(
            lead_ids, row.get("organization_id") or organization_id
        )
        return self._hydrate_distribution(row, lead_ids, approved, available)

    async def _get_distribution_by_id(self, distribution_id: str) -> Optional[dict]:
        row = await self.db.fetchrow(
            "SELECT * FROM buyer_distributions WHERE id = $1 AND deleted_at IS NULL",
            distribution_id,
        )
        if row is None:
            return None
        row = dict(row)
        lead_ids = await self._coverage_lead_ids(row["id"]) or [row["lead_id"]]
        approved = await self._approved_documents(row["id"])
        available = await self._list_available_documents(
            lead_ids, row.get("organization_id")
        )
        return self._hydrate_distribution(row, lead_ids, approved, available)

    async def _resolve_contract_document_id(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[str]:
        """Latest envelope document for the lead, when one exists."""
        row = await self.db.fetchrow(
            f"""
            SELECT id FROM documents
            WHERE lead_id = $1 AND deleted_at IS NULL AND kind = 'envelope'
              AND ($2::TEXT IS NULL OR {shared_org_visibility_sql('$2')})
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            lead_id, organization_id,
        )
        return row["id"] if row is not None else None

    async def _ensure_distribution_for_lead(
        self, lead_id: str, lead: Optional[dict] = None,
        actor_id: Optional[str] = None,
    ) -> Optional[dict]:
        """Create a blank buyer-facing distribution when a blast is queued.

        Intentionally leaves the asking price NULL — the acquisition price is
        never copied in as a default. Linking the record at queue time surfaces
        the buyer-facing terms as a required review step for the admin.
        """
        try:
            existing = await self._find_distribution_row(lead_id)
            if existing is not None:
                return existing
            lead_row = lead or await self.db.fetchrow(
                "SELECT id, organization_id FROM leads WHERE id = $1 AND deleted_at IS NULL",
                lead_id,
            )
            if lead_row is None:
                return None
            lead_org = lead_row.get("organization_id")
            contract_document_id = await self._resolve_contract_document_id(lead_id, lead_org)
            now = datetime.now(timezone.utc).isoformat()
            distribution_id = str(uuid.uuid4())
            async with transaction(self.db) as conn:
                await conn.execute(
                    """
                    INSERT INTO buyer_distributions (
                        id, organization_id, lead_id, contract_document_id,
                        contract_key, sale_basis, version, created_by,
                        created_at, updated_at
                    ) VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8, $8)
                    """,
                    distribution_id, lead_org, lead_id, contract_document_id,
                    lead_id, SALE_BASIS_ASSIGNABLE_CONTRACT, actor_id, now,
                )
                await conn.execute(
                    """
                    INSERT INTO buyer_distribution_leads (
                        distribution_id, lead_id, position
                    ) VALUES ($1, $2, 0)
                    """,
                    distribution_id, lead_id,
                )
            return await self._get_distribution_by_id(distribution_id)
        except Exception:
            # Queueing the blast must never fail because distribution
            # bootstrapping hit an unexpected DB state; preview will show the
            # legacy/missing-terms review gate until an admin saves terms.
            logger.exception("Failed to bootstrap buyer distribution for lead %s", lead_id)
            return None

    async def _validate_coverage_leads(
        self, conn, lead_ids: list[str], organization_id: Optional[str]
    ) -> dict[str, dict]:
        rows = await conn.fetch(
            """
            SELECT id, address, organization_id FROM leads
            WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL
            """,
            lead_ids,
        )
        by_id = {r["id"]: dict(r) for r in rows}
        for lid in lead_ids:
            row = by_id.get(lid)
            if row is None:
                raise BuyerDistributionValidationError(
                    "One or more covered properties were not found."
                )
            if organization_id and row.get("organization_id") not in (None, organization_id):
                raise BuyerDistributionValidationError(
                    "One or more covered properties are outside your organization."
                )
        return by_id

    async def _prepare_approved_documents(
        self, conn, document_ids: list[str], coverage: list[str],
        organization_id: Optional[str], allow_sensitive: bool,
    ) -> list[dict]:
        if not document_ids:
            return []
        rows = await conn.fetch(
            """
            SELECT id, lead_id, organization_id, kind, template_key, title,
                   pdf_storage_key
            FROM documents
            WHERE id = ANY($1::TEXT[]) AND deleted_at IS NULL
            """,
            document_ids,
        )
        by_id = {r["id"]: dict(r) for r in rows}
        coverage_set = set(coverage)
        prepared: list[dict] = []
        for doc_id in document_ids:
            doc = by_id.get(doc_id)
            if (
                doc is None
                or doc.get("lead_id") not in coverage_set
                or (
                    organization_id
                    and doc.get("organization_id") not in (None, organization_id)
                )
            ):
                raise BuyerDistributionValidationError(
                    "One or more selected buyer-facing documents are not available for this property."
                )
            if not doc.get("pdf_storage_key"):
                raise BuyerDistributionValidationError(
                    "Selected buyer-facing documents must have a stored PDF."
                )
            sensitive = doc.get("kind") == "envelope"
            if sensitive and not allow_sensitive:
                raise BuyerDistributionValidationError(
                    "Original signed/envelope contracts are restricted and are not "
                    "attached by default; explicitly authorize sensitive documents to include one."
                )
            title = (doc.get("title") or "").strip() or "Document"
            base = title.replace("/", "_").replace("\\", "_")
            filename = base if base.lower().endswith(".pdf") else f"{base}.pdf"
            prepared.append({
                "document_id": doc_id,
                "title": doc.get("title"),
                "filename": filename,
                "storage_key": doc["pdf_storage_key"],
                "is_sensitive": sensitive,
            })
        return prepared

    async def update_distribution(
        self,
        lead_id: str,
        fields: dict,
        organization_id: Optional[str] = None,
        actor_id: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Create/update the buyer-facing distribution for a lead/contract.

        `fields` are the validated BuyerDistributionUpdateRequest dump
        (exclude_unset semantics): money values are already integer cents.
        Creates a blank distribution linked to the lead's contract when none
        exists. Material changes bump `version` and reset any active
        awaiting/pending blasts for covered leads so they cannot dispatch
        stale approved content. Returns the hydrated distribution, or None
        when the lead does not exist / is out of org.
        """
        lead_row = await self.db.fetchrow(
            "SELECT id, address, organization_id FROM leads "
            "WHERE id = $1 AND deleted_at IS NULL",
            lead_id,
        )
        if lead_row is None:
            return None
        if organization_id and lead_row.get("organization_id") not in (None, organization_id):
            return None
        org = lead_row.get("organization_id")

        mapped_updates: dict[str, object] = {}
        for field, column in self._DISTRIBUTION_FIELD_COLUMNS.items():
            if field in fields:
                value = fields[field]
                if column in self._MONEY_FIELD_COLUMNS and value is not None:
                    value = int(value)
                mapped_updates[column] = value

        requested_coverage = fields.get("lead_ids")
        docs_provided = "approved_document_ids" in fields and fields["approved_document_ids"] is not None
        allow_sensitive = bool(fields.get("allow_sensitive_documents", False))
        now = datetime.now(timezone.utc).isoformat()

        existing = await self.get_distribution_for_lead(lead_id, organization_id=organization_id)
        invalidate_coverage: list[str] = []

        async with transaction(self.db) as conn:
            if existing is not None:
                distribution_id = existing["id"]
                coverage = list(requested_coverage) if requested_coverage is not None else list(existing["lead_ids"])
                if not coverage:
                    coverage = [lead_id]
                if lead_id not in coverage:
                    coverage.insert(0, lead_id)
                await self._validate_coverage_leads(conn, coverage, org)
                new_contract_key = "|".join(sorted(coverage)) if len(coverage) > 1 else coverage[0]

                # Merge current persisted values with requested updates.
                new_values: dict[str, object] = {
                    "lead_id": (
                        existing["lead_id"]
                        if existing["lead_id"] in coverage
                        else coverage[0]
                    ),
                    "contract_document_id": existing.get("contract_document_id"),
                    "contract_key": existing.get("contract_key"),
                    "buyer_asking_price_cents": existing.get("buyer_asking_price_cents"),
                    "property_description": existing.get("property_description"),
                    "estimated_arv_cents": existing.get("estimated_arv_cents"),
                    "estimated_renovation_cents": existing.get("estimated_renovation_cents"),
                    "buyer_earnest_money_cents": existing.get("buyer_earnest_money_cents"),
                    "closing_deadline": existing.get("closing_deadline"),
                    "property_information": existing.get("property_information"),
                    "additional_terms": existing.get("additional_terms"),
                    "sale_basis": existing.get("sale_basis") or SALE_BASIS_ASSIGNABLE_CONTRACT,
                    "disclosure_text": existing.get("disclosure_text"),
                }
                new_values.update(mapped_updates)
                if "sale_basis" in mapped_updates and mapped_updates["sale_basis"] is None:
                    new_values["sale_basis"] = SALE_BASIS_ASSIGNABLE_CONTRACT
                if new_values["sale_basis"] not in VALID_SALE_BASES:
                    raise BuyerDistributionValidationError(
                        f"sale_basis must be one of {', '.join(VALID_SALE_BASES)}"
                    )
                new_values["contract_key"] = new_contract_key

                material = False
                for column in (
                    "lead_id", "contract_document_id", "contract_key",
                    "buyer_asking_price_cents", "property_description",
                    "estimated_arv_cents", "estimated_renovation_cents",
                    "buyer_earnest_money_cents", "closing_deadline",
                    "property_information", "additional_terms", "sale_basis",
                    "disclosure_text",
                ):
                    old = existing.get(column)
                    if column in self._MONEY_FIELD_COLUMNS and old is not None:
                        old = int(old)
                    if old != new_values.get(column):
                        material = True
                        break
                if list(existing["lead_ids"]) != coverage:
                    material = True

                prepared_docs: Optional[list[dict]] = None
                docs_changed = False
                if docs_provided:
                    prepared_docs = await self._prepare_approved_documents(
                        conn, fields["approved_document_ids"], coverage, org, allow_sensitive,
                    )
                    old_doc_ids = [
                        d.get("document_id") for d in existing.get("approved_documents", [])
                    ]
                    new_doc_ids = [d["document_id"] for d in prepared_docs]
                    docs_changed = old_doc_ids != new_doc_ids

                if material or docs_changed:
                    version = int(existing.get("version") or 1) + 1
                    updated_at = now
                else:
                    version = int(existing.get("version") or 1)
                    updated_at = existing.get("updated_at") or now

                await conn.execute(
                    """
                    UPDATE buyer_distributions
                    SET lead_id = $2, contract_document_id = $3, contract_key = $4,
                        buyer_asking_price_cents = $5, property_description = $6,
                        estimated_arv_cents = $7, estimated_renovation_cents = $8,
                        buyer_earnest_money_cents = $9, closing_deadline = $10,
                        property_information = $11, additional_terms = $12,
                        sale_basis = $13, disclosure_text = $14, version = $15,
                        updated_at = $16
                    WHERE id = $1 AND deleted_at IS NULL
                    """,
                    distribution_id, new_values["lead_id"],
                    new_values["contract_document_id"], new_values["contract_key"],
                    new_values["buyer_asking_price_cents"],
                    new_values["property_description"],
                    new_values["estimated_arv_cents"],
                    new_values["estimated_renovation_cents"],
                    new_values["buyer_earnest_money_cents"],
                    new_values["closing_deadline"], new_values["property_information"],
                    new_values["additional_terms"], new_values["sale_basis"],
                    new_values["disclosure_text"], version, updated_at,
                )

                if list(existing["lead_ids"]) != coverage:
                    await conn.execute(
                        "DELETE FROM buyer_distribution_leads WHERE distribution_id = $1",
                        distribution_id,
                    )
                    for position, covered in enumerate(coverage):
                        await conn.execute(
                            """
                            INSERT INTO buyer_distribution_leads (
                                distribution_id, lead_id, position
                            ) VALUES ($1, $2, $3)
                            """,
                            distribution_id, covered, position,
                        )

                if docs_changed and prepared_docs is not None:
                    await conn.execute(
                        """
                        UPDATE buyer_distribution_documents
                        SET deleted_at = $2
                        WHERE distribution_id = $1 AND deleted_at IS NULL
                        """,
                        distribution_id, now,
                    )
                    for doc in prepared_docs:
                        await conn.execute(
                            """
                            INSERT INTO buyer_distribution_documents (
                                id, distribution_id, document_id, title, filename,
                                storage_key, is_sensitive, approved_by, approved_at,
                                created_at
                            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
                            """,
                            str(uuid.uuid4()), distribution_id,
                            doc["document_id"], doc["title"], doc["filename"],
                            doc["storage_key"], 1 if doc["is_sensitive"] else 0,
                            actor_id, now,
                        )

                if material or docs_changed:
                    invalidate_coverage = list(set(existing["lead_ids"]) | set(coverage))
            else:
                coverage = list(requested_coverage) if requested_coverage is not None else [lead_id]
                if not coverage:
                    coverage = [lead_id]
                if lead_id not in coverage:
                    coverage.insert(0, lead_id)
                await self._validate_coverage_leads(conn, coverage, org)
                contract_document_id = (
                    mapped_updates.get("contract_document_id")
                    if "contract_document_id" in mapped_updates
                    else await self._resolve_contract_document_id(lead_id, org)
                )
                contract_key = "|".join(sorted(coverage)) if len(coverage) > 1 else coverage[0]
                existing_key = await conn.fetchrow(
                    """
                    SELECT id FROM buyer_distributions
                    WHERE contract_key = $1 AND deleted_at IS NULL
                    """,
                    contract_key,
                )
                if existing_key is not None:
                    raise BuyerDistributionValidationError(
                        "A buyer-facing distribution already exists for this contract."
                    )
                distribution_id = str(uuid.uuid4())
                new_values = {
                    "lead_id": lead_id,
                    "contract_document_id": contract_document_id,
                    "contract_key": contract_key,
                    "buyer_asking_price_cents": mapped_updates.get("buyer_asking_price_cents"),
                    "property_description": mapped_updates.get("property_description"),
                    "estimated_arv_cents": mapped_updates.get("estimated_arv_cents"),
                    "estimated_renovation_cents": mapped_updates.get("estimated_renovation_cents"),
                    "buyer_earnest_money_cents": mapped_updates.get("buyer_earnest_money_cents"),
                    "closing_deadline": mapped_updates.get("closing_deadline"),
                    "property_information": mapped_updates.get("property_information"),
                    "additional_terms": mapped_updates.get("additional_terms"),
                    "sale_basis": mapped_updates.get("sale_basis") or SALE_BASIS_ASSIGNABLE_CONTRACT,
                    "disclosure_text": mapped_updates.get("disclosure_text"),
                }
                if new_values["sale_basis"] not in VALID_SALE_BASES:
                    raise BuyerDistributionValidationError(
                        f"sale_basis must be one of {', '.join(VALID_SALE_BASES)}"
                    )
                await conn.execute(
                    """
                    INSERT INTO buyer_distributions (
                        id, organization_id, lead_id, contract_document_id,
                        contract_key, buyer_asking_price_cents,
                        property_description, estimated_arv_cents,
                        estimated_renovation_cents, buyer_earnest_money_cents,
                        closing_deadline, property_information, additional_terms,
                        sale_basis, disclosure_text, version, created_by,
                        created_at, updated_at
                    ) VALUES (
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                        $14, $15, 1, $16, $17, $17
                    )
                    """,
                    distribution_id, org, new_values["lead_id"],
                    new_values["contract_document_id"], new_values["contract_key"],
                    new_values["buyer_asking_price_cents"],
                    new_values["property_description"], new_values["estimated_arv_cents"],
                    new_values["estimated_renovation_cents"],
                    new_values["buyer_earnest_money_cents"],
                    new_values["closing_deadline"], new_values["property_information"],
                    new_values["additional_terms"], new_values["sale_basis"],
                    new_values["disclosure_text"], actor_id, now,
                )
                for position, covered in enumerate(coverage):
                    await conn.execute(
                        """
                        INSERT INTO buyer_distribution_leads (
                            distribution_id, lead_id, position
                        ) VALUES ($1, $2, $3)
                        """,
                        distribution_id, covered, position,
                    )
                if docs_provided:
                    prepared_docs = await self._prepare_approved_documents(
                        conn, fields["approved_document_ids"], coverage, org, allow_sensitive,
                    )
                    for doc in prepared_docs:
                        await conn.execute(
                            """
                            INSERT INTO buyer_distribution_documents (
                                id, distribution_id, document_id, title, filename,
                                storage_key, is_sensitive, approved_by, approved_at,
                                created_at
                            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
                            """,
                            str(uuid.uuid4()), distribution_id,
                            doc["document_id"], doc["title"], doc["filename"],
                            doc["storage_key"], 1 if doc["is_sensitive"] else 0,
                            actor_id, now,
                        )
                invalidate_coverage = []

            if invalidate_coverage:
                # A material edit invalidates existing approvals: any active
                # pending blast for a covered lead returns to awaiting_approval
                # with its snapshot cleared so stale approved content can never
                # dispatch silently.
                await conn.execute(
                    """
                    UPDATE blast_queue
                    SET status = 'awaiting_approval', subject = NULL, html_body = NULL,
                        snapshot_json = NULL, attachments_json = NULL,
                        buyer_asking_price_cents = NULL, preview_hash = NULL,
                        approved_by = NULL, approved_at = NULL, started_at = NULL,
                        error = CASE WHEN status = 'pending'
                            THEN 'Buyer-facing terms changed — review before sending'
                            ELSE error END
                    WHERE lead_id = ANY($1::TEXT[])
                      AND status IN ('awaiting_approval', 'pending')
                    """,
                    invalidate_coverage,
                )

        return await self.get_distribution_for_lead(lead_id, organization_id=organization_id)

    async def _coverage_addresses(self, distribution: Optional[dict]) -> list[str]:
        if distribution is None:
            return []
        lead_ids = distribution.get("lead_ids") or []
        rows = await self.db.fetch(
            """
            SELECT l.id, l.address
            FROM buyer_distribution_leads dl
            JOIN leads l ON l.id = dl.lead_id
            WHERE dl.distribution_id = $1 AND l.deleted_at IS NULL
            ORDER BY dl.position ASC, l.id ASC
            """,
            distribution["id"],
        )
        addr_by_id = {r["id"]: r.get("address") for r in rows}
        if not addr_by_id:
            addr_by_id = {distribution["lead_id"]: None}
            lead_row = await self.db.fetchrow(
                "SELECT id, address FROM leads WHERE id = $1 AND deleted_at IS NULL",
                distribution["lead_id"],
            )
            if lead_row is not None:
                addr_by_id[lead_row["id"]] = lead_row.get("address")
        ordered_ids = lead_ids or list(addr_by_id.keys())
        addresses = [addr_by_id.get(lid) for lid in ordered_ids]
        return [addr for addr in addresses if addr]

    async def _phase5d_preview_context(
        self,
        row: dict,
        organization_id: Optional[str],
        distribution: Optional[dict],
        *,
        snapshot: Optional[dict] = None,
    ) -> dict:
        """Readiness and stale-approval information for Phase 5D previews."""
        from core.feature_flags import phase5d_enabled
        if not phase5d_enabled():
            return {
                "marketing_readiness": None,
                "marketing_blockers": [],
                "approval_invalidated": False,
                "approval_invalidated_reason": None,
            }
        from deal_workflow.readiness import (
            approval_context_hash,
            evaluate_marketing_readiness,
        )
        recipient_count = int(row.get("recipient_count") or 0)
        readiness = await evaluate_marketing_readiness(
            self.db,
            organization_id or row.get("organization_id"),
            row["lead_id"],
            distribution=distribution,
            recipient_count=recipient_count,
        )
        blockers = list(readiness.get("blockers") or [])
        invalidated = False
        reason = None
        if snapshot is not None and row.get("status") in ("pending", "in_progress"):
            stored = snapshot.get("approval_context") if isinstance(snapshot, dict) else None
            if not isinstance(stored, dict) or not stored.get("hash"):
                invalidated = True
                reason = "Approval predates current Phase 5D validation; review before dispatch."
            else:
                recipients = await self.db.fetch(
                    "SELECT email FROM blast_recipients WHERE blast_id = $1",
                    row["id"],
                )
                current_hash = approval_context_hash(
                    readiness, [r["email"] for r in recipients if r.get("email")]
                )
                if not readiness.get("ready") or current_hash != stored.get("hash"):
                    invalidated = True
                    reason = (
                        blockers[0].get("message")
                        if blockers
                        else "Material deal, distribution, recipient, or authorization changes invalidated this approval."
                    )
        return {
            "marketing_readiness": readiness,
            "marketing_blockers": blockers,
            "approval_invalidated": invalidated,
            "approval_invalidated_reason": reason,
        }

    async def _build_blast_preview_context(
        self, row: dict, organization_id: Optional[str] = None
    ) -> tuple[dict, Optional[dict]]:
        """Build the exact preview payload (and snapshot for awaiting rows)."""
        status = row.get("status") or "awaiting_approval"
        recipient_count = int(row.get("recipient_count") or 0)
        stored_snapshot_raw = row.get("snapshot_json")

        if stored_snapshot_raw and status != "awaiting_approval":
            try:
                snapshot = json.loads(stored_snapshot_raw)
            except Exception:
                snapshot = {}
            subject = row.get("subject") or ""
            html_body = row.get("html_body") or ""
            price_cents = snapshot.get("buyer_asking_price_cents")
            attachments = [
                {
                    "document_id": a.get("document_id"),
                    "title": a.get("title"),
                    "filename": a.get("filename") or "document.pdf",
                    "is_sensitive": bool(a.get("is_sensitive")),
                }
                for a in (snapshot.get("attachments") or [])
            ]
            preview = {
                "blast_id": row["id"],
                "lead_id": row.get("lead_id"),
                "lead_addresses": snapshot.get("addresses") or [],
                "status": status,
                "recipient_count": recipient_count,
                "subject": subject,
                "html_body": html_body,
                "buyer_asking_price": cents_to_dollars(price_cents),
                "buyer_asking_price_display": format_cents_display(price_cents) or "Not set",
                "selected_attachments": attachments,
                "missing_required_fields": [],
                "can_approve": False,
                "preview_hash": row.get("preview_hash") or compute_preview_hash(
                    subject, html_body, snapshot
                ),
                "distribution": None,
                "available_documents": [],
            }
            preview.update(
                await self._phase5d_preview_context(
                    row, organization_id, None, snapshot=snapshot
                )
            )
            return preview, None

        org = organization_id or row.get("organization_id")
        distribution = await self.get_distribution_for_lead(row["lead_id"], organization_id=org)
        lead_addresses = await self._coverage_addresses(distribution)
        if not lead_addresses:
            lead = await self.db.fetchrow(
                "SELECT id, address FROM leads WHERE id = $1 AND deleted_at IS NULL",
                row["lead_id"],
            )
            if lead is not None and lead.get("address"):
                lead_addresses = [lead["address"]]
        approved_docs = distribution.get("approved_documents", []) if distribution else []
        snapshot = build_distribution_snapshot(
            distribution, lead_addresses, approved_docs,
            distribution_version=distribution.get("version") if distribution else None,
        )
        subject, html_body = render_blast_email(snapshot)
        preview_hash = compute_preview_hash(subject, html_body, snapshot)
        price_cents = snapshot.get("buyer_asking_price_cents")
        missing: list[str] = []
        if price_cents is None or int(price_cents) <= 0:
            missing.append(MISSING_BUYER_ASKING_PRICE)
        if recipient_count <= 0:
            missing.append(MISSING_RECIPIENTS)
        attachments = [
            {
                "document_id": a.get("document_id"),
                "title": a.get("title"),
                "filename": a.get("filename") or "document.pdf",
                "is_sensitive": bool(a.get("is_sensitive")),
            }
            for a in (snapshot.get("attachments") or [])
        ]
        available = (
            distribution.get("available_documents")
            if distribution else await self._list_available_documents([row["lead_id"]], org)
        )
        preview = {
            "blast_id": row["id"],
            "lead_id": row["lead_id"],
            "lead_addresses": lead_addresses,
            "status": status,
            "recipient_count": recipient_count,
            "subject": subject,
            "html_body": html_body,
            "buyer_asking_price": cents_to_dollars(price_cents),
            "buyer_asking_price_display": format_cents_display(price_cents) or "Not set",
            "selected_attachments": attachments,
            "missing_required_fields": missing,
            "can_approve": status == "awaiting_approval" and not missing,
            "preview_hash": preview_hash,
            "distribution": distribution,
            "available_documents": available or [],
        }
        preview.update(
            await self._phase5d_preview_context(row, organization_id, distribution)
        )
        if preview.get("marketing_readiness") is not None and not preview["marketing_readiness"].get("ready"):
            preview["can_approve"] = False
        return preview, snapshot

    async def get_blast_lead_id(
        self, blast_id: str, organization_id: Optional[str] = None
    ) -> Optional[str]:
        """Return the lead id for a blast in scope (for deal-scoped auth)."""
        row = await self._load_blast_row(blast_id, organization_id)
        return row.get("lead_id") if row else None

    async def get_marketing_overview(
        self, lead_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Deal-scoped marketing overview: distribution, latest blast, preview."""
        lead = await self.db.fetchrow(
            "SELECT id, organization_id FROM leads WHERE id = $1 AND deleted_at IS NULL",
            lead_id,
        )
        if lead is None:
            return None
        if organization_id and lead["organization_id"] not in (None, organization_id):
            return None
        distribution = await self.get_distribution_for_lead(
            lead_id, organization_id=organization_id
        )
        blast_row = await self.db.fetchrow(
            """
            SELECT id, lead_id, organization_id, status, recipient_count,
                   sent_count, failed_count, suppressed_count, error,
                   created_at, started_at, completed_at, approved_by,
                   approved_at, distribution_id
            FROM blast_queue
            WHERE lead_id = $1
              AND ($2::TEXT IS NULL OR organization_id = $2)
            ORDER BY created_at DESC
            LIMIT 1
            """,
            lead_id,
            organization_id,
        )
        latest = dict(blast_row) if blast_row is not None else None
        preview = None
        if latest is not None:
            preview = await self.preview_blast(
                latest["id"], organization_id=organization_id
            )
        return {
            "lead_id": lead_id,
            "distribution": distribution,
            "blast": latest,
            "preview": preview,
        }

    async def preview_blast(
        self, blast_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        """Preview exact buyer-blast content + missing required information."""
        row = await self._load_blast_row(blast_id, organization_id)
        if row is None:
            return None
        preview, _snapshot = await self._build_blast_preview_context(row, organization_id)
        return preview

    # ==========================================================================
    # BLAST QUEUE (approval gate + background task dispatch)
    # ==========================================================================

    async def enqueue_blast(
        self,
        lead_id: str,
        organization_id: Optional[str] = None,
        force: bool = False,
        actor_id: Optional[str] = None,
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
        # Cross-org isolation: a tenant admin may only queue blasts for leads
        # in their own organization (or legacy organization-less shared leads).
        if organization_id and lead["organization_id"] not in (None, organization_id):
            return None

        buyers = await self.match_buyers_for_lead(
            lead["address"],
            organization_id=organization_id or lead["organization_id"],
        )

        # Associate the queue item with the lead's buyer-facing distribution.
        # A blank distribution (asking price NULL) is created on demand so the
        # admin sees the missing buyer-facing terms during approval review; the
        # acquisition offer price is never copied into it.
        distribution = await self._ensure_distribution_for_lead(lead_id, lead=lead)
        distribution_id = distribution["id"] if distribution else None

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
                    recipient_count, sent_count, created_at, distribution_id
                ) VALUES ($1, $2, $3, 'awaiting_approval', $4, 0, $5, $6)
                ON CONFLICT (lead_id) WHERE status IN
                    ('awaiting_approval', 'pending', 'in_progress')
                    AND lead_id IS NOT NULL
                DO NOTHING
                RETURNING id, lead_id, organization_id, status, recipient_count, created_at
                """,
                blast_id, lead_id, blast_org, len(buyers), now, distribution_id,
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
                        f"The property at "
                        f"{lead['address'] or 'the property'} matched "
                        f"{len(buyers)} buyer(s). Review buyer-facing pricing and approve it to send."
                    ),
                    entity_type="lead",
                    entity_id=lead_id,
                    link="/buyers",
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
                    link="/buyers",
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
        actor_id: Optional[str] = None,
        preview_hash: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Approve a queued blast, snapshot the approved buyer-facing content,
        and dispatch the email worker.

        Admin-only (enforced by the router). The CAS on `status` means only one
        approval can win, so a double-click or two admins cannot double-send.
        A blast with zero matched buyers stays in the queue but cannot be
        approved — the history table disables the button and this raises a
        state error if called anyway.

        Approval requires a complete buyer-facing distribution (a positive
        buyer-facing asking price; the acquisition offer price is never a
        substitute). When `preview_hash` is supplied it must match the current
        preview: if the terms were edited after the admin previewed them the
        approval is rejected until the admin reviews the updated preview.
        The rendered subject/body, term values, and attachment references are
        stored on the blast row so the worker dispatches exactly what was
        approved, even if the distribution changes afterwards.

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

        preview, snapshot = await self._build_blast_preview_context(row, organization_id)
        missing = preview.get("missing_required_fields") or []
        if missing:
            labels = {
                MISSING_BUYER_ASKING_PRICE: "buyer-facing asking price",
                MISSING_RECIPIENTS: "matched recipients",
            }
            missing_text = ", ".join(labels.get(field, field) for field in missing)
            raise BuyerBlastStateError(
                "Cannot approve blast — missing required buyer-facing information: "
                f"{missing_text}. Review and save the buyer-facing distribution first."
            )
        if snapshot is None:
            raise BuyerBlastStateError(
                "Buyer-facing terms must be reviewed and approved before sending."
            )
        current_hash = preview.get("preview_hash")
        if preview_hash and current_hash and preview_hash != current_hash:
            raise BuyerBlastStateError(
                "Buyer-facing terms changed since this preview was generated — "
                "review the updated preview before approving."
            )

        from core.feature_flags import phase5d_enabled
        if phase5d_enabled():
            from deal_workflow.readiness import (
                approval_context_hash,
                evaluate_marketing_readiness,
            )
            readiness = await evaluate_marketing_readiness(
                self.db,
                organization_id or row.get("organization_id"),
                row["lead_id"],
                recipient_count=int(row.get("recipient_count") or 0),
            )
            if not readiness["ready"]:
                detail = "; ".join(
                    blocker.get("message") or blocker.get("code")
                    for blocker in readiness.get("blockers", [])
                )
                raise BuyerBlastStateError(
                    "Cannot approve blast — Phase 5D buyer-marketing readiness "
                    f"requirements are not met: {detail}"
                )
            recipient_rows = await self.db.fetch(
                "SELECT email FROM blast_recipients WHERE blast_id = $1",
                blast_id,
            )
            snapshot["approval_context"] = {
                "hash": approval_context_hash(
                    readiness,
                    [r["email"] for r in recipient_rows if r.get("email")],
                ),
                "deal_id": readiness.get("deal_id"),
                "distribution_id": readiness.get("distribution_id"),
                "distribution_version": readiness.get("distribution_version"),
                "disposition_owner_id": readiness.get("disposition_owner_id"),
                "approved_by": actor_id,
            }

        snapshot_json = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), default=str)
        attachments_json = json.dumps(
            snapshot.get("attachments") or [], sort_keys=True, separators=(",", ":"), default=str
        )
        now = datetime.now(timezone.utc).isoformat()

        if organization_id:
            changed = await self.db.execute(
                """
                UPDATE blast_queue
                SET status = 'pending', error = NULL,
                    distribution_id = $2, subject = $3, html_body = $4,
                    snapshot_json = $5, attachments_json = $6,
                    buyer_asking_price_cents = $7, preview_hash = $8,
                    approved_by = $9, approved_at = $10
                WHERE id = $1 AND status = 'awaiting_approval'
                  AND organization_id = $11
                """,
                blast_id, snapshot.get("distribution_id"), preview.get("subject"),
                preview.get("html_body"), snapshot_json, attachments_json,
                snapshot.get("buyer_asking_price_cents"), current_hash,
                actor_id, now, organization_id,
            )
        else:
            changed = await self.db.execute(
                """
                UPDATE blast_queue
                SET status = 'pending', error = NULL,
                    distribution_id = $2, subject = $3, html_body = $4,
                    snapshot_json = $5, attachments_json = $6,
                    buyer_asking_price_cents = $7, preview_hash = $8,
                    approved_by = $9, approved_at = $10
                WHERE id = $1 AND status = 'awaiting_approval'
                """,
                blast_id, snapshot.get("distribution_id"), preview.get("subject"),
                preview.get("html_body"), snapshot_json, attachments_json,
                snapshot.get("buyer_asking_price_cents"), current_hash,
                actor_id, now,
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
        if organization_id:
            changed = await self.db.execute(
                """
                UPDATE blast_queue
                SET status = 'cancelled', completed_at = $2, error = 'cancelled by admin'
                WHERE id = $1 AND status = 'awaiting_approval'
                  AND organization_id = $3
                """,
                blast_id, now, organization_id,
            )
        else:
            changed = await self.db.execute(
                """
                UPDATE blast_queue
                SET status = 'cancelled', completed_at = $2, error = 'cancelled by admin'
                WHERE id = $1 AND status = 'awaiting_approval'
                """,
                blast_id, now,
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
                   sent_count, created_at, started_at, completed_at,
                   distribution_id, subject, html_body, snapshot_json,
                   attachments_json, buyer_asking_price_cents, preview_hash,
                   approved_by, approved_at, error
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
            "SELECT id, buyer_id, email, status, error, sent_at, "
            "suppressed_at, suppressed_reason, suppressed_source "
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
        scope_operator_ids: Optional[list[str]] = None,
    ) -> tuple[list[dict], int]:
        """Paginated blast history, newest first, with the lead address joined.

        When scope_operator_ids is provided (non-admin Phase 5D callers), the
        set-based deal-scoped visibility predicate is applied in the same SQL
        query BEFORE counting and pagination (no N+1, no org-wide leakage).
        """
        per_page = min(max(1, per_page), 100)
        offset = (page - 1) * per_page

        where_clauses = ["1 = 1"]
        params: list = []
        param_idx = 1
        if organization_id:
            where_clauses.append(f"bq.organization_id = ${param_idx}")
            params.append(organization_id)
            param_idx += 1
        if scope_operator_ids is not None:
            ids_param = f"${param_idx}::TEXT[]"
            where_clauses.append(
                f"""EXISTS (
                    SELECT 1 FROM deals d
                    JOIN leads dl ON dl.id = d.lead_id AND dl.deleted_at IS NULL
                    LEFT JOIN buyers db ON db.id = d.assignment_buyer_id
                    WHERE d.lead_id = bq.lead_id
                      AND d.organization_id = bq.organization_id
                      AND (
                        dl.assigned_representative_id = ANY({ids_param})
                        OR dl.opportunity_owner_operator_id = ANY({ids_param})
                        OR d.created_by_operator_id = ANY({ids_param})
                        OR d.updated_by_operator_id = ANY({ids_param})
                        OR d.closing_coordinator_operator_id = ANY({ids_param})
                        OR db.assigned_representative_id = ANY({ids_param})
                        OR EXISTS (
                            SELECT 1 FROM deal_responsibilities r
                            WHERE r.deal_id = d.id AND r.operator_id = ANY({ids_param})
                        )
                        OR EXISTS (
                            SELECT 1 FROM deal_collaborators c
                            WHERE c.deal_id = d.id AND c.removed_at IS NULL
                              AND c.operator_id = ANY({ids_param})
                        )
                        OR EXISTS (
                            SELECT 1 FROM relationship_contributions rc
                            WHERE rc.organization_id = d.organization_id
                              AND rc.entity_type = 'deal' AND rc.entity_id = d.id
                              AND rc.operator_id = ANY({ids_param})
                        )
                        OR EXISTS (
                            SELECT 1 FROM deal_buyer_engagements e
                            WHERE e.deal_id = d.id
                              AND (e.created_by_operator_id = ANY({ids_param})
                                   OR e.updated_by_operator_id = ANY({ids_param}))
                        )
                        OR EXISTS (
                            SELECT 1 FROM deal_assignment_agreements a
                            WHERE a.deal_id = d.id
                              AND (a.created_by_operator_id = ANY({ids_param})
                                   OR a.dispatched_by_operator_id = ANY({ids_param})
                                   OR a.executed_recorded_by_operator_id = ANY({ids_param}))
                        )
                      )
                )"""
            )
            params.append(list(scope_operator_ids))
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        total = await self.db.fetchval(
            f"SELECT COUNT(*) FROM blast_queue bq WHERE {where_sql}", *params
        )

        params.extend([per_page, offset])
        rows = await self.db.fetch(
            f"""
            SELECT bq.id, bq.lead_id, bq.organization_id, bq.status,
                   bq.recipient_count, bq.sent_count, bq.failed_count,
                   bq.suppressed_count, bq.error,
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


# ============================================================================
# STRUCTURED INVESTMENT BUY BOXES (migration 085, Task 1.2)
# ============================================================================
# A buyer may hold multiple independent buy boxes. Each box stores its own
# criteria and geography; nothing is flattened onto the buyer, so two boxes
# (e.g. Nashville fix-and-flip vs. Macon buy-and-hold) can never combine their
# price band, renovation tolerance or geography into an artificial match.
#
# Unspecified vs. explicit:
# - NULL scalar = unspecified; empty child list = unspecified (except
#   excluded_zip_codes, where empty means "no exclusions").
# - hard_requirements names criteria that cause automatic exclusion on
#   mismatch; specified criteria not listed are lower-priority preferences.
#   Excluded ZIP codes are always hard exclusions.
# - is_active=0 / archived_at IS NOT NULL exclude a box from active matching;
#   archived boxes stay readable (and duplicated) for historical reference.
# - Manual buy box geography takes precedence over inferred buyer_markets rows
#   (legacy_inference / historical_transaction) without deleting them.

_BUY_BOX_MONEY_FIELDS = (
    "min_acquisition_price",
    "max_acquisition_price",
    "min_arv",
    "max_arv",
    "max_renovation_budget",
    "min_projected_profit",
)
_BUY_BOX_MONEY_COLUMNS = {
    "min_acquisition_price": "min_acquisition_price_cents",
    "max_acquisition_price": "max_acquisition_price_cents",
    "min_arv": "min_arv_cents",
    "max_arv": "max_arv_cents",
    "max_renovation_budget": "max_renovation_budget_cents",
    "min_projected_profit": "min_projected_profit_cents",
}
_BUY_BOX_INT_FIELDS = {
    "min_bedrooms": (0, 100),
    "max_bedrooms": (0, 100),
    "min_square_feet": (0, 10_000_000),
    "max_square_feet": (0, 10_000_000),
    "min_year_built": (1000, 2200),
    "max_year_built": (1000, 2200),
    "min_lot_size_sqft": (0, 100_000_000),
    "max_lot_size_sqft": (0, 100_000_000),
}
_BUY_BOX_FLOAT_FIELDS = {
    "min_bathrooms": (0.0, 100.0),
    "max_bathrooms": (0.0, 100.0),
}
_BUY_BOX_MAX_MONEY_CENTS = 10**13  # mirrors schemas._MAX_MONEY_CENTS

_BUY_BOX_AUDIT_FIELDS = (
    "name",
    "is_active",
    "investment_strategy",
    "coverage_scope",
    "preferred_markets",
    "preferred_zip_codes",
    "excluded_zip_codes",
    "counties",
    "min_acquisition_price",
    "max_acquisition_price",
    "min_arv",
    "max_arv",
    "max_renovation_budget",
    "max_percent_of_arv",
    "min_projected_profit",
    "property_types",
    "min_bedrooms",
    "max_bedrooms",
    "min_bathrooms",
    "max_bathrooms",
    "min_square_feet",
    "max_square_feet",
    "min_year_built",
    "max_year_built",
    "min_lot_size_sqft",
    "max_lot_size_sqft",
    "renovation_severities",
    "occupancy_preferences",
    "funding_preferences",
    "additional_notes",
    "last_confirmed_date",
    "hard_requirements",
)

_BUY_BOX_FIELD_LABELS = {
    "name": "Name",
    "is_active": "Active",
    "investment_strategy": "Strategy",
    "coverage_scope": "Coverage",
    "preferred_markets": "Preferred markets",
    "preferred_zip_codes": "Preferred ZIPs",
    "excluded_zip_codes": "Excluded ZIPs",
    "counties": "Counties",
    "min_acquisition_price": "Minimum acquisition price",
    "max_acquisition_price": "Maximum acquisition price",
    "min_arv": "Minimum ARV",
    "max_arv": "Maximum ARV",
    "max_renovation_budget": "Maximum renovation budget",
    "max_percent_of_arv": "Maximum % of ARV",
    "min_projected_profit": "Minimum projected profit",
    "property_types": "Property types",
    "min_bedrooms": "Minimum bedrooms",
    "max_bedrooms": "Maximum bedrooms",
    "min_bathrooms": "Minimum bathrooms",
    "max_bathrooms": "Maximum bathrooms",
    "min_square_feet": "Minimum square feet",
    "max_square_feet": "Maximum square feet",
    "min_year_built": "Minimum year built",
    "max_year_built": "Maximum year built",
    "min_lot_size_sqft": "Minimum lot size",
    "max_lot_size_sqft": "Maximum lot size",
    "renovation_severities": "Renovation severity",
    "occupancy_preferences": "Occupancy preferences",
    "funding_preferences": "Funding preferences",
    "additional_notes": "Notes",
    "last_confirmed_date": "Last confirmed date",
    "hard_requirements": "Hard requirements",
}

_BUY_BOX_CHILD_TABLES = (
    "buyer_buy_box_property_types",
    "buyer_buy_box_renovation_severities",
    "buyer_buy_box_occupancy_preferences",
    "buyer_buy_box_funding_preferences",
    "buyer_buy_box_markets",
    "buyer_buy_box_zips",
    "buyer_buy_box_counties",
    "buyer_buy_box_requirements",
)

_BUY_BOX_INSERT_SQL = """
INSERT INTO buyer_buy_boxes (
    id, organization_id, buyer_id, name, is_active, investment_strategy,
    coverage_scope,
    min_acquisition_price_cents, max_acquisition_price_cents,
    min_arv_cents, max_arv_cents, max_renovation_budget_cents,
    max_percent_of_arv, min_projected_profit_cents,
    min_bedrooms, max_bedrooms, min_bathrooms, max_bathrooms,
    min_square_feet, max_square_feet, min_year_built, max_year_built,
    min_lot_size_sqft, max_lot_size_sqft,
    additional_notes, last_confirmed_date, archived_at,
    created_at, updated_at,
    created_by_operator_id, created_by_username,
    updated_by_operator_id, updated_by_username
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
    $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33
)
"""

_BUY_BOX_UPDATE_SQL = """
UPDATE buyer_buy_boxes SET
    name = $1, is_active = $2, investment_strategy = $3, coverage_scope = $4,
    min_acquisition_price_cents = $5, max_acquisition_price_cents = $6,
    min_arv_cents = $7, max_arv_cents = $8,
    max_renovation_budget_cents = $9, max_percent_of_arv = $10,
    min_projected_profit_cents = $11,
    min_bedrooms = $12, max_bedrooms = $13,
    min_bathrooms = $14, max_bathrooms = $15,
    min_square_feet = $16, max_square_feet = $17,
    min_year_built = $18, max_year_built = $19,
    min_lot_size_sqft = $20, max_lot_size_sqft = $21,
    additional_notes = $22, last_confirmed_date = $23, archived_at = $24,
    updated_at = $25, updated_by_operator_id = $26, updated_by_username = $27
WHERE id = $28 AND buyer_id = $29
"""

_BUY_BOX_HISTORY_INSERT_SQL = """
INSERT INTO buyer_buy_box_history (
    id, buyer_id, buy_box_id, organization_id, actor_operator_id,
    actor_username, action, changes, summary, created_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
"""

_BUY_BOX_CHILD_INSERT_SQL = {
    "buyer_buy_box_property_types": (
        "property_type",
        "INSERT INTO buyer_buy_box_property_types "
        "(id, organization_id, buy_box_id, property_type, created_at, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $5)",
    ),
    "buyer_buy_box_renovation_severities": (
        "severity",
        "INSERT INTO buyer_buy_box_renovation_severities "
        "(id, organization_id, buy_box_id, severity, created_at, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $5)",
    ),
    "buyer_buy_box_occupancy_preferences": (
        "occupancy_preference",
        "INSERT INTO buyer_buy_box_occupancy_preferences "
        "(id, organization_id, buy_box_id, occupancy_preference, created_at, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $5)",
    ),
    "buyer_buy_box_funding_preferences": (
        "funding_method",
        "INSERT INTO buyer_buy_box_funding_preferences "
        "(id, organization_id, buy_box_id, funding_method, created_at, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $5)",
    ),
    "buyer_buy_box_requirements": (
        "criterion",
        "INSERT INTO buyer_buy_box_requirements "
        "(id, organization_id, buy_box_id, criterion, created_at, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $5)",
    ),
}


def _bb_optional_enum(value: object, allowed: tuple[str, ...], field_name: str) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip().lower()
    if not cleaned:
        return None
    if cleaned not in allowed:
        raise BuyerBuyBoxValidationError(
            f"{field_name} must be one of {', '.join(allowed)}"
        )
    return cleaned


def _bb_enum_list(value: object, allowed: tuple[str, ...], field_name: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_items: list = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raise BuyerBuyBoxValidationError(f"{field_name} must be a list")
    cleaned: set[str] = set()
    for raw in raw_items:
        if raw is None:
            continue
        token = str(raw).strip().lower()
        if not token:
            continue
        if token not in allowed:
            raise BuyerBuyBoxValidationError(
                f"{field_name} contains unsupported value '{token}'"
            )
        cleaned.add(token)
    return [item for item in allowed if item in cleaned]


def _bb_money_cents(raw: object, field_name: str) -> Optional[int]:
    if raw is None:
        return None
    if isinstance(raw, str) and not raw.strip():
        return None
    if isinstance(raw, bool):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a number")
    if isinstance(raw, float) and not math.isfinite(raw):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a finite number")
    try:
        cents = int(round(float(raw)))
    except (TypeError, ValueError):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a number") from None
    if cents < 0:
        raise BuyerBuyBoxValidationError(f"{field_name} cannot be negative")
    if cents > _BUY_BOX_MAX_MONEY_CENTS:
        raise BuyerBuyBoxValidationError(
            f"{field_name} exceeds the maximum supported amount"
        )
    return cents


def _bb_number(raw: object, field_name: str, *, integer: bool, minimum: float, maximum: float,
               exclusive_min: bool = False) -> Optional[int | float]:
    if raw is None:
        return None
    if isinstance(raw, str) and not raw.strip():
        return None
    if isinstance(raw, bool):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a number")
    try:
        number = float(raw)
    except (TypeError, ValueError):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a number") from None
    if not math.isfinite(number):
        raise BuyerBuyBoxValidationError(f"{field_name} must be a finite number")
    if exclusive_min:
        if number <= minimum:
            raise BuyerBuyBoxValidationError(f"{field_name} must be greater than {minimum:g}")
    elif number < minimum:
        raise BuyerBuyBoxValidationError(f"{field_name} must be at least {minimum:g}")
    if number > maximum:
        raise BuyerBuyBoxValidationError(f"{field_name} must be at most {maximum:g}")
    if integer:
        if number != int(number):
            raise BuyerBuyBoxValidationError(f"{field_name} must be a whole number")
        return int(number)
    return number


def _bb_iso_date(raw: object, field_name: str) -> Optional[str]:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    try:
        return date_type.fromisoformat(cleaned).isoformat()
    except ValueError:
        raise BuyerBuyBoxValidationError(
            f"{field_name} must be an ISO date (YYYY-MM-DD)"
        ) from None


def _bb_markets(raw: object) -> list[dict]:
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple, set)):
        raise BuyerBuyBoxValidationError("preferred_markets must be a list of markets")
    items: list = []
    for item in raw:
        if hasattr(item, "model_dump"):
            items.append(item.model_dump())
        else:
            items.append(item)
    pairs = normalize_market_selections(items)
    if len(pairs) == 0 and items:
        # Invalid entries are rejected rather than silently dropped when the
        # caller explicitly supplied markets.
        raise BuyerBuyBoxValidationError(
            "preferred_markets contains an invalid market entry"
        )
    normalized = [{"city": city, "state": state} for city, state in pairs]
    return sorted(normalized, key=lambda m: (m["state"], (m["city"] or "").lower()))


def _bb_counties(raw: object) -> list[dict]:
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple, set)):
        raise BuyerBuyBoxValidationError("counties must be a list of counties")
    by_key: dict[tuple[str, str], dict] = {}
    for item in raw:
        if hasattr(item, "model_dump"):
            item = item.model_dump()
        if isinstance(item, dict):
            county_raw = item.get("county")
            state_raw = item.get("state")
        elif isinstance(item, str):
            parts = [part.strip() for part in item.split(",")]
            if len(parts) != 2:
                raise BuyerBuyBoxValidationError(
                    "counties must be provided as {county, state} or 'County, ST'"
                )
            county_raw, state_raw = parts
        else:
            raise BuyerBuyBoxValidationError("counties contains an invalid entry")
        try:
            county = normalize_buy_box_county(county_raw)
        except ValueError as exc:
            raise BuyerBuyBoxValidationError(str(exc)) from None
        state = normalize_state(state_raw)
        if state is None:
            raise BuyerBuyBoxValidationError(
                "county state must be a 2-letter US abbreviation"
            )
        key = (state, county.lower())
        if key not in by_key:
            by_key[key] = {"county": county, "state": state}
    return sorted(by_key.values(), key=lambda c: (c["state"], c["county"].lower()))


def _bb_zips(raw: object, field_name: str) -> list[str]:
    try:
        return normalize_buy_box_zip_list(raw, field_name)
    except ValueError as exc:
        raise BuyerBuyBoxValidationError(str(exc)) from None


def _bb_empty_state() -> dict:
    state: dict = {
        "name": None,
        "is_active": True,
        "investment_strategy": None,
        "coverage_scope": BUY_BOX_COVERAGE_LOCAL,
        "preferred_markets": [],
        "preferred_zip_codes": [],
        "excluded_zip_codes": [],
        "counties": [],
        "max_percent_of_arv": None,
        "property_types": [],
        "renovation_severities": [],
        "occupancy_preferences": [],
        "funding_preferences": [],
        "additional_notes": None,
        "last_confirmed_date": None,
        "hard_requirements": list(DEFAULT_BUY_BOX_HARD_REQUIREMENTS),
    }
    for field in _BUY_BOX_MONEY_FIELDS:
        state[field] = None
    for field in _BUY_BOX_INT_FIELDS:
        state[field] = None
    for field in _BUY_BOX_FLOAT_FIELDS:
        state[field] = None
    return state


def _bb_clone_state(state: dict) -> dict:
    cloned: dict = {}
    for key, value in state.items():
        if isinstance(value, list):
            cloned[key] = [
                dict(item) if isinstance(item, dict) else item for item in value
            ]
        else:
            cloned[key] = value
    return cloned


def _bb_state_from_db(row: dict, children: dict) -> dict:
    state = _bb_empty_state()
    state["name"] = row.get("name")
    state["is_active"] = bool(row.get("is_active"))
    state["investment_strategy"] = row.get("investment_strategy")
    state["coverage_scope"] = row.get("coverage_scope") or BUY_BOX_COVERAGE_LOCAL
    for field, column in _BUY_BOX_MONEY_COLUMNS.items():
        value = row.get(column)
        state[field] = int(value) if value is not None else None
    for field in _BUY_BOX_INT_FIELDS:
        value = row.get(field)
        state[field] = int(value) if value is not None else None
    for field in _BUY_BOX_FLOAT_FIELDS:
        value = row.get(field)
        state[field] = float(value) if value is not None else None
    pct = row.get("max_percent_of_arv")
    state["max_percent_of_arv"] = float(pct) if pct is not None else None
    state["additional_notes"] = row.get("additional_notes")
    state["last_confirmed_date"] = row.get("last_confirmed_date")

    state["preferred_markets"] = sorted(
        (
            {"id": r["id"], "city": r.get("city"), "state": r["state"]}
            for r in children.get("markets", [])
        ),
        key=lambda m: (m["state"], (m["city"] or "").lower()),
    )
    state["counties"] = sorted(
        (
            {"id": r["id"], "county": r["county"], "state": r["state"]}
            for r in children.get("counties", [])
        ),
        key=lambda c: (c["state"], c["county"].lower()),
    )
    zips = children.get("zips", [])
    state["preferred_zip_codes"] = sorted(
        {r["zip_code"] for r in zips if r.get("kind") == "preferred"}
    )
    state["excluded_zip_codes"] = sorted(
        {r["zip_code"] for r in zips if r.get("kind") == "excluded"}
    )
    state["property_types"] = [
        item for item in BUY_BOX_PROPERTY_TYPES
        if item in {r.get("property_type") for r in children.get("property_types", [])}
    ]
    state["renovation_severities"] = [
        item for item in BUY_BOX_RENOVATION_SEVERITIES
        if item in {r.get("severity") for r in children.get("renovation_severities", [])}
    ]
    state["occupancy_preferences"] = [
        item for item in BUY_BOX_OCCUPANCY_PREFERENCES
        if item in {r.get("occupancy_preference") for r in children.get("occupancy_preferences", [])}
    ]
    state["funding_preferences"] = [
        item for item in VALID_FUNDING_METHODS
        if item in {r.get("funding_method") for r in children.get("funding_preferences", [])}
    ]
    state["hard_requirements"] = [
        item for item in BUY_BOX_CRITERIA
        if item in {r.get("criterion") for r in children.get("hard_requirements", [])}
    ]
    return state


def _bb_apply_fields(base_state: dict, fields: dict, *, creating: bool) -> dict:
    state = _bb_clone_state(base_state)

    if "name" in fields:
        cleaned = " ".join(str(fields.get("name") or "").strip().split())
        if not cleaned:
            raise BuyerBuyBoxValidationError("name is required and cannot be empty")
        if len(cleaned) > 200:
            raise BuyerBuyBoxValidationError("name must be 200 characters or fewer")
        state["name"] = cleaned
    elif creating:
        raise BuyerBuyBoxValidationError("name is required")

    if "is_active" in fields:
        raw = fields.get("is_active")
        if raw is None:
            if creating:
                state["is_active"] = True
            else:
                raise BuyerBuyBoxValidationError("is_active cannot be null")
        else:
            state["is_active"] = bool(raw)

    if "investment_strategy" in fields:
        state["investment_strategy"] = _bb_optional_enum(
            fields.get("investment_strategy"),
            VALID_INVESTMENT_STRATEGIES,
            "investment_strategy",
        )

    if "coverage_scope" in fields:
        raw_scope = fields.get("coverage_scope")
        scope = _bb_optional_enum(raw_scope, BUY_BOX_COVERAGE_SCOPES, "coverage_scope")
        state["coverage_scope"] = scope or BUY_BOX_COVERAGE_LOCAL

    if "preferred_markets" in fields:
        state["preferred_markets"] = _bb_markets(fields.get("preferred_markets"))
    if "preferred_zip_codes" in fields:
        state["preferred_zip_codes"] = _bb_zips(
            fields.get("preferred_zip_codes"), "preferred_zip_codes"
        )
    if "excluded_zip_codes" in fields:
        state["excluded_zip_codes"] = _bb_zips(
            fields.get("excluded_zip_codes"), "excluded_zip_codes"
        )
    if "counties" in fields:
        state["counties"] = _bb_counties(fields.get("counties"))

    for field in _BUY_BOX_MONEY_FIELDS:
        if field in fields:
            state[field] = _bb_money_cents(fields.get(field), field)

    for field, (minimum, maximum) in _BUY_BOX_INT_FIELDS.items():
        if field in fields:
            state[field] = _bb_number(
                fields.get(field), field, integer=True, minimum=minimum, maximum=maximum
            )
    for field, (minimum, maximum) in _BUY_BOX_FLOAT_FIELDS.items():
        if field in fields:
            state[field] = _bb_number(
                fields.get(field), field, integer=False, minimum=minimum, maximum=maximum
            )
    if "max_percent_of_arv" in fields:
        state["max_percent_of_arv"] = _bb_number(
            fields.get("max_percent_of_arv"),
            "max_percent_of_arv",
            integer=False,
            minimum=0.0,
            maximum=100.0,
            exclusive_min=True,
        )

    if "property_types" in fields:
        state["property_types"] = _bb_enum_list(
            fields.get("property_types"), BUY_BOX_PROPERTY_TYPES, "property_types"
        )
    if "renovation_severities" in fields:
        state["renovation_severities"] = _bb_enum_list(
            fields.get("renovation_severities"),
            BUY_BOX_RENOVATION_SEVERITIES,
            "renovation_severities",
        )
    if "occupancy_preferences" in fields:
        state["occupancy_preferences"] = _bb_enum_list(
            fields.get("occupancy_preferences"),
            BUY_BOX_OCCUPANCY_PREFERENCES,
            "occupancy_preferences",
        )
    if "funding_preferences" in fields:
        state["funding_preferences"] = _bb_enum_list(
            fields.get("funding_preferences"),
            VALID_FUNDING_METHODS,
            "funding_preferences",
        )
    if "hard_requirements" in fields:
        state["hard_requirements"] = _bb_enum_list(
            fields.get("hard_requirements"), BUY_BOX_CRITERIA, "hard_requirements"
        )

    if "additional_notes" in fields:
        raw_notes = fields.get("additional_notes")
        cleaned_notes = str(raw_notes).strip() if raw_notes is not None else ""
        if len(cleaned_notes) > 8000:
            raise BuyerBuyBoxValidationError(
                "additional_notes must be 8000 characters or fewer"
            )
        state["additional_notes"] = cleaned_notes or None

    if "last_confirmed_date" in fields:
        state["last_confirmed_date"] = _bb_iso_date(
            fields.get("last_confirmed_date"), "last_confirmed_date"
        )

    _bb_validate_state(state)
    return state


def _bb_validate_state(state: dict) -> None:
    for min_field, max_field, label in BUY_BOX_MIN_MAX_PAIRS:
        low = state.get(min_field)
        high = state.get(max_field)
        if low is not None and high is not None and float(low) > float(high):
            raise BuyerBuyBoxValidationError(
                f"Minimum {label} cannot exceed maximum {label}"
            )
    overlap = sorted(
        set(state.get("preferred_zip_codes") or [])
        & set(state.get("excluded_zip_codes") or [])
    )
    if overlap:
        raise BuyerBuyBoxValidationError(
            "ZIP codes cannot be both preferred and excluded: " + ", ".join(overlap)
        )
    if (
        state.get("coverage_scope") == BUY_BOX_COVERAGE_STATEWIDE
        and not state.get("preferred_markets")
    ):
        raise BuyerBuyBoxValidationError(
            "Statewide coverage requires at least one preferred market (state)"
        )


def _bb_specified_criteria(state: dict) -> list[str]:
    specified: list[str] = []
    has_geography = bool(
        state.get("coverage_scope") != BUY_BOX_COVERAGE_LOCAL
        or state.get("preferred_markets")
        or state.get("preferred_zip_codes")
        or state.get("excluded_zip_codes")
        or state.get("counties")
    )
    if has_geography:
        specified.append("geography")
    if state.get("investment_strategy") is not None:
        specified.append("investment_strategy")
    if state.get("min_acquisition_price") is not None or state.get("max_acquisition_price") is not None:
        specified.append("acquisition_price")
    if state.get("min_arv") is not None or state.get("max_arv") is not None:
        specified.append("arv")
    if state.get("property_types"):
        specified.append("property_types")
    if state.get("min_bedrooms") is not None or state.get("max_bedrooms") is not None:
        specified.append("bedrooms")
    if state.get("min_bathrooms") is not None or state.get("max_bathrooms") is not None:
        specified.append("bathrooms")
    if state.get("min_square_feet") is not None or state.get("max_square_feet") is not None:
        specified.append("square_feet")
    if state.get("min_year_built") is not None or state.get("max_year_built") is not None:
        specified.append("year_built")
    if state.get("min_lot_size_sqft") is not None or state.get("max_lot_size_sqft") is not None:
        specified.append("lot_size")
    if state.get("max_renovation_budget") is not None:
        specified.append("renovation_budget")
    if state.get("renovation_severities"):
        specified.append("renovation_severity")
    if state.get("occupancy_preferences"):
        specified.append("occupancy")
    if state.get("funding_preferences"):
        specified.append("funding")
    if state.get("max_percent_of_arv") is not None:
        specified.append("max_percent_of_arv")
    if state.get("min_projected_profit") is not None:
        specified.append("min_projected_profit")
    return [criterion for criterion in BUY_BOX_CRITERIA if criterion in specified]


def _bb_wire_from_state(row: dict, state: dict) -> dict:
    hard = list(state.get("hard_requirements") or [])
    specified = _bb_specified_criteria(state)
    wire = {
        "id": row["id"],
        "organization_id": row.get("organization_id"),
        "buyer_id": row.get("buyer_id"),
        "name": state.get("name"),
        "is_active": bool(state.get("is_active")),
        "is_archived": row.get("archived_at") is not None,
        "archived_at": row.get("archived_at"),
        "investment_strategy": state.get("investment_strategy"),
        "coverage_scope": state.get("coverage_scope") or BUY_BOX_COVERAGE_LOCAL,
        "preferred_markets": [
            {"id": m.get("id"), "city": m.get("city"), "state": m["state"]}
            for m in state.get("preferred_markets", [])
        ],
        "preferred_zip_codes": list(state.get("preferred_zip_codes") or []),
        "excluded_zip_codes": list(state.get("excluded_zip_codes") or []),
        "counties": [
            {"id": c.get("id"), "county": c["county"], "state": c["state"]}
            for c in state.get("counties", [])
        ],
        "max_percent_of_arv": state.get("max_percent_of_arv"),
        "property_types": list(state.get("property_types") or []),
        "renovation_severities": list(state.get("renovation_severities") or []),
        "occupancy_preferences": list(state.get("occupancy_preferences") or []),
        "funding_preferences": list(state.get("funding_preferences") or []),
        "additional_notes": state.get("additional_notes"),
        "last_confirmed_date": state.get("last_confirmed_date"),
        "hard_requirements": [c for c in BUY_BOX_CRITERIA if c in hard],
        "specified_criteria": specified,
        "preference_criteria": [
            c for c in specified if c not in hard
        ],
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
        "created_by_operator_id": row.get("created_by_operator_id"),
        "created_by_username": row.get("created_by_username"),
        "updated_by_operator_id": row.get("updated_by_operator_id"),
        "updated_by_username": row.get("updated_by_username"),
    }
    for field in _BUY_BOX_MONEY_FIELDS:
        wire[field] = cents_to_dollars(state.get(field)) if state.get(field) is not None else None
    for field in _BUY_BOX_INT_FIELDS:
        wire[field] = state.get(field)
    for field in _BUY_BOX_FLOAT_FIELDS:
        wire[field] = state.get(field)
    return wire


def _bb_whole_number(value: object) -> object:
    """Render whole-dollar floats as ints in audit payloads and summaries."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _bb_audit_value(field: str, value: object) -> object:
    if field in _BUY_BOX_MONEY_COLUMNS:
        return _bb_whole_number(cents_to_dollars(value)) if value is not None else None
    if field == "preferred_markets" and isinstance(value, list):
        return [
            {"city": m.get("city"), "state": m.get("state")}
            for m in value
        ]
    if field == "counties" and isinstance(value, list):
        return [
            {"county": c.get("county"), "state": c.get("state")}
            for c in value
        ]
    return value


def _bb_diff_states(old_state: dict, new_state: dict) -> dict:
    changes: dict = {}
    for field in _BUY_BOX_AUDIT_FIELDS:
        old_value = _bb_audit_value(field, old_state.get(field))
        new_value = _bb_audit_value(field, new_state.get(field))
        if old_value != new_value:
            changes[field] = {"from": old_value, "to": new_value}
    return changes


def _bb_display(value: object) -> str:
    if value is None:
        return "unspecified"
    if isinstance(value, bool):
        return "active" if value else "inactive"
    if isinstance(value, list):
        if not value:
            return "unspecified"
        parts: list[str] = []
        for item in value:
            if isinstance(item, dict):
                if "county" in item:
                    parts.append(f"{item.get('county')}, {item.get('state')}")
                elif "city" in item:
                    parts.append(
                        f"{item.get('city')}, {item.get('state')}"
                        if item.get("city")
                        else str(item.get("state"))
                    )
                else:
                    parts.append(str(item))
            else:
                parts.append(str(item))
        return ", ".join(parts)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _bb_summary(changes: dict) -> str:
    if not changes:
        return ""
    parts = []
    for field, diff in changes.items():
        if not isinstance(diff, dict):
            continue
        if "duplicated_from" in diff or "source_buy_box_id" in diff:
            continue
        label = _BUY_BOX_FIELD_LABELS.get(field, field.replace("_", " ").title())
        parts.append(
            f"{label}: {_bb_display(diff.get('from'))} → {_bb_display(diff.get('to'))}"
        )
    return "; ".join(parts)[:2000]


class BuyerBuyBoxService:
    """CRUD, lifecycle, audit and market attribution for structured buy boxes."""

    def __init__(self, db: asyncpg.Connection):
        self.db = db

    # ── Scope / load helpers ────────────────────────────────────────────────

    async def _get_buyer(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        query = (
            "SELECT id, organization_id, is_nationwide FROM buyers "
            "WHERE id = $1 AND deleted_at IS NULL"
        )
        params: list = [buyer_id]
        if organization_id:
            query += f" AND {shared_org_visibility_sql('$2')}"
            params.append(organization_id)
        row = await self.db.fetchrow(query, *params)
        return dict(row) if row is not None else None

    async def buyer_in_scope(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> bool:
        return await self._get_buyer(buyer_id, organization_id) is not None

    async def _load_children(self, box_ids: list[str]) -> dict[str, dict]:
        result: dict[str, dict] = {
            box_id: {
                "markets": [],
                "zips": [],
                "counties": [],
                "property_types": [],
                "renovation_severities": [],
                "occupancy_preferences": [],
                "funding_preferences": [],
                "hard_requirements": [],
            }
            for box_id in box_ids
        }
        if not box_ids:
            return result

        rows = await self.db.fetch(
            "SELECT id, buy_box_id, city, state FROM buyer_buy_box_markets "
            "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL "
            "ORDER BY state ASC, LOWER(COALESCE(city, '')) ASC",
            box_ids,
        )
        for r in rows:
            item = dict(r)
            result[item["buy_box_id"]]["markets"].append(item)

        rows = await self.db.fetch(
            "SELECT id, buy_box_id, zip_code, kind FROM buyer_buy_box_zips "
            "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL "
            "ORDER BY zip_code ASC",
            box_ids,
        )
        for r in rows:
            item = dict(r)
            result[item["buy_box_id"]]["zips"].append(item)

        rows = await self.db.fetch(
            "SELECT id, buy_box_id, county, state FROM buyer_buy_box_counties "
            "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL "
            "ORDER BY state ASC, LOWER(county) ASC",
            box_ids,
        )
        for r in rows:
            item = dict(r)
            result[item["buy_box_id"]]["counties"].append(item)

        simple_queries = (
            ("property_types",
             "SELECT id, buy_box_id, property_type FROM buyer_buy_box_property_types "
             "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL ORDER BY property_type ASC"),
            ("renovation_severities",
             "SELECT id, buy_box_id, severity FROM buyer_buy_box_renovation_severities "
             "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL ORDER BY severity ASC"),
            ("occupancy_preferences",
             "SELECT id, buy_box_id, occupancy_preference FROM buyer_buy_box_occupancy_preferences "
             "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL ORDER BY occupancy_preference ASC"),
            ("funding_preferences",
             "SELECT id, buy_box_id, funding_method FROM buyer_buy_box_funding_preferences "
             "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL ORDER BY funding_method ASC"),
            ("hard_requirements",
             "SELECT id, buy_box_id, criterion FROM buyer_buy_box_requirements "
             "WHERE buy_box_id = ANY($1::TEXT[]) AND deleted_at IS NULL ORDER BY criterion ASC"),
        )
        for key, sql in simple_queries:
            rows = await self.db.fetch(sql, box_ids)
            for r in rows:
                item = dict(r)
                result[item["buy_box_id"]][key].append(item)
        return result

    async def _hydrate_rows(self, rows: list) -> list[dict]:
        row_list = [dict(row) for row in rows]
        if not row_list:
            return []
        children = await self._load_children([r["id"] for r in row_list])
        return [
            _bb_wire_from_state(row, _bb_state_from_db(row, children[row["id"]]))
            for row in row_list
        ]

    async def _load_box_state(
        self, buyer_id: str, box_id: str
    ) -> Optional[tuple[dict, dict]]:
        row = await self.db.fetchrow(
            "SELECT * FROM buyer_buy_boxes WHERE id = $1 AND buyer_id = $2",
            box_id, buyer_id,
        )
        if row is None:
            return None
        row_dict = dict(row)
        children = await self._load_children([box_id])
        state = _bb_state_from_db(row_dict, children[box_id])
        return row_dict, state

    # ── Writes ──────────────────────────────────────────────────────────────

    def _box_row_params(
        self, box_id: str, buyer_id: str, organization_id: Optional[str], state: dict,
        archived_at: Optional[str], now: str,
        created_by_operator_id: Optional[str], created_by_username: Optional[str],
        updated_by_operator_id: Optional[str], updated_by_username: Optional[str],
    ) -> tuple:
        return (
            box_id, organization_id, buyer_id, state["name"],
            1 if state["is_active"] else 0, state["investment_strategy"],
            state["coverage_scope"],
            state["min_acquisition_price"], state["max_acquisition_price"],
            state["min_arv"], state["max_arv"], state["max_renovation_budget"],
            state["max_percent_of_arv"], state["min_projected_profit"],
            state["min_bedrooms"], state["max_bedrooms"],
            state["min_bathrooms"], state["max_bathrooms"],
            state["min_square_feet"], state["max_square_feet"],
            state["min_year_built"], state["max_year_built"],
            state["min_lot_size_sqft"], state["max_lot_size_sqft"],
            state["additional_notes"], state["last_confirmed_date"], archived_at,
            now, now,
            created_by_operator_id, created_by_username,
            updated_by_operator_id, updated_by_username,
        )

    async def _insert_box_row(
        self, conn, box_id: str, buyer_id: str, organization_id: Optional[str],
        state: dict, now: str,
        actor_operator_id: Optional[str], actor_username: Optional[str],
    ) -> None:
        params = self._box_row_params(
            box_id, buyer_id, organization_id, state, None, now,
            actor_operator_id, actor_username, actor_operator_id, actor_username,
        )
        await conn.execute(_BUY_BOX_INSERT_SQL, *params)

    async def _update_box_row(
        self, conn, box_id: str, buyer_id: str, state: dict,
        archived_at: Optional[str], now: str,
        actor_operator_id: Optional[str], actor_username: Optional[str],
    ) -> None:
        await conn.execute(
            _BUY_BOX_UPDATE_SQL,
            state["name"], 1 if state["is_active"] else 0,
            state["investment_strategy"], state["coverage_scope"],
            state["min_acquisition_price"], state["max_acquisition_price"],
            state["min_arv"], state["max_arv"], state["max_renovation_budget"],
            state["max_percent_of_arv"], state["min_projected_profit"],
            state["min_bedrooms"], state["max_bedrooms"],
            state["min_bathrooms"], state["max_bathrooms"],
            state["min_square_feet"], state["max_square_feet"],
            state["min_year_built"], state["max_year_built"],
            state["min_lot_size_sqft"], state["max_lot_size_sqft"],
            state["additional_notes"], state["last_confirmed_date"], archived_at,
            now, actor_operator_id, actor_username,
            box_id, buyer_id,
        )

    async def _insert_children(
        self, conn, box_id: str, organization_id: Optional[str], state: dict, now: str
    ) -> None:
        for key, table in (
            ("property_types", "buyer_buy_box_property_types"),
            ("renovation_severities", "buyer_buy_box_renovation_severities"),
            ("occupancy_preferences", "buyer_buy_box_occupancy_preferences"),
            ("funding_preferences", "buyer_buy_box_funding_preferences"),
            ("hard_requirements", "buyer_buy_box_requirements"),
        ):
            values = state.get(key) or []
            if not values:
                continue
            _column, sql = _BUY_BOX_CHILD_INSERT_SQL[table]
            await conn.executemany(
                sql,
                [
                    (str(uuid.uuid4()), organization_id, box_id, value, now)
                    for value in values
                ],
            )

        markets = state.get("preferred_markets") or []
        if markets:
            await conn.executemany(
                "INSERT INTO buyer_buy_box_markets "
                "(id, organization_id, buy_box_id, city, state, created_at, updated_at) "
                "VALUES ($1, $2, $3, $4, $5, $6, $6)",
                [
                    (
                        str(uuid.uuid4()), organization_id, box_id,
                        m.get("city"), m["state"], now,
                    )
                    for m in markets
                ],
            )

        zip_rows = [
            ("preferred", zip_code) for zip_code in (state.get("preferred_zip_codes") or [])
        ] + [
            ("excluded", zip_code) for zip_code in (state.get("excluded_zip_codes") or [])
        ]
        if zip_rows:
            await conn.executemany(
                "INSERT INTO buyer_buy_box_zips "
                "(id, organization_id, buy_box_id, zip_code, kind, created_at, updated_at) "
                "VALUES ($1, $2, $3, $4, $5, $6, $6)",
                [
                    (str(uuid.uuid4()), organization_id, box_id, zip_code, kind, now)
                    for kind, zip_code in zip_rows
                ],
            )

        counties = state.get("counties") or []
        if counties:
            await conn.executemany(
                "INSERT INTO buyer_buy_box_counties "
                "(id, organization_id, buy_box_id, county, state, created_at, updated_at) "
                "VALUES ($1, $2, $3, $4, $5, $6, $6)",
                [
                    (
                        str(uuid.uuid4()), organization_id, box_id,
                        c["county"], c["state"], now,
                    )
                    for c in counties
                ],
            )

    async def _soft_delete_children(self, conn, box_id: str, now: str) -> None:
        for table in _BUY_BOX_CHILD_TABLES:
            await conn.execute(
                f"UPDATE {table} SET deleted_at = $1, updated_at = $1 "
                "WHERE buy_box_id = $2 AND deleted_at IS NULL",
                now, box_id,
            )

    async def _record_history(
        self, conn, buyer_id: str, box_id: str, organization_id: Optional[str],
        action: str, changes: dict, summary: str, now: str,
        actor_operator_id: Optional[str], actor_username: Optional[str],
    ) -> None:
        await conn.execute(
            _BUY_BOX_HISTORY_INSERT_SQL,
            str(uuid.uuid4()), buyer_id, box_id, organization_id,
            actor_operator_id, actor_username, action,
            json.dumps(changes, sort_keys=True, default=str), summary, now,
        )

    # ── CRUD ────────────────────────────────────────────────────────────────

    async def list_buy_boxes(
        self, buyer_id: str, organization_id: Optional[str] = None,
        include_archived: bool = False,
    ) -> Optional[list[dict]]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        if include_archived:
            rows = await self.db.fetch(
                "SELECT * FROM buyer_buy_boxes WHERE buyer_id = $1 "
                "ORDER BY (archived_at IS NULL) DESC, is_active DESC, created_at ASC, id ASC",
                buyer_id,
            )
        else:
            rows = await self.db.fetch(
                "SELECT * FROM buyer_buy_boxes WHERE buyer_id = $1 AND archived_at IS NULL "
                "ORDER BY is_active DESC, created_at ASC, id ASC",
                buyer_id,
            )
        return await self._hydrate_rows(rows)

    async def list_active_buy_boxes(self, buyer_id: str) -> list[dict]:
        """Active, non-archived boxes only — the set future property matching uses."""
        rows = await self.db.fetch(
            "SELECT * FROM buyer_buy_boxes WHERE buyer_id = $1 "
            "AND is_active = 1 AND archived_at IS NULL "
            "ORDER BY created_at ASC, id ASC",
            buyer_id,
        )
        return await self._hydrate_rows(rows)

    async def get_buy_box(
        self, buyer_id: str, box_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        row = await self.db.fetchrow(
            "SELECT * FROM buyer_buy_boxes WHERE id = $1 AND buyer_id = $2",
            box_id, buyer_id,
        )
        if row is None:
            return None
        hydrated = await self._hydrate_rows([row])
        return hydrated[0] if hydrated else None

    async def create_buy_box(
        self, buyer_id: str, fields: dict,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        state = _bb_apply_fields(_bb_empty_state(), fields, creating=True)
        box_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        org = buyer.get("organization_id")
        async with transaction(self.db) as conn:
            await self._insert_box_row(
                conn, box_id, buyer_id, org, state, now,
                actor_operator_id, actor_username,
            )
            await self._insert_children(conn, box_id, org, state, now)
            await self._record_history(
                conn, buyer_id, box_id, org, BUY_BOX_HISTORY_CREATED,
                {"name": {"from": None, "to": state["name"]}},
                f"Buy box created: {state['name']}", now,
                actor_operator_id, actor_username,
            )
        return await self.get_buy_box(buyer_id, box_id, organization_id)

    async def update_buy_box(
        self, buyer_id: str, box_id: str, fields: dict,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        loaded = await self._load_box_state(buyer_id, box_id)
        if loaded is None:
            return None
        row, old_state = loaded
        if row.get("archived_at") is not None:
            raise BuyerBuyBoxStateError(
                "Archived buy boxes are read-only; duplicate the box to make changes."
            )
        new_state = _bb_apply_fields(old_state, fields, creating=False)
        changes = _bb_diff_states(old_state, new_state)
        if not changes:
            hydrated = await self._hydrate_rows([row])
            return hydrated[0] if hydrated else None
        now = datetime.now(timezone.utc).isoformat()
        org = buyer.get("organization_id")
        action = BUY_BOX_HISTORY_UPDATED
        if set(changes.keys()) == {"is_active"}:
            action = (
                BUY_BOX_HISTORY_REACTIVATED
                if new_state["is_active"]
                else BUY_BOX_HISTORY_DEACTIVATED
            )
        if action == BUY_BOX_HISTORY_UPDATED:
            summary = _bb_summary(changes)
        else:
            summary = (
                f"Buy box {'reactivated' if new_state['is_active'] else 'deactivated'}: "
                f"{new_state['name']}"
            )
        async with transaction(self.db) as conn:
            await self._update_box_row(
                conn, box_id, buyer_id, new_state, None, now,
                actor_operator_id, actor_username,
            )
            await self._soft_delete_children(conn, box_id, now)
            await self._insert_children(conn, box_id, org, new_state, now)
            await self._record_history(
                conn, buyer_id, box_id, org, action, changes, summary, now,
                actor_operator_id, actor_username,
            )
        return await self.get_buy_box(buyer_id, box_id, organization_id)

    async def duplicate_buy_box(
        self, buyer_id: str, box_id: str,
        organization_id: Optional[str] = None,
        name: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        loaded = await self._load_box_state(buyer_id, box_id)
        if loaded is None:
            return None
        _source_row, source_state = loaded
        new_state = _bb_clone_state(source_state)
        # Copies start inactive so an unedited duplicate never double-matches,
        # and clear the confirmation date until the investor confirms the copy.
        new_state["is_active"] = False
        new_state["last_confirmed_date"] = None
        for list_key in ("preferred_markets", "counties"):
            new_state[list_key] = [
                {k: v for k, v in item.items() if k != "id"}
                for item in new_state.get(list_key, [])
            ]
        if name:
            cleaned_name = " ".join(str(name).strip().split())[:200]
            if cleaned_name:
                new_state["name"] = cleaned_name
        else:
            base_name = str(new_state.get("name") or "Buy box")
            suffix = " (copy)"
            new_state["name"] = base_name[: 200 - len(suffix)] + suffix

        box_id_new = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        org = buyer.get("organization_id")
        async with transaction(self.db) as conn:
            await self._insert_box_row(
                conn, box_id_new, buyer_id, org, new_state, now,
                actor_operator_id, actor_username,
            )
            await self._insert_children(conn, box_id_new, org, new_state, now)
            await self._record_history(
                conn, buyer_id, box_id_new, org, BUY_BOX_HISTORY_DUPLICATED,
                {
                    "source_buy_box_id": {"from": None, "to": box_id},
                    "name": {"from": None, "to": new_state["name"]},
                },
                f"Buy box duplicated from: {source_state.get('name')}", now,
                actor_operator_id, actor_username,
            )
        return await self.get_buy_box(buyer_id, box_id_new, organization_id)

    async def set_buy_box_active(
        self, buyer_id: str, box_id: str, active: bool,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        loaded = await self._load_box_state(buyer_id, box_id)
        if loaded is None:
            return None
        row, old_state = loaded
        if row.get("archived_at") is not None:
            raise BuyerBuyBoxStateError(
                "Archived buy boxes cannot be reactivated; duplicate the box instead."
            )
        if bool(old_state.get("is_active")) == active:
            hydrated = await self._hydrate_rows([row])
            return hydrated[0] if hydrated else None
        new_state = _bb_clone_state(old_state)
        new_state["is_active"] = active
        action = BUY_BOX_HISTORY_REACTIVATED if active else BUY_BOX_HISTORY_DEACTIVATED
        changes = {"is_active": {"from": bool(old_state.get("is_active")), "to": active}}
        now = datetime.now(timezone.utc).isoformat()
        org = buyer.get("organization_id")
        async with transaction(self.db) as conn:
            await self._update_box_row(
                conn, box_id, buyer_id, new_state, None, now,
                actor_operator_id, actor_username,
            )
            await self._record_history(
                conn, buyer_id, box_id, org, action, changes,
                f"Buy box {'reactivated' if active else 'deactivated'}: {new_state['name']}",
                now, actor_operator_id, actor_username,
            )
        return await self.get_buy_box(buyer_id, box_id, organization_id)

    async def archive_buy_box(
        self, buyer_id: str, box_id: str,
        organization_id: Optional[str] = None,
        actor_operator_id: Optional[str] = None,
        actor_username: Optional[str] = None,
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        loaded = await self._load_box_state(buyer_id, box_id)
        if loaded is None:
            return None
        row, old_state = loaded
        if row.get("archived_at") is not None:
            hydrated = await self._hydrate_rows([row])
            return hydrated[0] if hydrated else None
        new_state = _bb_clone_state(old_state)
        new_state["is_active"] = False
        now = datetime.now(timezone.utc).isoformat()
        org = buyer.get("organization_id")
        changes = {
            "is_active": {"from": bool(old_state.get("is_active")), "to": False},
            "archived_at": {"from": None, "to": now},
        }
        async with transaction(self.db) as conn:
            await self._update_box_row(
                conn, box_id, buyer_id, new_state, now, now,
                actor_operator_id, actor_username,
            )
            await self._record_history(
                conn, buyer_id, box_id, org, BUY_BOX_HISTORY_ARCHIVED,
                changes, f"Buy box archived: {new_state['name']}", now,
                actor_operator_id, actor_username,
            )
        return await self.get_buy_box(buyer_id, box_id, organization_id)

    # ── Audit history ───────────────────────────────────────────────────────

    async def get_history(
        self, buyer_id: str, box_id: Optional[str] = None,
        organization_id: Optional[str] = None,
    ) -> Optional[list[dict]]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None
        if box_id is not None:
            row = await self.db.fetchrow(
                "SELECT id FROM buyer_buy_boxes WHERE id = $1 AND buyer_id = $2",
                box_id, buyer_id,
            )
            if row is None:
                return None
            rows = await self.db.fetch(
                "SELECT h.*, TRIM(COALESCE(o.first_name, '') || ' ' || "
                "COALESCE(o.last_name, '')) AS actor_display_name "
                "FROM buyer_buy_box_history h "
                "LEFT JOIN operators o ON o.id = h.actor_operator_id "
                "AND o.deleted_at IS NULL "
                "WHERE h.buyer_id = $1 AND h.buy_box_id = $2 "
                "ORDER BY h.created_at DESC, h.id DESC LIMIT 200",
                buyer_id, box_id,
            )
        else:
            rows = await self.db.fetch(
                "SELECT h.*, TRIM(COALESCE(o.first_name, '') || ' ' || "
                "COALESCE(o.last_name, '')) AS actor_display_name "
                "FROM buyer_buy_box_history h "
                "LEFT JOIN operators o ON o.id = h.actor_operator_id "
                "AND o.deleted_at IS NULL "
                "WHERE h.buyer_id = $1 "
                "ORDER BY h.created_at DESC, h.id DESC LIMIT 200",
                buyer_id,
            )
        entries: list[dict] = []
        for row in rows:
            entry = dict(row)
            raw_changes = entry.get("changes")
            if isinstance(raw_changes, str):
                try:
                    parsed = json.loads(raw_changes)
                except (TypeError, ValueError):
                    parsed = {}
                entry["changes"] = parsed if isinstance(parsed, dict) else {}
            elif not isinstance(raw_changes, dict):
                entry["changes"] = {}
            display = (entry.get("actor_display_name") or "").strip()
            entry["actor_display_name"] = display or entry.get("actor_username")
            entries.append(entry)
        return entries

    # ── Market attribution precedence ───────────────────────────────────────

    async def get_market_attribution(
        self, buyer_id: str, organization_id: Optional[str] = None
    ) -> Optional[dict]:
        buyer = await self._get_buyer(buyer_id, organization_id)
        if buyer is None:
            return None

        existing_rows = await self.db.fetch(
            "SELECT id, buyer_id, city, state, provenance, campaign_list_id, created_at "
            "FROM buyer_markets WHERE buyer_id = ANY($1::TEXT[]) "
            "ORDER BY state, LOWER(COALESCE(city, ''))",
            [buyer_id],
        )
        existing_markets = [
            {
                "id": r["id"],
                "buyer_id": r["buyer_id"],
                "city": r.get("city"),
                "state": r["state"],
                "provenance": r.get("provenance") or MARKET_PROVENANCE_LEGACY_INFERENCE,
                "campaign_list_id": r.get("campaign_list_id"),
                "created_at": r.get("created_at"),
            }
            for r in existing_rows
        ]

        active_boxes = await self.list_active_buy_boxes(buyer_id)
        inferred_provenances = {
            MARKET_PROVENANCE_LEGACY_INFERENCE,
            MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
        }
        nationwide_manual = False
        manual_markets: list[dict] = []
        seen_market_keys: set[tuple[str, str]] = set()
        preferred_zips: set[str] = set()
        excluded_zips: set[str] = set()
        county_by_key: dict[tuple[str, str], dict] = {}

        def add_manual_market(box: dict, city: Optional[str], state: str) -> None:
            key = ((city or "").lower(), state)
            if key in seen_market_keys:
                return
            seen_market_keys.add(key)
            manual_markets.append({
                "city": city,
                "state": state,
                "provenance": MARKET_PROVENANCE_MANUAL_CONFIRMATION,
                "buy_box_id": box["id"],
                "buy_box_name": box["name"],
            })

        for box in active_boxes:
            scope = box.get("coverage_scope") or BUY_BOX_COVERAGE_LOCAL
            if scope == BUY_BOX_COVERAGE_NATIONWIDE:
                nationwide_manual = True
            if scope == BUY_BOX_COVERAGE_STATEWIDE:
                for m in box.get("preferred_markets", []):
                    add_manual_market(box, None, m["state"])
            else:
                for m in box.get("preferred_markets", []):
                    add_manual_market(box, m.get("city"), m["state"])
            preferred_zips.update(box.get("preferred_zip_codes") or [])
            excluded_zips.update(box.get("excluded_zip_codes") or [])
            for county in box.get("counties", []):
                key = (county["state"], county["county"].lower())
                if key not in county_by_key:
                    county_by_key[key] = {
                        "county": county["county"],
                        "state": county["state"],
                    }

        manual_has_geography = bool(
            manual_markets
            or preferred_zips
            or excluded_zips
            or county_by_key
            or nationwide_manual
        )
        shadowed: list[dict] = []
        if manual_has_geography:
            source = "manual_buy_box"
            if not nationwide_manual:
                whole_states = {m["state"] for m in manual_markets if not m.get("city")}
                manual_keys = {
                    ((m.get("city") or "").lower(), m["state"])
                    for m in manual_markets
                    if m.get("city")
                }
                for row in existing_markets:
                    if row["provenance"] not in inferred_provenances:
                        continue
                    if row["state"] in whole_states:
                        continue
                    if ((row.get("city") or "").lower(), row["state"]) in manual_keys:
                        continue
                    shadowed.append(row)
            effective_markets = manual_markets
        else:
            effective_markets = [
                {
                    "city": row.get("city"),
                    "state": row["state"],
                    "provenance": row["provenance"],
                    "buy_box_id": None,
                    "buy_box_name": None,
                }
                for row in existing_markets
            ]
            has_confirmed = any(
                row["provenance"] not in inferred_provenances
                for row in existing_markets
            )
            if has_confirmed:
                source = "confirmed_markets"
            elif existing_markets:
                source = "inferred_only"
            else:
                source = "unspecified"

        return {
            "buyer_id": buyer_id,
            "source": source,
            "nationwide": bool(buyer.get("is_nationwide")) or nationwide_manual,
            "markets": effective_markets,
            "preferred_zip_codes": sorted(preferred_zips),
            "excluded_zip_codes": sorted(excluded_zips),
            "counties": sorted(
                county_by_key.values(), key=lambda c: (c["state"], c["county"].lower())
            ),
            "existing_markets": existing_markets,
            "shadowed_inferred_markets": shadowed,
        }
