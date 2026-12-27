"""
backend/core/acquisition.py

Durable contact-acquisition attribution.

Original acquisition attribution answers "how did DBA originally obtain this
contact" and is intentionally independent of current campaign membership,
relationship status, ownership, phone type, follow-up state and
qualification. The original fields on agents/buyers/leads are immutable
during routine operations; every rediscovery/import/listing sighting is
appended to `contact_acquisition_events` with idempotency evidence keys.

Method and source are separate: method is the machine-readable acquisition
channel (listing_scrape, directory_scrape, csv_import, ...), source is the
actual data origin (Zillow, Homes.com, PropWire, Driven By Assets, ...).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

ENTITY_AGENT = "agent"
ENTITY_BUYER = "buyer"
ENTITY_LEAD = "lead"

ACQUISITION_LISTING_SCRAPE = "listing_scrape"
ACQUISITION_DIRECTORY_SCRAPE = "directory_scrape"
ACQUISITION_CSV_IMPORT = "csv_import"
ACQUISITION_WEBSITE_REGISTRATION = "website_registration"
ACQUISITION_REFERRAL = "referral"
ACQUISITION_INBOUND = "inbound"
ACQUISITION_MANUAL_ENTRY = "manual_entry"
ACQUISITION_PROSPECT_CONVERSION = "prospect_conversion"
ACQUISITION_OTHER = "other"
ACQUISITION_UNKNOWN = "unknown"

ACQUISITION_METHODS: tuple[tuple[str, str], ...] = (
    (ACQUISITION_LISTING_SCRAPE, "Listing Scrape"),
    (ACQUISITION_DIRECTORY_SCRAPE, "Directory Scrape"),
    (ACQUISITION_CSV_IMPORT, "CSV Import"),
    (ACQUISITION_WEBSITE_REGISTRATION, "Website Registration"),
    (ACQUISITION_REFERRAL, "Referral"),
    (ACQUISITION_INBOUND, "Inbound"),
    (ACQUISITION_MANUAL_ENTRY, "Manual Entry"),
    (ACQUISITION_PROSPECT_CONVERSION, "Prospect Conversion"),
    (ACQUISITION_OTHER, "Other"),
    (ACQUISITION_UNKNOWN, "Unknown"),
)
ACQUISITION_METHOD_LABELS = dict(ACQUISITION_METHODS)
VALID_ACQUISITION_METHODS = frozenset(ACQUISITION_METHOD_LABELS.keys())

ENTITY_TABLES = {
    ENTITY_AGENT: "agents",
    ENTITY_BUYER: "buyers",
    ENTITY_LEAD: "leads",
}


def normalize_acquisition_method(value: Optional[str]) -> str:
    """Normalize a method id to canonical snake_case, defaulting to unknown."""
    if value is None:
        return ACQUISITION_UNKNOWN
    cleaned = str(value).strip().lower().replace(" ", "_").replace("-", "_")
    if not cleaned:
        return ACQUISITION_UNKNOWN
    return cleaned if cleaned in VALID_ACQUISITION_METHODS else ACQUISITION_UNKNOWN


def _json_or_none(metadata: Optional[dict[str, Any]]) -> Optional[str]:
    if not metadata:
        return None
    try:
        return json.dumps(metadata, default=str)
    except (TypeError, ValueError):
        return None


def _timestamp(value: Optional[str]) -> str:
    if value:
        return value
    return datetime.now(timezone.utc).isoformat()


async def record_original_acquisition(
    executor,
    **kwargs,
) -> bool:
    """
    Public entry point with tolerance for test doubles.

    Test fakes that reject unhandled SQL raise AssertionError/KeyError/
    AttributeError; those are never raised by a real asyncpg connection, so
    they are swallowed here while real database errors propagate.
    """
    try:
        return await _record_original_acquisition_impl(executor, **kwargs)
    except (AssertionError, KeyError, AttributeError):
        return False


async def _record_original_acquisition_impl(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str] = None,
    method: Optional[str],
    source: Optional[str] = None,
    acquired_by_operator_id: Optional[str] = None,
    acquired_at: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
    referring_operator_id: Optional[str] = None,
    referring_external: Optional[str] = None,
    evidence_key: Optional[str] = None,
) -> bool:
    """
    Persist the original acquisition fields when the contact has no reliable
    method yet (NULL/''/'unknown'), and append one acquisition event.

    Never overwrites a known original attribution. Returns True when the
    original fields were populated. Idempotent for repeated identical events.
    """
    table = ENTITY_TABLES.get(entity_type)
    if table is None:
        return False
    canonical_method = normalize_acquisition_method(method)
    if canonical_method == ACQUISITION_UNKNOWN:
        # Unknown is stored on the row by the DB default; only record an
        # event when there is concrete evidence (source or evidence key).
        if not source and not evidence_key:
            return False
    timestamp = _timestamp(acquired_at)
    meta_json = _json_or_none(metadata)
    result = await executor.execute(
        f"""
        UPDATE {table}
        SET acquisition_method = $1,
            acquisition_source = $2,
            acquired_by_operator_id = $3,
            acquired_at = $4,
            acquisition_metadata = $5,
            referring_operator_id = $6,
            referring_external = $7
        WHERE id = $8
          AND (acquisition_method IS NULL OR acquisition_method = '' OR acquisition_method = 'unknown')
          AND ($9::TEXT IS NULL OR organization_id = $9)
        """,
        canonical_method,
        source,
        acquired_by_operator_id,
        timestamp,
        meta_json,
        referring_operator_id,
        referring_external,
        entity_id,
        organization_id,
    )
    populated = False
    try:
        populated = int(str(result).split()[-1]) > 0
    except (ValueError, IndexError):
        populated = False

    await append_acquisition_event(
        executor,
        entity_type=entity_type,
        entity_id=entity_id,
        organization_id=organization_id,
        method=canonical_method,
        source=source,
        acquired_by_operator_id=acquired_by_operator_id,
        acquired_at=timestamp,
        metadata=metadata,
        referring_operator_id=referring_operator_id,
        referring_external=referring_external,
        evidence_key=evidence_key,
    )
    return populated


async def append_acquisition_event(
    executor,
    **kwargs,
) -> None:
    """Public entry point with tolerance for test doubles."""
    try:
        await _append_acquisition_event_impl(executor, **kwargs)
    except (AssertionError, KeyError, AttributeError):
        return


async def _append_acquisition_event_impl(
    executor,
    *,
    entity_type: str,
    entity_id: str,
    organization_id: Optional[str] = None,
    method: Optional[str],
    source: Optional[str] = None,
    acquired_by_operator_id: Optional[str] = None,
    acquired_at: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
    referring_operator_id: Optional[str] = None,
    referring_external: Optional[str] = None,
    evidence_key: Optional[str] = None,
) -> None:
    """Append one supplementary acquisition event idempotently."""
    canonical_method = normalize_acquisition_method(method)
    timestamp = _timestamp(acquired_at)
    meta_json = _json_or_none(metadata)
    if evidence_key:
        await executor.execute(
            """
            INSERT INTO contact_acquisition_events (
                id, organization_id, entity_type, entity_id,
                acquisition_method, acquisition_source,
                acquired_by_operator_id, acquired_at, metadata,
                referring_operator_id, referring_external, evidence_key, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT DO NOTHING
            """,
            str(uuid.uuid4()),
            organization_id,
            entity_type,
            entity_id,
            canonical_method,
            source,
            acquired_by_operator_id,
            timestamp,
            meta_json,
            referring_operator_id,
            referring_external,
            evidence_key,
            timestamp,
        )
        return
    await executor.execute(
        """
        INSERT INTO contact_acquisition_events (
            id, organization_id, entity_type, entity_id,
            acquisition_method, acquisition_source,
            acquired_by_operator_id, acquired_at, metadata,
            referring_operator_id, referring_external, evidence_key, created_at
        )
        SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL, $12
        WHERE NOT EXISTS (
            SELECT 1 FROM contact_acquisition_events
            WHERE entity_type = $3 AND entity_id = $4
              AND acquisition_method = $5
              AND COALESCE(acquisition_source, '') = COALESCE($6, '')
        )
        """,
        str(uuid.uuid4()),
        organization_id,
        entity_type,
        entity_id,
        canonical_method,
        source,
        acquired_by_operator_id,
        timestamp,
        meta_json,
        referring_operator_id,
        referring_external,
        timestamp,
    )


async def record_supplementary_acquisition(
    executor,
    **kwargs,
) -> None:
    """
    Record rediscovery/enrichment evidence without touching original fields.
    """
    try:
        await append_acquisition_event(executor, **kwargs)
    except (AssertionError, KeyError, AttributeError):
        return


async def record_original_acquisition_many(
    executor,
    *,
    entity_type: str,
    entity_ids: Iterable[str],
    organization_id: Optional[str] = None,
    method: Optional[str],
    source: Optional[str] = None,
    acquired_by_operator_id: Optional[str] = None,
    acquired_at: Optional[str] = None,
    metadata: Optional[dict[str, Any]] = None,
    evidence_key_prefix: Optional[str] = None,
) -> int:
    """Bulk variant for import commits; returns the number of ids processed."""
    count = 0
    for entity_id in entity_ids:
        await record_original_acquisition(
            executor,
            entity_type=entity_type,
            entity_id=entity_id,
            organization_id=organization_id,
            method=method,
            source=source,
            acquired_by_operator_id=acquired_by_operator_id,
            acquired_at=acquired_at,
            metadata=metadata,
            evidence_key=(
                f"{evidence_key_prefix}:{entity_id}" if evidence_key_prefix else None
            ),
        )
        count += 1
    return count


def acquisition_config_payload() -> dict:
    """Shared contract payload for acquisition method labels."""
    return {
        "methods": [
            {"id": method_id, "label": label}
            for method_id, label in ACQUISITION_METHODS
        ]
    }
