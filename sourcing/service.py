"""
backend/sourcing/service.py

Sourcing service (S1 §6–§7): all SQL and business rules for the sourcing
vertical slice.

Responsibilities:
- job-scoped reads/writes with organization ownership enforced on every path
  (`_load_owned_job`; cross-org lookups behave as 404 so existence is not
  leaked);
- the background job runner — atomic pending-claim OR stale-reclaim/resume,
  concurrent adapter fetches, per-adapter `ON CONFLICT DO NOTHING` inserts and
  DERIVED (never incremented) checkpoints, the canonical A→B→C phone merge, and
  the phoneless-row prune before `completed`;
- idempotent commit into a campaign list via the shared
  `leads.service.insert_leads_into_list` helper, and discard.

Concurrency contract (S1 §6, audited):
- The claim/reclaim UPDATE is the single point that grants ownership. Both the
  pending branch and the stale-running/enriching branch are conditional UPDATEs
  (the stale branch is `... AND updated_at < cutoff RETURNING id`), so two
  workers can never reclaim the same job at once.
- Per-adapter checkpoints run under one `asyncio.Lock()`: a single asyncpg
  connection is not safe for concurrent statements, and the sources_json
  read-modify-write must not clobber sibling adapters' entries.
- The runner never holds a DB transaction across an httpx await.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx

from core.db import transaction
from core.phone import phone_key
from leads.service import _normalize_address, insert_leads_into_list
from sourcing.adapters.base import (
    AdapterUnavailable,
    Market,
    SourcedContact,
    synthetic_address,
)
from sourcing.adapters.registry import eligible_adapters

logger = logging.getLogger(__name__)

# A running job whose lease has not moved for this long is presumed crashed and
# may be re-claimed (mirrors marketing/service.py's stale-claim cutoff).
STALE_CLAIM_MINUTES = 15

# Bound concurrent adapter fetches. Different hosts, so this is about memory
# and back-pressure, not politeness to one server.
MAX_ADAPTER_CONCURRENCY = 4

# Pagination clamp shared with the router (defence in depth).
MAX_CANDIDATE_PAGE_SIZE = 100

# Job-scoped reads/writes all start here; ownership is checked on the row.
_JOB_SELECT_SQL = "SELECT * FROM sourcing_jobs WHERE id = $1"

# Atomic pending claim (P1) — the status predicate is what grants ownership.
_CLAIM_PENDING_SQL = """
    UPDATE sourcing_jobs
       SET status = 'running', started_at = $2, updated_at = $2
     WHERE id = $1 AND status = 'pending'
"""

# Atomic stale-reclaim / resume (P1 + user hardening): the updated_at guard is
# part of the UPDATE, so two workers racing the same stale row cannot both win.
# Status is preserved: an `enriching` job resumes as enriching (the async
# poll fallback in S3 relies on it) and `running` stays running.
_RECLAIM_STALE_SQL = """
    UPDATE sourcing_jobs
       SET updated_at = $2
     WHERE id = $1
       AND status IN ('running', 'enriching')
       AND updated_at < $3
    RETURNING id
"""

# Candidate insert. The unique (job_id, dedupe_key) index is the within-job
# dedupe mechanism: intra-batch duplicates and cross-adapter collisions are
# silently skipped, which is why counters must be DERIVED from the table.
_CANDIDATE_COLUMNS = (
    "id",
    "job_id",
    "business_name",
    "owner_name",
    "phone",
    "phone_key",
    "email",
    "address",
    "city",
    "state",
    "zip_code",
    "source_slug",
    "source_url",
    "lead_source",
    "kind",
    "has_phone",
    "dedupe_key",
    "name_addr_key",
    "raw",
    "created_at",
)
_CANDIDATE_INSERT_SQL = """
    INSERT INTO sourcing_candidates (
        id, job_id, business_name, owner_name, phone, phone_key, email,
        address, city, state, zip_code, source_slug, source_url, lead_source,
        kind, has_phone, dedupe_key, name_addr_key, raw, created_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
            $15, $16, $17, $18, $19, $20)
    ON CONFLICT (job_id, dedupe_key) DO NOTHING
"""

# Authoritative per-source + total counts (audit fix 1). Never `+=` counters:
# executemany discards results and ON CONFLICT silently suppresses rows.
_COUNTS_SQL = """
    SELECT source_slug,
           COUNT(*) AS found,
           COUNT(*) FILTER (WHERE has_phone = 1) AS phones
      FROM sourcing_candidates
     WHERE job_id = $1
     GROUP BY source_slug
"""

_CHECKPOINT_SQL = """
    UPDATE sourcing_jobs
       SET sources_json = $2, found_count = $3, phone_count = $4, updated_at = $5
     WHERE id = $1
"""

# ── Cross-adapter / post-enrichment phone merge (audit fix 2) ────────────────
# Phase A: backfill a phone onto phoneless rows from a phone-bearing sibling.
#          Touches only phone/phone_key/has_phone, NEVER dedupe_key (unique-safe).
_MERGE_PHONE_BACKFILL_SQL = """
    UPDATE sourcing_candidates c
       SET phone = s.phone, phone_key = s.phone_key, has_phone = 1
      FROM (
            SELECT name_addr_key, MIN(phone) AS phone, MIN(phone_key) AS phone_key
              FROM sourcing_candidates
             WHERE job_id = $1 AND has_phone = 1 AND name_addr_key IS NOT NULL
             GROUP BY name_addr_key
           ) s
     WHERE c.job_id = $1
       AND c.has_phone = 0
       AND c.name_addr_key = s.name_addr_key
"""

# Phase B: collapse to one row per phone_key. The ROW_NUMBER() tiebreak by id
# is required because every row in an adapter batch shares one created_at.
_MERGE_DELETE_DUPLICATE_PHONES_SQL = """
    DELETE FROM sourcing_candidates
     WHERE id IN (
       SELECT id FROM (
         SELECT id, ROW_NUMBER() OVER (
                  PARTITION BY job_id, phone_key
                  ORDER BY created_at, id) AS rn
           FROM sourcing_candidates
          WHERE job_id = $1 AND phone_key IS NOT NULL
       ) ranked
        WHERE ranked.rn > 1
     )
"""

# Phase C: normalize dedupe_key to the phone key. Safe ONLY after Phase B.
_MERGE_DEDUPE_KEY_SQL = """
    UPDATE sourcing_candidates
       SET dedupe_key = phone_key
     WHERE job_id = $1 AND phone_key IS NOT NULL AND dedupe_key <> phone_key
"""

# Finalize (audit fix 3): free-only jobs drop phoneless rows; the guard accepts
# `running` and `enriching` so an async-enrichment resume finalizes too.
# `has_phone` is INTEGER, so the predicate must be `= 0` — PostgreSQL rejects
# `NOT has_phone` (DatatypeMismatchError: argument of NOT must be type boolean).
_FINALIZE_DELETE_PHONELESS_SQL = (
    "DELETE FROM sourcing_candidates WHERE job_id = $1 AND has_phone = 0"
)
_FINALIZE_SQL = """
    UPDATE sourcing_jobs
       SET found_count = (
               SELECT COUNT(*) FROM sourcing_candidates WHERE job_id = $1
           ),
           phone_count = (
               SELECT COUNT(*) FROM sourcing_candidates
                WHERE job_id = $1 AND has_phone = 1
           ),
           status = 'completed', completed_at = $2, updated_at = $2
     WHERE id = $1 AND status IN ('running', 'enriching')
"""

_FAIL_JOB_SQL = """
    UPDATE sourcing_jobs
       SET status = 'failed', error = $2, completed_at = $2, updated_at = $2
     WHERE id = $1 AND status IN ('pending', 'running', 'enriching')
"""


class NoEligibleAdaptersError(Exception):
    """No registry adapter matches the requested market/destination/spend mode."""


class JobNotCommittableError(Exception):
    """The job is not in a state where this action is allowed (409)."""


# ─────────────────────────────────────────────────────────────────────────────
# Small helpers
# ─────────────────────────────────────────────────────────────────────────────


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _clean(value: object) -> str:
    return str(value or "").strip()


def _affected(status: str) -> int:
    """asyncpg execute status -> affected row count ('UPDATE 1' -> 1)."""
    try:
        return int(str(status).split()[-1])
    except (TypeError, ValueError, IndexError):
        return 0


def _parse_sources(raw: object) -> list[dict]:
    """Parse sources_json defensively; never let a bad blob break polling."""
    try:
        parsed = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    return [entry for entry in parsed if isinstance(entry, dict)]


def _parse_zip_codes(raw: object) -> list[str]:
    try:
        parsed = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    return [str(zip_code) for zip_code in parsed if zip_code]


def _candidate_row(contact: SourcedContact, job_id: str, created_at: str) -> dict:
    """Normalize one adapter row into a sourcing_candidates row dict."""
    phone = _clean(contact.phone) or None
    key = phone_key(phone)
    address = synthetic_address(contact)
    name_key = _normalize_address(contact.business_name or contact.owner_name)
    name_addr_key = hashlib.sha256(
        f"{name_key}|{_normalize_address(address)}".encode("utf-8")
    ).hexdigest()

    return {
        "id": str(uuid.uuid4()),
        "job_id": job_id,
        "business_name": _clean(contact.business_name) or None,
        "owner_name": _clean(contact.owner_name) or None,
        "phone": phone,
        "phone_key": key,
        "email": _clean(contact.email) or None,
        "address": address,
        "city": _clean(contact.city) or None,
        "state": _clean(contact.state).upper() or None,
        "zip_code": _clean(contact.zip_code) or None,
        "source_slug": contact.source_slug,
        "source_url": _clean(contact.source_url) or None,
        "lead_source": contact.lead_source,
        "kind": contact.kind,
        "has_phone": 1 if key else 0,
        "dedupe_key": key if key else name_addr_key,
        "name_addr_key": name_addr_key,
        "raw": json.dumps(contact._asdict(), default=str),
        "created_at": created_at,
    }


def _candidate_params(row: dict) -> tuple:
    return tuple(row[column] for column in _CANDIDATE_COLUMNS)


def _job_response(job: dict) -> dict:
    """Shape a sourcing_jobs row for SourcingJobResponse."""
    return {
        "id": job["id"],
        "status": job.get("status") or "pending",
        "market_city": job.get("market_city"),
        "market_state": job.get("market_state") or "",
        "zip_codes": _parse_zip_codes(job.get("zip_codes")),
        "destination": job.get("destination") or "buyer",
        "include_paid": bool(job.get("include_paid")),
        "max_enrich_limit": job.get("max_enrich_limit"),
        "list_name": job.get("list_name"),
        "found_count": int(job.get("found_count") or 0),
        "phone_count": int(job.get("phone_count") or 0),
        "enriched_count": int(job.get("enriched_count") or 0),
        "sources": _parse_sources(job.get("sources_json")),
        "error": job.get("error"),
        "committed_list_id": job.get("committed_list_id"),
        "created_at": job.get("created_at") or "",
        "updated_at": job.get("updated_at") or "",
        "started_at": job.get("started_at"),
        "completed_at": job.get("completed_at"),
    }


def eligible_adapter_infos(
    market_state: str,
    market_city: Optional[str],
    destination: str,
    include_paid: bool,
) -> list[dict]:
    """Projected registry preview for the modal (pure; no org data)."""
    market = Market(city=market_city or None, state=_clean(market_state).upper())
    return [
        {
            "slug": adapter.slug,
            "tier": adapter.tier,
            "includes_phone": adapter.includes_phone,
            "has_zip": adapter.has_zip,
        }
        for adapter in eligible_adapters(market, destination, include_paid)
    ]


# ─────────────────────────────────────────────────────────────────────────────
# Service
# ─────────────────────────────────────────────────────────────────────────────


class SourcingService:
    """Sourcing endpoints + the background job runner (constructed per request)."""

    def __init__(self, db):
        self.db = db

    # ── Ownership ───────────────────────────────────────────────────────────

    async def _load_owned_job(self, job_id: str, current_user: dict) -> Optional[dict]:
        """
        Load a job only when the caller's organization owns it.

        Missing and cross-org jobs both return None; the router maps that to a
        404 so existence is not leaked (the codebase's multi-tenant convention).
        `None == None` here mirrors `IS NOT DISTINCT FROM` for system jobs.
        """
        row = await self.db.fetchrow(_JOB_SELECT_SQL, job_id)
        if row is None:
            return None
        job = dict(row)
        if job.get("organization_id") != current_user.get("organization_id"):
            return None
        return job

    # ── Reads ───────────────────────────────────────────────────────────────

    async def get_owned_job(
        self, job_id: str, current_user: dict
    ) -> Optional[dict]:
        """Raw ownership-checked job row for router-level 404 handling."""
        return await self._load_owned_job(job_id, current_user)

    async def get_job(self, job_id: str, current_user: dict) -> Optional[dict]:
        job = await self._load_owned_job(job_id, current_user)
        return _job_response(job) if job else None

    async def get_job_or_none(self, job_id: str) -> Optional[dict]:
        """
        Internal read without an ownership check.

        Only the runner/service use this; HTTP callers must go through
        `get_job`/`_load_owned_job` so the tenant boundary is enforced.
        """
        row = await self.db.fetchrow(_JOB_SELECT_SQL, job_id)
        return dict(row) if row else None

    async def list_candidates(
        self,
        job: dict,
        *,
        source_slug: Optional[str] = None,
        has_phone: Optional[bool] = None,
        zip_code: Optional[str] = None,
        page: int = 1,
        per_page: int = 50,
    ) -> dict:
        """Paged candidate rows for an already ownership-checked job."""
        page = max(1, int(page or 1))
        per_page = min(max(1, int(per_page or 50)), MAX_CANDIDATE_PAGE_SIZE)

        where = ["job_id = $1"]
        params: list[object] = [job["id"]]
        index = 2

        if source_slug:
            where.append(f"source_slug = ${index}")
            params.append(source_slug)
            index += 1
        if has_phone is not None:
            where.append(f"has_phone = ${index}")
            params.append(1 if has_phone else 0)
            index += 1
        if zip_code:
            where.append(f"zip_code = ${index}")
            params.append(zip_code)
            index += 1

        where_sql = " AND ".join(where)
        total_row = await self.db.fetchrow(
            f"SELECT COUNT(*) AS total FROM sourcing_candidates WHERE {where_sql}",
            *params,
        )
        total = int(total_row["total"] or 0) if total_row else 0

        rows = await self.db.fetch(
            f"""
            SELECT * FROM sourcing_candidates
             WHERE {where_sql}
             ORDER BY created_at, id
             LIMIT ${index} OFFSET ${index + 1}
            """,
            *params,
            per_page,
            (page - 1) * per_page,
        )

        items = [
            {
                "id": row["id"],
                "business_name": row["business_name"],
                "owner_name": row["owner_name"],
                "phone": row["phone"],
                "email": row["email"],
                "address": row["address"],
                "city": row["city"],
                "state": row["state"],
                "zip_code": row["zip_code"],
                "source_slug": row["source_slug"],
                "source_url": row["source_url"],
                "lead_source": row["lead_source"],
                "kind": row["kind"],
                "has_phone": bool(row["has_phone"]),
                "created_at": row["created_at"],
            }
            for row in rows
        ]
        pages = (total + per_page - 1) // per_page if total else 0
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": pages,
        }

    # ── Writes ──────────────────────────────────────────────────────────────

    async def create_job(self, data, current_user: dict, background_tasks) -> str:
        """Create a pending job and schedule the runner; returns the job id."""
        market = Market(city=data.market_city, state=data.market_state)
        adapters = eligible_adapters(market, data.destination, data.include_paid)
        if not adapters:
            raise NoEligibleAdaptersError()

        job_id = str(uuid.uuid4())
        now = _now()
        sources = [
            {
                "slug": adapter.slug,
                "tier": adapter.tier,
                "status": "pending",
                "found": 0,
                "phones": 0,
                "error": None,
                "note": None,
            }
            for adapter in adapters
        ]

        await self.db.execute(
            """
            INSERT INTO sourcing_jobs (
                id, organization_id, created_by, market_city, market_state,
                zip_codes, destination, include_paid, max_enrich_limit, status,
                sources_json, list_name, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending', $10, $11, $12, $12)
            """,
            job_id,
            current_user.get("organization_id"),
            current_user.get("operator_id"),
            data.market_city,
            data.market_state,
            json.dumps(data.zip_codes) if data.zip_codes else None,
            data.destination,
            1 if data.include_paid else 0,
            data.max_enrich_limit,
            json.dumps(sources),
            data.list_name,
            now,
        )

        # Lazy import: tasks.py imports this service for the runner body, so a
        # module-level import would be circular (mirrors marketing/service.py).
        from sourcing.tasks import run_sourcing_job

        background_tasks.add_task(run_sourcing_job, job_id)
        return job_id

    async def commit_job(
        self,
        job_id: str,
        current_user: dict,
        list_name_override: Optional[str] = None,
    ) -> Optional[dict]:
        """
        Atomically commit a completed job into a campaign list (idempotent).

        Ownership is confirmed before the transaction; the job row is locked
        FOR UPDATE so two concurrent commits serialize and the loser sees
        `committed` and returns the same list. On failure the transaction rolls
        back, leaving the job completed and its candidates intact.
        """
        organization_id = current_user.get("organization_id")
        async with transaction(self.db) as conn:
            row = await conn.fetchrow(
                """
                SELECT id, status, committed_list_id, destination,
                       organization_id, list_name, market_city, market_state
                  FROM sourcing_jobs
                 WHERE id = $1
                 FOR UPDATE
                """,
                job_id,
            )
            if row is None:
                return None
            job = dict(row)
            if job.get("organization_id") != organization_id:
                return None

            if job.get("status") == "committed":
                return await self._existing_commit(conn, job)

            if job.get("status") != "completed":
                raise JobNotCommittableError(
                    "Only a completed sourcing job can be committed."
                )

            candidates = await conn.fetch(
                """
                SELECT * FROM sourcing_candidates
                 WHERE job_id = $1
                 ORDER BY created_at, id
                """,
                job_id,
            )

            list_name = _clean(list_name_override) or _clean(job.get("list_name"))
            if not list_name:
                market = ", ".join(
                    part for part in (job.get("market_city"), job.get("market_state")) if part
                )
                list_name = f"Sourced Contacts – {market}" if market else "Sourced Contacts"

            destination = job.get("destination") or "buyer"
            if destination == "agent":
                list_type, is_buyer_list = "AGENT", False
            elif destination == "buyer":
                # Buyer lists are BUYER campaign lists owned by the Buyers page
                # (migration 073); seller sourcing stays PROSPECT.
                list_type, is_buyer_list = "BUYER", True
            else:
                list_type, is_buyer_list = "PROSPECT", False

            if destination == "buyer":
                from buyers.service import BuyerService

                buyer_rows = [
                    {
                        "full_name": item["business_name"] or item["owner_name"],
                        "phone": item["phone"],
                        "email": item.get("email"),
                        "address": item["address"],
                        "city": item.get("city"),
                        "state": item.get("state"),
                        "lead_source": item["lead_source"],
                    }
                    for item in candidates
                ]
                list_id, imported_count = await BuyerService(
                    self.db
                )._import_buyers_with_conn(
                    conn,
                    list_name,
                    buyer_rows,
                    organization_id=job.get("organization_id"),
                    market_city=job.get("market_city"),
                    market_state=job.get("market_state"),
                    actor_operator_id=job.get("created_by"),
                    acquisition_method="directory_scrape",
                    acquisition_source=list_name,
                    acquisition_batch_key=f"sourcing:{job_id}",
                )
                inserted_ids = []
            else:
                leads_data = [
                    {
                        "address": item["address"],
                        "owner_name": item["business_name"] or item["owner_name"],
                        "owner_phone": item["phone"],
                        "lead_source": item["lead_source"],
                        "source_url": item["source_url"],
                        "city": item.get("city") or job.get("market_city"),
                        "state": item.get("state") or job.get("market_state"),
                    }
                    for item in candidates
                ]

                list_id, inserted_ids = await insert_leads_into_list(
                    conn,
                    list_name=list_name,
                    organization_id=job.get("organization_id"),
                    is_buyer_list=is_buyer_list,
                    list_type=list_type,
                    leads_data=leads_data,
                    acquisition_method="directory_scrape",
                    acquisition_source=list_name,
                    acquired_by_operator_id=job.get("created_by"),
                    acquisition_evidence_prefix=f"sourcing:{job_id}",
                )
                imported_count = len(inserted_ids)

            now = _now()
            await conn.execute(
                """
                UPDATE sourcing_jobs
                   SET status = 'committed', committed_list_id = $2, updated_at = $3
                 WHERE id = $1
                """,
                job_id,
                list_id,
                now,
            )
            # Candidates are ephemeral after commit: drop the raw source payload
            # (PII-minimization) but keep the normalized rows for the audit trail.
            await conn.execute(
                "UPDATE sourcing_candidates SET raw = NULL WHERE job_id = $1",
                job_id,
            )

            return {
                "list_id": list_id,
                "list_name": list_name,
                "imported_count": imported_count,
            }

    async def _existing_commit(self, conn, job: dict) -> dict:
        """Idempotent double-click path: return the already-created list."""
        list_id = job.get("committed_list_id")
        if not list_id:
            raise JobNotCommittableError(
                "This sourcing job is marked committed but has no list."
            )
        list_row = await conn.fetchrow(
            "SELECT name FROM campaign_lists WHERE id = $1", list_id
        )
        count_row = await conn.fetchrow(
            (
                "SELECT COUNT(*) AS total FROM buyers "
                "WHERE list_id = $1 AND deleted_at IS NULL"
                if job.get("destination") == "buyer"
                else "SELECT COUNT(*) AS total FROM leads "
                "WHERE list_id = $1 AND deleted_at IS NULL"
            ),
            list_id,
        )
        return {
            "list_id": list_id,
            "list_name": (
                list_row["name"] if list_row else (job.get("list_name") or "Sourced Contacts")
            ),
            "imported_count": int(count_row["total"] or 0) if count_row else 0,
        }

    async def discard_job(self, job_id: str, current_user: dict) -> bool:
        """Delete a job's candidates and mark it discarded. Not for committed jobs."""
        job = await self._load_owned_job(job_id, current_user)
        if job is None:
            return False
        if job.get("status") == "committed":
            raise JobNotCommittableError(
                "This sourcing job has already been committed and cannot be discarded."
            )

        now = _now()
        async with transaction(self.db) as conn:
            await conn.execute(
                "DELETE FROM sourcing_candidates WHERE job_id = $1", job_id
            )
            await conn.execute(
                """
                UPDATE sourcing_jobs
                   SET status = 'discarded', updated_at = $2
                 WHERE id = $1
                """,
                job_id,
                now,
            )
        return True

    # ── Runner ──────────────────────────────────────────────────────────────

    async def run_job(self, job_id: str) -> None:
        """Entry point for the BackgroundTask; never raises to the caller."""
        try:
            job = await self._claim_or_resume(job_id)
            if job is None:
                return
            await self._execute_job(job)
        except Exception:
            # Log the real exception; expose only a generic message to clients.
            logger.exception("Sourcing job %s failed", job_id)
            await self._mark_failed(job_id)

    async def _claim_or_resume(self, job_id: str) -> Optional[dict]:
        """
        Claim a pending job, or atomically reclaim a stale running/enriching
        one. Returns None when another worker owns the job or it is terminal.
        """
        job = await self.get_job_or_none(job_id)
        if job is None:
            return None

        now = _now()
        status = job.get("status")

        if status == "pending":
            result = await self.db.execute(_CLAIM_PENDING_SQL, job_id, now)
            if _affected(result) == 0:
                return None
            job.update({"status": "running", "started_at": now, "updated_at": now})
            logger.info("Sourcing job %s claimed", job_id)
            return job

        if status in ("running", "enriching"):
            cutoff = (
                datetime.now(timezone.utc) - timedelta(minutes=STALE_CLAIM_MINUTES)
            ).isoformat()
            reclaimed = await self.db.fetchrow(
                _RECLAIM_STALE_SQL, job_id, now, cutoff
            )
            if reclaimed is None:
                # A live worker owns it (lease still fresh) or it just finished.
                return None
            job["updated_at"] = now
            logger.warning(
                "Sourcing job %s was stale (>%s min); resumed by this worker",
                job_id,
                STALE_CLAIM_MINUTES,
            )
            return job

        return None

    async def _execute_job(self, job: dict) -> None:
        job_id = job["id"]
        sources = _parse_sources(job.get("sources_json"))
        entries: dict[str, dict] = {
            entry.get("slug"): entry for entry in sources if entry.get("slug")
        }

        market = Market(
            city=job.get("market_city"),
            state=_clean(job.get("market_state")).upper(),
        )
        zip_codes = set(_parse_zip_codes(job.get("zip_codes")))
        zip_filter = zip_codes or None

        adapters = eligible_adapters(
            market,
            job.get("destination") or "buyer",
            bool(job.get("include_paid")),
        )

        pending = []
        for adapter in adapters:
            entry = entries.get(adapter.slug)
            if entry is None:
                # A registry change after the job was created: seed the entry so
                # the progress list stays complete.
                entry = {
                    "slug": adapter.slug,
                    "tier": adapter.tier,
                    "status": "pending",
                    "found": 0,
                    "phones": 0,
                    "error": None,
                    "note": None,
                }
                sources.append(entry)
                entries[adapter.slug] = entry
            if entry.get("status") != "done":
                pending.append(adapter)

        lock = asyncio.Lock()
        semaphore = asyncio.Semaphore(MAX_ADAPTER_CONCURRENCY)

        # Redirects stay disabled: the adapter URLs are hardcoded public hosts,
        # and following a redirect would let a compromised source point the
        # worker at an internal address (SSRF). A moved endpoint surfaces as an
        # AdapterUnavailable failure instead.
        async with httpx.AsyncClient(timeout=30.0, follow_redirects=False) as client:
            results = await asyncio.gather(
                *(
                    self._run_adapter(
                        job=job,
                        adapter=adapter,
                        market=market,
                        zip_codes=zip_filter,
                        client=client,
                        sources=sources,
                        entries=entries,
                        lock=lock,
                        semaphore=semaphore,
                    )
                    for adapter in pending
                ),
                return_exceptions=True,
            )

        # Persist-related exceptions are job-level (a broken DB must fail the
        # job); adapter exceptions were already converted into per-source state.
        for result in results:
            if isinstance(result, BaseException):
                raise result

        if not await self._is_running(job_id):
            return

        await self._merge_and_dedupe_phones(job_id)

        if await self._finalize(job_id):
            # The merge/finalize deleted rows; re-derive so the per-source
            # breakdown matches the table exactly.
            await self._checkpoint(job_id, sources)

    async def _run_adapter(
        self,
        *,
        job: dict,
        adapter,
        market: Market,
        zip_codes: Optional[set[str]],
        client: httpx.AsyncClient,
        sources: list[dict],
        entries: dict[str, dict],
        lock: asyncio.Lock,
        semaphore: asyncio.Semaphore,
    ) -> None:
        job_id = job["id"]
        entry = entries[adapter.slug]

        try:
            async with semaphore:
                contacts = await adapter.fetch(
                    market, zip_codes=zip_codes, client=client
                )
        except AdapterUnavailable as exc:
            async with lock:
                entry["status"] = "skipped"
                entry["error"] = _clean(str(exc)) or "Source unavailable."
                await self._checkpoint(job_id, sources)
            return
        except Exception as exc:  # noqa: BLE001 - per-source isolation is intentional
            # Never leak upstream bodies/URLs; the class name is enough for ops.
            logger.warning(
                "Sourcing adapter %s failed (%s)", adapter.slug, type(exc).__name__
            )
            async with lock:
                entry["status"] = "failed"
                entry["error"] = "Source failed during fetch. Retry the job."
                await self._checkpoint(job_id, sources)
            return

        async with lock:
            if not await self._is_running(job_id):
                return

            created_at = _now()
            batch = [
                _candidate_row(contact, job_id, created_at) for contact in contacts
            ]
            batch = await self._drop_existing(batch, job.get("organization_id"))

            if batch:
                await self.db.executemany(
                    _CANDIDATE_INSERT_SQL,
                    [_candidate_params(row) for row in batch],
                )

            entry["status"] = "done"
            entry["error"] = None
            if not adapter.has_zip and zip_codes:
                entry["note"] = (
                    "ZIP filter is not supported by this source; matched by city/state."
                )

            await self._checkpoint(job_id, sources)

    async def _drop_existing(
        self, batch: list[dict], organization_id: Optional[str]
    ) -> list[dict]:
        """
        Pre-enrichment dedupe against the same org's leads/buyers (Fix 2).

        Org-scoped with `IS NOT DISTINCT FROM` (audit fix 4): another tenant's
        address/phone must never suppress this org's row, while a system job
        (NULL org) still matches NULL-org rows.
        """
        if not batch:
            return batch

        addresses = sorted({row["address"] for row in batch})
        phone_keys = sorted({row["phone_key"] for row in batch if row["phone_key"]})

        existing_addresses: set[str] = set()
        if addresses:
            lead_rows = await self.db.fetch(
                """
                SELECT address FROM leads
                 WHERE address = ANY($1::text[]) AND deleted_at IS NULL
                   AND organization_id IS NOT DISTINCT FROM $2
                """,
                addresses,
                organization_id,
            )
            existing_addresses = {row["address"] for row in lead_rows}

        existing_phone_keys: set[str] = set()
        if phone_keys:
            buyer_rows = await self.db.fetch(
                """
                SELECT phone_key FROM buyers
                 WHERE phone_key = ANY($1::text[]) AND deleted_at IS NULL
                   AND organization_id IS NOT DISTINCT FROM $2
                """,
                phone_keys,
                organization_id,
            )
            existing_phone_keys = {row["phone_key"] for row in buyer_rows}

        return [
            row
            for row in batch
            if row["address"] not in existing_addresses
            and (
                not row["phone_key"] or row["phone_key"] not in existing_phone_keys
            )
        ]

    async def _checkpoint(self, job_id: str, sources: list[dict]) -> None:
        """
        Derive per-source and total counts from the table, then persist them.

        Caller must hold the runner's checkpoint lock (single connection). The
        counts are absolute, not incremental, so a resume cannot double-count.
        """
        rows = await self.db.fetch(_COUNTS_SQL, job_id)
        counts: dict[str, tuple[int, int]] = {}
        for row in rows:
            counts[row["source_slug"]] = (
                int(row["found"] or 0),
                int(row["phones"] or 0),
            )

        total_found = sum(found for found, _phones in counts.values())
        total_phones = sum(phones for _found, phones in counts.values())

        for entry in sources:
            found, phones = counts.get(entry.get("slug"), (0, 0))
            entry["found"] = found
            entry["phones"] = phones

        await self.db.execute(
            _CHECKPOINT_SQL,
            job_id,
            json.dumps(sources),
            total_found,
            total_phones,
            _now(),
        )

    async def _merge_and_dedupe_phones(self, job_id: str) -> None:
        """
        Canonical cross-adapter phone merge: Phase A -> B -> C (audit fix 2).

        The order is mandatory. Phase C rewrites dedupe_key to the phone key,
        which is only unique-safe after Phase B has collapsed duplicate phone
        rows; running C first raises a duplicate-key violation.
        """
        async with transaction(self.db) as conn:
            await conn.execute(_MERGE_PHONE_BACKFILL_SQL, job_id)
            await conn.execute(_MERGE_DELETE_DUPLICATE_PHONES_SQL, job_id)
            await conn.execute(_MERGE_DEDUPE_KEY_SQL, job_id)

    async def _finalize(self, job_id: str) -> bool:
        """Prune phoneless rows and mark the job completed (guarded)."""
        async with transaction(self.db) as conn:
            await conn.execute(_FINALIZE_DELETE_PHONELESS_SQL, job_id)
            result = await conn.execute(_FINALIZE_SQL, job_id, _now())
        return _affected(result) > 0

    async def _is_running(self, job_id: str) -> bool:
        row = await self.db.fetchrow(
            "SELECT status FROM sourcing_jobs WHERE id = $1", job_id
        )
        return bool(row) and row["status"] in ("running", "enriching")

    async def _mark_failed(self, job_id: str) -> None:
        try:
            await self.db.execute(
                _FAIL_JOB_SQL, job_id, "Sourcing job failed. Please retry."
            )
        except Exception:
            logger.exception("Could not mark sourcing job %s as failed", job_id)
