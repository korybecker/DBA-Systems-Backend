"""
backend/test_sourcing_jobs.py

Sourcing job runner contract (S1 §6):
- pending jobs are claimed atomically; a FRESH running lease is never stolen;
- a stale running/enriching job is reclaimed by exactly ONE worker (the
  conditional UPDATE ... RETURNING hardening);
- resume skips sources already marked done;
- adapter failures (skipped/failed) do not fail the whole job;
- finalize prunes phoneless rows and marks the job completed;
- job creation seeds sources_json and schedules the BackgroundTask.
"""

from __future__ import annotations

import asyncio
import json

import pytest
from fastapi import BackgroundTasks

import sourcing.service as sourcing_service
from sourcing.adapters.base import AdapterUnavailable, SourcedContact
from sourcing.schemas import SourcingJobCreateRequest
from sourcing.service import (
    _RECLAIM_STALE_SQL,
    NoEligibleAdaptersError,
    SourcingService,
)
from sourcing_test_db import FakeSourcingDB, _iso


# ─────────────────────────────────────────────────────────────────────────────
# Test doubles
# ─────────────────────────────────────────────────────────────────────────────


class StubAdapter:
    def __init__(
        self,
        slug: str,
        contacts: list[SourcedContact] | None = None,
        *,
        error: Exception | None = None,
        has_zip: bool = True,
        includes_phone: bool = True,
        tier: str = "free",
        on_fetch=None,
    ):
        self.slug = slug
        self.tier = tier
        self.has_zip = has_zip
        self.includes_phone = includes_phone
        self.states = {"TN"}
        self.cities = None
        self.destinations = {"buyer"}
        self.contacts = contacts or []
        self.error = error
        self.on_fetch = on_fetch
        self.fetch_calls = 0

    async def fetch(self, market, *, zip_codes, client):
        self.fetch_calls += 1
        if self.on_fetch:
            self.on_fetch()
        if self.error:
            raise self.error
        return list(self.contacts)


def _contact(
    name: str,
    phone: str | None,
    *,
    address: str = "1 Main St",
    zip_code: str = "37201",
    slug: str = "a",
    source_url: str | None = None,
) -> SourcedContact:
    return SourcedContact(
        business_name=name,
        owner_name=None,
        phone=phone,
        email=None,
        street=address,
        city="Nashville",
        state="TN",
        zip_code=zip_code,
        source_slug=slug,
        source_url=source_url,
        lead_source="Permit",
        kind="business",
    )


def _sources(adapters: list[StubAdapter]) -> str:
    return json.dumps(
        [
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
    )


def _run_job(db: FakeSourcingDB, adapters: list[StubAdapter], job_id: str = "job-1"):
    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: adapters
            )
            await SourcingService(db).run_job(job_id)

    asyncio.run(run())


def _add_job(db: FakeSourcingDB, adapters: list[StubAdapter], **overrides) -> dict:
    return db.add_job(sources_json=_sources(adapters), **overrides)


# ─────────────────────────────────────────────────────────────────────────────
# Claim / resume
# ─────────────────────────────────────────────────────────────────────────────


def test_pending_job_is_claimed_and_completed():
    db = FakeSourcingDB()
    adapter = StubAdapter("a", [_contact("ACME", "615-555-0101", slug="a")])
    _add_job(db, [adapter])

    _run_job(db, [adapter])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["started_at"] and job["completed_at"]
    assert job["found_count"] == 1
    assert job["phone_count"] == 1
    assert adapter.fetch_calls == 1

    sources = json.loads(job["sources_json"])
    assert sources[0]["status"] == "done"
    assert sources[0]["found"] == 1
    assert sources[0]["phones"] == 1


def test_stale_running_job_is_reclaimed_and_resumed():
    db = FakeSourcingDB()
    adapter = StubAdapter("a", [_contact("ACME", "615-555-0101", slug="a")])
    _add_job(db, [adapter], status="running", updated_at=_iso(20))
    original_updated_at = db.jobs["job-1"]["updated_at"]

    _run_job(db, [adapter])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["updated_at"] > original_updated_at
    assert adapter.fetch_calls == 1


def test_fresh_running_job_is_not_stolen():
    db = FakeSourcingDB()
    adapter = StubAdapter("a", [_contact("ACME", "615-555-0101", slug="a")])
    _add_job(db, [adapter], status="running", updated_at=_iso())

    _run_job(db, [adapter])

    assert db.jobs["job-1"]["status"] == "running"
    assert adapter.fetch_calls == 0
    assert db.candidates == {}


def test_two_workers_cannot_reclaim_the_same_stale_job():
    db = FakeSourcingDB()
    _add_job(db, [], status="running", updated_at=_iso(20))

    async def run():
        service = SourcingService(db)
        first = await service._claim_or_resume("job-1")
        second = await service._claim_or_resume("job-1")
        return first, second

    first, second = asyncio.run(run())
    assert first is not None
    assert second is None


def test_stale_reclaim_sql_is_atomic():
    normalized = " ".join(_RECLAIM_STALE_SQL.split())
    assert "status IN ('running', 'enriching')" in normalized
    assert "updated_at < $3" in normalized
    assert normalized.endswith("RETURNING id")


def test_finalize_phoneless_predicate_is_integer_safe():
    # has_phone is INTEGER; PostgreSQL rejects `NOT has_phone` with
    # DatatypeMismatchError ("argument of NOT must be type boolean").
    from sourcing.service import _FINALIZE_DELETE_PHONELESS_SQL

    normalized = " ".join(_FINALIZE_DELETE_PHONELESS_SQL.split())
    assert "has_phone = 0" in normalized
    assert "NOT has_phone" not in normalized


def test_resume_skips_sources_already_done():
    db = FakeSourcingDB()
    done = StubAdapter("a", [_contact("SHOULD NOT RUN", "615-555-0199", slug="a")])
    pending = StubAdapter("b", [_contact("BETA LLC", "615-555-0202", slug="b")])
    job = _add_job(db, [done, pending], status="running", updated_at=_iso(20))
    job["sources_json"] = json.dumps(
        [
            {
                "slug": "a",
                "tier": "free",
                "status": "done",
                "found": 1,
                "phones": 1,
                "error": None,
                "note": None,
            },
            {
                "slug": "b",
                "tier": "free",
                "status": "pending",
                "found": 0,
                "phones": 0,
                "error": None,
                "note": None,
            },
        ]
    )
    db.add_candidate(
        "job-1",
        id="existing-a",
        source_slug="a",
        business_name="ALPHA LLC",
        phone="615-555-0101",
        phone_key="6155550101",
        has_phone=1,
        dedupe_key="6155550101",
        name_addr_key="alpha",
    )

    _run_job(db, [done, pending])

    assert done.fetch_calls == 0
    assert pending.fetch_calls == 1
    assert db.jobs["job-1"]["status"] == "completed"
    assert db.jobs["job-1"]["found_count"] == 2


# ─────────────────────────────────────────────────────────────────────────────
# Per-source failure isolation
# ─────────────────────────────────────────────────────────────────────────────


def test_unavailable_adapter_is_skipped_and_job_completes():
    db = FakeSourcingDB()
    unavailable = StubAdapter(
        "a", error=AdapterUnavailable("UI-only export; no API.")
    )
    working = StubAdapter("b", [_contact("BETA LLC", "615-555-0202", slug="b")])
    _add_job(db, [unavailable, working])

    _run_job(db, [unavailable, working])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["found_count"] == 1
    sources = {entry["slug"]: entry for entry in json.loads(job["sources_json"])}
    assert sources["a"]["status"] == "skipped"
    assert "UI-only" in sources["a"]["error"]
    assert sources["b"]["status"] == "done"
    # The skipped source had nothing to contribute; derived counts stay zero.
    assert sources["a"]["found"] == 0


def test_adapter_crash_marks_source_failed_without_failing_job():
    db = FakeSourcingDB()
    broken = StubAdapter("a", error=RuntimeError("upstream exploded"))
    working = StubAdapter("b", [_contact("BETA LLC", "615-555-0202", slug="b")])
    _add_job(db, [broken, working])

    _run_job(db, [broken, working])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["error"] is None
    sources = {entry["slug"]: entry for entry in json.loads(job["sources_json"])}
    assert sources["a"]["status"] == "failed"
    # Never leak the upstream exception text to clients.
    assert "upstream exploded" not in sources["a"]["error"]
    assert sources["b"]["status"] == "done"


def test_discarded_job_does_not_persist_candidates():
    db = FakeSourcingDB()
    adapter = StubAdapter("a", [_contact("ACME", "615-555-0101", slug="a")])
    _add_job(db, [adapter], status="running", updated_at=_iso(20))

    def discard():
        db.jobs["job-1"]["status"] = "discarded"

    adapter.on_fetch = discard

    _run_job(db, [adapter])

    assert db.candidates == {}
    assert db.jobs["job-1"]["status"] == "discarded"


# ─────────────────────────────────────────────────────────────────────────────
# Finalize
# ─────────────────────────────────────────────────────────────────────────────


def test_finalize_prunes_phoneless_candidates_and_updates_sources():
    db = FakeSourcingDB()
    adapter = StubAdapter(
        "a",
        [
            _contact("PHONE LLC", "615-555-0101", address="1 Main St", slug="a"),
            _contact("NOPHONE LLC", None, address="2 Main St", slug="a"),
        ],
    )
    _add_job(db, [adapter])

    _run_job(db, [adapter])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["found_count"] == 1
    assert job["phone_count"] == 1
    assert len(db.candidates) == 1
    assert next(iter(db.candidates.values()))["business_name"] == "PHONE LLC"
    sources = json.loads(job["sources_json"])
    assert sources[0]["found"] == 1


def test_zip_fallback_note_is_recorded_for_non_zip_sources():
    db = FakeSourcingDB()
    adapter = StubAdapter("a", [_contact("ACME", "615-555-0101", slug="a")], has_zip=False)
    _add_job(db, [adapter], zip_codes='["37201"]')

    _run_job(db, [adapter])

    sources = json.loads(db.jobs["job-1"]["sources_json"])
    assert "ZIP filter" in (sources[0]["note"] or "")


# ─────────────────────────────────────────────────────────────────────────────
# Job creation
# ─────────────────────────────────────────────────────────────────────────────


def test_create_job_seeds_sources_and_schedules_runner():
    db = FakeSourcingDB()
    adapter = StubAdapter("a")
    data = SourcingJobCreateRequest(
        market_state="tn",
        market_city="Nashville",
        zip_codes=["37201"],
        destination="buyer",
        include_paid=False,
        list_name="Nashville Sourced",
    )
    background = BackgroundTasks()

    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: [adapter]
            )
            return await SourcingService(db).create_job(
                data, {"operator_id": "op-1", "organization_id": "org-1"}, background
            )

    job_id = asyncio.run(run())

    job = db.jobs[job_id]
    assert job["status"] == "pending"
    assert job["market_state"] == "TN"
    assert job["zip_codes"] == '["37201"]'
    assert job["list_name"] == "Nashville Sourced"
    sources = json.loads(job["sources_json"])
    assert [entry["slug"] for entry in sources] == ["a"]
    assert sources[0]["status"] == "pending"

    assert len(background.tasks) == 1
    from sourcing.tasks import run_sourcing_job

    assert background.tasks[0].func is run_sourcing_job
    assert background.tasks[0].args == (job_id,)


def test_create_job_rejects_markets_without_sources():
    db = FakeSourcingDB()
    data = SourcingJobCreateRequest(
        market_state="CA", market_city=None, destination="buyer", list_name="CA"
    )

    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: []
            )
            await SourcingService(db).create_job(data, {"organization_id": "org-1"}, BackgroundTasks())

    with pytest.raises(NoEligibleAdaptersError):
        asyncio.run(run())
