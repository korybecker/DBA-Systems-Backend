"""
backend/test_sourcing_counters.py

Derived-counter contract (audit fix 1). Counters are recomputed at each
checkpoint from a scoped GROUP BY — never `+=` — because:
- asyncpg executemany discards per-statement results, and
- ON CONFLICT (job_id, dedupe_key) DO NOTHING silently suppresses rows, so
  len(batch) overcounts cross-adapter duplicates.

The same tests prove the counters move while the job is still running.
"""

from __future__ import annotations

import asyncio
import json

import pytest

import sourcing.service as sourcing_service
from sourcing.adapters.base import SourcedContact
from sourcing.service import SourcingService
from sourcing_test_db import FakeSourcingDB


def _contact(name: str, phone: str, *, slug: str, address: str = "1 Main St") -> SourcedContact:
    return SourcedContact(
        business_name=name,
        owner_name=None,
        phone=phone,
        email=None,
        street=address,
        city="Nashville",
        state="TN",
        zip_code="37201",
        source_slug=slug,
        source_url=None,
        lead_source="Permit",
        kind="business",
    )


class StaticAdapter:
    def __init__(self, slug: str, contacts: list[SourcedContact]):
        self.slug = slug
        self.tier = "free"
        self.states = {"TN"}
        self.cities = None
        self.has_zip = True
        self.includes_phone = True
        self.destinations = {"buyer"}
        self.contacts = contacts
        self.fetch_calls = 0

    async def fetch(self, market, *, zip_codes, client):
        self.fetch_calls += 1
        return list(self.contacts)


class PollingAdapter(StaticAdapter):
    """Waits for a sibling's checkpoint before returning (live-counter probe)."""

    def __init__(self, slug: str, db: FakeSourcingDB):
        super().__init__(slug, [])
        self.db = db
        self.observed: list[int] = []

    async def fetch(self, market, *, zip_codes, client):
        for _ in range(500):
            found = self.db.jobs["job-1"]["found_count"]
            if found >= 1:
                self.observed.append(found)
                break
            await asyncio.sleep(0)
        return []


def _sources(adapters) -> str:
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


def _run(db: FakeSourcingDB, adapters) -> None:
    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: adapters
            )
            await SourcingService(db).run_job("job-1")

    asyncio.run(run())


def test_duplicate_phone_across_adapters_is_not_double_counted():
    db = FakeSourcingDB()
    alpha = StaticAdapter("a", [_contact("ACME LLC", "615-555-0101", slug="a")])
    beta = StaticAdapter("b", [_contact("ACME LLC", "615-555-0101", slug="b")])
    db.add_job(sources_json=_sources([alpha, beta]))

    _run(db, [alpha, beta])

    job = db.jobs["job-1"]
    assert job["status"] == "completed"
    assert job["found_count"] == 1
    assert job["phone_count"] == 1
    assert len(db.candidates) == 1

    sources = json.loads(job["sources_json"])
    assert sum(entry["found"] for entry in sources) == 1
    assert [entry["status"] for entry in sources] == ["done", "done"]


def test_checkpoint_is_derived_not_incremental():
    db = FakeSourcingDB()
    db.add_job(status="running")
    db.add_candidate("job-1", id="c1", has_phone=1, phone_key="6155550101", dedupe_key="k1")
    db.add_candidate("job-1", id="c2", has_phone=1, phone_key="6155550202", dedupe_key="k2")
    sources = [{"slug": "a", "status": "done", "found": 0, "phones": 0}]

    async def run():
        service = SourcingService(db)
        await service._checkpoint("job-1", sources)
        first = (db.jobs["job-1"]["found_count"], db.jobs["job-1"]["phone_count"])
        await service._checkpoint("job-1", sources)
        second = (db.jobs["job-1"]["found_count"], db.jobs["job-1"]["phone_count"])
        return first, second

    first, second = asyncio.run(run())
    assert first == (2, 2)
    assert second == (2, 2)  # re-running the checkpoint cannot double-count


def test_counters_move_while_the_job_is_still_running():
    db = FakeSourcingDB()
    alpha = StaticAdapter("a", [_contact("ACME LLC", "615-555-0101", slug="a")])
    beta = PollingAdapter("b", db)
    db.add_job(sources_json=_sources([alpha, beta]))

    _run(db, [alpha, beta])

    # beta observed alpha's checkpoint before finishing — the live-counter UX
    # contract, not an end-of-job batch update.
    assert beta.observed == [1]
    assert db.jobs["job-1"]["found_count"] == 1
    assert db.jobs["job-1"]["status"] == "completed"
