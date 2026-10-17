"""
backend/test_sourcing_dedupe.py

Canonical cross-adapter/post-enrichment phone merge (audit fix 2):

    Phase A  backfill a phoneless row's phone from a phone-bearing sibling
             sharing name_addr_key (dedupe_key is never touched here)
    Phase B  collapse to one row per phone_key with a deterministic
             ROW_NUMBER() tiebreak (created_at, id)
    Phase C  rewrite dedupe_key to the phone key (safe only after B)

The order is load-bearing: C before B violates the unique
(job_id, dedupe_key) index as soon as duplicates collapse.
"""

from __future__ import annotations

import asyncio

from sourcing.service import SourcingService
from sourcing_test_db import FakeSourcingDB


def _merge(db: FakeSourcingDB) -> None:
    async def run():
        await SourcingService(db)._merge_and_dedupe_phones("job-1")

    asyncio.run(run())


def test_same_phone_and_created_at_keeps_the_smallest_id():
    db = FakeSourcingDB()
    db.add_job(status="running")
    created_at = "2026-01-01T00:00:00+00:00"
    for candidate_id in ("bbb", "aaa"):
        db.add_candidate(
            "job-1",
            id=candidate_id,
            phone="615-555-0101",
            phone_key="6155550101",
            has_phone=1,
            dedupe_key="name-key",
            name_addr_key="name-key",
            created_at=created_at,
        )

    _merge(db)

    assert set(db.candidates) == {"aaa"}
    assert db.candidates["aaa"]["dedupe_key"] == "6155550101"


def test_phoneless_row_is_backfilled_from_a_phone_bearing_sibling():
    db = FakeSourcingDB()
    db.add_job(status="running")
    db.add_candidate(
        "job-1",
        id="no-phone",
        phone=None,
        phone_key=None,
        has_phone=0,
        dedupe_key="hash-key",
        name_addr_key="shared-name-address",
        created_at="2026-01-01T00:00:00+00:00",
        business_name="ACME LLC",
    )
    db.add_candidate(
        "job-1",
        id="with-phone",
        phone="615-555-0101",
        phone_key="6155550101",
        has_phone=1,
        dedupe_key="6155550101",
        name_addr_key="shared-name-address",
        created_at="2026-01-01T00:00:01+00:00",
        business_name="ACME LLC",
    )

    _merge(db)

    assert set(db.candidates) == {"no-phone"}
    survivor = db.candidates["no-phone"]
    assert survivor["phone"] == "615-555-0101"
    assert survivor["phone_key"] == "6155550101"
    assert survivor["has_phone"] == 1
    assert survivor["dedupe_key"] == "6155550101"


def test_distinct_phones_both_survive():
    db = FakeSourcingDB()
    db.add_job(status="running")
    db.add_candidate("job-1", id="a", phone="615-555-0101", phone_key="6155550101", has_phone=1, dedupe_key="k1")
    db.add_candidate("job-1", id="b", phone="615-555-0202", phone_key="6155550202", has_phone=1, dedupe_key="k2")

    _merge(db)

    assert set(db.candidates) == {"a", "b"}
    assert db.candidates["a"]["dedupe_key"] == "6155550101"
    assert db.candidates["b"]["dedupe_key"] == "6155550202"


def test_phoneless_row_without_a_sibling_keeps_its_name_address_key():
    db = FakeSourcingDB()
    db.add_job(status="running")
    db.add_candidate(
        "job-1",
        id="lonely",
        phone=None,
        phone_key=None,
        has_phone=0,
        dedupe_key="hash-only",
        name_addr_key="hash-only",
    )

    _merge(db)

    assert db.candidates["lonely"]["dedupe_key"] == "hash-only"
    assert db.candidates["lonely"]["has_phone"] == 0
