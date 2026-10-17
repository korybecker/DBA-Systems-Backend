"""
backend/test_sourcing_isolation.py

Tenant isolation (S1 acceptance: "two orgs running the same market in parallel
never see each other's rows"):
- cross-org job ids behave as missing (404, no existence leak);
- pre-enrichment dedupe is org-scoped, so another tenant's lead/buyer never
  suppresses this org's candidates (audit fix 4).
"""

from __future__ import annotations

import asyncio
import json

import pytest

import sourcing.service as sourcing_service
from sourcing.adapters.base import SourcedContact
from sourcing.service import SourcingService
from sourcing_test_db import FakeSourcingDB


class OneContactAdapter:
    slug = "nashville_permits"
    tier = "free"
    states = {"TN"}
    cities = None
    has_zip = True
    includes_phone = True
    destinations = {"buyer"}

    def __init__(self, contact: SourcedContact):
        self.contact = contact
        self.fetch_calls = 0

    async def fetch(self, market, *, zip_codes, client):
        self.fetch_calls += 1
        return [self.contact]


def _contact(address: str = "1 Main St", phone: str = "615-555-0101") -> SourcedContact:
    return SourcedContact(
        business_name="ACME LLC",
        owner_name=None,
        phone=phone,
        email=None,
        street=address,
        city="Nashville",
        state="TN",
        zip_code="37201",
        source_slug="nashville_permits",
        source_url=None,
        lead_source="Permit",
        kind="business",
    )


def _run(db: FakeSourcingDB, adapter: OneContactAdapter, job_id: str = "job-1") -> None:
    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: [adapter]
            )
            await SourcingService(db).run_job(job_id)

    asyncio.run(run())


def _sources(adapter) -> str:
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
        ]
    )


def test_existing_lead_in_another_org_does_not_drop_the_candidate():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-1", sources_json=_sources(OneContactAdapter(_contact())))
    db.add_lead(
        address="1 Main St, Nashville, TN 37201",
        organization_id="org-2",
    )
    adapter = OneContactAdapter(_contact())

    _run(db, adapter)

    assert len(db.candidates) == 1
    assert db.jobs["job-1"]["found_count"] == 1


def test_existing_lead_in_the_same_org_drops_the_candidate():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-1", sources_json=_sources(OneContactAdapter(_contact())))
    db.add_lead(
        address="1 Main St, Nashville, TN 37201",
        organization_id="org-1",
    )
    adapter = OneContactAdapter(_contact())

    _run(db, adapter)

    assert db.candidates == {}
    assert db.jobs["job-1"]["found_count"] == 0


def test_existing_buyer_in_another_org_does_not_drop_the_candidate():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-1", sources_json=_sources(OneContactAdapter(_contact())))
    db.add_buyer(phone_key="6155550101", organization_id="org-2")
    adapter = OneContactAdapter(_contact())

    _run(db, adapter)

    assert len(db.candidates) == 1


def test_existing_buyer_in_the_same_org_drops_the_candidate():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-1", sources_json=_sources(OneContactAdapter(_contact())))
    db.add_buyer(phone_key="6155550101", organization_id="org-1")
    adapter = OneContactAdapter(_contact())

    _run(db, adapter)

    assert db.candidates == {}


def test_cross_org_job_reads_return_none():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-1")
    service = SourcingService(db)

    async def run():
        assert await service._load_owned_job("job-1", {"organization_id": "org-2"}) is None
        assert await service.get_owned_job("job-1", {"organization_id": "org-2"}) is None
        assert await service.get_job("job-1", {"organization_id": "org-2"}) is None

        owned = await service.get_job("job-1", {"organization_id": "org-1"})
        assert owned is not None
        assert owned["id"] == "job-1"

    asyncio.run(run())


def test_null_org_system_job_is_only_owned_by_null_org_callers():
    db = FakeSourcingDB()
    db.add_job(organization_id=None)
    service = SourcingService(db)

    async def run():
        assert await service.get_job("job-1", {"organization_id": None}) is not None
        assert await service.get_job("job-1", {"organization_id": "org-1"}) is None

    asyncio.run(run())
