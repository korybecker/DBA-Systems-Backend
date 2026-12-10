"""
backend/test_sourcing_commit.py

Commit + discard contract (S1 §7):
- commit inserts through the shared `insert_leads_into_list` helper, creating a
  buyer/prospect/agent list with the right shape and returning imported_count;
- commit is idempotent (double-click returns the same list);
- only completed jobs commit (409 otherwise);
- cross-org jobs are invisible (404);
- the address dedupe guard is org-scoped (another tenant's lead never blocks);
- discard deletes candidates and is refused for committed jobs.

Router tests assert RFC 7807 bodies, not just status codes.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi import BackgroundTasks, HTTPException

from sourcing.router import (
    commit_sourcing_job,
    create_sourcing_job,
    discard_sourcing_job,
    get_sourcing_job,
)
from sourcing.schemas import SourcingJobCreateRequest, SourcingJobResponse
from sourcing.service import JobNotCommittableError, SourcingService
import sourcing.service as sourcing_service
from sourcing_test_db import FakeSourcingDB


def _add_candidate(
    db: FakeSourcingDB,
    *,
    candidate_id: str,
    name: str,
    phone: str,
    address: str,
    lead_source: str = "Permit",
    source_url: str | None = None,
    kind: str = "business",
) -> None:
    phone_key_value = "".join(ch for ch in phone if ch.isdigit())[-10:]
    db.add_candidate(
        "job-1",
        id=candidate_id,
        business_name=name,
        phone=phone,
        phone_key=phone_key_value,
        has_phone=1,
        address=address,
        dedupe_key=phone_key_value,
        name_addr_key=f"name-{candidate_id}",
        lead_source=lead_source,
        source_url=source_url,
        kind=kind,
    )


def _completed_job(
    db: FakeSourcingDB,
    *,
    organization_id: str = "org-1",
    destination: str = "buyer",
    list_name: str = "Nashville Sourced",
) -> FakeSourcingDB:
    db.add_job(
        status="completed",
        organization_id=organization_id,
        destination=destination,
        list_name=list_name,
    )
    _add_candidate(
        db,
        candidate_id="c1",
        name="ACME LLC",
        phone="615-555-0101",
        address="1 Main St, Nashville, TN 37201",
    )
    _add_candidate(
        db,
        candidate_id="c2",
        name="BETA LLC",
        phone="615-555-0202",
        address="2 Main St, Nashville, TN 37201",
        lead_source="Contractor License",
        source_url="https://example.com/beta",
    )
    return db


def _commit(
    db: FakeSourcingDB,
    *,
    job_id: str = "job-1",
    organization_id: str = "org-1",
    list_name: str | None = None,
):
    async def run():
        return await SourcingService(db).commit_job(
            job_id, {"organization_id": organization_id}, list_name
        )

    return asyncio.run(run())


def _request(db: FakeSourcingDB, path: str = "/api/sourcing/jobs/job-1"):
    return SimpleNamespace(
        url=SimpleNamespace(path=path),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _user(org: str = "org-1") -> dict:
    return {"role": "admin", "organization_id": org, "operator_id": "op-1", "sub": "admin"}


# ─────────────────────────────────────────────────────────────────────────────
# Service
# ─────────────────────────────────────────────────────────────────────────────


def test_commit_creates_a_buyer_campaign_list_with_buyers():
    db = _completed_job(FakeSourcingDB())

    result = _commit(db)

    assert result is not None
    assert result["imported_count"] == 2
    assert result["list_name"] == "Nashville Sourced"

    campaign_list = db.lists[result["list_id"]]
    assert campaign_list["name"] == "Nashville Sourced"
    assert campaign_list["organization_id"] == "org-1"
    assert campaign_list["is_buyer_list"] == 1
    assert campaign_list["list_type"] == "BUYER"

    assert db.leads == []
    assert len(db.buyers) == 2
    by_name = {buyer["full_name"]: buyer for buyer in db.buyers}
    assert set(by_name) == {"ACME LLC", "BETA LLC"}
    for buyer in db.buyers:
        assert buyer["list_id"] == result["list_id"]
        assert buyer["source"] == "import"
        assert buyer["organization_id"] == "org-1"

    job = db.jobs["job-1"]
    assert job["status"] == "committed"
    assert job["committed_list_id"] == result["list_id"]
    # Raw source payloads are dropped after commit (PII minimization).
    assert all(candidate["raw"] is None for candidate in db.candidates.values())


def test_commit_is_idempotent_on_double_click():
    db = _completed_job(FakeSourcingDB())

    first = _commit(db)
    second = _commit(db)

    assert first is not None and second is not None
    assert second["list_id"] == first["list_id"]
    assert second["list_name"] == first["list_name"]
    assert second["imported_count"] == 2
    assert len(db.lists) == 1
    assert len(db.buyers) == 2


def test_commit_requires_a_completed_job():
    db = FakeSourcingDB()
    db.add_job(status="running")

    with pytest.raises(JobNotCommittableError):
        _commit(db)


def test_commit_list_name_override_wins():
    db = _completed_job(FakeSourcingDB())

    result = _commit(db, list_name="  Custom Nashville List  ")

    assert result is not None
    assert result["list_name"] == "Custom Nashville List"
    assert db.lists[result["list_id"]]["name"] == "Custom Nashville List"


def test_prospect_destination_is_not_a_buyer_list():
    db = _completed_job(FakeSourcingDB(), destination="prospect")

    result = _commit(db)

    assert result is not None
    assert db.lists[result["list_id"]]["is_buyer_list"] == 0
    assert db.lists[result["list_id"]]["list_type"] == "PROSPECT"


def test_agent_destination_creates_an_agent_list():
    db = _completed_job(FakeSourcingDB(), destination="agent")

    result = _commit(db)

    assert result is not None
    assert db.lists[result["list_id"]]["list_type"] == "AGENT"
    assert db.lists[result["list_id"]]["is_buyer_list"] == 0


def test_commit_dedupes_against_the_same_org_buyer():
    db = _completed_job(FakeSourcingDB())
    db.add_buyer(
        id="existing-buyer",
        organization_id="org-1",
        phone_key="6155550101",
        deleted_at=None,
    )

    result = _commit(db)

    assert result is not None
    assert result["imported_count"] == 1
    assert len(db.buyers) == 2  # the pre-existing buyer plus one inserted


def test_commit_does_not_dedupe_against_another_orgs_buyer():
    db = _completed_job(FakeSourcingDB())
    db.add_buyer(
        id="other-org-buyer",
        organization_id="org-2",
        phone_key="6155550101",
        deleted_at=None,
    )

    result = _commit(db)

    assert result is not None
    assert result["imported_count"] == 2
    assert len(db.buyers) == 3  # the other org's buyer is untouched


def test_commit_cross_org_returns_none():
    db = _completed_job(FakeSourcingDB(), organization_id="org-2")

    assert _commit(db, organization_id="org-1") is None
    assert db.jobs["job-1"]["status"] == "completed"
    assert db.leads == []


def test_discard_deletes_candidates_and_marks_discarded():
    db = _completed_job(FakeSourcingDB())

    async def run():
        return await SourcingService(db).discard_job("job-1", {"organization_id": "org-1"})

    assert asyncio.run(run()) is True
    assert db.candidates == {}
    assert db.jobs["job-1"]["status"] == "discarded"


def test_discard_refuses_a_committed_job():
    db = _completed_job(FakeSourcingDB())
    _commit(db)

    async def run():
        await SourcingService(db).discard_job("job-1", {"organization_id": "org-1"})

    with pytest.raises(JobNotCommittableError):
        asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Router (RFC 7807)
# ─────────────────────────────────────────────────────────────────────────────


def test_router_commit_missing_job_returns_404_problem():
    async def run():
        await commit_sourcing_job(_request(FakeSourcingDB()), "missing", _user(), None)

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(run())
    assert excinfo.value.status_code == 404
    assert excinfo.value.detail["type"] == "https://dba-system.example.com/errors/not-found"
    assert excinfo.value.detail["status"] == 404


def test_router_commit_incomplete_job_returns_409_problem():
    db = FakeSourcingDB()
    db.add_job(status="running")

    async def run():
        await commit_sourcing_job(_request(db), "job-1", _user(), None)

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(run())
    assert excinfo.value.status_code == 409
    assert (
        excinfo.value.detail["type"]
        == "https://dba-system.example.com/errors/job-not-committable"
    )


def test_router_get_job_returns_the_response_model():
    db = FakeSourcingDB()
    db.add_job(status="completed", sources_json=json.dumps([]))

    async def run():
        return await get_sourcing_job(_request(db), "job-1", _user())

    response = asyncio.run(run())
    assert isinstance(response, SourcingJobResponse)
    assert response.id == "job-1"
    assert response.status == "completed"


def test_router_get_job_cross_org_returns_404():
    db = FakeSourcingDB()
    db.add_job(organization_id="org-2")

    async def run():
        await get_sourcing_job(_request(db), "job-1", _user("org-1"))

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(run())
    assert excinfo.value.status_code == 404


def test_router_discard_committed_job_returns_409_problem():
    db = _completed_job(FakeSourcingDB())
    _commit(db)

    async def run():
        await discard_sourcing_job(_request(db), "job-1", _user())

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(run())
    assert excinfo.value.status_code == 409
    assert (
        excinfo.value.detail["type"]
        == "https://dba-system.example.com/errors/job-not-committable"
    )


def test_router_create_job_without_sources_returns_422_problem():
    db = FakeSourcingDB()
    data = SourcingJobCreateRequest(
        market_state="CA", market_city=None, destination="buyer", list_name="CA"
    )

    async def run():
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                sourcing_service, "eligible_adapters", lambda *args, **kwargs: []
            )
            await create_sourcing_job(_request(db), data, BackgroundTasks(), _user())

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(run())
    assert excinfo.value.status_code == 422
    assert (
        excinfo.value.detail["type"]
        == "https://dba-system.example.com/errors/no-eligible-adapters"
    )
