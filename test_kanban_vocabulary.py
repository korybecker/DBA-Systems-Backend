"""
backend/test_kanban_vocabulary.py

Contract tests for the kanban stage vocabulary (audit PR 1).

VALID_KANBAN_STAGES previously carried 'Drip Follow-up', a value that exists in
no other copy of the vocabulary and is rejected by the leads.kanban_stage CHECK
constraint (re-created by migration 054). PATCH /api/leads/{id}/stage accepted
it — it was in the validator's set — and the write then violated the constraint
-> HTTP 500. It also indexed to -1 in _get_stage_index, corrupting the ratchet
comparisons.

Pins:
  1. VALID_KANBAN_STAGES mirrors STAGE_ORDER (plus the pre-pipeline stages) as a set.
  2. 'Drip Follow-up' is gone from both copies.
  3. PATCH .../stage with 'Drip Follow-up' -> 400 invalid-stage (not 500).
  4. The service guard rejects an unknown stage before any DB access.

Run: pytest backend/test_kanban_vocabulary.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv

load_dotenv()

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from core.deps import require_prospect_access
from leads.router import router as leads_router
from leads.schemas import VALID_KANBAN_STAGES
from leads.service import STAGE_ORDER, LeadService

ADMIN = {
    "authenticated": True,
    "sub": "admin",
    "username": "admin",
    "operator_id": "op-1",
    "role": "admin",
    "organization_id": None,
    "prospect_dialer_access": True,
    "agent_dialer_access": True,
}


class DummyDB:
    """No DB access is expected: an invalid stage is rejected up front."""

    async def fetchrow(self, *args, **kwargs):  # pragma: no cover - guard trips first
        raise AssertionError("unexpected DB read for an invalid stage")

    async def execute(self, *args, **kwargs):  # pragma: no cover - guard trips first
        raise AssertionError("unexpected DB write for an invalid stage")


def make_client(db) -> TestClient:
    app = FastAPI()
    app.include_router(leads_router)
    app.state.db = db
    app.dependency_overrides[require_prospect_access] = lambda: ADMIN
    return TestClient(app)


def test_vocabulary_mirrors_stage_order():
    # VALID_KANBAN_STAGES is now DERIVED from STAGE_ORDER in leads/constants.py,
    # so the two are identical by construction (PR 4 §2).
    assert set(VALID_KANBAN_STAGES) == set(STAGE_ORDER)


def test_drip_follow_up_removed_from_every_copy():
    assert "Drip Follow-up" not in VALID_KANBAN_STAGES
    assert "Drip Follow-up" not in STAGE_ORDER


def test_patch_stage_with_drip_follow_up_is_400_invalid_stage():
    client = make_client(DummyDB())

    res = client.patch("/api/leads/lead-1/stage", json={"kanban_stage": "Drip Follow-up"})

    assert res.status_code == 400, res.text
    body = res.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/invalid-stage"
    assert body["status"] == 400
    assert body["title"] == "Invalid Kanban Stage"


def test_service_guard_rejects_unknown_stage_before_db():
    with pytest.raises(ValueError):
        asyncio.run(LeadService(DummyDB()).update_lead_stage("lead-1", "Drip Follow-up"))


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
