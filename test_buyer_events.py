"""
backend/test_buyer_events.py

Tests for Task 0.6 — first-class buyer follow-ups on the shared events model.

Covers:
- Polymorphic schema validation: exactly one of lead_id/agent_id/buyer_id
  (mutant pairs rejected, buyer-only accepted, response includes buyer_id).
- Migration 081: buyer_id column + FK/index + at-most-one-owner CHECK.
- EventService: service-layer owner validation, buyer visibility/soft-delete
  checks, buyer_id persistence for one-off and recurring series, recurring
  expansion preserving buyer_id, buyer-filtered reads, soft-deleted buyer
  event hiding, include_buyer_events scope filtering.
- Events router: 201 buyer callback, 422 mutant, 403 without buyer scope
  (and without the matching domain scope for lead/agent events),
  404 soft-deleted/cross-org buyer, buyer-scoped reads/mutations, RFC 7807.
- CalendarService: buyer join fields, soft-deleted buyer exclusion, scope.
"""

from __future__ import annotations

import asyncio
import importlib.util as _ilu
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app_calendar.service import CalendarService
from core.deps import get_current_user
from events.router import router as events_router
from events.schemas import CreateEventRequest, EventResponse
from events.service import (
    EventOwnerUnavailableError,
    EventService,
    EventValidationError,
)


ADMIN = {
    "authenticated": True,
    "sub": "admin",
    "username": "admin",
    "operator_id": "op-admin",
    "role": "admin",
    "organization_id": "org-1",
    "prospect_dialer_access": True,
    "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

PROSPECT_EMPLOYEE = {
    "authenticated": True,
    "sub": "rep",
    "username": "rep",
    "operator_id": "op-rep",
    "role": "employee",
    "organization_id": "org-1",
    "prospect_dialer_access": True,
    "agent_dialer_access": False,
    "buyer_dialer_access": True,
}

ACQUISITION_ONLY_EMPLOYEE = {
    "authenticated": True,
    "sub": "acq",
    "username": "acq",
    "operator_id": "op-acq",
    "role": "employee",
    "organization_id": "org-1",
    "prospect_dialer_access": True,
    "agent_dialer_access": False,
    "buyer_dialer_access": False,
}

BUYER_EMPLOYEE = {
    "authenticated": True,
    "sub": "disp",
    "username": "disp",
    "operator_id": "op-disp",
    "role": "employee",
    "organization_id": "org-1",
    "prospect_dialer_access": False,
    "agent_dialer_access": False,
    "buyer_dialer_access": True,
}

AGENT_ONLY_EMPLOYEE = {
    "authenticated": True,
    "sub": "agentrep",
    "username": "agentrep",
    "operator_id": "op-agent",
    "role": "employee",
    "organization_id": "org-1",
    "prospect_dialer_access": False,
    "agent_dialer_access": True,
    "buyer_dialer_access": False,
}


def _normalize(query: str) -> str:
    return " ".join(query.split())


def _event_row_from_params(params: tuple) -> dict:
    return {
        "id": params[0],
        "lead_id": params[1],
        "agent_id": params[2],
        "buyer_id": params[3],
        "event_time": params[4],
        "outcome_notes": params[5],
        "notes": params[5],
        "status": params[6],
        "operator_id": params[7],
        "created_at": params[8],
        "updated_at": params[9],
        "organization_id": params[10],
        "assigned_operator_id": params[11] if len(params) > 11 else None,
        "recurrence_id": None,
        "recurrence_start": None,
        "recurrence_weekdays": None,
        "recurrence_times": None,
        "recurrence_until": None,
        "recurrence_canceled_at": None,
        "recurrence_occurrence_date": None,
        "deleted_at": None,
    }


def _series_row_from_params(params: tuple) -> dict:
    return {
        "id": params[0],
        "lead_id": params[1],
        "agent_id": params[2],
        "buyer_id": params[3],
        "event_time": params[4],
        "outcome_notes": params[5],
        "notes": params[5],
        "status": params[6],
        "operator_id": params[7],
        "created_at": params[8],
        "updated_at": params[9],
        "organization_id": params[10],
        "recurrence_id": params[11],
        "recurrence_start": params[12],
        "recurrence_weekdays": params[13],
        "recurrence_times": params[14],
        "recurrence_until": params[15],
        "recurrence_canceled_at": params[16],
        "recurrence_occurrence_date": params[17],
        "assigned_operator_id": params[18] if len(params) > 18 else None,
        "deleted_at": None,
    }


class FakeEventsDB:
    """In-memory events + buyers stand-in covering the buyer follow-up paths."""

    def __init__(self, buyers=None, events=None, operators=None):
        # buyers: id -> {"organization_id": str|None, "deleted_at": str|None}
        self.buyers = buyers or {}
        self.events: dict[str, dict] = {}
        for event in events or []:
            self.events[event["id"]] = dict(event)
        self.operators = operators if operators is not None else {
            "op-admin": {"organization_id": "org-1", "deleted_at": None, "username": "admin", "first_name": "Admin", "last_name": "User"},
            "op-rep": {"organization_id": "org-1", "deleted_at": None, "username": "rep", "first_name": "Rep", "last_name": "User"},
            "op-acq": {"organization_id": "org-1", "deleted_at": None, "username": "acq", "first_name": "Acq", "last_name": "User"},
            "op-disp": {"organization_id": "org-1", "deleted_at": None, "username": "disp", "first_name": "Disp", "last_name": "User"},
            "op-agent": {"organization_id": "org-1", "deleted_at": None, "username": "agentrep", "first_name": "Agent", "last_name": "User"},
        }
        self.queries: list[tuple[str, tuple]] = []

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def fetchval(self, query, *params):
        self.queries.append((query, params))
        return 0

    async def execute(self, query, *params):
        q = _normalize(query)
        self.queries.append((query, params))
        if "INSERT INTO events" in q:
            if len(params) == 19:
                row = _series_row_from_params(params)
            else:
                row = _event_row_from_params(params)
            self.events[row["id"]] = row
            return "INSERT 0 1"
        if q.startswith("UPDATE sms_conversation_commitments"):
            return "UPDATE 0"
        if q.startswith("UPDATE events"):
            if "deleted_at = $1" in q and "deleted_at IS NULL" in q and "updated_at = $2" in q:
                now = params[0]
                event_id = params[2]
                row = self.events.get(event_id)
                if not row or row.get("deleted_at") is not None:
                    return "UPDATE 0"
                if "buyer_id IS NULL" in q and row.get("buyer_id"):
                    return "UPDATE 0"
                m = re.search(r"organization_id = \$(\d+)", q)
                if m and row.get("organization_id") != params[int(m.group(1)) - 1]:
                    return "UPDATE 0"
                row["deleted_at"] = now
                row["updated_at"] = params[1]
                return "UPDATE 1"
            if "deleted_at = $1" in q and "updated_at = $1" in q:
                # stop recurring series: params = (now, recurrence_id, ...)
                now = params[0]
                key = params[1]
                count = 0
                for row in self.events.values():
                    if row.get("recurrence_id") == key and row["deleted_at"] is None:
                        row["deleted_at"] = now
                        row["updated_at"] = now
                        count += 1
                return f"UPDATE {count}"
            return "UPDATE 1"
        if q.startswith("DELETE FROM events"):
            return "DELETE 1"
        if q.startswith("UPDATE buyers"):
            return "UPDATE 1"
        if q.startswith("INSERT INTO event_reschedule_history"):
            return "INSERT 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def fetchrow(self, query, *params):
        q = _normalize(query)
        self.queries.append((query, params))
        if "FROM operators" in q and "WHERE id = $1" in q:
            op = self.operators.get(params[0])
            if not op or op.get("deleted_at") is not None or op.get("is_active", 1) != 1:
                return None
            org_filter = params[1] if len(params) > 1 else None
            if org_filter is not None and op.get("organization_id") != org_filter:
                return None
            return {"id": params[0]}
        if "FROM campaign_lists" in q:
            return {"id": params[0]}
        if "FROM buyers" in q:
            buyer = self.buyers.get(params[0])
            if not buyer or buyer.get("deleted_at") is not None:
                return None
            org_filter = params[1] if len(params) > 1 else None
            if org_filter is not None and buyer.get("organization_id") not in (None, org_filter):
                return None
            return {"id": params[0], "organization_id": buyer.get("organization_id")}
        if "SELECT recurrence_id FROM events WHERE id" in q:
            row = self.events.get(params[0])
            if not row or row.get("deleted_at") is not None:
                return None
            if "buyer_id IS NULL" in q and row.get("buyer_id"):
                return None
            return {"recurrence_id": row.get("recurrence_id")}
        if q.startswith("SELECT") and "FROM events WHERE id = $1" in q:
            row = self.events.get(params[0])
            if not row:
                return None
            if "buyer_id IS NULL" in q and row.get("buyer_id"):
                return None
            return dict(row)
        if "UPDATE events" in q and "RETURNING" in q:
            # Parse simple SET col = $n assignments and apply them.
            m = re.search(r"WHERE id = \$(\d+)", q)
            if not m:
                return None
            id_param_idx = int(m.group(1))
            event_id = params[id_param_idx - 1]
            row = self.events.get(event_id)
            if not row or row.get("deleted_at") is not None:
                return None
            if "buyer_id IS NULL" in q and row.get("buyer_id"):
                return None
            m_org = re.search(r"organization_id = \$(\d+)", q)
            if m_org and row.get("organization_id") != params[int(m_org.group(1)) - 1]:
                return None
            set_start = q.index("SET ") + 4
            set_part = q[set_start:q.index(" WHERE ", set_start)]
            for col, idx_str in re.findall(r"(\w+) = \$(\d+)", set_part):
                row[col] = params[int(idx_str) - 1]
            if "CASE WHEN status = 'Canceled' THEN 'Pending'" in set_part and row.get("status") == "Canceled":
                row["status"] = "Pending"
            row["notes"] = row.get("outcome_notes")
            return dict(row)
        if "ORDER BY event_time ASC LIMIT 1" in q:
            rid = params[0]
            candidates = [
                r for r in self.events.values()
                if r.get("recurrence_id") == rid and r.get("deleted_at") is None
            ]
            if not candidates:
                return None
            t = min(candidates, key=lambda r: r["event_time"])
            return {
                "lead_id": t["lead_id"], "agent_id": t["agent_id"],
                "buyer_id": t.get("buyer_id"),
                "notes": t.get("outcome_notes"), "operator_id": t.get("operator_id"),
                "organization_id": t.get("organization_id"),
                "assigned_operator_id": t.get("assigned_operator_id"),
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = _normalize(query)
        self.queries.append((query, params))
        if "FROM operators" in q and "ANY($1::TEXT[])" in q:
            return [
                {"id": op_id, **op}
                for op_id, op in self.operators.items()
                if op_id in set(params[0] or [])
            ]
        if "GROUP BY recurrence_id" in q:
            return []
        if "SELECT event_time, recurrence_occurrence_date FROM events" in q:
            rid = params[0]
            return [
                {
                    "event_time": r["event_time"],
                    "recurrence_occurrence_date": r.get("recurrence_occurrence_date"),
                }
                for r in self.events.values()
                if r.get("recurrence_id") == rid
            ]
        if "FROM events e WHERE" in q:
            rows = [dict(r) for r in self.events.values()]
            if "e.deleted_at IS NULL" in q:
                rows = [r for r in rows if r.get("deleted_at") is None]
            # Apply equality filters e.col = $n.
            for col, idx_str in re.findall(r"e\.(\w+) = \$(\d+)", q):
                value = params[int(idx_str) - 1]
                rows = [r for r in rows if r.get(col) == value]
            if "AND e.buyer_id IS NULL AND" in q:
                rows = [r for r in rows if not r.get("buyer_id")]
            if "e.lead_id IS NULL" in q:
                rows = [r for r in rows if not r.get("lead_id")]
            if "e.agent_id IS NULL" in q:
                rows = [r for r in rows if not r.get("agent_id")]
            if "b.deleted_at IS NULL" in q:
                rows = [
                    r for r in rows
                    if not r.get("buyer_id") or (
                        r["buyer_id"] in self.buyers
                        and self.buyers[r["buyer_id"]].get("deleted_at") is None
                    )
                ]
            return rows
        raise AssertionError(f"Unexpected fetch: {q}")


def make_client(db, user=ADMIN):
    app = FastAPI()

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Request body contains invalid fields.",
                "instance": str(request.url.path),
                "errors": [
                    {"field": ".".join(str(loc) for loc in e["loc"]), "msg": e["msg"]}
                    for e in exc.errors()
                ],
            },
        )

    app.include_router(events_router)
    app.state.db = db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


BUYER = {"organization_id": "org-1", "deleted_at": None}


# ─────────────────────────────────────────────────────────────────────────────
# 1. Schema validation
# ─────────────────────────────────────────────────────────────────────────────

def test_buyer_only_event_request_is_valid():
    req = CreateEventRequest(
        buyer_id="buyer-1",
        event_time="2026-12-21T10:00:00",
        notes="Call about 123 Main",
    )
    assert req.buyer_id == "buyer-1"
    assert req.lead_id is None and req.agent_id is None


@pytest.mark.parametrize(
    "owners",
    [
        {"buyer_id": "buyer-1", "lead_id": "lead-1"},
        {"buyer_id": "buyer-1", "agent_id": "agent-1"},
        {"lead_id": "lead-1", "agent_id": "agent-1"},
        {"buyer_id": "buyer-1", "lead_id": "lead-1", "agent_id": "agent-1"},
        {},
    ],
)
def test_buyer_event_request_rejects_mutant_or_orphan_owners(owners):
    with pytest.raises(ValidationError):
        CreateEventRequest(event_time="2026-12-21T10:00:00", notes="n", **owners)


def test_event_response_round_trips_buyer_id():
    resp = EventResponse(
        id="evt-1",
        buyer_id="buyer-1",
        event_time="2026-12-21T10:00:00",
        notes="Callback",
        status="Pending",
        created_at="2026-12-20T00:00:00+00:00",
    )
    assert resp.model_dump()["buyer_id"] == "buyer-1"


# ─────────────────────────────────────────────────────────────────────────────
# 2. Migration 081
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_081_adds_buyer_events_schema():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "081_buyer_events.py",
    )
    spec = _ilu.spec_from_file_location("migration_081", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 81
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    assert "ALTER TABLE events ADD COLUMN IF NOT EXISTS buyer_id TEXT REFERENCES buyers(id)" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_events_buyer_id ON events(buyer_id)" in sql
    assert "num_nonnulls(lead_id, agent_id, buyer_id) <= 1" in sql
    assert "DROP CONSTRAINT IF EXISTS events_polymorphic_owner_check" in sql


# ─────────────────────────────────────────────────────────────────────────────
# 3. EventService buyer flows
# ─────────────────────────────────────────────────────────────────────────────

def test_create_buyer_event_persists_buyer_id_and_returns_row():
    async def run():
        db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
        service = EventService(db)
        result = await service.create_event(
            CreateEventRequest(
                buyer_id="buyer-1",
                event_time="2026-12-21T10:00:00",
                notes="Callback about financing",
            ),
            operator_id="rep",
            organization_id="org-1",
        )
        assert result["buyer_id"] == "buyer-1"
        assert result["lead_id"] is None and result["agent_id"] is None
        assert result["notes"] == "Callback about financing"
        insert_query, insert_params = next(
            (q, p) for q, p in db.queries if "INSERT INTO events" in q
        )
        assert "buyer_id" in insert_query
        assert insert_params[2] is None and insert_params[3] == "buyer-1"

    asyncio.run(run())


def test_create_recurring_buyer_series_preserves_buyer_id():
    async def run():
        db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
        service = EventService(db)
        result = await service.create_event(
            CreateEventRequest(
                buyer_id="buyer-1",
                event_time="2026-12-21T09:00:00",
                notes="Monthly check-in",
                recurrence_weekdays=[1],
                recurrence_times={"1": "09:00"},
                recurrence_until="2026-12-31",
            ),
            operator_id="rep",
            organization_id="org-1",
        )
        assert result["event_count"] >= 2
        assert all(row["buyer_id"] == "buyer-1" for row in db.events.values())
        assert all(row["lead_id"] is None and row["agent_id"] is None for row in db.events.values())

    asyncio.run(run())


def test_expand_recurrences_carries_buyer_id_to_new_instances():
    async def run():
        db = FakeEventsDB(
            buyers={"buyer-1": dict(BUYER)},
            events=[{
                "id": "evt-old",
                "lead_id": None,
                "agent_id": None,
                "buyer_id": "buyer-1",
                "event_time": "2026-01-05T09:00:00",
                "outcome_notes": "Recurring buyer check-in",
                "notes": "Recurring buyer check-in",
                "status": "Pending",
                "operator_id": "rep",
                "organization_id": "org-1",
                "created_at": "2026-01-01T00:00:00+00:00",
                "updated_at": "2026-01-01T00:00:00+00:00",
                "recurrence_id": "rec-1",
                "recurrence_start": "2026-01-01",
                "recurrence_weekdays": "[1]",
                "recurrence_times": '{"1":"09:00"}',
                "recurrence_until": None,
                "recurrence_canceled_at": None,
                "recurrence_occurrence_date": "2026-01-05",
                "deleted_at": None,
            }],
        )
        service = EventService(db)
        groups = await db.fetch(
            "SELECT recurrence_id FROM events GROUP BY recurrence_id", "2099-01-01"
        )
        assert groups == []  # fake short-circuits grouping; exercise expansion directly
        # Drive expansion against a dedicated fake that reports the series.
        class ExpandingFake(FakeEventsDB):
            async def fetch(self, query, *params):
                q = _normalize(query)
                self.queries.append((query, params))
                if "GROUP BY recurrence_id" in q:
                    return [{
                        "recurrence_id": "rec-1",
                        "start_date": "2026-01-01",
                        "weekdays": "[1]",
                        "times": '{"1":"09:00"}',
                        "until_date": "2026-01-12",
                    }]
                return await super().fetch(query, *params)

        expanding = ExpandingFake(buyers={"buyer-1": dict(BUYER)}, events=list(db.events.values()))
        await EventService(expanding).expand_recurrences(organization_id="org-1")
        new_rows = [r for r in expanding.events.values() if r["id"] != "evt-old"]
        assert new_rows
        assert all(r["buyer_id"] == "buyer-1" for r in new_rows)
        assert all(r["lead_id"] is None and r["agent_id"] is None for r in new_rows)

    asyncio.run(run())


def test_create_event_rejects_soft_deleted_buyer():
    async def run():
        db = FakeEventsDB(buyers={"buyer-1": {"organization_id": "org-1", "deleted_at": "2026-12-01T00:00:00+00:00"}})
        service = EventService(db)
        with pytest.raises(EventOwnerUnavailableError):
            await service.create_event(
                CreateEventRequest(
                    buyer_id="buyer-1",
                    event_time="2026-12-21T10:00:00",
                    notes="n",
                ),
                organization_id="org-1",
            )

    asyncio.run(run())


def test_create_event_rejects_cross_org_buyer_but_allows_shared_pool():
    async def run():
        db = FakeEventsDB(buyers={
            "other-org": {"organization_id": "org-2", "deleted_at": None},
            "shared": {"organization_id": None, "deleted_at": None},
        })
        service = EventService(db)
        with pytest.raises(EventOwnerUnavailableError):
            await service.create_event(
                CreateEventRequest(
                    buyer_id="other-org",
                    event_time="2026-12-21T10:00:00",
                    notes="n",
                ),
                organization_id="org-1",
            )
        result = await service.create_event(
            CreateEventRequest(
                buyer_id="shared",
                event_time="2026-12-21T10:00:00",
                notes="n",
            ),
            organization_id="org-1",
        )
        assert result["buyer_id"] == "shared"

    asyncio.run(run())


def test_service_layer_rejects_invalid_owner_combination():
    async def run():
        db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
        service = EventService(db)
        malformed = CreateEventRequest.model_construct(
            lead_id="lead-1",
            agent_id=None,
            buyer_id="buyer-1",
            event_time="2026-12-21T10:00:00",
            notes="n",
            recurrence_weekdays=None,
            recurrence_times=None,
            recurrence_until=None,
        )
        with pytest.raises(EventValidationError):
            await service.create_event(malformed, organization_id="org-1")

    asyncio.run(run())


def test_get_events_buyer_filter_and_soft_deleted_hiding():
    async def run():
        buyer_event = {
            "id": "evt-buyer",
            "lead_id": None,
            "agent_id": None,
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T10:00:00",
            "outcome_notes": "Buyer callback",
            "notes": "Buyer callback",
            "status": "Pending",
            "created_at": "2026-12-20T00:00:00+00:00",
            "updated_at": "2026-12-20T00:00:00+00:00",
            "organization_id": "org-1",
            "deleted_at": None,
        }
        lead_event = dict(buyer_event, id="evt-lead", buyer_id=None, lead_id="lead-1")
        db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)}, events=[buyer_event, lead_event])
        service = EventService(db)

        buyer_only = await service.get_events(buyer_id="buyer-1", organization_id="org-1")
        assert [e["id"] for e in buyer_only] == ["evt-buyer"]

        # Non-prospect callers: buyer events are hidden from unfiltered reads.
        scoped = await service.get_events(
            organization_id="org-1", include_buyer_events=False
        )
        assert [e["id"] for e in scoped] == ["evt-lead"]

        # Soft-delete the buyer: buyer event hidden without touching the row.
        db.buyers["buyer-1"]["deleted_at"] = "2026-12-20T12:00:00+00:00"
        assert db.events["evt-buyer"]["deleted_at"] is None
        after_delete = await service.get_events(organization_id="org-1")
        assert [e["id"] for e in after_delete] == ["evt-lead"]

        # Restore the buyer: the existing event becomes visible again.
        db.buyers["buyer-1"]["deleted_at"] = None
        after_restore = await service.get_events(organization_id="org-1")
        assert {e["id"] for e in after_restore} == {"evt-buyer", "evt-lead"}

        # Org boundary: another org never sees org-1's buyer event.
        other_org = await service.get_events(
            buyer_id="buyer-1", organization_id="org-2"
        )
        assert other_org == []

    asyncio.run(run())


def test_followup_survives_buyer_list_change(monkeypatch):
    async def run():
        from buyers.service import BuyerService

        buyer_event = {
            "id": "evt-buyer",
            "lead_id": None,
            "agent_id": None,
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T10:00:00",
            "outcome_notes": "Callback",
            "notes": "Callback",
            "status": "Pending",
            "created_at": "2026-12-20T00:00:00+00:00",
            "updated_at": "2026-12-20T00:00:00+00:00",
            "organization_id": "org-1",
            "deleted_at": None,
        }
        db = FakeEventsDB(
            buyers={"buyer-1": dict(BUYER, list_id="buyer-active-deals-list")},
            events=[buyer_event],
        )

        async def fake_get_buyer_by_id(self, buyer_id, organization_id=None):
            return {"id": buyer_id, "list_id": "buyer-nurture-list"}

        monkeypatch.setattr(BuyerService, "get_buyer_by_id", fake_get_buyer_by_id)
        moved = await BuyerService(db).move_buyer(
            "buyer-1", "buyer-nurture-list", organization_id="org-1", notes="Dialer note"
        )
        assert moved["list_id"] == "buyer-nurture-list"
        # The event still resolves through buyer_id after the list move.
        events = await EventService(db).get_events(
            buyer_id="buyer-1", organization_id="org-1"
        )
        assert [e["id"] for e in events] == ["evt-buyer"]

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. Events router authorization + lifecycle
# ─────────────────────────────────────────────────────────────────────────────

def test_post_buyer_event_returns_201_with_buyer_id():
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
    client = make_client(db, PROSPECT_EMPLOYEE)

    res = client.post(
        "/api/events",
        json={
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T10:00:00",
            "notes": "Callback from dialer",
        },
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["buyer_id"] == "buyer-1"
    assert body["lead_id"] is None and body["agent_id"] is None
    assert body["notes"] == "Callback from dialer"


def test_post_buyer_event_mutant_is_rfc7807_422():
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
    client = make_client(db, PROSPECT_EMPLOYEE)

    res = client.post(
        "/api/events",
        json={
            "buyer_id": "buyer-1",
            "agent_id": "agent-1",
            "event_time": "2026-12-21T10:00:00",
            "notes": "Bad event",
        },
    )
    assert res.status_code == 422
    body = res.json()
    assert body["type"] == "https://dba-system.example.com/errors/validation"
    assert body["status"] == 422


def test_post_buyer_event_requires_buyer_scope():
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)})
    for denied_user in (AGENT_ONLY_EMPLOYEE, ACQUISITION_ONLY_EMPLOYEE):
        client = make_client(db, denied_user)
        res = client.post(
            "/api/events",
            json={
                "buyer_id": "buyer-1",
                "event_time": "2026-12-21T10:00:00",
                "notes": "Should be denied",
            },
        )
        assert res.status_code == 403
        body = res.json()["detail"]
        assert body["type"] == "https://dba-system.example.com/errors/forbidden"
    assert db.events == {}

    # A disposition-only (buyer-scoped, no prospect access) employee can
    # create buyer follow-ups.
    buyer_client = make_client(db, BUYER_EMPLOYEE)
    ok = buyer_client.post(
        "/api/events",
        json={
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T10:00:00",
            "notes": "Disposition callback",
        },
    )
    assert ok.status_code == 201, ok.text
    assert ok.json()["buyer_id"] == "buyer-1"


def test_post_buyer_event_soft_deleted_buyer_is_rfc7807_404():
    db = FakeEventsDB(buyers={"buyer-1": {"organization_id": "org-1", "deleted_at": "2026-12-01T00:00:00+00:00"}})
    client = make_client(db, PROSPECT_EMPLOYEE)

    res = client.post(
        "/api/events",
        json={
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T10:00:00",
            "notes": "n",
        },
    )
    assert res.status_code == 404
    body = res.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/not-found"
    assert body["status"] == 404


def test_get_buyer_events_scope_and_org_boundaries():
    buyer_event = {
        "id": "evt-buyer",
        "lead_id": None,
        "agent_id": None,
        "buyer_id": "buyer-1",
        "event_time": "2026-12-21T10:00:00",
        "outcome_notes": "Buyer callback",
        "notes": "Buyer callback",
        "status": "Pending",
        "created_at": "2026-12-20T00:00:00+00:00",
        "updated_at": "2026-12-20T00:00:00+00:00",
        "organization_id": "org-1",
        "deleted_at": None,
    }
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)}, events=[buyer_event])

    prospect_client = make_client(db, PROSPECT_EMPLOYEE)
    ok = prospect_client.get("/api/events?buyer_id=buyer-1")
    assert ok.status_code == 200
    assert [e["id"] for e in ok.json()["items"]] == ["evt-buyer"]

    # Disposition-only (buyer scoped) sees buyer events too.
    buyer_client = make_client(db, BUYER_EMPLOYEE)
    buyer_ok = buyer_client.get("/api/events?buyer_id=buyer-1")
    assert buyer_ok.status_code == 200
    assert [e["id"] for e in buyer_ok.json()["items"]] == ["evt-buyer"]

    agent_client = make_client(db, AGENT_ONLY_EMPLOYEE)
    denied = agent_client.get("/api/events?buyer_id=buyer-1")
    assert denied.status_code == 403
    assert denied.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"

    # Acquisition-only (prospect without buyer access) cannot read buyer events
    # and does not see agent-domain events either (agent scope is denied).
    acquisition_client = make_client(db, ACQUISITION_ONLY_EMPLOYEE)
    acq_denied = acquisition_client.get("/api/events?buyer_id=buyer-1")
    assert acq_denied.status_code == 403
    acq_denied_agent = acquisition_client.get("/api/events?agent_id=agent-1")
    assert acq_denied_agent.status_code == 403
    acq_hidden = acquisition_client.get("/api/events?date=2026-12-21")
    assert acq_hidden.status_code == 200
    assert acq_hidden.json()["items"] == []

    # Disposition-only (buyer without prospect/agent access) cannot see
    # lead-owned seller follow-ups in the agenda (Task 0.8 §5/§11).
    lead_event = {
        "id": "evt-lead", "lead_id": "lead-1", "agent_id": None, "buyer_id": None,
        "event_time": "2026-12-21T09:00:00", "outcome_notes": "Seller callback",
        "notes": "Seller callback", "status": "Pending", "organization_id": "org-1",
        "operator_id": "rep", "deleted_at": None, "created_at": "2026-12-20T00:00:00Z",
        "updated_at": "2026-12-20T00:00:00Z", "recurrence_id": None,
        "recurrence_start": None, "recurrence_weekdays": None,
        "recurrence_times": None, "recurrence_until": None,
        "recurrence_canceled_at": None, "recurrence_occurrence_date": None,
    }
    db.events["evt-lead"] = lead_event
    buyer_client2 = make_client(db, BUYER_EMPLOYEE)
    buyer_denied_lead = buyer_client2.get("/api/events?lead_id=lead-1")
    assert buyer_denied_lead.status_code == 403
    buyer_agenda = buyer_client2.get("/api/events?date=2026-12-21")
    assert buyer_agenda.status_code == 200
    assert [e["id"] for e in buyer_agenda.json()["items"]] == ["evt-buyer"]

    # Unfiltered agenda hides buyer events for non-buyer callers.
    hidden = agent_client.get("/api/events?date=2026-12-21")
    assert hidden.status_code == 200
    assert hidden.json()["items"] == []

    # Another org (even with prospect scope) cannot see org-1's buyer event.
    other_org_user = dict(PROSPECT_EMPLOYEE, organization_id="org-2", sub="rep2")
    other_client = make_client(db, other_org_user)
    other = other_client.get("/api/events?buyer_id=buyer-1")
    assert other.status_code == 200
    assert other.json()["items"] == []


def test_patch_buyer_event_lifecycle_and_scope():
    event = {
        "id": "evt-buyer",
        "lead_id": None,
        "agent_id": None,
        "buyer_id": "buyer-1",
        "event_time": "2026-12-21T10:00:00",
        "outcome_notes": "Buyer callback",
        "notes": "Buyer callback",
        "status": "Pending",
        "created_at": "2026-12-20T00:00:00+00:00",
        "updated_at": "2026-12-20T00:00:00+00:00",
        "recurrence_id": None,
        "recurrence_start": None,
        "recurrence_weekdays": None,
        "recurrence_times": None,
        "recurrence_until": None,
        "recurrence_canceled_at": None,
        "recurrence_occurrence_date": None,
        "organization_id": "org-1",
        "deleted_at": None,
    }
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)}, events=[event])

    prospect_client = make_client(db, PROSPECT_EMPLOYEE)
    completed = prospect_client.patch(
        "/api/events/evt-buyer", json={"status": "Completed"}
    )
    assert completed.status_code == 200, completed.text
    assert completed.json()["status"] == "Completed"

    canceled = prospect_client.patch(
        "/api/events/evt-buyer", json={"status": "Canceled"}
    )
    assert canceled.status_code == 200
    assert canceled.json()["status"] == "Canceled"

    rescheduled = prospect_client.patch(
        "/api/events/evt-buyer",
        json={"event_time": "2026-12-22T11:30:00", "notes": "Moved"},
    )
    assert rescheduled.status_code == 200
    assert rescheduled.json()["event_time"] == "2026-12-22T11:30:00"
    assert rescheduled.json()["notes"] == "Moved"
    assert rescheduled.json()["status"] == "Pending"  # Canceled -> Pending on reschedule

    # Non-prospect caller cannot mutate the buyer event (treated as not found).
    agent_client = make_client(db, AGENT_ONLY_EMPLOYEE)
    denied = agent_client.patch(
        "/api/events/evt-buyer", json={"status": "Completed"}
    )
    assert denied.status_code == 404
    assert denied.json()["detail"]["type"] == "https://dba-system.example.com/errors/not-found"

    # Cross-org caller cannot mutate either.
    other_org_user = dict(PROSPECT_EMPLOYEE, organization_id="org-2", sub="rep2")
    other_client = make_client(db, other_org_user)
    cross_org = other_client.patch(
        "/api/events/evt-buyer", json={"status": "Completed"}
    )
    assert cross_org.status_code == 404


def test_delete_buyer_event_scope():
    event = {
        "id": "evt-buyer",
        "lead_id": None,
        "agent_id": None,
        "buyer_id": "buyer-1",
        "event_time": "2026-12-21T10:00:00",
        "outcome_notes": "Buyer callback",
        "notes": "Buyer callback",
        "status": "Pending",
        "created_at": "2026-12-20T00:00:00+00:00",
        "updated_at": "2026-12-20T00:00:00+00:00",
        "organization_id": "org-1",
        "deleted_at": None,
    }
    db = FakeEventsDB(buyers={"buyer-1": dict(BUYER)}, events=[event])

    agent_client = make_client(db, AGENT_ONLY_EMPLOYEE)
    denied = agent_client.delete("/api/events/evt-buyer")
    assert denied.status_code == 404
    assert db.events["evt-buyer"]["deleted_at"] is None

    prospect_client = make_client(db, PROSPECT_EMPLOYEE)
    ok = prospect_client.delete("/api/events/evt-buyer")
    assert ok.status_code == 204
    assert db.events["evt-buyer"]["deleted_at"] is not None


# ─────────────────────────────────────────────────────────────────────────────
# 5. Calendar service buyer join + soft-delete + scope
# ─────────────────────────────────────────────────────────────────────────────

class FakeCalendarDB:
    def __init__(self, rows):
        self.rows = rows
        self.queries: list[tuple[str, tuple]] = []

    async def fetch(self, query, *params):
        self.queries.append((query, params))
        if "GROUP BY recurrence_id" in query:
            return []
        return self.rows

    async def fetchrow(self, query, *params):
        self.queries.append((query, params))
        return None

    async def execute(self, query, *params):
        self.queries.append((query, params))
        return "UPDATE 0"


def _calendar_buyer_row():
    return {
        "id": "evt-buyer",
        "event_time": "2026-12-21T10:00:00",
        "status": "Pending",
        "lead_id": None,
        "agent_id": None,
        "buyer_id": "buyer-1",
        "address": None,
        "kanban_stage": None,
        "owner_name": None,
        "owner_phone": None,
        "owner_email": None,
        "listed_price": None,
        "lead_source": None,
        "lead_notes": "Buyer callback",
        "agent_name": None,
        "agent_phone": None,
        "agent_email": None,
        "buyer_name": "Jane Buyer",
        "buyer_phone": "555-0100",
        "buyer_email": "jane@example.com",
        "recurrence_id": None,
        "recurrence_start": None,
        "recurrence_weekdays": None,
        "recurrence_times": None,
        "recurrence_until": None,
        "recurrence_canceled_at": None,
    }


def test_calendar_month_includes_buyer_fields_and_excludes_soft_deleted_buyers():
    async def run():
        db = FakeCalendarDB([_calendar_buyer_row()])
        result = await CalendarService(db).get_month(2026, 12, organization_id="org-1")

        query, _ = db.queries[1]
        assert "LEFT JOIN buyers b ON e.buyer_id = b.id" in query
        assert "e.buyer_id" in query
        assert "b.full_name AS buyer_name" in query
        assert "(e.buyer_id IS NULL OR b.deleted_at IS NULL)" in query

        item = result["days"]["2026-12-21"][0]
        assert item["buyer_id"] == "buyer-1"
        assert item["buyer_name"] == "Jane Buyer"
        assert item["buyer_phone"] == "555-0100"
        assert item["buyer_email"] == "jane@example.com"

    asyncio.run(run())


def test_calendar_month_hides_buyer_events_without_prospect_scope():
    async def run():
        db = FakeCalendarDB([])
        await CalendarService(db).get_month(
            2026, 12, organization_id="org-1", include_buyer_events=False
        )
        query, _ = db.queries[1]
        assert "e.buyer_id IS NULL" in query

    asyncio.run(run())


def test_daily_briefing_includes_buyer_followups(monkeypatch):
    from reports import tasks as report_tasks

    class BriefingFakeDB:
        async def fetchrow(self, query, *params):
            return None

        async def fetch(self, query, *params):
            assert "LEFT JOIN buyers b" in query
            assert "(e.buyer_id IS NULL OR (b.id IS NOT NULL AND b.deleted_at IS NULL))" in query
            assert "b.full_name AS buyer_name" in query
            return [{
                "id": "evt-buyer",
                "event_time": "2026-12-21T10:00:00",
                "notes": "Callback about timeline",
                "status": "Pending",
                "lead_id": None,
                "agent_id": None,
                "buyer_id": "buyer-1",
                "operator_id": "rep",
                "operator_pk": "op-rep",
                "lead_address": None,
                "lead_owner": None,
                "lead_phone": None,
                "agent_name": None,
                "agent_phone": None,
                "buyer_name": "Jane Buyer",
                "buyer_phone": "555-0100",
                "buyer_email": "jane@example.com",
            }]

    emitted = []

    class StubNotifier:
        def __init__(self, db):
            pass

        async def emit(self, **kwargs):
            emitted.append(kwargs)

    monkeypatch.setattr(report_tasks, "NotificationService", StubNotifier)
    _subject, html_body = asyncio.run(
        report_tasks._build_daily_briefing(BriefingFakeDB(), "org-1", "Org")
    )
    assert len(emitted) == 1
    assert emitted[0]["link"] == "/buyers?buyer=buyer-1"
    assert "Jane Buyer" in emitted[0]["body"]
    assert "Buyer Follow-up" in html_body
    assert "555-0100" in html_body


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
