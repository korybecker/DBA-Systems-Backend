"""
backend/test_event_assignees.py

Tests for appointment assignees (migration 086):

  - Migration schema: events.assigned_operator_id FK + indexes.
  - Event create defaults the assignee to the creating operator; explicit
    assignees (any active same-org operator, including by employees) persist;
    unknown/inactive/cross-org assignees are rejected with RFC 7807 404.
  - Recurring series materialize every instance with the assignee and lazy
    expansion copies it from the series template.
  - Calendar scoping: default = own appointments (assigned to me or created
    by me) plus legacy unassigned rows; admin scope=all sees the whole org;
    manager scope=all sees self + direct reports; individual member filter;
    invalid assignee 404; out-of-scope employee/manager filters 403.
  - Calendar response carries operator_id / assigned_operator_id /
    assigned_operator_name.
  - /api/auth/operators lists active same-org operators for the picker.
  - Analytics followups_scheduled attributes to the assignee (creator
    fallback) and followup.due notifications target the assignee.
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

from analytics.service import AnalyticsService
from app_calendar.router import router as calendar_router
from app_calendar.schemas import CalendarDayItem
from app_calendar.service import CalendarAssigneeUnavailableError, CalendarService
from auth.router import router as auth_router
from auth.schemas import OrgOperator
from auth.service import AuthService
from core.deps import get_current_user
from events.router import router as events_router
from events.schemas import CreateEventRequest, EventResponse
from events.service import (
    EventAssigneeUnavailableError,
    EventService,
)
from reports import tasks as report_tasks

ADMIN = {
    "authenticated": True, "sub": "admin", "username": "admin",
    "operator_id": "op-admin", "role": "admin", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

MANAGER = {
    "authenticated": True, "sub": "mgr", "username": "mgr",
    "operator_id": "op-mgr", "role": "manager", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

EMPLOYEE = {
    "authenticated": True, "sub": "rep", "username": "rep",
    "operator_id": "op-rep", "role": "employee", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

OPERATORS = {
    "op-admin": {
        "id": "op-admin", "username": "admin", "first_name": "Ada",
        "last_name": "Admin", "role": "admin", "manager_id": None,
        "organization_id": "org-1", "deleted_at": None, "is_active": 1,
    },
    "op-mgr": {
        "id": "op-mgr", "username": "mgr", "first_name": "Mona",
        "last_name": "Manager", "role": "manager", "manager_id": None,
        "organization_id": "org-1", "deleted_at": None, "is_active": 1,
    },
    "op-rep": {
        "id": "op-rep", "username": "rep", "first_name": "Rita",
        "last_name": "Rep", "role": "employee", "manager_id": "op-mgr",
        "organization_id": "org-1", "deleted_at": None, "is_active": 1,
    },
    "op-inactive": {
        "id": "op-inactive", "username": "gone", "first_name": "Gone",
        "last_name": "User", "role": "employee", "manager_id": None,
        "organization_id": "org-1", "deleted_at": None, "is_active": 0,
    },
    "op-other": {
        "id": "op-other", "username": "other", "first_name": "Other",
        "last_name": "Org", "role": "employee", "manager_id": None,
        "organization_id": "org-2", "deleted_at": None, "is_active": 1,
    },
}


def _norm(query: str) -> str:
    return " ".join(query.split())


def _validate_operator(operators: dict, operator_id, org_filter=None):
    op = operators.get(operator_id)
    if not op or op.get("deleted_at") is not None or op.get("is_active", 1) != 1:
        return None
    if org_filter is not None and op.get("organization_id") != org_filter:
        return None
    return op


# ─────────────────────────────────────────────────────────────────────────────
# 1. Migration + schema
# ─────────────────────────────────────────────────────────────────────────────

def test_migration_086_adds_assigned_operator_schema():
    path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "db", "migrations", "086_event_assignee.py",
    )
    spec = _ilu.spec_from_file_location("migration_086", path)
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.MIGRATION_VERSION == 86
    sql = " ".join(" ".join(s.split()) for s in module.get_migration_sql())
    assert "ALTER TABLE events ADD COLUMN IF NOT EXISTS assigned_operator_id TEXT REFERENCES operators(id)" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_events_assigned_operator_id ON events (assigned_operator_id)" in sql
    assert "idx_events_assigned_operator_event_time" in sql
    # Existing appointments stay visible to everyone (no backfill).
    assert "UPDATE events" not in sql


def test_event_schemas_carry_assignee_fields():
    req = CreateEventRequest(
        buyer_id="buyer-1",
        event_time="2026-12-21T10:00:00",
        notes="n",
        assigned_operator_id="op-rep",
    )
    assert req.assigned_operator_id == "op-rep"

    resp = EventResponse(
        id="evt-1",
        buyer_id="buyer-1",
        event_time="2026-12-21T10:00:00",
        notes="n",
        status="Pending",
        created_at="2026-12-20T00:00:00+00:00",
        operator_id="rep",
        assigned_operator_id="op-admin",
        assigned_operator_name="Ada Admin",
    )
    dumped = resp.model_dump()
    assert dumped["operator_id"] == "rep"
    assert dumped["assigned_operator_id"] == "op-admin"
    assert dumped["assigned_operator_name"] == "Ada Admin"

    item = CalendarDayItem(
        id="evt-1", event_time="2026-12-21T10:00:00", status="Pending",
        lead_id=None, agent_id=None, buyer_id="buyer-1",
        operator_id="rep", assigned_operator_id="op-admin",
        assigned_operator_name="Ada Admin",
        address=None, kanban_stage=None, owner_name=None, owner_phone=None,
        owner_email=None, listed_price=None, lead_source=None, lead_notes="n",
        agent_name=None, agent_phone=None, agent_email=None,
        buyer_name=None, buyer_phone=None, buyer_email=None,
    )
    assert item.assigned_operator_id == "op-admin"


# ─────────────────────────────────────────────────────────────────────────────
# 2. Event service: create/validate/expand assignee
# ─────────────────────────────────────────────────────────────────────────────

class ServiceFakeDB:
    """Supports event insert + fetch, buyer/operator validation, names."""

    def __init__(self, operators=None, buyers=None):
        self.operators = operators if operators is not None else dict(OPERATORS)
        self.buyers = buyers or {"buyer-1": {"organization_id": "org-1", "deleted_at": None}}
        self.events: dict[str, dict] = {}
        self.queries: list[tuple[str, tuple]] = []

    async def execute(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if q.startswith("INSERT INTO relationship_ownership_history"):
            self.ownership_history = getattr(self, "ownership_history", [])
            self.ownership_history.append(params)
            return "INSERT 0 1"
        if q.startswith("UPDATE buyers SET assigned_representative_id = $1, updated_at = $2"):
            buyer = self.buyers.get(str(params[2]))
            if buyer and buyer.get("assigned_representative_id") is None:
                buyer["assigned_representative_id"] = params[0]
                return "UPDATE 1"
            return "UPDATE 0"
        if q.startswith("INSERT INTO events"):
            if len(params) >= 19:
                row = {
                    "id": params[0], "lead_id": params[1], "agent_id": params[2],
                    "buyer_id": params[3], "event_time": params[4],
                    "outcome_notes": params[5], "notes": params[5],
                    "status": params[6], "operator_id": params[7],
                    "created_at": params[8], "updated_at": params[9],
                    "organization_id": params[10], "recurrence_id": params[11],
                    "recurrence_start": params[12],
                    "recurrence_weekdays": params[13],
                    "recurrence_times": params[14],
                    "recurrence_until": params[15],
                    "recurrence_canceled_at": params[16],
                    "recurrence_occurrence_date": params[17],
                    "assigned_operator_id": params[18],
                    "assigned_by_operator_id": params[19] if len(params) > 19 else None,
                    "assigned_at": params[20] if len(params) > 20 else None,
                    "deleted_at": None,
                }
            else:
                row = {
                    "id": params[0], "lead_id": params[1], "agent_id": params[2],
                    "buyer_id": params[3], "event_time": params[4],
                    "outcome_notes": params[5], "notes": params[5],
                    "status": params[6], "operator_id": params[7],
                    "created_at": params[8], "updated_at": params[9],
                    "organization_id": params[10],
                    "assigned_operator_id": params[11] if len(params) > 11 else None,
                    "assigned_by_operator_id": params[12] if len(params) > 12 else None,
                    "assigned_at": params[13] if len(params) > 13 else None,
                    "recurrence_id": None, "recurrence_start": None,
                    "recurrence_weekdays": None, "recurrence_times": None,
                    "recurrence_until": None, "recurrence_canceled_at": None,
                    "recurrence_occurrence_date": None, "deleted_at": None,
                }
            self.events[row["id"]] = row
            return "INSERT 0 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def executemany(self, query, args_list):
        for args in args_list:
            await self.execute(query, *args)

    async def fetchrow(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if "FROM operators WHERE id = $1" in q:
            return _validate_operator(self.operators, params[0], params[1] if len(params) > 1 else None)
        if "FROM buyers" in q:
            buyer = self.buyers.get(params[0])
            if not buyer or buyer.get("deleted_at") is not None:
                return None
            return {"id": params[0]}
        if "FROM events WHERE id = $1" in q:
            row = self.events.get(params[0])
            return dict(row) if row else None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if "FROM operators" in q and "ANY($1::TEXT[])" in q:
            ids = set(params[0] or [])
            usernames = set(params[1] or []) if len(params) > 1 else set()
            return [
                op for oid, op in self.operators.items()
                if oid in ids or op.get("username") in usernames
            ]
        raise AssertionError(f"Unexpected fetch: {q}")


def test_create_event_assignee_persists_and_resolves_display_name():
    async def run():
        db = ServiceFakeDB()
        service = EventService(db)
        created = await service.create_event(
            CreateEventRequest(
                buyer_id="buyer-1", event_time="2026-12-21T10:00:00", notes="Callback"
            ),
            operator_id="rep",
            organization_id="org-1",
            assigned_operator_id="op-admin",
        )
        assert created["operator_id"] == "rep"
        assert created["assigned_operator_id"] == "op-admin"
        assert created["assigned_operator_name"] == "Ada Admin"

        insert_q, insert_params = next(
            (q, p) for q, p in db.queries if "INSERT INTO events" in _norm(q)
        )
        assert "assigned_operator_id" in insert_q
        assert insert_params[11] == "op-admin"

        # No explicit assignee -> NULL stays NULL (service-level legacy path).
        defaulted = await service.create_event(
            CreateEventRequest(
                buyer_id="buyer-1", event_time="2026-12-21T11:00:00", notes="No assignee"
            ),
            operator_id="rep",
            organization_id="org-1",
        )
        assert defaulted["assigned_operator_id"] is None
        assert defaulted["assigned_operator_name"] is None

    asyncio.run(run())


def test_create_event_rejects_unavailable_assignees():
    async def run():
        db = ServiceFakeDB()
        service = EventService(db)
        for bad in ("op-other", "op-inactive", "op-missing"):
            with pytest.raises(EventAssigneeUnavailableError):
                await service.create_event(
                    CreateEventRequest(
                        buyer_id="buyer-1",
                        event_time="2026-12-21T10:00:00",
                        notes="n",
                    ),
                    operator_id="rep",
                    organization_id="org-1",
                    assigned_operator_id=bad,
                )
        assert db.events == {}

    asyncio.run(run())


class RecurringAssigneeFakeDB(ServiceFakeDB):
    async def fetch(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if "GROUP BY recurrence_id" in q:
            cutoff = params[0]
            groups: dict[str, dict] = {}
            for r in self.events.values():
                if not r.get("recurrence_id") or r.get("recurrence_canceled_at") or r.get("deleted_at"):
                    continue
                g = groups.setdefault(r["recurrence_id"], {
                    "recurrence_id": r["recurrence_id"],
                    "start_date": r["recurrence_start"],
                    "weekdays": r["recurrence_weekdays"],
                    "times": r["recurrence_times"],
                    "until_date": r["recurrence_until"],
                    "max_event_time": r["event_time"],
                })
                g["max_event_time"] = max(g["max_event_time"], r["event_time"])
            return [g for g in groups.values() if g["max_event_time"] < cutoff]
        if "SELECT event_time, recurrence_occurrence_date FROM events WHERE recurrence_id" in q:
            return [
                {"event_time": r["event_time"],
                 "recurrence_occurrence_date": r.get("recurrence_occurrence_date")}
                for r in self.events.values() if r.get("recurrence_id") == params[0]
            ]
        return await super().fetch(query, *params)

    async def fetchrow(self, query, *params):
        q = _norm(query)
        if "ORDER BY event_time ASC LIMIT 1" in q:
            self.queries.append((query, params))
            cands = [
                r for r in self.events.values()
                if r.get("recurrence_id") == params[0] and r.get("deleted_at") is None
            ]
            if not cands:
                return None
            t = min(cands, key=lambda r: r["event_time"])
            return {
                "lead_id": t["lead_id"], "agent_id": t["agent_id"],
                "buyer_id": t.get("buyer_id"), "notes": t["outcome_notes"],
                "operator_id": t["operator_id"],
                "organization_id": t["organization_id"],
                "assigned_operator_id": t.get("assigned_operator_id"),
            }
        return await super().fetchrow(query, *params)


def test_recurring_series_and_expansion_copy_assignee():
    async def run():
        db = RecurringAssigneeFakeDB()
        service = EventService(db)
        result = await service.create_event(
            CreateEventRequest(
                buyer_id="buyer-1",
                event_time="2026-01-05T09:00:00",
                notes="Monthly check-in",
                recurrence_weekdays=[1],
                recurrence_times={"1": "09:00"},
                recurrence_until="2026-01-19",
            ),
            operator_id="rep",
            organization_id="org-1",
            assigned_operator_id="op-admin",
        )
        assert result["event_count"] == 3
        assert all(
            row["assigned_operator_id"] == "op-admin" for row in db.events.values()
        )

        # Simulate the series rolling forward past its initial horizon: clear
        # its end date and run lazy expansion (all rows behind the cutoff).
        for row in db.events.values():
            row["recurrence_until"] = None
        added = await service.expand_recurrences(organization_id="org-1")
        assert added > 0
        new_rows = [r for r in db.events.values() if r.get("assigned_operator_id") == "op-admin"]
        assert len(new_rows) == len(db.events) == 3 + added
        assert any(
            "assigned_operator_id" in _norm(q) and "LIMIT 1" in _norm(q)
            for q, _ in db.queries
        )

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. Events router: default self, explicit assignee, invalid 404
# ─────────────────────────────────────────────────────────────────────────────

class EventRouterFakeDB(ServiceFakeDB):
    pass


def make_events_client(db, user):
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


def test_post_event_defaults_assignee_to_caller_and_accepts_org_member():
    db = EventRouterFakeDB()
    client = make_events_client(db, EMPLOYEE)

    defaulted = client.post(
        "/api/events",
        json={"buyer_id": "buyer-1", "event_time": "2026-12-21T10:00:00", "notes": "Mine"},
    )
    assert defaulted.status_code == 201, defaulted.text
    assert defaulted.json()["assigned_operator_id"] == "op-rep"
    assert defaulted.json()["assigned_operator_name"] == "Rita Rep"
    assert defaulted.json()["operator_id"] == "rep"

    # Employees may assign to anyone in the organization (e.g. an admin).
    explicit = client.post(
        "/api/events",
        json={
            "buyer_id": "buyer-1",
            "event_time": "2026-12-21T11:00:00",
            "notes": "For admin",
            "assigned_operator_id": "op-admin",
        },
    )
    assert explicit.status_code == 201, explicit.text
    assert explicit.json()["assigned_operator_id"] == "op-admin"
    assert explicit.json()["assigned_operator_name"] == "Ada Admin"


def test_post_event_invalid_assignee_is_rfc7807_404():
    db = EventRouterFakeDB()
    client = make_events_client(db, EMPLOYEE)
    for bad in ("op-other", "op-inactive", "op-nope"):
        res = client.post(
            "/api/events",
            json={
                "buyer_id": "buyer-1",
                "event_time": "2026-12-21T10:00:00",
                "notes": "n",
                "assigned_operator_id": bad,
            },
        )
        assert res.status_code == 404, res.text
        detail = res.json()["detail"]
        assert detail["type"] == "https://dba-system.example.com/errors/not-found"
        assert detail["status"] == 404
    assert db.events == {}


# ─────────────────────────────────────────────────────────────────────────────
# 4. Calendar service scoping
# ─────────────────────────────────────────────────────────────────────────────

def _calendar_row(**overrides):
    row = {
        "id": "evt-1",
        "event_time": "2026-12-21T10:00:00",
        "status": "Pending",
        "lead_id": "lead-1",
        "agent_id": None,
        "buyer_id": None,
        "operator_id": "rep",
        "assigned_operator_id": "op-rep",
        "assigned_operator_name": "Rita Rep",
        "address": "123 Main St",
        "kanban_stage": "Negotiation",
        "owner_name": "Jane Seller",
        "owner_phone": "555-0100",
        "owner_email": "jane@example.com",
        "listed_price": 10000000,
        "lead_source": "Direct",
        "lead_notes": "Call back",
        "agent_name": None,
        "agent_phone": None,
        "agent_email": None,
        "buyer_name": None,
        "buyer_phone": None,
        "buyer_email": None,
        "recurrence_id": None,
        "recurrence_start": None,
        "recurrence_weekdays": None,
        "recurrence_times": None,
        "recurrence_until": None,
        "recurrence_canceled_at": None,
    }
    row.update(overrides)
    return row


class CalendarFakeDB:
    def __init__(self, rows=None, operators=None):
        self.rows = rows if rows is not None else [_calendar_row()]
        self.operators = operators if operators is not None else dict(OPERATORS)
        self.queries: list[tuple[str, tuple]] = []

    async def fetch(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if "GROUP BY recurrence_id" in q:
            return []
        if "manager_id = $1" in q:
            return [
                {"id": oid}
                for oid, op in self.operators.items()
                if op.get("manager_id") == params[0]
                and op.get("deleted_at") is None and op.get("is_active", 1) == 1
                and (params[1] is None or op.get("organization_id") == params[1])
            ]
        if "FROM events e" in q:
            return self.rows
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchrow(self, query, *params):
        q = _norm(query)
        self.queries.append((query, params))
        if "FROM operators WHERE id = $1" in q:
            return _validate_operator(self.operators, params[0], params[1] if len(params) > 1 else None)
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        self.queries.append((query, params))
        return 0

    async def execute(self, query, *params):
        self.queries.append((query, params))
        return "UPDATE 0"


def _calendar_query(db) -> tuple[str, tuple]:
    return next(
        (q, p) for q, p in reversed(db.queries) if "FROM events e" in _norm(q)
    )


def test_calendar_default_view_is_own_plus_created_plus_legacy():
    async def run():
        db = CalendarFakeDB()
        result = await CalendarService(db).get_month(
            2026, 12, organization_id="org-1",
            viewer_operator_id="op-rep", viewer_username="rep",
        )
        query, params = _calendar_query(db)
        assert "e.assigned_operator_id IS NULL OR e.assigned_operator_id = $" in query
        assert "OR e.operator_id = $" in query
        assert "op-rep" in params and "rep" in params
        item = result["days"]["2026-12-21"][0]
        assert item["operator_id"] == "rep"
        assert item["assigned_operator_id"] == "op-rep"
        assert item["assigned_operator_name"] == "Rita Rep"

    asyncio.run(run())


def test_calendar_individual_assignee_filter_keeps_legacy_visible():
    async def run():
        db = CalendarFakeDB(rows=[_calendar_row(assigned_operator_id="op-admin", assigned_operator_name="Ada Admin")])
        await CalendarService(db).get_month(
            2026, 12, organization_id="org-1",
            assignee_id="op-admin", viewer_operator_id="op-admin",
            viewer_username="admin",
        )
        query, params = _calendar_query(db)
        assert "OR e.assigned_operator_id = $" in query
        assert "op-admin" in params
        # Assignee existence/active/org validated before the month query.
        assert any("FROM operators WHERE id = $1" in _norm(q) for q, _ in db.queries)

    asyncio.run(run())


def test_calendar_admin_all_has_no_assignee_restriction():
    async def run():
        db = CalendarFakeDB()
        await CalendarService(db).get_month(
            2026, 12, organization_id="org-1",
            scope="all", viewer_operator_id="op-admin",
            viewer_username="admin", scoped_operator_ids=None,
        )
        query, _ = _calendar_query(db)
        assert "AND (e.assigned_operator_id IS NULL" not in query
        assert "ANY(" not in query

    asyncio.run(run())


def test_calendar_manager_all_scopes_to_team_including_legacy():
    async def run():
        db = CalendarFakeDB()
        await CalendarService(db).get_month(
            2026, 12, organization_id="org-1",
            scope="all", viewer_operator_id="op-mgr",
            viewer_username="mgr", scoped_operator_ids=["op-mgr", "op-rep"],
        )
        query, params = _calendar_query(db)
        assert "(e.assigned_operator_id IS NULL OR e.assigned_operator_id = ANY($" in query
        assert ["op-mgr", "op-rep"] in params

    asyncio.run(run())


def test_calendar_rejects_unknown_assignee():
    async def run():
        db = CalendarFakeDB()
        with pytest.raises(CalendarAssigneeUnavailableError):
            await CalendarService(db).get_month(
                2026, 12, organization_id="org-1", assignee_id="op-other"
            )
        with pytest.raises(CalendarAssigneeUnavailableError):
            await CalendarService(db).get_month(
                2026, 12, organization_id="org-1", assignee_id="op-inactive"
            )

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 5. Calendar router authorization
# ─────────────────────────────────────────────────────────────────────────────

def make_calendar_client(db, user):
    app = FastAPI()
    app.include_router(calendar_router)
    app.state.db = db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def test_calendar_router_employee_cannot_select_others_or_all():
    db = CalendarFakeDB()
    client = make_calendar_client(db, EMPLOYEE)

    ok = client.get("/api/calendar?year=2026&month=12")
    assert ok.status_code == 200, ok.text

    other = client.get("/api/calendar?year=2026&month=12&assignee_id=op-admin")
    assert other.status_code == 403
    assert other.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"

    all_view = client.get("/api/calendar?year=2026&month=12&scope=all")
    assert all_view.status_code == 403
    assert all_view.json()["detail"]["type"] == "https://dba-system.example.com/errors/forbidden"


def test_calendar_router_manager_scope_individual_and_all():
    db = CalendarFakeDB()
    client = make_calendar_client(db, MANAGER)

    # Direct report allowed.
    allowed = client.get("/api/calendar?year=2026&month=12&assignee_id=op-rep")
    assert allowed.status_code == 200, allowed.text
    # Non-team member denied.
    denied = client.get("/api/calendar?year=2026&month=12&assignee_id=op-admin")
    assert denied.status_code == 403
    # Team-wide toggle.
    team = client.get("/api/calendar?year=2026&month=12&scope=all")
    assert team.status_code == 200, team.text
    _, params = _calendar_query(db)
    assert ["op-mgr", "op-rep"] in params


def test_calendar_router_admin_scope_all_and_individual():
    db = CalendarFakeDB()
    client = make_calendar_client(db, ADMIN)

    all_view = client.get("/api/calendar?year=2026&month=12&scope=all")
    assert all_view.status_code == 200, all_view.text
    query, _ = _calendar_query(db)
    assert "AND (e.assigned_operator_id IS NULL" not in query

    member = client.get("/api/calendar?year=2026&month=12&assignee_id=op-rep")
    assert member.status_code == 200, member.text
    body = member.json()
    assert body["days"]["2026-12-21"][0]["assigned_operator_name"] == "Rita Rep"

    invalid = client.get("/api/calendar?year=2026&month=12&assignee_id=op-nope")
    assert invalid.status_code == 404
    assert invalid.json()["detail"]["type"] == "https://dba-system.example.com/errors/not-found"


# ─────────────────────────────────────────────────────────────────────────────
# 6. Organization operators directory endpoint
# ─────────────────────────────────────────────────────────────────────────────

class AuthOperatorsFakeDB:
    def __init__(self):
        self.queries: list[tuple[str, tuple]] = []

    async def fetch(self, query, *params):
        self.queries.append((query, params))
        return [
            {
                "id": "op-admin", "username": "admin", "first_name": "Ada",
                "last_name": "Admin", "role": "admin", "manager_id": None,
                "organization_id": "org-1",
            },
            {
                "id": "op-rep", "username": "jdoe", "first_name": None,
                "last_name": None, "role": "employee", "manager_id": "op-mgr",
                "organization_id": "org-1",
            },
        ]


def test_list_org_operators_formats_names_and_scopes_org():
    async def run():
        db = AuthOperatorsFakeDB()
        rows = await AuthService(db).list_org_operators("org-1")
        assert rows == [
            {"id": "op-admin", "username": "admin", "display_name": "Ada Admin", "role": "admin", "manager_id": None},
            {"id": "op-rep", "username": "jdoe", "display_name": "jdoe", "role": "employee", "manager_id": "op-mgr"},
        ]
        query, params = db.queries[0]
        assert "organization_id = $1" in query
        assert params == ("org-1",)

    asyncio.run(run())


def test_list_org_operators_rejects_unauthenticated():
    app = FastAPI()
    app.include_router(auth_router)
    app.state.db = AuthOperatorsFakeDB()
    client = TestClient(app)
    assert client.get("/api/auth/operators").status_code in (401, 403)


# ─────────────────────────────────────────────────────────────────────────────
# 7. Analytics attribution + followup.due recipient
# ─────────────────────────────────────────────────────────────────────────────

def test_analytics_followup_stats_attribute_to_assignee_with_creator_fallback():
    async def run():
        class AnalyticsFakeDB:
            def __init__(self):
                self.queries = []

            async def fetch(self, query, *params):
                self.queries.append((query, params))
                return []

        db = AnalyticsFakeDB()
        rows = await AnalyticsService(db).get_operators("2026-12-01", "2027-01-01", organization_id="org-1")
        assert rows == []
        query, params = db.queries[0]
        assert "LEFT JOIN operators ao ON ao.id = e.assigned_operator_id" in query
        assert "COALESCE(ao.username, e.operator_id) AS operator_id" in query
        assert "COALESCE(ao.username, e.operator_id) IS NOT NULL" in query
        assert "COALESCE(ao.username, e.operator_id) IN (SELECT username FROM operators WHERE organization_id = $3)" in query
        assert params == ("2026-12-01", "2027-01-01", "org-1")

    asyncio.run(run())


def test_daily_briefing_notifies_assignee_with_creator_fallback(monkeypatch):
    emitted = []

    class StubNotifier:
        def __init__(self, db):
            pass

        async def emit(self, **kwargs):
            emitted.append(kwargs)

    class BriefingDB:
        async def fetchrow(self, query, *params):
            return None

        async def fetch(self, query, *params):
            assert "e.assigned_operator_id" in query
            assert "ao.id AS assignee_pk" in query
            base = {
                "event_time": "2026-12-21T09:30:00Z",
                "notes": "Call back",
                "status": "Pending",
                "lead_id": "lead-1",
                "agent_id": None,
                "buyer_id": None,
                "operator_id": "rep",
                "operator_pk": "op-rep",
                "lead_address": "123 Main St",
                "lead_owner": "Jane Doe",
                "lead_phone": "555-0100",
                "agent_name": None,
                "agent_phone": None,
                "buyer_name": None,
                "buyer_phone": None,
                "buyer_email": None,
            }
            return [
                # Assigned to admin, created by rep -> notify admin.
                dict(base, id="evt-assigned", assigned_operator_id="op-admin", assignee_pk="op-admin"),
                # Legacy row without assignee -> notify creator fallback.
                dict(base, id="evt-legacy", assigned_operator_id=None, assignee_pk=None),
                # Assignee was deleted (join returns NULL) -> fallback to creator.
                dict(base, id="evt-deleted-assignee", assigned_operator_id="op-gone", assignee_pk=None),
            ]

    monkeypatch.setattr(report_tasks, "NotificationService", StubNotifier)
    asyncio.run(report_tasks._build_daily_briefing(BriefingDB(), "org-1", "Org"))

    recipients = {e["entity_id"]: e["recipient_operator_ids"] for e in emitted}
    assert recipients["evt-assigned"] == ["op-admin"]
    assert recipients["evt-legacy"] == ["op-rep"]
    assert recipients["evt-deleted-assignee"] == ["op-rep"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
