"""
Regression tests for the lead `notes` write path (Phase A1).

Repairs a live silent-drop bug: the power dialer sent `{ notes }` through
apiUpdateLead, but LeadUpdateRequest had no `notes` field and the router
whitelist discarded unknown keys, so every prospect note typed in the dialer
was lost. These tests pin the end-to-end contract:

  1. PATCH /api/leads/{id} with {notes} persists and returns it in the body
  2. {notes: null} clears the column
  3. A >4000-char body is rejected with RFC 7807 422 (validation)

Run: pytest backend/test_lead_notes.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from core.deps import require_prospect_access
from leads.router import router as leads_router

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


class MockLeadsDB:
    """In-memory asyncpg stand-in covering the notes PATCH path."""

    def __init__(self, lead):
        self.leads = {lead["id"]: dict(lead)}

    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("SELECT * FROM leads WHERE id = $1"):
            row = self.leads.get(params[0])
            return dict(row) if row else None
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        if q.startswith("UPDATE leads SET"):
            set_part = q[len("UPDATE leads SET "):q.index(" WHERE ")]
            lead_id = params[-1]
            row = self.leads[lead_id]
            for clause in set_part.split(", "):
                column, placeholder = clause.split(" = $")
                row[column] = params[int(placeholder) - 1]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")


def make_lead(notes=None):
    return {
        "id": "lead-1",
        "address": "123 Main St",
        "kanban_stage": "Prospect",
        "notes": notes,
        "created_at": "2026-09-01T00:00:00+00:00",
        "updated_at": "2026-09-01T00:00:00+00:00",
    }


def make_client(db):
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

    app.include_router(leads_router)
    app.state.db = db
    app.dependency_overrides[require_prospect_access] = lambda: ADMIN
    return TestClient(app)


def test_patch_notes_persists_and_round_trips():
    db = MockLeadsDB(make_lead())
    client = make_client(db)

    res = client.patch("/api/leads/lead-1", json={"notes": "Seller motivated"})

    assert res.status_code == 200, res.text
    assert res.json()["notes"] == "Seller motivated"
    assert db.leads["lead-1"]["notes"] == "Seller motivated"


def test_patch_notes_null_clears_column():
    db = MockLeadsDB(make_lead(notes="old note"))
    client = make_client(db)

    res = client.patch("/api/leads/lead-1", json={"notes": None})

    assert res.status_code == 200, res.text
    assert res.json()["notes"] is None
    assert db.leads["lead-1"]["notes"] is None


def test_patch_notes_over_max_length_is_rfc7807_422():
    db = MockLeadsDB(make_lead())
    client = make_client(db)

    res = client.patch("/api/leads/lead-1", json={"notes": "x" * 4001})

    assert res.status_code == 422, res.text
    body = res.json()
    assert body["type"] == "https://dba-system.example.com/errors/validation"
    assert body["status"] == 422
    assert body["title"] and body["detail"]
    # The rejected write must not have touched the column.
    assert db.leads["lead-1"]["notes"] is None


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS: {t.__name__}")
    print("\nALL LEAD-NOTES SCENARIOS PASSED")
