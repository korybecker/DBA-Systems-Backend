"""
backend/test_verbal_offers.py

End-to-end tests for the verbal-offer tracking feature:

  1. POST /api/leads/{id}/verbal-offer records the first verbal offer (200).
     A verbal offer is a marker, not pipeline progress: it stamps the
     timestamp (rendered as a card badge) and NEVER moves the lead's kanban
     stage (migration 054 retired the 'Verbal Offer Submitted' stage), whatever
     stage the lead is in.
  2. A second POST on the same lead (the lead-details button AND the power
     dialer button both firing) is idempotent: 200 with the ORIGINAL
     timestamp, never a second record.
  3. Missing leads and cross-org leads both return the identical RFC 7807
     404 (no org-probing information leak).
  4. Unauthenticated -> 401; operators without prospect scope -> 403.
  5. GET /api/analytics/activity counts verbal offers given in the window
     (and the count survives the ActivityResponse schema contract).

Mounts the real routers on a minimal FastAPI app backed by an in-memory
asyncpg stand-in, per the backend test convention (test_team_scoping.py).

Run: pytest backend/test_verbal_offers.py
"""
import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from dotenv import load_dotenv
load_dotenv()

import bcrypt
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from leads.router import router as leads_router
from analytics.router import router as analytics_router
from core.ratelimit import reset_rate_limits


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class MockDB:
    """In-memory asyncpg stand-in for the verbal-offer surface."""

    def __init__(self):
        self.organizations = {}   # id -> row
        self.operators = {}       # id -> row
        self.leads = {}           # id -> row

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": _now(),
        }

    def add_operator(self, op_id, username, role="admin", org_id="org-1",
                     active=1, prospect=1):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash("Password123!"),
            "created_at": _now(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": "Test",
            "last_name": "User", "role": role, "organization_id": org_id,
            "is_active": active, "prospect_dialer_access": prospect,
            "agent_dialer_access": 1, "manager_id": None,
        }

    def add_lead(self, lead_id, org_id="org-1", kanban_stage="Prospect",
                 verbal_offer_given_at=None, deleted_at=None):
        now = _now()
        self.leads[lead_id] = {
            "id": lead_id, "address": f"{lead_id} Main St",
            "organization_id": org_id, "kanban_stage": kanban_stage,
            "verbal_offer_given_at": verbal_offer_given_at,
            "verbal_offer_given_by": None,
            "offer_submitted_at": None, "contract_signed_at": None,
            "offer_type": None, "loi_pdf_path": None,
            "created_at": now, "updated_at": now, "deleted_at": deleted_at,
        }

    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    # ── query emulation ─────────────────────────────────────────────────────
    async def fetchrow(self, query, *params):
        q = " ".join(query.split())
        # auth login: operator + organization join
        if "FROM operators o LEFT JOIN organizations org" in q:
            for op in self.operators.values():
                if op["deleted_at"] is not None:
                    continue
                ident = (params[0] or "").lower()
                if op["username"].lower() == ident or (op.get("email") or "").lower() == ident:
                    return self._op_with_org(op)
            return None
        # core.deps.get_current_user live operator load
        # Phase 5F.1A: live organization eligibility lookup
        if "COALESCE(is_demo, 0) AS is_demo FROM organizations WHERE id = $1" in q:
            org = getattr(self, "organizations", {}).get(params[0]) if params else None
            if org is not None:
                return {
                    "id": org.get("id", params[0]),
                    "name": org.get("name", "Organization"),
                    "is_approved": org.get("is_approved", 1),
                    "is_demo": org.get("is_demo", 0),
                }
            return {"id": params[0], "name": "Organization", "is_approved": 1, "is_demo": 0}
        if "FROM operators WHERE LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        # leads.get_lead_by_id (org-scoped when $2 is bound)
        if "FROM leads WHERE id = $1" in q:
            lead = self.leads.get(params[0])
            if not lead or lead.get("deleted_at") is not None:
                return None
            if "AND organization_id" in q and lead.get("organization_id") != params[1]:
                return None
            return dict(lead)
        # analytics: call activity aggregate (canned zeros)
        if "FROM call_logs" in q and "AS prospect_dials" in q:
            return {
                "prospect_dials": 0, "agent_dials": 0, "buyer_dials": 0,
                "total_dials": 0, "outbound_conversations": 0,
                "inbound_conversations": 0, "conversations": 0,
                "inbound_answered": 0, "avg_conversation_seconds": None,
                "inbound_calls": 0, "missed_inbound": 0, "vm_drops": 0,
            }
        # analytics: sms aggregate (canned zeros) — checked BEFORE the leads
        # branch: the org-scoped variant embeds "FROM leads" inside its
        # lead_id IN (SELECT ...) subquery.
        if q.startswith("SELECT COUNT(*) FILTER") and ("FROM message_logs" in q or "FROM sms_messages m" in q):
            return {"sms_sent": 0, "sms_failed": 0}
        # analytics: offer activity aggregate — real count from in-memory rows
        if q.startswith("SELECT COUNT(*) FILTER") and "verbal_offer_given_at" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            verbal = sum(
                1 for lead in self.leads.values()
                if lead.get("deleted_at") is None
                and lead.get("verbal_offer_given_at") is not None
                and start <= lead["verbal_offer_given_at"] < end
                and (org is None or lead.get("organization_id") == org)
            )
            return {
                "drafts_sent": 0, "offers_sent": 0, "offers_submitted": 0,
                "contracts_signed": 0, "verbal_offers_given": verbal,
            }
        # analytics: scheduling aggregate (canned zeros)
        if q.startswith("SELECT COUNT(*) FILTER") and "FROM events" in q:
            return {
                "followups_scheduled": 0, "followups_completed": 0,
                "followups_canceled": 0, "followups_overdue": 0,
            }
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        # analytics: agents scraped
        if "FROM agents WHERE created_at" in q:
            return 0
        # analytics: prospects imported
        if "FROM leads" in q and "kanban_stage = 'Prospect'" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            return sum(
                1 for lead in self.leads.values()
                if lead.get("deleted_at") is None
                and lead.get("kanban_stage") == "Prospect"
                and start <= lead["created_at"] < end
                and (org is None or lead.get("organization_id") == org)
            )
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        raise AssertionError(f"Unexpected fetch: {' '.join(query.split())}")

    async def execute(self, query, *params):
        q = " ".join(query.split())
        # leads.record_verbal_offer atomic conditional UPDATE (pipeline-neutral):
        # params = (given_at, given_by, lead_id[, organization_id])
        if q.startswith("UPDATE leads SET verbal_offer_given_at"):
            lead = self.leads.get(params[2])
            if not lead or lead.get("deleted_at") is not None:
                return "UPDATE 0"
            if "AND organization_id" in q and lead.get("organization_id") != params[3]:
                return "UPDATE 0"
            if lead.get("verbal_offer_given_at") is not None:
                return "UPDATE 0"
            lead["verbal_offer_given_at"] = params[0]
            lead["verbal_offer_given_by"] = params[1]
            # migration 054: the stage is never touched — a verbal offer is a
            # marker, not a funnel step.
            lead["updated_at"] = params[0]
            return "UPDATE 1"
        raise AssertionError(f"Unexpected execute: {q}")


def make_client(db: MockDB) -> TestClient:
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(leads_router)
    app.include_router(analytics_router)
    app.state.db = db
    return TestClient(app)


def _login_headers(client: TestClient, username: str) -> dict:
    r = client.post("/api/auth/login", json={"username": username, "password": "Password123!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


# ─────────────────────────────────────────────────────────────────────────────
# Verbal-offer recording + idempotency (HTTP)
# ─────────────────────────────────────────────────────────────────────────────

def _record_and_idempotency_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "alice", role="admin")
    db.add_lead("lead-1", kanban_stage="Prospect")
    headers = _login_headers(client, "alice")

    # First press (lead details button).
    r = client.post("/api/leads/lead-1/verbal-offer", headers=headers)
    assert r.status_code == 200, r.text
    body = r.json()
    first_ts = body["verbal_offer_given_at"]
    assert first_ts is not None
    assert body["verbal_offer_given_by"] == "alice"
    # Not an 'Ingested' lead: the prospect pipeline is never reclassified here.
    assert body["kanban_stage"] == "Prospect"

    # Second press (power dialer button) — idempotent: same timestamp, no
    # second record, still 200.
    r = client.post("/api/leads/lead-1/verbal-offer", headers=headers)
    assert r.status_code == 200, r.text
    assert r.json()["verbal_offer_given_at"] == first_ts
    assert r.json()["kanban_stage"] == "Prospect"

    # The read path exposes the state so both UIs can render the disabled
    # "already given" button.
    r = client.get("/api/leads/lead-1", headers=headers)
    assert r.status_code == 200, r.text
    assert r.json()["verbal_offer_given_at"] == first_ts
    return True


def test_verbal_offer_recording_is_idempotent():
    _record_and_idempotency_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# Pipeline neutrality: a verbal offer never moves the stage (migration 054)
# ─────────────────────────────────────────────────────────────────────────────

def _verbal_offer_is_pipeline_neutral_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "alice", role="admin")
    db.add_lead("lead-ingested", kanban_stage="Ingested")
    db.add_lead("lead-offer", kanban_stage="Offer Submitted")
    headers = _login_headers(client, "alice")

    # An 'Ingested' lead records the marker but stays in 'Ingested' — the stage
    # no longer exists as a funnel step.
    r = client.post("/api/leads/lead-ingested/verbal-offer", headers=headers)
    assert r.status_code == 200, r.text
    assert r.json()["verbal_offer_given_at"] is not None
    assert r.json()["kanban_stage"] == "Ingested"

    # A lead further along the pipeline is likewise unmoved.
    r = client.post("/api/leads/lead-offer/verbal-offer", headers=headers)
    assert r.status_code == 200, r.text
    assert r.json()["kanban_stage"] == "Offer Submitted"
    return True


def test_verbal_offer_is_pipeline_neutral():
    _verbal_offer_is_pipeline_neutral_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# 404s: missing and cross-org leads (identical responses)
# ─────────────────────────────────────────────────────────────────────────────

def _missing_and_cross_org_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_org("org-2", "Org Two", approved=1)
    db.add_operator("adm-1", "alice", role="admin")
    db.add_lead("lead-1", org_id="org-2", kanban_stage="Ingested")
    headers = _login_headers(client, "alice")

    r = client.post("/api/leads/lead-missing/verbal-offer", headers=headers)
    assert r.status_code == 404, r.text
    assert r.json()["detail"]["type"].endswith("/not-found")

    # Cross-org lead: the lead exists but belongs to another organization —
    # the response is byte-for-byte the same shape as a missing lead.
    r = client.post("/api/leads/lead-1/verbal-offer", headers=headers)
    assert r.status_code == 404, r.text
    assert r.json()["detail"]["type"].endswith("/not-found")
    assert r.json()["detail"]["detail"] == "Lead with id 'lead-1' does not exist."
    return True


def test_verbal_offer_missing_and_cross_org_404():
    _missing_and_cross_org_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# Auth gates
# ─────────────────────────────────────────────────────────────────────────────

def _auth_gates_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "alice", role="admin")
    db.add_operator("emp-1", "no-scope", role="employee", prospect=0)
    db.add_lead("lead-1")
    admin_h = _login_headers(client, "alice")
    employee_h = _login_headers(client, "no-scope")

    # Unauthenticated -> 401.
    r = client.post("/api/leads/lead-1/verbal-offer")
    assert r.status_code == 401, r.text
    assert r.json()["detail"]["type"].endswith("/auth-failed")

    # Authenticated operator without prospect scope -> 403.
    r = client.post("/api/leads/lead-1/verbal-offer", headers=employee_h)
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["type"].endswith("/forbidden")

    # Admin still records fine.
    r = client.post("/api/leads/lead-1/verbal-offer", headers=admin_h)
    assert r.status_code == 200, r.text
    assert r.json()["verbal_offer_given_at"] is not None
    return True


def test_verbal_offer_auth_gates():
    _auth_gates_scenario()


# ─────────────────────────────────────────────────────────────────────────────
# Analytics: verbal offers counted in the activity window
# ─────────────────────────────────────────────────────────────────────────────

def _analytics_scenario():
    reset_rate_limits()
    db = MockDB()
    client = make_client(db)
    db.add_org("org-1", "Org One", approved=1)
    db.add_operator("adm-1", "alice", role="admin")
    db.add_lead("lead-1")
    db.add_lead("lead-2")  # no verbal offer
    headers = _login_headers(client, "alice")

    r = client.post("/api/leads/lead-1/verbal-offer", headers=headers)
    assert r.status_code == 200, r.text

    # The activity endpoint counts exactly the one recorded verbal offer;
    # response_model=ActivityResponse validates the new field end-to-end.
    r = client.get("/api/analytics/activity?period=daily", headers=headers)
    assert r.status_code == 200, r.text
    offers = r.json()["offers"]
    assert offers["verbal_offers_given"] == 1
    return True


def test_verbal_offers_counted_in_analytics():
    _analytics_scenario()


if __name__ == "__main__":
    _record_and_idempotency_scenario()
    _verbal_offer_is_pipeline_neutral_scenario()
    _missing_and_cross_org_scenario()
    _auth_gates_scenario()
    _analytics_scenario()
    print("ALL VERBAL OFFER SCENARIOS PASSED")
