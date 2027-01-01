"""
backend/test_analytics_calls.py

Regression tests for analytics call metrics:

  1. GET /api/analytics/activity counts BOTH directions as conversations:
     an answered inbound call (duration > 30, not missed/busy) is a
     conversation just like an answered outbound dial, and the average
     length spans both calls.
  2. Missed/busy/VM-drop calls never count as conversations.
  3. GET /api/analytics/operators credits the operator with inbound
     conversations (dials stay outbound-only; contact rate is
     conversations / (dials + inbound_calls), so it never exceeds 100%).

Bug context: the conversation filters were `direction = 'outbound'`-only, so
an inbound call that was answered (574s) was invisible to the Conversations
card and the Operator Leaderboard while an outbound call (651s) counted
alone — "1 conversation, avg 10:51" for what was really 2 conversations.

Mounts the real routers on a minimal FastAPI app backed by an in-memory
asyncpg stand-in, per the backend test convention (test_verbal_offers.py).

Run: pytest backend/test_analytics_calls.py
"""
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
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth.router import router as auth_router
from analytics.router import router as analytics_router
from core.ratelimit import reset_rate_limits

# Mirrors the analytics conversation definition (analytics/service.py): a call
# that reached a human in either direction — duration > 30s and no
# no-answer/busy disposition.
NON_CONVERSATION_DISPOSITIONS = ("No Answer", "No Answer (VM Drop)", "missed", "busy")


def _hash(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class MockDB:
    """In-memory asyncpg stand-in for the analytics call surface."""

    def __init__(self):
        self.organizations = {}   # id -> row
        self.operators = {}       # id -> row
        self.calls = []           # call_logs rows
        self.buyers = {}          # id -> row

    # ── seed helpers ────────────────────────────────────────────────────────
    def add_org(self, org_id, name, approved=1):
        self.organizations[org_id] = {
            "id": org_id, "name": name, "is_approved": approved,
            "created_at": _now(),
        }

    def add_operator(self, op_id, username, role="admin", org_id="org-1",
                     active=1):
        self.operators[op_id] = {
            "id": op_id, "username": username, "password_hash": _hash("Password123!"),
            "created_at": _now(), "deleted_at": None,
            "email": f"{username}@example.com", "first_name": "Test",
            "last_name": "User", "role": role, "organization_id": org_id,
            "is_active": active, "prospect_dialer_access": 1,
            "agent_dialer_access": 1, "manager_id": None,
        }

    def add_buyer(self, buyer_id, org_id="org-1"):
        self.buyers[buyer_id] = {"id": buyer_id, "organization_id": org_id}

    def add_call(self, direction, duration, operator_id=None,
                 disposition=None, agent_id=None, lead_id=None, buyer_id=None,
                 created_at=None):
        self.calls.append({
            "id": f"call-{len(self.calls)}",
            "call_sid": f"CA-test-{len(self.calls)}",
            "lead_id": lead_id, "agent_id": agent_id, "buyer_id": buyer_id,
            "direction": direction, "operator_id": operator_id,
            "duration": duration, "disposition": disposition,
            "created_at": created_at or _now(),
        })

    def _op_with_org(self, op):
        row = dict(op)
        org = self.organizations.get(op.get("organization_id")) or {}
        row["organization_name"] = org.get("name")
        row["organization_is_approved"] = org.get("is_approved")
        return row

    def _is_conversation(self, c):
        return (
            (c.get("duration") or 0) > 30
            and (c.get("disposition") or "") not in NON_CONVERSATION_DISPOSITIONS
        )

    def _visible_to_org(self, c, org):
        """Emulate the activity query's tenant-scope OR-branch (P1-5)."""
        if org is None:
            return True
        usernames = {o["username"] for o in self.operators.values()
                     if not o.get("deleted_at") and o.get("organization_id") == org}
        if c.get("operator_id") in usernames:
            return True
        if c.get("buyer_id") is not None:
            buyer = self.buyers.get(c["buyer_id"]) or {}
            return buyer.get("organization_id") == org
        if c.get("lead_id") is not None or c.get("agent_id") is not None:
            return True  # seeded rows carry no cross-org entity links
        return c.get("operator_id") is None and c.get("lead_id") is None and c.get("agent_id") is None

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
        if "FROM operators" in q and "LOWER(username)" in q:
            for op in self.operators.values():
                if op["deleted_at"] is None and op["username"].lower() == (params[0] or "").lower():
                    return dict(op)
            return None
        # analytics: call activity aggregate — real counts from in-memory rows
        if "FROM call_logs" in q and "AS prospect_dials" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            rows = [c for c in self.calls
                    if start <= c["created_at"] < end and self._visible_to_org(c, org)]
            outbound = [c for c in rows if c["direction"] == "outbound"]
            inbound = [c for c in rows if c["direction"] == "inbound"]
            conv = [c for c in rows if self._is_conversation(c)]
            outbound_conv = [c for c in outbound if self._is_conversation(c)]
            inbound_conv = [c for c in inbound if self._is_conversation(c)]
            inbound_answered = [
                c for c in inbound
                if (c.get("duration") or 0) > 0
                and (c.get("disposition") or "") not in NON_CONVERSATION_DISPOSITIONS
            ]
            return {
                "prospect_dials": sum(
                    1 for c in outbound
                    if not c.get("buyer_id") and not c.get("agent_id")
                ),
                "agent_dials": sum(
                    1 for c in outbound
                    if not c.get("buyer_id") and c.get("agent_id")
                ),
                "buyer_dials": sum(1 for c in outbound if c.get("buyer_id")),
                "total_dials": len(outbound),
                "outbound_conversations": len(outbound_conv),
                "inbound_conversations": len(inbound_conv),
                "conversations": len(conv),
                "inbound_answered": len(inbound_answered),
                "avg_conversation_seconds": (
                    sum(c["duration"] or 0 for c in conv) / len(conv) if conv else 0
                ),
                "inbound_calls": len(inbound),
                "missed_inbound": sum(
                    1 for c in inbound if c.get("disposition") in ("missed", "busy")
                ),
                "vm_drops": sum(
                    1 for c in rows if c.get("disposition") == "No Answer (VM Drop)"
                ),
            }
        # analytics: offer activity aggregate (canned zeros)
        if q.startswith("SELECT COUNT(*) FILTER") and "verbal_offer_given_at" in q:
            return {
                "drafts_sent": 0, "offers_sent": 0, "offers_submitted": 0,
                "contracts_signed": 0, "verbal_offers_given": 0,
            }
        # analytics: scheduling aggregate (canned zeros)
        if q.startswith("SELECT COUNT(*) FILTER") and "FROM events" in q:
            return {
                "followups_scheduled": 0, "followups_completed": 0,
                "followups_canceled": 0, "followups_overdue": 0,
            }
        # analytics: sms aggregate (canned zeros)
        if q.startswith("SELECT COUNT(*) FILTER") and ("FROM message_logs" in q or "FROM sms_messages m" in q):
            return {"sms_sent": 0, "sms_failed": 0}
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = " ".join(query.split())
        # analytics: operator leaderboard call_stats — real per-operator counts
        if "WITH call_stats AS" in q:
            start, end = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            usernames = {o["username"] for o in self.operators.values()
                         if not o.get("deleted_at")
                         and (org is None or o.get("organization_id") == org)}
            rows = [c for c in self.calls
                    if start <= c["created_at"] < end and c.get("operator_id") in usernames]
            agg = {}
            for c in rows:
                entry = agg.setdefault(c["operator_id"], {
                    "dials": 0, "prospect_dials": 0, "agent_dials": 0,
                    "buyer_dials": 0, "inbound_calls": 0,
                    "outbound_conversations": 0, "inbound_conversations": 0,
                    "inbound_answered": 0, "conversations": 0,
                    "conversation_durations": [],
                })
                if c["direction"] == "outbound":
                    entry["dials"] += 1
                    if c.get("buyer_id"):
                        entry["buyer_dials"] += 1
                    elif c.get("agent_id"):
                        entry["agent_dials"] += 1
                    else:
                        entry["prospect_dials"] += 1
                    if self._is_conversation(c):
                        entry["outbound_conversations"] += 1
                else:
                    entry["inbound_calls"] += 1
                    if self._is_conversation(c):
                        entry["inbound_conversations"] += 1
                    if ((c.get("duration") or 0) > 0
                            and (c.get("disposition") or "") not in NON_CONVERSATION_DISPOSITIONS):
                        entry["inbound_answered"] += 1
                if self._is_conversation(c):
                    entry["conversations"] += 1
                    entry["conversation_durations"].append(c.get("duration") or 0)
            return [
                {
                    "operator_id": op,
                    "dials": e["dials"],
                    "prospect_dials": e["prospect_dials"],
                    "agent_dials": e["agent_dials"],
                    "buyer_dials": e["buyer_dials"],
                    "inbound_calls": e["inbound_calls"],
                    "outbound_conversations": e["outbound_conversations"],
                    "inbound_conversations": e["inbound_conversations"],
                    "inbound_answered": e["inbound_answered"],
                    "conversations": e["conversations"],
                    "avg_conversation_seconds": (
                        sum(e["conversation_durations"]) / len(e["conversation_durations"])
                        if e["conversation_durations"] else 0
                    ),
                    "followups_scheduled": 0,
                    "offers_submitted": 0,
                    "contracts_signed": 0,
                }
                for op, e in sorted(agg.items(), key=lambda kv: -kv[1]["dials"])
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        q = " ".join(query.split())
        # analytics: agents scraped
        if "FROM agents WHERE created_at" in q:
            return 0
        # analytics: prospects imported
        if "FROM leads" in q and "kanban_stage = 'Prospect'" in q:
            return 0
        raise AssertionError(f"Unexpected fetchval: {q}")


@pytest.fixture
def db():
    db = MockDB()
    db.add_org("org-1", "Test Org")
    db.add_operator("op-admin", "admin", role="admin", org_id="org-1")
    return db


@pytest.fixture
def client(db):
    app = FastAPI()
    app.state.db = db
    app.include_router(auth_router)
    app.include_router(analytics_router)
    reset_rate_limits()
    return TestClient(app)


@pytest.fixture
def auth_headers(client):
    resp = client.post("/api/auth/login", json={"username": "admin", "password": "Password123!"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


# ── 1. activity: inbound + outbound both count as conversations ──────────────
def test_activity_counts_inbound_and_outbound_conversations(client, db, auth_headers):
    # The reported bug scenario: outbound 651s + answered inbound 574s.
    db.add_call("outbound", 651, operator_id="admin")
    db.add_call("inbound", 574)
    resp = client.get("/api/analytics/activity?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    calls = resp.json()["calls"]
    assert calls["total_dials"] == 1
    assert calls["inbound_calls"] == 1
    assert calls["conversations"] == 2
    assert calls["avg_conversation_seconds"] == 612.5  # (651 + 574) / 2
    assert calls["contact_rate"] == 1.0  # 2 conversations / (1 dial + 1 inbound)


def test_activity_excludes_missed_busy_and_vm_drops(client, db, auth_headers):
    db.add_call("outbound", 651, operator_id="admin")
    db.add_call("inbound", 574)
    db.add_call("inbound", 0, disposition="missed")
    db.add_call("inbound", 12, disposition="busy")
    db.add_call("outbound", 20, disposition="No Answer (VM Drop)", operator_id="admin")
    resp = client.get("/api/analytics/activity?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    calls = resp.json()["calls"]
    assert calls["total_dials"] == 2
    assert calls["inbound_calls"] == 3
    assert calls["conversations"] == 2
    assert calls["missed_inbound"] == 2  # missed + busy
    assert calls["vm_drops"] == 1
    assert calls["contact_rate"] == 2 / 5


def test_activity_zero_calls_is_zero_contact_rate(client, db, auth_headers):
    resp = client.get("/api/analytics/activity?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    calls = resp.json()["calls"]
    assert calls["conversations"] == 0
    assert calls["contact_rate"] == 0.0
    assert calls["outbound_contact_rate"] == 0.0
    assert calls["inbound_answer_rate"] == 0.0
    assert calls["combined_conversation_rate"] == 0.0
    assert calls["buyer_dials"] == 0
    assert calls["combined_calls"] == 0
    assert calls["avg_conversation_seconds"] == 0.0


# ── Synthetic reconciliation dataset (Task 0.5 acceptance criteria) ──────────
def test_activity_reconciles_synthetic_three_way_outbound_breakdown(
    client, db, auth_headers
):
    db.add_buyer("buyer-1", org_id="org-1")
    # 281 agent dials: 170 qualifying conversations, 111 no answers.
    for _ in range(170):
        db.add_call("outbound", 60, operator_id="admin", agent_id="agent-1",
                    disposition="Answered")
    for _ in range(111):
        db.add_call("outbound", 0, operator_id="admin", agent_id="agent-1",
                    disposition="No Answer")
    # 52 buyer dials: 30 qualifying conversations, 22 no answers.
    for _ in range(30):
        db.add_call("outbound", 60, operator_id="admin", buyer_id="buyer-1",
                    disposition="Answered")
    for _ in range(22):
        db.add_call("outbound", 0, operator_id="admin", buyer_id="buyer-1",
                    disposition="No Answer")
    # 2 prospect dials: 2 qualifying conversations.
    for _ in range(2):
        db.add_call("outbound", 60, operator_id="admin", disposition="Answered")
    # 72 inbound calls: 9 answered conversations, 63 missed.
    for _ in range(9):
        db.add_call("inbound", 120, operator_id="admin", disposition="Answered")
    for _ in range(63):
        db.add_call("inbound", 0, disposition="missed")

    resp = client.get("/api/analytics/activity?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    calls = resp.json()["calls"]

    assert calls["prospect_dials"] == 2
    assert calls["agent_dials"] == 281
    assert calls["buyer_dials"] == 52
    assert calls["total_dials"] == 335
    assert calls["total_outbound_dials"] == 335
    assert calls["prospect_dials"] + calls["agent_dials"] + calls["buyer_dials"] == calls["total_dials"]
    assert calls["inbound_calls"] == 72
    assert calls["combined_calls"] == 407
    assert calls["conversations"] == 211
    assert calls["outbound_conversations"] == 202
    assert calls["inbound_conversations"] == 9
    assert calls["inbound_answered"] == 9
    assert calls["contact_rate"] == pytest.approx(211 / 407)
    assert calls["combined_conversation_rate"] == pytest.approx(211 / 407)
    assert round(calls["combined_conversation_rate"] * 100, 1) == 51.8
    assert calls["outbound_contact_rate"] == pytest.approx(202 / 335)
    assert calls["inbound_answer_rate"] == pytest.approx(9 / 72)
    assert calls["avg_conversation_seconds"] == pytest.approx((202 * 60 + 9 * 120) / 211)
    assert calls["conversation_metric_basis"] == "duration_and_disposition_estimate"


def test_outbound_categories_are_mutually_exclusive(client, db, auth_headers):
    db.add_buyer("buyer-1", org_id="org-1")
    # A call carrying both agent_id and buyer_id belongs to the buyer bucket
    # only — categories must reconcile with the outbound total.
    db.add_call("outbound", 45, operator_id="admin", agent_id="agent-1",
                buyer_id="buyer-1", disposition="Answered")
    db.add_call("outbound", 45, operator_id="admin", agent_id="agent-1",
                disposition="Answered")
    db.add_call("outbound", 45, operator_id="admin", disposition="Answered")
    resp = client.get("/api/analytics/activity?period=daily", headers=auth_headers)
    calls = resp.json()["calls"]
    assert calls["buyer_dials"] == 1
    assert calls["agent_dials"] == 1
    assert calls["prospect_dials"] == 1
    assert calls["total_dials"] == 3
    assert calls["total_dials"] == (
        calls["buyer_dials"] + calls["agent_dials"] + calls["prospect_dials"]
    )


# ── 2. leaderboard: operator credited for both directions ────────────────────
def test_leaderboard_credits_operator_inbound_conversations(client, db, auth_headers):
    db.add_call("outbound", 651, operator_id="admin")
    db.add_call("inbound", 574, operator_id="admin")
    resp = client.get("/api/analytics/operators?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    ops = resp.json()["operators"]
    assert len(ops) == 1
    row = ops[0]
    assert row["operator_id"] == "admin"
    assert row["dials"] == 1
    assert row["buyer_dials"] == 0
    assert row["prospect_dials"] == 1
    assert row["conversations"] == 2
    assert row["contact_rate"] == 1.0
    assert row["combined_conversation_rate"] == 1.0
    assert row["inbound_answer_rate"] == 1.0
    assert row["avg_conversation_seconds"] == 612.5


def test_leaderboard_reports_buyer_dials_breakdown(client, db, auth_headers):
    db.add_buyer("buyer-1", org_id="org-1")
    db.add_call("outbound", 60, operator_id="admin", buyer_id="buyer-1",
                disposition="Answered")
    db.add_call("outbound", 60, operator_id="admin", agent_id="agent-1",
                disposition="Answered")
    resp = client.get("/api/analytics/operators?period=daily", headers=auth_headers)
    row = resp.json()["operators"][0]
    assert row["dials"] == 2
    assert row["buyer_dials"] == 1
    assert row["agent_dials"] == 1
    assert row["prospect_dials"] == 0
    assert row["outbound_contact_rate"] == 1.0


def test_leaderboard_unattributed_calls_credit_no_one(client, db, auth_headers):
    db.add_call("outbound", 651)  # no operator_id — e.g. legacy mock row
    db.add_call("inbound", 574)   # answered but never attributed
    resp = client.get("/api/analytics/operators?period=daily", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["operators"] == []


# ── 3. period vocabulary: yearly is the calendar year to date ────────────────
def test_period_bounds_yearly_starts_jan_1():
    from analytics.service import period_bounds

    start, _end = period_bounds("yearly")
    year = datetime.now(timezone.utc).year
    assert start == f"{year}-01-01T00:00:00Z"


@pytest.mark.parametrize("period", ["daily", "weekly", "monthly", "yearly"])
def test_activity_accepts_every_period(client, auth_headers, period):
    resp = client.get(f"/api/analytics/activity?period={period}", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["period"] == period
