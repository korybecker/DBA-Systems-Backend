"""
backend/test_buyer_trash.py

Tests for the Buyers trash section (list / restore / permanent delete / empty):

  1. Trashing a buyers campaign list (lists.service.delete_list) soft-deletes
     every buyer in it; those rows surface through get_trashed_buyers with the
     same shared-pool visibility rule as active buyers.
  2. Bulk restore only revives soft-deleted in-scope buyers.
  3. Bulk permanent delete clears the tables that reference buyers without
     ON DELETE CASCADE (blast_recipients FK, events FK, buyer_intelligence,
     call_logs) before removing the buyer rows and defers the Twilio
     recording purge to a BackgroundTask, matching leads/agents.
  4. Empty trash removes every soft-deleted buyer in scope (including shared-
     pool buyers) and never touches live or out-of-scope buyers.
  5. Router surface: static /api/buyers/trash* paths resolve before
     /api/buyers/{buyer_id} and are gated by require_buyer_access (RFC 7807
     403 when buyer scope is absent).

Uses an in-memory fake DB (no Postgres required).
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

os.environ.setdefault("TWILIO_ACCOUNT_SID", "ACdummy")
os.environ.setdefault("TWILIO_AUTH_TOKEN", "dummy")
os.environ.setdefault("TWILIO_API_KEY", "dummy")
os.environ.setdefault("TWILIO_API_SECRET", "dummy")
os.environ.setdefault("TWILIO_TWIML_APP_SID", "dummy")

from fastapi import BackgroundTasks, FastAPI
from fastapi.testclient import TestClient

from buyers.router import router as buyers_router
from buyers.service import BuyerService
from core.deps import get_current_user


ADMIN = {
    "authenticated": True, "sub": "admin", "username": "admin",
    "operator_id": "op-admin", "role": "admin", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": True,
    "buyer_dialer_access": True,
}

ACQUISITION_ONLY = {
    "authenticated": True, "sub": "acq", "username": "acq",
    "operator_id": "op-acq", "role": "employee", "organization_id": "org-1",
    "prospect_dialer_access": True, "agent_dialer_access": False,
    "buyer_dialer_access": False,
}


class _Ctx:
    def __init__(self, value=None):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *exc):
        return False


class TrashDB:
    """Minimal fake pool supporting every SQL shape the trash service uses."""

    def __init__(self):
        self.buyers: dict[str, dict] = {}
        self.events: dict[str, set[str]] = {}
        self.blast_recipients: dict[str, set[str]] = {}
        self.call_logs: list[dict] = []
        self.intelligence: dict[str, set[str]] = {}
        self.calls = 0

    def add_buyer(
        self,
        buyer_id: str,
        *,
        org="org-1",
        deleted_at=None,
        full_name=None,
        phone="555-0100",
        email=None,
    ) -> dict:
        self.buyers[buyer_id] = {
            "id": buyer_id,
            "organization_id": org,
            "full_name": full_name or f"Buyer {buyer_id}",
            "phone": phone,
            "email": email,
            "source": "import",
            "buyer_type": "buyer",
            "is_nationwide": 0,
            "list_id": "list-macon",
            "no_answer_count": 0,
            "call_count": 0,
            "answered_count": 0,
            "created_at": "2026-12-01T00:00:00+00:00",
            "updated_at": "2026-12-01T00:00:00+00:00",
            "deleted_at": deleted_at,
        }
        return self.buyers[buyer_id]

    def acquire(self):
        return _Ctx(self)

    def transaction(self):
        return _Ctx(self)

    def _visible(self, buyer: dict, org: str | None) -> bool:
        return (
            org is None
            or buyer.get("organization_id") is None
            or buyer.get("organization_id") == org
        )

    async def fetchval(self, query, *params):
        self.calls += 1
        q = " ".join(query.split())
        if q.startswith("SELECT COUNT(*) FROM buyers WHERE deleted_at IS NOT NULL"):
            org = params[0] if params else None
            return sum(
                1
                for b in self.buyers.values()
                if b["deleted_at"] is not None and self._visible(b, org)
            )
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def fetch(self, query, *params):
        self.calls += 1
        q = " ".join(query.split())
        if q.startswith("SELECT * FROM buyers WHERE deleted_at IS NOT NULL"):
            limit, offset = params[0], params[1]
            org = params[2] if len(params) > 2 else None
            rows = [
                dict(b)
                for b in self.buyers.values()
                if b["deleted_at"] is not None and self._visible(b, org)
            ]
            rows.sort(key=lambda r: r["id"])
            rows.sort(key=lambda r: r["deleted_at"], reverse=True)
            return rows[offset:offset + limit]
        if q.startswith("SELECT id FROM buyers WHERE deleted_at IS NOT NULL"):
            org = params[0] if params else None
            return [
                {"id": b["id"]}
                for b in self.buyers.values()
                if b["deleted_at"] is not None and self._visible(b, org)
            ]
        if q.startswith(
            "SELECT id FROM buyers WHERE id = ANY($1::text[]) AND deleted_at IS NOT NULL"
        ):
            wanted = set(params[0] or [])
            org = params[1] if len(params) > 1 else None
            return [
                {"id": b["id"]}
                for b in self.buyers.values()
                if b["id"] in wanted
                and b["deleted_at"] is not None
                and self._visible(b, org)
            ]
        if q.startswith("SELECT recording_sid FROM call_logs"):
            wanted = set(params[0] or [])
            return [
                {"recording_sid": log["recording_sid"]}
                for log in self.call_logs
                if log["buyer_id"] in wanted and log.get("recording_sid")
            ]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def execute(self, query, *params):
        self.calls += 1
        q = " ".join(query.split())
        if q.startswith("UPDATE buyers SET deleted_at = NULL"):
            now, wanted = params[0], set(params[1] or [])
            org = params[2] if len(params) > 2 else None
            count = 0
            for b in self.buyers.values():
                if (
                    b["id"] in wanted
                    and b["deleted_at"] is not None
                    and self._visible(b, org)
                ):
                    b["deleted_at"] = None
                    b["updated_at"] = now
                    count += 1
            return f"UPDATE {count}"
        if q.startswith("DELETE FROM blast_recipients WHERE buyer_id = ANY($1::text[])"):
            wanted = set(params[0] or [])
            count = sum(
                len(self.blast_recipients.pop(bid, set())) for bid in list(wanted)
            )
            return f"DELETE {count}"
        if q.startswith("DELETE FROM events WHERE buyer_id = ANY($1::text[])"):
            wanted = set(params[0] or [])
            count = sum(len(self.events.pop(bid, set())) for bid in list(wanted))
            return f"DELETE {count}"
        if q.startswith("DELETE FROM call_logs WHERE buyer_id = ANY($1::text[])"):
            wanted = set(params[0] or [])
            before = len(self.call_logs)
            self.call_logs = [l for l in self.call_logs if l["buyer_id"] not in wanted]
            return f"DELETE {before - len(self.call_logs)}"
        if q.startswith("DELETE FROM buyer_intelligence WHERE buyer_id = ANY($1::text[])"):
            wanted = set(params[0] or [])
            count = sum(
                len(self.intelligence.pop(bid, set())) for bid in list(wanted)
            )
            return f"DELETE {count}"
        if q.startswith("DELETE FROM buyers WHERE id = ANY($1::text[])"):
            wanted = set(params[0] or [])
            removed = [
                bid
                for bid, b in self.buyers.items()
                if bid in wanted and b["deleted_at"] is not None
            ]
            for bid in removed:
                self.buyers.pop(bid)
            return f"DELETE {len(removed)}"
        raise AssertionError(f"Unexpected execute: {q}")


class _RecordingTwilio:
    def __init__(self):
        self.deleted: list[str] = []

    def delete_recording(self, recording_sid):
        self.deleted.append(recording_sid)
        return True


# ─────────────────────────────────────────────────────────────────────────────
# Service: list / restore
# ─────────────────────────────────────────────────────────────────────────────

def test_get_trashed_buyers_filters_org_and_paginates():
    async def run():
        db = TrashDB()
        db.add_buyer("b1", org="org-1", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b2", org="org-1", deleted_at=None)  # active
        db.add_buyer(
            "b3", org="org-2", deleted_at="2026-12-11T00:00:00+00:00"
        )  # other org
        db.add_buyer(
            "b4", org=None, deleted_at="2026-12-12T00:00:00+00:00"
        )  # shared pool
        db.add_buyer("b5", org="org-1", deleted_at="2026-12-13T00:00:00+00:00")
        service = BuyerService(db)

        rows, total = await service.get_trashed_buyers(organization_id="org-1")
        assert total == 3
        assert [r["id"] for r in rows] == ["b5", "b4", "b1"]

        page2, total2 = await service.get_trashed_buyers(
            page=2, per_page=2, organization_id="org-1"
        )
        assert total2 == 3
        assert [r["id"] for r in page2] == ["b1"]

        # Unscoped callers (system paths) see every trashed buyer.
        all_rows, all_total = await service.get_trashed_buyers()
        assert all_total == 4
        assert {r["id"] for r in all_rows} == {"b1", "b3", "b4", "b5"}

    asyncio.run(run())


def test_bulk_restore_only_revives_soft_deleted_in_scope_buyers():
    async def run():
        db = TrashDB()
        db.add_buyer("b1", org="org-1", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b3", org="org-2", deleted_at="2026-12-10T00:00:00+00:00")
        active = db.add_buyer("b2", org="org-1", deleted_at=None)
        original_updated_at = active["updated_at"]
        service = BuyerService(db)

        count = await service.bulk_restore(
            ["b1", "b2", "b3"], organization_id="org-1"
        )
        assert count == 1
        assert db.buyers["b1"]["deleted_at"] is None
        assert db.buyers["b3"]["deleted_at"] is not None
        assert db.buyers["b2"]["updated_at"] == original_updated_at

        assert await service.bulk_restore([], organization_id="org-1") == 0

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Service: permanent delete / empty trash
# ─────────────────────────────────────────────────────────────────────────────

def test_bulk_permanent_delete_clears_dependents_and_defers_recording_purge():
    async def run():
        db = TrashDB()
        db.add_buyer("b1", org="org-1", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b2", org="org-1", deleted_at=None)  # live
        db.add_buyer("b3", org="org-1", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b4", org="org-2", deleted_at="2026-12-10T00:00:00+00:00")

        db.events = {"b1": {"e1", "e2"}, "b2": {"e-live"}, "b4": {"e-other"}}
        db.blast_recipients = {"b1": {"r1"}, "b2": {"r-live"}}
        db.intelligence = {"b1": {"i1"}, "b2": {"i-live"}}
        db.call_logs = [
            {"buyer_id": "b1", "recording_sid": "RE1"},
            {"buyer_id": "b1", "recording_sid": None},
            {"buyer_id": "b2", "recording_sid": "RE-live"},
        ]

        service = BuyerService(db)
        twilio = _RecordingTwilio()
        service.twilio_svc = twilio
        bg = BackgroundTasks()

        count = await service.bulk_permanent_delete(
            ["b1", "b2", "b4"],
            organization_id="org-1",
            background_tasks=bg,
        )

        # Only the soft-deleted in-scope buyer is eligible.
        assert count == 1
        assert "b1" not in db.buyers
        assert "b2" in db.buyers and "b4" in db.buyers
        assert "b1" not in db.events
        assert "b1" not in db.blast_recipients
        assert "b1" not in db.intelligence
        assert [l for l in db.call_logs if l["buyer_id"] == "b1"] == []
        # Live / out-of-scope dependents are untouched.
        assert db.events["b2"] == {"e-live"}
        assert db.events["b4"] == {"e-other"}
        assert db.blast_recipients["b2"] == {"r-live"}
        assert db.intelligence["b2"] == {"i-live"}
        assert any(l["recording_sid"] == "RE-live" for l in db.call_logs)

        # Purge is deferred off the request path, like leads/agents.
        assert twilio.deleted == []
        assert len(bg.tasks) == 1
        await bg()
        assert twilio.deleted == ["RE1"]

    asyncio.run(run())


def test_bulk_permanent_delete_live_only_is_a_noop():
    async def run():
        db = TrashDB()
        db.add_buyer("b2", org="org-1", deleted_at=None)
        db.events = {"b2": {"e-live"}}
        service = BuyerService(db)

        count = await service.bulk_permanent_delete(
            ["b2"], organization_id="org-1"
        )
        assert count == 0
        assert "b2" in db.buyers
        assert db.events["b2"] == {"e-live"}
        # Allow-list SELECT + sids SELECT + 5 set-based deletes only when a
        # deleted row is eligible; a live-only batch stops after the SELECT.
        assert db.calls == 1

        assert await service.bulk_permanent_delete([], organization_id="org-1") == 0

    asyncio.run(run())


def test_bulk_permanent_delete_uses_bounded_set_based_calls():
    async def run():
        db = TrashDB()
        for i in range(10):
            db.add_buyer(
                f"b{i}", org="org-1", deleted_at="2026-12-10T00:00:00+00:00"
            )
        service = BuyerService(db)
        bg = BackgroundTasks()

        count = await service.bulk_permanent_delete(
            [f"b{i}" for i in range(10)],
            organization_id="org-1",
            background_tasks=bg,
        )
        assert count == 10
        # 1 allow-list SELECT + 1 recording_sid SELECT + 5 set-based DELETEs
        # (blast_recipients, events, call_logs, buyer_intelligence, buyers),
        # independent of batch size.
        assert db.calls == 7

    asyncio.run(run())


def test_empty_trash_deletes_all_deleted_in_scope_including_shared_pool():
    async def run():
        db = TrashDB()
        db.add_buyer("b1", org="org-1", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b2", org=None, deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b3", org="org-2", deleted_at="2026-12-10T00:00:00+00:00")
        db.add_buyer("b4", org="org-1", deleted_at=None)
        service = BuyerService(db)

        count = await service.empty_trash(organization_id="org-1")
        assert count == 2
        assert set(db.buyers) == {"b3", "b4"}

        # Nothing left in scope -> second empty is a no-op.
        assert await service.empty_trash(organization_id="org-1") == 0

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Router: route ordering + buyer-scope gating
# ─────────────────────────────────────────────────────────────────────────────

def _client(db: TrashDB, user: dict) -> TestClient:
    app = FastAPI()
    app.state.db = db
    app.include_router(buyers_router)
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def test_router_trash_routes_resolve_before_buyer_id_and_return_envelopes():
    db = TrashDB()
    db.add_buyer(
        "b1", org="org-1", deleted_at="2026-12-10T00:00:00+00:00",
        full_name="Macon Buyer", phone="4785550100", email="macon@example.com",
    )
    db.add_buyer("b2", org="org-1", deleted_at="2026-12-11T00:00:00+00:00")
    client = _client(db, ADMIN)

    res = client.get("/api/buyers/trash")
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["total"] == 2
    assert body["page"] == 1
    assert body["per_page"] == 50
    assert body["pages"] == 1
    assert {item["id"] for item in body["items"]} == {"b1", "b2"}
    assert next(i for i in body["items"] if i["id"] == "b1")["email"] == "macon@example.com"

    restored = client.post(
        "/api/buyers/trash/bulk-restore", json={"ids": ["b1"]}
    )
    assert restored.status_code == 200, restored.text
    assert restored.json() == {"restored_count": 1}
    assert db.buyers["b1"]["deleted_at"] is None

    emptied = client.post("/api/buyers/trash/empty")
    assert emptied.status_code == 200, emptied.text
    assert emptied.json() == {"deleted_count": 1}
    assert "b2" not in db.buyers
    assert "b1" in db.buyers

    # A trashed buyer id passed to bulk-permanent-delete is removed.
    db.add_buyer("b5", org="org-1", deleted_at="2026-12-12T00:00:00+00:00")
    deleted = client.post(
        "/api/buyers/trash/bulk-permanent-delete", json={"ids": ["b5"]}
    )
    assert deleted.status_code == 200, deleted.text
    assert deleted.json() == {"deleted_count": 1}
    assert "b5" not in db.buyers


def test_router_trash_routes_require_buyer_scope():
    db = TrashDB()
    client = _client(db, ACQUISITION_ONLY)

    res = client.get("/api/buyers/trash")
    assert res.status_code == 403
    body = res.json()["detail"]
    assert body["type"] == "https://dba-system.example.com/errors/forbidden"
    assert body["status"] == 403

    for path, payload in (
        ("/api/buyers/trash/bulk-restore", {"ids": ["b1"]}),
        ("/api/buyers/trash/bulk-permanent-delete", {"ids": ["b1"]}),
        ("/api/buyers/trash/empty", None),
    ):
        resp = client.post(path, json=payload) if payload is not None else client.post(path)
        assert resp.status_code == 403, (path, resp.text)
        assert resp.json()["detail"]["type"] == (
            "https://dba-system.example.com/errors/forbidden"
        )
