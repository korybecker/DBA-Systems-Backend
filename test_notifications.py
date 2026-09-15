"""
backend/test_notifications.py

Tests for the in-app notification system (migration 020):
- NotificationService.emit: tier gating (org-wide mandatory vs per-user
  optional), recipient resolution (all org members / explicit / role-
  filtered), dedupe keys, best-effort no-raise contract.
- Feed reads/writes: pagination, unread-first ordering, mark_read /
  mark_all_read ownership.
- Preferences: effective-state merge, per-user optional toggles, admin
  org-wide mandatory toggles, tier violations -> RFC 7807 422 via routers.

Runs against the in-memory fake DB (repo convention: pytest-style at the
backend root, no live Postgres).
"""

import asyncio
import sys
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

# Isolated import: tests run from the backend root (pytest.ini sets rootdir).
from notifications.schemas import (
    MANDATORY_NOTIFICATION_TYPES,
    NOTIFICATION_CATALOG,
    TIER_MANDATORY,
    TIER_OPTIONAL,
)
from notifications.service import (
    NotificationPreferenceError,
    NotificationService,
)
from notifications.router import (
    get_preferences,
    get_unread_count,
    list_notifications,
    mark_all_read,
    mark_read,
    update_org_preference,
    update_preference,
)

# A single pref row shape: (recipient_operator_id or None, event_type) -> enabled
PrefKey = tuple[str | None, str]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class FakeDB:
    def __init__(self):
        self.notifications: list[dict] = []
        self.prefs: dict[PrefKey, int] = {}
        self.operators: dict[str, dict] = {}

    # ── fixtures ────────────────────────────────────────────────────────────

    def add_operator(self, op_id, *, org="org-1", role="employee", active=True):
        self.operators[op_id] = {
            "id": op_id, "organization_id": org, "role": role,
            "is_active": 1 if active else 0, "deleted_at": None,
        }

    def add_pref(self, *, event_type, enabled, operator_id=None, org="org-1"):
        self.prefs[(operator_id, event_type)] = 1 if enabled else 0

    # ── query emulation ─────────────────────────────────────────────────────

    def _normalize(self, query: str) -> str:
        return " ".join(query.split())

    async def fetchrow(self, query, *params):
        q = self._normalize(query)
        # Mandatory-tier org-wide gate.
        if "FROM notification_preferences WHERE organization_id = $1" in q \
                and "recipient_operator_id IS NULL" in q:
            key = (None, params[1])
            if key in self.prefs:
                return {"enabled": self.prefs[key]}
            return None
        # mark_read row reload.
        if "SELECT * FROM notifications WHERE id = $1" in q:
            nid, op_id = params
            return next(
                (dict(n) for n in self.notifications
                 if n["id"] == nid and n["recipient_operator_id"] == op_id
                 and n.get("deleted_at") is None),
                None,
            )
        raise AssertionError(f"Unexpected fetchrow: {q}")

    async def fetch(self, query, *params):
        q = self._normalize(query)
        # Org recipient resolution (all roles or role-filtered).
        if "SELECT id FROM operators WHERE deleted_at IS NULL AND is_active = 1" in q:
            org = params[0]
            roles = set(params[1]) if len(params) > 1 else None
            return [
                {"id": o["id"]} for o in self.operators.values()
                if o["organization_id"] == org
                and o["is_active"] == 1 and o["deleted_at"] is None
                and (roles is None or o["role"] in roles)
            ]
        # Optional-tier: operators who disabled this event.
        if "SELECT recipient_operator_id FROM notification_preferences" in q \
                and "enabled = 0" in q:
            event_type, recipient_ids = params[0], set(params[1])
            return [
                {"recipient_operator_id": r} for r in recipient_ids
                if self.prefs.get((r, event_type)) == 0
            ]
        # Preference reads (org-wide + per-user).
        if "SELECT event_type, enabled FROM notification_preferences" in q:
            if "recipient_operator_id IS NULL" in q:
                org = params[0]
                return [
                    {"event_type": et, "enabled": enabled}
                    for (recipient, et), enabled in self.prefs.items()
                    if recipient is None
                ]
            op_id = params[0]
            return [
                {"event_type": et, "enabled": enabled}
                for (recipient, et), enabled in self.prefs.items()
                if recipient == op_id
            ]
        # Feed page fetch.
        if "SELECT * FROM notifications WHERE recipient_operator_id = $1" in q \
                and "ORDER BY (read_at IS NOT NULL) ASC" in q:
            op_id, per_page, offset = params
            rows = [
                dict(n) for n in self.notifications
                if n["recipient_operator_id"] == op_id and n.get("deleted_at") is None
            ]
            # ORDER BY (read_at IS NOT NULL) ASC, created_at DESC — stable
            # sort by newest first, then re-sort so unread rows float to the
            # top while keeping newest-first order within each group.
            rows.sort(key=lambda n: n["created_at"], reverse=True)
            rows.sort(key=lambda n: n["read_at"] is not None)
            return rows[offset:offset + per_page]
        raise AssertionError(f"Unexpected fetch: {q}")

    async def fetchval(self, query, *params):
        q = self._normalize(query)
        if "SELECT COUNT(*) FROM notifications WHERE recipient_operator_id = $1" in q \
                and "read_at IS NULL" not in q:
            op_id = params[0]
            return sum(
                1 for n in self.notifications
                if n["recipient_operator_id"] == op_id and n.get("deleted_at") is None
            )
        if "SELECT COUNT(*) FROM notifications WHERE recipient_operator_id = $1" in q \
                and "read_at IS NULL" in q:
            op_id = params[0]
            return sum(
                1 for n in self.notifications
                if n["recipient_operator_id"] == op_id
                and n.get("read_at") is None and n.get("deleted_at") is None
            )
        raise AssertionError(f"Unexpected fetchval: {q}")

    async def execute(self, query, *params):
        q = self._normalize(query)
        if "UPDATE notifications SET read_at = $1 WHERE id = $2" in q:
            now, nid, op_id = params
            for n in self.notifications:
                if n["id"] == nid and n["recipient_operator_id"] == op_id \
                        and n.get("read_at") is None and n.get("deleted_at") is None:
                    n["read_at"] = now
                    return "UPDATE 1"
            return "UPDATE 0"
        if "UPDATE notifications SET read_at = $1 WHERE recipient_operator_id = $2" in q:
            now, op_id = params
            updated = 0
            for n in self.notifications:
                if n["recipient_operator_id"] == op_id \
                        and n.get("read_at") is None and n.get("deleted_at") is None:
                    n["read_at"] = now
                    updated += 1
            return f"UPDATE {updated}"
        if "INSERT INTO notification_preferences" in q:
            if "ON CONFLICT (recipient_operator_id, event_type)" in q:
                _, org, op_id, event_type, enabled, _, now = params
                self.prefs[(op_id, event_type)] = enabled
            else:
                _, org, event_type, enabled, _, now = params
                self.prefs[(None, event_type)] = enabled
            return "INSERT 1"
        raise AssertionError(f"Unexpected execute: {q}")

    async def executemany(self, query, args):
        q = self._normalize(query)
        if "INSERT INTO notifications" in q and "ON CONFLICT (dedupe_key)" in q:
            inserted = 0
            for row in args:
                (nid, org, recipient, event_type, title, body,
                 entity_type, entity_id, link, dedupe_key, created_at) = row
                if dedupe_key and any(n["dedupe_key"] == dedupe_key for n in self.notifications):
                    continue
                self.notifications.append({
                    "id": nid, "organization_id": org,
                    "recipient_operator_id": recipient, "event_type": event_type,
                    "title": title, "body": body, "entity_type": entity_type,
                    "entity_id": entity_id, "link": link, "dedupe_key": dedupe_key,
                    "read_at": None, "created_at": created_at, "deleted_at": None,
                })
                inserted += 1
            return inserted
        raise AssertionError(f"Unexpected executemany: {q}")

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _request(db):
    return SimpleNamespace(
        url=SimpleNamespace(path="/api/notifications"),
        app=SimpleNamespace(state=SimpleNamespace(db=db)),
    )


def _user(op_id="op-1", org="org-1", role="employee"):
    return {
        "operator_id": op_id, "organization_id": org, "role": role,
        "username": op_id,
    }


# ─────────────────────────────────────────────────────────────────────────────
# 1. EMIT — tier gating, recipient resolution, dedupe, best-effort
# ─────────────────────────────────────────────────────────────────────────────

def test_emit_mandatory_reaches_all_org_members():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="admin")
        db.add_operator("op-2", role="employee")
        db.add_operator("op-3", org="org-2", role="admin")  # other org: excluded

        svc = NotificationService(db)
        count = await svc.emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!", entity_type="lead",
            entity_id="lead-1", link="/leads/lead-1",
        )
        assert count == 2
        recipients = {n["recipient_operator_id"] for n in db.notifications}
        assert recipients == {"op-1", "op-2"}
        assert all(n["dedupe_key"] for n in db.notifications)

    asyncio.run(run())


def test_emit_mandatory_respects_org_wide_switch_off():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_pref(event_type="contract.signed", enabled=False, operator_id=None)

        count = await NotificationService(db).emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!",
        )
        assert count == 0
        assert db.notifications == []

    asyncio.run(run())


def test_emit_mandatory_ignores_per_user_switches():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_pref(event_type="contract.signed", enabled=False, operator_id="op-1")

        count = await NotificationService(db).emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!",
        )
        # Mandatory tier is org-wide only — a user-level row cannot silence it.
        assert count == 1

    asyncio.run(run())


def test_emit_optional_skips_disabled_users_only():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_operator("op-2")
        db.add_pref(event_type="lead.ingested", enabled=False, operator_id="op-2")

        count = await NotificationService(db).emit(
            event_type="lead.ingested", organization_id="org-1",
            title="New lead", body="123 Main St",
        )
        assert count == 1
        assert db.notifications[0]["recipient_operator_id"] == "op-1"

    asyncio.run(run())


def test_emit_explicit_recipients_beat_org_membership():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_operator("op-2")

        count = await NotificationService(db).emit(
            event_type="list.claim_released", organization_id="org-1",
            title="Released", body="Admin released your list.",
            recipient_operator_ids=["op-2"],
        )
        assert count == 1
        assert db.notifications[0]["recipient_operator_id"] == "op-2"

    asyncio.run(run())


def test_emit_role_filtered_recipients():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="employee")
        db.add_operator("op-2", role="manager")
        db.add_operator("op-3", role="admin")

        count = await NotificationService(db).emit(
            event_type="team.call_started", organization_id="org-1",
            title="Call live", body="Someone is on a call.",
            recipient_roles=["manager", "admin"],
            exclude_operator_ids=["op-3"],
        )
        assert count == 1
        assert db.notifications[0]["recipient_operator_id"] == "op-2"

    asyncio.run(run())


def test_emit_dedupe_key_blocks_duplicate_rows():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")

        svc = NotificationService(db)
        first = await svc.emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!", entity_type="lead",
            entity_id="lead-1",
        )
        await svc.emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!", entity_type="lead",
            entity_id="lead-1",
        )
        assert first == 1
        # The second fan-out dedupes on the per-recipient key: exactly one
        # row exists in the store (emit's return value is the fan-out count,
        # not the deduped insert count — assert on the store).
        assert len(db.notifications) == 1

    asyncio.run(run())


def test_emit_unknown_event_type_is_silent_noop():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        count = await NotificationService(db).emit(
            event_type="not.a.real.event", organization_id="org-1",
            title="X", body="Y",
        )
        assert count == 0
        assert db.notifications == []

    asyncio.run(run())


def test_emit_best_effort_never_raises_on_missing_operators_table():
    async def run():
        db = FakeDB()  # no operators at all — recipient query returns none
        count = await NotificationService(db).emit(
            event_type="contract.signed", organization_id="org-1",
            title="Contract signed", body="Deal!",
        )
        assert count == 0

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 1b. FACEBOOK LEAD NOTIFICATION (A2) — mandatory tier, admin-controlled
# ─────────────────────────────────────────────────────────────────────────────

FACEBOOK_EVENT = "lead.facebook_ingested"


def test_facebook_ingested_is_registered_mandatory():
    entry = NOTIFICATION_CATALOG.get(FACEBOOK_EVENT)
    assert entry is not None
    assert entry["tier"] == TIER_MANDATORY
    assert entry["label"] == "New Facebook lead"
    assert FACEBOOK_EVENT in MANDATORY_NOTIFICATION_TYPES
    # The per-operator catch-all must stay optional (regression guard).
    assert NOTIFICATION_CATALOG["lead.ingested"]["tier"] == TIER_OPTIONAL
    assert "lead.ingested" not in MANDATORY_NOTIFICATION_TYPES


def test_emit_facebook_mandatory_respects_org_wide_switch_off():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_pref(event_type=FACEBOOK_EVENT, enabled=False, operator_id=None)

        count = await NotificationService(db).emit(
            event_type=FACEBOOK_EVENT, organization_id="org-1",
            title="New Facebook lead", body="123 Main St came in from a Facebook ad form (form-1).",
            entity_type="lead", entity_id="lead-1", link="/leads/lead-1",
        )
        assert count == 0
        assert db.notifications == []

    asyncio.run(run())


def test_emit_facebook_mandatory_ignores_per_user_switches():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_pref(event_type=FACEBOOK_EVENT, enabled=False, operator_id="op-1")

        count = await NotificationService(db).emit(
            event_type=FACEBOOK_EVENT, organization_id="org-1",
            title="New Facebook lead", body="123 Main St came in from a Facebook ad form (form-1).",
            entity_type="lead", entity_id="lead-1",
        )
        # Mandatory tier is org-wide only — a user-level row cannot silence it.
        assert count == 1
        assert db.notifications[0]["recipient_operator_id"] == "op-1"

    asyncio.run(run())


def test_emit_facebook_dedupe_blocks_replayed_webhook():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        svc = NotificationService(db)

        for _ in range(2):
            await svc.emit(
                event_type=FACEBOOK_EVENT, organization_id="org-1",
                title="New Facebook lead",
                body="123 Main St came in from a Facebook ad form (form-1).",
                entity_type="lead", entity_id="lead-1", link="/leads/lead-1",
            )
        # Meta retries aggressively; the per-recipient entity key suppresses
        # the duplicate so exactly one feed row exists.
        assert len(db.notifications) == 1
        assert db.notifications[0]["entity_id"] == "lead-1"

    asyncio.run(run())


def test_facebook_update_preference_rejected_per_user():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        with pytest.raises(NotificationPreferenceError):
            await NotificationService(db).update_preference(
                "op-1", "org-1", FACEBOOK_EVENT, False
            )

    asyncio.run(run())


def test_facebook_update_org_preference_upserts_org_row():
    async def run():
        db = FakeDB()
        svc = NotificationService(db)
        result = await svc.update_org_preference("org-1", FACEBOOK_EVENT, False)
        assert result["tier"] == TIER_MANDATORY
        assert result["enabled"] is False
        assert db.prefs[(None, FACEBOOK_EVENT)] == 0
        # Toggle back on via the upsert path.
        await svc.update_org_preference("org-1", FACEBOOK_EVENT, True)
        assert db.prefs[(None, FACEBOOK_EVENT)] == 1

    asyncio.run(run())


def test_router_facebook_preference_patch_422_rfc7807():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="employee")
        try:
            await update_preference(
                SimpleNamespace(event_type=FACEBOOK_EVENT, enabled=False),
                _request(db), _user("op-1"),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 422
            assert e.detail["type"] == "https://dba-system.example.com/errors/validation"
            assert "organization-wide" in e.detail["detail"]
            assert "instance" in e.detail

    asyncio.run(run())


def test_router_facebook_org_preference_patch_accepted():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="admin")
        item = await update_org_preference(
            SimpleNamespace(event_type=FACEBOOK_EVENT, enabled=False),
            _request(db), _user("op-1", role="admin"),
        )
        assert item.event_type == FACEBOOK_EVENT
        assert item.tier == TIER_MANDATORY
        assert item.label == "New Facebook lead"
        assert item.enabled is False
        assert db.prefs[(None, FACEBOOK_EVENT)] == 0

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 2. FEED — list, unread count, mark read / mark all
# ─────────────────────────────────────────────────────────────────────────────

def test_list_notifications_unread_first_and_paginated():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        svc = NotificationService(db)
        await svc.emit(event_type="blast.completed", organization_id="org-1",
                       title="A", body="b1", entity_type="lead", entity_id="l-1")
        await svc.emit(event_type="blast.completed", organization_id="org-1",
                       title="B", body="b2", entity_type="lead", entity_id="l-2")
        # Mark the older one read.
        old = db.notifications[0]
        await svc.mark_read(old["id"], "op-1")

        items, total = await svc.list_notifications("op-1", page=1, per_page=10)
        assert total == 2
        # Unread (B) sorts first.
        assert items[0]["title"] == "B"
        assert items[0]["read_at"] is None
        assert items[1]["title"] == "A"
        assert items[1]["read_at"] is not None

        page, _ = await svc.list_notifications("op-1", page=2, per_page=1)
        assert len(page) == 1

    asyncio.run(run())


def test_mark_read_ownership_and_unread_count():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_operator("op-2")
        svc = NotificationService(db)
        await svc.emit(event_type="call.missed", organization_id="org-1",
                       title="Missed", body="Call", entity_type="call", entity_id="c-1")

        nid = db.notifications[0]["id"]
        # Another operator cannot mark it read (ownership).
        assert await svc.mark_read(nid, "op-2") is None
        assert await svc.unread_count("op-1") == 1

        row = await svc.mark_read(nid, "op-1")
        assert row is not None and row["read_at"] is not None
        assert await svc.unread_count("op-1") == 0
        # Already read -> None (idempotent 404 surface).
        assert await svc.mark_read(nid, "op-1") is None

    asyncio.run(run())


def test_mark_all_read():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        svc = NotificationService(db)
        for i in range(3):
            await svc.emit(event_type="blast.completed", organization_id="org-1",
                           title=f"T{i}", body="b", entity_type="lead", entity_id=f"l-{i}")
        updated = await svc.mark_all_read("op-1")
        assert updated == 3
        assert await svc.unread_count("op-1") == 0

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 3. PREFERENCES — effective merge + tier rules
# ─────────────────────────────────────────────────────────────────────────────

def test_get_preferences_merges_tiers():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        db.add_pref(event_type="contract.signed", enabled=False, operator_id=None)
        db.add_pref(event_type="lead.ingested", enabled=False, operator_id="op-1")

        items = await NotificationService(db).get_preferences("op-1", "org-1")
        by_type = {i["event_type"]: i for i in items}
        assert len(items) == len(NOTIFICATION_CATALOG)
        # Mandatory reflects the org-wide switch.
        assert by_type["contract.signed"]["tier"] == TIER_MANDATORY
        assert by_type["contract.signed"]["enabled"] is False
        # Optional reflects the user's own switch.
        assert by_type["lead.ingested"]["tier"] == TIER_OPTIONAL
        assert by_type["lead.ingested"]["enabled"] is False
        # Missing rows default to enabled.
        assert by_type["call.missed"]["enabled"] is True
        assert by_type["blast.completed"]["enabled"] is True

    asyncio.run(run())


def test_update_preference_user_toggle_optional():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        svc = NotificationService(db)
        result = await svc.update_preference("op-1", "org-1", "lead.ingested", False)
        assert result["event_type"] == "lead.ingested"
        assert result["enabled"] is False
        assert db.prefs[("op-1", "lead.ingested")] == 0
        # Toggle back on (upsert path).
        await svc.update_preference("op-1", "org-1", "lead.ingested", True)
        assert db.prefs[("op-1", "lead.ingested")] == 1

    asyncio.run(run())


def test_update_preference_rejects_mandatory_tier():
    async def run():
        db = FakeDB()
        db.add_operator("op-1")
        svc = NotificationService(db)
        with pytest.raises(NotificationPreferenceError):
            await svc.update_preference("op-1", "org-1", "contract.signed", False)

    asyncio.run(run())


def test_update_org_preference_mandatory_only():
    async def run():
        db = FakeDB()
        svc = NotificationService(db)
        result = await svc.update_org_preference("org-1", "call.missed", False)
        assert result["enabled"] is False
        assert db.prefs[(None, "call.missed")] == 0
        with pytest.raises(NotificationPreferenceError):
            await svc.update_org_preference("org-1", "lead.ingested", False)

    asyncio.run(run())


# ─────────────────────────────────────────────────────────────────────────────
# 4. ROUTERS — RFC 7807 shapes
# ─────────────────────────────────────────────────────────────────────────────

def test_router_preference_patch_mandatory_422_rfc7807():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="employee")
        try:
            await update_preference(
                SimpleNamespace(event_type="contract.signed", enabled=False),
                _request(db), _user("op-1"),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 422
            assert e.detail["type"] == "https://dba-system.example.com/errors/validation"
            assert "organization-wide" in e.detail["detail"]
            assert "instance" in e.detail

    asyncio.run(run())


def test_router_org_preference_patch_optional_422_rfc7807():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="admin")
        try:
            await update_org_preference(
                SimpleNamespace(event_type="lead.ingested", enabled=False),
                _request(db), _user("op-1", role="admin"),
            )
            raise AssertionError("expected HTTPException")
        except HTTPException as e:
            assert e.status_code == 422
            assert e.detail["type"] == "https://dba-system.example.com/errors/validation"
            assert "per-user" in e.detail["detail"]

    asyncio.run(run())


def test_router_feed_endpoints_shape():
    async def run():
        db = FakeDB()
        db.add_operator("op-1", role="admin")
        db.add_operator("op-2", role="employee")
        svc = NotificationService(db)
        await svc.emit(event_type="contract.signed", organization_id="org-1",
                       title="Contract signed", body="Deal!", entity_type="lead",
                       entity_id="lead-1")

        feed = await list_notifications(_request(db), page=1, per_page=20,
                                        current_user=_user("op-1"))
        assert feed.total == 1
        assert feed.items[0].event_type == "contract.signed"
        assert feed.pages == 1

        count = await get_unread_count(_request(db), current_user=_user("op-1"))
        assert count.unread_count == 1

        nid = db.notifications[0]["id"]
        marked = await mark_read(nid, _request(db), current_user=_user("op-1"))
        assert marked.read_at is not None

        done = await mark_all_read(_request(db), current_user=_user("op-1"))
        assert done.unread_count == 0

        prefs = await get_preferences(_request(db), current_user=_user("op-2"))
        assert len(prefs.items) == len(NOTIFICATION_CATALOG)

    asyncio.run(run())


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
