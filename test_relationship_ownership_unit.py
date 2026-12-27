"""
backend/test_relationship_ownership_unit.py

Fast unit tests for the shared ownership helper, permission matrix, and the
additive migration contract (no database required; the real-DB concurrency
suite lives in test_ownership_concurrency_db.py).
"""

from __future__ import annotations

import asyncio
import importlib

import pytest

from core.ownership import (
    ENTITY_AGENT,
    ENTITY_BUYER,
    OwnershipForbiddenError,
    OwnershipTargetInvalidError,
    apply_ownership_change,
    assert_can_change_ownership,
    auto_assign_ownership_if_unassigned,
)


def _run(coro):
    return asyncio.run(coro)


class FakeExecutor:
    """Tiny executor supporting the ownership helper queries."""

    def __init__(self, *, unassigned: bool = True):
        self.operators = {
            "op-a": {
                "id": "op-a", "username": "a", "organization_id": "org-1",
                "first_name": "Alice", "last_name": "Rep", "role": "employee",
                "is_active": 1,
            },
            "op-b": {
                "id": "op-b", "username": "b", "organization_id": "org-1",
                "first_name": "Bob", "last_name": "Rep", "role": "employee",
                "is_active": 1,
            },
            "op-other": {
                "id": "op-other", "username": "other", "organization_id": "org-2",
                "first_name": "Other", "last_name": "Org", "role": "employee",
                "is_active": 1,
            },
        }
        self.unassigned = unassigned
        self.owner = None if unassigned else "op-a"
        self.history: list[tuple] = []
        self.updates: list[tuple] = []

    async def fetchrow(self, query, *params):
        if "FROM operators" in query:
            op = self.operators.get(params[0])
            return dict(op) if op else None
        return None

    async def execute(self, query, *params):
        normalized = " ".join(query.split())
        if "INSERT INTO relationship_ownership_history" in normalized:
            self.history.append(params)
            return "INSERT 0 1"
        if normalized.startswith("UPDATE agents SET owner_operator_id") or normalized.startswith(
            "UPDATE buyers SET assigned_representative_id"
        ):
            self.updates.append(params)
            conditional = (
                "owner_operator_id IS NULL" in normalized
                or "assigned_representative_id IS NULL" in normalized
            )
            if not conditional or self.unassigned:
                self.unassigned = False
                self.owner = params[0]
                return "UPDATE 1"
            return "UPDATE 0"
        return "UPDATE 0"


def test_migration_089_is_additive_and_covers_contract_surface():
    migration = importlib.import_module(
        "db.migrations.089_relationship_ownership_dialing_attribution"
    )
    sql = "\n".join(migration.get_migration_sql())
    assert migration.MIGRATION_VERSION == 89
    for fragment in [
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS owner_operator_id",
        "CREATE TABLE IF NOT EXISTS relationship_ownership_history",
        "CREATE TABLE IF NOT EXISTS contact_reservations",
        "uq_contact_reservations_active",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS assigned_by_operator_id",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS completed_by_operator_id",
        "CREATE TABLE IF NOT EXISTS event_assignment_history",
        "ALTER TABLE sms_conversations ADD COLUMN IF NOT EXISTS assigned_operator_id",
        "CREATE TABLE IF NOT EXISTS sms_conversation_assignment_history",
        "ALTER TABLE leads ADD COLUMN IF NOT EXISTS notes_updated_by_operator_id",
    ]:
        assert fragment in sql, f"missing migration fragment: {fragment}"
    # Never auto-assigns existing unowned agents/buyers in DDL.
    assert "UPDATE agents SET owner_operator_id" not in sql
    assert "UPDATE buyers SET assigned_representative_id" not in sql


def test_ownership_permission_matrix():
    # Employee can take an unassigned relationship.
    assert_can_change_ownership(
        actor_role="employee", actor_operator_id="op-b",
        current_owner_operator_id=None, new_owner_operator_id="op-b",
    )
    # Employee cannot reassign or remove another rep's ownership.
    with pytest.raises(OwnershipForbiddenError):
        assert_can_change_ownership(
            actor_role="employee", actor_operator_id="op-b",
            current_owner_operator_id="op-a", new_owner_operator_id="op-b",
        )
    with pytest.raises(OwnershipForbiddenError):
        assert_can_change_ownership(
            actor_role="employee", actor_operator_id="op-b",
            current_owner_operator_id="op-a", new_owner_operator_id=None,
        )
    # Manager can reassign inside scoped team, not outside it.
    assert_can_change_ownership(
        actor_role="manager", actor_operator_id="op-mgr",
        current_owner_operator_id="op-a", new_owner_operator_id="op-b",
        scoped_operator_ids=["op-mgr", "op-a", "op-b"],
    )
    with pytest.raises(OwnershipForbiddenError):
        assert_can_change_ownership(
            actor_role="manager", actor_operator_id="op-mgr",
            current_owner_operator_id="op-a", new_owner_operator_id="op-b",
            scoped_operator_ids=["op-mgr"],
        )
    # Admin unrestricted (cross-org validation happens in validate_owner_operator).
    assert_can_change_ownership(
        actor_role="admin", actor_operator_id="op-admin",
        current_owner_operator_id="op-a", new_owner_operator_id="op-other",
    )


def test_auto_assign_only_when_unassigned_and_records_history():
    async def run():
        db = FakeExecutor(unassigned=True)
        changed = await auto_assign_ownership_if_unassigned(
            db,
            entity_type=ENTITY_AGENT,
            entity_id="agent-1",
            organization_id="org-1",
            actor_operator_id="op-b",
            trigger_source="follow_up_created",
        )
        assert changed is True
        assert len(db.history) == 1
        row = db.history[0]
        # id, org, entity_type, entity_id, prev, new, actor, action, trigger, ts
        assert row[2] == "agent"
        assert row[4] is None
        assert row[5] == "op-b"
        assert row[6] == "op-b"
        assert row[7] == "auto_assigned"
        assert row[8] == "follow_up_created"

        # Second meaningful action never overwrites the existing owner.
        changed_again = await auto_assign_ownership_if_unassigned(
            db,
            entity_type=ENTITY_AGENT,
            entity_id="agent-1",
            organization_id="org-1",
            actor_operator_id="op-a",
            trigger_source="agent_nurture",
        )
        assert changed_again is False
        assert len(db.history) == 1

        # Invalid actor / missing actor does nothing.
        assert await auto_assign_ownership_if_unassigned(
            db, entity_type=ENTITY_AGENT, entity_id="agent-2",
            organization_id="org-1", actor_operator_id=None,
            trigger_source="x",
        ) is False
        assert await auto_assign_ownership_if_unassigned(
            db, entity_type=ENTITY_AGENT, entity_id="agent-2",
            organization_id="org-1", actor_operator_id="missing",
            trigger_source="x",
        ) is False

    _run(run())


def test_apply_ownership_change_rejects_cross_org_owner_and_handles_noop():
    async def run():
        db = FakeExecutor(unassigned=False)
        with pytest.raises(OwnershipTargetInvalidError):
            await apply_ownership_change(
                db,
                entity_type=ENTITY_BUYER,
                entity_id="buyer-1",
                organization_id="org-1",
                current_owner_operator_id="op-a",
                new_owner_operator_id="op-other",
                actor_operator_id="op-admin",
                actor_role="admin",
            )
        # Same owner -> changed False, no history rows.
        noop = await apply_ownership_change(
            db,
            entity_type=ENTITY_BUYER,
            entity_id="buyer-1",
            organization_id="org-1",
            current_owner_operator_id="op-a",
            new_owner_operator_id="op-a",
            actor_operator_id="op-a",
            actor_role="employee",
        )
        assert noop["changed"] is False
        assert db.history == []

        # Admin reassign writes one history entry with prev/new/actor.
        result = await apply_ownership_change(
            db,
            entity_type=ENTITY_BUYER,
            entity_id="buyer-1",
            organization_id="org-1",
            current_owner_operator_id="op-a",
            new_owner_operator_id="op-b",
            actor_operator_id="op-admin",
            actor_role="admin",
            trigger_source="manual",
            reason="Coverage reassignment",
        )
        assert result["changed"] is True
        assert len(db.history) == 1
        assert db.history[0][7] == "reassigned"
        assert db.history[0][6] == "op-admin"

    _run(run())
