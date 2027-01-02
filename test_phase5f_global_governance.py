"""
backend/test_phase5f_global_governance.py

Unit regressions for Phase 5F.1B.3:
- Protected suppression provenance policy allowlist/fail-closed behavior.
- Live system-owner/delegated authority evaluation fail-closed rules.
- /auth/me derived capabilities and absence of HTTP owner-designation routes.
- Controlled provisioning script confirmation guard.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path

from communications.suppression_policy import classify_suppression_revocation
from governance.authority import (
    governance_capabilities,
    resolve_actor_global_authority,
)

os.environ.setdefault("SECRET_KEY", "test-secret-key-for-pytest-only")
os.environ.setdefault("ALGORITHM", "HS256")


class AuthorityFakeDB:
    def __init__(self):
        self.operators: dict[str, dict] = {}
        self.owners: dict[str, str] = {}
        self.grants: dict[str, dict] = {}

    @staticmethod
    def _q(query: str) -> str:
        return " ".join(query.split())

    async def fetchrow(self, query, *params):
        q = self._q(query)
        if "FROM operators o" in q and "LEFT JOIN organizations org" in q:
            return self.operators.get(str(params[0]))
        if "FROM system_owner_designations" in q:
            if "WHERE id = $1" in q:
                designation_id = str(params[0])
                op_id = str(params[1])
                if self.owners.get(op_id) == designation_id:
                    return {"id": designation_id}
                return None
            op_id = str(params[0])
            if op_id in self.owners:
                return {"id": self.owners[op_id]}
            return None
        if "FROM global_suppression_grants" in q:
            op_id = str(params[0])
            return self.grants.get(op_id)
        return None

    async def fetchval(self, query, *params):
        return None


def _eligible_ctx(op_id: str, username: str, **overrides) -> dict:
    ctx = {
        "id": op_id,
        "username": username,
        "role": "employee",
        "organization_id": "org-1",
        "is_active": 1,
        "deleted_at": None,
        "training_required": 0,
        "training_qualified_at": None,
        "training_requalification_required": 0,
        "organization_exists_id": "org-1",
        "organization_is_approved": 1,
        "organization_is_demo": 0,
    }
    ctx.update(overrides)
    return ctx


def test_protected_suppression_policy_allowlist_and_fail_closed():
    allowed = classify_suppression_revocation({
        "source": "admin_manual", "reason": "administrative cleanup",
    })
    assert allowed.allowed is True
    assert allowed.category == "administrative_manual"

    for source in (
        "sms_inbound",
        "twilio_inbound",
        "email_unsubscribe",
        "email_unsubscribes",
        "email_unsubscribes_backfill",
        "sms_conversations_backfill",
        "legacy_backfill",
        "manual_dnc",
        "phase2d_call_outcome",
        "phone_request",
        "mystery_source",
        "",
        None,
    ):
        decision = classify_suppression_revocation({"source": source, "reason": "cleanup"})
        assert decision.allowed is False, source

    for reason in (
        "recipient requested opt-out",
        "do_not_contact",
        "manual_dnc",
        "sms STOP",
        "email_unsubscribe",
        "requested",
        "consent withdrawn",
        "",
    ):
        decision = classify_suppression_revocation({"source": "admin_manual", "reason": reason})
        assert decision.allowed is False, reason


def test_live_owner_and_delegate_authority_fail_closed():
    async def run():
        db = AuthorityFakeDB()
        db.operators["op-owner"] = _eligible_ctx("op-owner", "owner")
        db.operators["op-delegate"] = _eligible_ctx("op-delegate", "delegate")
        db.owners["op-owner"] = "des-1"
        db.grants["op-delegate"] = {
            "id": "grant-1",
            "granted_by_operator_id": "op-owner",
            "granted_by_designation_id": "des-1",
        }
        actor_owner = {"operator_id": "op-owner", "username": "owner"}
        actor_delegate = {"operator_id": "op-delegate", "username": "delegate"}

        owner_auth = await resolve_actor_global_authority(db, actor_owner)
        assert owner_auth is not None and owner_auth.kind == "owner"
        delegate_auth = await resolve_actor_global_authority(db, actor_delegate)
        assert delegate_auth is not None and delegate_auth.kind == "delegate"
        assert delegate_auth.grant_id == "grant-1"

        # Default denied for unknown actor / missing grant.
        assert await resolve_actor_global_authority(db, {"operator_id": "op-none"}) is None
        assert await resolve_actor_global_authority(db, None) is None

        # Training-context / demo identity claims fail closed even with a row.
        assert await resolve_actor_global_authority(
            db, {**actor_owner, "is_training_context": True}
        ) is None
        assert await resolve_actor_global_authority(
            db, {**actor_owner, "is_demo": True}
        ) is None

        # Every live ineligibility condition fails closed.
        for overrides in (
            {"is_active": 0},
            {"deleted_at": "2026-01-01T00:00:00Z"},
            {"organization_is_approved": 0},
            {"organization_is_demo": 1},
            {"organization_id": "training-sandbox-1", "organization_exists_id": "training-sandbox-1"},
            {"training_required": 1, "training_qualified_at": None},
            {"training_required": 1, "training_qualified_at": "x", "training_requalification_required": 1},
        ):
            db.operators["op-owner"] = _eligible_ctx("op-owner", "owner", **overrides)
            assert await resolve_actor_global_authority(db, actor_owner) is None, overrides
        db.operators["op-owner"] = _eligible_ctx("op-owner", "owner")

        # Delegation is ineffective immediately when the granting owner loses
        # active owner authority (removal, deactivation, etc.).
        del db.owners["op-owner"]
        assert await resolve_actor_global_authority(db, actor_delegate) is None
        # Re-designating the same operator (new designation id) must not
        # revive grants bound to the prior designation.
        db.owners["op-owner"] = "des-2"
        assert await resolve_actor_global_authority(db, actor_delegate) is None
        db.owners["op-owner"] = "des-1"

        # Revoked grant is ineffective immediately.
        db.grants["op-delegate"]["revoked_at"] = "x"
        # Fake returns grant regardless of where clause, so emulate active-only.
        db.grants.pop("op-delegate")
        assert await resolve_actor_global_authority(db, actor_delegate) is None

        caps = await governance_capabilities(
            db,
            {
                "id": "op-owner",
                "username": "owner",
                "organization_id": "org-1",
                "organization_is_approved": 1,
                "organization_is_demo": 0,
                "is_active": 1,
                "training_required": 0,
                "training_qualified_at": None,
                "training_requalification_required": 0,
            },
        )
        assert caps == {"is_system_owner": True, "can_manage_global_suppressions": True}

        demo_caps = await governance_capabilities(
            db,
            {
                "id": "op-owner",
                "username": "owner",
                "organization_id": "demo",
                "organization_is_approved": 1,
                "organization_is_demo": 1,
                "is_active": 1,
            },
        )
        assert demo_caps == {
            "is_system_owner": False,
            "can_manage_global_suppressions": False,
        }

    asyncio.run(run())


def test_owner_designation_is_not_an_http_endpoint():
    from main import app

    paths = app.openapi()["paths"]
    assert not any(
        path.startswith("/api/governance")
        and "owner" in path.lower()
        and "post" in {method.lower() for method in methods}
        for path, methods in paths.items()
    )
    assert "/api/governance/owners" in paths
    assert "/api/governance/global-suppression-grants" in paths
    assert "/api/governance/audit" in paths


def test_provisioning_script_requires_explicit_confirmation():
    backend_dir = Path(__file__).resolve().parent
    proc = subprocess.run(
        [
            sys.executable,
            str(backend_dir / "scripts" / "system_owners.py"),
            "designate",
            "--operator-id", "op-1",
            "--actor", "test-actor",
            "--reason", "test reason",
        ],
        cwd=str(backend_dir),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode != 0
    assert "--confirm" in (proc.stderr + proc.stdout)
