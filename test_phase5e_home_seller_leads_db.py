"""Phase 5E.3 Operational Home personal-seller lead projection regressions.

Verifies the canonical acquisition ownership scope (explicit opportunity
ownership, direct-to-seller fallback, no relationship-owner promotion, and
durable reassignment suppression) with seller/buyer mixing and multiple
representatives. Also verifies managers/administrators only receive their own
personal records unless they opt into a broader global Leads view.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
from fastapi import FastAPI

from core.deps import get_current_user
from leads.router import router as leads_router
from test_phase2_communication_db import Fixture, _connect
from test_phase5e_workspaces_db import _live_user


def _ts(minutes_ago: int) -> str:
    return (
        datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    ).isoformat()


async def _get_leads(
    conn,
    current_user: dict[str, Any],
    query: str = "",
) -> dict[str, Any]:
    app = FastAPI()
    app.state.db = conn
    app.include_router(leads_router)
    app.dependency_overrides[get_current_user] = lambda: current_user
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.get(f"/api/leads{query}")
    assert response.status_code == 200, response.text
    return response.json()


async def _configure_lead(
    conn,
    lead_id: str,
    *,
    created_at: str,
    buyer_intent: int = 0,
    opportunity_owner: str | None = None,
    assigned_representative: str | None = None,
    agent_id: str | None = None,
    reassignment_required: int = 0,
    deleted_at: str | None = None,
) -> None:
    await conn.execute(
        """
        UPDATE leads
        SET created_at = $2,
            buyer_intent = $3,
            opportunity_owner_operator_id = $4,
            assigned_representative_id = $5,
            agent_id = $6,
            opportunity_reassignment_required = $7,
            deleted_at = $8
        WHERE id = $1
        """,
        lead_id,
        created_at,
        buyer_intent,
        opportunity_owner,
        assigned_representative,
        agent_id,
        reassignment_required,
        deleted_at,
    )


def test_personal_seller_projection_mixed_intent_multi_rep_and_pagination():
    async def run():
        conn = await _connect()
        fx = await Fixture(conn).setup()
        try:
            rep_a = fx.operator_ids["rep-a"]
            rep_b = fx.operator_ids["rep-b"]
            mgr = fx.operator_ids["mgr"]
            admin = fx.operator_ids["admin"]
            agent_a = await fx.add_agent("seller-home-agent", owner=rep_a)

            explicit_a = await fx.add_lead("explicit-a")
            fallback_a = await fx.add_lead("fallback-a")
            buyer_a = await fx.add_lead("buyer-a")
            agent_rel_only_a = await fx.add_lead("agent-rel-a", agent_id=agent_a)
            assigned_a_owned_b = await fx.add_lead("assigned-a-owned-b")
            reassignment_blocked_a = await fx.add_lead("reassign-a")
            owned_b = await fx.add_lead("owned-b")
            unowned = await fx.add_lead("unowned")
            owned_mgr = await fx.add_lead("owned-mgr")
            owned_admin = await fx.add_lead("owned-admin")
            explicit_agent_associated = await fx.add_lead("explicit-agent-a")
            deleted_a = await fx.add_lead("deleted-a")

            await _configure_lead(
                conn, explicit_a, created_at=_ts(1),
                opportunity_owner=rep_a, assigned_representative=rep_a,
            )
            await _configure_lead(
                conn, fallback_a, created_at=_ts(2),
                assigned_representative=rep_a,
            )
            await _configure_lead(
                conn, buyer_a, created_at=_ts(3), buyer_intent=1,
                opportunity_owner=rep_a, assigned_representative=rep_a,
            )
            await _configure_lead(
                conn, agent_rel_only_a, created_at=_ts(4),
                assigned_representative=rep_a, agent_id=agent_a,
            )
            await _configure_lead(
                conn, assigned_a_owned_b, created_at=_ts(5),
                opportunity_owner=rep_b, assigned_representative=rep_a,
            )
            await _configure_lead(
                conn, reassignment_blocked_a, created_at=_ts(6),
                assigned_representative=rep_a, reassignment_required=1,
            )
            await _configure_lead(
                conn, owned_b, created_at=_ts(7),
                opportunity_owner=rep_b, assigned_representative=rep_b,
            )
            await _configure_lead(conn, unowned, created_at=_ts(8))
            await _configure_lead(
                conn, owned_mgr, created_at=_ts(9),
                opportunity_owner=mgr, assigned_representative=mgr,
            )
            await _configure_lead(
                conn, owned_admin, created_at=_ts(10),
                opportunity_owner=admin, assigned_representative=admin,
            )
            # Agent-associated opportunity with an explicit opportunity owner
            # belongs to the Direct-to-Agent track, never the Direct-to-Seller
            # personal seller projection.
            await _configure_lead(
                conn, explicit_agent_associated, created_at=_ts(11),
                opportunity_owner=rep_a, assigned_representative=rep_a,
                agent_id=agent_a,
            )
            await _configure_lead(
                conn, deleted_a, created_at=_ts(12),
                opportunity_owner=rep_a, assigned_representative=rep_a,
                deleted_at=_ts(13),
            )

            rep_a_user = await _live_user(conn, rep_a)
            rep_b_user = await _live_user(conn, rep_b)
            mgr_user = await _live_user(conn, mgr)
            admin_user = await _live_user(conn, admin)

            rep_a_page = await _get_leads(
                conn,
                rep_a_user,
                "?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=5",
            )
            assert [item["id"] for item in rep_a_page["items"]] == [
                explicit_a,
                fallback_a,
            ]
            assert rep_a_page["total"] == 2
            assert rep_a_page["pages"] == 1

            # Filtering happens before pagination/counts: page size 1 still
            # reports the full filtered total and consistent pages.
            first_page = await _get_leads(
                conn,
                rep_a_user,
                "?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=1&page=1",
            )
            assert [item["id"] for item in first_page["items"]] == [explicit_a]
            assert first_page["total"] == 2
            assert first_page["pages"] == 2
            second_page = await _get_leads(
                conn,
                rep_a_user,
                "?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=1&page=2",
            )
            assert [item["id"] for item in second_page["items"]] == [fallback_a]
            assert second_page["total"] == 2

            rep_b_page = await _get_leads(
                conn,
                rep_b_user,
                "?personal_seller=true&sort_by=created_at&sort_dir=desc&per_page=5",
            )
            assert [item["id"] for item in rep_b_page["items"]] == [
                assigned_a_owned_b,
                owned_b,
            ]
            assert rep_b_page["total"] == 2

            # Managers and administrators get only their own personal seller
            # activity through the home projection, not the whole org book.
            mgr_page = await _get_leads(
                conn, mgr_user, "?personal_seller=true&sort_by=created_at&sort_dir=desc",
            )
            assert [item["id"] for item in mgr_page["items"]] == [owned_mgr]
            assert mgr_page["total"] == 1
            admin_page = await _get_leads(
                conn, admin_user, "?personal_seller=true&sort_by=created_at&sort_dir=desc",
            )
            assert [item["id"] for item in admin_page["items"]] == [owned_admin]
            assert admin_page["total"] == 1

            # The existing global Leads endpoint scope is unchanged (still
            # returns all non-deleted org leads including buyer-intent rows).
            global_page = await _get_leads(
                conn, rep_a_user, "?sort_by=created_at&sort_dir=desc&per_page=100",
            )
            returned_ids = {item["id"] for item in global_page["items"]}
            assert explicit_a in returned_ids
            assert buyer_a in returned_ids
            assert explicit_agent_associated in returned_ids
            assert owned_b in returned_ids
            assert unowned in returned_ids
            assert deleted_a not in returned_ids
            assert global_page["total"] == 11

            # Explicit opportunity-owner filtering on the global directory
            # retains its original explicit-ownership semantics (agent-linked
            # rows and buyer-intent rows included).
            global_mine = await _get_leads(
                conn,
                rep_a_user,
                "?opportunity_owner=mine&sort_by=created_at&sort_dir=desc&per_page=100",
            )
            assert {item["id"] for item in global_mine["items"]} == {
                explicit_a,
                buyer_a,
                explicit_agent_associated,
            }
        finally:
            await fx.cleanup()

    asyncio.run(run())
