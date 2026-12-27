"""
backend/db/demo_seed.py

Idempotent seeding for the tenant-isolated read-only demo account.

Runs on every startup (like seed_expense_items) so production deployments get
the demo tenant without a manual data load. Every row is scoped to
`core.demo.DEMO_ORG_ID` and carries obviously-fake fixture content
(`Demo Seller`, `Demo City`, 555-01xx phone numbers, example.com emails) so no
proprietary production data is ever visible to the demo account.

What is seeded:
- organizations row flag `is_demo = 1` + the `demo` operator (role=employee,
  all three dialer scopes, never receives inbound calls). Password comes from
  SEED_DEMO_PASSWORD; when unset and the account is created fresh, a random
  one-time password is generated and logged once.
- Demo-owned campaign lists (PROSPECT / AGENT / BUYER) so list views and the
  power dialer filters have clearly-labelled dummy queues.
- Two demo-only markets (Demo City TX / Sample Town TN) so GET /api/markets
  shows only sandbox markets to the demo organization.
- Demo agents, leads (spread across every kanban stage), buyers + buyer markets,
  upcoming follow-up events, call logs, SMS conversations/messages and
  message_logs for analytics, lead/agent status history for funnel analytics,
  and a couple of unread notifications.

Idempotency / freshness: fixture rows use deterministic UUIDs derived from
`_demo_id(kind, index)` and upsert on their primary key. Timestamps are
computed relative to "now" and refreshed on each startup for seeded rows so the
demo dashboard, calendar, and analytics always look alive; user edits the demo
visitor makes to fields/stages are preserved (only fixture timestamps and
soft-delete flags are reset). Never touches any non-demo organization row.
"""

from __future__ import annotations

import os
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import anyio
import asyncpg
import bcrypt

from core.demo import (
    DEMO_EMAIL,
    DEMO_ORG_ID,
    DEMO_ORG_NAME,
    DEMO_PASSWORD_ENV_VAR,
    DEMO_USERNAME,
)

_DEMO_NAMESPACE = uuid.UUID("7f3d2c1e-9b4a-4f6d-8e2a-1c3b5d7e9f01")

DEMO_LIST_HOT_PROSPECTS = "demo-prospect-hot-list"
DEMO_LIST_NURTURE_PROSPECTS = "demo-prospect-nurture-list"
DEMO_LIST_ACTIVE_AGENTS = "demo-agent-active-list"
DEMO_LIST_NURTURE_AGENTS = "demo-agent-nurture-list"
DEMO_LIST_ACTIVE_BUYERS = "demo-buyer-active-list"
DEMO_LIST_NURTURE_BUYERS = "demo-buyer-nurture-list"

DEMO_LISTS: tuple[tuple[str, str, str, int], ...] = (
    (DEMO_LIST_HOT_PROSPECTS, "Demo: Hot Prospects", "PROSPECT", 0),
    (DEMO_LIST_NURTURE_PROSPECTS, "Demo: Nurture", "PROSPECT", 0),
    (DEMO_LIST_ACTIVE_AGENTS, "Demo: Active Agents", "AGENT", 0),
    (DEMO_LIST_NURTURE_AGENTS, "Demo: Agent Nurture", "AGENT", 0),
    (DEMO_LIST_ACTIVE_BUYERS, "Demo: Active Buyers", "BUYER", 1),
    (DEMO_LIST_NURTURE_BUYERS, "Demo: Buyer Nurture", "BUYER", 1),
)

DEMO_MARKETS: tuple[tuple[str, str, int], ...] = (
    ("Demo City", "TX", 285000),
    ("Sample Town", "TN", 235000),
)

# (name, phone, email, status, city, state, brokerage, source, list_id)
DEMO_AGENTS: tuple[tuple[str, str, str, str, str, str, str, str, str], ...] = (
    ("Demo Agent One", "+1 (555) 010-1001", "demo.agent1@example.com", "Active", "Demo City", "TX", "Demo Realty Group", "Referral", DEMO_LIST_ACTIVE_AGENTS),
    ("Demo Agent Two", "+1 (555) 010-1002", "demo.agent2@example.com", "Nurture", "Sample Town", "TN", "Sample Brokerage", "Zillow", DEMO_LIST_NURTURE_AGENTS),
    ("Demo Agent Three", "+1 (555) 010-1003", "demo.agent3@example.com", "Active", "Demo City", "TX", "Demo Realty Group", "Agent Listing", DEMO_LIST_ACTIVE_AGENTS),
    ("Demo Agent Four", "+1 (555) 010-1004", "demo.agent4@example.com", "Nurture", "Sample Town", "TN", "Sample Brokerage", "Referral", DEMO_LIST_NURTURE_AGENTS),
    ("Demo Agent Five", "+1 (555) 010-1005", "demo.agent5@example.com", "Cold", "Demo City", "TX", "Demo Realty Group", "Website", DEMO_LIST_ACTIVE_AGENTS),
    ("Demo Agent Six", "+1 (555) 010-1006", "demo.agent6@example.com", "Active", "Sample Town", "TN", "Sample Brokerage", "Zillow", DEMO_LIST_ACTIVE_AGENTS),
    ("Demo Agent Seven", "+1 (555) 010-1007", "demo.agent7@example.com", "Cold", "Demo City", "TX", "Demo Realty Group", "Referral", DEMO_LIST_NURTURE_AGENTS),
    ("Demo Agent Eight", "+1 (555) 010-1008", "demo.agent8@example.com", "Nurture", "Sample Town", "TN", "Sample Brokerage", "Website", DEMO_LIST_NURTURE_AGENTS),
)

# (full_name, company, phone, email, buyer_type, availability, list_id, markets)
DEMO_BUYERS: tuple[tuple[str, str, str, str, str, str, str, tuple[tuple[str, str], ...]], ...] = (
    ("Demo Buyer One", "Demo Capital Partners", "+1 (555) 020-2001", "demo.buyer1@example.com", "buyer", "actively_buying", DEMO_LIST_ACTIVE_BUYERS, (("Demo City", "TX"), ("Sample Town", "TN"))),
    ("Demo Buyer Two", "Demo Capital Partners", "+1 (555) 020-2002", "demo.buyer2@example.com", "buyer", "actively_buying", DEMO_LIST_ACTIVE_BUYERS, (("Demo City", "TX"),)),
    ("Demo Buyer Three", "Sample Investments LLC", "+1 (555) 020-2003", "demo.buyer3@example.com", "buyer", "selectively_buying", DEMO_LIST_ACTIVE_BUYERS, (("Sample Town", "TN"),)),
    ("Demo Buyer Four", "Sample Investments LLC", "+1 (555) 020-2004", "demo.buyer4@example.com", "buyer", "actively_buying", DEMO_LIST_ACTIVE_BUYERS, (("Demo City", "TX"), ("Sample Town", "TN"))),
    ("Demo Buyer Five", "Demo Builders Group", "+1 (555) 020-2005", "demo.buyer5@example.com", "developer", "selectively_buying", DEMO_LIST_NURTURE_BUYERS, (("Demo City", "TX"),)),
    ("Demo Buyer Six", "Demo Builders Group", "+1 (555) 020-2006", "demo.buyer6@example.com", "developer", "actively_buying", DEMO_LIST_NURTURE_BUYERS, (("Sample Town", "TN"),)),
)

# idx -> (stage, agent_idx or None, list_id or None, lead_source)
LEAD_SPECS: dict[int, tuple[str, int | None, str | None, str]] = {
    1: ("Prospect", None, DEMO_LIST_HOT_PROSPECTS, "Zillow"),
    2: ("Prospect", None, DEMO_LIST_NURTURE_PROSPECTS, "Website"),
    3: ("Agent Listing", 1, None, "Agent Listing"),
    4: ("Ingested", None, DEMO_LIST_HOT_PROSPECTS, "Website"),
    5: ("Draft Sent", 2, None, "Zillow"),
    6: ("Draft Sent", 3, None, "Referral"),
    7: ("Offer Submitted", 4, DEMO_LIST_HOT_PROSPECTS, "Propwire"),
    8: ("Under Contract", 5, DEMO_LIST_HOT_PROSPECTS, "Referral"),
    9: ("Under Contract", None, DEMO_LIST_NURTURE_PROSPECTS, "Zillow"),
    10: ("Sent to Buyers", 6, None, "Agent Listing"),
    11: ("Sent to Buyers", None, None, "Facebook"),
    12: ("Prospect", None, DEMO_LIST_NURTURE_PROSPECTS, "Zillow"),
}

OFFER_TYPES = ("Cash", "Subject-To", "Seller Finance")
MOTIVATIONS = ("High", "Medium", "Low")


def _demo_id(kind: str, index: int) -> str:
    """Deterministic UUID for a demo fixture row."""
    return str(uuid.uuid5(_DEMO_NAMESPACE, f"{kind}:{index}"))


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _city_state(idx: int) -> tuple[str, str]:
    if idx % 2 == 0:
        return "Sample Town", "TN"
    return "Demo City", "TX"


def _lead_stage_times(idx: int, stage: str, created_at: datetime, now: datetime) -> dict[str, Any]:
    """Stage timestamps for a seeded lead (all <= now)."""
    times: dict[str, Any] = {
        "draft_sent_at": None,
        "offer_sent_at": None,
        "offer_submitted_at": None,
        "contract_signed_at": None,
        "verbal_offer_given_at": None,
    }
    if stage in ("Draft Sent", "Offer Submitted", "Under Contract", "Sent to Buyers"):
        times["draft_sent_at"] = _iso(created_at + timedelta(hours=6))
    if stage in ("Offer Submitted", "Under Contract", "Sent to Buyers"):
        times["offer_sent_at"] = _iso(created_at + timedelta(hours=12))
        times["offer_submitted_at"] = _iso(created_at + timedelta(hours=12))
    if stage in ("Under Contract", "Sent to Buyers"):
        times["contract_signed_at"] = _iso(created_at + timedelta(hours=18))
    # Make the dashboard's "today" buckets non-zero regardless of seed age.
    if idx == 7:
        times["offer_sent_at"] = _iso(now)
        times["offer_submitted_at"] = _iso(now)
    if idx == 8:
        times["contract_signed_at"] = _iso(now)
    if idx == 4:
        times["verbal_offer_given_at"] = _iso(created_at + timedelta(hours=2))
    return times


def _lead_history_steps(idx: int, stage: str) -> list[tuple[str | None, str]]:
    """Lead-stage-history transitions for a seeded lead."""
    if stage == "Prospect":
        return [(None, "Prospect")]
    if stage == "Agent Listing":
        return [(None, "Agent Listing")]
    steps: list[tuple[str | None, str]] = [(None, "Prospect"), ("Prospect", "Ingested")]
    if stage == "Ingested":
        return steps
    steps.append(("Ingested", "Draft Sent"))
    if stage == "Draft Sent":
        return steps
    steps.append(("Draft Sent", "Offer Submitted"))
    if stage == "Offer Submitted":
        return steps
    steps.append(("Offer Submitted", "Under Contract"))
    if stage == "Under Contract":
        return steps
    steps.append(("Under Contract", "Sent to Buyers"))
    return steps


async def _resolve_password(existing: dict | None) -> tuple[str | None, bool]:
    """Return (password_to_hash, was_generated)."""
    configured = (os.getenv(DEMO_PASSWORD_ENV_VAR) or "").strip()
    if existing is None:
        if configured:
            return configured, False
        generated = secrets.token_urlsafe(18)
        # Mirrors db.seed._resolve_seed_password (P0-5): bootstrap passwords
        # are never hardcoded in source; when no env var is configured, a
        # one-time random password is printed once for the operator to capture.
        print(
            f"SEED DEMO: {DEMO_PASSWORD_ENV_VAR} not set. Generated one-time "
            f"password for '{DEMO_USERNAME}': {generated} — capture it now and "
            "rotate it after first login."
        )
        return generated, True
    if not configured:
        return None, False
    current_hash = existing.get("password_hash") or ""
    if current_hash:
        try:
            matches = await anyio.to_thread.run_sync(
                bcrypt.checkpw, configured.encode("utf-8"), current_hash.encode("utf-8")
            )
            if matches:
                return None, False
        except ValueError:
            pass
    return configured, False


async def _hash_password(password: str) -> str:
    return await anyio.to_thread.run_sync(
        lambda: bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")
    )


async def seed_demo_tenant(db: asyncpg.Connection) -> None:
    """Seed the isolated demo organization and all its dummy fixtures.

    Idempotent: safe to run on every startup.
    """
    now = datetime.now(timezone.utc)
    now_iso = _iso(now)

    # ── Organization ────────────────────────────────────────────────────
    await db.execute(
        """
        INSERT INTO organizations (id, name, is_approved, is_demo, created_at)
        VALUES ($1, $2, 1, 1, $3)
        ON CONFLICT (id) DO UPDATE
        SET is_demo = 1, is_approved = 1
        """,
        DEMO_ORG_ID,
        DEMO_ORG_NAME,
        now_iso,
    )

    # ── Demo operator (role=employee, all scopes, no inbound calls) ─────
    existing_operator = await db.fetchrow(
        """
        SELECT id, password_hash FROM operators
        WHERE LOWER(username) = LOWER($1)
        """,
        DEMO_USERNAME,
    )
    password_to_set, _ = await _resolve_password(
        dict(existing_operator) if existing_operator else None
    )
    operator_id = (
        existing_operator["id"]
        if existing_operator
        else _demo_id("operator", 1)
    )
    if existing_operator:
        if password_to_set is not None:
            password_hash = await _hash_password(password_to_set)
            await db.execute(
                """
                UPDATE operators
                SET password_hash = $1, email = $2, first_name = $3, last_name = $4,
                    role = 'employee', organization_id = $5, is_active = 1,
                    prospect_dialer_access = 1, agent_dialer_access = 1,
                    buyer_dialer_access = 1, receives_inbound_calls = 0,
                    manager_id = NULL, deleted_at = NULL
                WHERE id = $6
                """,
                password_hash,
                DEMO_EMAIL,
                "Demo",
                "Account",
                DEMO_ORG_ID,
                operator_id,
            )
        else:
            await db.execute(
                """
                UPDATE operators
                SET email = $1, first_name = $2, last_name = $3,
                    role = 'employee', organization_id = $4, is_active = 1,
                    prospect_dialer_access = 1, agent_dialer_access = 1,
                    buyer_dialer_access = 1, receives_inbound_calls = 0,
                    manager_id = NULL, deleted_at = NULL
                WHERE id = $5
                """,
                DEMO_EMAIL,
                "Demo",
                "Account",
                DEMO_ORG_ID,
                operator_id,
            )
    else:
        assert password_to_set is not None
        password_hash = await _hash_password(password_to_set)
        await db.execute(
            """
            INSERT INTO operators (
                id, username, password_hash, created_at, deleted_at,
                email, first_name, last_name, role, organization_id, is_active,
                prospect_dialer_access, agent_dialer_access, buyer_dialer_access,
                receives_inbound_calls
            )
            VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, 'employee', $8, 1, 1, 1, 1, 0)
            """,
            operator_id,
            DEMO_USERNAME,
            password_hash,
            now_iso,
            DEMO_EMAIL,
            "Demo",
            "Account",
            DEMO_ORG_ID,
        )

    # ── Demo-owned campaign lists ───────────────────────────────────────
    list_created = _iso(now - timedelta(days=30))
    for list_id, name, list_type, is_buyer_list in DEMO_LISTS:
        await db.execute(
            """
            INSERT INTO campaign_lists
                (id, name, list_type, is_buyer_list, organization_id, created_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (id) DO NOTHING
            """,
            list_id,
            name,
            list_type,
            is_buyer_list,
            DEMO_ORG_ID,
            list_created,
        )

    # ── Demo markets (visible only to the demo org) ─────────────────────
    for idx, (city, state, median_price) in enumerate(DEMO_MARKETS, start=1):
        await db.execute(
            """
            INSERT INTO markets
                (id, city, state, median_price, is_active, created_at, updated_at,
                 platform_config, organization_id)
            VALUES ($1, $2, $3, $4, 1, $5, $5, NULL, $6)
            ON CONFLICT (id) DO UPDATE
            SET organization_id = EXCLUDED.organization_id,
                is_active = 1, updated_at = EXCLUDED.updated_at, deleted_at = NULL
            """,
            _demo_id("market", idx),
            city,
            state,
            median_price,
            now_iso,
            DEMO_ORG_ID,
        )

    # ── Demo agents ─────────────────────────────────────────────────────
    agent_ids: dict[int, str] = {}
    for idx, (
        full_name, phone, email, status, city, state, brokerage, source, list_id
    ) in enumerate(DEMO_AGENTS, start=1):
        agent_id = _demo_id("agent", idx)
        agent_ids[idx] = agent_id
        created = now - timedelta(days=20 - idx)
        await db.execute(
            """
            INSERT INTO agents (
                id, organization_id, full_name, phone, email, email_status,
                is_scraped, state_licensed, license_number, connection_status,
                last_contacted_at, created_at, updated_at, deleted_at, list_id,
                source, licensed_city, licensed_state, description,
                do_not_contact, no_answer_count, brokerage, phone_type
            )
            VALUES (
                $1, $2, $3, $4, $5, 'verified', 0, 1, $6, $7, $8, $9, $9, NULL,
                $10, $11, $12, $13, $14, 0, 0, $15, 'mobile'
            )
            ON CONFLICT (id) DO UPDATE
            SET organization_id = EXCLUDED.organization_id,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at,
                deleted_at = NULL
            """,
            agent_id,
            DEMO_ORG_ID,
            full_name,
            phone,
            email,
            f"DEMO-{state}-{idx:04d}",
            status,
            _iso(now - timedelta(days=(idx % 4) + 1)),
            _iso(created),
            list_id,
            source,
            city,
            state,
            "Sample demo agent profile — no real contact.",
            brokerage,
        )

        # Funnel audit trail: initial status plus one progression for some.
        steps: list[tuple[str | None, str, datetime]] = [
            (None, status, created)
        ]
        if idx in (2, 4, 7, 8):
            if status == "Nurture":
                steps = [
                    (None, "Cold", created),
                    ("Cold", "Nurture", created + timedelta(days=2)),
                ]
            elif status == "Active":
                steps = [
                    (None, "Cold", created),
                    ("Cold", "Nurture", created + timedelta(days=2)),
                    ("Nurture", "Active", created + timedelta(days=4)),
                ]
        for step_no, (from_status, to_status, changed_at) in enumerate(steps, start=1):
            await db.execute(
                """
                INSERT INTO agent_status_history
                    (id, agent_id, from_status, to_status, operator_id, changed_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (id) DO UPDATE
                SET changed_at = EXCLUDED.changed_at
                """,
                _demo_id("agent-history", idx * 10 + step_no),
                agent_id,
                from_status,
                to_status,
                DEMO_USERNAME,
                _iso(changed_at),
            )

    # ── Demo leads across every kanban stage ────────────────────────────
    lead_ids: dict[int, str] = {}
    lead_phones: dict[int, str] = {}
    lead_names: dict[int, str] = {}
    for idx in range(1, 13):
        stage, agent_idx, list_id, lead_source = LEAD_SPECS[idx]
        lead_id = _demo_id("lead", idx)
        lead_ids[idx] = lead_id
        city, state = _city_state(idx)
        owner_name = f"Demo Seller {idx}"
        owner_phone = f"+1 (555) 010-{1000 + idx:04d}"
        lead_phones[idx] = owner_phone
        lead_names[idx] = owner_name
        created = now - timedelta(days=14 - idx)
        price_cents = 14500000 + idx * 1250000
        repairs_cents = 1500000 + (idx % 4) * 500000
        times = _lead_stage_times(idx, stage, created, now)
        offer_price_cents = (
            price_cents - 2000000
            if stage in ("Offer Submitted", "Under Contract", "Sent to Buyers")
            else None
        )
        agent_id = agent_ids.get(agent_idx) if agent_idx else None
        await db.execute(
            """
            INSERT INTO leads (
                id, organization_id, source_url, address, city, state,
                listed_price, owner_name, owner_phone, owner_email,
                lead_source, kanban_stage, agent_id, list_id, beds, baths,
                sqft, year_built, dom, raw_description, notes,
                estimated_repairs, motivation_level, offer_type, offer_price,
                draft_sent_at, offer_sent_at, offer_submitted_at,
                contract_signed_at, verbal_offer_given_at, created_at, updated_at
            )
            VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10,
                $11, $12, $13, $14, $15, $16,
                $17, $18, $19, $20, $21,
                $22, $23, $24, $25,
                $26, $27, $28,
                $29, $30, $31, $31
            )
            ON CONFLICT (id) DO UPDATE
            SET organization_id = EXCLUDED.organization_id,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at,
                deleted_at = NULL
            """,
            lead_id,
            DEMO_ORG_ID,
            f"https://demo.example.com/listings/{idx}",
            f"{100 + idx} Demo Street, {city}, {state} 7870{idx % 10}",
            city,
            state,
            price_cents,
            owner_name,
            owner_phone,
            f"demo.seller{idx}@example.com",
            lead_source,
            stage,
            agent_id,
            list_id,
            3 + (idx % 3),
            2,
            1400 + idx * 75,
            1990 + (idx % 20),
            18 + idx,
            "Spacious demo property in need of cosmetic updates. Sample data only.",
            "Demo fixture lead — not a real property or seller.",
            repairs_cents,
            MOTIVATIONS[idx % 3],
            OFFER_TYPES[idx % 3] if stage in ("Offer Submitted", "Under Contract", "Sent to Buyers") else None,
            offer_price_cents,
            times["draft_sent_at"],
            times["offer_sent_at"],
            times["offer_submitted_at"],
            times["contract_signed_at"],
            times["verbal_offer_given_at"],
            _iso(created),
        )

        # Lead stage history (initial + seeded funnel transitions).
        history_steps = _lead_history_steps(idx, stage)
        for step_no, (from_stage, to_stage) in enumerate(history_steps, start=1):
            if to_stage == "Prospect":
                changed_at = created
            elif to_stage == "Agent Listing":
                changed_at = created
            elif to_stage == "Ingested":
                changed_at = created + timedelta(hours=3)
            elif to_stage == "Draft Sent":
                changed_at = created + timedelta(hours=6)
            elif to_stage == "Offer Submitted":
                if idx == 7:
                    changed_at = now
                else:
                    changed_at = created + timedelta(hours=12)
            elif to_stage == "Under Contract":
                changed_at = now if idx == 8 else created + timedelta(hours=18)
            else:  # Sent to Buyers
                changed_at = created + timedelta(hours=24)
            await db.execute(
                """
                INSERT INTO lead_stage_history
                    (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (id) DO UPDATE
                SET from_stage = EXCLUDED.from_stage,
                    to_stage = EXCLUDED.to_stage,
                    operator_id = EXCLUDED.operator_id,
                    changed_at = EXCLUDED.changed_at
                """,
                _demo_id("lead-history", idx * 10 + step_no),
                lead_id,
                from_stage,
                to_stage,
                DEMO_USERNAME,
                _iso(changed_at),
            )

    # ── Demo buyers + buyer markets ─────────────────────────────────────
    buyer_ids: dict[int, str] = {}
    buyer_phones: dict[int, str] = {}
    buyer_names: dict[int, str] = {}
    for idx, (
        full_name, company, phone, email, buyer_type, availability, list_id, markets
    ) in enumerate(DEMO_BUYERS, start=1):
        buyer_id = _demo_id("buyer", idx)
        buyer_ids[idx] = buyer_id
        buyer_phones[idx] = phone
        buyer_names[idx] = full_name
        created = now - timedelta(days=18 - idx)
        demo_relationship_status = (
            "Active" if list_id == DEMO_LIST_ACTIVE_BUYERS
            else "Nurture" if list_id == DEMO_LIST_NURTURE_BUYERS
            else "Cold"
        )
        await db.execute(
            """
            INSERT INTO buyers (
                id, organization_id, full_name, phone, email, source,
                created_at, updated_at, deleted_at, buyer_type, is_nationwide,
                email_subscribed, list_id, no_answer_count, last_contacted_at,
                notes, qualified_at, qualification_source, qualification_status,
                purchasing_availability, proof_of_funds_status, company_name,
                qualification_notes, relationship_status
            )
            VALUES (
                $1, $2, $3, $4, $5, 'manual',
                $6, $6, NULL, $7, $8,
                1, $9, 0, $10,
                $11, $12, 'manual', 'qualified',
                $13, 'unknown', $14,
                $15, $16
            )
            ON CONFLICT (id) DO UPDATE
            SET organization_id = EXCLUDED.organization_id,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at,
                deleted_at = NULL
            """,
            buyer_id,
            DEMO_ORG_ID,
            full_name,
            phone,
            email,
            _iso(created),
            buyer_type,
            1 if idx == 1 else 0,
            list_id,
            _iso(now - timedelta(days=(idx % 3) + 1)),
            "Demo fixture investor — sample data only.",
            _iso(created),
            availability,
            company,
            "Sample demo investor profile for qualification screens.",
            demo_relationship_status,
        )
        for market_idx, (city, state) in enumerate(markets, start=1):
            await db.execute(
                """
                INSERT INTO buyer_markets
                    (id, buyer_id, city, state, created_at, provenance)
                VALUES ($1, $2, $3, $4, $5, 'manual_confirmation')
                ON CONFLICT (id) DO NOTHING
                """,
                _demo_id("buyer-market", idx * 10 + market_idx),
                buyer_id,
                city,
                state,
                _iso(created),
            )

    # ── Demo follow-up events (always upcoming) ─────────────────────────
    event_specs: list[dict[str, Any]] = [
        {"kind": "lead", "id": lead_ids[1], "offset": timedelta(days=1), "status": "Pending", "notes": "Demo follow-up: confirm seller interest."},
        {"kind": "lead", "id": lead_ids[4], "offset": timedelta(days=2, hours=3), "status": "Pending", "notes": "Demo follow-up: review demo offer details."},
        {"kind": "agent", "id": agent_ids[1], "offset": timedelta(days=1, hours=5), "status": "Pending", "notes": "Demo follow-up: ask about demo listing inventory."},
        {"kind": "agent", "id": agent_ids[2], "offset": timedelta(days=3), "status": "Pending", "notes": "Demo follow-up: check in with demo agent."},
        {"kind": "agent", "id": agent_ids[3], "offset": timedelta(days=5), "status": "Pending", "notes": "Demo follow-up: discuss sample deal terms."},
        {"kind": "buyer", "id": buyer_ids[1], "offset": timedelta(days=1, hours=2), "status": "Pending", "notes": "Demo follow-up: share sample deal with buyer."},
        {"kind": "buyer", "id": buyer_ids[2], "offset": timedelta(days=4), "status": "Pending", "notes": "Demo follow-up: confirm demo buying criteria."},
        {"kind": "lead", "id": lead_ids[5], "offset": timedelta(days=-1), "status": "Completed", "notes": "Demo follow-up completed — sample notes."},
    ]
    for idx, spec in enumerate(event_specs, start=1):
        event_time = now + spec["offset"]
        await db.execute(
            """
            INSERT INTO events (
                id, lead_id, agent_id, buyer_id, event_time, outcome_notes,
                status, created_at, updated_at, operator_id, organization_id,
                assigned_operator_id, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9, $10, $11, NULL)
            ON CONFLICT (id) DO UPDATE
            SET event_time = EXCLUDED.event_time,
                status = EXCLUDED.status,
                updated_at = EXCLUDED.updated_at,
                deleted_at = NULL
            """,
            _demo_id("event", idx),
            spec["id"] if spec["kind"] == "lead" else None,
            spec["id"] if spec["kind"] == "agent" else None,
            spec["id"] if spec["kind"] == "buyer" else None,
            _iso(event_time),
            spec["notes"],
            spec["status"],
            now_iso,
            DEMO_USERNAME,
            DEMO_ORG_ID,
            operator_id,
        )

    # ── Demo call logs for analytics + detail call history ──────────────
    call_targets: list[tuple[str, str]] = []
    for idx in (1, 2, 4, 5, 6, 7, 8, 9, 10, 11):
        call_targets.append(("lead", lead_ids[idx]))
    for idx in (1, 2, 3, 4):
        call_targets.append(("agent", agent_ids[idx]))
    for idx in (1, 2, 3, 4):
        call_targets.append(("buyer", buyer_ids[idx]))
    for idx, (kind, entity_id) in enumerate(call_targets, start=1):
        if idx % 5 == 0:
            direction, disposition, duration = "inbound", "Answered", 245
        elif idx % 3 == 0:
            direction, disposition, duration = "outbound", "No Answer", 0
        elif idx % 4 == 0:
            direction, disposition, duration = "outbound", "Voicemail", 22
        else:
            direction, disposition, duration = "outbound", "Answered", 120 + idx * 9
        created = (
            now - timedelta(seconds=idx * 10)
            if idx <= 3
            else now - timedelta(hours=idx * 5)
        )
        await db.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, recording_sid, lead_id, agent_id, buyer_id,
                direction, duration, recording_url, disposition, created_at,
                operator_id
            )
            VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, NULL, $8, $9, $10)
            ON CONFLICT (id) DO UPDATE
            SET created_at = EXCLUDED.created_at,
                duration = EXCLUDED.duration,
                disposition = EXCLUDED.disposition,
                operator_id = EXCLUDED.operator_id
            """,
            _demo_id("call", idx),
            f"DEMO-CALL-{idx:04d}",
            entity_id if kind == "lead" else None,
            entity_id if kind == "agent" else None,
            entity_id if kind == "buyer" else None,
            direction,
            duration,
            disposition,
            _iso(created),
            DEMO_USERNAME,
        )

    # ── Demo SMS conversations/messages + analytics message_logs ────────
    sms_specs = [
        {
            "idx": 1,
            "entity_kind": "prospect",
            "entity_id": lead_ids[4],
            "contact_phone": lead_phones[4],
            "contact_name": lead_names[4],
            "messages": [
                ("inbound", "Hi, is this about my demo property?", "delivered", now - timedelta(hours=2)),
                ("outbound", "Hi Demo Seller 4, yes — we would love to make a cash offer on 104 Demo Street.", "delivered", now - timedelta(minutes=110)),
                ("inbound", "Great, please send the details.", "delivered", now - timedelta(minutes=95)),
            ],
        },
        {
            "idx": 2,
            "entity_kind": "agent",
            "entity_id": agent_ids[1],
            "contact_phone": DEMO_AGENTS[0][1],
            "contact_name": DEMO_AGENTS[0][0],
            "messages": [
                ("outbound", "Hi Demo Agent One, do you have off-market demo listings available?", "delivered", now - timedelta(days=1, hours=3)),
                ("inbound", "Hi! Yes, I have a couple of sample listings to share.", "delivered", now - timedelta(days=1, hours=2)),
            ],
        },
        {
            "idx": 3,
            "entity_kind": "buyer",
            "entity_id": buyer_ids[1],
            "contact_phone": buyer_phones[1],
            "contact_name": buyer_names[1],
            "messages": [
                ("outbound", "Demo Buyer One, we have a sample demo deal in Demo City, TX.", "delivered", now - timedelta(days=2, hours=1)),
                ("inbound", "Interested — please send the sample numbers.", "delivered", now - timedelta(days=2)),
            ],
        },
    ]
    for spec in sms_specs:
        conv_id = _demo_id("sms-conversation", spec["idx"])
        created = spec["messages"][0][3] - timedelta(hours=1)
        last_message_at = spec["messages"][-1][3]
        await db.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                contact_name, status, last_message_at, created_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 'open', $7, $8, NULL)
            ON CONFLICT (id) DO UPDATE
            SET organization_id = EXCLUDED.organization_id,
                last_message_at = EXCLUDED.last_message_at,
                created_at = EXCLUDED.created_at,
                deleted_at = NULL
            """,
            conv_id,
            DEMO_ORG_ID,
            spec["entity_kind"],
            spec["entity_id"],
            spec["contact_phone"],
            spec["contact_name"],
            _iso(last_message_at),
            _iso(created),
        )
        for msg_idx, (direction, body, status, sent_at) in enumerate(
            spec["messages"], start=1
        ):
            message_id = _demo_id("sms-message", spec["idx"] * 10 + msg_idx)
            message_sid = f"DEMO-SMS-{spec['idx']:02d}-{msg_idx:02d}"
            await db.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status, message_sid,
                    operator_id, created_at, num_media, is_batch
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 0)
                ON CONFLICT (id) DO UPDATE
                SET body = EXCLUDED.body,
                    status = EXCLUDED.status,
                    created_at = EXCLUDED.created_at
                """,
                message_id,
                conv_id,
                direction,
                body,
                status,
                message_sid,
                DEMO_USERNAME if direction == "outbound" else None,
                _iso(sent_at),
            )
            if spec["entity_kind"] == "prospect" and direction == "outbound":
                await db.execute(
                    """
                    INSERT INTO message_logs (
                        id, lead_id, channel, template_key, message_sid,
                        status, operator_id, created_at
                    )
                    VALUES ($1, $2, 'sms', NULL, $3, 'delivered', $4, $5)
                    ON CONFLICT (id) DO UPDATE
                    SET created_at = EXCLUDED.created_at,
                        status = EXCLUDED.status,
                        operator_id = EXCLUDED.operator_id
                    """,
                    _demo_id("message-log", spec["idx"] * 10 + msg_idx),
                    spec["entity_id"],
                    message_sid,
                    DEMO_USERNAME,
                    _iso(sent_at),
                )

    # ── Demo notifications ──────────────────────────────────────────────
    for idx, (title, body, link, lead_id) in enumerate(
        [
            (
                "Follow-up due: Demo Seller 1",
                "Your demo follow-up for 101 Demo Street is coming up.",
                "/calendar",
                lead_ids[1],
            ),
            (
                "New inbound demo lead",
                "Demo Seller 4 submitted a sample lead from the demo website.",
                f"/leads/{lead_ids[4]}",
                lead_ids[4],
            ),
        ],
        start=1,
    ):
        await db.execute(
            """
            INSERT INTO notifications (
                id, organization_id, recipient_operator_id, event_type, title,
                body, entity_type, entity_id, link, dedupe_key, read_at,
                created_at, deleted_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 'lead', $7, $8, $9, NULL, $10, NULL)
            ON CONFLICT (id) DO UPDATE
            SET created_at = EXCLUDED.created_at,
                read_at = NULL,
                deleted_at = NULL
            """,
            _demo_id("notification", idx),
            DEMO_ORG_ID,
            operator_id,
            "followup.due" if idx == 1 else "lead.ingested",
            title,
            body,
            lead_id,
            link,
            f"demo:notification:{idx}",
            _iso(now - timedelta(minutes=idx * 15)),
        )
