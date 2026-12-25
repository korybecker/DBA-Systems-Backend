"""
backend/db/training_seed.py

Isolated per-employee training sandbox for DBA Academy.

Each employee gets a deterministic sandbox organization id
(`training-sandbox-{operator_id}`) with its own dummy campaign lists, agents,
leads, markets and follow-up events. Production organization data is never
touched; resetting a sandbox only deletes rows belonging to that employee's
sandbox organization / deterministic fixture ids.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

from academy.constants import (
    SANDBOX_AGENT_LIST_KEY,
    SANDBOX_AGENT_NURTURE_LIST_KEY,
    SANDBOX_AGENTS,
    SANDBOX_PROSPECT_LIST_KEY,
)
from core.training import training_org_id

_NAMESPACE = uuid.UUID("7c9e6a9a-4a2b-4d5e-9f11-0e6f5c2b7a10")


def sandbox_entity_id(operator_id: str, kind: str, key: str) -> str:
    return str(uuid.uuid5(_NAMESPACE, f"training:{operator_id}:{kind}:{key}"))


def sandbox_list_id(operator_id: str, key: str) -> str:
    return sandbox_entity_id(operator_id, "list", key)


def sandbox_agent_id(operator_id: str, key: str) -> str:
    return sandbox_entity_id(operator_id, "agent", key)


def sandbox_lead_id(operator_id: str, key: str) -> str:
    return sandbox_entity_id(operator_id, "lead", key)


SANDBOX_LISTS: tuple[tuple[str, str, str], ...] = (
    (SANDBOX_AGENT_LIST_KEY, "Training: Agent Outreach", "AGENT"),
    (SANDBOX_AGENT_NURTURE_LIST_KEY, "Training: Agent Nurture", "AGENT"),
    (SANDBOX_PROSPECT_LIST_KEY, "Training: Prospect Outreach", "PROSPECT"),
)

SANDBOX_LEADS: tuple[dict, ...] = (
    {
        "key": "seller_jordan",
        "address": "101 Training Lane, Austin, TX 78701",
        "city": "Austin",
        "state": "TX",
        "owner_name": "Training Seller (Jordan)",
        "owner_phone": "+15550102001",
    },
    {
        "key": "seller_casey",
        "address": "202 Practice Street, Austin, TX 78702",
        "city": "Austin",
        "state": "TX",
        "owner_name": "Training Seller (Casey)",
        "owner_phone": "+15550102002",
    },
)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _list_key_for_id(operator_id: str, list_id: str | None) -> str | None:
    if not list_id:
        return None
    for key, _name, _type in SANDBOX_LISTS:
        if sandbox_list_id(operator_id, key) == list_id:
            return key
    return None


async def _insert_org(db, sandbox_org: str, now: str) -> None:
    await db.execute(
        """
        INSERT INTO organizations (id, name, is_approved, is_demo, created_at)
        VALUES ($1, 'DBA Academy Training Sandbox', 1, 0, $2)
        ON CONFLICT (id) DO NOTHING
        """,
        sandbox_org,
        now,
    )


async def _seed_fixture_rows(db, operator_id: str, sandbox_org: str) -> None:
    now = datetime.now(timezone.utc)
    now_iso = _iso(now)

    for idx, (key, name, list_type) in enumerate(SANDBOX_LISTS):
        await db.execute(
            """
            INSERT INTO campaign_lists
                (id, name, list_type, is_buyer_list, organization_id, created_at)
            VALUES ($1, $2, $3, 0, $4, $5)
            ON CONFLICT (id) DO NOTHING
            """,
            sandbox_list_id(operator_id, key),
            name,
            list_type,
            sandbox_org,
            _iso(now - timedelta(days=10) + timedelta(seconds=idx)),
        )

    for idx, agent in enumerate(SANDBOX_AGENTS):
        created = now - timedelta(days=5) + timedelta(minutes=idx)
        await db.execute(
            """
            INSERT INTO agents (
                id, organization_id, full_name, phone, email, email_status,
                is_scraped, state_licensed, license_number, connection_status,
                last_contacted_at, created_at, updated_at, deleted_at, list_id,
                source, description, do_not_contact, no_answer_count, brokerage,
                phone_type
            )
            VALUES (
                $1, $2, $3, $4, NULL, 'unknown',
                0, 0, NULL, 'Cold',
                NULL, $5, $5, NULL, $6,
                'manual', NULL, 0, 0, $7,
                'mobile'
            )
            ON CONFLICT (id) DO NOTHING
            """,
            sandbox_agent_id(operator_id, agent["key"]),
            sandbox_org,
            agent["full_name"],
            agent["phone"],
            _iso(created),
            sandbox_list_id(operator_id, agent["list_key"]),
            agent["brokerage"],
        )

    for idx, lead in enumerate(SANDBOX_LEADS):
        created = now - timedelta(days=4) + timedelta(minutes=idx)
        await db.execute(
            """
            INSERT INTO leads (
                id, organization_id, address, city, state, listed_price,
                owner_name, owner_phone, lead_source, kanban_stage, list_id,
                created_at, updated_at
            )
            VALUES (
                $1, $2, $3, $4, $5, 25000000,
                $6, $7, 'Training', 'Prospect', $8,
                $9, $9
            )
            ON CONFLICT (id) DO NOTHING
            """,
            sandbox_lead_id(operator_id, lead["key"]),
            sandbox_org,
            lead["address"],
            lead["city"],
            lead["state"],
            lead["owner_name"],
            lead["owner_phone"],
            sandbox_list_id(operator_id, SANDBOX_PROSPECT_LIST_KEY),
            _iso(created),
        )

    await db.execute(
        """
        INSERT INTO markets (
            id, city, state, median_price, is_active, created_at, updated_at,
            platform_config, organization_id
        )
        VALUES ($1, 'Austin', 'TX', 35000000, 1, $2, $2, NULL, $3)
        ON CONFLICT (id) DO NOTHING
        """,
        sandbox_entity_id(operator_id, "market", "austin_tx"),
        now_iso,
        sandbox_org,
    )


async def ensure_training_environment(
    db,
    operator_id: str,
    organization_id: str,
) -> dict:
    """Return (creating if needed) the operator's isolated training sandbox."""
    existing = await db.fetchrow(
        """
        SELECT operator_id, organization_id, sandbox_organization_id, state,
               initialized_at, reset_at, created_at
        FROM academy_training_environments
        WHERE operator_id = $1
        """,
        operator_id,
    )
    if existing:
        env = dict(existing)
        env["state"] = _parse_state(env.get("state"))
        return env

    sandbox_org = training_org_id(operator_id)
    now = datetime.now(timezone.utc).isoformat()
    await _insert_org(db, sandbox_org, now)
    await _seed_fixture_rows(db, operator_id, sandbox_org)
    await db.execute(
        """
        INSERT INTO academy_training_environments (
            operator_id, organization_id, sandbox_organization_id, state,
            initialized_at, reset_at, created_at
        )
        VALUES ($1, $2, $3, '{}', $4, NULL, $4)
        ON CONFLICT (operator_id) DO NOTHING
        """,
        operator_id,
        organization_id,
        sandbox_org,
        now,
    )
    row = await db.fetchrow(
        """
        SELECT operator_id, organization_id, sandbox_organization_id, state,
               initialized_at, reset_at, created_at
        FROM academy_training_environments
        WHERE operator_id = $1
        """,
        operator_id,
    )
    env = dict(row)
    env["state"] = _parse_state(env.get("state"))
    return env


async def reset_training_environment(
    db,
    operator_id: str,
    organization_id: str,
) -> dict:
    """Restore one employee's sandbox to its pristine dummy data."""
    sandbox_org = training_org_id(operator_id)
    now = datetime.now(timezone.utc).isoformat()

    list_ids = [sandbox_list_id(operator_id, key) for key, _n, _t in SANDBOX_LISTS]
    agent_ids = [sandbox_agent_id(operator_id, a["key"]) for a in SANDBOX_AGENTS]
    lead_ids = [sandbox_lead_id(operator_id, lead["key"]) for lead in SANDBOX_LEADS]
    market_id = sandbox_entity_id(operator_id, "market", "austin_tx")

    # Events owned by the sandbox (agent/lead follow-ups created during
    # exercises). Delete by org OR owner ids for safety.
    await db.execute(
        """
        DELETE FROM events
        WHERE organization_id = $1
           OR agent_id = ANY($2::TEXT[])
           OR lead_id = ANY($3::TEXT[])
        """,
        sandbox_org,
        agent_ids,
        lead_ids,
    )
    await db.execute(
        "DELETE FROM call_logs WHERE agent_id = ANY($1::TEXT[]) OR lead_id = ANY($2::TEXT[])",
        agent_ids,
        lead_ids,
    )
    await db.execute(
        "DELETE FROM agents WHERE organization_id = $1 OR id = ANY($2::TEXT[])",
        sandbox_org,
        agent_ids,
    )
    await db.execute(
        "DELETE FROM leads WHERE organization_id = $1 OR id = ANY($2::TEXT[])",
        sandbox_org,
        lead_ids,
    )
    await db.execute(
        "DELETE FROM campaign_lists WHERE organization_id = $1 OR id = ANY($2::TEXT[])",
        sandbox_org,
        list_ids,
    )
    await db.execute(
        "DELETE FROM markets WHERE organization_id = $1 OR id = $2",
        sandbox_org,
        market_id,
    )
    await db.execute(
        "DELETE FROM academy_action_log WHERE operator_id = $1",
        operator_id,
    )

    await _insert_org(db, sandbox_org, now)
    await _seed_fixture_rows(db, operator_id, sandbox_org)

    existing = await db.fetchrow(
        "SELECT operator_id FROM academy_training_environments WHERE operator_id = $1",
        operator_id,
    )
    if existing:
        await db.execute(
            """
            UPDATE academy_training_environments
            SET state = '{}', reset_at = $2
            WHERE operator_id = $1
            """,
            operator_id,
            now,
        )
    else:
        await db.execute(
            """
            INSERT INTO academy_training_environments (
                operator_id, organization_id, sandbox_organization_id, state,
                initialized_at, reset_at, created_at
            )
            VALUES ($1, $2, $3, '{}', $4, $4, $4)
            """,
            operator_id,
            organization_id,
            sandbox_org,
            now,
        )

    return {
        "operator_id": operator_id,
        "organization_id": organization_id,
        "sandbox_organization_id": sandbox_org,
        "state": {},
        "initialized_at": now,
        "reset_at": now,
    }


def _parse_state(raw) -> dict:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


async def update_environment_state(
    db,
    operator_id: str,
    state: dict,
) -> None:
    await db.execute(
        "UPDATE academy_training_environments SET state = $2 WHERE operator_id = $1",
        operator_id,
        json.dumps(state),
    )


async def get_sandbox_snapshot(
    db,
    operator_id: str,
    sandbox_org: str,
    state: dict | None = None,
) -> dict:
    """Read the training workspace data for one employee's sandbox."""
    list_rows = await db.fetch(
        """
        SELECT id, name, list_type
        FROM campaign_lists
        WHERE organization_id = $1 AND deleted_at IS NULL
        ORDER BY created_at ASC, name ASC
        """,
        sandbox_org,
    )
    lists = [
        {
            "id": row["id"],
            "key": _list_key_for_id(operator_id, row["id"]) or row["id"],
            "name": row["name"],
            "list_type": row["list_type"] or "AGENT",
        }
        for row in list_rows
    ]

    agent_rows = await db.fetch(
        """
        SELECT id, full_name, phone, email, email_status, description,
               connection_status, list_id, brokerage, last_contacted_at,
               created_at, updated_at
        FROM agents
        WHERE organization_id = $1 AND deleted_at IS NULL
        ORDER BY created_at ASC, full_name ASC
        """,
        sandbox_org,
    )
    agent_key_by_id = {
        sandbox_agent_id(operator_id, a["key"]): a["key"] for a in SANDBOX_AGENTS
    }
    agents = [
        {
            "id": row["id"],
            "key": agent_key_by_id.get(row["id"], row["id"]),
            "full_name": row["full_name"],
            "phone": row["phone"],
            "email": row["email"],
            "email_status": row["email_status"],
            "notes": row["description"] or "",
            "connection_status": row["connection_status"],
            "list_id": row["list_id"],
            "list_key": _list_key_for_id(operator_id, row["list_id"]),
            "brokerage": row.get("brokerage"),
            "last_contacted_at": row.get("last_contacted_at"),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }
        for row in agent_rows
    ]

    lead_rows = await db.fetch(
        """
        SELECT id, address, city, state, owner_name, owner_phone, listed_price,
               lead_source, kanban_stage, list_id, created_at, updated_at
        FROM leads
        WHERE organization_id = $1 AND deleted_at IS NULL
        ORDER BY created_at ASC, address ASC
        """,
        sandbox_org,
    )
    lead_key_by_id = {
        sandbox_lead_id(operator_id, lead["key"]): lead["key"] for lead in SANDBOX_LEADS
    }
    leads = [
        {
            "id": row["id"],
            "key": lead_key_by_id.get(row["id"], row["id"]),
            "address": row["address"],
            "city": row.get("city"),
            "state": row.get("state"),
            "owner_name": row.get("owner_name"),
            "owner_phone": row.get("owner_phone"),
            "listed_price": row.get("listed_price"),
            "lead_source": row.get("lead_source"),
            "kanban_stage": row.get("kanban_stage"),
            "list_id": row["list_id"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }
        for row in lead_rows
    ]

    event_rows = await db.fetch(
        """
        SELECT id, lead_id, agent_id, buyer_id, event_time, outcome_notes,
               status, created_at, updated_at
        FROM events
        WHERE organization_id = $1 AND deleted_at IS NULL
        ORDER BY event_time ASC, created_at ASC
        """,
        sandbox_org,
    )
    events = [
        {
            "id": row["id"],
            "lead_id": row.get("lead_id"),
            "agent_id": row.get("agent_id"),
            "buyer_id": row.get("buyer_id"),
            "event_time": row["event_time"],
            "notes": row.get("outcome_notes") or "",
            "status": row["status"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }
        for row in event_rows
    ]

    return {
        "sandbox_organization_id": sandbox_org,
        "lists": lists,
        "agents": agents,
        "leads": leads,
        "events": events,
        "state": state or {},
    }
