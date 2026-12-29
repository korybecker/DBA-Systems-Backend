"""
backend/scripts/measure_phase5_performance.py

Measures Phase 5A/5B API latency against the served local mock stack using
(a) the existing Phase 5 QA dataset and (b) a safely isolated larger synthetic
dataset under prefix `phase5-perf-` that is cleaned up at the end. Local
testdb only; never accesses production or external integrations.

Run:
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test';
  backend/venv/Scripts/python backend/scripts/measure_phase5_performance.py
"""

from __future__ import annotations

import asyncio
import json
import os
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import httpx

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))

from scripts.seed_phase5_qa import ORG_ID, PREFIX as QA_PREFIX, load_test_env  # noqa: E402

PERF_PREFIX = "phase5-perf-"
BASE_URL = "http://127.0.0.1:8000"
LEAD_ID = f"{PERF_PREFIX}lead-1"
ADMIN_USER = "admin"


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def cleanup_perf(conn: asyncpg.Connection) -> None:
    like = f"{PERF_PREFIX}%"
    for table, where in (
        ("call_logs", "id LIKE $1 OR lead_id LIKE $1"),
        ("communication_notes", "id LIKE $1 OR contact_id LIKE $1"),
        ("communication_obligations", "id LIKE $1 OR contact_id LIKE $1"),
        ("event_assignment_history", "id LIKE $1 OR event_id LIKE $1"),
        ("events", "id LIKE $1 OR lead_id LIKE $1"),
        ("sms_messages", "id LIKE $1 OR conversation_id LIKE $1"),
        ("sms_conversations", "id LIKE $1 OR entity_id LIKE $1"),
        ("contact_meaningful_interactions", "id LIKE $1 OR entity_id LIKE $1"),
        ("lead_stage_history", "id LIKE $1 OR lead_id LIKE $1"),
        ("relationship_ownership_history", "id LIKE $1 OR entity_id LIKE $1"),
        ("leads", "id LIKE $1"),
    ):
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {where}", like)
        except Exception:
            pass


async def seed_perf(conn: asyncpg.Connection) -> tuple[str, int]:
    admin = await conn.fetchrow(
        "SELECT id FROM operators WHERE username = $1 AND organization_id = $2 AND deleted_at IS NULL",
        ADMIN_USER, ORG_ID,
    )
    if not admin:
        raise SystemExit("admin operator not found in local testdb")
    admin_id = admin["id"]
    now = datetime.now(timezone.utc)
    await cleanup_perf(conn)
    await conn.execute(
        """
        INSERT INTO leads (
            id, source_url, address, owner_name, owner_phone, kanban_stage,
            created_at, updated_at, organization_id, buyer_intent, do_not_contact,
            assigned_representative_id, city, state
        ) VALUES ($1,'https://phase5-perf.example/lead','9000 Perf Stress Way','Perf Owner','6155550000',
                  'Prospect',$2,$2,$3,1,0,$4,'Nashville','TN')
        """,
        LEAD_ID, iso(now - timedelta(days=120)), ORG_ID, admin_id,
    )
    calls = []
    for i in range(1500):
        created = iso(now - timedelta(days=(i % 120), minutes=(i % 120)))
        calls.append((
            f"{PERF_PREFIX}call-{i}", f"CA-{PERF_PREFIX}{i}", LEAD_ID, "outbound",
            30 + (i % 120), created, ORG_ID, admin_id,
            "productive_conversation" if i % 10 == 0 else "no_answer",
        ))
    await conn.executemany(
        """
        INSERT INTO call_logs (
            id, call_sid, lead_id, direction, duration, created_at, operator_id,
            organization_id, initiated_by_operator_id, business_outcome,
            outcome_state, provider_status
        ) VALUES ($1,$2,$3,$4,$5,$6,NULL,$7,$8,$9,'recorded','completed')
        """,
        calls,
    )
    conv_id = f"{PERF_PREFIX}conv-1"
    await conn.execute(
        """
        INSERT INTO sms_conversations (
            id, organization_id, entity_kind, entity_id, contact_phone, contact_name,
            status, last_message_at, created_at, assigned_operator_id
        ) VALUES ($1,$2,'prospect',$3,'6155550000','Perf Owner','open',$4,$4,$5)
        """,
        conv_id, ORG_ID, LEAD_ID, iso(now - timedelta(days=120)), admin_id,
    )
    messages = []
    for i in range(500):
        created = iso(now - timedelta(days=(i % 120), minutes=(i % 60)))
        messages.append((
            f"{PERF_PREFIX}sms-{i}", conv_id,
            "inbound" if i % 2 == 0 else "outbound",
            f"Perf message body {i}", "delivered", created, ORG_ID,
            None if i % 2 == 0 else admin_id,
        ))
    await conn.executemany(
        """
        INSERT INTO sms_messages (
            id, conversation_id, direction, body, status, created_at,
            organization_id, is_batch, sender_operator_id
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,0,$8)
        """,
        messages,
    )
    notes = []
    for i in range(200):
        notes.append((
            f"{PERF_PREFIX}note-{i}", ORG_ID, admin_id,
            f"Perf internal note {i}", iso(now - timedelta(days=(i % 120))),
        ))
    await conn.executemany(
        """
        INSERT INTO communication_notes (
            id, organization_id, contact_type, contact_id, author_operator_id, body, created_at
        ) VALUES ($1,$2,'lead',$3,$4,$5,$6)
        """,
        [(nid, org, LEAD_ID, author, body, created) for nid, org, author, body, created in notes],
    )
    events = []
    for i in range(300):
        event_time = now + timedelta(days=(i % 30), hours=(i % 12))
        if i % 3 == 0:
            event_time = now - timedelta(days=(i % 60))
        status = "Completed" if i % 3 == 0 else "Pending"
        events.append((
            f"{PERF_PREFIX}event-{i}", LEAD_ID, iso(event_time), status,
            iso(now - timedelta(days=(i % 120))), f"rep-{i % 5}", ORG_ID,
            admin_id, "follow_up",
        ))
    await conn.executemany(
        """
        INSERT INTO events (
            id, lead_id, event_time, status, created_at, updated_at, operator_id,
            organization_id, assigned_operator_id, event_purpose,
            completed_at
        ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,
                  CASE WHEN $4 = 'Completed' THEN $3 ELSE NULL END)
        """,
        events,
    )
    return LEAD_ID, 1500 + 500 + 200 + 300


async def timed(client: httpx.AsyncClient, path: str, headers: dict) -> tuple[int, float, dict]:
    start = time.perf_counter()
    res = await client.get(f"{BASE_URL}{path}", headers=headers, timeout=60)
    elapsed_ms = (time.perf_counter() - start) * 1000
    try:
        body = res.json()
    except Exception:
        body = {}
    return res.status_code, elapsed_ms, body


async def main() -> None:
    dsn = load_test_env()
    password = os.getenv("SEED_ADMIN_PASSWORD") or ""
    if not password:
        raise SystemExit("SEED_ADMIN_PASSWORD missing from .env.test")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        lead_id, synthetic_events = await seed_perf(conn)
        async with httpx.AsyncClient() as client:
            login = await client.post(
                f"{BASE_URL}/api/auth/login",
                json={"username": ADMIN_USER, "password": password},
                timeout=30,
            )
            login.raise_for_status()
            token = login.json()["access_token"]
            headers = {"Authorization": f"Bearer {token}"}
            results: dict = {
                "environment": {
                    "base_url": BASE_URL,
                    "existing_phase5_qa_contacts": [
                        f"{QA_PREFIX}agent-a", f"{QA_PREFIX}buyer-1", f"{QA_PREFIX}lead-1",
                    ],
                    "synthetic_events": synthetic_events,
                    "synthetic_contact": lead_id,
                    "timezone": "UTC",
                },
                "measurements": {},
            }

            # Existing QA dataset: first page + page trail for all three domains.
            for ctype, cid in (
                ("agent", f"{QA_PREFIX}agent-a"),
                ("buyer", f"{QA_PREFIX}buyer-1"),
                ("lead", f"{QA_PREFIX}lead-1"),
            ):
                status, ms, body = await timed(client, f"/api/contacts/{ctype}/{cid}/timeline?limit=20", headers)
                results["measurements"][f"qa_{ctype}_timeline_first_page"] = {
                    "status": status, "ms": round(ms, 2), "items": len(body.get("items", [])),
                    "has_more": body.get("has_more"),
                }
                cursor = body.get("next_cursor")
                page_times = []
                pages = 1
                while cursor and pages < 5:
                    status, ms, body = await timed(
                        client,
                        f"/api/contacts/{ctype}/{cid}/timeline?limit=20&cursor={cursor}",
                        headers,
                    )
                    if status != 200:
                        break
                    page_times.append(ms)
                    cursor = body.get("next_cursor")
                    pages += 1
                results["measurements"][f"qa_{ctype}_timeline_follow_pages"] = {
                    "pages": pages - 1,
                    "median_ms": round(statistics.median(page_times), 2) if page_times else None,
                }

            # Synthetic stress dataset: deep-traversal pages and category/date filters.
            first_status, first_ms, first_body = await timed(
                client, f"/api/contacts/lead/{lead_id}/timeline?limit=20", headers
            )
            results["measurements"]["synthetic_timeline_first_page"] = {
                "status": first_status, "ms": round(first_ms, 2),
                "items": len(first_body.get("items", [])),
                "upcoming": len(first_body.get("upcoming_commitments", [])),
                "has_more": first_body.get("has_more"),
            }
            cursor = first_body.get("next_cursor")
            first_page_times = [first_ms]
            deep_times = []
            for page_no in range(1, 16):
                if not cursor:
                    break
                status, ms, body = await timed(
                    client,
                    f"/api/contacts/lead/{lead_id}/timeline?limit=20&cursor={cursor}",
                    headers,
                )
                if status != 200:
                    break
                deep_times.append(ms)
                if page_no <= 3:
                    first_page_times.append(ms)
                cursor = body.get("next_cursor")
            results["measurements"]["synthetic_timeline_pages"] = {
                "pages_measured": len(deep_times) + 1,
                "first_four_median_ms": round(statistics.median(first_page_times), 2),
                "all_pages_median_ms": round(statistics.median(deep_times), 2) if deep_times else None,
                "all_pages_max_ms": round(max(deep_times), 2) if deep_times else None,
            }
            status, ms, body = await timed(
                client,
                f"/api/contacts/lead/{lead_id}/timeline?category=calls,sms&limit=50",
                headers,
            )
            results["measurements"]["synthetic_timeline_calls_sms_filter"] = {
                "status": status, "ms": round(ms, 2), "items": len(body.get("items", []))
            }
            status, ms, body = await timed(client, "/api/commitments/summary", headers)
            results["measurements"]["commitments_summary"] = {
                "status": status, "ms": round(ms, 2), "due_today": body.get("due_today"),
                "overdue": body.get("overdue"), "total_open": body.get("total_open"),
            }
            status, ms, body = await timed(client, "/api/commitments?domain=lead&per_page=25", headers)
            results["measurements"]["commitments_list_page"] = {
                "status": status, "ms": round(ms, 2), "total": body.get("total"),
                "items": len(body.get("items", [])),
            }
            status, ms, _ = await timed(client, "/api/calendar", headers)
            results["measurements"]["calendar_month"] = {"status": status, "ms": round(ms, 2)}
            print(json.dumps(results, indent=2))
    finally:
        await cleanup_perf(conn)
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
