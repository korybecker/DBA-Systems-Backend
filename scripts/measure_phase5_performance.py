"""
backend/scripts/measure_phase5_performance.py

Measures Phase 5A/5B API + DB query performance against the served local mock
stack using (a) the existing Phase 5 QA dataset and (b) a safely isolated larger
synthetic dataset under prefix `phase5-perf-` (2,500-event contact + buyer with
120 associated deals) that is cleaned up at the end. Local testdb only; never
accesses production or external integrations.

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

from commitments.service import CommitmentService  # noqa: E402
from scripts.seed_phase5_qa import ORG_ID, PREFIX as QA_PREFIX, load_test_env  # noqa: E402
from timeline.service import ContactTimelineService  # noqa: E402

PERF_PREFIX = "phase5-perf-"
BASE_URL = "http://127.0.0.1:8000"
LEAD_ID = f"{PERF_PREFIX}lead-1"
BUYER_ID = f"{PERF_PREFIX}buyer-1"
ADMIN_USER = "admin"
DEAL_COUNT = 120


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def cleanup_perf(conn: asyncpg.Connection) -> None:
    like = f"{PERF_PREFIX}%"
    for table, where in (
        ("deal_events", "id LIKE $1 OR deal_id LIKE $1 OR lead_id LIKE $1"),
        ("deal_receipts", "id LIKE $1 OR deal_id LIKE $1 OR lead_id LIKE $1"),
        ("deal_buyer_engagements", "id LIKE $1 OR deal_id LIKE $1 OR lead_id LIKE $1"),
        ("deals", "id LIKE $1 OR lead_id LIKE $1"),
        ("call_logs", "id LIKE $1 OR lead_id LIKE $1"),
        ("communication_notes", "id LIKE $1 OR contact_id LIKE $1"),
        ("communication_obligations", "id LIKE $1 OR contact_id LIKE $1"),
        ("event_assignment_history", "id LIKE $1 OR event_id LIKE $1"),
        ("events", "id LIKE $1 OR lead_id LIKE $1 OR buyer_id LIKE $1"),
        ("sms_messages", "id LIKE $1 OR conversation_id LIKE $1"),
        ("sms_conversations", "id LIKE $1 OR entity_id LIKE $1"),
        ("contact_meaningful_interactions", "id LIKE $1 OR entity_id LIKE $1"),
        ("lead_stage_history", "id LIKE $1 OR lead_id LIKE $1"),
        ("relationship_ownership_history", "id LIKE $1 OR entity_id LIKE $1"),
        ("contact_acquisition_events", "id LIKE $1 OR entity_id LIKE $1"),
        ("leads", "id LIKE $1"),
        ("buyers", "id LIKE $1"),
    ):
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {where}", like)
        except Exception:
            try:
                await conn.execute(f"DELETE FROM {table} WHERE id LIKE $1", like)
            except Exception:
                pass


async def seed_perf(conn: asyncpg.Connection) -> dict:
    admin = await conn.fetchrow(
        "SELECT id, username FROM operators WHERE username = $1 AND organization_id = $2 AND deleted_at IS NULL",
        ADMIN_USER, ORG_ID,
    )
    if not admin:
        raise SystemExit("admin operator not found in local testdb")
    admin_id = admin["id"]
    now = datetime.now(timezone.utc)
    await cleanup_perf(conn)
    await conn.execute(
        """
        INSERT INTO buyers (
            id, organization_id, full_name, phone, source, created_at, updated_at,
            assigned_representative_id, relationship_status, do_not_contact
        ) VALUES ($1,$2,'Perf Buyer','6155550001','import',$3,$3,$4,'Cold',0)
        """,
        BUYER_ID, ORG_ID, iso(now - timedelta(days=120)), admin_id,
    )
    leads = [(LEAD_ID, "9000 Perf Stress Way")]
    for i in range(DEAL_COUNT):
        leads.append((f"{PERF_PREFIX}deal-lead-{i:03d}", f"{i} Perf Deal Way"))
    for lid, address in leads:
        await conn.execute(
            """
            INSERT INTO leads (
                id, source_url, address, owner_name, owner_phone, kanban_stage,
                created_at, updated_at, organization_id, buyer_intent, do_not_contact,
                assigned_representative_id, city, state
            ) VALUES ($1,'https://phase5-perf.example/lead',$2,'Perf Owner','6155550000',
                      'Prospect',$3,$3,$4,0,0,$5,'Nashville','TN')
            """,
            lid, address, iso(now - timedelta(days=120)), ORG_ID, admin_id,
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
            f"{PERF_PREFIX}note-{i}", ORG_ID, LEAD_ID, admin_id,
            f"Perf internal note {i}", iso(now - timedelta(days=(i % 120))),
        ))
    await conn.executemany(
        """
        INSERT INTO communication_notes (
            id, organization_id, contact_type, contact_id, author_operator_id, body, created_at
        ) VALUES ($1,$2,'lead',$3,$4,$5,$6)
        """,
        notes,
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
            organization_id, assigned_operator_id, event_purpose, completed_at
        ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,
                  CASE WHEN $4 = 'Completed' THEN $3 ELSE NULL END)
        """,
        events,
    )
    deals = []
    deal_events = []
    for i in range(DEAL_COUNT):
        lead_id = f"{PERF_PREFIX}deal-lead-{i:03d}"
        deal_id = f"{PERF_PREFIX}deal-{i:03d}"
        event_id = f"{PERF_PREFIX}devent-{i:03d}"
        day = 1 + (i % 25)
        occurred = f"2026-12-{day:02d}T15:00:00+00:00"
        deals.append((
            deal_id, ORG_ID, lead_id, admin_id, BUYER_ID, iso(now - timedelta(days=60)),
        ))
        deal_events.append((
            event_id, ORG_ID, deal_id, lead_id, admin_id, occurred,
        ))
    await conn.executemany(
        """
        INSERT INTO deals (
            id, organization_id, lead_id, stage, created_by_operator_id,
            updated_by_operator_id, acquisition_purchase_price_cents,
            buyer_assignment_price_cents, assignment_buyer_id, created_at, updated_at
        ) VALUES ($1,$2,$3,'assignment_pending',$4,$4,10000000,12500000,$5,$6,$6)
        """,
        deals,
    )
    await conn.executemany(
        """
        INSERT INTO deal_events (
            id, organization_id, deal_id, lead_id, event_type,
            from_stage, to_stage, actor_operator_id, performed_by_operator_id,
            occurred_at, metadata_json, created_at
        ) VALUES ($1,$2,$3,$4,'stage_changed','buyer_interest','assignment_pending',$5,$5,$6,'{}',$6)
        """,
        deal_events,
    )
    return {
        "lead_id": LEAD_ID,
        "lead_events": 2500,
        "buyer_id": BUYER_ID,
        "deals": DEAL_COUNT,
        "deal_events": DEAL_COUNT,
        "admin_user": {
            "sub": admin["username"],
            "username": admin["username"],
            "operator_id": admin_id,
            "role": "admin",
            "organization_id": ORG_ID,
            "agent_dialer_access": True,
            "buyer_dialer_access": True,
            "prospect_dialer_access": True,
            "receives_inbound_calls": True,
        },
    }


class CountingConn:
    """Proxy connection recording SQL queries for per-request query counts."""

    def __init__(self, conn):
        self._conn = conn
        self.queries: list[str] = []

    def reset(self):
        self.queries = []

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.fetchrow(sql, *args, **kwargs)

    async def execute(self, sql, *args, **kwargs):
        self.queries.append(str(sql))
        return await self._conn.execute(sql, *args, **kwargs)

    def touched(self) -> dict[str, int]:
        needles = {
            "call_logs": "FROM call_logs",
            "sms_messages": "FROM sms_messages",
            "sms_identity_history": "sms_conversation_identity_history",
            "communication_notes": "FROM communication_notes",
            "events": "FROM events",
            "communication_obligations": "communication_obligations",
            "relationship_history": "relationship_ownership_history",
            "deal_events": "FROM deal_events",
            "deal_context": "FROM deals d",
            "sms_batch_recipients": "sms_batch_recipients",
            "blast_queue": "blast_queue",
            "marketing_sends": "marketing_sends",
            "settings": "organization_analytics_settings",
        }
        return {
            name: sum(1 for q in self.queries if needle in q)
            for name, needle in needles.items()
            if any(needle in q for q in self.queries)
        }


async def timed(client: httpx.AsyncClient, path: str, headers: dict) -> tuple[int, float, dict, int]:
    start = time.perf_counter()
    res = await client.get(f"{BASE_URL}{path}", headers=headers, timeout=60)
    elapsed_ms = (time.perf_counter() - start) * 1000
    try:
        body = res.json()
    except Exception:
        body = {}
    return res.status_code, elapsed_ms, body, len(res.content)


async def main() -> None:
    dsn = load_test_env()
    os.environ.setdefault("PHASE4_ENABLED", "true")
    password = os.getenv("SEED_ADMIN_PASSWORD") or ""
    if not password:
        raise SystemExit("SEED_ADMIN_PASSWORD missing from .env.test")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        seeded = await seed_perf(conn)
        admin_user = seeded.pop("admin_user")
        # Direct service query counts (bounded/source-selective checks).
        counted = CountingConn(conn)
        service = ContactTimelineService(counted)
        query_counts = {}
        for label, ctype, cid, category in (
            ("lead_calls_only", "lead", LEAD_ID, "calls"),
            ("lead_notes_only", "lead", LEAD_ID, "notes"),
            ("lead_all_categories", "lead", LEAD_ID, None),
            ("buyer_deal_only_120_deals", "buyer", BUYER_ID, "deal"),
            ("buyer_notes_only", "buyer", BUYER_ID, "notes"),
        ):
            counted.reset()
            start = time.perf_counter()
            await service.get_timeline(ctype, cid, admin_user, category=category, limit=20)
            elapsed = (time.perf_counter() - start) * 1000
            query_counts[label] = {
                "ms": round(elapsed, 2),
                "query_count": len(counted.queries),
                "touched_sources": counted.touched(),
            }
        commitment_counts = {}
        for label, fn in (
            ("summary", lambda: CommitmentService(counted).summary(admin_user)),
            ("list_page", lambda: CommitmentService(counted).list_commitments(admin_user, domain="buyer", per_page=25)),
        ):
            counted.reset()
            start = time.perf_counter()
            await fn()
            commitment_counts[label] = {
                "ms": round((time.perf_counter() - start) * 1000, 2),
                "query_count": len(counted.queries),
                "touched_sources": counted.touched(),
            }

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
                    "synthetic": seeded,
                },
                "query_counts": query_counts,
                "commitment_query_counts": commitment_counts,
                "measurements": {},
            }

            for ctype, cid in (
                ("agent", f"{QA_PREFIX}agent-a"),
                ("buyer", f"{QA_PREFIX}buyer-1"),
                ("lead", f"{QA_PREFIX}lead-1"),
            ):
                status, ms, body, size = await timed(client, f"/api/contacts/{ctype}/{cid}/timeline?limit=20", headers)
                results["measurements"][f"qa_{ctype}_timeline_first_page"] = {
                    "status": status, "ms": round(ms, 2), "items": len(body.get("items", [])),
                    "has_more": body.get("has_more"), "payload_bytes": size,
                }

            # Synthetic 2,500-event contact.
            first_status, first_ms, first_body, first_size = await timed(
                client, f"/api/contacts/lead/{LEAD_ID}/timeline?limit=20", headers
            )
            results["measurements"]["synthetic_2500_first_page"] = {
                "status": first_status, "ms": round(first_ms, 2),
                "items": len(first_body.get("items", [])),
                "upcoming": len(first_body.get("upcoming_commitments", [])),
                "has_more": first_body.get("has_more"), "payload_bytes": first_size,
            }
            cursor = first_body.get("next_cursor")
            page_times = [first_ms]
            page_sizes = [first_size]
            for _ in range(1, 16):
                if not cursor:
                    break
                status, ms, body, size = await timed(
                    client,
                    f"/api/contacts/lead/{LEAD_ID}/timeline?limit=20&cursor={cursor}",
                    headers,
                )
                if status != 200:
                    break
                page_times.append(ms)
                page_sizes.append(size)
                cursor = body.get("next_cursor")
            results["measurements"]["synthetic_2500_pages"] = {
                "pages": len(page_times),
                "median_ms": round(statistics.median(page_times), 2),
                "max_ms": round(max(page_times), 2),
                "median_payload_bytes": int(statistics.median(page_sizes)),
                "max_payload_bytes": max(page_sizes),
            }
            status, ms, body, size = await timed(
                client,
                f"/api/contacts/lead/{LEAD_ID}/timeline?category=calls,sms&limit=50",
                headers,
            )
            results["measurements"]["synthetic_calls_sms_filter"] = {
                "status": status, "ms": round(ms, 2), "items": len(body.get("items", [])),
                "payload_bytes": size,
            }

            # Buyer with 120 associated deals.
            first_status, first_ms, first_body, first_size = await timed(
                client,
                f"/api/contacts/buyer/{BUYER_ID}/timeline?category=deal&limit=10",
                headers,
            )
            results["measurements"]["buyer_120_deals_first_page"] = {
                "status": first_status, "ms": round(first_ms, 2),
                "items": len(first_body.get("items", [])),
                "has_more": first_body.get("has_more"), "payload_bytes": first_size,
            }
            cursor = first_body.get("next_cursor")
            deal_page_times = [first_ms]
            deal_page_sizes = [first_size]
            for _ in range(1, 12):
                if not cursor:
                    break
                status, ms, body, size = await timed(
                    client,
                    f"/api/contacts/buyer/{BUYER_ID}/timeline?category=deal&limit=10&cursor={cursor}",
                    headers,
                )
                if status != 200:
                    break
                deal_page_times.append(ms)
                deal_page_sizes.append(size)
                cursor = body.get("next_cursor")
            results["measurements"]["buyer_120_deals_pages"] = {
                "pages": len(deal_page_times),
                "median_ms": round(statistics.median(deal_page_times), 2),
                "max_ms": round(max(deal_page_times), 2),
                "median_payload_bytes": int(statistics.median(deal_page_sizes)),
            }
            # Non-deal category on the same buyer should be fast and not return deals.
            status, ms, body, size = await timed(
                client,
                f"/api/contacts/buyer/{BUYER_ID}/timeline?category=notes&limit=20",
                headers,
            )
            results["measurements"]["buyer_120_deals_notes_only"] = {
                "status": status, "ms": round(ms, 2), "items": len(body.get("items", [])),
                "deal_items_returned": sum(1 for it in body.get("items", []) if it.get("category") == "deal"),
                "payload_bytes": size,
            }

            status, ms, body, size = await timed(client, "/api/commitments/summary", headers)
            results["measurements"]["commitments_summary"] = {
                "status": status, "ms": round(ms, 2), "due_today": body.get("due_today"),
                "overdue": body.get("overdue"), "total_open": body.get("total_open"),
                "timezone": body.get("timezone"), "payload_bytes": size,
            }
            status, ms, body, size = await timed(client, "/api/commitments?domain=lead&per_page=25", headers)
            results["measurements"]["commitments_list_page"] = {
                "status": status, "ms": round(ms, 2), "total": body.get("total"),
                "items": len(body.get("items", [])), "payload_bytes": size,
            }
            status, ms, _body, size = await timed(client, "/api/calendar", headers)
            results["measurements"]["calendar_month"] = {
                "status": status, "ms": round(ms, 2), "payload_bytes": size,
            }
            print(json.dumps(results, indent=2))
    finally:
        await cleanup_perf(conn)
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
