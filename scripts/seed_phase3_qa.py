"""
backend/scripts/seed_phase3_qa.py

Phase 3 realistic local QA seed (LOCAL testdb only; idempotent for rows with
prefix `phase3-qa-`; unrelated Phase 2/2E QA data is preserved).

Seeds:
- Nashville Zillow listing-agent campaign: 650 contacts = 500 available +
  50 allocated to QA rep A (mixed Work Queue, No Answer, cap/Needs Follow-up,
  Call Again, established Nurture/check-in) + 100 allocated to QA rep B
  (98 ready, 2 blocked by Needs Response SMS obligations).
- 10 restricted DNC agents, 5 disqualified, 5 needs-review legacy contacts.
- Overlapping historical memberships (10 Nashville agents also in an archived
  Zillow 2025 campaign; 5 directory agents rediscovered on Zillow).
- Homes.com directory campaign (40 available agents, 5 with secondary event).
- PropWire buyer campaign (80 available + paused/no-longer-buying/
  qualification-disqualified/DNC/relationships/needs-review samples).
- PropWire seller-prospect campaign (120 available + parked/reps/restricted).

Run:
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test';
  backend/venv/Scripts/python backend/scripts/seed_phase3_qa.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg

BACKEND_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_DIR))
from core.phone import phone_key

PREFIX = "phase3-qa-"
ORG_ID = "org-driven-by-assets"
NASHVILLE_LIST = f"{PREFIX}nashville-zillow-agents"
ARCHIVED_LIST = f"{PREFIX}nashville-zillow-2025-archive"
DIRECTORY_LIST = f"{PREFIX}nashville-homes-directory"
BUYER_LIST = f"{PREFIX}propwire-nashville-buyers"
PROSPECT_LIST = f"{PREFIX}propwire-nashville-sellers"


def load_test_env() -> str:
    if os.getenv("APP_ENV") != "test" or os.getenv("DOTENV_FILE") != ".env.test":
        raise SystemExit("Set APP_ENV=test and DOTENV_FILE=.env.test explicitly before running.")
    env_path = BACKEND_DIR / ".env.test"
    for line in env_path.read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        if k in ("APP_ENV", "DOTENV_FILE"):
            continue
        os.environ.setdefault(k, v.strip().strip('"').strip("'"))
    dsn = os.getenv("DATABASE_URL") or ""
    lower = dsn.lower()
    if ("testdb" not in lower or not ("localhost" in lower or "127.0.0.1" in lower)
            or os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes")):
        raise SystemExit("Refusing: only local isolated testdb is allowed.")
    os.environ["APP_ENV"] = "test"
    os.environ["DOTENV_FILE"] = ".env.test"
    return dsn


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def cleanup(conn: asyncpg.Connection) -> None:
    like = f"{PREFIX}%"
    ids_agents = [r["id"] for r in await conn.fetch("SELECT id FROM agents WHERE id LIKE $1", like)]
    ids_buyers = [r["id"] for r in await conn.fetch("SELECT id FROM buyers WHERE id LIKE $1", like)]
    ids_leads = [r["id"] for r in await conn.fetch("SELECT id FROM leads WHERE id LIKE $1", like)]
    convs = [r["id"] for r in await conn.fetch("SELECT id FROM sms_conversations WHERE id LIKE $1", like)]
    obligations = [r["id"] for r in await conn.fetch("SELECT id FROM communication_obligations WHERE id LIKE $1 OR conversation_id = ANY($2::TEXT[])", like, convs)]
    if obligations:
        await conn.execute("DELETE FROM communication_obligation_events WHERE obligation_id = ANY($1::TEXT[])", obligations)
        await conn.execute("DELETE FROM communication_obligation_sources WHERE obligation_id = ANY($1::TEXT[])", obligations)
        await conn.execute("DELETE FROM communication_notes WHERE obligation_id = ANY($1::TEXT[]) OR conversation_id = ANY($2::TEXT[])", obligations, convs)
        await conn.execute("DELETE FROM communication_obligations WHERE id = ANY($1::TEXT[])", obligations)
    if convs:
        for table, col in (
            ("sms_message_media", "message_id IN (SELECT id FROM sms_messages WHERE conversation_id = ANY($1::TEXT[]))"),
            ("sms_message_status_events", "conversation_id = ANY($1::TEXT[])"),
            ("sms_messages", "conversation_id = ANY($1::TEXT[])"),
            ("sms_conversation_reads", "conversation_id = ANY($1::TEXT[])"),
            ("sms_conversation_identity_history", "conversation_id = ANY($1::TEXT[])"),
            ("sms_conversation_assignment_history", "conversation_id = ANY($1::TEXT[])"),
            ("sms_conversation_commitments", "conversation_id = ANY($1::TEXT[])"),
        ):
            try:
                await conn.execute(f"DELETE FROM {table} WHERE {col}", convs)
            except Exception:
                pass
        await conn.execute("DELETE FROM sms_conversations WHERE id = ANY($1::TEXT[])", convs)
    await conn.execute("DELETE FROM events WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM contact_meaningful_interactions WHERE id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2", like, "CA-phase3-qa-%")
    await conn.execute("DELETE FROM contact_reservations WHERE id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM relationship_status_history WHERE entity_id LIKE $1", like)
    await conn.execute("DELETE FROM relationship_ownership_history WHERE entity_id LIKE $1 OR operation_id LIKE $1", like)
    await conn.execute("DELETE FROM work_state_call_events WHERE entity_id LIKE $1 OR source_key LIKE $1", like)
    await conn.execute("DELETE FROM work_allocations WHERE entity_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM allocation_batches WHERE id LIKE $1 OR campaign_list_id LIKE $1", like)
    await conn.execute("DELETE FROM contact_work_state WHERE entity_id LIKE $1", like)
    await conn.execute("DELETE FROM campaign_import_batches WHERE id LIKE $1 OR campaign_list_id LIKE $1", like)
    await conn.execute("DELETE FROM campaign_memberships WHERE entity_id LIKE $1 OR campaign_list_id LIKE $1", like)
    await conn.execute("DELETE FROM contact_acquisition_events WHERE entity_id LIKE $1 OR evidence_key LIKE $1", like)
    await conn.execute("DELETE FROM campaign_list_markets WHERE campaign_list_id LIKE $1", like)
    await conn.execute("DELETE FROM buyer_markets WHERE buyer_id = ANY($1::TEXT[]) OR id LIKE $2", ids_buyers, like)
    await conn.execute("DELETE FROM leads WHERE id = ANY($1::TEXT[])", ids_leads)
    await conn.execute("DELETE FROM buyers WHERE id = ANY($1::TEXT[])", ids_buyers)
    await conn.execute("DELETE FROM agents WHERE id = ANY($1::TEXT[])", ids_agents)
    await conn.execute("DELETE FROM campaign_lists WHERE id LIKE $1", like)


async def main() -> None:
    dsn = load_test_env()
    from db.environment import assert_safe_database_environment

    assert_safe_database_environment("seed")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        await cleanup(conn)
        now = datetime.now(timezone.utc)
        now_iso = iso(now)
        ops = {
            r["username"]: r["id"]
            for r in await conn.fetch(
                "SELECT id, username FROM operators WHERE organization_id=$1 AND deleted_at IS NULL",
                ORG_ID,
            )
        }
        admin = ops.get("admin")
        rep_a = ops.get("phase2.qa.rep.a")
        rep_b = ops.get("phase2.qa.rep.b")
        if not admin or not rep_a or not rep_b:
            raise SystemExit("QA accounts missing (admin / phase2.qa.rep.a / phase2.qa.rep.b). Run seed_phase2e_qa.py first.")

        def phone_seq(start: int):
            return f"+1615556{start:04d}"

        # Campaigns
        campaigns = [
            (NASHVILLE_LIST, "QA Phase 3 - Nashville - Zillow Listing Agents", "AGENT", "import_inventory", "Zillow", "Nashville", "TN", 0, 0),
            (ARCHIVED_LIST, "QA Phase 3 - Nashville - Zillow Listing Agents 2025 (Archived)", "AGENT", "import_inventory", "Zillow", "Nashville", "TN", 1, 0),
            (DIRECTORY_LIST, "QA Phase 3 - Nashville - Homes.com Directory", "AGENT", "import_inventory", "Homes.com", "Nashville", "TN", 0, 1),
            (BUYER_LIST, "QA Phase 3 - Nashville - PropWire Buyers", "BUYER", "import_inventory", "PropWire", "Nashville", "TN", 0, 0),
            (PROSPECT_LIST, "QA Phase 3 - Nashville - PropWire Seller Prospects", "PROSPECT", "import_inventory", "PropWire", "Nashville", "TN", 0, 0),
        ]
        for cid, name, ltype, role, source, city, state, archived, is_dir in campaigns:
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, list_type, is_directory,
                    auto_prune, campaign_role, source_channel, market_city, market_state,
                    is_buyer_list, archived_at
                ) VALUES ($1,$2,$3,$4,$5,$6,0,$7,$8,$9,$10,$11,$12)
                """,
                cid, name, now_iso, ORG_ID, ltype, is_dir, role, source, city, state,
                1 if ltype == "BUYER" else 0,
                iso(now - timedelta(days=90)) if archived else None,
            )
        for city, state in (("Nashville", "TN"),):
            for cid in (BUYER_LIST, PROSPECT_LIST, DIRECTORY_LIST, NASHVILLE_LIST):
                await conn.execute(
                    "INSERT INTO campaign_list_markets (id, campaign_list_id, city, state, created_at) VALUES ($1,$2,$3,$4,$5)",
                    f"{PREFIX}clm-{uuid.uuid4().hex[:8]}", cid, city, state, now_iso,
                )

        # Enable continuous allocation for local QA (bounded/default off in user UI).
        await conn.execute(
            "UPDATE organizations SET default_allocation_cap=100, continuous_allocation_enabled=1, continuous_allocation_batch_size=10 WHERE id=$1",
            ORG_ID,
        )

        batch_id = f"{PREFIX}batch-nashville-import"
        await conn.execute(
            """
            INSERT INTO campaign_import_batches (
                id, organization_id, campaign_list_id, entity_type, acquisition_method,
                acquisition_source, imported_by_operator_id, rows_received, created_count,
                matched_existing_count, duplicate_count, invalid_count, created_at
            ) VALUES ($1,$2,$3,'agent','csv_import','Zillow',$4,680,650,30,0,0,$5)
            """,
            batch_id, ORG_ID, NASHVILLE_LIST, admin, now_iso,
        )

        agent_rows = []
        membership_rows = []
        alloc_rows = []
        history_rows = []
        work_state_rows = []
        call_rows = []
        allocation_batch_rows = []
        event_rows = []
        conv_rows = []
        obligation_rows = []

        def add_agent(
            idx, *, campaign=NASHVILLE_LIST, owner=None, status="Cold", dnc=0,
            city="Nashville", state="TN", source="Zillow", method="listing_scrape",
            full_name=None, phone=None, acquisition_source=None,
            buyer_note_ignore=None,
        ):
            aid = f"{PREFIX}agent-{campaign.split('-')[-1]}-{idx:04d}"[:120]
            ph = phone or phone_seq(1000 + idx)
            row = {
                "id": aid,
                "full_name": full_name or f"QA Phase 3 Agent {idx:04d}",
                "phone": ph,
                "phone_key": phone_key(ph),
                "city": city,
                "state": state,
                "source": source,
                "method": method,
                "acquisition_source": acquisition_source or source,
                "created_at": iso(now - timedelta(days=14)),
                "list_id": campaign,
                "status": status,
                "owner": owner,
                "dnc": dnc,
                "campaign": campaign,
            }
            agent_rows.append(row)
            return row

        # 650 Nashville listing agents:
        # 500 available unowned; 50 rep_a; 100 rep_b
        nashville_available = [add_agent(i) for i in range(1, 501)]
        rep_a_contact_ids = []
        rep_b_contact_ids = []
        # rep_a: 20 untouched Work Queue
        for i in range(501, 521):
            row = add_agent(i, owner=rep_a)
            rep_a_contact_ids.append(row["id"])
        # rep_a: 10 No Answer (count 1, eligible retry window elapsed 5h)
        rep_a_no_answer = []
        for i in range(521, 531):
            row = add_agent(i, owner=rep_a)
            rep_a_contact_ids.append(row["id"])
            aid = row["id"]
            rep_a_no_answer.append(aid)
            ws_time = iso(now - timedelta(hours=5))
            work_state_rows.append((aid, ws_time, ws_time, "no_answer", 1, None))
            call_rows.append((f"{PREFIX}call-na-{i}", f"CA-phase3-qa-na-{i}", aid, iso(now - timedelta(hours=5)), "No Answer", None))
        # rep_a: 5 Needs Follow-up cap reached
        rep_a_capped = []
        for i in range(531, 536):
            row = add_agent(i, owner=rep_a)
            rep_a_contact_ids.append(row["id"])
            aid = row["id"]
            rep_a_capped.append(aid)
            ws_time = iso(now - timedelta(days=1))
            work_state_rows.append((aid, ws_time, ws_time, "voicemail", 2, None))
            call_rows.append((f"{PREFIX}call-cap-{i}a", f"CA-phase3-qa-cap-{i}a", aid, iso(now - timedelta(days=1, hours=3)), "Voicemail", None))
            call_rows.append((f"{PREFIX}call-cap-{i}b", f"CA-phase3-qa-cap-{i}b", aid, iso(now - timedelta(days=1)), "Voicemail", None))
        # rep_a: 5 Call Again (recent no-answer 30 min ago + manual flag now)
        rep_a_call_again = []
        for i in range(536, 541):
            row = add_agent(i, owner=rep_a)
            rep_a_contact_ids.append(row["id"])
            aid = row["id"]
            rep_a_call_again.append(aid)
            ws_time = iso(now - timedelta(minutes=30))
            work_state_rows.append((aid, ws_time, ws_time, "no_answer", 1, now_iso))
            call_rows.append((f"{PREFIX}call-ca-{i}", f"CA-phase3-qa-ca-{i}", aid, ws_time, "No Answer", None))
        # rep_a: 5 established Nurture relationships (1 check-in due in past, 2 due future)
        for pos, i in enumerate(range(541, 546)):
            row = add_agent(i, owner=rep_a, status="Nurture")
            row["next_check_in_at"] = iso(now - timedelta(days=2)) if pos == 0 else iso(now + timedelta(days=5 + pos))
            abbreviate = True
        # rep_b: 100 allocated; 98 ready + 2 blocked by Needs Response SMS holds
        for i in range(601, 701):
            row = add_agent(i, owner=rep_b)
            rep_b_contact_ids.append(row["id"])
        rep_b_blocked = rep_b_contact_ids[:2]
        for i, aid in enumerate(rep_b_blocked):
            agent_row = next(r for r in agent_rows if r["id"] == aid)
            conv_id = f"{PREFIX}conv-blocked-{i}"
            # Unlinked inbound sender on the same number: phone-level hold
            # blocks dialing without linking contact work evidence.
            conv_rows.append((conv_id, agent_row["phone"], aid, rep_b))
            obligation_rows.append((f"{PREFIX}ob-blocked-{i}", agent_row["phone"], aid, conv_id))

        # 10 restricted DNC unowned + 5 disqualified + 5 needs review legacy
        for i in range(701, 711):
            add_agent(i, owner=None, status="Cold", dnc=1)
        for i in range(711, 716):
            add_agent(i, owner=None, status="Disqualified")
        for i in range(716, 721):
            row = add_agent(i, owner=None, status="Cold")
            # work_state review flag + legacy evidence
            work_state_rows.append((row["id"], None, None, "legacy_worked", 0, None, 1, "Legacy unowned Cold record has prior outreach/list evidence; confirm before treating as shared inventory.", iso(now - timedelta(days=10))))
            call_rows.append((f"{PREFIX}call-review-{i}", f"CA-phase3-qa-review-{i}", row["id"], iso(now - timedelta(days=11)), "No Answer", None))

        # Directory 40 available + 5 overlap rediscovered on Zillow
        for i in range(801, 846):
            add_agent(i, campaign=DIRECTORY_LIST, source="Homes.com", method="directory_scrape",
                      full_name=f"QA Phase 3 Directory Agent {i:04d}")
        directory_overlap_ids = []
        for i in range(846, 851):
            row = add_agent(i, campaign=DIRECTORY_LIST, source="Homes.com", method="directory_scrape",
                            full_name=f"QA Phase 3 Directory Agent {i:04d}")
            directory_overlap_ids.append(row["id"])

        # Agent rows insert
        await conn.executemany(
            """
            INSERT INTO agents (
                id, full_name, phone, source, created_at, updated_at,
                organization_id, list_id, connection_status, owner_operator_id,
                licensed_city, licensed_state, phone_type, acquisition_source,
                acquisition_method, original_campaign_list_id,
                do_not_contact, no_answer_count, next_check_in_at
            ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
            """,
            [
                (
                    r["id"], r["full_name"], r["phone"], r["source"],
                    r["created_at"], ORG_ID, r["list_id"], r["status"], r["owner"],
                    r["city"], r["state"], "directory" if r["campaign"] == DIRECTORY_LIST else "listing",
                    r["acquisition_source"], r["method"], r["campaign"],
                    r["dnc"],
                    1 if r["id"] in rep_a_no_answer + rep_a_call_again else (2 if r["id"] in rep_a_capped else 0),
                    r.get("next_check_in_at"),
                )
                for r in agent_rows
            ],
        )

        # Memberships for every origin agent (scalar list_id fallback also present)
        for r in agent_rows:
            membership_rows.append((
                f"{PREFIX}mem-{r['id']}", r["id"], r["campaign"],
                r["created_at"], r["method"], 0,
            ))
        # Secondary memberships: 10 Nashville available also in archived list; directory overlap in Zillow.
        for r in nashville_available[:10]:
            membership_rows.append((f"{PREFIX}mem-arch-{r['id']}", r["id"], ARCHIVED_LIST, iso(now - timedelta(days=60)), "csv_import", 1))
        for aid in directory_overlap_ids:
            membership_rows.append((f"{PREFIX}mem-zillow-{aid}", aid, NASHVILLE_LIST, iso(now - timedelta(days=5)), "listing_rediscovery", 1))
        await conn.executemany(
            """
            INSERT INTO campaign_memberships (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                added_at, added_by_operator_id, membership_origin, membership_kind,
                import_batch_id, is_inventory_origin, removed_at, removal_reason
            ) VALUES ($1,$2,'agent',$3,$4,$5,$6,'import',$7,$8,$9,NULL,NULL)
            """,
            [
                (
                    mid, ORG_ID, eid, cid, added, admin,
                    "original_import" if not mid.startswith(f"{PREFIX}mem-arch-") and not mid.startswith(f"{PREFIX}mem-zillow-") else "rediscovery",
                    batch_id if cid == NASHVILLE_LIST and not mid.startswith(f"{PREFIX}mem-zillow-") else None,
                    1 if flag == 0 else 0,
                )
                for mid, eid, cid, added, method, flag in membership_rows
            ],
        )
        # Supplementary events for directory rediscovered via Zillow
        await conn.executemany(
            """
            INSERT INTO contact_acquisition_events (
                id, organization_id, entity_type, entity_id, acquisition_method,
                acquisition_source, acquired_by_operator_id, acquired_at, metadata,
                evidence_key, created_at
            ) VALUES ($1,$2,'agent',$3,'listing_rediscovery','Zillow',$4,$5,$6,$7,$5)
            """,
            [
                (
                    f"{PREFIX}event-rediscovery-{aid}", ORG_ID, aid, admin,
                    iso(now - timedelta(days=5)),
                    json.dumps({"rediscovery": True, "note": "Directory agent later scraped on Zillow"}),
                    f"{PREFIX}rediscovery:{aid}",
                )
                for aid in directory_overlap_ids
            ],
        )

        # Work-state rows for rep_a/capped/call-again/review/blocked
        ws_params = []
        for item in work_state_rows:
            aid = item[0]
            if len(item) >= 8:
                first, last, outcome, count, manual, review, reason, updated = item[1:]
            else:
                first, last, outcome, count, manual = item[1:6]
                review, reason, updated = 0, None, now_iso
            ws_params.append((aid, first, last, outcome, count, manual, review, reason, updated or now_iso))
        await conn.executemany(
            """
            INSERT INTO contact_work_state (
                entity_type, entity_id, organization_id, first_outreach_completed_at,
                last_completed_attempt_at, last_completed_outcome, no_contact_attempt_count,
                manual_call_again_at, needs_review, review_reason, created_at, updated_at
            ) VALUES ('agent',$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
            ON CONFLICT (entity_type, entity_id) DO NOTHING
            """,
            [
                (aid, ORG_ID, first, last, outcome, count, manual, review, reason, updated)
                for aid, first, last, outcome, count, manual, review, reason, updated in ws_params
            ],
        )
        # Work-state for Nurture relationships (first outreach completed)
        for r in agent_rows:
            if r["status"] == "Nurture":
                ws_params.append((r["id"], iso(now - timedelta(days=20)), iso(now - timedelta(days=20)), "productive_conversation", 0, None, 0, None, now_iso))
        await conn.executemany(
            """
            INSERT INTO contact_work_state (
                entity_type, entity_id, organization_id, first_outreach_completed_at,
                last_completed_attempt_at, last_completed_outcome, no_contact_attempt_count,
                manual_call_again_at, needs_review, review_reason, created_at, updated_at
            ) VALUES ('agent',$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10)
            ON CONFLICT (entity_type, entity_id) DO NOTHING
            """,
            [
                (aid, ORG_ID, first, last, outcome, count, manual, review, reason, updated)
                for aid, first, last, outcome, count, manual, review, reason, updated in ws_params
                if aid in {r["id"] for r in agent_rows if r["status"] == "Nurture"}
            ],
        )

        # Call logs for rep_a states
        for cid_, sid, aid, created, disposition, outcome in call_rows:
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, agent_id, direction, disposition, created_at,
                    operator_id, organization_id, business_outcome
                ) VALUES ($1,$2,$3,'outbound',$4,$5,$6,$7,$8)
                """,
                cid_, sid, aid, disposition, created, rep_a, ORG_ID, outcome,
            )

        # Allocation batches & work_allocations + ownership history
        batch_a = f"{PREFIX}batch-alloc-rep-a"
        batch_b = f"{PREFIX}batch-alloc-rep-b"
        for bid, target, count, created in ((batch_a, rep_a, 50, iso(now - timedelta(days=3))), (batch_b, rep_b, 100, iso(now - timedelta(days=2)))):
            allocation_batch_rows.append((bid, target, count, created))
        await conn.executemany(
            """
            INSERT INTO allocation_batches (
                id, organization_id, entity_type, campaign_list_id, created_by_operator_id,
                method, requested_count, allocated_count, status, created_at
            ) VALUES ($1,$2,'agent',$3,$4,'legacy_migration',$5,$5,'completed',$6)
            """,
            [(bid, ORG_ID, NASHVILLE_LIST, target, count, created) for bid, target, count, created in allocation_batch_rows],
        )
        for i, aid in enumerate(rep_a_contact_ids):
            alloc_id = f"{PREFIX}alloc-a-{i:03d}"
            alloc_rows.append((alloc_id, aid, batch_a, rep_a, batch_a, iso(now - timedelta(days=3))))
            history_rows.append((f"{PREFIX}hist-a-{i:03d}", aid, rep_a, alloc_id, batch_a, iso(now - timedelta(days=3))))
        for i, aid in enumerate(rep_b_contact_ids):
            alloc_id = f"{PREFIX}alloc-b-{i:03d}"
            alloc_rows.append((alloc_id, aid, batch_b, rep_b, batch_b, iso(now - timedelta(days=2))))
            history_rows.append((f"{PREFIX}hist-b-{i:03d}", aid, rep_b, alloc_id, batch_b, iso(now - timedelta(days=2))))
        await conn.executemany(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id, campaign_list_id,
                allocation_batch_id, allocated_to_operator_id, allocated_by_operator_id,
                allocated_at, method, state
            ) VALUES ($1,$2,'agent',$3,$4,$5,$6,$7,$8,'legacy_migration','active')
            """,
            [(aid, ORG_ID, eid, NASHVILLE_LIST, bid, owner, admin, ts) for aid, eid, bid, owner, _b, ts in alloc_rows],
        )
        await conn.executemany(
            """
            INSERT INTO relationship_ownership_history (
                id, organization_id, entity_type, entity_id, previous_owner_operator_id,
                new_owner_operator_id, changed_by_operator_id, action, trigger_source,
                operation_id, created_at, assignment_purpose, source_campaign_list_id,
                work_allocation_id
            ) VALUES ($1,$2,'agent',$3,NULL,$4,$5,'assigned','inventory_allocation',$6,$7,'work_allocation',$8,$9)
            """,
            [(hid, ORG_ID, eid, owner, admin, opid, ts, NASHVILLE_LIST, alloc_id) for hid, eid, owner, alloc_id, opid, ts in history_rows],
        )

        # Nurture agents: ownership + closed allocation historical; relationship ownership only.
        for r in agent_rows:
            if r["status"] == "Nurture":
                await conn.execute(
                    "INSERT INTO relationship_ownership_history (id, organization_id, entity_type, entity_id, previous_owner_operator_id, new_owner_operator_id, changed_by_operator_id, action, trigger_source, created_at, assignment_purpose, source_campaign_list_id) VALUES ($1,$2,'agent',$3,NULL,$4,$4,'assigned','seed_nurture',$5,'relationship',$6)",
                    f"{PREFIX}nhist-{r['id']}", ORG_ID, r["id"], rep_a, now_iso, NASHVILLE_LIST,
                )

        # Blocked SMS obligations/conversations for 2 rep_b contacts (unknown sender
        # on same phone => phone-level hold, not contact identity).
        for conv_id, phone, aid, _ in conv_rows:
            await conn.execute(
                "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, status, last_message_at, created_at, assigned_operator_id) VALUES ($1,$2,'unknown',NULL,$3,'open',$4,$4,NULL)",
                conv_id, ORG_ID, phone, now_iso,
            )
        for ob_id, phone, aid, conv_id in obligation_rows:
            await conn.execute(
                """
                INSERT INTO communication_obligations (
                    id, organization_id, kind, channel, state, phone_key, context_key,
                    contact_type, contact_id, conversation_id, origin,
                    first_required_attention_at, last_activity_at, source_count,
                    attempt_count, created_at, updated_at
                ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'',NULL,NULL,$4,'inbound_message',$5,$5,1,0,$5,$5)
                """,
                ob_id, ORG_ID, phone_key(phone), conv_id, iso(now - timedelta(hours=2)),
            )

        # Upcoming/overdue events for rep_a and rep_b (Follow-ups Due / Overdue)
        event_rows = [
            (f"{PREFIX}event-due-a", rep_a_contact_ids[0], iso(now + timedelta(hours=4)), rep_a, "follow_up"),
            (f"{PREFIX}event-overdue-a", rep_a_contact_ids[1], iso(now - timedelta(hours=3)), rep_a, "follow_up"),
            (f"{PREFIX}event-due-b", rep_b_contact_ids[10], iso(now + timedelta(days=1)), rep_b, "follow_up"),
        ]
        for eid, aid, event_time, assignee, purpose in event_rows:
            await conn.execute(
                "INSERT INTO events (id, agent_id, event_time, status, created_at, updated_at, assigned_operator_id, event_purpose) VALUES ($1,$2,$3,'Pending',$4,$4,$5,$6)",
                eid, aid, event_time, now_iso, assignee, purpose,
            )

        # â”€â”€ Buyers (PropWire) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        buyer_rows = []
        buyer_contacts = []

        def add_buyer(idx, *, owner=None, status="Cold", availability="actively_buying", qualification="unqualified", dnc=0, note=None):
            bid = f"{PREFIX}buyer-{idx:04d}"
            ph = f"+1615557{idx:04d}"
            buyer_rows.append((
                bid, f"QA Phase 3 Buyer {idx:04d}", ph, phone_key(ph), ORG_ID, now_iso,
                BUYER_LIST, status, owner, availability, qualification, dnc, "import", "csv_import", BUYER_LIST, "PropWire",
            ))
            return bid

        for i in range(1, 81):
            buyer_contacts.append(add_buyer(i))
        buyer_rep_a = [add_buyer(i, owner=rep_a) for i in range(101, 111)]
        for i in range(201, 206):
            add_buyer(i, availability="temporarily_paused")
        for i in range(211, 216):
            add_buyer(i, availability="no_longer_buying")
        for i in range(221, 226):
            add_buyer(i, qualification="disqualified")
        for i in range(231, 236):
            add_buyer(i, dnc=1)
        buyer_rel = [add_buyer(i, owner=rep_a, status="Active", qualification="qualified") for i in range(301, 306)]
        buyer_review = [add_buyer(i) for i in range(401, 404)]
        await conn.executemany(
            """
            INSERT INTO buyers (
                id, full_name, phone, organization_id, created_at, updated_at,
                list_id, relationship_status, assigned_representative_id,
                purchasing_availability, qualification_status, do_not_contact,
                source, acquisition_method, original_campaign_list_id, acquisition_source
            ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
            """,
            [(b[0], b[1], b[2], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]) for b in buyer_rows],
        )
        await conn.execute(
            "INSERT INTO campaign_import_batches (id, organization_id, campaign_list_id, entity_type, acquisition_method, acquisition_source, imported_by_operator_id, rows_received, created_count, created_at) VALUES ($1,$2,$3,'buyer','csv_import','PropWire',$4,125,125,$5)",
            f"{PREFIX}batch-buyer-import", ORG_ID, BUYER_LIST, admin, now_iso,
        )
        buyer_member_params = []
        for b in buyer_rows:
            bid = b[0]
            buyer_member_params.append((f"{PREFIX}mem-{bid}", bid, BUYER_LIST, now_iso, "original_import", f"{PREFIX}batch-buyer-import"))
        await conn.executemany(
            """
            INSERT INTO campaign_memberships (
                id, organization_id, entity_type, entity_id, campaign_list_id, added_at,
                added_by_operator_id, membership_origin, membership_kind, import_batch_id,
                is_inventory_origin, removed_at, removal_reason
            ) VALUES ($1,$2,'buyer',$3,$4,$5,$6,'import',$7,$8,1,NULL,NULL)
            """,
            [(mid, ORG_ID, bid, cid, ts, admin, kind, ib) for mid, bid, cid, ts, kind, ib in buyer_member_params],
        )
        for bid in buyer_rep_a[:5]:
            await conn.execute(
                "INSERT INTO work_allocations (id, organization_id, entity_type, entity_id, campaign_list_id, allocated_to_operator_id, allocated_by_operator_id, allocated_at, method, state) VALUES ($1,$2,'buyer',$3,$4,$5,$6,$7,'legacy_migration','active')",
                f"{PREFIX}alloc-{bid}", ORG_ID, bid, BUYER_LIST, rep_a, admin, now_iso,
            )
        for bid in buyer_review:
            await conn.execute(
                "INSERT INTO contact_work_state (entity_type, entity_id, organization_id, needs_review, review_reason, created_at, updated_at) VALUES ('buyer',$1,$2,1,'Legacy buyer match needs manager review before shared inventory',$3,$3)",
                bid, ORG_ID, now_iso,
            )

        # â”€â”€ Seller prospects (PropWire) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        lead_rows = []
        lead_contacts = []
        for i in range(1, 141):
            lid = f"{PREFIX}lead-{i:04d}"
            ph = f"+1615558{i:04d}"
            owner = rep_a if i > 120 else None
            status = "Prospect"
            lead_contacts.append(lid)
            lead_rows.append((
                lid, f"QA Phase 3 Seller {i:04d}", ph, ORG_ID, now_iso,
                f"101 QA Phase 3 Seller St #{i}", "Nashville", "TN", PROSPECT_LIST,
                status, owner, "PropWire", "csv_import", PROSPECT_LIST, 0,
            ))
        await conn.executemany(
            """
            INSERT INTO leads (
                id, owner_name, owner_phone, organization_id, created_at, updated_at, address,
                city, state, list_id, kanban_stage, assigned_representative_id,
                lead_source, acquisition_method, original_campaign_list_id,
                buyer_intent
            ) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
            """,
            lead_rows,
        )
        await conn.execute(
            "INSERT INTO campaign_import_batches (id, organization_id, campaign_list_id, entity_type, acquisition_method, acquisition_source, imported_by_operator_id, rows_received, created_count, created_at) VALUES ($1,$2,$3,'lead','csv_import','PropWire',$4,140,140,$5)",
            f"{PREFIX}batch-lead-import", ORG_ID, PROSPECT_LIST, admin, now_iso,
        )
        lead_members = [(f"{PREFIX}mem-{r[0]}", r[0], PROSPECT_LIST, now_iso) for r in lead_rows]
        await conn.executemany(
            """
            INSERT INTO campaign_memberships (
                id, organization_id, entity_type, entity_id, campaign_list_id, added_at,
                added_by_operator_id, membership_origin, membership_kind, import_batch_id,
                is_inventory_origin, removed_at, removal_reason
            ) VALUES ($1,$2,'lead',$3,$4,$5,$6,'import','original_import',$7,1,NULL,NULL)
            """,
            [(mid, ORG_ID, lid, cid, ts, admin, f"{PREFIX}batch-lead-import") for mid, lid, cid, ts in lead_members],
        )
        # 5 assigned rep_a: 3 untouched Work Queue + 2 Parked; 15 assigned total? Use 121-140: 15 Work Queue, 5 Parked.
        for idx, lid in enumerate(lead_contacts[120:135]):
            await conn.execute(
                "INSERT INTO work_allocations (id, organization_id, entity_type, entity_id, campaign_list_id, allocated_to_operator_id, allocated_by_operator_id, allocated_at, method, state) VALUES ($1,$2,'lead',$3,$4,$5,$6,$7,'legacy_migration','active')",
                f"{PREFIX}alloc-{lid}", ORG_ID, lid, PROSPECT_LIST, rep_a, admin, now_iso,
            )
        for lid in lead_contacts[135:140]:
            await conn.execute(
                "INSERT INTO work_allocations (id, organization_id, entity_type, entity_id, campaign_list_id, allocated_to_operator_id, allocated_by_operator_id, allocated_at, method, state) VALUES ($1,$2,'lead',$3,$4,$5,$6,$7,'legacy_migration','active')",
                f"{PREFIX}alloc-{lid}", ORG_ID, lid, PROSPECT_LIST, rep_a, admin, now_iso,
            )
            await conn.execute(
                "INSERT INTO contact_work_state (entity_type, entity_id, organization_id, parked_at, parked_note, created_at, updated_at) VALUES ('lead',$1,$2,$3,'Seeded parked seller prospect',$3,$3)",
                lid, ORG_ID, now_iso,
            )

        # Summary counts for the report
        counts = {}
        for table in ("agents", "buyers", "leads"):
            counts[table] = await conn.fetchval(f"SELECT COUNT(*) FROM {table} WHERE id LIKE $1", f"{PREFIX}%")
        available = await conn.fetchval(
            """
            SELECT COUNT(*) FROM agents c
            WHERE c.organization_id=$1 AND c.original_campaign_list_id=$2
              AND c.owner_operator_id IS NULL AND c.deleted_at IS NULL
              AND COALESCE(c.connection_status,'Cold')='Cold' AND c.do_not_contact=0
              AND NOT EXISTS (SELECT 1 FROM call_logs cl WHERE cl.agent_id=c.id)
              AND NOT EXISTS (SELECT 1 FROM contact_work_state ws WHERE ws.entity_type='agent' AND ws.entity_id=c.id AND (ws.needs_review=1 OR ws.first_outreach_completed_at IS NOT NULL OR ws.last_completed_outcome IS NOT NULL))
            """,
            ORG_ID, NASHVILLE_LIST,
        )
        print(json.dumps({
            "seeded": True,
            "prefix": PREFIX,
            "organization_id": ORG_ID,
            "campaigns": {
                "nashville_listing_agents": NASHVILLE_LIST,
                "archived_overlap": ARCHIVED_LIST,
                "homes_directory": DIRECTORY_LIST,
                "propwire_buyers": BUYER_LIST,
                "propwire_sellers": PROSPECT_LIST,
            },
            "counts": counts,
            "nashville_available_estimate": int(available or 0),
            "rep_a_allocated": len(rep_a_contact_ids),
            "rep_b_allocated": len(rep_b_contact_ids),
            "accounts": {
                "admin": "admin",
                "rep_a": "phase2.qa.rep.a",
                "rep_b": "phase2.qa.rep.b",
                "password_source": "SEED_ADMIN_PASSWORD in backend/.env.test",
            },
            "continuous_allocation_org_enabled": True,
            "how_to_test": "Login admin; open Shared Inventory -> Agents -> Nashville Zillow campaign; Pull Contacts, Pull Selected or Pull & Dial; open My Work; open Workload as admin/manager; open Team -> Deactivate shows return-untouched option.",
        }, indent=2))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())


