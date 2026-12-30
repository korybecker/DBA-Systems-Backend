"""
backend/scripts/seed_phase4_qa.py

Phase 4 realistic local QA seed (LOCAL testdb only; idempotent for rows with
prefix `phase4-qa-` / usernames `phase4.qa.*`; preserves Phase 1-3E QA data).
Never calls external services; only synthetic database rows.

Seeds:
- QA manager and employees covering every responsibility preset (setter,
  full-cycle acquisitions, dispositions, transaction coordination, marketing/
  administration) plus an inactive/departed employee for historical retention.
- Prospective role history effective before all synthetic activity.
- Structured calls, technical failures, uncertain dispatches, meaningful
  conversations, appointments (completed/no-show/canceled/pending/reschedule),
  draft/offer/contract milestones and relationship development transitions.
- Deals at every lifecycle stage with multiple buyer pursuits, rejected
  negotiations, assignment signed, pending closing, closed (with actual fee/
  funds/costs and unknown-financial variants) and fell-through outcomes.
- Campaign imports, original attribution vs sourcing exposures, multi-market
  buyers, marketing/distribution/blast delivery activity and verified email
  reply; overdue/workload samples; organization analytics settings defaults.

Run:
  $env:APP_ENV='test'; $env:DOTENV_FILE='.env.test';
  backend/venv/Scripts/python backend/scripts/seed_phase4_qa.py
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

PREFIX = "phase4-qa-"
ORG_ID = "org-driven-by-assets"
CAMPAIGN_ID = f"{PREFIX}campaign-zillow-nashville"
EXPOSURE_CAMPAIGN_ID = f"{PREFIX}campaign-homes-exposure"
BATCH_ID = f"{PREFIX}import-batch"

ROLE_ACCOUNTS = {
    "manager": ("phase4.qa.manager", "manager", "administration", "administrator"),
    "setter": ("phase4.qa.setter", "employee", "acquisitions", "acquisitions_appointment_setter"),
    "fullcycle": ("phase4.qa.fullcycle", "employee", "acquisitions", "full_cycle_acquisitions_representative"),
    "dispo": ("phase4.qa.dispositions", "employee", "dispositions", "dispositions_representative"),
    "tc": ("phase4.qa.tc", "employee", "transaction_coordination", "transaction_coordinator"),
    "marketing": ("phase4.qa.marketing", "employee", "administration", "administrator"),
    "alumni": ("phase4.qa.alumni", "employee", "acquisitions", "full_cycle_acquisitions_representative"),
}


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
    if (
        "testdb" not in lower
        or not ("localhost" in lower or "127.0.0.1" in lower)
        or os.getenv("ALLOW_PRODUCTION_DATABASE_WRITES", "").lower() in ("1", "true", "yes")
    ):
        raise SystemExit("Refusing: only local isolated testdb is allowed.")
    os.environ["APP_ENV"] = "test"
    os.environ["DOTENV_FILE"] = ".env.test"
    # Phase 4 QA data intentionally models the pre-5D deal lifecycle. Run this
    # seed process on the documented Phase 5D-off compatibility path so legacy
    # Phase 4 accounts/stages can be restored without fabricating 5D evidence
    # or changing runtime authorization in the application.
    os.environ["PHASE5D_ENABLED"] = "false"
    return dsn


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def cleanup(conn: asyncpg.Connection) -> None:
    like = f"{PREFIX}%"
    like_users = "phase4.qa.%"
    qa_ops = [r["id"] for r in await conn.fetch("SELECT id FROM operators WHERE username LIKE $1", like_users)]
    # Remove Phase 4 child rows first; strictly scoped to Phase 4 QA evidence.
    for table, where, params in (
        ("email_reply_events", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("deal_events", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("deal_buyer_engagements", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("deals", "id LIKE $1 OR lead_id LIKE $1", (like,)),
        ("relationship_contributions", "id LIKE $1 OR lead_id LIKE $1 OR operator_id = ANY($2::TEXT[])", (like, qa_ops)),
        ("operator_role_history", "id LIKE $1 OR operator_id = ANY($2::TEXT[])", (like, qa_ops)),
        ("event_reschedule_history", "id LIKE $1 OR event_id LIKE $1", (like,)),
    ):
        try:
            await conn.execute(f"DELETE FROM {table} WHERE {where}", *params)
        except Exception:
            pass
    await conn.execute("DELETE FROM contact_meaningful_interactions WHERE id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM sms_messages WHERE id LIKE $1 OR conversation_id LIKE $1", like)
    await conn.execute("DELETE FROM sms_conversations WHERE id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM buyer_qualification_history WHERE id LIKE $1 OR buyer_id LIKE $1", like)
    await conn.execute("DELETE FROM email_reply_events WHERE lead_id LIKE $1", like)
    await conn.execute("DELETE FROM contact_work_state WHERE entity_id LIKE $1", like)
    await conn.execute("DELETE FROM work_allocations WHERE entity_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM relationship_status_history WHERE entity_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM lead_stage_history WHERE lead_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM events WHERE id LIKE $1 OR lead_id LIKE $1 OR agent_id LIKE $1 OR buyer_id LIKE $1", like)
    await conn.execute("DELETE FROM call_logs WHERE id LIKE $1 OR call_sid LIKE $2 OR lead_id LIKE $1 OR buyer_id LIKE $1 OR agent_id LIKE $1", like, "CA-phase4-qa-%")
    await conn.execute("DELETE FROM buyer_distributions WHERE id LIKE $1 OR lead_id LIKE $1", like)
    await conn.execute("DELETE FROM blast_recipients WHERE blast_id LIKE $1", like)
    await conn.execute("DELETE FROM blast_queue WHERE id LIKE $1 OR lead_id LIKE $1", like)
    await conn.execute("DELETE FROM marketing_sends WHERE entry_id LIKE $1", like)
    await conn.execute("DELETE FROM marketing_entries WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM campaign_memberships WHERE campaign_list_id LIKE $1 OR entity_id LIKE $1", like)
    await conn.execute("DELETE FROM campaign_import_batches WHERE campaign_list_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM buyer_markets WHERE buyer_id LIKE $1 OR id LIKE $1", like)
    await conn.execute("DELETE FROM leads WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM agents WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM buyers WHERE id LIKE $1", like)
    await conn.execute("DELETE FROM campaign_lists WHERE id LIKE $1", like)
    op_ids = [r["id"] for r in await conn.fetch("SELECT id FROM operators WHERE username LIKE $1", like_users)]
    if op_ids:
        for table, col in (
            ("operator_presence", "operator_id"),
            ("operator_call_occupancy", "operator_id"),
            ("active_call_sessions", "operator_id"),
            ("notifications", "recipient_operator_id"),
            ("notification_reads", "operator_id"),
            ("contact_reservations", "operator_id"),
            ("operator_departments", "operator_id"),
            ("operator_responsibilities", "operator_id"),
        ):
            try:
                await conn.execute(f"DELETE FROM {table} WHERE {col} = ANY($1::TEXT[])", op_ids)
            except Exception:
                pass
        # Preserve deterministic Phase 4 QA operator IDs because later QA
        # phases reference them; upsert their seed state below instead.


async def main() -> None:
    dsn = load_test_env()
    from db.environment import assert_safe_database_environment

    assert_safe_database_environment("seed")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        await cleanup(conn)
        now = datetime.now(timezone.utc)
        now_iso = iso(now)
        started_at = iso(now - timedelta(days=45))

        admin = await conn.fetchrow(
            "SELECT id, username, password_hash FROM operators WHERE organization_id=$1 AND username='admin' AND deleted_at IS NULL",
            ORG_ID,
        )
        if not admin:
            raise SystemExit("Seeded admin missing. Start backend with DOTENV_FILE=.env.test first.")
        password_hash = admin["password_hash"]

        # ── QA operators + current affiliations + prospective role history ──
        from core.departments import PRESETS
        from core.role_history import record_role_snapshot

        ops: dict[str, dict] = {}
        manager_id = f"{PREFIX}operator-manager"
        for key, (username, role, dept, preset_key) in ROLE_ACCOUNTS.items():
            op_id = f"{PREFIX}operator-{key}"
            is_active = 0 if key == "alumni" else 1
            await conn.execute(
                """
                INSERT INTO operators (
                    id, username, password_hash, created_at, first_name, last_name,
                    role, organization_id, is_active, primary_department,
                    prospect_dialer_access, agent_dialer_access, buyer_dialer_access,
                    receives_inbound_calls, manager_id
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,1,1,1,0,$11)
                ON CONFLICT (id) DO UPDATE SET
                    username = EXCLUDED.username,
                    password_hash = EXCLUDED.password_hash,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    role = EXCLUDED.role,
                    organization_id = EXCLUDED.organization_id,
                    is_active = EXCLUDED.is_active,
                    primary_department = EXCLUDED.primary_department,
                    prospect_dialer_access = EXCLUDED.prospect_dialer_access,
                    agent_dialer_access = EXCLUDED.agent_dialer_access,
                    buyer_dialer_access = EXCLUDED.buyer_dialer_access,
                    receives_inbound_calls = EXCLUDED.receives_inbound_calls,
                    manager_id = EXCLUDED.manager_id,
                    deleted_at = NULL
                """,
                op_id, username, password_hash, iso(now - timedelta(days=50)),
                key.title(), "QA", role, ORG_ID, is_active, dept,
                None if key == "manager" else manager_id,
            )
            preset = PRESETS[preset_key]
            responsibilities = list(preset["responsibilities"])
            for d in {dept}:
                await conn.execute(
                    "INSERT INTO operator_departments (operator_id, department_id, created_at) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    op_id, d, now_iso,
                )
            for r in responsibilities:
                await conn.execute(
                    "INSERT INTO operator_responsibilities (operator_id, responsibility_id, created_at) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    op_id, r, now_iso,
                )
            await record_role_snapshot(
                conn,
                organization_id=ORG_ID, operator_id=op_id,
                primary_department=dept, departments=[dept],
                responsibilities=responsibilities,
                changed_by_operator_id=admin["id"],
                change_source="qa_seed", effective_from=started_at, force=True,
            )
            ops[key] = {"id": op_id, "username": username}
        ops["admin"] = {"id": admin["id"], "username": "admin"}

        # ── Organization analytics settings defaults ───────────────────────
        await conn.execute(
            """
            INSERT INTO organization_analytics_settings (
                organization_id, timezone, ranking_thresholds_json,
                workload_thresholds_json, cohort_windows_json, updated_by_operator_id, updated_at
            ) VALUES ($1,'America/New_York',$2,$3,$4,$5,$6)
            ON CONFLICT (organization_id) DO UPDATE SET
                timezone=EXCLUDED.timezone,
                ranking_thresholds_json=EXCLUDED.ranking_thresholds_json,
                workload_thresholds_json=EXCLUDED.workload_thresholds_json,
                cohort_windows_json=EXCLUDED.cohort_windows_json,
                updated_by_operator_id=EXCLUDED.updated_by_operator_id,
                updated_at=EXCLUDED.updated_at
            """,
            ORG_ID,
            json.dumps({"valid_attempts": 20, "human_contacts": 20, "meaningful_conversations": 20, "eligible_appointments": 10, "eligible_offers": 5}),
            json.dumps({"unworked_business_days": 2, "worked_decision_business_days": 3}),
            json.dumps([30, 60, 90]),
            admin["id"], now_iso,
        )

        # ── Campaigns ──────────────────────────────────────────────────────
        for cid, name, source in (
            (CAMPAIGN_ID, "Phase 4 QA — Zillow Nashville Agents", "Zillow"),
            (EXPOSURE_CAMPAIGN_ID, "Phase 4 QA — Homes.com Nashville Exposure", "Homes.com"),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_lists (
                    id, name, created_at, organization_id, list_type, campaign_role,
                    market_city, market_state, source_channel
                ) VALUES ($1,$2,$3,$4,'AGENT','import_inventory','Nashville','TN',$5)
                """,
                cid, name, iso(now - timedelta(days=20)), ORG_ID, source,
            )
        await conn.execute(
            """
            INSERT INTO campaign_import_batches (
                id, organization_id, entity_type, campaign_list_id,
                imported_by_operator_id, rows_received, created_count,
                matched_existing_count, duplicate_count, invalid_count, created_at
            ) VALUES ($1,$2,'lead',$3,$4,50,30,10,6,4,$5)
            """,
            BATCH_ID, ORG_ID, CAMPAIGN_ID, admin["id"], iso(now - timedelta(days=8)),
        )

        # ── Leads (30) ─────────────────────────────────────────────────────
        lead_ids = []
        sources = ["Zillow", "zillow", "PropWire", "Unknown Source"]
        for i in range(30):
            lead_id = f"{PREFIX}lead-{i:02d}"
            lead_ids.append(lead_id)
            city, state = ("Nashville", "TN") if i % 3 != 0 else ("Austin", "TX")
            await conn.execute(
                """
                INSERT INTO leads (
                    id, source_url, address, owner_name, owner_phone, kanban_stage,
                    created_at, updated_at, organization_id, list_id, buyer_intent,
                    do_not_contact, city, state, lead_source, acquisition_source,
                    acquisition_method, original_campaign_list_id, acquired_at,
                    acquired_by_operator_id, assigned_representative_id
                ) VALUES ($1,'https://example.test/p4', $2, $3, $4, 'Prospect', $5, $5,
                          $6, $7, 0, 0, $8, $9, $10, $10, 'import', $11, $12, $13, $14)
                """,
                lead_id,
                f"{100 + i} Phase 4 QA Way, {city}, {state}",
                f"QA Owner {i:02d}",
                f"+1615557{i:04d}",
                iso(now - timedelta(days=20, minutes=i)),
                ORG_ID, CAMPAIGN_ID if i % 2 == 0 else None,
                city, state, sources[i % len(sources)],
                CAMPAIGN_ID if i % 2 == 0 else None,
                iso(now - timedelta(days=6)),
                ops["setter" if i % 2 == 0 else "fullcycle"]["id"],
                ops["setter" if i % 4 == 0 else "fullcycle"]["id"],
            )
            if i % 2 == 1:
                await conn.execute(
                    """
                    INSERT INTO campaign_memberships (
                        id, organization_id, entity_type, entity_id, campaign_list_id,
                        membership_kind, added_at
                    ) VALUES ($1,$2,'lead',$3,$4,'campaign_add',$5)
                    ON CONFLICT DO NOTHING
                    """,
                    f"{PREFIX}membership-{i:02d}", ORG_ID, lead_id,
                    EXPOSURE_CAMPAIGN_ID, iso(now - timedelta(days=3)),
                )

        # ── Agents (8) and Buyers (8, multiple markets) ────────────────────
        agent_ids = []
        for i in range(8):
            agent_id = f"{PREFIX}agent-{i:02d}"
            agent_ids.append(agent_id)
            await conn.execute(
                """
                INSERT INTO agents (
                    id, full_name, phone, email, email_status, is_scraped,
                    connection_status, created_at, updated_at, source,
                    organization_id, list_id, do_not_contact, owner_operator_id,
                    licensed_city, licensed_state, acquisition_source,
                    original_campaign_list_id, acquired_at
                ) VALUES ($1,$2,$3,$4,'unverified',1,'Cold',$5,$5,$6,$7,$8,0,$9,'Nashville','TN',$6,$8,$10)
                """,
                agent_id, f"QA Agent {i:02d}", f"+1615558{i:04d}", f"qa.agent{i}@example.test",
                iso(now - timedelta(days=10)), sources[i % 2], ORG_ID, CAMPAIGN_ID,
                ops["fullcycle" if i % 2 == 0 else "dispo"]["id"],
                iso(now - timedelta(days=5)),
            )
        buyer_ids = []
        for i in range(8):
            buyer_id = f"{PREFIX}buyer-{i:02d}"
            buyer_ids.append(buyer_id)
            await conn.execute(
                """
                INSERT INTO buyers (
                    id, organization_id, full_name, phone, email, source, created_at,
                    updated_at, list_id, assigned_representative_id, relationship_status,
                    do_not_contact, acquisition_source, origin_lead_source, acquired_at,
                    purchasing_availability, relationship_established_at, next_check_in_at
                ) VALUES ($1,$2,$3,$4,$5,'manual',$6,$6,$7,$8,'Cold',0,$9,$9,$10,$11,$12,$13)
                """,
                buyer_id, ORG_ID, f"QA Buyer {i:02d}", f"+1629555{i:04d}",
                f"qa.buyer{i}@example.test", iso(now - timedelta(days=9)),
                CAMPAIGN_ID, ops["dispo"]["id"], "zillow" if i < 4 else "PropWire",
                iso(now - timedelta(days=5)),
                "actively_buying" if i < 6 else "temporarily_paused",
                iso(now - timedelta(days=4)) if i < 3 else None,
                iso(now - timedelta(days=2)) if i == 0 else None,
            )
            await conn.execute(
                "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) VALUES ($1,$2,'Nashville','TN','manual_confirmation',$3)",
                f"{PREFIX}bm-a-{i}", buyer_id, now_iso,
            )
            if i < 4:
                await conn.execute(
                    "INSERT INTO buyer_markets (id,buyer_id,city,state,provenance,created_at) VALUES ($1,$2,'Austin','TX','manual_confirmation',$3)",
                    f"{PREFIX}bm-b-{i}", buyer_id, now_iso,
                )
            if i < 5:
                await conn.execute(
                    """
                    INSERT INTO buyer_qualification_history (
                        id, buyer_id, organization_id, actor_operator_id, actor_username,
                        action, changes, summary, created_at
                    ) VALUES ($1,$2,$3,$4,$5,'qualification_updated',$6,'Qualified QA buyer',$7)
                    """,
                    f"{PREFIX}qual-{i}", buyer_id, ORG_ID, ops["dispo"]["id"],
                    ops["dispo"]["username"],
                    json.dumps({"qualification_status": "qualified", "purchasing_availability": "actively_buying"}),
                    iso(now - timedelta(days=4)),
                )
                await conn.execute(
                    "UPDATE buyers SET qualified_at=$2, qualification_status='qualified', purchasing_availability='actively_buying' WHERE id=$1",
                    buyer_id, iso(now - timedelta(days=4)),
                )

        # ── Structured calls, failures, uncertain dispatches ───────────────
        async def add_call(
            actor_key: str, idx: int, *, outcome: str | None, outcome_state: str = "recorded",
            dispatch: str = "initiated", provider: str | None = "completed",
            created_at: datetime, lead_id: str | None = None, buyer_id: str | None = None,
        ) -> str:
            call_id = f"{PREFIX}call-{actor_key}-{idx:03d}"
            await conn.execute(
                """
                INSERT INTO call_logs (
                    id, call_sid, direction, duration, disposition, created_at,
                    business_outcome, outcome_state, outbound_dispatch_state,
                    provider_status, initiated_by_operator_id, operator_id,
                    lead_id, buyer_id, organization_id
                ) VALUES ($1,$2,'outbound',$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """,
                call_id, f"CA-phase4-qa-{actor_key}-{idx:03d}",
                60 if outcome == "productive_conversation" else 0,
                outcome or "Attempt", iso(created_at), outcome, outcome_state,
                dispatch, provider, ops[actor_key]["id"], ops[actor_key]["username"],
                lead_id, buyer_id, ORG_ID,
            )
            return call_id

        base = now - timedelta(days=2)
        # Appointments: 12 booked by setter for full-cycle, leads 00-11.
        appointment_leads = lead_ids[:12]
        appt_statuses = ["Completed"] * 8 + ["No Show", "No Show", "Canceled", "Pending"]
        appt_ids = []
        for i, (lead_id, status) in enumerate(zip(appointment_leads, appt_statuses)):
            eid = f"{PREFIX}event-{i:02d}"
            appt_ids.append(eid)
            booked_at = iso(base - timedelta(days=3, minutes=i * 10))
            event_time = iso(base + timedelta(hours=i))
            completed = status == "Completed"
            no_show = status == "No Show"
            await conn.execute(
                """
                INSERT INTO events (
                    id, lead_id, event_time, outcome_notes, status, created_at, updated_at,
                    operator_id, organization_id, assigned_operator_id, assigned_by_operator_id,
                    assigned_at, completed_by_operator_id, completed_at, event_purpose,
                    booked_by_operator_id, booked_at, no_show_at, conducted_by_operator_id,
                    no_show_by_operator_id, reschedule_count, rescheduled_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$6,$7,$8,$9,$10,$11,$12,$13,'appointment',$14,$15,$16,$17,$18,$19,$20)
                """,
                eid, lead_id, event_time,
                "Appointment held; seller interested in offer." if completed else ("Seller no-show." if no_show else "Booked appointment."),
                status, booked_at, ops["setter"]["username"], ORG_ID,
                ops["fullcycle"]["id"], ops["setter"]["id"], booked_at,
                ops["fullcycle"]["id"] if completed else None,
                event_time if completed else None,
                ops["setter"]["id"], booked_at,
                event_time if no_show else None,
                ops["fullcycle"]["id"] if completed else None,
                ops["setter"]["id"] if no_show else None,
                1 if i == 0 else 0, event_time if i == 0 else None,
            )
        await conn.execute(
            """
            INSERT INTO event_reschedule_history (
                id, organization_id, event_id, previous_event_time, new_event_time,
                rescheduled_by_operator_id, reason, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,'Seller requested new time',$7)
            """,
            f"{PREFIX}reschedule-0", ORG_ID, appt_ids[0],
            iso(base + timedelta(days=1)), iso(base + timedelta(hours=1)),
            ops["fullcycle"]["id"], iso(base - timedelta(days=1)),
        )

        # Setter calls: 24 valid (15 human, 9 no-answer), plus 2 technical failures + 1 uncertain
        setter_human_calls: list[tuple[str, int, str]] = []
        fullcycle_human_calls: list[tuple[str, int, str]] = []
        dispo_human_calls: list[tuple[str, int, str]] = []
        for i in range(24):
            cid = await add_call(
                "setter", i,
                outcome="productive_conversation" if i < 15 else "no_answer",
                created_at=base - timedelta(hours=i, minutes=5),
                lead_id=lead_ids[12 + (i % 12)],
            )
            if i < 15:
                setter_human_calls.append((cid, i, lead_ids[12 + (i % 12)]))
        for i in range(2):
            await add_call(
                "setter", 100 + i, outcome="failed", provider="failed",
                dispatch="failed", outcome_state="required",
                created_at=base - timedelta(hours=3, minutes=i),
                lead_id=lead_ids[12],
            )
        await add_call(
            "setter", 110, outcome=None, outcome_state="required",
            dispatch="uncertain", provider=None,
            created_at=base - timedelta(hours=2), lead_id=lead_ids[12],
        )
        # Full-cycle: 22 valid (12 human, 10 no-answer), plus 10 calls in legacy-less era
        for i in range(22):
            cid = await add_call(
                "fullcycle", i,
                outcome="productive_conversation" if i < 12 else "no_answer",
                created_at=base - timedelta(hours=i, minutes=10),
                lead_id=lead_ids[12 + (i % 12)],
            )
            if i < 12:
                fullcycle_human_calls.append((cid, i, lead_ids[12 + (i % 12)]))
        # Disposition calls to buyers: 12 human contacts
        for i in range(12):
            cid = await add_call(
                "dispo", i, outcome="productive_conversation",
                created_at=base - timedelta(hours=i, minutes=15),
                buyer_id=buyer_ids[i % 8],
            )
            dispo_human_calls.append((cid, i, buyer_ids[i % 8]))

        # ── Meaningful conversations ───────────────────────────────────────
        async def add_mi(
            actor_key: str, idx: int, entity_type: str, entity_id: str,
            hours_ago: float, *, source_type: str = "manual_conversation",
            source_id: str | None = None,
        ):
            await conn.execute(
                """
                INSERT INTO contact_meaningful_interactions (
                    id, organization_id, entity_type, entity_id, source_type,
                    source_id, notes, logged_by_operator_id, occurred_at, created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
                """,
                f"{PREFIX}mi-{actor_key}-{idx:03d}", ORG_ID, entity_type, entity_id,
                source_type, source_id, "QA meaningful conversation",
                ops[actor_key]["id"], iso(now - timedelta(hours=hours_ago)),
            )

        # Call-linked meaningful interactions for actual productive calls
        for idx, (cid, hour_i, lead_id) in enumerate(setter_human_calls):
            await add_mi("setter", idx, "lead", lead_id, 10 + hour_i, source_type="call", source_id=cid)
        for idx, (cid, hour_i, lead_id) in enumerate(fullcycle_human_calls[:8]):
            await add_mi("fullcycle", idx, "lead", lead_id, 12 + hour_i, source_type="call", source_id=cid)
        for idx, (cid, hour_i, buyer_id) in enumerate(dispo_human_calls[:6]):
            await add_mi("dispo", idx, "buyer", buyer_id, 8 + hour_i, source_type="call", source_id=cid)
        # Manual conversations (5 setter => 20 total meaningful for threshold)
        for i in range(5):
            await add_mi("setter", 200 + i, "lead", lead_ids[12 + (i % 12)], 20 + i)
        for i in range(2):
            await add_mi("fullcycle", 200 + i, "lead", lead_ids[12 + (i % 12)], 22 + i)
        for i in range(4):
            await add_mi("dispo", 200 + i, "buyer", buyer_ids[i % 8], 16 + i)

        # SMS-linked meaningful episode backed by real conversation/messages.
        sms_conv_id = f"{PREFIX}sms-conv-buyer-00"
        sms_out_id = f"{PREFIX}sms-out-001"
        sms_in_id = f"{PREFIX}sms-in-001"
        await conn.execute(
            """
            INSERT INTO sms_conversations (
                id, organization_id, entity_kind, entity_id, contact_phone,
                last_message_at, created_at, assigned_operator_id
            ) VALUES ($1,$2,'buyer',$3,$4,$5,$5,$6)
            """,
            sms_conv_id, ORG_ID, buyer_ids[0], "+16295550000",
            iso(now - timedelta(hours=7)), ops["dispo"]["id"],
        )
        for mid, direction, body, sender in (
            (sms_out_id, "outbound", "QA follow-up on your buyer criteria", ops["dispo"]["id"]),
            (sms_in_id, "inbound", "Yes, I am still actively buying in Nashville", None),
        ):
            await conn.execute(
                """
                INSERT INTO sms_messages (
                    id, conversation_id, direction, body, status, created_at,
                    organization_id, sender_operator_id, origin, is_batch, provider_status
                ) VALUES ($1,$2,$3,$4,'sent',$5,$6,$7,'manual',0,'delivered')
                """,
                mid, sms_conv_id, direction, body,
                iso(now - timedelta(hours=6 if direction == "inbound" else 7)),
                ORG_ID, sender,
            )
        await add_mi("dispo", 300, "buyer", buyer_ids[0], 6, source_type="sms_episode", source_id=sms_in_id)

        # Relationship meaningful interactions (manual conversation records).
        for i in range(5):
            await add_mi("dispo", 50 + i, "buyer", buyer_ids[i], 5 + i)
        await add_mi("fullcycle", 60, "agent", agent_ids[0], 6)

        # Acquisition milestones (drafts, offers, contracts)
        full_user = ops["fullcycle"]["username"]
        for i in range(10):
            lead_id = lead_ids[i]
            draft_at = iso(now - timedelta(days=4, hours=i))
            await conn.execute(
                """
                INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                VALUES ($1,$2,'Prospect','Draft Sent',$3,$4)
                """,
                str(uuid.uuid4()), lead_id, full_user, draft_at,
            )
            if i < 8:
                offer_at = iso(now - timedelta(days=3, hours=i))
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1,$2,'Draft Sent','Offer Submitted',$3,$4)
                    """,
                    str(uuid.uuid4()), lead_id, full_user, offer_at,
                )
                await conn.execute(
                    "UPDATE leads SET draft_sent_at=$2, offer_submitted_at=$3, offer_price=$4 WHERE id=$1",
                    lead_id, draft_at, offer_at, 18_000_000 + i * 500_000,
                )
            else:
                await conn.execute("UPDATE leads SET draft_sent_at=$2 WHERE id=$1", lead_id, draft_at)
            if i < 7:
                contract_at = iso(now - timedelta(days=2, hours=i))
                await conn.execute(
                    """
                    UPDATE leads
                    SET kanban_stage='Under Contract', contract_signed_at=$2,
                        offer_submitted_at=COALESCE(offer_submitted_at,$2),
                        offer_price=COALESCE(offer_price,$3), updated_at=$2
                    WHERE id=$1
                    """,
                    lead_id, contract_at, 18_000_000 + i * 500_000,
                )
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage, operator_id, changed_at)
                    VALUES ($1,$2,'Offer Submitted','Under Contract',NULL,$3)
                    """,
                    str(uuid.uuid4()), lead_id, contract_at,
                )
                # Evidence-backed contract contribution from the full-cycle rep
                await conn.execute(
                    """
                    INSERT INTO relationship_contributions (
                        id, organization_id, entity_type, entity_id, lead_id, operator_id,
                        contribution_type, source_type, source_id, occurred_at,
                        attribution_basis, metadata_json, created_at
                    ) VALUES ($1,$2,'lead',$3,$3,$4,'acquisition_contract_secured','document',$5,$6,'recorded',$7,$6)
                    ON CONFLICT (source_type, source_id, operator_id, contribution_type) DO NOTHING
                    """,
                    str(uuid.uuid4()), ORG_ID, lead_id, ops["fullcycle"]["id"],
                    f"{PREFIX}document-contract-{i:02d}", contract_at,
                    json.dumps({"evidence": "qa_contract_document"}),
                )

        # ── Relationship development history + maintenance ────────────────
        async def rel_history(entity_type: str, entity_id: str, prev: str | None, new: str, actor_key: str, days_ago: int):
            await conn.execute(
                """
                INSERT INTO relationship_status_history (
                    id, organization_id, entity_type, entity_id, previous_status,
                    new_status, changed_by_operator_id, created_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                """,
                f"{PREFIX}relhist-{uuid.uuid4().hex[:8]}", ORG_ID, entity_type, entity_id,
                prev, new, ops[actor_key]["id"], iso(now - timedelta(days=days_ago)),
            )

        await rel_history("agent", agent_ids[0], None, "Nurture", "setter", 3)
        await rel_history("agent", agent_ids[0], "Nurture", "Active", "fullcycle", 2)
        await rel_history("agent", agent_ids[1], None, "Nurture", "dispo", 3)
        await rel_history("buyer", buyer_ids[1], "Dormant", "Active", "dispo", 2)
        await rel_history("buyer", buyer_ids[2], None, "Nurture", "dispo", 2)
        await conn.execute(
            "UPDATE agents SET connection_status='Active', relationship_established_at=$2, next_check_in_at=$3 WHERE id=$1",
            agent_ids[0], iso(now - timedelta(days=2)), iso(now + timedelta(days=5)),
        )
        await conn.execute(
            "UPDATE buyers SET relationship_status='Active', relationship_established_at=$2, next_check_in_at=$3, last_meaningful_interaction_at=$4 WHERE id=$1",
            buyer_ids[1], iso(now - timedelta(days=2)), iso(now - timedelta(days=2)), iso(now - timedelta(days=1)),
        )
        await conn.execute(
            "UPDATE buyers SET relationship_status='Nurture', relationship_established_at=$2, next_check_in_at=$3 WHERE id=$1",
            buyer_ids[2], iso(now - timedelta(days=2)), iso(now + timedelta(days=3)),
        )

        # ── Deal lifecycle across all stages ──────────────────────────────
        from deals.schemas import DealUpdateRequest, BuyerEngagementCreateRequest, BuyerEngagementUpdateRequest, EmailReplyCreateRequest
        from deals.service import DealService

        deal_service = DealService(conn)
        dispo_id = ops["dispo"]["id"]
        tc_id = ops["tc"]["id"]

        # Lead 00: buyer interest with multiple pursuing buyers; one loses
        await deal_service.upsert_deal(ORG_ID, lead_ids[0], DealUpdateRequest(stage="buyer_interest"), dispo_id)
        await deal_service.create_engagement(ORG_ID, lead_ids[0], BuyerEngagementCreateRequest(buyer_id=buyer_ids[0], status="interested", channel="call", notes="QA buyer pursuing"), dispo_id)
        e_rej = await deal_service.create_engagement(ORG_ID, lead_ids[0], BuyerEngagementCreateRequest(buyer_id=buyer_ids[1], status="offer_made", channel="email", offer_amount=260000), dispo_id)
        await deal_service.update_engagement(ORG_ID, e_rej["engagement"]["id"], BuyerEngagementUpdateRequest(status="offer_rejected", notes="Buyer rejected terms"), dispo_id)

        # Lead 01: negotiating, assignment pending
        await deal_service.upsert_deal(ORG_ID, lead_ids[1], DealUpdateRequest(stage="negotiating"), dispo_id)
        await deal_service.create_engagement(ORG_ID, lead_ids[1], BuyerEngagementCreateRequest(buyer_id=buyer_ids[2], status="negotiating", channel="call", notes="Negotiating assignment terms"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[1], DealUpdateRequest(stage="assignment_pending", assignment_buyer_id=buyer_ids[2], expected_assignment_fee=9000), dispo_id)

        # Lead 02: assignment signed (selected buyer engagement recorded first)
        await deal_service.create_engagement(ORG_ID, lead_ids[2], BuyerEngagementCreateRequest(buyer_id=buyer_ids[3], status="selected", channel="call", offer_amount=270000, notes="Selected buyer for assignment"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[2], DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer_ids[3], buyer_assignment_price=270000, expected_assignment_fee=9500, actual_assignment_fee=9500, assignment_signed_at=iso(now - timedelta(days=1)), financing_structure="Standard assignment"), dispo_id)

        # Lead 03: pending closing
        await deal_service.create_engagement(ORG_ID, lead_ids[3], BuyerEngagementCreateRequest(buyer_id=buyer_ids[4], status="selected", channel="call", offer_amount=275000, notes="Selected buyer pending closing"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[3], DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer_ids[4], buyer_assignment_price=275000, expected_assignment_fee=10000, closing_coordinator_operator_id=tc_id, closing_target_date=(now + timedelta(days=4)).date().isoformat(), assignment_signed_at=iso(now - timedelta(days=1))), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[3], DealUpdateRequest(stage="pending_closing"), tc_id)

        # Lead 04 (also a setter-booked appointment lead): fully closed with actual financials + email reply
        await deal_service.create_engagement(ORG_ID, lead_ids[4], BuyerEngagementCreateRequest(buyer_id=buyer_ids[0], status="selected", channel="call", offer_amount=285000, notes="Selected buyer"), dispo_id)
        await deal_service.create_engagement(ORG_ID, lead_ids[4], BuyerEngagementCreateRequest(buyer_id=buyer_ids[5], status="offer_withdrawn", channel="email", offer_amount=275000, notes="Unsuccessful pursuit"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[4], DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer_ids[0], buyer_assignment_price=285000, expected_assignment_fee=10000, actual_assignment_fee=9500, closing_coordinator_operator_id=tc_id, closing_target_date=(now - timedelta(days=2)).date().isoformat(), assignment_signed_at=iso(now - timedelta(days=2))), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[4], DealUpdateRequest(stage="closed", closed_at=iso(now - timedelta(hours=12)), actual_assignment_costs=500, funds_received=7000, funds_received_at=iso(now - timedelta(hours=6))), tc_id)
        await deal_service.record_email_reply(ORG_ID, lead_ids[4], EmailReplyCreateRequest(buyer_id=buyer_ids[0], from_email="qa.buyer0@example.test", subject="Re: Assignment agreement", evidence_note="Verified buyer reply in shared mailbox"), dispo_id)

        # Lead 05: fell through
        await deal_service.upsert_deal(ORG_ID, lead_ids[5], DealUpdateRequest(stage="negotiating"), dispo_id)
        await deal_service.create_engagement(ORG_ID, lead_ids[5], BuyerEngagementCreateRequest(buyer_id=buyer_ids[6], status="negotiating", channel="call", notes="Buyer paused"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[5], DealUpdateRequest(stage="fell_through", fell_through_reason="Buyer financing fell through"), dispo_id)

        # Lead 06: closed but financial values partially unknown (unknown stays null)
        await deal_service.create_engagement(ORG_ID, lead_ids[6], BuyerEngagementCreateRequest(buyer_id=buyer_ids[7], status="selected", channel="manual", notes="Selected buyer, financials pending"), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[6], DealUpdateRequest(stage="assignment_signed", assignment_buyer_id=buyer_ids[7], expected_assignment_fee=8500, closing_coordinator_operator_id=tc_id, assignment_signed_at=iso(now - timedelta(days=1))), dispo_id)
        await deal_service.upsert_deal(ORG_ID, lead_ids[6], DealUpdateRequest(stage="closed", closed_at=iso(now - timedelta(hours=8))), tc_id)

        # ── Marketing / distribution / email delivery ──────────────────────
        marketing_id = ops["marketing"]["id"]
        marketing_user = ops["marketing"]["username"]
        entry_id = f"{PREFIX}marketing-entry"
        await conn.execute(
            """
            INSERT INTO marketing_entries (
                id, organization_id, kind, title, lead_id, market_city, market_state,
                status, created_by, created_at, updated_at
            ) VALUES ($1,$2,'buyer_broadcast','QA Buyer Broadcast',$3,'Nashville','TN','active',$4,$5,$5)
            """,
            entry_id, ORG_ID, lead_ids[4], marketing_user, iso(now - timedelta(days=1)),
        )
        for idx, (status, sent_at, suppressed_at) in enumerate((
            ("sent", iso(now - timedelta(hours=20)), None),
            ("sent", iso(now - timedelta(hours=19)), None),
            ("failed", iso(now - timedelta(hours=18)), None),
            ("skipped", None, iso(now - timedelta(hours=17))),
        )):
            await conn.execute(
                """
                INSERT INTO marketing_sends (
                    id, entry_id, organization_id, audience, buyer_id, recipient_email,
                    recipient_name, status, created_at, sent_at, suppressed_at, suppressed_reason
                ) VALUES ($1,$2,$3,'buyer',$4,$5,$6,$7,$8,$9,$10,$11)
                """,
                f"{PREFIX}send-{idx}", entry_id, ORG_ID, buyer_ids[idx],
                f"qa.buyer{idx}@example.test", f"QA Buyer {idx:02d}", status,
                iso(now - timedelta(days=1)), sent_at, suppressed_at,
                "unsubscribed" if suppressed_at else None,
            )
        dist_id = f"{PREFIX}distribution-closed"
        await conn.execute(
            """
            INSERT INTO buyer_distributions (
                id, organization_id, lead_id, contract_key, buyer_asking_price_cents,
                property_description, sale_basis, created_by, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,28500000,'QA deal buyer distribution','assignable_contract',$5,$6,$6)
            """,
            dist_id, ORG_ID, lead_ids[4], f"{PREFIX}contract-key", marketing_user, iso(now - timedelta(days=1)),
        )
        blast_id = f"{PREFIX}blast-closed"
        await conn.execute(
            """
            INSERT INTO blast_queue (
                id, lead_id, organization_id, status, recipient_count, sent_count,
                created_at, distribution_id, subject, html_body, approved_by, approved_at,
                suppressed_count, failed_count
            ) VALUES ($1,$2,$3,'completed',3,2,$4,$5,'QA Deal Available','<p>Deal</p>',$6,$7,1,1)
            """,
            blast_id, lead_ids[4], ORG_ID, iso(now - timedelta(days=1)),
            dist_id, marketing_user, iso(now - timedelta(hours=22)),
        )
        for idx, status in enumerate(("sent", "sent", "failed")):
            await conn.execute(
                """
                INSERT INTO blast_recipients (
                    id, blast_id, buyer_id, email, status, sent_at, suppressed_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7)
                """,
                f"{PREFIX}blast-recipient-{idx}", blast_id, buyer_ids[idx],
                f"qa.buyer{idx}@example.test", status,
                iso(now - timedelta(hours=21)) if status == "sent" else None,
                iso(now - timedelta(hours=20)) if idx == 2 else None,
            )

        # ── Workload / neglect / overdue samples ───────────────────────────
        # Unworked active allocation aged beyond threshold (lead 29 has no calls)
        await conn.execute(
            """
            INSERT INTO work_allocations (
                id, organization_id, entity_type, entity_id, allocated_to_operator_id,
                allocated_by_operator_id, method, state, allocated_at
            ) VALUES ($1,$2,'lead',$3,$4,$5,'manager','active',$6)
            """,
            f"{PREFIX}allocation-unworked", ORG_ID, lead_ids[29],
            ops["setter"]["id"], ops["manager"]["id"], iso(now - timedelta(days=5)),
        )
        # Worked contact requiring decision (no next action / commitment)
        await conn.execute(
            """
            INSERT INTO contact_work_state (
                entity_type, entity_id, organization_id, first_outreach_completed_at,
                last_completed_attempt_at, last_completed_outcome, created_at, updated_at
            ) VALUES ('lead',$1,$2,$3,$4,'no_answer',$5,$5)
            """,
            lead_ids[28], ORG_ID, iso(now - timedelta(days=10)),
            iso(now - timedelta(days=6)), iso(now - timedelta(days=10)),
        )
        await conn.execute(
            "UPDATE leads SET assigned_representative_id=$2 WHERE id=$1",
            lead_ids[28], ops["fullcycle"]["id"],
        )
        # Overdue pending event for setter (callback/commitment)
        await conn.execute(
            """
            INSERT INTO events (
                id, lead_id, event_time, outcome_notes, status, created_at, updated_at,
                operator_id, organization_id, assigned_operator_id, assigned_by_operator_id,
                assigned_at, event_purpose
            ) VALUES ($1,$2,$3,'Overdue QA callback','Pending',$4,$4,$5,$6,$7,$7,$4,'callback')
            """,
            f"{PREFIX}event-overdue-callback", lead_ids[27],
            iso(now - timedelta(days=2)), iso(now - timedelta(days=5)),
            ops["setter"]["username"], ORG_ID, ops["setter"]["id"],
        )

        # ── Inactive/departed historical contribution example ──────────────
        await conn.execute(
            """
            INSERT INTO call_logs (
                id, call_sid, direction, duration, disposition, created_at,
                business_outcome, outcome_state, outbound_dispatch_state,
                provider_status, initiated_by_operator_id, operator_id,
                lead_id, organization_id
            ) VALUES ($1,$2,'outbound',90,'Answered',$3,'productive_conversation','recorded','initiated','completed',$4,$5,$6,$7)
            """,
            f"{PREFIX}call-alumni-001", "CA-phase4-qa-alumni-001",
            iso(now - timedelta(days=4)), ops["alumni"]["id"],
            ops["alumni"]["username"], lead_ids[23], ORG_ID,
        )

        # ── Summary print (no secrets) ─────────────────────────────────────
        print(json.dumps({
            "seeded": True,
            "prefix": PREFIX,
            "usernames": {k: v[0] for k, v in ROLE_ACCOUNTS.items()},
            "password_source": "SEED_ADMIN_PASSWORD in backend/.env.test",
            "manager_scope": "phase4.qa.manager sees self + phase4.qa direct reports",
            "leads": len(lead_ids),
            "agents": len(agent_ids),
            "buyers": len(buyer_ids),
            "campaigns": [CAMPAIGN_ID, EXPOSURE_CAMPAIGN_ID],
            "deals": "all lifecycle stages (buyer_interest, negotiating, assignment_pending, assignment_signed, pending_closing, closed, fell_through)",
        }, indent=2))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
