"""
backend/scripts/seed_phase1_qa.py

Seed a clearly-marked Phase 1 manual-QA dataset into the LOCAL DEV database
(DATABASE_URL from backend/.env.test). Idempotent: every previous row created
by this script (IDs prefixed phase1-qa-) is removed and recreated.

Run:  DOTENV_FILE=.env.test backend/venv/Scripts/python backend/scripts/seed_phase1_qa.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_DIR / ".env.test")
sys.path.insert(0, str(BACKEND_DIR))

from db.environment import assert_safe_database_environment  # noqa: E402

PREFIX = "phase1-qa-"
ORG_ID = "org-driven-by-assets"

LIST_AGENTS = f"{PREFIX}nashville-agents"
LIST_DIRECTORY = f"{PREFIX}nashville-directory"
LIST_BUYERS = f"{PREFIX}nashville-buyers"
LIST_PROSPECTS = f"{PREFIX}nashville-prospects"


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


async def main() -> None:
    assert_safe_database_environment("seed")
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise SystemExit("DATABASE_URL missing in .env.test")
    if "testdb" not in dsn and os.getenv("ALLOW_NON_TEST_DB") != "1":
        raise SystemExit("Refusing to seed a non-test database (set ALLOW_NON_TEST_DB=1).")
    conn = await asyncpg.connect(dsn, statement_cache_size=0)
    try:
        now = datetime.now(timezone.utc)
        now_iso = iso(now)

        # Resolve active operators in the dev org for realistic ownership/assignment.
        ops = {
            row["username"]: row["id"]
            for row in await conn.fetch(
                "SELECT id, username FROM operators WHERE organization_id=$1 "
                "AND is_active=1 AND deleted_at IS NULL",
                ORG_ID,
            )
        }
        admin_id = next(
            (
                row["id"]
                for row in await conn.fetch(
                    "SELECT id FROM operators WHERE organization_id=$1 AND role='admin' "
                    "AND is_active=1 AND deleted_at IS NULL ORDER BY created_at LIMIT 1",
                    ORG_ID,
                )
            ),
            None,
        )
        rep_a = ops.get("caller.two@example.com")
        rep_b = ops.get("morgan.manager@example.com")
        if not rep_a and admin_id:
            rep_a = admin_id
        if not rep_b and admin_id:
            rep_b = admin_id
        if not admin_id and not rep_a:
            raise SystemExit("No active operator found in dev organization.")

        # ── Cleanup previous QA rows ────────────────────────────────────────
        qa_agent_ids = [
            f"{PREFIX}agent-directory-nurture",
            f"{PREFIX}agent-active-multi",
            f"{PREFIX}agent-cold-unassigned",
            f"{PREFIX}agent-disqualified",
            f"{PREFIX}agent-dormant",
        ]
        qa_buyer_ids = [
            f"{PREFIX}buyer-active-unqualified",
            f"{PREFIX}buyer-nurture-qualified",
            f"{PREFIX}buyer-disqualified",
        ]
        qa_lead_ids = [
            f"{PREFIX}lead-prospect-assigned",
            f"{PREFIX}lead-prospect-unassigned",
            f"{PREFIX}lead-pipeline",
        ]
        qa_list_ids = [LIST_AGENTS, LIST_DIRECTORY, LIST_BUYERS, LIST_PROSPECTS]

        await conn.execute(
            "DELETE FROM event_assignment_history WHERE event_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute("DELETE FROM contact_reservations WHERE entity_id LIKE $1", f"{PREFIX}%")
        await conn.execute("DELETE FROM events WHERE id LIKE $1", f"{PREFIX}%")
        await conn.execute(
            "DELETE FROM relationship_status_history WHERE entity_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM relationship_ownership_history WHERE entity_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute("DELETE FROM campaign_memberships WHERE entity_id LIKE $1", f"{PREFIX}%")
        await conn.execute(
            "DELETE FROM contact_acquisition_events WHERE entity_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute(
            "DELETE FROM contact_meaningful_interactions WHERE entity_id LIKE $1", f"{PREFIX}%"
        )
        await conn.execute("DELETE FROM leads WHERE id = ANY($1::TEXT[])", qa_lead_ids)
        await conn.execute("DELETE FROM agents WHERE id = ANY($1::TEXT[])", qa_agent_ids)
        await conn.execute("DELETE FROM buyers WHERE id = ANY($1::TEXT[])", qa_buyer_ids)
        await conn.execute("DELETE FROM campaign_lists WHERE id = ANY($1::TEXT[])", qa_list_ids)

        # ── Operator affiliations (descriptive metadata; access unchanged) ──
        if rep_b:
            await conn.execute(
                "UPDATE operators SET primary_department='dispositions' WHERE id=$1", rep_b
            )
            await conn.execute(
                "DELETE FROM operator_departments WHERE operator_id=$1", rep_b
            )
            await conn.execute(
                "DELETE FROM operator_responsibilities WHERE operator_id=$1", rep_b
            )
            for dept in ("dispositions", "acquisitions"):
                await conn.execute(
                    "INSERT INTO operator_departments (operator_id, department_id, created_at) "
                    "VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    rep_b, dept, now_iso,
                )
            for resp in (
                "buyer_outreach",
                "buyer_qualification",
                "buyer_relationship_management",
                "deal_marketing",
                "buyer_negotiation",
                "assignment_coordination",
                "contract_acquisition",
            ):
                await conn.execute(
                    "INSERT INTO operator_responsibilities (operator_id, responsibility_id, created_at) "
                    "VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    rep_b, resp, now_iso,
                )
        if rep_a:
            await conn.execute(
                "UPDATE operators SET primary_department='acquisitions' WHERE id=$1", rep_a
            )
            await conn.execute(
                "DELETE FROM operator_departments WHERE operator_id=$1", rep_a
            )
            await conn.execute(
                "DELETE FROM operator_responsibilities WHERE operator_id=$1", rep_a
            )
            await conn.execute(
                "INSERT INTO operator_departments (operator_id, department_id, created_at) "
                "VALUES ($1,'acquisitions',$2) ON CONFLICT DO NOTHING",
                rep_a, now_iso,
            )
            for resp in (
                "agent_outreach",
                "seller_outreach",
                "relationship_management",
                "preliminary_lead_qualification",
                "appointment_setting",
            ):
                await conn.execute(
                    "INSERT INTO operator_responsibilities (operator_id, responsibility_id, created_at) "
                    "VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                    rep_a, resp, now_iso,
                )

        # ── Campaign lists ─────────────────────────────────────────────────
        for lid, name, list_type, is_dir in (
            (LIST_AGENTS, "QA Phase 1: Nashville Campaign", "AGENT", 0),
            (LIST_DIRECTORY, "QA Phase 1: Nashville Directory", "AGENT", 1),
            (LIST_BUYERS, "QA Phase 1: Nashville Buyers", "BUYER", 0),
            (LIST_PROSPECTS, "QA Phase 1: Nashville Prospects", "PROSPECT", 0),
        ):
            await conn.execute(
                """
                INSERT INTO campaign_lists (id, name, created_at, organization_id,
                    list_type, is_directory, auto_prune)
                VALUES ($1,$2,$3,$4,$5,$6,0)
                """,
                lid, name, now_iso, ORG_ID, list_type, is_dir,
            )

        async def membership(entity_type, entity_id, list_id, origin="qa_seed"):
            await conn.execute(
                """
                INSERT INTO campaign_memberships (id, organization_id, entity_type,
                    entity_id, campaign_list_id, added_at, added_by_operator_id,
                    membership_origin)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT DO NOTHING
                """,
                f"{PREFIX}mem-{entity_type}-{entity_id}-{list_id}", ORG_ID,
                entity_type, entity_id, list_id, now_iso, rep_a, origin,
            )

        async def acquisition(entity_type, entity_id, method, source, actor,
                              acquired_at, evidence_key, metadata=None, supplementary=False):
            meta_json = json.dumps(metadata) if isinstance(metadata, dict) else metadata
            if not supplementary:
                table = {"agent": "agents", "buyer": "buyers", "lead": "leads"}[entity_type]
                await conn.execute(
                    f"UPDATE {table} SET acquisition_method=$1, acquisition_source=$2, "
                    "acquired_by_operator_id=$3, acquired_at=$4, referring_external=$5 "
                    "WHERE id=$6",
                    method, source, actor, acquired_at,
                    "Employee referral — QA dataset" if method == "referral" else None,
                    entity_id,
                )
            await conn.execute(
                """
                INSERT INTO contact_acquisition_events (id, organization_id, entity_type,
                    entity_id, acquisition_method, acquisition_source,
                    acquired_by_operator_id, acquired_at, metadata, evidence_key, created_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                ON CONFLICT DO NOTHING
                """,
                f"{PREFIX}acq-{entity_id}-{evidence_key}", ORG_ID, entity_type,
                entity_id, method, source, actor, acquired_at,
                meta_json, evidence_key, acquired_at,
            )

        # ── Agents ─────────────────────────────────────────────────────────
        agent_rows = [
            # (id, name, status, owner, list_id, phone_type, source, acq_method,
            #  acq_source, established_days_ago, meaningful_days_ago, reason,
            #  override_days, notes)
            (
                f"{PREFIX}agent-directory-nurture", "Dana Directory", "Nurture", rep_a,
                "agent-nurture-list", "directory", "Homes.com",
                "directory_scrape", "Homes.com", 40, 10,
                "interested_in_working_with_dba", None,
                "Directory agent later promoted to personal cell.",
            ),
            (
                f"{PREFIX}agent-active-multi", "Alex Active", "Active", rep_b,
                "agent-active-deals-list", "direct", "Zillow",
                "directory_scrape", "Homes.com", 120, 5, None, None,
                "Directory origin; later rediscovered through Zillow listing.",
            ),
            (
                f"{PREFIX}agent-cold-unassigned", "Casey Cold", "Cold", None,
                LIST_AGENTS, "direct", "Zillow",
                "listing_scrape", "Zillow", None, None, None, None,
                "Unassigned cold listing agent — shared dialer eligible.",
            ),
            (
                f"{PREFIX}agent-disqualified", "Drew Disqualified", "Disqualified", rep_a,
                LIST_AGENTS, "direct", "Zillow",
                "listing_scrape", "Zillow", 60, 30,
                "invalid_commercial_fit", None,
                "Disqualified — excluded from proactive dialing across all campaigns.",
            ),
            (
                f"{PREFIX}agent-dormant", "Dorian Dormant", "Dormant", rep_b,
                None, "direct", "Referral",
                "referral", None, 200, 80, None,
                (now + timedelta(days=14)).isoformat(),
                "Dormant with explicit future check-in override.",
            ),
        ]
        for (
            aid, name, status, owner, list_id, phone_type, source, method, src,
            est_days, meaningful_days, reason, override, desc,
        ) in agent_rows:
            created = iso(now - timedelta(days=max(est_days or 5, 5) + 10))
            established = iso(now - timedelta(days=est_days)) if est_days else None
            changed = established or created
            meaningful = (
                iso(now - timedelta(days=meaningful_days)) if meaningful_days else None
            )
            await conn.execute(
                """
                INSERT INTO agents (id, full_name, phone, email, created_at, updated_at,
                    source, organization_id, list_id, connection_status, do_not_contact,
                    owner_operator_id, phone_type, description,
                    relationship_established_at, relationship_status_changed_at,
                    relationship_status_reason, last_meaningful_interaction_at,
                    next_check_in_at, is_scraped)
                VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,0,$10,$11,$12,$13,$14,$15,$16,$17,$18)
                """,
                aid, name, f"+1615555{abs(hash(aid)) % 9000 + 1000}",
                f"{name.split()[0].lower()}.{name.split()[1].lower()}@example.test",
                created, source, ORG_ID, list_id, status, owner, phone_type, desc,
                established, changed, reason, meaningful, override,
                1 if method == "listing_scrape" else 0,
            )
            await acquisition("agent", aid, method, src, rep_a, created, f"origin-{aid}")
            await membership("agent", aid, LIST_AGENTS)
            if method == "directory_scrape" or aid.endswith("directory-nurture"):
                await membership("agent", aid, LIST_DIRECTORY)
            if aid.endswith("active-multi"):
                await acquisition(
                    "agent", aid, "listing_scrape", "Zillow", rep_b,
                    iso(now - timedelta(days=15)), f"listing-zillow-{aid}",
                    metadata={"listing_address": "210 Music Row, Nashville, TN"},
                    supplementary=True,
                )
            await conn.execute(
                """
                INSERT INTO relationship_status_history (id, organization_id, entity_type,
                    entity_id, previous_status, new_status, reason, notes,
                    changed_by_operator_id, trigger_source, created_at)
                VALUES ($1,$2,'agent',$3,$4,$5,$6,$7,$8,'qa_seed',$9)
                """,
                f"{PREFIX}relhist-{aid}", ORG_ID, aid,
                "Cold" if status != "Cold" else None, status, reason, None,
                owner or rep_a, changed,
            )
            if status in ("Nurture", "Active", "Dormant"):
                await conn.execute(
                    """
                    INSERT INTO agent_status_history (id, agent_id, from_status, to_status,
                        operator_id, changed_at)
                    VALUES ($1,$2,$3,$4,$5,$6)
                    """,
                    f"{PREFIX}aghist-{aid}", aid, "Cold", status,
                    "caller.two@example.com", changed,
                )
            if owner:
                await conn.execute(
                    """
                    INSERT INTO relationship_ownership_history (id, organization_id,
                        entity_type, entity_id, previous_owner_operator_id,
                        new_owner_operator_id, changed_by_operator_id, action,
                        trigger_source, created_at)
                    VALUES ($1,$2,'agent',$3,NULL,$4,$5,'assigned','qa_seed',$6)
                    """,
                    f"{PREFIX}ownhist-{aid}", ORG_ID, aid, owner, owner, changed,
                )

        # Two outstanding commitments on Dana: one overdue and one upcoming,
        # both scheduled by caller.two and assigned to morgan.manager.
        followup_id = f"{PREFIX}event-followup-nurture"
        overdue_id = f"{PREFIX}event-overdue-nurture"
        await conn.execute(
            """
            INSERT INTO events (id, event_time, status, outcome_notes,
                operator_id, created_at, updated_at, organization_id,
                agent_id, assigned_operator_id, assigned_by_operator_id, assigned_at)
            VALUES ($1,$2,'Pending',$3,$4,$5,$5,$6,$7,$8,$9,$5)
            """,
            followup_id,
            iso(now + timedelta(days=2, hours=3)),
            "Confirm future inventory interest (scheduled by another rep).",
            "caller.two@example.com", now_iso, ORG_ID,
            qa_agent_ids[0], rep_b, rep_a,
        )
        await conn.execute(
            """
            INSERT INTO events (id, event_time, status, outcome_notes,
                operator_id, created_at, updated_at, organization_id,
                agent_id, assigned_operator_id, assigned_by_operator_id, assigned_at)
            VALUES ($1,$2,'Pending',$3,$4,$5,$5,$6,$7,$8,$9,$5)
            """,
            overdue_id,
            iso(now - timedelta(days=2)),
            "Overdue callback from last week.",
            "caller.two@example.com", now_iso, ORG_ID,
            qa_agent_ids[0], rep_b, rep_a,
        )
        for eid in (followup_id, overdue_id):
            await conn.execute(
                """
                INSERT INTO event_assignment_history (id, event_id, previous_assignee_operator_id,
                    new_assignee_operator_id, assigned_by_operator_id, assigned_at)
                VALUES ($1,$2,NULL,$3,$4,$5)
                """,
                f"{PREFIX}assignhist-{eid}", eid, rep_b, rep_a, now_iso,
            )

        # Durable meaningful-interaction records with real source references
        # (manual, call, SMS) to verify UI/logging + dedupe behavior.
        conversation_rows = [
            (
                f"{PREFIX}mi-manual-dana", ORG_ID, "agent", qa_agent_ids[0],
                "manual_conversation", None,
                "Discussed future inventory plans; asked for a Spring follow-up.",
                rep_a, iso(now - timedelta(days=10)),
            ),
            (
                f"{PREFIX}mi-call-alex", ORG_ID, "agent", qa_agent_ids[1],
                "call", f"{PREFIX}call-sid-alex",
                "Confirmed active listing pipeline and interest in offers.",
                rep_b, iso(now - timedelta(days=5)),
            ),
            (
                f"{PREFIX}mi-sms-bailey", ORG_ID, "buyer", qa_buyer_ids[0],
                "sms", f"{PREFIX}sms-msg-bailey",
                "Replied asking to pause purchasing until next quarter.",
                rep_a, iso(now - timedelta(days=8)),
            ),
        ]
        for row in conversation_rows:
            await conn.execute(
                """
                INSERT INTO contact_meaningful_interactions (id, organization_id,
                    entity_type, entity_id, source_type, source_id, notes,
                    logged_by_operator_id, occurred_at, created_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                ON CONFLICT DO NOTHING
                """,
                *row, row[-1],
            )

        # ── Buyers ─────────────────────────────────────────────────────────
        buyer_rows = [
            # (id, name, relationship, owner, list_id, qualification,
            #  availability, source, acq_method, acq_source, est_days,
            #  meaningful_days, reason)
            (
                f"{PREFIX}buyer-active-unqualified", "Bailey Active-Paused", "Active",
                rep_a, "buyer-active-deals-list", "unqualified",
                "temporarily_paused", "import", "csv_import", "PropWire", 50, 8, None,
            ),
            (
                f"{PREFIX}buyer-nurture-qualified", "Nora Nurture-Qualified", "Nurture",
                rep_b, "buyer-nurture-list", "qualified", "actively_buying",
                "public_form", "website_registration", "Driven By Assets", 90, 20,
                "future_purchasing_availability",
            ),
            (
                f"{PREFIX}buyer-disqualified", "Quinn Disqualified", "Disqualified",
                None, LIST_BUYERS, "unqualified", "unknown",
                "manual", "manual_entry", None, 70, None,
                "irrelevant_business_activity",
            ),
        ]
        for (
            bid, name, relationship, owner, list_id, qualification, availability,
            source, method, src, est_days, meaningful_days, reason,
        ) in buyer_rows:
            created = iso(now - timedelta(days=est_days + 5))
            established = iso(now - timedelta(days=est_days)) if relationship != "Cold" else None
            changed = established or created
            meaningful = iso(now - timedelta(days=meaningful_days)) if meaningful_days else None
            await conn.execute(
                """
                INSERT INTO buyers (id, organization_id, full_name, phone, email,
                    source, created_at, updated_at, list_id,
                    assigned_representative_id, do_not_contact,
                    qualification_status, purchasing_availability,
                    proof_of_funds_status, relationship_status,
                    relationship_established_at, relationship_status_changed_at,
                    relationship_status_reason, last_meaningful_interaction_at,
                    is_nationwide)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$7,$8,$9,0,$10,$11,'unknown',$12,$13,$14,$15,$16,0)
                """,
                bid, ORG_ID, name, f"+1615555{abs(hash(bid)) % 9000 + 1000}",
                f"{name.split()[0].lower()}@example.test", source, created,
                list_id, owner, qualification, availability, relationship,
                established, changed, reason, meaningful,
            )
            await acquisition("buyer", bid, method, src, rep_a, created, f"origin-{bid}")
            await membership("buyer", bid, LIST_BUYERS)
            await conn.execute(
                """
                INSERT INTO relationship_status_history (id, organization_id, entity_type,
                    entity_id, previous_status, new_status, reason, changed_by_operator_id,
                    trigger_source, created_at)
                VALUES ($1,$2,'buyer',$3,'Cold',$4,$5,$6,'qa_seed',$7)
                """,
                f"{PREFIX}relhist-{bid}", ORG_ID, bid, relationship, reason,
                owner or rep_a, changed,
            )
            if owner:
                await conn.execute(
                    """
                    INSERT INTO relationship_ownership_history (id, organization_id,
                        entity_type, entity_id, previous_owner_operator_id,
                        new_owner_operator_id, changed_by_operator_id, action,
                        trigger_source, created_at)
                    VALUES ($1,$2,'buyer',$3,NULL,$4,$5,'assigned','qa_seed',$6)
                    """,
                    f"{PREFIX}ownhist-{bid}", ORG_ID, bid, owner, owner, changed,
                )

        # ── Seller prospects (leads) ───────────────────────────────────────
        lead_rows = [
            # (id, address, stage, owner name, rep assigned, source, method, src)
            (
                f"{PREFIX}lead-prospect-assigned", "101 QA Lane, Nashville, TN",
                "Prospect", "Sally Seller", rep_a, "Zillow", "listing_scrape", "Zillow",
            ),
            (
                f"{PREFIX}lead-prospect-unassigned", "202 QA Loop, Nashville, TN",
                "Prospect", "Sam Seller", None, "Propwire Buyer", "csv_import", "PropWire",
            ),
            (
                f"{PREFIX}lead-pipeline", "303 QA Court, Nashville, TN",
                "Ingested", "Pat Property", rep_b, "Website",
                "website_registration", "Driven By Assets",
            ),
        ]
        for idx, (lid, address, stage, owner_name, assigned, lead_source, method, src) in enumerate(
            lead_rows
        ):
            created = iso(now - timedelta(days=12 + idx * 3))
            await conn.execute(
                """
                INSERT INTO leads (id, source_url, address, owner_name, owner_phone,
                    lead_source, kanban_stage, created_at, updated_at, organization_id,
                    list_id, buyer_intent, do_not_contact, assigned_representative_id,
                    agent_id)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,$9,$10,0,0,$11,$12)
                """,
                lid, f"https://example.test/listing/{lid}", address,
                owner_name, f"+1615555{abs(hash(lid)) % 9000 + 1000}",
                lead_source, stage, created, ORG_ID,
                LIST_PROSPECTS, assigned,
                qa_agent_ids[0] if idx == 0 else None,
            )
            await acquisition("lead", lid, method, src, rep_a, created, f"origin-{lid}")
            await membership("lead", lid, LIST_PROSPECTS)
            if assigned:
                await conn.execute(
                    """
                    INSERT INTO relationship_ownership_history (id, organization_id,
                        entity_type, entity_id, previous_owner_operator_id,
                        new_owner_operator_id, changed_by_operator_id, action,
                        trigger_source, created_at)
                    VALUES ($1,$2,'lead',$3,NULL,$4,$5,'assigned','qa_seed',$6)
                    """,
                    f"{PREFIX}ownhist-{lid}", ORG_ID, lid, assigned, rep_a, created,
                )
            if stage != "Prospect":
                await conn.execute(
                    """
                    INSERT INTO lead_stage_history (id, lead_id, from_stage, to_stage,
                        operator_id, changed_at)
                    VALUES ($1,$2,NULL,$3,NULL,$4)
                    ON CONFLICT DO NOTHING
                    """,
                    f"{PREFIX}stagehist-{lid}", lid, stage, created,
                )

        print("Seeded Phase 1 QA dataset:")
        print(f"  org: {ORG_ID}")
        print(f"  operators: rep_a={rep_a}, rep_b={rep_b}, admin={admin_id}")
        print(f"  lists: {LIST_AGENTS}, {LIST_DIRECTORY}, {LIST_BUYERS}, {LIST_PROSPECTS}")
        print(f"  agents: {', '.join(qa_agent_ids)}")
        print(f"  buyers: {', '.join(qa_buyer_ids)}")
        print(f"  leads: {', '.join(qa_lead_ids)}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
