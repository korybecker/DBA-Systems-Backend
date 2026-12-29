"""
backend/test_phase3_legacy_review_db.py

Focused Phase 3 legacy Needs Review preservation regressions:
- Assigning an unowned Cold contact with genuine historical outreach evidence
  from Needs Review keeps its worked/ambiguous classification (no empty
  work-state row can prove untouched status), keeps it out of My Work Queue and
  prevents Return Untouched / Shared Inventory availability without fabricating
  outcomes or timestamps.
- Ambiguous historical contacts remain discoverable for manager review when
  benign/empty work-state rows exist.
- Legitimate untouched returns still work after provider failures, parking /
  unparking and failed SMS delivery.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from test_phase3_corrections_db import _campaign, _iso, _phones, _user
from test_phase3_final_corrections_db import _alloc_contact, _cleanup
from inventory.eligibility import inventory_state_sql
from inventory.service import InventoryService
from work.service import WorkService
from work.state import reconcile_sms_message_work_state, record_provider_failure

_DOMAIN_TABLE = {"agent": "agents", "buyer": "buyers", "lead": "leads"}
_DOMAIN_CALL_COL = {"agent": "agent_id", "buyer": "buyer_id", "lead": "lead_id"}
_DOMAIN_LIST_TYPE = {"agent": "AGENT", "buyer": "BUYER", "lead": "PROSPECT"}


async def _legacy_contact(pool, seed, domain: str, idx: int, *, list_id=None):
    phone = _phones(seed, 40)[idx]
    if domain == "agent":
        contact_id = await seed.agent(f"legacy-a{idx}", phone, owner=None)
    elif domain == "buyer":
        contact_id = await seed.buyer(f"legacy-b{idx}", phone, owner=None)
    else:
        contact_id = await seed.lead(f"legacy-l{idx}", phone, owner=None, list_id=list_id)
    campaign_id = f"camp-legacy-{domain}-{idx}-{seed.tag}"
    async with pool.acquire() as c:
        exists = await c.fetchval("SELECT 1 FROM campaign_lists WHERE id=$1", campaign_id)
    if not exists:
        await _campaign(pool, seed.org_a, campaign_id, _DOMAIN_LIST_TYPE[domain])
    async with pool.acquire() as c:
        await c.execute(
            f"UPDATE {_DOMAIN_TABLE[domain]} SET original_campaign_list_id=$2 WHERE id=$1",
            contact_id, campaign_id,
        )
    return contact_id, campaign_id, phone


async def _insert_call_log(pool, seed, domain: str, contact_id: str, *, business_outcome: str = "no_answer",
                           disposition: str = "No Answer", dispatch_state: str | None = None):
    created_at = _iso(datetime.now(timezone.utc) - timedelta(days=2))
    async with pool.acquire() as c:
        await c.execute(
            f"""
            INSERT INTO call_logs (
                id, call_sid, {_DOMAIN_CALL_COL[domain]}, direction, created_at,
                organization_id, business_outcome, disposition, outbound_dispatch_state
            ) VALUES ($1,$2,$3,'outbound',$4,$5,$6,$7,$8)
            """,
            f"cl-{uuid.uuid4().hex[:12]}", f"CA-legacy-{uuid.uuid4().hex[:10]}",
            contact_id, created_at, seed.org_a, business_outcome, disposition, dispatch_state,
        )


async def _insert_empty_work_state(pool, seed, domain: str, contact_id: str, *, needs_review: int = 0):
    now = _iso(datetime.now(timezone.utc))
    async with pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO contact_work_state (
                entity_type, entity_id, organization_id, needs_review, review_reason,
                created_at, updated_at
            ) VALUES ($1,$2,$3,$4,'Benign empty bookkeeping row',$5,$5)
            ON CONFLICT (entity_type, entity_id) DO UPDATE SET
                needs_review = EXCLUDED.needs_review,
                review_reason = EXCLUDED.review_reason,
                updated_at = EXCLUDED.updated_at
            """,
            domain, contact_id, seed.org_a, needs_review, now,
        )


async def _inventory_state(pool, domain: str, contact_id: str) -> str:
    async with pool.acquire() as c:
        return await c.fetchval(
            f"SELECT {inventory_state_sql(domain, 'c')} FROM {_DOMAIN_TABLE[domain]} c WHERE c.id=$1",
            contact_id,
        )


def test_legacy_review_assignment_preserves_classification_all_domains(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            rep = _user(seed, "rep_a")
            admin = _user(seed, "admin_a")
            inv = InventoryService(pool)
            work = WorkService(pool)

            for idx, domain in enumerate(("agent", "buyer", "lead")):
                contact_id, campaign_id, _phone = await _legacy_contact(pool, seed, domain, idx)
                await _insert_call_log(pool, seed, domain, contact_id)

                # Enters Needs Review and is not available inventory.
                review = await inv.list_review(
                    current_user=admin, domain=domain, organization_id=seed.org_a, per_page=100,
                )
                assert contact_id in {i["id"] for i in review["items"]}
                before = await inv.get_campaign_summary(
                    domain=domain, campaign_id=campaign_id,
                    organization_id=seed.org_a, current_user=rep,
                )
                assert before["counts"]["available"] == 0
                assert before["counts"]["worked_unowned"] == 1
                assert before["counts"]["needs_review"] == 1
                assert await _inventory_state(pool, domain, contact_id) == "worked_unowned"

                resolved = await inv.resolve_review(
                    current_user=admin, domain=domain, entity_ids=[contact_id],
                    action="assign", target_operator_id=seed.ops["rep_a"],
                    reason="Manager assigned legacy reviewed contact",
                )
                assert resolved["resolved_count"] == 1
                assert resolved["skipped"] == []

                # Classification survives without fabricating an outcome/timestamp.
                async with pool.acquire() as c:
                    ws = await c.fetchrow(
                        "SELECT * FROM contact_work_state WHERE entity_type=$1 AND entity_id=$2",
                        domain, contact_id,
                    )
                assert ws is not None
                assert ws["needs_review"] == 0
                assert ws["first_outreach_completed_at"] is None
                assert ws["last_completed_outcome"] is None
                assert ws["no_contact_attempt_count"] == 0

                # Never enters initial Work Queue / Blocked, and My Work has no
                # fabricated follow-up outcome; inventory classifies it worked.
                wq = await work.list_items(current_user=rep, domain=domain, queue="work_queue", per_page=100)
                assert contact_id not in {i["id"] for i in wq["items"]}
                summary = await work.get_summary(current_user=rep, domain=domain)
                assert summary["counts"]["work_queue"] == 0
                assert summary["counts"]["blocked"] == 0
                assert summary["counts"]["needs_followup"] == 0
                assert await _inventory_state(pool, domain, contact_id) == "assigned_worked"

                after = await inv.get_campaign_summary(
                    domain=domain, campaign_id=campaign_id,
                    organization_id=seed.org_a, current_user=rep,
                )
                assert after["counts"]["available"] == 0
                assert after["counts"]["assigned_unworked_ready"] == 0
                assert after["counts"]["assigned_worked"] == 1
                assert after["counts"]["needs_review"] == 0
                worked_view = await inv.list_campaign_contacts(
                    domain=domain, campaign_id=campaign_id, organization_id=seed.org_a,
                    current_user=rep, view="worked", per_page=100,
                )
                assert contact_id in {i["id"] for i in worked_view["items"]}

                # Previously worked/ambiguous contact cannot return to initial inventory.
                returned = await inv.return_untouched(
                    current_user=rep, domain=domain, entity_ids=[contact_id],
                )
                assert returned["returned_count"] == 0
                assert returned["skipped"] == [
                    {"entity_id": contact_id, "reason": "already_worked_or_not_eligible"}
                ]
                available_view = await inv.list_campaign_contacts(
                    domain=domain, campaign_id=campaign_id, organization_id=seed.org_a,
                    current_user=rep, view="available", per_page=100,
                )
                assert contact_id not in {i["id"] for i in available_view["items"]}
                after_return = await inv.get_campaign_summary(
                    domain=domain, campaign_id=campaign_id,
                    organization_id=seed.org_a, current_user=rep,
                )
                assert after_return["counts"]["available"] == 0
                assert after_return["counts"]["assigned_worked"] == 1
                owner_col = {"agent": "owner_operator_id", "buyer": "assigned_representative_id",
                             "lead": "assigned_representative_id"}[domain]
                async with pool.acquire() as c:
                    owner_id = await c.fetchval(
                        f"SELECT {owner_col} FROM {_DOMAIN_TABLE[domain]} WHERE id=$1", contact_id,
                    )
                assert owner_id == seed.ops["rep_a"]
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_empty_work_state_does_not_mask_ambiguous_review_records(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            admin = _user(seed, "admin_a")
            inv = InventoryService(pool)

            # Agent: genuine call log masked by an empty needs_review=0 row.
            agent_id, agent_campaign, _ = await _legacy_contact(pool, seed, "agent", 20)
            await _insert_call_log(pool, seed, "agent", agent_id)
            await _insert_empty_work_state(pool, seed, "agent", agent_id, needs_review=0)

            # Buyer: legacy contact stamp masked by an empty row.
            buyer_id, buyer_campaign, _ = await _legacy_contact(pool, seed, "buyer", 21)
            now = datetime.now(timezone.utc)
            async with pool.acquire() as c:
                await c.execute(
                    "UPDATE buyers SET no_answer_count=1, last_contacted_at=$2 WHERE id=$1",
                    buyer_id, _iso(now - timedelta(days=3)),
                )
            await _insert_empty_work_state(pool, seed, "buyer", buyer_id, needs_review=0)

            # Lead: legacy list evidence + one delivered manual SMS, no work state.
            lead_id, lead_campaign, lead_phone = await _legacy_contact(
                pool, seed, "lead", 22, list_id="prospect-no-answer-list",
            )
            sms_lead_id, sms_campaign, sms_phone = await _legacy_contact(pool, seed, "lead", 23)
            async with pool.acquire() as c:
                conv_id = f"conv-sms-legacy-{seed.tag}"
                await c.execute(
                    "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, "
                    "status, last_message_at, created_at, assigned_operator_id) "
                    "VALUES ($1,$2,'prospect',$3,$4,'open',$5,$5,$6)",
                    conv_id, seed.org_a, sms_lead_id, sms_phone, _iso(now), seed.ops["rep_a"],
                )
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, organization_id, sender_operator_id,
                        is_batch, origin, provider_status, status_updated_at
                    ) VALUES ($1,$2,'outbound','Legacy outreach','delivered',$3,$4,$5,$6,$4,0,'manual','delivered',$5)
                    """,
                    f"msg-sms-legacy-{seed.tag}", conv_id, f"SM-legacy-{seed.tag}",
                    seed.ops["rep_a"], _iso(now - timedelta(days=3)), seed.org_a,
                )
                await c.execute("UPDATE leads SET original_campaign_list_id=$2 WHERE id=$1", sms_lead_id, sms_campaign)

            expected = {
                "agent": (agent_id, agent_campaign),
                "buyer": (buyer_id, buyer_campaign),
                "lead": (lead_id, lead_campaign),
            }
            for domain, (contact_id, campaign_id) in expected.items():
                review = await inv.list_review(
                    current_user=admin, domain=domain, organization_id=seed.org_a, per_page=100,
                )
                assert contact_id in {i["id"] for i in review["items"]}
                summary = await inv.get_campaign_summary(
                    domain=domain, campaign_id=campaign_id,
                    organization_id=seed.org_a, current_user=admin,
                )
                assert summary["counts"]["available"] == 0
                assert summary["counts"]["needs_review"] == 1
                assert summary["counts"]["worked_unowned"] == 1
                assert await _inventory_state(pool, domain, contact_id) == "worked_unowned"
                available = await inv.list_campaign_contacts(
                    domain=domain, campaign_id=campaign_id, organization_id=seed.org_a,
                    current_user=admin, view="available", per_page=100,
                )
                assert contact_id not in {i["id"] for i in available["items"]}
                worked = await inv.list_campaign_contacts(
                    domain=domain, campaign_id=campaign_id, organization_id=seed.org_a,
                    current_user=admin, view="worked", per_page=100,
                )
                assert contact_id in {i["id"] for i in worked["items"]}

            sms_review = await inv.list_review(
                current_user=admin, domain="lead", organization_id=seed.org_a, per_page=100,
            )
            assert sms_lead_id in {i["id"] for i in sms_review["items"]}

            # Empty rows remain empty: no fabricated outcome/timestamp.
            async with pool.acquire() as c:
                for domain, contact_id in (("agent", agent_id), ("buyer", buyer_id)):
                    ws = await c.fetchrow(
                        "SELECT first_outreach_completed_at, last_completed_outcome, "
                        "no_contact_attempt_count, needs_review FROM contact_work_state "
                        "WHERE entity_type=$1 AND entity_id=$2",
                        domain, contact_id,
                    )
                    assert ws["first_outreach_completed_at"] is None
                    assert ws["last_completed_outcome"] is None
                    assert ws["no_contact_attempt_count"] == 0
                    assert ws["needs_review"] == 0
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())


def test_legitimate_returns_after_provider_failure_parking_and_failed_sms(monkeypatch):
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "1")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "1")
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        try:
            rep = _user(seed, "rep_a")
            inv = InventoryService(pool)
            work = WorkService(pool)
            now = datetime.now(timezone.utc)

            # Provider failure: failed call log + benign work-state row.
            lead_id, lead_campaign, _ = await _alloc_contact(pool, seed, "lead", 20)
            async with pool.acquire() as c:
                await record_provider_failure(
                    c, entity_type="lead", entity_id=lead_id, organization_id=seed.org_a,
                )
            await _insert_call_log(
                pool, seed, "lead", lead_id, business_outcome="failed", disposition="Failed",
                dispatch_state="failed",
            )
            lead_ret = await inv.return_untouched(
                current_user=rep, domain="lead", entity_ids=[lead_id],
            )
            assert lead_ret["returned_count"] == 1
            lead_summary = await inv.get_campaign_summary(
                domain="lead", campaign_id=lead_campaign, organization_id=seed.org_a, current_user=rep,
            )
            assert lead_summary["counts"]["available"] == 1

            # Parking requires unpark first; after unpark untouched return succeeds.
            buyer_id, buyer_campaign, _ = await _alloc_contact(pool, seed, "buyer", 21)
            await work.park_contact(current_user=rep, domain="buyer", entity_id=buyer_id, note="Paused")
            parked_ret = await inv.return_untouched(
                current_user=rep, domain="buyer", entity_ids=[buyer_id],
            )
            assert parked_ret["returned_count"] == 0
            assert parked_ret["skipped"][0]["reason"] == "parked_unpark_first"
            await work.unpark_contact(current_user=rep, domain="buyer", entity_id=buyer_id)
            buyer_ret = await inv.return_untouched(
                current_user=rep, domain="buyer", entity_ids=[buyer_id],
            )
            assert buyer_ret["returned_count"] == 1
            buyer_summary = await inv.get_campaign_summary(
                domain="buyer", campaign_id=buyer_campaign, organization_id=seed.org_a, current_user=rep,
            )
            assert buyer_summary["counts"]["available"] == 1

            # Failed SMS delivery: a confirmed manual SMS later fails and resets
            # work state; return untouched remains legitimate.
            agent_id, agent_campaign, agent_phone = await _alloc_contact(pool, seed, "agent", 22)
            conv_id = f"conv-fail-{seed.tag}"
            msg_id = f"msg-fail-{seed.tag}"
            msg_sid = f"SM-fail-{seed.tag}"
            async with pool.acquire() as c:
                await c.execute(
                    "INSERT INTO sms_conversations (id, organization_id, entity_kind, entity_id, contact_phone, "
                    "status, last_message_at, created_at, assigned_operator_id) "
                    "VALUES ($1,$2,'agent',$3,$4,'open',$5,$5,$6)",
                    conv_id, seed.org_a, agent_id, agent_phone, _iso(now), seed.ops["rep_a"],
                )
                await c.execute(
                    """
                    INSERT INTO sms_messages (
                        id, conversation_id, direction, body, status, message_sid,
                        operator_id, created_at, organization_id, sender_operator_id,
                        is_batch, origin, provider_status, status_updated_at
                    ) VALUES ($1,$2,'outbound','Attempt text','sent',$3,$4,$5,$6,$4,0,'manual','sent',$5)
                    """,
                    msg_id, conv_id, msg_sid, seed.ops["rep_a"], _iso(now), seed.org_a,
                )
                row = await c.fetchrow("SELECT * FROM sms_messages WHERE id=$1", msg_id)
                await reconcile_sms_message_work_state(
                    c, message=dict(row), provider_status="sent", normalized_status="sent", occurred_at=_iso(now),
                )
                await c.execute(
                    "UPDATE sms_messages SET status='failed', provider_status='failed', status_updated_at=$2 "
                    "WHERE id=$1",
                    msg_id, _iso(now),
                )
                row = await c.fetchrow("SELECT * FROM sms_messages WHERE id=$1", msg_id)
                await reconcile_sms_message_work_state(
                    c, message=dict(row), provider_status="failed", normalized_status="failed",
                    occurred_at=_iso(now),
                )
                ws = await c.fetchrow(
                    "SELECT first_outreach_completed_at, last_completed_outcome, no_contact_attempt_count "
                    "FROM contact_work_state WHERE entity_type='agent' AND entity_id=$1",
                    agent_id,
                )
                assert ws["first_outreach_completed_at"] is None
                assert ws["last_completed_outcome"] is None
                assert ws["no_contact_attempt_count"] == 0
            agent_ret = await inv.return_untouched(
                current_user=rep, domain="agent", entity_ids=[agent_id],
            )
            assert agent_ret["returned_count"] == 1
            agent_summary = await inv.get_campaign_summary(
                domain="agent", campaign_id=agent_campaign, organization_id=seed.org_a, current_user=rep,
            )
            assert agent_summary["counts"]["available"] == 1
        finally:
            await _cleanup(pool, seed)
            await pool.close()

    _run(scenario())
