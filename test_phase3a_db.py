"""
backend/test_phase3a_db.py

Targeted PostgreSQL-backed Phase 3A regressions:
- canonical 240-minute retry policy agrees across acquisition, summary and
  pre-dispatch (60-minute No Answer is blocked everywhere);
- secondary-phone SMS holds block pre-dispatch/dispatch for the reserved
  primary phone, while organization isolation keeps other orgs unaffected;
- organization-scoped campaign list lookup no longer shares lists by name.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from test_phase2e_sms_foundations_db import Seed, _pool, _run
from dialer.service import DialerQueueService
from dialer.queue_eligibility import inspect_queue_eligibility, revalidate_campaign_dispatch
from dialer.eligibility_policy import (
    DEFAULT_RETRY_INTERVAL_MINUTES,
    RETRY_INTERVAL_ENV_VAR,
    RetryPolicyConfigurationError,
    get_retry_policy,
)
from leads.service import LeadService


def _actor(seed, key):
    return {
        "operator_id": seed.ops[key],
        "username": seed.usernames[key],
        "role": "employee",
        "organization_id": seed.org_a if key != "rep_b" else seed.org_b,
        "prospect_dialer_access": 1,
        "agent_dialer_access": 1,
        "buyer_dialer_access": 1,
    }


def _phones(seed):
    base = int(seed.tag, 16)
    return [f"+1314555{(base + i * 41) % 10000:04d}" for i in range(1, 12)]


def test_retry_policy_default_override_and_validation(monkeypatch):
    monkeypatch.delenv(RETRY_INTERVAL_ENV_VAR, raising=False)
    assert DEFAULT_RETRY_INTERVAL_MINUTES == 240
    assert get_retry_policy().minutes == 240
    now = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
    assert get_retry_policy().cutoff(now) == now - timedelta(minutes=240)

    monkeypatch.setenv(RETRY_INTERVAL_ENV_VAR, "60")
    assert get_retry_policy().minutes == 60
    assert get_retry_policy().cutoff(now) == now - timedelta(minutes=60)

    for bad in ("0", "-5", "abc", "99999"):
        monkeypatch.setenv(RETRY_INTERVAL_ENV_VAR, bad)
        with pytest.raises(RetryPolicyConfigurationError):
            get_retry_policy()


def test_retry_policy_agrees_across_acquisition_summary_and_preflight(monkeypatch):
    # Explicitly exercise the legacy shared-queue dispatch path; Phase 3
    # work-queue retry behavior is covered in the correction regression tests.
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "0")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "0")
    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        list_id = f"phase3a-retry-{seed.tag}"
        try:
            rep = _actor(seed, "rep_a")
            agent_id = await seed.agent("retry", p[0], owner=None)
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type)
                    VALUES ($1, $2, $3, $4, 'AGENT')
                    """,
                    list_id, f"Retry QA {seed.tag}", datetime.now(timezone.utc).isoformat(), seed.org_a,
                )
                await c.execute(
                    "UPDATE agents SET list_id=$2, connection_status='Cold', owner_operator_id=NULL WHERE id=$1",
                    agent_id, list_id,
                )
                recent = (datetime.now(timezone.utc) - timedelta(minutes=60)).isoformat()
                await c.execute(
                    """
                    INSERT INTO call_logs (id, call_sid, agent_id, direction, disposition, created_at)
                    VALUES ($1, $2, $3, 'outbound', NULL, $4)
                    """,
                    str(uuid.uuid4()), f"CA-retry-{seed.tag}", agent_id, recent,
                )

            qsvc = DialerQueueService(pool)
            acquired = await qsvc.acquire_next(
                current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert acquired is None
            summary = await inspect_queue_eligibility(
                pool, current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert summary["eligible_count"] == 0
            assert summary["excluded"].get("retry_restriction") == 1

            pre = await revalidate_campaign_dispatch(
                pool,
                entity_type="agent",
                entity_id=agent_id,
                phone=p[0],
                organization_id=seed.org_a,
                operator_id=seed.ops["rep_a"],
                queue_mode="shared",
                queue_list_id=list_id,
            )
            assert pre["allowed"] is False and pre["reason"] == "retry_restriction"

            # Older than the canonical 240-minute window -> eligible everywhere.
            older = (datetime.now(timezone.utc) - timedelta(minutes=300)).isoformat()
            async with pool.acquire() as c:
                await c.execute("UPDATE call_logs SET created_at=$2 WHERE agent_id=$1", agent_id, older)
            pre2 = await revalidate_campaign_dispatch(
                pool,
                entity_type="agent",
                entity_id=agent_id,
                phone=p[0],
                organization_id=seed.org_a,
                operator_id=seed.ops["rep_a"],
                queue_mode="shared",
                queue_list_id=list_id,
            )
            assert pre2["allowed"] is True
            acquired2 = await qsvc.acquire_next(
                current_user=rep, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert acquired2 is not None and acquired2["contact"]["id"] == agent_id
        finally:
            async with pool.acquire() as c:
                await c.execute("DELETE FROM contact_reservations WHERE organization_id=$1", seed.org_a)
                await c.execute("UPDATE agents SET list_id=NULL, original_campaign_list_id=NULL WHERE list_id=$1 OR original_campaign_list_id=$1", list_id)
                await c.execute("DELETE FROM campaign_lists WHERE id=$1", list_id)
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_secondary_phone_sms_hold_blocks_campaign_dispatch_and_respects_org(monkeypatch):
    monkeypatch.setenv("SMS_RESPONSE_WORKFLOW_ENABLED", "1")
    monkeypatch.setenv("PHASE3_ALLOCATION_ENABLED", "0")
    monkeypatch.setenv("PHASE3_WORK_QUEUES_ENABLED", "0")

    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        p = _phones(seed)
        list_id = f"phase3a-hold-{seed.tag}"
        conv_id = f"conv-phase3a-{seed.tag}"
        now = datetime.now(timezone.utc).isoformat()
        try:
            primary, secondary = p[0], p[1]
            agent_a = await seed.agent("hold-a", primary, owner=None, phone_secondary=secondary)
            agent_b = await seed.agent("hold-b", primary, owner=None, phone_secondary=p[2], org=seed.org_b)
            async with pool.acquire() as c:
                await c.execute(
                    """
                    INSERT INTO campaign_lists (id, name, created_at, organization_id, list_type)
                    VALUES ($1, $2, $3, $4, 'AGENT')
                    """,
                    list_id, f"Hold QA {seed.tag}", now, seed.org_a,
                )
                await c.execute("UPDATE agents SET list_id=$2 WHERE id=$1", agent_a, list_id)
                await c.execute(
                    """
                    INSERT INTO sms_conversations (
                        id, organization_id, entity_kind, entity_id, contact_phone,
                        status, last_message_at, created_at
                    ) VALUES ($1,$2,'agent',$3,$4,'open',$5,$5)
                    """,
                    conv_id, seed.org_a, agent_a, secondary, now,
                )
                await c.execute(
                    """
                    INSERT INTO communication_obligations (
                        id, organization_id, kind, channel, state, phone_key,
                        context_key, contact_type, contact_id, conversation_id, origin,
                        first_required_attention_at, last_activity_at,
                        source_count, attempt_count, created_at, updated_at
                    ) VALUES ($1,$2,'message_response','sms','needs_response',$3,'','agent',$4,$5,'inbound_message',$6,$6,1,0,$6,$6)
                    """,
                    str(uuid.uuid4()), seed.org_a, secondary, agent_a, conv_id, now,
                )

            # Secondary-number SMS hold must block the campaign call to the
            # reserved primary number (confirmed Phase 2E defect B).
            pre = await revalidate_campaign_dispatch(
                pool,
                entity_type="agent",
                entity_id=agent_a,
                phone=primary,
                organization_id=seed.org_a,
                operator_id=seed.ops["rep_a"],
                queue_mode="shared",
                queue_list_id=list_id,
            )
            assert pre["allowed"] is False and pre["reason"] == "sms_hold"

            # Summary/queue selection also exclude it.
            rep_a = _actor(seed, "rep_a")
            summary = await inspect_queue_eligibility(
                pool, current_user=rep_a, entity_type="agent", list_id=list_id, mode="shared",
            )
            assert summary["excluded"].get("sms_hold") == 1
            assert await DialerQueueService(pool).acquire_next(
                current_user=rep_a, entity_type="agent", list_id=list_id, mode="shared",
            ) is None

            # Same phone in another org is not blocked by org A's obligation.
            pre_b = await revalidate_campaign_dispatch(
                pool,
                entity_type="agent",
                entity_id=agent_b,
                phone=primary,
                organization_id=seed.org_b,
                operator_id=seed.ops["rep_b"],
                queue_mode="shared",
                queue_list_id=list_id,
            )
            assert pre_b["allowed"] is True
        finally:
            async with pool.acquire() as c:
                await c.execute("DELETE FROM contact_reservations WHERE organization_id = ANY($1::TEXT[])", [seed.org_a, seed.org_b])
                await c.execute("DELETE FROM communication_obligations WHERE organization_id = ANY($1::TEXT[])", [seed.org_a, seed.org_b])
                await c.execute("DELETE FROM sms_conversations WHERE id=$1", conv_id)
                await c.execute("UPDATE agents SET list_id=NULL, original_campaign_list_id=NULL WHERE list_id=$1 OR original_campaign_list_id=$1", list_id)
                await c.execute("DELETE FROM campaign_lists WHERE id=$1", list_id)
            await seed.cleanup()
            await pool.close()

    _run(scenario())


def test_campaign_list_lookup_is_organization_scoped():
    async def scenario():
        pool = await _pool()
        seed = await Seed(pool).setup()
        created_ids = []
        try:
            svc = LeadService(pool)
            name = f"Nashville QA {seed.tag}"
            id_a = await svc.get_or_create_agent_campaign_list(name, seed.org_a)
            id_b = await svc.get_or_create_agent_campaign_list(name, seed.org_b)
            created_ids.extend([id_a, id_b])
            assert id_a != id_b
            async with pool.acquire() as c:
                orgs = {
                    r["id"]: r["organization_id"]
                    for r in await c.fetch(
                        "SELECT id, organization_id FROM campaign_lists WHERE id = ANY($1::TEXT[])",
                        [id_a, id_b],
                    )
                }
            assert orgs[id_a] == seed.org_a
            assert orgs[id_b] == seed.org_b
            # Repeat lookup is stable inside each org.
            assert await svc.get_or_create_agent_campaign_list(name, seed.org_a) == id_a
            assert await svc.get_or_create_agent_campaign_list(name, seed.org_b) == id_b
        finally:
            async with pool.acquire() as c:
                if created_ids:
                    await c.execute("DELETE FROM campaign_memberships WHERE campaign_list_id = ANY($1::TEXT[])", created_ids)
                    await c.execute("DELETE FROM campaign_lists WHERE id = ANY($1::TEXT[])", created_ids)
            await seed.cleanup()
            await pool.close()

    _run(scenario())
