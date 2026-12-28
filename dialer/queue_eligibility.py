"""
backend/dialer/queue_eligibility.py

Phase 2E correction helpers:
- `inspect_queue_eligibility`: backend-derived scope/eligible/excluded counts
  and reason codes for empty-state Power Dialer explanations, mirroring the
  queue eligibility predicates.
- `revalidate_campaign_dispatch`: immediate pre-dispatch check for ordinary
  campaign/adhoc queue calls so contacts made ineligible after queue prefetch
  (new SMS/callback hold, DNC, ownership change, disqualification, reservation)
  never receive a customer leg. Deliberate direct/callback return workflows are
  intentionally not subjected to campaign queue ownership/status holds.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.db import transaction
from core.phone import phone_key
from markets.geography import buyer_market_exists_condition, parse_market_text
from sms.workflow import response_workflow_enabled
from communications.eligibility import (
    CHANNEL_CALL,
    PURPOSE_PROMOTIONAL,
    CommunicationEligibilityService,
)

from dialer.service import (
    BUYER_CALL_AGAIN_LIST_ID,
    QUEUE_MODE_COVERAGE,
    QUEUE_MODE_MINE,
    QUEUE_MODE_SHARED,
    _EXEMPT_RETRY_LIST_IDS,
    _FACEBOOK_DIAL_LISTS,
    _callback_hold_clause,
    _message_response_hold_clause,
    _phone_reservation_clause,
    _normalize_entity_type,
    membership_queue_condition,
    shared_org_visibility_sql,
)
from dialer.eligibility_policy import (
    RETRY_EXEMPT_DISPOSITIONS_SQL as _RETRY_EXEMPT_DISPOSITIONS_SQL,
    RETRY_EXEMPT_OUTCOMES_SQL as _RETRY_EXEMPT_OUTCOMES_SQL,
    contact_hold_reason,
    get_retry_policy,
    is_retry_exempt_list,
)

REASON_LABELS = {
    "assigned_to_representative": "assigned to another representative",
    "established_relationship": "established relationships are not eligible for shared cold outreach",
    "disqualified": "marked Disqualified",
    "suppressed": "on Do Not Contact / suppressed",
    "pruned_campaign": "removed by campaign auto-pruning",
    "outside_market": "outside the selected market",
    "scheduled_commitment": "has a pending scheduled commitment",
    "active_call_or_reservation": "currently being called or reserved",
    "callback_hold": "has an open callback hold",
    "sms_hold": "has an open Needs Response SMS obligation",
    "retry_restriction": "inside the retry window",
    "qualified_buyer": "recorded as a buyer-intent lead",
    "other": "not currently eligible",
}


def _empty_summary(entity_type: str, mode: str, list_id: Optional[str], ad_hoc: bool) -> dict:
    return {
        "entity_type": entity_type,
        "mode": mode,
        "list_id": list_id,
        "ad_hoc": ad_hoc,
        "scope_total": 0,
        "eligible_count": 0,
        "eligible_available_count": 0,
        "excluded": {},
        "dominant_reason": None,
        "dominant_reason_label": None,
        "reason_labels": REASON_LABELS,
    }


def _finalize(summary: dict, rows: list[dict], classifier, exclude_ids: set[str]) -> dict:
    excluded: dict[str, int] = {}
    eligible = 0
    available = 0
    for row in rows:
        reason = classifier(row)
        if reason and reason != "current_session":
            excluded[reason] = excluded.get(reason, 0) + 1
        elif not reason:
            eligible += 1
            if str(row["id"]) not in exclude_ids:
                available += 1
    dominant = max(excluded.items(), key=lambda kv: kv[1])[0] if excluded else None
    summary.update({
        "scope_total": len(rows),
        "eligible_count": eligible,
        "eligible_available_count": available,
        "excluded": excluded,
        "dominant_reason": dominant,
        "dominant_reason_label": REASON_LABELS.get(dominant) if dominant else None,
    })
    return summary


async def _inspect_agents(
    conn, *, org, list_id, market, ad_hoc, mode, target_owner_id, exclude_ids, cutoff_iso,
) -> dict:
    summary = _empty_summary("agent", mode, list_id, ad_hoc)
    params: list[Any] = []

    def ph(v):
        params.append(v)
        return f"${len(params)}"

    # SELECT flag expressions first so placeholder order matches SQL order.
    if market:
        city, sep, state = market.rpartition(",")
        city, state = city.strip(), state.strip().upper()
        if sep and city and len(state) == 2 and state.isalpha():
            market_ok = (
                "EXISTS (SELECT 1 FROM (SELECT l.address FROM leads l "
                "WHERE l.agent_id = a.id AND l.deleted_at IS NULL "
                "ORDER BY l.created_at DESC LIMIT 1) latest "
                "WHERE latest.address IS NOT NULL "
                "AND array_length(string_to_array(latest.address, ','), 1) >= 3 "
                f"AND lower(btrim(split_part(latest.address, ',', array_length(string_to_array(latest.address, ','), 1) - 1))) = lower({ph(city)}) "
                f"AND upper(split_part(btrim(split_part(latest.address, ',', array_length(string_to_array(latest.address, ','), 1))), ' ', 1)) = {ph(state)})"
            )
        else:
            market_ok = "FALSE"
    else:
        market_ok = "TRUE"
    retry_ok = (
        "TRUE" if list_id == "agent-call-again-list"
        else (
            "NOT EXISTS (SELECT 1 FROM call_logs cl WHERE cl.agent_id = a.id "
            "AND cl.direction = 'outbound' AND cl.created_at >= " + ph(cutoff_iso) +
            " AND COALESCE(cl.disposition, '') NOT IN ('Answered','Call Again','Nurture','Active Deals','Active') "
            "AND COALESCE(cl.business_outcome, '') NOT IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact','wrong_number'))"
        )
    )
    scope = ["a.deleted_at IS NULL"]
    if not ad_hoc and list_id:
        scope.append(membership_queue_condition("a", "agent", ph(list_id)))
    if org:
        scope.append(f"a.organization_id = {ph(org)}")
    if mode in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE) and target_owner_id:
        scope.append(f"a.owner_operator_id = {ph(target_owner_id)}")
    sql = f"""
        SELECT a.id, a.owner_operator_id, a.connection_status, COALESCE(a.do_not_contact, 0) AS dnc,
               ({_callback_hold_clause('a', 'agent', 'a.phone_key')}) AS callback_ok,
               ({_message_response_hold_clause('a', 'agent', 'a.phone_key')}) AS sms_ok,
               ({_phone_reservation_clause('a', 'a.phone_key')}) AS phone_res_ok,
               EXISTS (SELECT 1 FROM contact_reservations cr WHERE cr.entity_type='agent' AND cr.entity_id=a.id AND cr.status='active') AS entity_reserved,
               EXISTS (SELECT 1 FROM active_call_sessions acs WHERE acs.status='active' AND acs.deleted_at IS NULL AND acs.agent_id=a.id) AS active_call,
               EXISTS (SELECT 1 FROM events ev WHERE ev.agent_id=a.id AND ev.status='Pending' AND ev.deleted_at IS NULL) AS pending_commitment,
               EXISTS (SELECT 1 FROM campaign_lists cl WHERE cl.id=a.list_id AND cl.list_type='AGENT' AND cl.auto_prune=1) AS pruned,
               ({retry_ok}) AS retry_ok,
               ({market_ok}) AS market_ok
        FROM agents a
        WHERE {' AND '.join(scope)}
    """
    rows = [dict(r) for r in await conn.fetch(sql, *params) or []]

    def classify(r: dict) -> Optional[str]:
        if mode == QUEUE_MODE_SHARED and r.get("owner_operator_id"):
            return "assigned_to_representative"
        if r.get("pruned"):
            return "pruned_campaign"
        if str(r.get("connection_status") or "Cold") == "Disqualified":
            return "disqualified"
        if mode == QUEUE_MODE_SHARED and str(r.get("connection_status") or "Cold") != "Cold":
            return "established_relationship"
        if r.get("dnc"):
            return "suppressed"
        if not r.get("market_ok"):
            return "outside_market"
        if mode == QUEUE_MODE_SHARED and r.get("pending_commitment"):
            return "scheduled_commitment"
        if not r.get("callback_ok"):
            return "callback_hold"
        if not r.get("sms_ok"):
            return "sms_hold"
        if r.get("entity_reserved") or r.get("active_call") or not r.get("phone_res_ok"):
            return "active_call_or_reservation"
        if not r.get("retry_ok"):
            return "retry_restriction"
        return None

    return _finalize(summary, rows, classify, exclude_ids)


async def _inspect_buyers(
    conn, *, org, list_id, market, ad_hoc, mode, target_owner_id, exclude_ids, cutoff_iso, filters,
) -> dict:
    summary = _empty_summary("buyer", mode, list_id, ad_hoc)
    params: list[Any] = []

    def ph(v):
        params.append(v)
        return f"${len(params)}"

    if market:
        parsed = parse_market_text(market)
        if parsed and parsed[0]:
            city, state = parsed
            market_ok = buyer_market_exists_condition(
                buyer_table="b", market_alias="bm_ins",
                state_param=ph(state), city_param=ph(city),
            )
        else:
            market_ok = "FALSE"
    else:
        market_ok = "TRUE"
    retry_ok = (
        "TRUE" if list_id == BUYER_CALL_AGAIN_LIST_ID
        else (
            "NOT EXISTS (SELECT 1 FROM call_logs cl WHERE cl.buyer_id = b.id "
            "AND cl.direction = 'outbound' AND cl.created_at >= " + ph(cutoff_iso) +
            " AND COALESCE(cl.disposition, '') NOT IN ('Answered','Call Again','Nurture','Active Deals','Active') "
            "AND COALESCE(cl.business_outcome, '') NOT IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact','wrong_number'))"
        )
    )
    scope = ["b.deleted_at IS NULL"]
    if list_id:
        scope.append(membership_queue_condition("b", "buyer", ph(list_id)))
    if mode in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE) and target_owner_id:
        scope.append(f"b.assigned_representative_id = {ph(target_owner_id)}")
    if org:
        scope.append(shared_org_visibility_sql(ph(org), "b.organization_id"))
    f = filters or {}
    if ad_hoc and f:
        search = f.get("search")
        if search:
            qph = ph(f"%{search}%")
            scope.append(f"(b.full_name ILIKE {qph} OR b.phone ILIKE {qph} OR b.email ILIKE {qph})")
        for col, key, lower in (
            ("buyer_type", "buyer_type", False),
            ("source", "source", False),
            ("qualification_status", "qualification_status", True),
            ("purchasing_availability", "purchasing_availability", True),
        ):
            value = f.get(key)
            if value:
                scope.append(f"b.{col} = {ph(str(value).strip().lower() if lower else value)}")
        if f.get("investment_strategy"):
            scope.append(
                "EXISTS (SELECT 1 FROM buyer_investment_strategies bis WHERE bis.buyer_id=b.id AND bis.deleted_at IS NULL "
                f"AND bis.strategy = {ph(str(f['investment_strategy']).strip().lower())})"
            )
        if f.get("funding_method"):
            scope.append(
                "EXISTS (SELECT 1 FROM buyer_funding_methods bfm WHERE bfm.buyer_id=b.id AND bfm.deleted_at IS NULL "
                f"AND bfm.method = {ph(str(f['funding_method']).strip().lower())})"
            )
    sql = f"""
        SELECT b.id, b.assigned_representative_id, b.relationship_status, COALESCE(b.do_not_contact, 0) AS dnc,
               ({_callback_hold_clause('b', 'buyer', 'b.phone_key')}) AS callback_ok,
               ({_message_response_hold_clause('b', 'buyer', 'b.phone_key')}) AS sms_ok,
               ({_phone_reservation_clause('b', 'b.phone_key')}) AS phone_res_ok,
               EXISTS (SELECT 1 FROM contact_reservations cr WHERE cr.entity_type='buyer' AND cr.entity_id=b.id AND cr.status='active') AS entity_reserved,
               EXISTS (SELECT 1 FROM active_call_sessions acs WHERE acs.status='active' AND acs.deleted_at IS NULL AND acs.buyer_id=b.id) AS active_call,
               EXISTS (SELECT 1 FROM events ev WHERE ev.buyer_id=b.id AND ev.status='Pending' AND ev.deleted_at IS NULL) AS pending_commitment,
               ({retry_ok}) AS retry_ok,
               ({market_ok}) AS market_ok
        FROM buyers b
        WHERE {' AND '.join(scope)}
    """
    rows = [dict(r) for r in await conn.fetch(sql, *params) or []]

    def classify(r: dict) -> Optional[str]:
        if mode == QUEUE_MODE_SHARED and r.get("assigned_representative_id"):
            return "assigned_to_representative"
        status = str(r.get("relationship_status") or "Cold")
        if status == "Disqualified":
            return "disqualified"
        if mode == QUEUE_MODE_SHARED and status != "Cold":
            return "established_relationship"
        if r.get("dnc"):
            return "suppressed"
        if not r.get("market_ok"):
            return "outside_market"
        if mode == QUEUE_MODE_SHARED and r.get("pending_commitment"):
            return "scheduled_commitment"
        if not r.get("callback_ok"):
            return "callback_hold"
        if not r.get("sms_ok"):
            return "sms_hold"
        if r.get("entity_reserved") or r.get("active_call") or not r.get("phone_res_ok"):
            return "active_call_or_reservation"
        if not r.get("retry_ok"):
            return "retry_restriction"
        return None

    return _finalize(summary, rows, classify, exclude_ids)


async def _inspect_leads(
    conn, *, org, list_id, market, ad_hoc, mode, target_owner_id, exclude_ids, cutoff_iso,
) -> dict:
    summary = _empty_summary("lead", mode, list_id, ad_hoc)
    params: list[Any] = []

    def ph(v):
        params.append(v)
        return f"${len(params)}"

    if market:
        city, sep, state = market.rpartition(",")
        city, state = city.strip(), state.strip().upper()
        if sep and city and len(state) == 2 and state.isalpha():
            market_ok = f"(lower(l.city) = lower({ph(city)}) AND upper(l.state) = {ph(state)})"
        else:
            market_ok = "FALSE"
    else:
        market_ok = "TRUE"
    retry_ok = (
        "TRUE" if list_id in _EXEMPT_RETRY_LIST_IDS
        else (
            "NOT EXISTS (SELECT 1 FROM call_logs cl WHERE cl.lead_id = l.id "
            "AND cl.direction = 'outbound' AND cl.created_at >= " + ph(cutoff_iso) +
            " AND COALESCE(cl.disposition, '') NOT IN ('Answered','Call Again','Nurture','Active Deals','Active') "
            "AND COALESCE(cl.business_outcome, '') NOT IN ('brief_contact','productive_conversation','requested_callback','not_interested','do_not_contact','wrong_number'))"
        )
    )
    require_stage = ad_hoc or list_id not in _FACEBOOK_DIAL_LISTS
    scope = ["l.deleted_at IS NULL"]
    if not ad_hoc and list_id:
        scope.append(membership_queue_condition("l", "lead", ph(list_id)))
    if mode in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE) and target_owner_id:
        scope.append(f"l.assigned_representative_id = {ph(target_owner_id)}")
    if org:
        scope.append(f"l.organization_id = {ph(org)}")
    sql = f"""
        SELECT l.id, l.assigned_representative_id, COALESCE(l.do_not_contact, 0) AS dnc,
               (l.kanban_stage = 'Prospect') AS stage_ok,
               (COALESCE(l.buyer_intent, 0) = 0) AS buyer_intent_ok,
               ({_callback_hold_clause('l', 'lead', 'l.owner_phone_key')}) AS callback_ok,
               ({_message_response_hold_clause('l', 'lead', 'l.owner_phone_key')}) AS sms_ok,
               ({_phone_reservation_clause('l', 'l.owner_phone_key')}) AS phone_res_ok,
               EXISTS (SELECT 1 FROM contact_reservations cr WHERE cr.entity_type='lead' AND cr.entity_id=l.id AND cr.status='active') AS entity_reserved,
               EXISTS (SELECT 1 FROM active_call_sessions acs WHERE acs.status='active' AND acs.deleted_at IS NULL AND acs.lead_id=l.id) AS active_call,
               EXISTS (SELECT 1 FROM events ev WHERE ev.lead_id=l.id AND ev.status='Pending' AND ev.deleted_at IS NULL) AS pending_commitment,
               ({retry_ok}) AS retry_ok,
               ({market_ok}) AS market_ok
        FROM leads l
        WHERE {' AND '.join(scope)}
    """
    rows = [dict(r) for r in await conn.fetch(sql, *params) or []]

    def classify(r: dict) -> Optional[str]:
        if mode == QUEUE_MODE_SHARED and r.get("assigned_representative_id"):
            return "assigned_to_representative"
        if not r.get("buyer_intent_ok"):
            return "qualified_buyer"
        if require_stage and not r.get("stage_ok"):
            return "established_relationship"
        if r.get("dnc"):
            return "suppressed"
        if not r.get("market_ok"):
            return "outside_market"
        if mode == QUEUE_MODE_SHARED and r.get("pending_commitment"):
            return "scheduled_commitment"
        if not r.get("callback_ok"):
            return "callback_hold"
        if not r.get("sms_ok"):
            return "sms_hold"
        if r.get("entity_reserved") or r.get("active_call") or not r.get("phone_res_ok"):
            return "active_call_or_reservation"
        if not r.get("retry_ok"):
            return "retry_restriction"
        return None

    return _finalize(summary, rows, classify, exclude_ids)


async def inspect_queue_eligibility(
    db,
    *,
    current_user: dict,
    entity_type: str,
    list_id: Optional[str] = None,
    market: Optional[str] = None,
    mode: str = QUEUE_MODE_SHARED,
    owner_operator_id: Optional[str] = None,
    exclude_ids: Optional[list[str]] = None,
    ad_hoc: bool = False,
    filters: Optional[dict] = None,
) -> dict:
    etype = _normalize_entity_type(entity_type)
    mode_norm = (mode or QUEUE_MODE_SHARED).strip().lower()
    if mode_norm == "coverage":
        mode_norm = QUEUE_MODE_COVERAGE
    if mode_norm not in (QUEUE_MODE_SHARED, QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE):
        raise ValueError("mode must be shared, mine, or owner")
    if not ad_hoc and not list_id:
        raise ValueError("list_id is required for list-based shared queues")
    org = current_user.get("organization_id")
    operator_id = current_user.get("operator_id")
    target_owner_id = None
    if mode_norm == QUEUE_MODE_MINE:
        target_owner_id = operator_id
    elif mode_norm == QUEUE_MODE_COVERAGE:
        target_owner_id = owner_operator_id or operator_id
    cutoff_iso = get_retry_policy().cutoff_iso()
    exclude = {str(x) for x in (exclude_ids or []) if x}
    from work.queues import (
        DIALER_QUEUES,
        FOLLOW_UP_HORIZON_DAYS,
        count_queue,
        decode_work_queue_key,
        is_work_queue_key,
    )
    if is_work_queue_key(list_id):
        q, encoded_filters = decode_work_queue_key(list_id)
        if q not in DIALER_QUEUES:
            raise ValueError("This work queue is not a Power Dialer queue.")
        if mode_norm not in (QUEUE_MODE_MINE, QUEUE_MODE_COVERAGE):
            raise ValueError("Personal work queues inspect only in My Queue or authorized Coverage mode.")
        merged_filters = {**(encoded_filters or {}), **((filters or {}) if isinstance(filters, dict) else {})}
        now = datetime.now(timezone.utc)
        horizon_iso = (now + timedelta(days=FOLLOW_UP_HORIZON_DAYS)).isoformat()
        queue_operator = target_owner_id or operator_id or ""
        async with transaction(db) as conn:
            scope_total = await count_queue(
                conn, entity=etype, queue=q, organization_id=org,
                operator_id=queue_operator,
                now_iso=now.isoformat(), horizon_iso=horizon_iso, ready_only=False,
                filters=merged_filters or None,
            )
            eligible = await count_queue(
                conn, entity=etype, queue=q, organization_id=org,
                operator_id=queue_operator,
                now_iso=now.isoformat(), horizon_iso=horizon_iso, ready_only=True,
                filters=merged_filters or None,
            )
        summary = _empty_summary(etype, mode_norm, list_id, ad_hoc)
        single = bool(merged_filters.get("entity_ids"))
        if single and scope_total == 0:
            excluded = {"selected_contact_unavailable": 1}
            reason = "selected_contact_unavailable"
            reason_label = "The selected contact is no longer in this queue or is temporarily blocked."
        elif scope_total > eligible:
            excluded = {"other": scope_total - eligible}
            reason = "other"
            reason_label = "temporarily unavailable, held or inside the retry window"
        else:
            excluded = {}
            reason = None
            reason_label = None
        summary.update({
            "scope_total": scope_total,
            "eligible_count": eligible,
            "eligible_available_count": eligible,
            "excluded": excluded,
            "dominant_reason": reason,
            "dominant_reason_label": reason_label,
        })
        return summary
    async with transaction(db) as conn:
        if etype == "agent":
            return await _inspect_agents(
                conn, org=org, list_id=list_id, market=market, ad_hoc=ad_hoc,
                mode=mode_norm, target_owner_id=target_owner_id,
                exclude_ids=exclude, cutoff_iso=cutoff_iso,
            )
        if etype == "buyer":
            return await _inspect_buyers(
                conn, org=org, list_id=list_id, market=market, ad_hoc=ad_hoc,
                mode=mode_norm, target_owner_id=target_owner_id,
                exclude_ids=exclude, cutoff_iso=cutoff_iso, filters=filters,
            )
        return await _inspect_leads(
            conn, org=org, list_id=list_id, market=market, ad_hoc=ad_hoc,
            mode=mode_norm, target_owner_id=target_owner_id,
            exclude_ids=exclude, cutoff_iso=cutoff_iso,
        )


# ── Pre-dispatch campaign revalidation ──────────────────────────────────────

async def _hold_blocks_campaign(
    conn,
    *,
    entity_type: str,
    entity_id: str,
    phone: str,
    org: Optional[str],
) -> Optional[dict]:
    """Pre-dispatch hold check using the centralized contact-OR-phone rule."""
    return await contact_hold_reason(
        conn,
        entity_type=entity_type,
        entity_id=str(entity_id),
        phone=phone or None,
        organization_id=org,
    )


async def revalidate_campaign_dispatch(
    db,
    *,
    entity_type: str,
    entity_id: Optional[str],
    phone: Optional[str],
    organization_id: Optional[str],
    operator_id: Optional[str],
    operator_role: Optional[str] = None,
    queue_mode: Optional[str] = None,
    queue_owner_operator_id: Optional[str] = None,
    queue_list_id: Optional[str] = None,
    exclude_reservation_id: Optional[str] = None,
) -> dict:
    """Recheck ordinary campaign/adhoc dispatch eligibility immediately before provider dispatch.

    Returns {"allowed": bool, "reason": code|None, "detail": str|None}.
    Direct/callback callers do not invoke this helper.
    """
    if not entity_type or not entity_id:
        return {"allowed": True, "reason": None, "detail": None}
    etype = _normalize_entity_type(entity_type)
    from core.feature_flags import inventory_allocation_enabled, work_queues_enabled
    from work.queues import (
        FOLLOW_UP_HORIZON_DAYS,
        contact_matches_work_queue,
        decode_work_queue_key,
        is_work_queue_key,
    )

    qmode = (queue_mode or "").strip().lower() or None
    if qmode == "coverage":
        qmode = QUEUE_MODE_COVERAGE
    phase3_active = inventory_allocation_enabled() or work_queues_enabled()
    if phase3_active and (qmode is not None or queue_list_id):
        if not is_work_queue_key(queue_list_id):
            return {
                "allowed": False,
                "reason": "legacy_queue_retired",
                "detail": "Campaign and ad hoc queue dialing is disabled. Pull contacts in Shared Inventory or use Direct Call / authorized callback return.",
            }
        if not work_queues_enabled():
            return {
                "allowed": False,
                "reason": "work_queues_disabled",
                "detail": "Personal work queues are currently disabled.",
            }
        if qmode == QUEUE_MODE_SHARED:
            return {
                "allowed": False,
                "reason": "work_queue_changed",
                "detail": "Shared queue dialing is disabled; use Work Queue or Call Again.",
            }
    table = {"lead": "leads", "agent": "agents", "buyer": "buyers"}[etype]
    async with transaction(db) as conn:
        row = await conn.fetchrow(f"SELECT * FROM {table} WHERE id = $1", entity_id)
        if not row:
            return {"allowed": False, "reason": "entity_unavailable", "detail": "The contact record no longer exists."}
        row = dict(row)
        if row.get("deleted_at"):
            return {"allowed": False, "reason": "entity_unavailable", "detail": "The contact record was deleted after queueing."}
        if organization_id and row.get("organization_id") and row["organization_id"] != organization_id:
            return {"allowed": False, "reason": "ownership_changed", "detail": "The contact moved outside your organization."}
        if phone is None:
            phone = row.get("phone") or row.get("owner_phone")
        owner_id = (
            row.get("assigned_representative_id") if etype in ("lead", "buyer")
            else row.get("owner_operator_id")
        )
        # Ownership / queue eligibility revalidation.
        if etype == "agent":
            status = str(row.get("connection_status") or "Cold")
            disqualified = status == "Disqualified"
        elif etype == "buyer":
            status = str(row.get("relationship_status") or "Cold")
            disqualified = status == "Disqualified"
        else:
            disqualified = False
            status = str(row.get("kanban_stage") or "")
        if disqualified:
            return {"allowed": False, "reason": "disqualified", "detail": "The contact was marked Disqualified after queueing."}
        if etype == "lead":
            if int(row.get("buyer_intent") or 0) != 0:
                return {"allowed": False, "reason": "disqualified", "detail": "The prospect was converted to buyer intent after queueing."}
            stage = row.get("kanban_stage")
            enforce_stage = (
                qmode == "adhoc"
                or (qmode is not None and queue_list_id not in _FACEBOOK_DIAL_LISTS)
                or (qmode is None and stage is not None and queue_list_id not in _FACEBOOK_DIAL_LISTS)
            )
            if enforce_stage and stage != "Prospect":
                return {"allowed": False, "reason": "ownership_changed", "detail": "The prospect relationship stage changed after queueing."}
        # Mode-specific ownership + established relationship checks.
        if etype in ("agent", "buyer"):
            is_shared_mode = qmode == QUEUE_MODE_SHARED or (qmode is None and owner_id is None)
            if qmode == QUEUE_MODE_SHARED:
                if owner_id:
                    return {"allowed": False, "reason": "ownership_changed", "detail": "The contact was assigned to a representative after being queued from Shared Queue."}
                if status != "Cold":
                    return {"allowed": False, "reason": "established_relationship", "detail": "The relationship was established after being queued for shared cold outreach."}
            elif qmode == QUEUE_MODE_MINE:
                if str(owner_id or "") != str(operator_id or ""):
                    return {"allowed": False, "reason": "ownership_changed", "detail": "Ownership changed after this contact was queued in My Queue."}
            elif qmode == QUEUE_MODE_COVERAGE:
                expected = queue_owner_operator_id or operator_id
                if str(owner_id or "") != str(expected or ""):
                    return {"allowed": False, "reason": "ownership_changed", "detail": "Ownership changed after this contact was queued for coverage."}
            # Legacy callers that omit queue_mode keep existing pre-dispatch
            # ownership behavior; the current frontend always sends queue_mode
            # so Shared/My/Coverage ownership and established-relationship checks
            # still run for real queue dispatch. Hard holds (SMS/callback/DNC/
            # disqualification/reservations) remain enforced regardless.
        if etype == "lead":
            if qmode == QUEUE_MODE_SHARED:
                if owner_id:
                    return {"allowed": False, "reason": "ownership_changed", "detail": "The seller prospect was assigned after being queued from Shared Queue."}
            elif qmode == QUEUE_MODE_MINE:
                if str(owner_id or "") != str(operator_id or ""):
                    return {"allowed": False, "reason": "ownership_changed", "detail": "Ownership changed after this prospect was queued in My Queue."}
            elif qmode == QUEUE_MODE_COVERAGE:
                expected = queue_owner_operator_id or operator_id
                if str(owner_id or "") != str(expected or ""):
                    return {"allowed": False, "reason": "ownership_changed", "detail": "Ownership changed after this prospect was queued for coverage."}

        # Phase 3 synthetic work queues validate the shared dynamic predicate
        # (including Call Again retry exemption, No Answer window/cap, filters)
        # plus final buyer/commitment eligibility.
        if is_work_queue_key(queue_list_id):
            now_dt = datetime.now(timezone.utc)
            from work.queues import WorkQueueScopeError, decode_work_queue_key

            try:
                queue_name_key, encoded_filters = decode_work_queue_key(queue_list_id)
            except WorkQueueScopeError as exc:
                return {
                    "allowed": False,
                    "reason": "invalid_scope",
                    "detail": str(exc),
                }
            queue_operator = (
                queue_owner_operator_id if qmode == QUEUE_MODE_COVERAGE else operator_id
            ) or operator_id or ""
            parked = await conn.fetchval(
                "SELECT 1 FROM contact_work_state WHERE entity_type=$1 AND entity_id=$2 AND parked_at IS NOT NULL LIMIT 1",
                etype, str(entity_id),
            )
            if parked:
                return {
                    "allowed": False,
                    "reason": "parked",
                    "detail": "This contact is parked. Unpark it from My Work before dialing.",
                }
            matched = await contact_matches_work_queue(
                conn,
                queue=queue_name_key,
                entity=etype,
                entity_id=str(entity_id),
                organization_id=organization_id,
                operator_id=str(queue_operator),
                now_iso=now_dt.isoformat(),
                horizon_iso=(now_dt + timedelta(days=FOLLOW_UP_HORIZON_DAYS)).isoformat(),
                filters=encoded_filters or None,
            )
            if not matched:
                return {
                    "allowed": False,
                    "reason": "work_queue_changed",
                    "detail": "This contact no longer matches the selected work queue or filter scope.",
                }
            if etype == "buyer":
                if str(row.get("qualification_status") or "unqualified") == "disqualified":
                    return {"allowed": False, "reason": "buyer_disqualified", "detail": "The buyer's qualification status was set to disqualified after queueing."}
                availability = str(row.get("purchasing_availability") or "")
                if availability == "temporarily_paused":
                    return {"allowed": False, "reason": "buyer_paused", "detail": "The buyer was temporarily paused after queueing."}
                if availability == "no_longer_buying":
                    return {"allowed": False, "reason": "no_longer_buying", "detail": "The buyer is no longer buying."}
            event_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[etype]
            pending_event = await conn.fetchval(
                f"SELECT 1 FROM events WHERE {event_col} = $1 AND deleted_at IS NULL AND LOWER(COALESCE(status,''))='pending' LIMIT 1",
                str(entity_id),
            )
            if pending_event:
                return {"allowed": False, "reason": "pending_commitment", "detail": "A pending scheduled follow-up now blocks ordinary outreach for this contact."}

        # Hard DNC/suppression/consent check via central eligibility.
        eligibility = CommunicationEligibilityService(conn)
        entity_kind = "prospect" if etype == "lead" else etype
        decision = await eligibility.evaluate(
            channel=CHANNEL_CALL,
            purpose=PURPOSE_PROMOTIONAL,
            organization_id=organization_id,
            entity_type=entity_kind,
            entity_id=str(entity_id),
            phone=phone,
            entity=row,
            sender_identity=operator_id,
        )
        if not decision.eligible:
            reason = "suppressed"
            detail = decision.detail or "The contact is no longer eligible to be called."
            if "consent" in str(decision.reason or ""):
                detail = "Consent/suppression status changed after this contact was queued."
            return {"allowed": False, "reason": reason, "detail": detail}

        hold = await _hold_blocks_campaign(
            conn, entity_type=etype, entity_id=str(entity_id), phone=phone or "", org=organization_id,
        )
        if hold:
            return {"allowed": False, **hold}

        # Other active reservations (excluding the current dispatch hold being
        # transitioned) and active call sessions block stale dispatch.
        pk = phone_key(phone) if phone else None
        params: list[Any] = [etype, str(entity_id)]
        phone_clause = ""
        if pk:
            params.append(pk)
            phone_clause = f" OR cr.phone_key = ${len(params)}"
        params.append(exclude_reservation_id or "")
        other_res = await conn.fetchrow(
            f"""
            SELECT id, status, operator_id FROM contact_reservations cr
            WHERE cr.status = 'active'
              AND (cr.entity_type = $1 AND cr.entity_id = $2{phone_clause})
              AND cr.id <> ${len(params)}
            LIMIT 1
            """,
            *params,
        )
        if other_res:
            return {"allowed": False, "reason": "active_call_or_reservation", "detail": "This contact or phone is already being dialed or reserved."}
        call_col = {"lead": "lead_id", "agent": "agent_id", "buyer": "buyer_id"}[etype]
        active = await conn.fetchrow(
            f"SELECT 1 FROM active_call_sessions WHERE status='active' AND deleted_at IS NULL AND {call_col} = $1 LIMIT 1",
            str(entity_id),
        )
        if active:
            return {"allowed": False, "reason": "active_call_or_reservation", "detail": "This contact already has an active call."}

        # Retry-window recheck for ordinary queue dispatch (shared/mine/
        # coverage/adhoc). Direct/callback callers do not invoke this helper.
        # Same cutoff and exemptions as queue acquisition and summaries.
        enforce_retry = (qmode is not None or queue_list_id is not None) and not is_retry_exempt_list(queue_list_id)
        if enforce_retry:
            cutoff = get_retry_policy().cutoff_iso()
            col = {"agent": "agent_id", "buyer": "buyer_id", "lead": "lead_id"}[etype]
            recent = await conn.fetchrow(
                f"""
                SELECT 1 FROM call_logs
                WHERE {col} = $1 AND direction='outbound' AND created_at >= $2
                  AND COALESCE(disposition,'') NOT IN ({_RETRY_EXEMPT_DISPOSITIONS_SQL})
                  AND COALESCE(business_outcome,'') NOT IN ({_RETRY_EXEMPT_OUTCOMES_SQL})
                LIMIT 1
                """,
                str(entity_id), cutoff,
            )
            if recent:
                return {"allowed": False, "reason": "retry_restriction", "detail": "A newer call placed this contact inside the retry window."}
    return {"allowed": True, "reason": None, "detail": None}


async def release_unused_prefetch_reservation(
    db,
    *,
    operator_id: Optional[str],
    entity_type: Optional[str],
    entity_id: Optional[str],
    phone: Optional[str],
    reason: str = "campaign_ineligible",
) -> None:
    """Release only the unused campaign prefetch hold for this contact/phone.

    Never touches confirmed/initiating calls or other prefetched contacts.
    """
    if not operator_id:
        return
    etype = _normalize_entity_type(entity_type) if entity_type else None
    pk = phone_key(phone) if phone else None
    async with transaction(db) as conn:
        op = await conn.fetchrow(
            "SELECT id FROM operators WHERE id = $1 OR LOWER(username) = LOWER($1) LIMIT 1",
            str(operator_id),
        )
        if not op:
            return
        params: list[Any] = [str(op["id"])]
        clauses = [
            "operator_id = $1", "status = 'active'", "confirmed_at IS NULL",
            "call_sid IS NULL", "initiation_call_sid IS NULL", "purpose = 'campaign'",
        ]
        if etype and entity_id:
            params.append(etype)
            params.append(str(entity_id))
            clauses.append(f"entity_type = ${len(params) - 1} AND entity_id = ${len(params)}")
        elif pk:
            params.append(pk)
            clauses.append(f"phone_key = ${len(params)}")
        else:
            return
        rows = await conn.fetch(
            f"SELECT id FROM contact_reservations WHERE {' AND '.join(clauses)}",
            *params,
        )
    if rows:
        from callbacks.reservations import ReservationService

        svc = ReservationService(db)
        for row in rows:
            try:
                await svc.release_unused_by_id(row["id"], reason=reason)
            except Exception:
                pass
