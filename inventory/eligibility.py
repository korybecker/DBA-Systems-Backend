"""
backend/inventory/eligibility.py

SQL predicate builders shared by campaign inventory counts, transactional
allocation, Needs Review and personal work queues (Phase 3B/3C).

One definition per concept:
- `evidence_sql`: authoritative completed outreach proof (never allocation or
  ownership history, which may pre-date a returned-untouched allocation).
- `worked_sql`: completed outreach OR genuine preserved legacy/ambiguous
  evidence, so an empty work-state row never proves untouched status.
- `restricted_sql`: contact DNC, canonical call suppressions and duplicate-row
  phone DNC across the organization (shared-number safety).
- `available_sql`: ownerless, cold/Prospect, untouched, not restricted, buyer
  purchasing/qualification appropriate, contactable phone, no active call hold/
  reservation/communication hold.
- `unavailable_reason_sql`: diagnostic CASE used by inventory/work views.

Entity tables retain their existing owner columns (agents.owner_operator_id,
buyers/leads.assigned_representative_id). No second current-owner column.
"""

from __future__ import annotations

from typing import Optional

from dialer.eligibility_policy import callback_hold_clause, message_response_hold_clause

LEGACY_OPERATIONAL_LISTS = (
    "agent-no-answer-list", "agent-call-again-list", "agent-callbacks-list",
    "agent-texted-back-list", "agent-nurture-list", "agent-active-deals-list",
    "buyer-no-answer-list", "buyer-call-again-list", "buyer-callbacks-list",
    "buyer-texted-back-list", "buyer-nurture-list", "buyer-active-deals-list",
    "prospect-no-answer-list", "prospect-call-again-list", "prospect-callbacks-list",
    "prospect-callbacks-unknown-list", "prospect-texted-back-list",
    "prospect-nurture-list", "prospect-facebook-list", "prospect-facebook-no-answer-list",
)
LEGACY_OPERATIONAL_LISTS_SQL = ", ".join(f"'{v}'" for v in LEGACY_OPERATIONAL_LISTS)

ENTITY_CONFIG = {
    "agent": {
        "table": "agents",
        "owner_col": "owner_operator_id",
        "name_expr": "c.full_name",
        "phone_expr": "c.phone",
        "phone_key_expr": "c.phone_key",
        "email_expr": "c.email",
        "city_expr": "COALESCE(c.licensed_city, '')",
        "state_expr": "COALESCE(c.licensed_state, '')",
        "status_expr": "COALESCE(c.connection_status, 'Cold')",
        "source_expr": "COALESCE(c.acquisition_source, c.source, 'manual')",
        "method_expr": "COALESCE(c.acquisition_method, 'unknown')",
        "sms_kind": "agent",
        "call_col": "agent_id",
        "event_col": "agent_id",
        "created_expr": "c.created_at",
        "has_legacy_contact_stamp": True,
    },
    "buyer": {
        "table": "buyers",
        "owner_col": "assigned_representative_id",
        "name_expr": "c.full_name",
        "phone_expr": "c.phone",
        "phone_key_expr": "c.phone_key",
        "email_expr": "c.email",
        "city_expr": "COALESCE((SELECT bm.city FROM buyer_markets bm WHERE bm.buyer_id = c.id ORDER BY bm.created_at LIMIT 1), '')",
        "state_expr": "COALESCE((SELECT bm.state FROM buyer_markets bm WHERE bm.buyer_id = c.id ORDER BY bm.created_at LIMIT 1), '')",
        "status_expr": "COALESCE(c.relationship_status, 'Cold')",
        "source_expr": "COALESCE(c.acquisition_source, c.source, 'manual')",
        "method_expr": "COALESCE(c.acquisition_method, 'unknown')",
        "sms_kind": "buyer",
        "call_col": "buyer_id",
        "event_col": "buyer_id",
        "created_expr": "c.created_at",
        "has_legacy_contact_stamp": True,
    },
    "lead": {
        "table": "leads",
        "owner_col": "assigned_representative_id",
        "name_expr": "c.owner_name",
        "phone_expr": "c.owner_phone",
        "phone_key_expr": "c.owner_phone_key",
        "email_expr": "c.owner_email",
        "city_expr": "COALESCE(c.city, '')",
        "state_expr": "COALESCE(c.state, '')",
        "status_expr": "COALESCE(c.kanban_stage, 'Prospect')",
        "source_expr": "COALESCE(c.acquisition_source, c.lead_source, 'manual')",
        "method_expr": "COALESCE(c.acquisition_method, 'unknown')",
        "sms_kind": "prospect",
        "call_col": "lead_id",
        "event_col": "lead_id",
        "created_expr": "c.created_at",
        "has_legacy_contact_stamp": False,
    },
}


def normalize_domain(value: str) -> str:
    cleaned = (value or "").strip().lower()
    if cleaned in ("prospect", "prospects", "seller", "seller_prospect"):
        return "lead"
    if cleaned in ("agents",):
        return "agent"
    if cleaned in ("buyers",):
        return "buyer"
    if cleaned not in ENTITY_CONFIG:
        raise ValueError("domain must be agent, buyer, or lead")
    return cleaned


def cold_condition(entity: str, alias: str = "c") -> str:
    if entity == "lead":
        return f"COALESCE({alias}.kanban_stage, 'Prospect') = 'Prospect' AND COALESCE({alias}.buyer_intent, 0) = 0"
    if entity == "buyer":
        return f"COALESCE({alias}.relationship_status, 'Cold') = 'Cold'"
    return f"COALESCE({alias}.connection_status, 'Cold') = 'Cold'"


def established_condition(entity: str, alias: str = "c") -> str:
    if entity == "lead":
        return f"(COALESCE({alias}.kanban_stage, 'Prospect') <> 'Prospect' OR COALESCE({alias}.buyer_intent, 0) <> 0)"
    return f"COALESCE({alias}.{('relationship_status' if entity == 'buyer' else 'connection_status')}, 'Cold') IN ('Nurture','Active','Dormant')"


def disqualified_condition(entity: str, alias: str = "c") -> str:
    if entity == "agent":
        return f"COALESCE({alias}.connection_status, 'Cold') = 'Disqualified'"
    if entity == "buyer":
        return f"(COALESCE({alias}.relationship_status, 'Cold') = 'Disqualified' OR COALESCE({alias}.qualification_status, 'unqualified') = 'disqualified')"
    return "FALSE"


def buyer_ineligible_reason_sql(alias: str = "c") -> str:
    return f"""
        CASE
          WHEN COALESCE({alias}.qualification_status, 'unqualified') = 'disqualified' THEN 'buyer_disqualified'
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'no_longer_buying' THEN 'no_longer_buying'
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'temporarily_paused' THEN 'buyer_paused'
          ELSE NULL
        END
    """


def contactable_phone_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    return f"({cfg['phone_key_expr'].format(c=alias) if '{c}' in cfg['phone_key_expr'] else cfg['phone_key_expr'].replace('c.', f'{alias}.')} IS NOT NULL AND {cfg['phone_key_expr'].replace('c.', f'{alias}.')} <> '')"


def completed_outreach_sql(entity: str, alias: str = "c") -> str:
    """Authoritative completed outreach (contact_work_state / ledger only).

    Raw call logs, conversations, events or obligations never independently
    establish outreach completion — provider failures suggest an attempt but
    leave first_outreach_completed_at/last_completed_outcome untouched.
    """
    return f"""(
        EXISTS (
            SELECT 1 FROM contact_work_state ws_done
            WHERE ws_done.entity_type = '{entity}' AND ws_done.entity_id = {alias}.id
              AND (
                    ws_done.first_outreach_completed_at IS NOT NULL
                    OR ws_done.last_completed_outcome IS NOT NULL
                    OR COALESCE(ws_done.no_contact_attempt_count, 0) > 0
              )
        )
    )"""


def evidence_sql(entity: str, alias: str = "c") -> str:
    """Backward-compatible name: now authoritative completed outreach only."""
    return completed_outreach_sql(entity, alias)


def raw_legacy_evidence_sql(entity: str, alias: str = "c") -> str:
    """Genuine pre-ledger outreach/list evidence, excluding failed deliveries.

    Provider-failure call logs and failed-only inbound/outbound SMS attempts do
    not establish historical outreach, so a contact carrying only those benign
    artifacts can still return untouched. Legacy operational list membership
    and no-answer/last-contacted stamps remain evidence.
    """
    cfg = ENTITY_CONFIG[entity]
    call_col = cfg["call_col"]
    sms_kind = cfg["sms_kind"]
    stamp = ""
    if cfg["has_legacy_contact_stamp"]:
        stamp = f"""
            OR COALESCE({alias}.no_answer_count, 0) > 0
            OR COALESCE({alias}.last_contacted_at, '') <> ''
        """
    return f"""(
        EXISTS (
            SELECT 1 FROM call_logs cl_hist
            WHERE cl_hist.{call_col} = {alias}.id
              AND LOWER(COALESCE(cl_hist.business_outcome, '')) <> 'failed'
              AND LOWER(COALESCE(cl_hist.disposition, '')) <> 'failed'
              AND COALESCE(cl_hist.outbound_dispatch_state, '') IN ('', 'initiated')
        )
        OR EXISTS (
            SELECT 1 FROM sms_conversations sc_hist
            WHERE sc_hist.entity_kind = '{sms_kind}' AND sc_hist.entity_id = {alias}.id
              AND EXISTS (
                  SELECT 1 FROM sms_messages sm_hist
                  WHERE sm_hist.conversation_id = sc_hist.id
                    AND (
                        LOWER(COALESCE(sm_hist.direction, '')) = 'inbound'
                        OR (
                            LOWER(COALESCE(sm_hist.direction, '')) = 'outbound'
                            AND COALESCE(sm_hist.is_batch, 0) = 0
                            AND LOWER(COALESCE(NULLIF(sm_hist.origin, ''), 'manual')) = 'manual'
                            AND (
                                LOWER(COALESCE(sm_hist.status, '')) IN ('sent', 'delivered')
                                OR LOWER(COALESCE(sm_hist.provider_status, '')) IN ('sent', 'delivered')
                            )
                        )
                    )
              )
        )
        {stamp}
        OR COALESCE({alias}.list_id, '') = ANY(ARRAY[{LEGACY_OPERATIONAL_LISTS_SQL}]::TEXT[])
        OR COALESCE({alias}.list_id, '') IN ('prospect-no-answer-text-list')
    )"""


def historical_legacy_evidence_sql(entity: str, alias: str = "c") -> str:
    """Historical legacy evidence (or explicit review flag) for inventory.

    Deliberately excludes live events/obligations (temporary restrictions).
    Benign/empty work-state rows (review notes, parking, Call Again, provider
    failure attempt timestamps) never mask raw historical evidence, so a
    previously worked/ambiguous contact is not mistaken for untouched.
    """
    return f"""(
        EXISTS (
            SELECT 1 FROM contact_work_state ws_hist
            WHERE ws_hist.entity_type = '{entity}' AND ws_hist.entity_id = {alias}.id
              AND COALESCE(ws_hist.needs_review, 0) = 1
        )
        OR {raw_legacy_evidence_sql(entity, alias)}
    )"""


def worked_sql(entity: str, alias: str = "c") -> str:
    """Completed outreach or preserved historical/ambiguous classification.

    Used wherever an empty work-state row must not prove untouched status:
    initial work queues, Return Untouched eligibility, capacity/reassignment
    accounting and primary inventory classification.
    """
    return f"({completed_outreach_sql(entity, alias)} OR {historical_legacy_evidence_sql(entity, alias)})"


def pending_event_sql(entity: str, alias: str = "c") -> str:
    """A pending scheduled event temporarily blocks ordinary outreach."""
    cfg = ENTITY_CONFIG[entity]
    event_col = cfg["event_col"]
    return f"""(
        EXISTS (
            SELECT 1 FROM events e_pending
            WHERE e_pending.{event_col} = {alias}.id
              AND e_pending.deleted_at IS NULL
              AND LOWER(COALESCE(e_pending.status, '')) = 'pending'
        )
    )"""


def parked_sql(entity: str, alias: str = "c") -> str:
    """True while the contact is manually parked (blocks automated dialing)."""
    return f"""(
        EXISTS (
            SELECT 1 FROM contact_work_state ws_park
            WHERE ws_park.entity_type = '{entity}' AND ws_park.entity_id = {alias}.id
              AND ws_park.parked_at IS NOT NULL
        )
    )"""


def manual_call_again_sql(entity: str, alias: str = "c") -> str:
    return f"""(
        EXISTS (
            SELECT 1 FROM contact_work_state ws_ca
            WHERE ws_ca.entity_type = '{entity}' AND ws_ca.entity_id = {alias}.id
              AND ws_ca.manual_call_again_at IS NOT NULL
        )
    )"""


def active_commitment_sql(entity: str, alias: str = "c") -> str:
    """Temporary readiness blocker from pending commitments/holds."""
    return f"(NOT {active_hold_sql(entity, alias)} OR {pending_event_sql(entity, alias)})"


def restricted_sql(entity: str, alias: str = "c") -> str:
    """True when the contact or its phone is DNC/suppressed for calls."""
    cfg = ENTITY_CONFIG[entity]
    pk = cfg["phone_key_expr"].replace("c.", f"{alias}.")
    now_placeholder = "TO_CHAR(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')"
    return f"""(
        COALESCE({alias}.do_not_contact, 0) = 1
        OR EXISTS (
            SELECT 1 FROM communication_suppressions s
            WHERE s.address_key = {pk}
              AND s.channel IN ('all','call')
              AND s.revoked_at IS NULL
              AND (s.expires_at IS NULL OR s.expires_at = '' OR s.expires_at > {now_placeholder})
              AND (s.organization_id IS NULL OR s.organization_id = {alias}.organization_id)
        )
        OR ({pk} IS NOT NULL AND {pk} <> '' AND (
            EXISTS (SELECT 1 FROM agents a2 WHERE a2.organization_id = {alias}.organization_id AND a2.phone_key = {pk} AND a2.deleted_at IS NULL AND a2.do_not_contact = 1)
            OR EXISTS (SELECT 1 FROM buyers b2 WHERE b2.organization_id = {alias}.organization_id AND b2.phone_key = {pk} AND b2.deleted_at IS NULL AND b2.do_not_contact = 1)
            OR EXISTS (SELECT 1 FROM leads l2 WHERE l2.organization_id = {alias}.organization_id AND l2.owner_phone_key = {pk} AND l2.deleted_at IS NULL AND l2.do_not_contact = 1)
        ))
    )"""


def active_hold_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    pk = cfg["phone_key_expr"].replace("c.", f"{alias}.")
    return f"({callback_hold_clause(alias, entity, pk)} AND {message_response_hold_clause(alias, entity, pk)})"


def reservation_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    pk = cfg["phone_key_expr"].replace("c.", f"{alias}.")
    now_placeholder = "TO_CHAR(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')"
    active_call_cutoff = "TO_CHAR((clock_timestamp() AT TIME ZONE 'UTC') - INTERVAL '4 hours','YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"')"
    return f"""(
        NOT EXISTS (
            SELECT 1 FROM contact_reservations cr
            WHERE cr.status = 'active' AND cr.expires_at > {now_placeholder}
              AND (
                    (cr.entity_type = '{entity}' AND cr.entity_id = {alias}.id)
                    OR (cr.phone_key IS NOT NULL AND cr.phone_key <> '' AND cr.phone_key = {pk})
              )
              AND (cr.organization_id IS NULL OR {alias}.organization_id IS NULL OR cr.organization_id = {alias}.organization_id)
        )
        AND NOT EXISTS (
            SELECT 1 FROM call_logs cl_active
            WHERE cl_active.{cfg['call_col']} = {alias}.id
              AND cl_active.direction = 'outbound'
              AND cl_active.created_at > {active_call_cutoff}
              AND COALESCE(cl_active.disposition, '') = ''
              AND COALESCE(cl_active.business_outcome, '') = ''
              AND cl_active.call_sid IS NOT NULL
        )
    )"""


def buyer_cold_eligible_sql(alias: str = "c") -> str:
    return f"""(
        COALESCE({alias}.qualification_status, 'unqualified') <> 'disqualified'
        AND COALESCE({alias}.purchasing_availability, 'unknown') NOT IN ('temporarily_paused','no_longer_buying')
    )"""


def ownerless_untouched_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    return f"""(
        {alias}.{cfg['owner_col']} IS NULL
        AND {cold_condition(entity, alias)}
        AND {contactable_phone_sql(entity, alias)}
        AND NOT {worked_sql(entity, alias)}
        AND NOT EXISTS (
            SELECT 1 FROM contact_work_state ws_untouched
            WHERE ws_untouched.entity_type = '{entity}' AND ws_untouched.entity_id = {alias}.id
              AND (ws_untouched.manual_call_again_at IS NOT NULL OR ws_untouched.parked_at IS NOT NULL)
        )
    )"""


def maintenance_ready_sql(entity: str, alias: str = "c") -> str:
    """Dialable contact regardless of relationship status (maintenance/No Answer)."""
    parts = [
        f"{alias}.deleted_at IS NULL",
        contactable_phone_sql(entity, alias),
        f"NOT {restricted_sql(entity, alias)}",
        active_hold_sql(entity, alias),
        f"NOT {pending_event_sql(entity, alias)}",
        f"NOT {parked_sql(entity, alias)}",
        reservation_sql(entity, alias),
    ]
    if entity == "buyer":
        parts.append(buyer_cold_eligible_sql(alias))
    return "(" + " AND ".join(parts) + ")"


def ready_core_sql(entity: str, alias: str = "c") -> str:
    """Contact-level readiness for outreach (ignores ownership/evidence)."""
    parts = [
        f"{alias}.deleted_at IS NULL",
        cold_condition(entity, alias),
        contactable_phone_sql(entity, alias),
        f"NOT {restricted_sql(entity, alias)}",
        active_hold_sql(entity, alias),
        f"NOT {pending_event_sql(entity, alias)}",
        f"NOT {parked_sql(entity, alias)}",
        reservation_sql(entity, alias),
    ]
    if entity == "buyer":
        parts.append(buyer_cold_eligible_sql(alias))
    return "(" + " AND ".join(parts) + ")"


def readiness_reason_sql(entity: str, alias: str = "c") -> str:
    """Specific temporary blocker for this contact, or NULL when dial-ready."""
    buyer_reason = buyer_ineligible_reason_sql(alias) if entity == "buyer" else "NULL::TEXT"
    return f"""(
        CASE
          WHEN {restricted_sql(entity, alias)} THEN 'Do not contact or suppressed'
          WHEN {buyer_reason} = 'buyer_paused' THEN 'Buyer temporarily paused'
          WHEN {buyer_reason} = 'no_longer_buying' THEN 'Buyer no longer buying'
          WHEN {buyer_reason} = 'buyer_disqualified' THEN 'Buyer qualification disqualified'
          WHEN NOT {contactable_phone_sql(entity, alias)} THEN 'No dialable phone number'
          WHEN NOT {active_hold_sql(entity, alias)} THEN 'Open callback or text response obligation'
          WHEN {pending_event_sql(entity, alias)} THEN 'Pending scheduled commitment'
          WHEN {parked_sql(entity, alias)} THEN 'Parked — unpark to dial'
          WHEN NOT {reservation_sql(entity, alias)} THEN 'Active call or reservation'
          ELSE NULL
        END
    )"""


def inventory_state_sql(entity: str, alias: str = "c") -> str:
    """Mutually exclusive primary inventory bucket per contact."""
    cfg = ENTITY_CONFIG[entity]
    owner = f"{alias}.{cfg['owner_col']}"
    worked = worked_sql(entity, alias)
    return f"""(
        CASE
          WHEN {restricted_sql(entity, alias)} THEN 'restricted'
          WHEN {disqualified_condition(entity, alias)} THEN 'disqualified'
          WHEN {established_condition(entity, alias)} THEN 'relationships'
          WHEN {owner} IS NOT NULL AND {worked} THEN 'assigned_worked'
          WHEN {owner} IS NOT NULL AND {ready_core_sql(entity, alias)} THEN 'assigned_unworked_ready'
          WHEN {owner} IS NOT NULL THEN 'assigned_unworked_blocked'
          WHEN {worked} THEN 'worked_unowned'
          WHEN {available_sql(entity, alias)} THEN 'available'
          ELSE 'unallocated_blocked'
        END
    )"""


def available_sql(entity: str, alias: str = "c") -> str:
    parts = [
        f"{alias}.deleted_at IS NULL",
        ownerless_untouched_sql(entity, alias),
        f"NOT {restricted_sql(entity, alias)}",
        active_hold_sql(entity, alias),
        f"NOT {pending_event_sql(entity, alias)}",
        reservation_sql(entity, alias),
    ]
    if entity == "buyer":
        parts.append(buyer_cold_eligible_sql(alias))
    elif entity == "lead":
        # Phase 5C: opportunity responsibility and durable management
        # reassignment state also protect contacts from shared-inventory release.
        parts.append(f"COALESCE({alias}.opportunity_owner_operator_id, '') = ''")
        parts.append(f"COALESCE({alias}.opportunity_reassignment_required, 0) = 0")
    return "(" + " AND ".join(parts) + ")"


def review_sql(entity: str, alias: str = "c") -> str:
    """Needs Review: unowned Cold contacts with historical/completed evidence."""
    lead_guard = (
        f" AND COALESCE({alias}.opportunity_reassignment_required, 0) = 0"
        if entity == "lead" else ""
    )
    return f"""(
        {alias}.deleted_at IS NULL
        AND {alias}.{ENTITY_CONFIG[entity]['owner_col']} IS NULL
        AND {cold_condition(entity, alias)}{lead_guard}
        AND (
            {completed_outreach_sql(entity, alias)}
            OR {historical_legacy_evidence_sql(entity, alias)}
            OR EXISTS (
                SELECT 1 FROM contact_work_state ws_rev
                WHERE ws_rev.entity_type = '{entity}' AND ws_rev.entity_id = {alias}.id
                  AND ws_rev.needs_review = 1
            )
        )
    )"""


def contact_row_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    owner = cfg["owner_col"]
    avail = available_sql(entity, alias)
    review = review_sql(entity, alias)
    restricted = restricted_sql(entity, alias)
    worked = worked_sql(entity, alias)
    buyer_reason = buyer_ineligible_reason_sql(alias) if entity == "buyer" else "NULL::TEXT"
    ready = ready_core_sql(entity, alias)
    reason = readiness_reason_sql(entity, alias)
    return f"""
        SELECT
            {alias}.id,
            {alias}.organization_id,
            {cfg['name_expr']} AS name,
            {cfg['phone_expr']} AS phone,
            {cfg['email_expr']} AS email,
            {cfg['city_expr']} AS city,
            {cfg['state_expr']} AS state,
            {cfg['status_expr']} AS status,
            {cfg['source_expr']} AS acquisition_source,
            {cfg['method_expr']} AS acquisition_method,
            {alias}.{owner} AS owner_operator_id,
            own.username AS owner_username,
            own.first_name AS owner_first_name,
            own.last_name AS owner_last_name,
            {alias}.original_campaign_list_id,
            {alias}.list_id,
            {alias}.created_at,
            ws.first_outreach_completed_at,
            ws.last_completed_outcome,
            ws.no_contact_attempt_count,
            ws.needs_review,
            ws.last_attempt_at,
            ws.last_completed_attempt_at,
            ws.manual_call_again_at,
            ws.parked_at,
            ws.parked_note,
            ws.parked_follow_up_at,
            wa_active.allocated_at,
            wa_active.allocated_to_operator_id,
            {inventory_state_sql(entity, alias)} AS inventory_state,
            CASE
                WHEN {restricted} THEN 'Do not contact or suppressed'
                WHEN {buyer_reason} = 'buyer_paused' THEN 'Buyer temporarily paused'
                WHEN {buyer_reason} = 'no_longer_buying' THEN 'Buyer no longer buying'
                WHEN {buyer_reason} = 'buyer_disqualified' THEN 'Buyer qualification disqualified'
                WHEN {alias}.{owner} IS NOT NULL AND {worked} THEN {reason}
                WHEN {alias}.{owner} IS NOT NULL AND {ready} THEN NULL
                WHEN {alias}.{owner} IS NULL AND {avail} THEN NULL
                WHEN {alias}.{owner} IS NULL AND {review} THEN 'Needs review before shared inventory'
                ELSE {reason}
            END AS exclusion_reason
        FROM {cfg['table']} {alias}
        LEFT JOIN contact_work_state ws
          ON ws.entity_type = '{entity}' AND ws.entity_id = {alias}.id
        LEFT JOIN operators own ON own.id = {alias}.{owner}
        LEFT JOIN work_allocations wa_active
          ON wa_active.entity_type = '{entity}' AND wa_active.entity_id = {alias}.id
         AND wa_active.state = 'active'
    """


def purchase_state_sql(alias: str = "c") -> str:
    return f"""
        CASE
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'temporarily_paused' THEN 'temporarily_paused'
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'no_longer_buying' THEN 'no_longer_buying'
          ELSE 'active'
        END
    """
