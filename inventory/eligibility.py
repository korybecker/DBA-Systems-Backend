"""
backend/inventory/eligibility.py

SQL predicate builders shared by campaign inventory counts, transactional
allocation, Needs Review and personal work queues (Phase 3B/3C).

One definition per concept:
- `evidence_sql`: real outreach/engagement proof (never allocation/ownership
  history, which may pre-date a returned-untouched allocation).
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


def evidence_sql(entity: str, alias: str = "c") -> str:
    """True when the contact has real work/engagement evidence.

    Deliberately excludes allocation/ownership history so an untouched
    allocation returned to inventory becomes eligible again.
    """
    cfg = ENTITY_CONFIG[entity]
    call_col = cfg["call_col"]
    event_col = cfg["event_col"]
    sms_kind = cfg["sms_kind"]
    stamp = ""
    if cfg["has_legacy_contact_stamp"]:
        stamp = f"""
            OR COALESCE({alias}.no_answer_count, 0) > 0
            OR COALESCE({alias}.last_contacted_at, '') <> ''
        """
    return f"""(
        EXISTS (SELECT 1 FROM call_logs cl WHERE cl.{call_col} = {alias}.id)
        OR EXISTS (SELECT 1 FROM sms_conversations sc WHERE sc.entity_kind = '{sms_kind}' AND sc.entity_id = {alias}.id AND sc.deleted_at IS NULL)
        OR EXISTS (SELECT 1 FROM events e WHERE e.{event_col} = {alias}.id AND e.deleted_at IS NULL)
        OR EXISTS (SELECT 1 FROM communication_obligations co2 WHERE co2.contact_type = '{entity}' AND co2.contact_id = {alias}.id)
        OR EXISTS (
            SELECT 1 FROM contact_work_state ws
            WHERE ws.entity_type = '{entity}' AND ws.entity_id = {alias}.id
              AND (
                    ws.first_outreach_completed_at IS NOT NULL
                    OR ws.last_completed_attempt_at IS NOT NULL
                    OR ws.last_completed_outcome IS NOT NULL
                    OR COALESCE(ws.no_contact_attempt_count, 0) > 0
                    OR ws.manual_call_again_at IS NOT NULL
                    OR ws.parked_at IS NOT NULL
                    OR COALESCE(ws.needs_review, 0) = 1
              )
        )
        {stamp}
        OR COALESCE({alias}.list_id, '') = ANY(ARRAY[{LEGACY_OPERATIONAL_LISTS_SQL}]::TEXT[])
        OR COALESCE({alias}.list_id, '') IN ('prospect-no-answer-text-list')
    )"""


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
              AND cl_active.created_at > {now_placeholder}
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
    return f"({alias}.{cfg['owner_col']} IS NULL AND {cold_condition(entity, alias)} AND {contactable_phone_sql(entity, alias)} AND NOT {evidence_sql(entity, alias)})"


def maintenance_ready_sql(entity: str, alias: str = "c") -> str:
    """Dialable contact regardless of relationship status (maintenance/No Answer)."""
    parts = [
        f"{alias}.deleted_at IS NULL",
        contactable_phone_sql(entity, alias),
        f"NOT {restricted_sql(entity, alias)}",
        active_hold_sql(entity, alias),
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
        reservation_sql(entity, alias),
    ]
    if entity == "buyer":
        parts.append(buyer_cold_eligible_sql(alias))
    return "(" + " AND ".join(parts) + ")"


def inventory_state_sql(entity: str, alias: str = "c") -> str:
    """Mutually exclusive primary inventory bucket per contact."""
    cfg = ENTITY_CONFIG[entity]
    owner = f"{alias}.{cfg['owner_col']}"
    return f"""(
        CASE
          WHEN {restricted_sql(entity, alias)} THEN 'restricted'
          WHEN {disqualified_condition(entity, alias)} THEN 'disqualified'
          WHEN {established_condition(entity, alias)} THEN 'relationships'
          WHEN {owner} IS NOT NULL AND {evidence_sql(entity, alias)} THEN 'assigned_worked'
          WHEN {owner} IS NOT NULL AND {ready_core_sql(entity, alias)} THEN 'assigned_unworked_ready'
          WHEN {owner} IS NOT NULL THEN 'assigned_unworked_blocked'
          WHEN {evidence_sql(entity, alias)} THEN 'worked_unowned'
          WHEN {available_sql(entity, alias)} THEN 'available'
          ELSE 'unallocated_blocked'
        END
    )"""


def available_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    parts = [
        f"{alias}.deleted_at IS NULL",
        ownerless_untouched_sql(entity, alias),
        f"NOT {restricted_sql(entity, alias)}",
        active_hold_sql(entity, alias),
        reservation_sql(entity, alias),
    ]
    if entity == "buyer":
        parts.append(buyer_cold_eligible_sql(alias))
    return "(" + " AND ".join(parts) + ")"


def review_sql(entity: str, alias: str = "c") -> str:
    """Needs Review: unowned Cold non-deleted contacts with evidence or flagged."""
    return f"""(
        {alias}.deleted_at IS NULL
        AND {alias}.{ENTITY_CONFIG[entity]['owner_col']} IS NULL
        AND {cold_condition(entity, alias)}
        AND (
            {evidence_sql(entity, alias)}
            OR EXISTS (
                SELECT 1 FROM contact_work_state ws
                WHERE ws.entity_type = '{entity}' AND ws.entity_id = {alias}.id
                  AND ws.needs_review = 1
            )
        )
    )"""


def contact_row_sql(entity: str, alias: str = "c") -> str:
    cfg = ENTITY_CONFIG[entity]
    owner = cfg["owner_col"]
    avail = available_sql(entity, alias)
    review = review_sql(entity, alias)
    restricted = restricted_sql(entity, alias)
    evid = evidence_sql(entity, alias)
    buyer_reason = buyer_ineligible_reason_sql(alias) if entity == "buyer" else "NULL::TEXT"
    hold = active_hold_sql(entity, alias)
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
            CASE
                WHEN {restricted} THEN 'restricted'
                WHEN {buyer_reason} IS NOT NULL THEN {buyer_reason}
                WHEN {avail} THEN 'available'
                WHEN {evid} THEN 'worked'
                WHEN NOT ({hold}) THEN 'held'
                WHEN NOT {reservation_sql(entity, alias)} THEN 'in_flight'
                ELSE 'blocked'
            END AS inventory_state,
            CASE
                WHEN {restricted} THEN 'Do not contact / suppressed'
                WHEN {buyer_reason} = 'buyer_paused' THEN 'Buyer temporarily paused'
                WHEN {buyer_reason} = 'no_longer_buying' THEN 'Buyer no longer buying'
                WHEN {buyer_reason} = 'buyer_disqualified' THEN 'Buyer qualification disqualified'
                WHEN {avail} THEN NULL
                WHEN {evid} THEN 'Has prior outreach or legacy evidence'
                WHEN NOT ({hold}) THEN 'Open communication hold or callback'
                WHEN NOT {reservation_sql(entity, alias)} THEN 'Active call or reservation'
                WHEN {review} THEN 'Needs review before shared inventory'
                ELSE 'Temporarily unavailable'
            END AS exclusion_reason
        FROM {cfg['table']} {alias}
        LEFT JOIN contact_work_state ws
          ON ws.entity_type = '{entity}' AND ws.entity_id = {alias}.id
        LEFT JOIN operators own ON own.id = {alias}.{owner}
    """


def purchase_state_sql(alias: str = "c") -> str:
    return f"""
        CASE
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'temporarily_paused' THEN 'temporarily_paused'
          WHEN COALESCE({alias}.purchasing_availability, 'unknown') = 'no_longer_buying' THEN 'no_longer_buying'
          ELSE 'active'
        END
    """
