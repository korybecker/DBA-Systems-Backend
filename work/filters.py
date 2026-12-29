"""
backend/work/filters.py

Shared SQL filters for personal work queues and scoped Power Dialing. The same
expressions back My Work list counts, filtered-result dialing, queue summary
and final pre-dispatch queue membership checks so filters cannot be bypassed.
"""

from __future__ import annotations

from typing import Any, Optional

from inventory.eligibility import ENTITY_CONFIG, ready_core_sql


def normalize_source_label(value: Optional[str]) -> str:
    """Display/aggregation normalization for equivalent source labels."""
    return " ".join(str(value or "").strip().lower().replace("_", " ").split())


def work_filter_sql(entity: str, alias: str, filters: Optional[dict], ph) -> list[str]:
    """Build filter SQL clauses using `ph(value)` parameter placeholders."""
    if not filters:
        return []
    cfg = ENTITY_CONFIG[entity]
    clauses: list[str] = []
    if not isinstance(filters, dict):
        return clauses

    entity_ids = filters.get("entity_ids")
    if entity_ids:
        ids = [str(x) for x in entity_ids if x]
        if ids:
            clauses.append(f"{alias}.id = ANY({ph(ids)}::TEXT[])")

    search = str(filters.get("search") or "").strip()
    if search:
        like = f"%{search.lower()}%"
        digits = "".join(ch for ch in search if ch.isdigit())
        phone_clause = ""
        if digits:
            phone_clause = f"OR COALESCE({cfg['phone_key_expr'].replace('c.', f'{alias}.')}, '') LIKE {ph(f'%{digits}%')}"
        clauses.append(
            f"""(
                LOWER(COALESCE({cfg['name_expr'].replace('c.', f'{alias}.')}, '')) LIKE {ph(like)}
                OR LOWER(COALESCE({cfg['email_expr'].replace('c.', f'{alias}.')}, '')) LIKE {ph(like)}
                {phone_clause}
            )"""
        )

    market = str(filters.get("market") or "").strip().lower()
    if market:
        city_expr = cfg["city_expr"].replace("c.", f"{alias}.")
        state_expr = cfg["state_expr"].replace("c.", f"{alias}.")
        clauses.append(
            f"""(
                LOWER(COALESCE({city_expr}, '')) = {ph(market)}
                OR LOWER(COALESCE({state_expr}, '')) = {ph(market)}
                OR LOWER(TRIM(COALESCE({city_expr}, '') || ', ' || COALESCE({state_expr}, ''), ', ')) LIKE {ph(f'%{market}%')}
            )"""
        )

    campaign_id = str(filters.get("campaign_id") or filters.get("original_campaign_id") or "").strip()
    if campaign_id:
        clauses.append(f"{alias}.original_campaign_list_id = {ph(campaign_id)}")

    source = filters.get("source") or filters.get("acquisition_source")
    if source:
        clauses.append(
            f"LOWER(TRIM(COALESCE({cfg['source_expr'].replace('c.', f'{alias}.')}, ''))) = {ph(normalize_source_label(source))}"
        )

    method = filters.get("method") or filters.get("acquisition_method")
    if method:
        clauses.append(
            f"LOWER(TRIM(COALESCE({cfg['method_expr'].replace('c.', f'{alias}.')}, ''))) = {ph(str(method).strip().lower())}"
        )

    status = filters.get("status")
    if status:
        clauses.append(
            f"LOWER(TRIM(COALESCE({cfg['status_expr'].replace('c.', f'{alias}.')}, ''))) = {ph(str(status).strip().lower())}"
        )

    outcome = filters.get("outcome")
    if outcome:
        val = str(outcome).strip().lower()
        if val == "none":
            clauses.append("COALESCE(ws.last_completed_outcome, '') = ''")
        else:
            clauses.append(f"LOWER(COALESCE(ws.last_completed_outcome, '')) = {ph(val)}")

    readiness = filters.get("readiness")
    if readiness:
        val = str(readiness).strip().lower()
        ready = ready_core_sql(entity, alias)
        if val == "ready":
            clauses.append(ready)
        elif val == "blocked":
            clauses.append(f"NOT {ready}")

    return clauses
