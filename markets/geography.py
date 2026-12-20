"""
backend/markets/geography.py

Shared geographic normalization and buyer-market matching rules (Task 0.4).

This module is the single home for:
- market provenance vocabulary (mirrored by the DB CHECK in migration 079),
- state/city normalization and free-text market parsing,
- mailing vs. transaction location parsing (never conflated),
- the SQL predicate that decides whether a buyer covers a market.

The marketing campaign matcher and the property-specific buyer-blast matcher
both call `buyer_market_match_condition`, so equivalent geographic criteria
always produce equivalent results. One distinct semantic is preserved: a
whole-state marketing campaign (city is NULL) intentionally reaches every
buyer in the state, whereas a property-specific match with an unknown city
only reaches buyers with whole-state preferences. `allow_statewide_trigger`
selects that behavior explicitly.
"""

from __future__ import annotations

import re
from typing import Any, Iterable, Optional

from core.address import parse_address_parts

# ── Provenance vocabulary (mirror of migration 079 CHECK) ───────────────────
MARKET_PROVENANCE_MANUAL_CONFIRMATION = "manual_confirmation"
MARKET_PROVENANCE_SELF_REGISTRATION = "buyer_self_registration"
MARKET_PROVENANCE_CAMPAIGN_IMPORT = "campaign_import"
MARKET_PROVENANCE_HISTORICAL_TRANSACTION = "historical_transaction"
MARKET_PROVENANCE_LEGACY_INFERENCE = "legacy_inference"

VALID_MARKET_PROVENANCES = (
    MARKET_PROVENANCE_MANUAL_CONFIRMATION,
    MARKET_PROVENANCE_SELF_REGISTRATION,
    MARKET_PROVENANCE_CAMPAIGN_IMPORT,
    MARKET_PROVENANCE_HISTORICAL_TRANSACTION,
    MARKET_PROVENANCE_LEGACY_INFERENCE,
)

# Provenances that represent an explicit preference (as opposed to observed
# evidence or legacy inference). Only buyer_markets rows participate in
# geographic matching; historical observations live in a separate table and
# never authorize outreach on their own.
EXPLICIT_MARKET_PROVENANCES = (
    MARKET_PROVENANCE_MANUAL_CONFIRMATION,
    MARKET_PROVENANCE_SELF_REGISTRATION,
    MARKET_PROVENANCE_CAMPAIGN_IMPORT,
)

_STATE_RE = re.compile(r"^[A-Z]{2}$")


def normalize_state(value: Any) -> Optional[str]:
    """Trim/uppercase a 2-letter US state; return None when malformed."""
    if value is None:
        return None
    text = str(value).strip().upper()
    if not _STATE_RE.match(text):
        return None
    return text


def normalize_city(value: Any) -> Optional[str]:
    """Trim/collapse whitespace and title-case a city; blanks become None."""
    if value is None:
        return None
    text = " ".join(str(value).strip().split())
    if not text:
        return None
    return text.title()


def normalize_market_pair(city: Any, state: Any) -> Optional[tuple[Optional[str], str]]:
    """Normalize a (city, state) pair. State is required; city may be None."""
    state_norm = normalize_state(state)
    if not state_norm:
        return None
    return normalize_city(city), state_norm


def parse_market_text(value: Any) -> Optional[tuple[Optional[str], str]]:
    """Parse 'City, ST' or a bare 'ST' into a normalized (city, state) pair."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if "," in text:
        city_part, state_part = text.rsplit(",", 1)
        return normalize_market_pair(city_part, state_part)
    state_only = normalize_state(text)
    if state_only:
        return None, state_only
    return None


def normalize_market_selections(selections: Optional[Iterable[Any]]) -> list[tuple[Optional[str], str]]:
    """Normalize any accepted market selection shape, deduped in input order.

    Accepts dicts ({city, state}), (city, state) tuples, or strings ('City, ST'
    / 'ST'). Invalid entries are dropped defensively.
    """
    if not selections:
        return []
    out: list[tuple[Optional[str], str]] = []
    seen: set[tuple[str, str]] = set()
    for item in selections:
        pair: Optional[tuple[Optional[str], str]] = None
        if isinstance(item, dict):
            pair = normalize_market_pair(
                item.get("city", item.get("market_city")),
                item.get("state", item.get("market_state")),
            )
        elif isinstance(item, (tuple, list)) and len(item) == 2:
            pair = normalize_market_pair(item[0], item[1])
        else:
            pair = parse_market_text(item)
        if not pair:
            continue
        key = (pair[0] or "", pair[1])
        if key in seen:
            continue
        seen.add(key)
        out.append(pair)
    return out


def market_key(city: Optional[str], state: Optional[str]) -> tuple[str, str]:
    """Canonical dedupe key for a market row (case-insensitive city)."""
    return (normalize_city(city) or "", normalize_state(state) or "")


def market_label(city: Optional[str], state: Optional[str]) -> str:
    state_norm = normalize_state(state) or ""
    city_norm = normalize_city(city)
    if city_norm and state_norm:
        return f"{city_norm}, {state_norm}"
    return state_norm if state_norm else (city_norm or "")


def parse_location(
    *,
    address: Any = None,
    city: Any = None,
    state: Any = None,
    zip_code: Any = None,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Resolve (city, state, zip) from explicit fields with address fallback.

    Malformed or missing location yields (None, None, None) or partial values
    without raising. A state that is not a valid 2-letter abbreviation is
    treated as absent so it can never create a bogus market.
    """
    parsed_street, parsed_city, parsed_state, parsed_zip = parse_address_parts(
        str(address) if address else None
    )
    del parsed_street
    city_norm = normalize_city(city) or normalize_city(parsed_city)
    state_norm = normalize_state(state) or normalize_state(parsed_state)
    zip_text = str(zip_code or parsed_zip or "").strip() or None
    return city_norm, state_norm, zip_text


def parse_mailing_address(address: Any, city: Any = None, state: Any = None,
                          zip_code: Any = None) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Return (address, city, state, zip) for a buyer mailing location."""
    raw = str(address).strip() if address is not None and str(address).strip() else None
    city_norm, state_norm, zip_norm = parse_location(
        address=raw, city=city, state=state, zip_code=zip_code
    )
    return raw, city_norm, state_norm, zip_norm


def buyer_sendable_condition(buyer_alias: str = "b") -> str:
    """Shared communication-eligibility SQL predicate for buyer outreach.

    Marketing broadcasts and property-specific buyer blasts must agree on
    recipient eligibility. Inferred/observed market activity never grants
    consent: only existing eligibility columns and suppression lists decide
    whether a matched buyer may be contacted.
    """
    b = buyer_alias
    return (
        f"{b}.deleted_at IS NULL "
        f"AND {b}.email IS NOT NULL AND {b}.email <> '' "
        f"AND COALESCE({b}.do_not_contact, 0) = 0 "
        f"AND COALESCE({b}.email_subscribed, 1) = 1 "
        f"AND LOWER({b}.email) NOT IN ("
        f"SELECT LOWER(email) FROM email_unsubscribes)"
    )


def _market_row_condition(
    *,
    market_alias: str,
    state_param: str,
    city_param: Optional[str],
    allow_statewide_trigger: bool,
) -> str:
    if city_param is None:
        city_clause = "TRUE" if allow_statewide_trigger else f"{market_alias}.city IS NULL"
    else:
        city_clause = (
            f"({market_alias}.city IS NULL "
            f"OR LOWER({market_alias}.city) = LOWER({city_param}::TEXT))"
        )
    return f"{market_alias}.state = {state_param} AND {city_clause}"


def buyer_market_match_condition(
    *,
    buyer_alias: str,
    market_alias: str,
    state_param: str,
    city_param: Optional[str],
    allow_statewide_trigger: bool = False,
) -> str:
    """SQL predicate for joined buyer/market aliases.

    Nationwide buyers match every market. State must match; a buyer's
    whole-state preference (city NULL) matches every city in that state.
    When `allow_statewide_trigger` is True and city_param is None (a
    statewide marketing campaign), every buyer in the state matches.
    """
    row_condition = _market_row_condition(
        market_alias=market_alias,
        state_param=state_param,
        city_param=city_param,
        allow_statewide_trigger=allow_statewide_trigger,
    )
    return f"({buyer_alias}.is_nationwide = 1 OR ({row_condition}))"


def buyer_market_exists_condition(
    *,
    buyer_table: str,
    market_alias: str,
    state_param: str,
    city_param: Optional[str],
    allow_statewide_trigger: bool = False,
) -> str:
    """EXISTS-based variant used by directory filters/subqueries."""
    row_condition = _market_row_condition(
        market_alias=market_alias,
        state_param=state_param,
        city_param=city_param,
        allow_statewide_trigger=allow_statewide_trigger,
    )
    return (
        f"({buyer_table}.is_nationwide = 1 OR EXISTS ("
        f"SELECT 1 FROM buyer_markets {market_alias} "
        f"WHERE {market_alias}.buyer_id = {buyer_table}.id AND {row_condition}))"
    )
