"""
backend/leads/importer.py

CSV import adapter for POST /api/leads/import (SYSTEM_DESIGN.md §3.3).

Normalizes third-party CSV exports onto the canonical BulkLeadItem fields
before Pydantic validation. Header names are matched after normalization
(BOM/case/punctuation-insensitive) against an alias registry instead of exact
string equality, so casing/spacing variants and new columns do not silently
break a format.

Supported shapes:
- Propwire seller export (Owner N First/Last Name, Do Not N Call, Phone N,
  Living Square Feet, Property URL, Estimated Value)
- Propwire cash-buyers export (Buyer First/Last Name, Mailing Address,
  Phone 1-3, Email, Profile URL) — also the "People Leads" saved-search export.
  Vendor intelligence attributes (Buyer Type, Total Transactions #, Avg Sale $,
  Properties Owned, County, Last Transaction Date, Name 1, Profile URL, phone
  slot metadata) are carried as a structured `intelligence` observation in
  addition to the legacy raw_description summary, and never touch buyer_type.
- DealMachine export (associated_property_address_*, first_name/last_name,
  phone_1..3)
- Generic CSVs carrying canonical snake_case columns or common aliases

Rows expand owners x phones into separate canonical items (the leads
import path then merges same-address items into potential_contacts). Buyer-list
imports include vendor DNC-flagged phone slots as well — Propwire's per-phone
DNC flags suppressed most buyer numbers — while seller/generic imports keep the
DNC skip. The row-level Litigator/TCPA suppression applies to every import.
Every candidate is sanitized (numeric coercion, phone digits, empty-address
rows dropped for CSV input) so one malformed row can never fail the whole batch
with a 422 validation error.
"""

from __future__ import annotations

import math
import re
from typing import Any, Optional

# Canonical BulkLeadItem fields carried through the adapter.
VALID_IMPORT_KEYS = frozenset({
    "source_url", "address", "listed_price", "arv_override",
    "owner_name", "owner_phone", "owner_email", "lead_source", "agent_id",
    "list_id", "beds", "baths", "sqft", "year_built", "dom", "price_cuts",
    "raw_description", "intelligence",
    # Task 0.4: buyer mailing location (never an investment market)
    "mailing_address", "mailing_city", "mailing_state", "mailing_zip",
    # Task 0.4: confirmed transaction/property location -> observed activity
    "property_address", "property_city", "property_state", "property_zip",
    "transaction_address", "transaction_city", "transaction_state", "transaction_zip",
    "last_transaction_address", "last_transaction_city", "last_transaction_state",
    "last_transaction_zip",
})

PROPWIRE_BUYER_DEFAULT_SOURCE = "Propwire Buyer"
PROPWIRE_BUYER_PROVIDER = "propwire"

# Header aliases (normalized: lowercase, punctuation collapsed to spaces).
FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "source_url": (
        "source url", "property url", "profile url", "listing url", "url",
    ),
    "address": (
        "address", "property address", "street address", "full address",
        "mailing address", "address line 1", "property address full",
        "associated property address full", "associated property address line 1",
    ),
    "city": (
        "city", "property city", "associated property address city",
    ),
    "state": (
        "state", "property state", "associated property address state",
    ),
    "zip": (
        "zip", "zip code", "postal code", "property zip",
        "associated property address zip",
    ),
    "owner_name": (
        "owner name", "full name", "contact name", "seller name", "name",
    ),
    "owner_phone": (
        "owner phone", "phone", "phone number", "primary phone", "mobile phone",
        "mobile", "cell", "cell phone",
    ),
    "owner_email": (
        "owner email", "email", "email 1", "email address", "e mail",
    ),
    "listed_price": (
        "listed price", "list price", "price", "estimated value", "est value",
        "estimated value usd",
    ),
    "beds": ("beds", "bedrooms", "bedroom"),
    "baths": ("baths", "bathrooms", "bathroom"),
    "sqft": (
        "sqft", "square feet", "living square feet", "living sqft", "sq ft",
        "building sqft",
    ),
    "year_built": ("year built", "yearbuilt"),
    "dom": ("dom", "days on market"),
    "raw_description": ("raw description", "description", "listing description"),
}

# Values that mean "do not dial" for a Do Not N Call / DNC flag column.
_BLOCKED_FLAG_VALUES = frozenset({
    "dnc", "tcpa", "do not call", "do not dial", "blocked", "litigator",
    "yes", "true", "1", "y",
})

# Dedicated transaction/property location columns. Deliberately disjoint from
# mailing address columns so a buyer CSV cannot conflate the two (Task 0.4).
_TRANSACTION_ADDRESS_ALIASES = (
    "property address", "property address full", "transaction address",
    "transaction property address", "last transaction address",
    "last transaction property address", "property address line 1",
    "last transaction address line 1", "property street address",
)
_TRANSACTION_CITY_ALIASES = (
    "property city", "transaction city", "transaction property city",
    "last transaction city", "last transaction property city",
    "property address city",
)
_TRANSACTION_STATE_ALIASES = (
    "property state", "transaction state", "transaction property state",
    "last transaction state", "last transaction property state",
    "property address state",
)
_TRANSACTION_ZIP_ALIASES = (
    "property zip", "property zip code", "transaction zip",
    "transaction zip code", "transaction property zip",
    "last transaction zip", "last transaction property zip",
    "property address zip",
)

# Propwire's row-level Litigator column: "tcpa" marks a litigator; suppress
# every number on that row (the per-phone Do Not N Call cells are often blank).
_LITIGATOR_BLOCKED = frozenset({
    "tcpa", "litigator", "dnc", "yes", "true", "1", "y", "blocked",
})

# Phone slot columns: "Phone 1", "phone_1", "Phone1", "Phone Number 2".
_PHONE_SLOT_RE = re.compile(r"^(?:phone(?: number)? (\d+)|phone(\d+))$")

_EMPTY_DNC_VALUES = frozenset({"", "no", "false", "0", "n", "ok", "clear", "allowed", "none"})

_PROPWIRE_SELLER_HEADERS = frozenset({
    "owner 1 first name", "living square feet", "property url",
})
_PROPWIRE_BUYER_HEADERS = frozenset({"buyer first name", "buyer last name"})


def normalize_header(value: Any) -> str:
    """Normalize a CSV header / flag value for alias matching."""
    text = str(value or "").replace("\ufeff", "")
    text = text.strip().lower()
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return " ".join(text.split())


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    return str(value).strip()


def _to_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    text = _clean_text(value)
    if not text:
        return None
    text = text.replace(",", "").replace("$", "").replace("%", "").strip()
    if not text:
        return None
    try:
        num = float(text)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _to_positive_float(value: Any) -> Optional[float]:
    num = _to_float(value)
    return num if num is not None and num > 0 else None


def _to_nonneg_int(value: Any) -> Optional[int]:
    num = _to_float(value)
    if num is None or num < 0:
        return None
    return int(num)


def _to_nonneg_float(value: Any) -> Optional[float]:
    num = _to_float(value)
    if num is None or num < 0:
        return None
    return num


def clean_phone(value: Any) -> Optional[str]:
    """
    Normalize a dialable phone to 10 digits (US/CA). Returns None for values
    that do not carry a 10-digit number, so junk/placeholder numbers are not
    imported as dialable.
    """
    raw = _clean_text(value)
    if not raw:
        return None
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10:
        return None
    return digits


def normalize_email(value: Any) -> Optional[str]:
    email = _clean_text(value).lower()
    return email or None


def compose_address(addr: Any, city: Any, state: Any, zip_code: Any) -> str:
    """Compose "Street, City, ST ZIP" (blank street -> '')."""
    street = _clean_text(addr)
    city_s = _clean_text(city)
    state_s = _clean_text(state)
    zip_s = _clean_text(zip_code)
    if not street:
        return ""
    city_state = f"{city_s}, {state_s}".strip(", ") if (city_s or state_s) else ""
    if city_state and zip_s:
        return f"{street}, {city_state} {zip_s}"
    if city_state:
        return f"{street}, {city_state}"
    if zip_s:
        return f"{street}, {zip_s}"
    return street


def _compose_market_address(city: Any, state: Any, zip_code: Any) -> str:
    """Fallback address when only city/state/zip are present (buyer rows)."""
    city_s = _clean_text(city)
    state_s = _clean_text(state)
    zip_s = _clean_text(zip_code)
    city_state = f"{city_s}, {state_s}".strip(", ")
    if not city_state:
        return ""
    return f"{city_state} {zip_s}".strip() if zip_s else city_state


def _index_row(raw_row: dict) -> dict[str, str]:
    """
    Normalized header -> trimmed string value. Canonical snake_case keys win
    over raw CSV columns that normalize to the same name.
    """
    norm: dict[str, str] = {}
    for key, value in raw_row.items():
        if key in VALID_IMPORT_KEYS:
            continue
        nk = normalize_header(key)
        if not nk:
            continue
        text = _clean_text(value)
        if nk not in norm or (not norm[nk] and text):
            norm[nk] = text
    for key in VALID_IMPORT_KEYS:
        if key in raw_row and raw_row[key] is not None:
            nk = normalize_header(key)
            text = _clean_text(raw_row[key])
            if text or nk not in norm:
                norm[nk] = text
    return norm


def _lookup(norm: dict[str, str], aliases: tuple[str, ...]) -> str:
    for alias in aliases:
        value = norm.get(alias, "")
        if value:
            return value
    return ""


def _is_blocked_flag(value: Any) -> bool:
    text = normalize_header(value)
    if not text or text in _EMPTY_DNC_VALUES:
        return False
    return text in _BLOCKED_FLAG_VALUES


def _is_litigator_blocked(value: Any) -> bool:
    text = normalize_header(value)
    return bool(text) and text in _LITIGATOR_BLOCKED


def _collect_phone_slots(norm: dict[str, str]) -> list[dict[str, Any]]:
    """
    Inspect every Phone N slot column and capture its normalized value, type
    hint, DNC flag, and whether it is dialable. Shared by phone expansion and
    the buyer intelligence metadata so both agree on what each slot contained.
    """
    slots: list[dict[str, Any]] = []
    for key in list(norm.keys()):
        match = _PHONE_SLOT_RE.match(key)
        if not match:
            continue
        slot = int(match.group(1) or match.group(2))
        value = norm.get(key, "")
        if not value:
            continue
        flag_keys = (
            f"do not {slot} call", f"do not call {slot}", f"do not dial {slot}",
            f"dnc {slot}", f"dnc phone {slot}", f"phone {slot} dnc",
            f"phone {slot} do not call",
        )
        dnc = any(_is_blocked_flag(norm.get(flag_key, "")) for flag_key in flag_keys)
        phone = clean_phone(value)
        phone_type = norm.get(f"phone {slot} type", "") or None
        slots.append({
            "slot": slot,
            "phone": phone,
            "phone_type": phone_type,
            "dnc": dnc,
            "dialable": bool(phone and not dnc),
        })
    slots.sort(key=lambda entry: entry["slot"])
    return slots


def _discover_phone_slots(
    norm: dict[str, str], *, include_dnc: bool = False
) -> list[str]:
    """
    Collect phones from slot columns (Phone 1, phone_1, ...), ordered
    by slot number. A slot is skipped when its matching DNC flag column
    (Do Not N Call, DNC N, Phone N DNC, ...) carries a blocking value, unless
    `include_dnc` is set (buyer-list imports keep every valid number; the DNC
    flags remain in vendor metadata).
    """
    phones: list[str] = []
    seen: set[str] = set()
    for slot in _collect_phone_slots(norm):
        phone = slot.get("phone")
        if not phone or not (slot.get("dialable") or include_dnc):
            continue
        if phone in seen:
            continue
        seen.add(phone)
        phones.append(phone)
    return phones


def _collect_seller_owners(norm: dict[str, str]) -> list[str]:
    owners: list[str] = []
    seen: set[str] = set()
    for i in range(1, 7):
        first = norm.get(f"owner {i} first name", "")
        last = norm.get(f"owner {i} last name", "")
        direct = norm.get(f"owner {i} name", "")
        name = f"{first} {last}".strip() or direct.strip()
        if name and name not in seen:
            seen.add(name)
            owners.append(name)
    return owners


def _buyer_raw_description(norm: dict[str, str]) -> str:
    parts: list[str] = []
    buyer_type = norm.get("buyer type", "")
    if buyer_type:
        parts.append(f"Buyer Type: {buyer_type}")
    transactions = norm.get("total transactions", "")
    if transactions:
        parts.append(f"{transactions} transactions")
    avg_sale = norm.get("avg sale", "")
    if avg_sale:
        parts.append(f"Avg Sale ${avg_sale}")
    owned = norm.get("properties owned", "")
    if owned:
        parts.append(f"{owned} properties owned")
    county = norm.get("county", "")
    if county:
        parts.append(f"County: {county}")
    return " · ".join(parts)


def _buyer_intelligence(norm: dict[str, str], source_url: str) -> Optional[dict[str, Any]]:
    """
    Build the structured vendor observation for a PropWire cash-buyers row.

    Missing cells stay None (unknown), never 0. Vendor classification is kept
    in its own field — it never flows into the manually-curated buyer_type.
    Phone slot metadata preserves DNC/type context for multi-phone rows.
    """
    buyer_type = norm.get("buyer type", "").strip() or None
    last_transaction_date = norm.get("last transaction date", "").strip() or None
    total_transactions = _to_nonneg_int(norm.get("total transactions"))
    avg_sale_price = _to_nonneg_float(norm.get("avg sale"))
    properties_owned = _to_nonneg_int(norm.get("properties owned"))
    county = norm.get("county", "").strip() or None
    contact_name = norm.get("name 1", "").strip() or None
    profile_url = (source_url or norm.get("profile url", "")).strip() or None

    metadata: dict[str, Any] = {}
    phone_slots = _collect_phone_slots(norm)
    if phone_slots and any(
        slot.get("phone_type") or slot.get("dnc") for slot in phone_slots
    ):
        metadata["phone_slots"] = phone_slots
    if _is_litigator_blocked(norm.get("litigator", "")):
        metadata["litigator_blocked"] = True
    age = norm.get("age", "").strip()
    if age and metadata:
        metadata["age"] = age

    observation: dict[str, Any] = {
        "provider": PROPWIRE_BUYER_PROVIDER,
        "source_buyer_type": buyer_type,
        "total_transactions": total_transactions,
        "avg_sale_price": avg_sale_price,
        "properties_owned": properties_owned,
        "county": county,
        "last_transaction_date": last_transaction_date,
        "contact_name": contact_name,
        "source_profile_url": profile_url,
        "source_metadata": metadata or None,
    }
    has_value = any(
        value is not None
        for key, value in observation.items()
        if key != "provider"
    )
    return observation if has_value else None


def _is_csv_row(raw_row: dict) -> bool:
    """True when the row carries any non-canonical CSV columns."""
    return any(key not in VALID_IMPORT_KEYS for key in raw_row)


def adapt_csv_rows(
    raw_leads: list[Any],
    *,
    allow_missing_address: bool = False,
    include_dnc_phones: bool = False,
) -> list[dict]:
    """
    Expand raw CSV rows into canonical BulkLeadItem dicts.

    Owners x phones are expanded into separate items. CSV rows that cannot
    produce a non-empty address are dropped for lead imports; buyer-list
    imports set `allow_missing_address=True` because a buyer with only a name
    and phone is valid and must simply remain geographically unclassified.
    Buyer-list imports also set `include_dnc_phones=True` so DNC-flagged
    Propwire numbers are imported alongside non-DNC numbers (the per-phone flag
    is still preserved in intelligence metadata).
    """
    expanded: list[dict] = []

    for raw_row in raw_leads or []:
        if hasattr(raw_row, "model_dump"):
            row = raw_row.model_dump()
        elif isinstance(raw_row, dict):
            row = dict(raw_row)
        else:
            continue

        norm = _index_row(row)
        headers = set(norm.keys())
        csv_row = _is_csv_row(row)

        is_propwire_seller = bool(headers & _PROPWIRE_SELLER_HEADERS)
        is_propwire_buyer = (not is_propwire_seller) and (
            bool(headers & _PROPWIRE_BUYER_HEADERS)
            or (
                "mailing address" in headers
                and any(_PHONE_SLOT_RE.match(h) for h in headers)
            )
        )

        # ── Shared alias-driven canonical values ──────────────────────
        canonical_address = _clean_text(row.get("address"))
        address = ""
        city = norm.get("city") or _lookup(norm, FIELD_ALIASES["city"])
        state = norm.get("state") or _lookup(norm, FIELD_ALIASES["state"])
        zip_code = norm.get("zip") or _lookup(norm, FIELD_ALIASES["zip"])
        source_url = _clean_text(row.get("source_url")) or _lookup(norm, FIELD_ALIASES["source_url"])
        owner_email = (
            _clean_text(row.get("owner_email"))
            or _lookup(norm, FIELD_ALIASES["owner_email"])
        )
        listed_price = _to_positive_float(
            row.get("listed_price") if row.get("listed_price") not in (None, "") else _lookup(norm, FIELD_ALIASES["listed_price"])
        )
        beds = _to_nonneg_int(row.get("beds") if row.get("beds") not in (None, "") else _lookup(norm, FIELD_ALIASES["beds"]))
        baths = _to_nonneg_float(row.get("baths") if row.get("baths") not in (None, "") else _lookup(norm, FIELD_ALIASES["baths"]))
        sqft = _to_nonneg_int(row.get("sqft") if row.get("sqft") not in (None, "") else _lookup(norm, FIELD_ALIASES["sqft"]))
        year_built = _to_nonneg_int(row.get("year_built") if row.get("year_built") not in (None, "") else _lookup(norm, FIELD_ALIASES["year_built"]))
        dom = _to_nonneg_int(row.get("dom") if row.get("dom") not in (None, "") else _lookup(norm, FIELD_ALIASES["dom"]))
        raw_description = _clean_text(row.get("raw_description")) or _lookup(norm, FIELD_ALIASES["raw_description"])
        lead_source = _clean_text(row.get("lead_source"))
        agent_id = _clean_text(row.get("agent_id"))
        raw_intelligence = row.get("intelligence")
        intelligence: Optional[dict[str, Any]] = (
            raw_intelligence if isinstance(raw_intelligence, dict) else None
        )

        owners: list[str] = []
        phones: list[str] = []

        if is_propwire_seller:
            street = norm.get("address") or norm.get("property address") or ""
            address = canonical_address or compose_address(street, city, state, zip_code)
            owners = _collect_seller_owners(norm)
            phones = [] if _is_litigator_blocked(norm.get("litigator", "")) else _discover_phone_slots(norm)

        elif is_propwire_buyer:
            if not source_url:
                source_url = norm.get("profile url", "") or source_url
            street = norm.get("mailing address") or norm.get("address") or ""
            address = (
                canonical_address
                or compose_address(street, city, state, zip_code)
                or _compose_market_address(city, state, zip_code)
            )
            first = norm.get("buyer first name", "")
            last = norm.get("buyer last name", "")
            buyer_name = (
                f"{first} {last}".strip()
                or norm.get("name 1", "")
                or norm.get("buyer name", "")
            ).strip()
            owner_email = owner_email or norm.get("email", "")
            if not lead_source:
                lead_source = PROPWIRE_BUYER_DEFAULT_SOURCE
            if not raw_description:
                raw_description = _buyer_raw_description(norm)
            if intelligence is None:
                intelligence = _buyer_intelligence(norm, source_url or "")
            owners = [buyer_name] if buyer_name else []
            phones = (
                []
                if _is_litigator_blocked(norm.get("litigator", ""))
                else _discover_phone_slots(norm, include_dnc=include_dnc_phones)
            )

        else:
            # DealMachine / generic CSV rows.
            address = canonical_address
            if not address:
                full_address = (
                    norm.get("full address", "")
                    or norm.get("property address full", "")
                    or norm.get("associated property address full", "")
                )
                if full_address:
                    address = full_address
            if not address:
                street = (
                    norm.get("address", "")
                    or norm.get("property address", "")
                    or norm.get("street address", "")
                    or norm.get("address line 1", "")
                    or norm.get("associated property address line 1", "")
                )
                address = compose_address(street, city, state, zip_code)
            generic_owner = (
                _clean_text(row.get("owner_name"))
                or f"{norm.get('first name', '')} {norm.get('last name', '')}".strip()
                or _lookup(norm, FIELD_ALIASES["owner_name"])
            ).strip()
            owners = [generic_owner] if generic_owner else []
            phones = _discover_phone_slots(norm, include_dnc=include_dnc_phones)
            if not phones:
                fallback_phone = clean_phone(
                    _clean_text(row.get("owner_phone"))
                    or _lookup(norm, FIELD_ALIASES["owner_phone"])
                )
                if fallback_phone:
                    phones = [fallback_phone]
            if not lead_source and norm.get("lead source"):
                lead_source = norm.get("lead source", "")

        clean_row: dict[str, Any] = {
            "source_url": source_url or None,
            "address": address or "",
            "listed_price": listed_price,
            "owner_name": None,
            "owner_phone": None,
            "owner_email": normalize_email(owner_email),
            "lead_source": lead_source or None,
            "agent_id": agent_id or None,
            "beds": beds,
            "baths": baths,
            "sqft": sqft,
            "year_built": year_built,
            "dom": dom,
            "raw_description": raw_description or None,
        }

        # ── Mailing location (never used to infer investment markets) ──
        explicit_mailing = _clean_text(row.get("mailing_address"))
        header_mailing = norm.get("mailing address", "")
        mailing_address = ""
        mailing_city = ""
        mailing_state = ""
        mailing_zip = ""
        if is_propwire_buyer:
            address_for_mailing = address or _compose_market_address(city, state, zip_code)
            mailing_address = address_for_mailing
            mailing_city = city
            mailing_state = state
            mailing_zip = zip_code
        elif explicit_mailing or header_mailing:
            street_mailing = explicit_mailing or header_mailing
            # Use the plain City/State/Zip columns paired with the mailing
            # address column, never property/transaction aliases.
            mailing_city = (
                norm.get("mailing city", "")
                or norm.get("buyer city", "")
                or norm.get("city", "")
            )
            mailing_state = (
                norm.get("mailing state", "")
                or norm.get("buyer state", "")
                or norm.get("state", "")
            )
            mailing_zip = (
                norm.get("mailing zip", "")
                or norm.get("buyer zip", "")
                or norm.get("zip", "")
            )
            mailing_address = compose_address(
                street_mailing, mailing_city, mailing_state, mailing_zip
            ) or street_mailing
        elif any(norm.get(k) for k in (
            "mailing city", "mailing state", "mailing zip",
            "buyer city", "buyer state", "buyer zip",
        )):
            mailing_city = norm.get("mailing city", "") or norm.get("buyer city", "")
            mailing_state = norm.get("mailing state", "") or norm.get("buyer state", "")
            mailing_zip = norm.get("mailing zip", "") or norm.get("buyer zip", "")
        if mailing_address or mailing_city or mailing_state or mailing_zip:
            clean_row["mailing_address"] = mailing_address or None
            clean_row["mailing_city"] = mailing_city or None
            clean_row["mailing_state"] = mailing_state or None
            clean_row["mailing_zip"] = mailing_zip or None

        # ── Confirmed transaction/property location -> observed activity ──
        # Canonical snake_case values win; otherwise dedicated CSV aliases.
        tx_address = (
            _clean_text(row.get("transaction_address"))
            or _clean_text(row.get("property_address"))
            or _clean_text(row.get("last_transaction_address"))
            or _lookup(norm, _TRANSACTION_ADDRESS_ALIASES)
        )
        tx_city = (
            _clean_text(row.get("transaction_city"))
            or _clean_text(row.get("property_city"))
            or _clean_text(row.get("last_transaction_city"))
            or _lookup(norm, _TRANSACTION_CITY_ALIASES)
        )
        tx_state = (
            _clean_text(row.get("transaction_state"))
            or _clean_text(row.get("property_state"))
            or _clean_text(row.get("last_transaction_state"))
            or _lookup(norm, _TRANSACTION_STATE_ALIASES)
        )
        tx_zip = (
            _clean_text(row.get("transaction_zip"))
            or _clean_text(row.get("property_zip"))
            or _clean_text(row.get("last_transaction_zip"))
            or _lookup(norm, _TRANSACTION_ZIP_ALIASES)
        )
        # Avoid treating the seller/generic primary `address` as transaction
        # evidence when it came from the mailing column of a buyer row.
        if is_propwire_buyer and not tx_state and not tx_city:
            tx_address = _clean_text(row.get("transaction_address")) or _clean_text(row.get("property_address")) or _clean_text(row.get("last_transaction_address")) or ""
        if any((tx_address, tx_city, tx_state, tx_zip)):
            if tx_address:
                clean_row["property_address"] = tx_address
            if tx_city:
                clean_row["property_city"] = tx_city
            if tx_state:
                clean_row["property_state"] = tx_state
            if tx_zip:
                clean_row["property_zip"] = tx_zip
        if intelligence is not None:
            clean_row["intelligence"] = intelligence

        # Preserve pass-through canonical extras if present.
        for extra_key in ("arv_override", "list_id", "price_cuts"):
            if extra_key in row and row[extra_key] is not None:
                clean_row[extra_key] = row[extra_key]

        def _append(item: dict) -> None:
            if not _clean_text(item.get("address")) and not allow_missing_address:
                # CSV row without any address cannot become a lead row; drop
                # it instead of failing the whole batch with a 422.
                if csv_row:
                    return
            expanded.append(item)

        if is_propwire_seller or is_propwire_buyer:
            if owners and phones:
                for owner in owners:
                    for phone in phones:
                        cloned = dict(clean_row)
                        cloned["owner_name"] = owner
                        cloned["owner_phone"] = phone
                        _append(cloned)
            elif owners:
                # Owner-only rows are kept for seller skip-tracing; the buyer
                # import counts them as skipped (no dialable phone) instead of
                # silently dropping them during adaptation.
                for owner in owners:
                    cloned = dict(clean_row)
                    cloned["owner_name"] = owner
                    _append(cloned)
            elif phones:
                for phone in phones:
                    cloned = dict(clean_row)
                    cloned["owner_phone"] = phone
                    _append(cloned)
            # Propwire rows with neither owner nor dialable phone carry no
            # contact at all; existing behavior drops them.
        else:
            if owners and phones:
                for owner in owners:
                    for phone in phones:
                        cloned = dict(clean_row)
                        cloned["owner_name"] = owner
                        cloned["owner_phone"] = phone
                        _append(cloned)
            elif owners:
                for owner in owners:
                    cloned = dict(clean_row)
                    cloned["owner_name"] = owner
                    _append(cloned)
            elif phones:
                for phone in phones:
                    cloned = dict(clean_row)
                    cloned["owner_phone"] = phone
                    _append(cloned)
            else:
                cloned = dict(clean_row)
                cloned["owner_name"] = owners[0] if owners else None
                _append(cloned)

    return expanded
