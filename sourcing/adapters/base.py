"""
backend/sourcing/adapters/base.py

Adapter contract for the sourcing registry (S1 §4).

A `SourceAdapter` reads one free public source for a market and returns
`SourcedContact` rows: already normalized into the columns the runner persists,
but not yet deduplicated, phone-keyed, or turned into a synthetic address.

Design rules every adapter must follow (S1 §4):
- `fetch` is read-only and never raises for an empty result (return `[]`).
- `fetch` raises `AdapterUnavailable` only when the source has no programmatic
  endpoint or is temporarily unreachable/broken; the runner records
  `sources_json[slug].status = 'skipped'` and continues with the other sources.
- When `has_zip=True`, `zip_codes` is applied at the source (query filter) so a
  statewide file is never downloaded just to be discarded locally. When
  `has_zip=False`, the adapter filters by city/state instead and the runner
  records the fallback in `sources_json[slug].note`.
- All HTTP goes through the shared `httpx.AsyncClient` passed by the runner
  (no per-adapter clients, one connection pool per job).
"""

from __future__ import annotations

from typing import NamedTuple, Optional, Protocol

import httpx

from core.address import compose_address


class Market(NamedTuple):
    """A sourcing target: `city=None` means the whole state."""

    city: Optional[str]  # title-cased or None = whole state
    state: str  # 2-letter upper


class SourcedContact(NamedTuple):
    """One normalized row emitted by an adapter (pre-dedupe, pre-phone-key)."""

    business_name: Optional[str]
    owner_name: Optional[str]
    phone: Optional[str]
    email: Optional[str]
    street: Optional[str]  # street-only (pre-compose)
    city: Optional[str]
    state: Optional[str]
    zip_code: Optional[str]
    source_slug: str
    source_url: Optional[str]
    lead_source: str
    kind: str  # 'business' | 'owner' | 'buyer'


class AdapterUnavailable(Exception):
    """
    The source has no programmatic endpoint / is temporarily down.

    The runner records `sources_json[slug] = 'skipped'` and continues, so a
    single UI-only source never fails an otherwise-good sourcing job.
    """


class SourceAdapter(Protocol):
    slug: str
    tier: str  # 'free' | 'paid'
    states: set[str]
    cities: Optional[set[str]]  # None = whole state
    has_zip: bool
    includes_phone: bool
    destinations: set[str]  # subset of {'prospect', 'buyer', 'agent'}

    async def fetch(
        self,
        market: Market,
        *,
        zip_codes: Optional[set[str]],
        client: httpx.AsyncClient,
    ) -> list[SourcedContact]:
        ...


def _clean(value: object) -> str:
    return str(value or "").strip()


def synthetic_address(contact: SourcedContact) -> str:
    """
    Never-empty address for a sourcing candidate (S1 §4).

    - street present  -> compose_address(street, city, state, zip)
    - else if city/st  -> f"{business_name or owner_name}, {city}, {state} {zip}"
    - else             -> business_name or owner_name or 'Unknown'

    A B2B row with no street gets a deterministic, non-empty, per-company
    address, so the leads address-dedup guard behaves like a name+city dedupe
    for companies instead of collapsing every phoneless row onto "".
    """
    street = _clean(contact.street)
    if street:
        composed = compose_address(street, contact.city, contact.state, contact.zip_code)
        if composed:
            return composed

    name = _clean(contact.business_name) or _clean(contact.owner_name)
    city = _clean(contact.city)
    state = _clean(contact.state)
    zip_code = _clean(contact.zip_code)

    location = ", ".join(part for part in (city, state) if part)
    if zip_code:
        location = f"{location} {zip_code}".strip()

    if name and location:
        return f"{name}, {location}"
    return name or location or "Unknown"
