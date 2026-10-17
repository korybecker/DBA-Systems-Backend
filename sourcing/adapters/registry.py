"""
backend/sourcing/adapters/registry.py

The one registry of sourcing adapters and the eligibility filter (S1 §4).

Eligibility is intentionally a pure function of (market, destination,
include_paid): the modal's live preview and the job runner both call it, so
what the user is told will run is exactly what runs. Locked rules:
- state/city must match (a city-scoped adapter requires that city);
- the adapter must target the chosen destination (`{buyer}` in v1);
- `includes_phone or include_paid` (Fix 1) — a phoneless adapter is never
  scraped in free-only mode, so no candidate can arrive without a phone.
"""

from __future__ import annotations

from sourcing.adapters.al_genconbd import AlGenconbdAdapter
from sourcing.adapters.base import Market, SourceAdapter
from sourcing.adapters.ga_agr_licenses import GaAgrLicensesAdapter
from sourcing.adapters.nashville_permits import NashvillePermitsAdapter
from sourcing.adapters.oh_ocilb_rosters import OhOcilbRostersAdapter

REGISTRY: dict[str, SourceAdapter] = {
    adapter.slug: adapter
    for adapter in (
        AlGenconbdAdapter(),
        GaAgrLicensesAdapter(),
        OhOcilbRostersAdapter(),
        NashvillePermitsAdapter(),
    )
}


def eligible_adapters(
    market: Market,
    destination: str,
    include_paid: bool,
) -> list[SourceAdapter]:
    """Registry-filtered adapters for this market/destination/spend mode."""
    city = (market.city or "").strip().lower()
    state = (market.state or "").strip().upper()
    eligible: list[SourceAdapter] = []

    for adapter in REGISTRY.values():
        if state not in adapter.states:
            continue
        if adapter.cities is not None:
            allowed = {c.strip().lower() for c in adapter.cities}
            if city not in allowed:
                continue
        if destination not in adapter.destinations:
            continue
        if not (adapter.includes_phone or include_paid):
            continue
        eligible.append(adapter)

    return eligible
