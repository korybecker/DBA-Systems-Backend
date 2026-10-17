"""
backend/sourcing/adapters/oh_ocilb_rosters.py

Ohio OCILB eLicense Center — "Download Roster(s)" (`elicense4.com.ohio.gov`).

Verified 2026-10-17: both "Generate Roster(s)" and "Download Roster(s)" are
ASP.NET WebForms pages whose grids/downloads are driven by postbacks on
`aspnetForm` (ViewState/EventValidation), i.e. a UI-only flow. `fetch` raises
`AdapterUnavailable` instead of replaying a browser session (S1 §5.3).

`includes_phone=False`: the roster download could not be inspected without a
browser session, and Fix 1 forbids claiming phone completeness for an
unverified source. The adapter therefore only becomes eligible when a caller
opts into paid enrichment (`include_paid=True`), matching the registry filter.
`parse_roster_csv` is fixture-tested against the roster shape the eLicense
center documents (licensee name + mailing address columns and, when present, a
phone column) so a verified endpoint can be wired in a later phase.
"""

from __future__ import annotations

import csv
import io
from typing import Optional

import httpx

from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

_HEADER_ALIASES: dict[str, tuple[str, ...]] = {
    "name": ("licensee name", "name", "business name", "company name"),
    "phone": ("phone", "phone number"),
    "address": ("address", "street"),
    "city": ("city",),
    "state": ("state",),
    "zip": ("zip", "zip code", "zip_code"),
}


def parse_roster_csv(
    text: str,
    *,
    market: Market,
    zip_codes: Optional[set[str]],
) -> list[SourcedContact]:
    """Parse an OCILB roster CSV into `SourcedContact` rows."""
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise AdapterUnavailable("Ohio roster export has no header row.")

    headers = {str(field or "").strip().lower(): field for field in reader.fieldnames}

    def column(name: str) -> Optional[str]:
        for alias in _HEADER_ALIASES[name]:
            if alias in headers:
                return headers[alias]
        return None

    cols = {name: column(name) for name in _HEADER_ALIASES}
    if not cols["name"]:
        raise AdapterUnavailable("Ohio roster export is missing the licensee column.")

    contacts: list[SourcedContact] = []
    for row in reader:
        name = _value(row, cols["name"])
        if not name:
            continue

        state = (_value(row, cols["state"]) or market.state).upper()
        if state != "OH":
            continue

        city = _value(row, cols["city"]) or None
        if market.city and (city or "").upper() != market.city.upper():
            continue

        zip_code = _value(row, cols["zip"])[:5] or None
        if zip_codes and zip_code not in zip_codes:
            continue

        contacts.append(
            SourcedContact(
                business_name=name,
                owner_name=name,
                phone=_value(row, cols["phone"]) or None,
                email=None,
                street=_value(row, cols["address"]) or None,
                city=city,
                state=state,
                zip_code=zip_code,
                source_slug="oh_ocilb_rosters",
                source_url=None,
                lead_source="Contractor License",
                kind="business",
            )
        )

    return contacts


def _value(row: dict, column: Optional[str]) -> str:
    if not column:
        return ""
    return str(row.get(column) or "").strip()


class OhOcilbRostersAdapter:
    slug = "oh_ocilb_rosters"
    tier = "free"
    states = {"OH"}
    cities = None
    has_zip = True
    # Unverified: the roster download is UI-only (see module docstring).
    includes_phone = False
    destinations = {"buyer"}

    async def fetch(
        self,
        market: Market,
        *,
        zip_codes: Optional[set[str]],
        client: httpx.AsyncClient,
    ) -> list[SourcedContact]:
        raise AdapterUnavailable(
            "Ohio OCILB roster download is a UI-only ASP.NET postback; "
            "no programmatic endpoint is available."
        )
