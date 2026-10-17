"""
backend/sourcing/adapters/al_genconbd.py

Alabama Licensing Board for General Contractors — public "Download License
Verification List (CSV)" (`licensesearch.alabama.gov/genconbd`).

The endpoint is a plain unauthenticated GET returning the full statewide
roster (~1.6 MB). Columns: Name, License_Number, Address, City, State, Zip,
Phone_Number, fax, Bid_Limit, Specialty, Expiration_Date, Extension_Date.

The file is filtered at the source only where the server allows it — it does
not — so the adapter filters STATE=='AL', the requested city, and the ZIP set
locally after one download. `has_zip=True` because the roster carries a Zip
column, so a ZIP-scoped market can still be honored exactly.
"""

from __future__ import annotations

import csv
import io
from typing import Optional

import httpx

from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

_ROSTER_URL = "https://licensesearch.alabama.gov/genconbd/FullRosterReport"

# Canonical field -> accepted header spellings (case-insensitive). The live
# export uses the first spelling; the others keep the parser tolerant of the
# board's column-label changes without a code change.
_HEADER_ALIASES: dict[str, tuple[str, ...]] = {
    "name": ("name", "name "),
    "address": ("address",),
    "city": ("city",),
    "state": ("state",),
    "zip": ("zip", "zip_code", "zip code"),
    "phone": ("phone_number", "phone#", "phone", "phone number"),
}


def parse_roster_csv(
    text: str,
    *,
    market: Market,
    zip_codes: Optional[set[str]],
) -> list[SourcedContact]:
    """Parse a roster CSV payload into `SourcedContact` rows (no network)."""
    # The board prepends a UTF-8 BOM; strip it here too so direct callers
    # (tests, future imports) do not have to remember `utf-8-sig`.
    text = str(text or "").lstrip("\ufeff")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise AdapterUnavailable("Alabama roster export has no header row.")

    headers = {
        str(field or "").strip().lower(): field for field in reader.fieldnames
    }

    def column(name: str) -> Optional[str]:
        for alias in _HEADER_ALIASES[name]:
            if alias in headers:
                return headers[alias]
        return None

    cols = {name: column(name) for name in _HEADER_ALIASES}
    if not cols["name"]:
        raise AdapterUnavailable("Alabama roster export is missing the name column.")

    contacts: list[SourcedContact] = []
    for row in reader:
        name = _value(row, cols["name"])
        if not name:
            continue

        state = _value(row, cols["state"]).upper()
        if state != "AL":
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
                source_slug="al_genconbd",
                source_url=None,
                lead_source="GC License",
                kind="business",
            )
        )

    return contacts


def _value(row: dict, column: Optional[str]) -> str:
    if not column:
        return ""
    return str(row.get(column) or "").strip()


class AlGenconbdAdapter:
    slug = "al_genconbd"
    tier = "free"
    states = {"AL"}
    cities = None
    has_zip = True
    includes_phone = True
    destinations = {"buyer"}

    async def fetch(
        self,
        market: Market,
        *,
        zip_codes: Optional[set[str]],
        client: httpx.AsyncClient,
    ) -> list[SourcedContact]:
        try:
            response = await client.get(_ROSTER_URL)
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Alabama license roster endpoint is temporarily unreachable."
            ) from exc

        if response.status_code != 200:
            raise AdapterUnavailable(
                "Alabama license roster endpoint returned an unexpected status."
            )

        # utf-8-sig strips the BOM the board prepends to the download.
        text = response.content.decode("utf-8-sig", errors="replace")
        return parse_roster_csv(text, market=market, zip_codes=zip_codes)
