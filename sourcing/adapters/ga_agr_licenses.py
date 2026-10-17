"""
backend/sourcing/adapters/ga_agr_licenses.py

Georgia Department of Agriculture — license search grid
(`forms.agr.georgia.gov/LicenseSearch`).

Verified 2026-10-17: the grid's data source is an ASP.NET MVC/Kendo transport
(`/LicenseSearch/LicenseReport/LicenseSearchGrid`, POST with a selected
ProgramID) and the only export is the UI button's
`POST /LicenseSearch/ExportData/FinalExport`. There is no documented JSON/CSV
GET, so `fetch` raises `AdapterUnavailable` — S1 §5.4 explicitly forbids
browser automation and asks the runner to record the source as skipped.

`parse_export_csv` is kept (and fixture-tested) for the export format the
search page documents — Contact, Phone, Address, City, State, Zip — so a
programmatic export can be wired in a later phase without touching the runner.
"""

from __future__ import annotations

import csv
import io
from typing import Optional

import httpx

from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

_HEADER_ALIASES: dict[str, tuple[str, ...]] = {
    "contact": ("contact", "company name", "business name", "name"),
    "phone": ("phone", "phone number"),
    "address": ("address", "street"),
    "city": ("city",),
    "state": ("state",),
    "zip": ("zip", "zip code", "zip_code"),
}


def parse_export_csv(
    text: str,
    *,
    market: Market,
    zip_codes: Optional[set[str]],
) -> list[SourcedContact]:
    """Parse a GA Agriculture license export into `SourcedContact` rows."""
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise AdapterUnavailable("Georgia license export has no header row.")

    headers = {str(field or "").strip().lower(): field for field in reader.fieldnames}

    def column(name: str) -> Optional[str]:
        for alias in _HEADER_ALIASES[name]:
            if alias in headers:
                return headers[alias]
        return None

    cols = {name: column(name) for name in _HEADER_ALIASES}
    if not cols["contact"]:
        raise AdapterUnavailable("Georgia license export is missing the contact column.")

    contacts: list[SourcedContact] = []
    for row in reader:
        name = _value(row, cols["contact"])
        if not name:
            continue

        state = (_value(row, cols["state"]) or market.state).upper()
        if state != "GA":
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
                source_slug="ga_agr_licenses",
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


class GaAgrLicensesAdapter:
    slug = "ga_agr_licenses"
    tier = "free"
    states = {"GA"}
    cities = None
    has_zip = False
    includes_phone = True
    destinations = {"buyer"}

    async def fetch(
        self,
        market: Market,
        *,
        zip_codes: Optional[set[str]],
        client: httpx.AsyncClient,
    ) -> list[SourcedContact]:
        raise AdapterUnavailable(
            "Georgia Department of Agriculture exposes only a UI export; "
            "no programmatic CSV/JSON endpoint is available."
        )
