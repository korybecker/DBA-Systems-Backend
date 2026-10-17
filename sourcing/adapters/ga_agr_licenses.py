"""
backend/sourcing/adapters/ga_agr_licenses.py

Georgia Department of Agriculture — license search
(`forms.agr.georgia.gov/LicenseSearch`).

Verified live on 2026-10-17 with pure httpx (no browser automation):

1. `GET /LicenseSearch` returns the search page. No anti-forgery token and no
   cookie/session is required for the search endpoints.
2. `GET /LicenseSearch/CompanyDropdown/RemoteDataSource_GetCompanies` returns
   the program catalogue as JSON (`[{ProgramID, Program, ProgramWebPage}]`).
3. `POST /LicenseSearch/LicenseReport/LicenseSearchGrid` is the Kendo
   `aspnetmvc-ajax` read endpoint. It accepts form fields
   `page`, `pageSize`, `sort`, `group`, `filter`, `ProgramID`, `licenseNumber`,
   `companyName`, `Address`, `City`, `Zip`, `County` and returns
   `{"Data": [...], "Total": n, "Errors": ...}`. Each record carries
   `Company`, `Contact`, `Phone`, `Address`, `City`, `State`, `Zip`, `Email`.
   `pageSize=1000` is honored; `City`/`Zip` filter server-side (case-insensitive
   city), and paging is 1-based.
4. `POST /LicenseSearch/ExportData/FinalExport` returns a real XLSX blob (not
   CSV), so the JSON grid is the programmatic path.

Program selection: the department licenses 41 programs; this adapter queries the
phone-bearing contractor/structural-pest/agricultural business programs. The
giant non-contractor sets are intentionally excluded (Food Establishments:
16,895 rows; Fuel Pump Registration: 5,685 rows), as are the phone-less hemp
programs (Hemp Labs/Manufacturers/Retailers/Wholesalers report no phone/ZIP) and
programs that currently return zero rows. Program IDs are intersected with the
live catalogue, so a retired program is skipped rather than failing the source.

`has_zip=True` (the grid filters by ZIP and every record carries a ZIP) and
`includes_phone=True` (verified: e.g. Pesticide Contractors 2,107 records with
~99% phone coverage).
"""

from __future__ import annotations

from typing import Optional

import httpx

from core.phone import format_phone
from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

_BASE = "https://forms.agr.georgia.gov"
_SEARCH_URL = f"{_BASE}/LicenseSearch"
_PROGRAMS_URL = f"{_BASE}/LicenseSearch/CompanyDropdown/RemoteDataSource_GetCompanies"
_GRID_URL = f"{_BASE}/LicenseSearch/LicenseReport/LicenseSearchGrid"

_PAGE_SIZE = 1000
_MAX_PAGES = 100

# Curated, live-verified program IDs (see module docstring for the exclusions).
_PROGRAM_IDS = frozenset({
    85,   # Pesticide Contractors
    86,   # RUP Dealers
    87,   # Live Plant
    88,   # Commercial Beekeepers
    89,   # Commercial Feed Licenses
    107,  # Food Safety - Wholesale Fish Licenses
    108,  # Food Safety - Shellfish Licenses
    109,  # Food Safety - Dairy Licenses
    110,  # Food Safety - Mobile Licenses
    111,  # Bird Dealers
    112,  # Pet Dealers
    113,  # Animal Shelters
    114,  # Kennels
    115,  # Seed Dealers Licenses
    116,  # Lime Licenses
    117,  # Fertilizer Licenses
    119,  # Cotton Warehouses
    120,  # Grain Warehouses
    121,  # Vidalia Growers/Packers
    123,  # Certified Public Weighers
    126,  # Equine Stables
    127,  # Poultry Dealers and Markets Licenses
    130,  # Rendering Plant Licenses
    157,  # Grain Dealers Licenses
    163,  # Tobacco Auction/Non-Auction Licenses
    166,  # Livestock Auction Licenses
    167,  # Dealers in Agricultural Products
    263,  # Feral Swine Transportation Permits
    264,  # Feral Hog Facility Licenses
    901,  # Soil Amendment Companies
})


def _clean(value: object) -> str:
    return str(value or "").strip()


def _program_id(program: dict) -> Optional[int]:
    try:
        return int(program.get("ProgramID"))
    except (TypeError, ValueError):
        return None


def _single_zip(zip_codes: Optional[set[str]]) -> str:
    """The grid takes one ZIP; multi-ZIP markets filter locally instead."""
    if zip_codes and len(zip_codes) == 1:
        return next(iter(zip_codes))
    return ""


class GaAgrLicensesAdapter:
    slug = "ga_agr_licenses"
    tier = "free"
    states = {"GA"}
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
            page = await client.get(_SEARCH_URL)
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Georgia license search is temporarily unreachable."
            ) from exc
        if page.status_code != 200:
            raise AdapterUnavailable(
                "Georgia license search returned an unexpected status."
            )

        programs = await self._fetch_programs(client)
        selected = [
            program
            for program in programs
            if _program_id(program) in _PROGRAM_IDS
        ]
        if not selected:
            raise AdapterUnavailable(
                "Georgia license program catalogue no longer contains the "
                "contractor/agricultural programs."
            )

        contacts: list[SourcedContact] = []
        for program in selected:
            program_id = _program_id(program)
            if program_id is None:
                continue
            page_number = 1
            while True:
                payload = await self._fetch_grid_page(
                    client, program_id, market, zip_codes, page_number
                )
                rows = payload.get("Data") or []
                total = _to_int(payload.get("Total"))

                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    contact = _row_to_contact(row, market, zip_codes, program_id)
                    if contact is not None:
                        contacts.append(contact)

                if (
                    not rows
                    or len(rows) < _PAGE_SIZE
                    or page_number * _PAGE_SIZE >= total
                ):
                    break
                page_number += 1
                if page_number > _MAX_PAGES:
                    break

        return contacts

    async def _fetch_programs(self, client: httpx.AsyncClient) -> list[dict]:
        try:
            response = await client.get(
                _PROGRAMS_URL, headers={"X-Requested-With": "XMLHttpRequest"}
            )
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Georgia license program catalogue is temporarily unreachable."
            ) from exc
        if response.status_code != 200:
            raise AdapterUnavailable(
                "Georgia license program catalogue returned an unexpected status."
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise AdapterUnavailable(
                "Georgia license program catalogue returned an unreadable payload."
            ) from exc
        if not isinstance(payload, list):
            raise AdapterUnavailable(
                "Georgia license program catalogue returned an unexpected shape."
            )
        return [program for program in payload if isinstance(program, dict)]

    async def _fetch_grid_page(
        self,
        client: httpx.AsyncClient,
        program_id: int,
        market: Market,
        zip_codes: Optional[set[str]],
        page_number: int,
    ) -> dict:
        form = {
            "sort": "",
            "page": str(page_number),
            "pageSize": str(_PAGE_SIZE),
            "group": "",
            "filter": "",
            "ProgramID": str(program_id),
            "licenseNumber": "",
            "companyName": "",
            "Address": "",
            "City": _clean(market.city),
            "Zip": _single_zip(zip_codes),
            "County": "",
        }
        try:
            response = await client.post(
                _GRID_URL,
                data=form,
                headers={
                    "X-Requested-With": "XMLHttpRequest",
                    "Referer": _SEARCH_URL,
                    "Origin": _BASE,
                },
            )
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Georgia license search grid is temporarily unreachable."
            ) from exc
        if response.status_code != 200:
            raise AdapterUnavailable(
                "Georgia license search grid returned an unexpected status."
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise AdapterUnavailable(
                "Georgia license search grid returned an unreadable payload."
            ) from exc
        if not isinstance(payload, dict) or payload.get("Errors"):
            raise AdapterUnavailable(
                "Georgia license search grid returned an error payload."
            )
        return payload


def _to_int(value: object) -> int:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


def _row_to_contact(
    row: dict,
    market: Market,
    zip_codes: Optional[set[str]],
    program_id: int,
) -> Optional[SourcedContact]:
    """Normalize one grid record, applying the market's state/city/ZIP filter."""
    state = _clean(row.get("State")).upper()
    if state != "GA":
        return None

    city = _clean(row.get("City"))
    if market.city and city.casefold() != market.city.casefold():
        return None

    zip_code = _clean(row.get("Zip"))[:5]
    if zip_codes and zip_code not in zip_codes:
        return None

    company = _clean(row.get("Company"))
    contact_name = _clean(row.get("Contact"))
    if not company and not contact_name:
        return None

    return SourcedContact(
        business_name=company or contact_name,
        owner_name=contact_name or None,
        phone=format_phone(row.get("Phone")),
        email=_clean(row.get("Email")) or None,
        street=_clean(row.get("Address")) or None,
        city=city or None,
        state=state,
        zip_code=zip_code or None,
        source_slug="ga_agr_licenses",
        source_url=f"{_SEARCH_URL}?id={program_id}",
        lead_source="Contractor License",
        kind="business",
    )

