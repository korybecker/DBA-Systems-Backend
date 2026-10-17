"""
backend/sourcing/adapters/oh_ocilb_rosters.py

Ohio OCILB eLicense Center — trade-contractor roster
(`elicense4.com.ohio.gov`).

Verified live on 2026-10-17 with pure httpx (no browser automation). The site
is ASP.NET WebForms, but the flow is reproducible with cookies + hidden fields:

1. `GET /Lookup/GenerateRoster.aspx` returns the roster builder plus
   `__VIEWSTATE`, `__VIEWSTATEGENERATOR`, `__VIEWSTATEENCRYPTED`, the OCILB
   checkbox (`ctl00$MainContentPlaceHolder$ckbRoster0`), the license-type
   multi-select (`...$lbMultipleCredentialTypePrefix`; values 63–67 = Electrical,
   HVAC, Hydronics, Plumbing, Refrigeration) and the state/county selects.
   The GET also sets `ASP.NET_SessionId` and a WAF cookie, which the shared
   httpx client keeps for the rest of the flow.
2. `POST /Lookup/GenerateRoster.aspx` (form-urlencoded, same hidden fields +
   `ckbRoster0=on`, the five license-type values, `ddStates=OH`, the Continue
   button) redirects to `/Lookup/DownloadRoster.aspx`, where the roster is
   generated synchronously and listed as `rblTemp<id>`.
3. `GET /Lookup/FileDownload.aspx?Idnt=<id>&Type=Comma` returns
   `text/csv` (`OCLIB.csv`), ~10,400 rows for the five trade types.

The CSV columns are:
`FormattedCredential, Name, LastName, Type, Status, State, County,
 Effective Date, Expiration Date, Company, Company Address,
 Company Address 2, Company City, Company State, Company Zip,
 Company Phone, Company Fax, Company Email`.

`includes_phone=True` (verified: 6,783 of 10,416 rows carry Company Phone) and
`has_zip=True` (10,321 of 10,416 rows carry Company Zip).

Redirects are followed manually with a same-host check, because the shared
runner client disables automatic redirects (SSRF hardening).
"""

from __future__ import annotations

import csv
import html
import io
import re
from typing import Optional
from urllib.parse import urlencode, urljoin, urlparse

import httpx

from core.phone import format_phone
from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

_BASE = "https://elicense4.com.ohio.gov"
_GENERATE_URL = f"{_BASE}/Lookup/GenerateRoster.aspx"
_DOWNLOAD_URL = f"{_BASE}/Lookup/FileDownload.aspx"

_CHECKBOX = "ctl00$MainContentPlaceHolder$ckbRoster0"
_TYPES = "ctl00$MainContentPlaceHolder$ucSearchCriteria139$lbMultipleCredentialTypePrefix"
_STATE = "ctl00$MainContentPlaceHolder$ucSearchCriteria139$ddStates"
_COUNTY = "ctl00$MainContentPlaceHolder$ucSearchCriteria139$ddCounty"
_CONTINUE = "ctl00$MainContentPlaceHolder$btnRosterContinue"

# EL / HV / HY / PL / RE — the OCILB trade contractors.
_LICENSE_TYPES = ("63", "64", "65", "66", "67")
_STATE_VALUE = "OH"

_HEADER_ALIASES: dict[str, tuple[str, ...]] = {
    "name": ("name", "licensee name"),
    "company": ("company", "business name"),
    "address": ("company address", "address"),
    "address2": ("company address 2", "address 2"),
    "city": ("company city", "city"),
    "company_state": ("company state",),
    "zip": ("company zip", "zip"),
    "phone": ("company phone", "phone"),
    "email": ("company email", "email"),
    "state": ("state",),
}


def _clean(value: object) -> str:
    return str(value or "").strip()


def _form_inputs(page_html: str) -> dict[str, str]:
    """All named <input> fields (hidden + checkbox), HTML-entity decoded."""
    fields: dict[str, str] = {}
    for tag in re.findall(r"<input\b[^>]*>", page_html, re.I):
        name = re.search(r'name="([^"]+)"', tag, re.I)
        if not name:
            continue
        value = re.search(r'value="([^"]*)"', tag, re.I)
        fields[name.group(1)] = html.unescape(value.group(1)) if value else ""
    return fields


def _column(headers: dict[str, str], name: str) -> Optional[str]:
    for alias in _HEADER_ALIASES[name]:
        if alias in headers:
            return headers[alias]
    return None


def _value(row: dict, column: Optional[str]) -> str:
    if not column:
        return ""
    return _clean(row.get(column))


async def _follow_same_host(
    client: httpx.AsyncClient, response: httpx.Response
) -> httpx.Response:
    """Follow up to three redirects, refusing any off-host Location."""
    for _ in range(3):
        if not response.is_redirect:
            return response
        location = response.headers.get("location")
        if not location:
            raise AdapterUnavailable(
                "Ohio roster generation redirected without a target."
            )
        target = urljoin(str(response.url), location)
        if urlparse(target).netloc.lower() != urlparse(_BASE).netloc.lower():
            raise AdapterUnavailable(
                "Ohio roster generation redirected off-site."
            )
        try:
            response = await client.get(target)
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Ohio roster download page is temporarily unreachable."
            ) from exc
    return response


def parse_roster_csv(
    text: str,
    *,
    market: Market,
    zip_codes: Optional[set[str]],
) -> list[SourcedContact]:
    """Parse the OCILB comma roster into `SourcedContact` rows (no network)."""
    text = str(text or "").lstrip("\ufeff")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise AdapterUnavailable("Ohio roster export has no header row.")

    headers = {
        str(field or "").strip().lower(): field
        for field in reader.fieldnames
        if field is not None
    }
    columns = {name: _column(headers, name) for name in _HEADER_ALIASES}
    if not columns["name"] and not columns["company"]:
        raise AdapterUnavailable(
            "Ohio roster export is missing the licensee/company columns."
        )

    contacts: list[SourcedContact] = []
    for row in reader:
        licensee_state = _value(row, columns["state"]).upper()
        company_state = _value(row, columns["company_state"]).upper()
        if licensee_state != _STATE_VALUE and company_state != _STATE_VALUE:
            continue

        city = _value(row, columns["city"]) or None
        if market.city and (city or "").casefold() != market.city.casefold():
            continue

        zip_code = _value(row, columns["zip"])[:5] or None
        if zip_codes and zip_code not in zip_codes:
            continue

        company = _value(row, columns["company"])
        name = _value(row, columns["name"])
        if not company and not name:
            continue

        street = _value(row, columns["address"])
        address2 = _value(row, columns["address2"])
        if address2:
            street = f"{street}, {address2}" if street else address2

        contacts.append(
            SourcedContact(
                business_name=company or name,
                owner_name=name or None,
                phone=format_phone(_value(row, columns["phone"])),
                email=_value(row, columns["email"]) or None,
                street=street or None,
                city=city,
                state=company_state or licensee_state or _STATE_VALUE,
                zip_code=zip_code,
                source_slug="oh_ocilb_rosters",
                source_url=None,
                lead_source="Contractor License",
                kind="business",
            )
        )

    return contacts


class OhOcilbRostersAdapter:
    slug = "oh_ocilb_rosters"
    tier = "free"
    states = {"OH"}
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
            page = await client.get(_GENERATE_URL)
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Ohio roster builder is temporarily unreachable."
            ) from exc
        if page.status_code != 200:
            raise AdapterUnavailable(
                "Ohio roster builder returned an unexpected status."
            )

        fields = _form_inputs(page.text)
        if "__VIEWSTATE" not in fields:
            raise AdapterUnavailable(
                "Ohio roster builder no longer exposes ASP.NET view state."
            )

        excluded = {_CHECKBOX, _CONTINUE, _TYPES, _STATE, _COUNTY}
        data: list[tuple[str, str]] = [
            (key, value) for key, value in fields.items() if key not in excluded
        ]
        data.append((_CHECKBOX, "on"))
        for license_type in _LICENSE_TYPES:
            data.append((_TYPES, license_type))
        data.append((_STATE, _STATE_VALUE))
        data.append((_COUNTY, ""))
        data.append((_CONTINUE, "Continue"))

        try:
            generated = await client.post(
                _GENERATE_URL,
                content=urlencode(data).encode(),
                headers={
                    "Referer": _GENERATE_URL,
                    "Origin": _BASE,
                    "Content-Type": "application/x-www-form-urlencoded",
                },
                follow_redirects=False,
            )
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Ohio roster generation is temporarily unreachable."
            ) from exc

        generated = await _follow_same_host(client, generated)
        if generated.status_code != 200:
            raise AdapterUnavailable(
                "Ohio roster generation returned an unexpected status."
            )

        roster_ids = re.findall(r"rblTemp(\d+)", generated.text)
        if not roster_ids:
            raise AdapterUnavailable(
                "Ohio roster generation returned no downloadable roster."
            )

        try:
            download = await client.get(
                _DOWNLOAD_URL,
                params={"Idnt": roster_ids[0], "Type": "Comma"},
            )
        except httpx.HTTPError as exc:
            raise AdapterUnavailable(
                "Ohio roster download is temporarily unreachable."
            ) from exc
        if download.status_code != 200:
            raise AdapterUnavailable(
                "Ohio roster download returned an unexpected status."
            )
        if "csv" not in (download.headers.get("content-type") or "").lower():
            raise AdapterUnavailable(
                "Ohio roster download did not return a CSV file."
            )

        text = download.content.decode("utf-8-sig", errors="replace")
        return parse_roster_csv(text, market=market, zip_codes=zip_codes)

