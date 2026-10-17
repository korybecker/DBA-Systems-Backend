"""
backend/sourcing/adapters/nashville_permits.py

Metro Nashville Open Data — Building Permits Issued (ArcGIS FeatureServer).

Free, public, updated daily. `has_zip=True` so a ZIP-scoped market filters at
the source. The point-of-contact phone is NOT a dedicated column: it is
embedded in the permit `Purpose`/description text, e.g.
`Poc: Joel Carden 615-969-1432`, so `includes_phone=True` (S1 §5.1 / Fix 1)
and the first phone-shaped token in the description is extracted as a
best-effort contact number. Phoneless rows are dropped at the runner's
finalize step in free-only mode.
"""

from __future__ import annotations

import re
from typing import Optional

import httpx

from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact

# Matches "(615) 969-1432", "615-969-1432", "615.969.1432", "615 969 1432".
# A separator (or parentheses) is REQUIRED: permit/parcel identifiers are bare
# 10-digit runs (e.g. "2023074927"), and treating one as a phone would hand the
# dialer a bogus number. The lookarounds keep the match out of longer runs.
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\(\d{3}\)\s*|\d{3}[\s.\-])\d{3}[\s.\-]\d{4}(?!\d)"
)

_QUERY_URL = (
    "https://services2.arcgis.com/HdTo6HJqh92wn4D8/arcgis/rest/services/"
    "Building_Permits_Issued_2/FeatureServer/0/query"
)
# Only the fields the adapter consumes: `outFields=*` would return every
# column (valuation, geometry, audit fields) and multiply the payload size.
_OUT_FIELDS = "Permit__,Address,City,State,ZIP,Contact,Purpose"
_PAGE_SIZE = 1000
# Safety cap: 100 pages x 1000 rows. A runaway server that ignores offsets can
# never spin the job forever.
_MAX_PAGES = 100
_CITY = "Nashville"
_ZIP_RE = re.compile(r"^\d{5}$")


def extract_phone(text: object) -> Optional[str]:
    """First phone-shaped substring in the permit description (or None)."""
    match = _PHONE_RE.search(str(text or ""))
    return match.group(0).strip() if match else None


def _zip_clause(zip_codes: Optional[set[str]]) -> Optional[str]:
    """Build a safe `ZIP IN (...)` clause; only 5-digit values can be emitted."""
    if not zip_codes:
        return None
    safe = sorted({z for z in zip_codes if _ZIP_RE.match(str(z or ""))})
    if not safe:
        return None
    return "ZIP IN (" + ",".join(f"'{z}'" for z in safe) + ")"


class NashvillePermitsAdapter:
    slug = "nashville_permits"
    tier = "free"
    states = {"TN"}
    cities = {"Nashville"}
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
        where = f"City='{_CITY}'"
        zip_clause = _zip_clause(zip_codes)
        if zip_clause:
            where = f"{where} AND {zip_clause}"

        contacts: list[SourcedContact] = []
        offset = 0
        for _ in range(_MAX_PAGES):
            try:
                response = await client.get(
                    _QUERY_URL,
                    params={
                        "where": where,
                        "outFields": _OUT_FIELDS,
                        "outSR": "4326",
                        "orderByFields": "ObjectId ASC",
                        "resultOffset": str(offset),
                        "resultRecordCount": str(_PAGE_SIZE),
                        "f": "json",
                    },
                )
            except httpx.HTTPError as exc:
                raise AdapterUnavailable(
                    "Nashville permits endpoint is temporarily unreachable."
                ) from exc

            if response.status_code != 200:
                raise AdapterUnavailable(
                    "Nashville permits endpoint returned an unexpected status."
                )

            try:
                payload = response.json()
            except ValueError as exc:
                raise AdapterUnavailable(
                    "Nashville permits endpoint returned an unreadable payload."
                ) from exc

            if not isinstance(payload, dict) or payload.get("error"):
                raise AdapterUnavailable(
                    "Nashville permits endpoint returned an error payload."
                )

            features = payload.get("features") or []
            for feature in features:
                attributes = (feature or {}).get("attributes") or {}
                fields = _row_to_fields(attributes)
                if fields is None:
                    continue
                contacts.append(
                    SourcedContact(
                        business_name=fields["business_name"],
                        owner_name=fields["business_name"],
                        phone=fields["phone"],
                        email=None,
                        street=fields["street"],
                        city=fields["city"],
                        state=fields["state"],
                        zip_code=fields["zip_code"],
                        source_slug=self.slug,
                        source_url=None,
                        lead_source="Permit",
                        kind="business",
                    )
                )

            if len(features) < _PAGE_SIZE:
                break
            offset += _PAGE_SIZE

        return contacts


def _row_to_fields(attributes: dict) -> Optional[dict]:
    """Map one ArcGIS feature's attributes onto SourcedContact inputs."""
    business_name = str(attributes.get("Contact") or "").strip() or None
    address = str(attributes.get("Address") or "").strip() or None
    if not business_name and not address:
        return None

    zip_code = str(attributes.get("ZIP") or "").strip() or None
    return {
        "business_name": business_name,
        "phone": extract_phone(attributes.get("Purpose")),
        "street": address,
        "city": str(attributes.get("City") or "").strip() or None,
        "state": str(attributes.get("State") or "").strip() or None,
        "zip_code": zip_code[:5] if zip_code else None,
    }
