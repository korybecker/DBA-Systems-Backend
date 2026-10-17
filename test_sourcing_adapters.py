"""
backend/test_sourcing_adapters.py

Adapter unit tests (S1 §5): every adapter is exercised against a saved fixture
payload — no live network. Asserts normalization, ZIP filtering at the source,
phone extraction, and the AdapterUnavailable contract for UI-only sources.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from urllib.parse import parse_qs

import httpx
import pytest

from core.phone import format_phone, phone_key
from sourcing.adapters.al_genconbd import AlGenconbdAdapter, parse_roster_csv
from sourcing.adapters.base import AdapterUnavailable, Market, SourcedContact, synthetic_address
from sourcing.adapters.ga_agr_licenses import GaAgrLicensesAdapter
from sourcing.adapters.nashville_permits import NashvillePermitsAdapter, extract_phone
from sourcing.adapters.oh_ocilb_rosters import OhOcilbRostersAdapter, parse_roster_csv as parse_oh_roster

FIXTURES = Path(__file__).parent / "sourcing" / "adapters" / "fixtures"


def _fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _run(coro):
    return asyncio.run(coro)


# ─────────────────────────────────────────────────────────────────────────────
# Nashville permits (ArcGIS)
# ─────────────────────────────────────────────────────────────────────────────


def test_nashville_fixture_extracts_poc_phone():
    payload = json.loads(_fixture_text("nashville_permits.json"))

    async def run():
        async with _client(lambda request: httpx.Response(200, json=payload)) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 3
    assert [contact.phone for contact in contacts] == [
        "615-687-4165",
        "615-969-1432",
        None,
    ]
    assert contacts[0].business_name == "TRI STAR TRANSPORT LLC"
    assert contacts[0].street == "4501 HARDING PIKE"
    assert contacts[0].zip_code == "37205"
    assert contacts[0].lead_source == "Permit"
    assert contacts[0].kind == "business"
    assert contacts[0].source_slug == "nashville_permits"


def test_nashville_zip_filter_is_applied_at_the_source():
    payload = json.loads(_fixture_text("nashville_permits.json"))
    seen_where: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        where = request.url.params.get("where", "")
        seen_where.append(where)
        features = [
            feature
            for feature in payload["features"]
            if feature["attributes"]["ZIP"] == "37205"
        ]
        return httpx.Response(200, json={"features": features})

    async def run():
        async with _client(handler) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"),
                zip_codes={"37205"},
                client=client,
            )

    contacts = _run(run())
    assert len(contacts) == 1
    assert contacts[0].zip_code == "37205"
    assert seen_where and "ZIP IN ('37205')" in seen_where[0]


def test_nashville_pages_until_a_short_page():
    offsets: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params.get("resultOffset", "0"))
        offsets.append(offset)
        count = 1000 if offset == 0 else 1
        start = offset
        features = [
            {
                "attributes": {
                    "Address": f"{index} PAGE ST",
                    "City": "NASHVILLE",
                    "State": "TN",
                    "ZIP": "37201",
                    "Contact": f"BIZ {index}",
                    "Purpose": "no phone here",
                }
            }
            for index in range(start, start + count)
        ]
        return httpx.Response(200, json={"features": features, "exceededTransferLimit": offset == 0})

    async def run():
        async with _client(handler) as client:
            return await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 1001
    assert offsets == [0, 1000]


def test_nashville_unreadable_payload_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(200, json={"error": {"code": 500}})) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_nashville_http_failure_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(503, text="down")) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_nashville_network_error_raises_unavailable():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def run():
        async with _client(handler) as client:
            await NashvillePermitsAdapter().fetch(
                Market(city="Nashville", state="TN"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


def test_extract_phone_ignores_long_digit_runs():
    assert extract_phone("POC: Joel Carden 615-969-1432") == "615-969-1432"
    assert extract_phone("Permit 2023074927 has no contact") is None
    assert extract_phone("email only, no number") is None


def test_format_phone_returns_one_dialable_number():
    # Multiple numbers in one cell -> the first is kept.
    assert format_phone("912-236-1331/912-443-6858") == "(912) 236-1331"
    # Slash-separated area code and bare 10-digit values are normalized.
    assert format_phone("513/896-6731") == "(513) 896-6731"
    assert format_phone("9124418941") == "(912) 441-8941"
    assert format_phone("+1 912 236 1331") == "(912) 236-1331"
    assert format_phone("(   )    -") is None
    assert format_phone("N/A") is None


# ─────────────────────────────────────────────────────────────────────────────
# Alabama general contractors roster (CSV)
# ─────────────────────────────────────────────────────────────────────────────


def test_alabama_fixture_filters_to_alabama_rows():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == [
        "#1 SOUTHEAST PLUMBING LLC",
        "HUNTSVILLE BUILDERS LLC",
        "MONTGOMERY GC INC",
    ]
    assert contacts[0].lead_source == "GC License"
    assert contacts[0].state == "AL"
    assert contacts[0].zip_code == "36360"
    # The blank-phone placeholder must not produce a dialable number.
    assert phone_key(contacts[2].phone) is None


def test_alabama_city_filter():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city="Huntsville", state="AL"),
        zip_codes=None,
    )
    assert [contact.business_name for contact in contacts] == ["HUNTSVILLE BUILDERS LLC"]


def test_alabama_zip_filter():
    contacts = parse_roster_csv(
        _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes={"35801"},
    )
    assert [contact.business_name for contact in contacts] == ["HUNTSVILLE BUILDERS LLC"]


def test_alabama_bom_is_tolerated():
    contacts = parse_roster_csv(
        "\ufeff" + _fixture_text("al_genconbd.csv"),
        market=Market(city=None, state="AL"),
        zip_codes=None,
    )
    assert len(contacts) == 3


def test_alabama_fetch_decodes_bom_bytes():
    body = _fixture_text("al_genconbd.csv").encode("utf-8-sig")

    async def run():
        async with _client(lambda request: httpx.Response(200, content=body)) as client:
            return await AlGenconbdAdapter().fetch(
                Market(city=None, state="AL"), zip_codes=None, client=client
            )

    contacts = _run(run())
    assert len(contacts) == 3


def test_alabama_http_failure_raises_unavailable():
    async def run():
        async with _client(lambda request: httpx.Response(500, text="down")) as client:
            await AlGenconbdAdapter().fetch(
                Market(city=None, state="AL"), zip_codes=None, client=client
            )

    with pytest.raises(AdapterUnavailable):
        _run(run())


# ─────────────────────────────────────────────────────────────────────────────
# Georgia agriculture (Kendo grid JSON over plain HTTP)
# ─────────────────────────────────────────────────────────────────────────────


def _ga_handler(
    *,
    programs=None,
    grid85=None,
    grid86=None,
    forms=None,
    grid_status=200,
    grid_text=None,
    grid_rows_by_page=None,
):
    """Stateful MockTransport handler for the Georgia multi-step flow."""
    if programs is None:
        programs = json.loads(_fixture_text("ga_programs.json"))
    if grid85 is None:
        grid85 = json.loads(_fixture_text("ga_grid_85.json"))
    if grid86 is None:
        grid86 = json.loads(_fixture_text("ga_grid_86.json"))

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/LicenseSearch":
            return httpx.Response(200, text=_fixture_text("ga_license_search.html"))
        if path == "/LicenseSearch/CompanyDropdown/RemoteDataSource_GetCompanies":
            return httpx.Response(200, json=programs)
        if path == "/LicenseSearch/LicenseReport/LicenseSearchGrid":
            form = parse_qs(request.content.decode(), keep_blank_values=True)
            if forms is not None:
                forms.append(form)
            if grid_text is not None:
                return httpx.Response(grid_status, text=grid_text)
            if grid_rows_by_page is not None:
                page = int(form.get("page", ["1"])[0])
                return httpx.Response(200, json=grid_rows_by_page(page))
            program_id = form.get("ProgramID", [""])[0]
            return httpx.Response(200, json=grid85 if program_id == "85" else grid86)
        return httpx.Response(404)

    return handler


def _ga_fetch(handler, *, city=None, zip_codes=None):
    async def run():
        async with _client(handler) as client:
            return await GaAgrLicensesAdapter().fetch(
                Market(city=city, state="GA"), zip_codes=zip_codes, client=client
            )

    return _run(run())


def test_georgia_fetch_queries_catalogue_then_grid():
    forms: list[dict] = []
    contacts = _ga_fetch(_ga_handler(forms=forms))

    assert {form["ProgramID"][0] for form in forms} == {"85", "86"}
    # The curated set excludes Food Establishments (104), even though the
    # catalogue advertises it.
    assert "104" not in {form["ProgramID"][0] for form in forms}
    assert len(contacts) == 6
    first = contacts[0]
    assert first.business_name == "Cingo"
    # The first live row has no named contact; later rows do.
    assert first.owner_name is None
    assert any(contact.owner_name == "A. LICENSEE" for contact in contacts)
    assert first.phone == "(912) 826-5565"
    assert first.city == "Savannah"
    assert first.state == "GA"
    assert first.zip_code == "31405"
    assert first.lead_source == "Contractor License"
    assert first.source_slug == "ga_agr_licenses"
    assert first.source_url.endswith("/LicenseSearch?id=85")


def test_georgia_city_and_single_zip_are_applied_at_the_source():
    forms: list[dict] = []
    contacts = _ga_fetch(
        _ga_handler(forms=forms),
        city="Savannah",
        zip_codes={"31405"},
    )

    assert forms[0]["City"] == ["Savannah"]
    assert forms[0]["Zip"] == ["31405"]
    # One Savannah 31405 row in each program fixture.
    assert len(contacts) == 2
    assert all(contact.city == "Savannah" for contact in contacts)
    assert all(contact.zip_code == "31405" for contact in contacts)


def test_georgia_multiple_zips_filter_locally_and_omit_the_source_zip():
    forms: list[dict] = []
    contacts = _ga_fetch(
        _ga_handler(forms=forms),
        zip_codes={"31405", "31533"},
    )

    # The grid accepts one ZIP; a multi-ZIP market must not narrow the source.
    assert forms[0]["Zip"] == [""]
    assert {contact.zip_code for contact in contacts} == {"31405", "31533"}
    assert len(contacts) == 4


def test_georgia_drops_non_georgia_and_other_city_rows():
    base = json.loads(_fixture_text("ga_grid_85.json"))["Data"]
    rows = [dict(base[0]), dict(base[1])]
    rows[0]["State"] = "NY"
    rows[1]["City"] = "Atlanta"
    payload = {"Data": rows, "Total": len(rows), "AggregateResults": None, "Errors": None}

    contacts = _ga_fetch(
        _ga_handler(programs=[{"ProgramID": 85, "Program": "Pesticide Contractors"}], grid85=payload),
        city="Savannah",
    )

    assert contacts == []


def test_georgia_pages_until_a_short_page():
    forms: list[dict] = []

    def rows_by_page(page: int):
        if page == 1:
            rows = [
                {
                    "Company": f"ATLANTA BIZ {index}",
                    "Contact": "",
                    "Phone": "404-555-0101",
                    "Address": f"{index} PEACHTREE ST",
                    "City": "Atlanta",
                    "State": "GA",
                    "Zip": "30303",
                }
                for index in range(1000)
            ]
        else:
            rows = [
                {
                    "Company": f"ATLANTA BIZ {index}",
                    "Contact": "",
                    "Phone": "404-555-0101",
                    "Address": f"{index} PEACHTREE ST",
                    "City": "Atlanta",
                    "State": "GA",
                    "Zip": "30303",
                }
                for index in range(1000, 1002)
            ]
        return {"Data": rows, "Total": 1002, "AggregateResults": None, "Errors": None}

    contacts = _ga_fetch(
        _ga_handler(
            programs=[{"ProgramID": 85, "Program": "Pesticide Contractors"}],
            forms=forms,
            grid_rows_by_page=rows_by_page,
        )
    )

    assert [form["page"][0] for form in forms] == ["1", "2"]
    assert len(contacts) == 1002


def test_georgia_grid_failure_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _ga_fetch(_ga_handler(grid_status=500, grid_text="down"))


def test_georgia_malformed_grid_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _ga_fetch(_ga_handler(grid_text="not json"))


def test_georgia_missing_programs_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _ga_fetch(_ga_handler(programs=[{"ProgramID": 104, "Program": "Food Establishments"}]))


def test_georgia_catalogue_failure_raises_unavailable():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/LicenseSearch":
            return httpx.Response(200, text=_fixture_text("ga_license_search.html"))
        return httpx.Response(500, text="down")

    with pytest.raises(AdapterUnavailable):
        _ga_fetch(handler)


def test_georgia_search_page_failure_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _ga_fetch(lambda request: httpx.Response(503, text="down"))


# ─────────────────────────────────────────────────────────────────────────────
# Ohio OCILB (ASP.NET WebForms postback -> CSV download)
# ─────────────────────────────────────────────────────────────────────────────


def _oh_handler(
    *,
    generate_html=None,
    download_html=None,
    csv_text=None,
    posts=None,
    post_location="/Lookup/DownloadRoster.aspx",
    download_status=200,
    download_type="text/csv",
    generate_status=200,
):
    """Stateful MockTransport handler for the Ohio two-step flow."""
    if generate_html is None:
        generate_html = _fixture_text("oh_generate_roster.html")
    if download_html is None:
        download_html = _fixture_text("oh_download_roster.html")
    if csv_text is None:
        csv_text = _fixture_text("oh_ocilb_rosters.csv")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/Lookup/GenerateRoster.aspx" and request.method == "GET":
            return httpx.Response(generate_status, text=generate_html)
        if path == "/Lookup/GenerateRoster.aspx" and request.method == "POST":
            if posts is not None:
                posts.append(parse_qs(request.content.decode(), keep_blank_values=True))
            return httpx.Response(302, headers={"Location": post_location})
        if path == "/Lookup/DownloadRoster.aspx":
            return httpx.Response(200, text=download_html)
        if path == "/Lookup/FileDownload.aspx":
            return httpx.Response(
                download_status,
                text=csv_text,
                headers={"Content-Type": download_type},
            )
        return httpx.Response(404)

    return handler


def _oh_fetch(handler, *, city=None, zip_codes=None):
    async def run():
        async with _client(handler) as client:
            return await OhOcilbRostersAdapter().fetch(
                Market(city=city, state="OH"), zip_codes=zip_codes, client=client
            )

    return _run(run())


def test_ohio_fetch_replays_the_webforms_flow_and_parses_the_csv():
    posts: list[dict] = []
    contacts = _oh_fetch(_oh_handler(posts=posts))

    form = posts[0]
    assert form["__VIEWSTATE"]
    assert form["ctl00$MainContentPlaceHolder$ckbRoster0"] == ["on"]
    assert form["ctl00$MainContentPlaceHolder$ucSearchCriteria139$lbMultipleCredentialTypePrefix"] == [
        "63",
        "64",
        "65",
        "66",
        "67",
    ]
    assert form["ctl00$MainContentPlaceHolder$ucSearchCriteria139$ddStates"] == ["OH"]
    assert form["ctl00$MainContentPlaceHolder$btnRosterContinue"] == ["Continue"]

    assert len(contacts) == 5
    first = contacts[0]
    assert first.business_name == "DC GENERATORS LLC"
    assert first.owner_name == "A. LICENSEE"
    assert first.phone == "(330) 847-6777"
    assert first.city == "Warren"
    assert first.state == "OH"
    assert first.zip_code == "44481"
    assert first.lead_source == "Contractor License"
    assert first.source_slug == "oh_ocilb_rosters"
    # Three of the five fixture rows carry a phone.
    assert sum(1 for contact in contacts if contact.phone) == 3


def test_ohio_city_and_zip_filters():
    warren = _oh_fetch(_oh_handler(), city="Warren")
    assert [contact.business_name for contact in warren] == ["DC GENERATORS LLC"]

    # ZIP+4 is normalized to its 5-digit ZIP.
    plain_city = _oh_fetch(_oh_handler(), zip_codes={"43064"})
    assert [contact.business_name for contact in plain_city] == ["BAERENBURG LTD"]
    assert plain_city[0].zip_code == "43064"


def test_ohio_roster_csv_normalizes_columns_and_zip4():
    contacts = parse_oh_roster(
        _fixture_text("oh_ocilb_rosters.csv"),
        market=Market(city=None, state="OH"),
        zip_codes=None,
    )
    assert len(contacts) == 5
    assert contacts[0].business_name == "DC GENERATORS LLC"
    assert contacts[1].zip_code == "43064"  # fixture stores 43064-1144
    # The final row is an OH licensee whose company address is in Virginia.
    assert contacts[4].state == "VA"


def test_ohio_missing_roster_id_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(download_html="<html>There are no rosters.</html>"))


def test_ohio_non_csv_download_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(download_type="text/html"))


def test_ohio_download_http_failure_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(download_status=500))


def test_ohio_offsite_redirect_is_refused():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(post_location="https://evil.example.com/roster"))


def test_ohio_malformed_csv_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(csv_text=""))


def test_ohio_missing_viewstate_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(generate_html="<html><form></form></html>"))


def test_ohio_generate_page_failure_raises_unavailable():
    with pytest.raises(AdapterUnavailable):
        _oh_fetch(_oh_handler(generate_status=503))


def test_ohio_adapter_flags_are_verified():
    adapter = OhOcilbRostersAdapter()
    assert adapter.includes_phone is True
    assert adapter.has_zip is True
    assert GaAgrLicensesAdapter.includes_phone is True
    assert GaAgrLicensesAdapter.has_zip is True


# ─────────────────────────────────────────────────────────────────────────────
# Synthetic address
# ─────────────────────────────────────────────────────────────────────────────


def _contact(**overrides) -> SourcedContact:
    values = {
        "business_name": "ACME LLC",
        "owner_name": None,
        "phone": None,
        "email": None,
        "street": None,
        "city": "Nashville",
        "state": "TN",
        "zip_code": "37201",
        "source_slug": "test",
        "source_url": None,
        "lead_source": "Permit",
        "kind": "business",
    }
    values.update(overrides)
    return SourcedContact(**values)


def test_synthetic_address_composes_street():
    contact = _contact(street="123 Main St")
    assert synthetic_address(contact) == "123 Main St, Nashville, TN 37201"


def test_synthetic_address_falls_back_to_name_and_city():
    assert synthetic_address(_contact()) == "ACME LLC, Nashville, TN 37201"


def test_synthetic_address_is_never_empty():
    empty = _contact(business_name=None)
    assert synthetic_address(empty) == "Nashville, TN 37201"


